/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.broker.routing.instanceselector;

import com.google.common.util.concurrent.RateLimiter;
import it.unimi.dsi.fastutil.ints.Int2IntMap;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import it.unimi.dsi.fastutil.objects.ObjectIterator;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.apache.helix.AccessOption;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.routing.FailOpenPolicy;
import org.apache.pinot.broker.routing.adaptiveserverselector.AdaptiveServerSelector;
import org.apache.pinot.broker.routing.adaptiveserverselector.PriorityPoolInstanceSelector;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.failuredetector.NoOpFailureDetector;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.utils.SegmentUtils;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.Broker.FALLBACK_POOL_ID;


/// Base implementation of instance selector. Selector maintains the enabled ONLINE/CONSUMING server instances that
/// serve each segment, and the unavailable segments (no enabled instance or all enabled instances are in
/// OFFLINE/ERROR state).
///
/// Segments with the same candidates (disabled instances included), of the same kind (old or new) and with the same
/// number of expected replicas share one [CandidateGroup], so the per-segment state is reduced to the id of the group
/// of the segment, plus the creation time of the new segments (see [SegmentGroups]). An instance change only
/// recomputes per-group state (see [SegmentStates]), and the selection works on the groups.
///
/// Special handling of new segment: It is common for new segment to be partially available or not available at all in
/// all instances.
/// 1) We don't report new segment as unavailable segments.
/// 2) To avoid creating hotspot instances, unavailable instances for new segment won't be excluded for instance
/// selection. When it is selected, we don't serve the new segment.
///
/// Definition of new segment:
/// 1) Segment created more than 5 minutes ago.
/// - If we first see a segment via initialization, we look up segment creation time from zookeeper.
/// - If we first see a segment via onAssignmentChange initialization, we use the calling time of onAssignmentChange
/// as approximation.
/// 2) We retire new segment as old when:
/// - The creation time is more than 5 minutes ago
/// - Any instance for new segment is in ERROR state
/// - External view for segment converges with ideal state
///
/// Note that this implementation means:
/// 1) Inconsistent selection of new segments across queries (some queries will serve new segments and others won't).
/// 2) When there is no state update from helix, new segments won't be retired because of the time passing (those with
/// creation time more than 5 minutes ago). Only [#selectOnAllInstances] checks the creation time on every call.
/// TODO: refresh new/old segment state where there is no update from helix for long time.
///
/// Alongside the selection state, this class maintains a [TableReplicaHealth] describing how well the
/// table's segments are replicated across the instances it can route to, exposed through
/// [#getReplicaHealth()]. Because it is derived from what routing can actually use, it accounts for both
/// external view divergence and disabled instances, and for the replica groups that
/// [ReplicaGroupInstanceSelector] takes out of service wholesale. Measuring it here and reporting it in
/// [org.apache.pinot.broker.routing.manager.BaseBrokerRoutingManager] is deliberate: a selector cannot
/// tell whether it covers the whole table or a sampled subset of it, and only the routing manager knows
/// which one owns the table's gauges.
public abstract class BaseInstanceSelector implements InstanceSelector {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseInstanceSelector.class);
  /// Tags the INFO logs that print the whole new-segment map on every rebuild ("Got N new segments: ..."). To drop
  /// them without code changes, add to the log4j2 config:
  /// `<MarkerFilter marker="ROUTING_NEW_SEGMENTS" onMatch="DENY" onMismatch="NEUTRAL"/>`
  private static final Marker NEW_SEGMENTS_MARKER = MarkerFactory.getMarker("ROUTING_NEW_SEGMENTS");
  // To prevent int overflow, reset the request id once it reaches this value
  static final long MAX_REQUEST_ID = 1_000_000_000;
  // To prevent int overflow when adding a replica offset, reduce the table name hash for fixed replica routing modulo
  // this value: the largest int multiple of the least common multiple of 1 to 22, which keeps the selected candidate
  // for up to 22 candidates, and for most tables with more candidates
  static final int MAX_TABLE_NAME_HASH = 2_095_133_040;
  /// Value of [#getFailOpenRotation] to rotate over all the fail-open candidates of each segment.
  protected static final int UNBOUNDED_FAIL_OPEN_ROTATION = Integer.MAX_VALUE;
  // Shared across all tables to bound log volume during an outage, but FAIL_OPEN_ROUTING_FAILURES meter still
  // tracks the full failure count regardless of throttling, and FAIL_OPEN_ELIGIBLE_SEGMENTS still records which
  // tables had unavailable segments.
  // TODO(STREAMANALYTICS-4865): consider reusing the broker's query-log rate limiter instead.
  private static final RateLimiter FAIL_OPEN_ROUTING_FAILURE_LOG_RATE_LIMITER = RateLimiter.create(1);
  // Caps the number of unavailable segment names included in the fail-open failure warning log so that log line
  // size doesn't scale with the number of unavailable segments.
  private static final int MAX_LOGGED_UNAVAILABLE_SEGMENTS = 5;

  protected TableConfig _tableConfig;
  protected String _tableNameWithType;
  protected ZkHelixPropertyStore<ZNRecord> _propertyStore;
  protected BrokerMetrics _brokerMetrics;
  protected AdaptiveServerSelector _adaptiveServerSelector;
  // Will be null if and only if adaptiveServerSelector is null
  protected PriorityPoolInstanceSelector _priorityPoolInstanceSelector;
  protected Clock _clock;
  protected InstanceSelectorConfig _config;
  protected long _newSegmentExpirationTimeInSeconds;
  protected boolean _emitSinglePoolSegmentsMetric;
  protected int _tableNameHashForFixedReplicaRouting;
  protected FailOpenPolicy _failOpenPolicy = FailOpenPolicy.disabled();
  protected FailureDetector _failureDetector = new NoOpFailureDetector();

  protected Set<String> _enabledInstances;
  // Instances not administratively disabled, including ones currently excluded from _enabledInstances by failure
  // detection. Used as the candidate pool for fail-open routing so we don't fail open onto a server an operator
  // has intentionally taken down, while still allowing fail-open onto servers only flagged unhealthy.
  protected Set<String> _failOpenEligibleInstances;

  // _segmentStates is needed for instance selection (multi-threaded), so it is made volatile.
  protected volatile SegmentStates _segmentStates;
  // Last request counted as fail-open eligible, so that a request routing this table more than once (e.g. one routing
  // per leaf scan in a multi-stage self-join, or a pruned routing retried unpruned) is counted once
  private final AtomicLong _lastFailOpenEligibleRequestId = new AtomicLong(Long.MIN_VALUE);
  protected Map<String, ServerInstance> _enabledServerStore;

  @Override
  public void init(TableConfig tableConfig, ZkHelixPropertyStore<ZNRecord> propertyStore,
      BrokerMetrics brokerMetrics, @Nullable AdaptiveServerSelector adaptiveServerSelector, Clock clock,
      InstanceSelectorConfig config, Set<String> enabledInstances, Map<String, ServerInstance> enabledServerMap,
      IdealState idealState, ExternalView externalView, Set<String> onlineSegments) {
    _tableConfig = tableConfig;
    _tableNameWithType = tableConfig.getTableName();
    _propertyStore = propertyStore;
    _brokerMetrics = brokerMetrics;
    _adaptiveServerSelector = adaptiveServerSelector;
    _clock = clock;
    _config = config;
    _newSegmentExpirationTimeInSeconds = config.getNewSegmentExpirationTimeInSeconds();
    _emitSinglePoolSegmentsMetric = config.shouldEmitSinglePoolSegmentsMetrics();
    // Using raw table name to ensure queries spanning across REALTIME and OFFLINE tables are routed to the same
    // instance
    // Math.abs(Integer.MIN_VALUE) = Integer.MIN_VALUE, so we use & 0x7FFFFFFF to get a positive value
    _tableNameHashForFixedReplicaRouting =
        (TableNameBuilder.extractRawTableName(_tableNameWithType).hashCode() & 0x7FFFFFFF) % MAX_TABLE_NAME_HASH;

    _priorityPoolInstanceSelector =
        _adaptiveServerSelector == null ? null : new PriorityPoolInstanceSelector(_adaptiveServerSelector);
    if (_adaptiveServerSelector != null && config.isUseFixedReplica()) {
      throw new IllegalArgumentException(
          "AdaptiveServerSelector and consistent routing cannot be enabled at the same time");
    }
    _enabledInstances = enabledInstances;
    _enabledServerStore = enabledServerMap;
    _failOpenEligibleInstances = Set.copyOf(enabledServerMap.keySet());
    Object2LongOpenHashMap<String> newSegmentCreationTimeMap =
        getNewSegmentCreationTimeMapFromZK(idealState, externalView, onlineSegments);
    updateSegmentStates(idealState, externalView, onlineSegments, newSegmentCreationTimeMap);
  }

  @Override
  public void setFailOpenRouting(FailOpenPolicy failOpenPolicy, FailureDetector failureDetector) {
    _failOpenPolicy = failOpenPolicy;
    _failureDetector = failureDetector;
  }

  /// Returns how well the table's segments are currently replicated across the instances this selector
  /// can route to. Never null once [#init] has run.
  @Override
  public TableReplicaHealth getReplicaHealth() {
    return _segmentStates.getReplicaHealth();
  }

  /// Returns a map from new segment to their creation time based on the ZK metadata.
  Object2LongOpenHashMap<String> getNewSegmentCreationTimeMapFromZK(IdealState idealState, ExternalView externalView,
      Set<String> onlineSegments) {
    List<String> potentialNewSegments = new ArrayList<>();
    Map<String, Map<String, String>> idealStateAssignment = idealState.getRecord().getMapFields();
    Map<String, Map<String, String>> externalViewAssignment = externalView.getRecord().getMapFields();
    for (String segment : onlineSegments) {
      assert idealStateAssignment.containsKey(segment);
      if (isPotentialNewSegment(idealStateAssignment.get(segment), externalViewAssignment.get(segment))) {
        potentialNewSegments.add(segment);
      }
    }

    Object2LongOpenHashMap<String> newSegmentCreationTimeMap = new Object2LongOpenHashMap<>();
    long currentTimeMs = _clock.millis();
    String segmentZKMetadataPathPrefix =
        ZKMetadataProvider.constructPropertyStorePathForResource(_tableNameWithType) + "/";
    List<String> segmentZKMetadataPaths = new ArrayList<>(potentialNewSegments.size());
    for (String segment : potentialNewSegments) {
      segmentZKMetadataPaths.add(segmentZKMetadataPathPrefix + segment);
    }
    List<ZNRecord> znRecords = _propertyStore.get(segmentZKMetadataPaths, null, AccessOption.PERSISTENT, false);
    for (ZNRecord record : znRecords) {
      if (record == null) {
        continue;
      }
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(record);
      long creationTimeMs = SegmentUtils.getSegmentCreationTimeMs(segmentZKMetadata);
      if (InstanceSelector.isNewSegment(creationTimeMs, currentTimeMs, _newSegmentExpirationTimeInSeconds * 1000)) {
        newSegmentCreationTimeMap.put(segmentZKMetadata.getSegmentName(), creationTimeMs);
      }
    }
    LOGGER.info(NEW_SEGMENTS_MARKER,
        "Got {} new segments: {} for table: {} by reading ZK metadata, current time: {}",
        newSegmentCreationTimeMap.size(), newSegmentCreationTimeMap, _tableNameWithType, currentTimeMs);
    return newSegmentCreationTimeMap;
  }

  /// Returns whether a segment is qualified as a new segment.
  /// A segment is count as old when:
  /// - Any instance for the segment is in ERROR state
  /// - External view for the segment converges with ideal state
  static boolean isPotentialNewSegment(Map<String, String> idealStateInstanceStateMap,
      @Nullable Map<String, String> externalViewInstanceStateMap) {
    if (externalViewInstanceStateMap == null) {
      return true;
    }
    boolean hasConverged = true;
    // Only track ONLINE/CONSUMING instances within the ideal state
    for (Map.Entry<String, String> entry : idealStateInstanceStateMap.entrySet()) {
      if (SegmentGroupsBuilder.isOnlineForRouting(entry.getValue())) {
        String externalViewState = externalViewInstanceStateMap.get(entry.getKey());
        if (externalViewState == null || externalViewState.equals(SegmentStateModel.OFFLINE)) {
          hasConverged = false;
        } else if (externalViewState.equals(SegmentStateModel.ERROR)) {
          return false;
        }
      }
    }
    return !hasConverged;
  }

  /// Returns whether to compute the candidates with the strict replica-group rules: an instance unavailable for any old
  /// segment is excluded from the candidates of every segment with the same instances in the ideal state, so that
  /// these segments are always routed to the same instance.
  boolean isStrictReplicaGroupRouting() {
    return false;
  }

  /// Rebuilds the segment groups from the given ideal state, external view, online segments (segments with
  /// ONLINE/CONSUMING instances in the ideal state and pre-selected by the `SegmentPreSelector`) and new segments,
  /// then publishes the segment states.
  private void updateSegmentStates(IdealState idealState, ExternalView externalView, Set<String> onlineSegments,
      Object2LongOpenHashMap<String> newSegmentCreationTimeMap) {
    Map<String, Map<String, String>> idealStateAssignment = idealState.getRecord().getMapFields();
    Map<String, Map<String, String>> externalViewAssignment = externalView.getRecord().getMapFields();
    SegmentGroupsBuilder segmentGroupsBuilder =
        new SegmentGroupsBuilder(_tableNameWithType, newSegmentCreationTimeMap, onlineSegments.size(),
            isStrictReplicaGroupRouting(), this::getPool);
    for (String segment : onlineSegments) {
      Map<String, String> idealStateInstanceStateMap = idealStateAssignment.get(segment);
      assert idealStateInstanceStateMap != null;
      segmentGroupsBuilder.addSegment(segment, idealStateInstanceStateMap, externalViewAssignment.get(segment));
    }
    if (_emitSinglePoolSegmentsMetric) {
      _brokerMetrics.addMeteredTableValue(_tableNameWithType, BrokerMeter.SINGLE_POOL_SEGMENTS,
          segmentGroupsBuilder.getNumSinglePoolSegments());
    }
    SegmentGroups segmentGroups = segmentGroupsBuilder.build();
    LOGGER.debug("Got {} candidate groups for {} segments of table: {}", segmentGroups.getNumGroups(),
        onlineSegments.size(), _tableNameWithType);
    refreshSegmentStates(segmentGroups);
  }

  /// Publishes the segment states of the given segment groups under the enabled instances, along with the replica
  /// health. Reuses the routing of every group whose candidates did not change enabled state since the published
  /// segment states, when they are of the same segment groups.
  ///
  /// Apart from the DEBUG log of the unavailable segments, and counting the segments that became fail-open eligible
  /// across a change of segment groups, the cost depends on the number of groups and instances, not on the number of
  /// segments.
  private void refreshSegmentStates(SegmentGroups segmentGroups) {
    int numSlots = segmentGroups.getNumSlots();
    boolean[] enabledBySlot = new boolean[numSlots];
    boolean[] failOpenEligibleBySlot = new boolean[numSlots];
    for (int slot = 0; slot < numSlots; slot++) {
      String instance = segmentGroups._slotInstances[slot];
      enabledBySlot[slot] = _enabledInstances.contains(instance);
      failOpenEligibleBySlot[slot] = _failOpenEligibleInstances.contains(instance);
    }
    SegmentStates previousSegmentStates = _segmentStates;
    boolean[] previousEnabledBySlot =
        previousSegmentStates != null && previousSegmentStates._segmentGroups == segmentGroups
            ? previousSegmentStates._enabledBySlot
            : null;

    int numGroups = segmentGroups.getNumGroups();
    GroupRouting[] routings = new GroupRouting[numGroups];
    int minPercentOfReplicas = TableReplicaHealth.FULLY_REPLICATED_PERCENT;
    // Segments seen at exactly minPercentOfReplicas so far. Reset whenever a lower percentage displaces the
    // minimum, so that the pair published below always describes the same population.
    int numSegmentsAtMinPercentOfReplicas = 0;
    int numUnavailableSegments = 0;
    // Fail-open eligible groups, only tracked when the segment groups changed, to count their transitions per segment
    boolean[] failOpenEligibleGroups = null;
    int numNewFailOpenEligibleSegments = 0;
    for (int groupId = 0; groupId < numGroups; groupId++) {
      CandidateGroup group = segmentGroups._groups[groupId];
      GroupRouting routing =
          previousEnabledBySlot != null && !hasEnabledStateChange(group, previousEnabledBySlot, enabledBySlot)
              ? previousSegmentStates._routings[groupId]
              : group.filterEnabled(enabledBySlot);
      routings[groupId] = routing;
      int groupSize = segmentGroups._groupSizes[groupId];
      int numServingReplicas = routing.getNumCandidates();
      if (group._new) {
        if (numServingReplicas == 0) {
          LOGGER.info("Failed to find servers hosting {} new segments (e.g. {}) for table: {} (all candidate "
                  + "instances: {} are disabled, but not counting new segments as unavailable)", groupSize,
              group._sampleSegment, _tableNameWithType, getCandidateInstances(group));
        }
        continue;
      }
      int expectedReplicas = group._expectedReplicas;
      if (TableReplicaHealth.shouldMeasure(expectedReplicas)) {
        int percentOfReplicas = TableReplicaHealth.toPercent(numServingReplicas, expectedReplicas);
        if (percentOfReplicas < minPercentOfReplicas) {
          minPercentOfReplicas = percentOfReplicas;
          numSegmentsAtMinPercentOfReplicas = groupSize;
        } else if (percentOfReplicas == minPercentOfReplicas) {
          numSegmentsAtMinPercentOfReplicas += groupSize;
        }
      }
      if (numServingReplicas == 0) {
        numUnavailableSegments += groupSize;
        if (group._routing.getNumCandidates() == 0) {
          LOGGER.warn("Failed to find servers hosting {} old segments (e.g. {}) for table: {} (no candidate instances, "
              + "counting segments as unavailable)", groupSize, group._sampleSegment, _tableNameWithType);
        } else {
          LOGGER.warn("Failed to find servers hosting {} old segments (e.g. {}) for table: {} (all candidate "
                  + "instances: {} are disabled, counting segments as unavailable)", groupSize, group._sampleSegment,
              _tableNameWithType, getCandidateInstances(group));
          // Counts only the transition into the fail-open eligible state, not every refresh that finds it there
          if (!SegmentStates.hasFailOpenEligibleCandidate(group, failOpenEligibleBySlot)) {
            // All the candidates are administratively disabled, so the segments are not fail-open eligible
          } else if (previousEnabledBySlot != null) {
            // Same segment groups, so the group was fail-open eligible before iff its segments were
            if (!previousSegmentStates.isFailOpenEligible(groupId)) {
              numNewFailOpenEligibleSegments += groupSize;
            }
          } else if (previousSegmentStates == null) {
            numNewFailOpenEligibleSegments += groupSize;
          } else {
            if (failOpenEligibleGroups == null) {
              failOpenEligibleGroups = new boolean[numGroups];
            }
            failOpenEligibleGroups[groupId] = true;
          }
        }
        _brokerMetrics.addMeteredTableValue(_tableNameWithType, BrokerMeter.NO_SERVING_HOST_FOR_SEGMENT, groupSize);
      }
    }
    if (failOpenEligibleGroups != null) {
      numNewFailOpenEligibleSegments +=
          countNewFailOpenEligibleSegments(segmentGroups, failOpenEligibleGroups, previousSegmentStates);
    }
    SegmentStates segmentStates = new SegmentStates(segmentGroups, routings, enabledBySlot, failOpenEligibleBySlot,
        new TableReplicaHealth(minPercentOfReplicas, numSegmentsAtMinPercentOfReplicas, numUnavailableSegments,
            numNewFailOpenEligibleSegments));
    if (numUnavailableSegments > 0 && LOGGER.isDebugEnabled()) {
      List<String> unavailableSegments = new ArrayList<>(numUnavailableSegments);
      segmentGroups._segmentToGroupId.object2IntEntrySet().fastForEach(entry -> {
        if (segmentStates.isUnavailable(entry.getIntValue())) {
          unavailableSegments.add(entry.getKey());
        }
      });
      LOGGER.debug("Got {} unavailable segments: {} for table: {}", numUnavailableSegments, unavailableSegments,
          _tableNameWithType);
    }
    _segmentStates = segmentStates;
  }

  /// Returns the number of segments of the given fail-open eligible groups that were not fail-open eligible in the
  /// given previous segment states, which are of other segment groups.
  private static int countNewFailOpenEligibleSegments(SegmentGroups segmentGroups, boolean[] failOpenEligibleGroups,
      SegmentStates previousSegmentStates) {
    int numNewFailOpenEligibleSegments = 0;
    ObjectIterator<Object2IntMap.Entry<String>> iterator =
        segmentGroups._segmentToGroupId.object2IntEntrySet().fastIterator();
    while (iterator.hasNext()) {
      Object2IntMap.Entry<String> entry = iterator.next();
      if (failOpenEligibleGroups[entry.getIntValue()]) {
        int previousGroupId = previousSegmentStates.getGroupId(entry.getKey());
        if (previousGroupId == SegmentStates.UNKNOWN_SEGMENT
            || !previousSegmentStates.isFailOpenEligible(previousGroupId)) {
          numNewFailOpenEligibleSegments++;
        }
      }
    }
    return numNewFailOpenEligibleSegments;
  }

  private static boolean hasEnabledStateChange(CandidateGroup group, boolean[] previousEnabledBySlot,
      boolean[] enabledBySlot) {
    for (int slot : group._routing._slots) {
      if (previousEnabledBySlot[slot] != enabledBySlot[slot]) {
        return true;
      }
    }
    return false;
  }

  private static List<String> getCandidateInstances(CandidateGroup group) {
    List<String> candidateInstances = new ArrayList<>(group._routing.getNumCandidates());
    for (SegmentInstanceCandidate candidate : group._routing.getCandidates()) {
      candidateInstances.add(candidate.getInstance());
    }
    return candidateInstances;
  }

  /// {@inheritDoc}
  ///
  /// Updates the cached enabled instances and re-calculates [#_segmentStates] for the same segment groups.
  @Override
  public void onInstancesChange(Set<String> enabledInstances, List<String> changedInstances) {
    _enabledInstances = enabledInstances;
    refreshSegmentStates(_segmentStates._segmentGroups);
  }

  @Override
  public void onInstancesChange(Set<String> routableInstances, Set<String> failOpenEligibleInstances,
      List<String> changedInstances) {
    _failOpenEligibleInstances = failOpenEligibleInstances;
    onInstancesChange(routableInstances, changedInstances);
  }

  /// {@inheritDoc}
  ///
  /// Rebuilds the segment groups and re-calculates [#_segmentStates].
  @Override
  public void onAssignmentChange(IdealState idealState, ExternalView externalView, Set<String> onlineSegments) {
    Object2LongOpenHashMap<String> newSegmentCreationTimeMap =
        getNewSegmentCreationTimeMapFromExistingStates(idealState, externalView, onlineSegments);
    updateSegmentStates(idealState, externalView, onlineSegments, newSegmentCreationTimeMap);
  }

  /// Returns a map from new segment to their creation time based on the existing in-memory states.
  Object2LongOpenHashMap<String> getNewSegmentCreationTimeMapFromExistingStates(IdealState idealState,
      ExternalView externalView, Set<String> onlineSegments) {
    Object2LongOpenHashMap<String> newSegmentCreationTimeMap = new Object2LongOpenHashMap<>();
    long currentTimeMs = _clock.millis();
    Map<String, Map<String, String>> idealStateAssignment = idealState.getRecord().getMapFields();
    Map<String, Map<String, String>> externalViewAssignment = externalView.getRecord().getMapFields();
    SegmentGroups segmentGroups = _segmentStates._segmentGroups;
    for (String segment : onlineSegments) {
      long creationTimeMs = 0;
      long previousCreationTimeMs = segmentGroups._newSegmentCreationTimeMap.getLong(segment);
      if (previousCreationTimeMs > 0) {
        // It was a new segment before, check the creation time and segment state to see if it is still a new segment
        if (InstanceSelector.isNewSegment(previousCreationTimeMs, currentTimeMs,
            _newSegmentExpirationTimeInSeconds * 1000)) {
          creationTimeMs = previousCreationTimeMs;
        }
      } else if (segmentGroups._segmentToGroupId.getInt(segment) == SegmentStates.UNKNOWN_SEGMENT) {
        // This is the first time we see this segment, use the current time as the creation time
        creationTimeMs = currentTimeMs;
      }
      // For recently created segment, check if it is qualified as new segment
      if (creationTimeMs > 0) {
        assert idealStateAssignment.containsKey(segment);
        if (isPotentialNewSegment(idealStateAssignment.get(segment), externalViewAssignment.get(segment))) {
          newSegmentCreationTimeMap.put(segment, creationTimeMs);
        }
      }
    }
    LOGGER.info(NEW_SEGMENTS_MARKER,
        "Got {} new segments: {} for table: {} by processing existing states, current time: {}",
        newSegmentCreationTimeMap.size(), newSegmentCreationTimeMap, _tableNameWithType, currentTimeMs);
    return newSegmentCreationTimeMap;
  }

  @Override
  public SelectionResult select(BrokerRequest brokerRequest, Collection<String> segments, long requestId) {
    Map<String, String> queryOptions =
        (brokerRequest.getPinotQuery() != null && brokerRequest.getPinotQuery().getQueryOptions() != null)
            ? brokerRequest.getPinotQuery().getQueryOptions()
            : Map.of();
    int requestIdInt = (int) (requestId % MAX_REQUEST_ID);
    // Read the volatile reference once, so that the whole selection has a consistent view of the state
    SegmentStates segmentStates = _segmentStates;
    // Count before subclass selection, which can throw on unavailable segments (e.g. multi-stage replica-group)
    boolean failOpenEligible =
        segmentStates.hasFailOpenEligibleSegments() && hasFailOpenEligibleSegment(segments, segmentStates);
    if (failOpenEligible && _lastFailOpenEligibleRequestId.getAndSet(requestId) != requestId) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.FAIL_OPEN_ELIGIBLE_REQUESTS, 1);
    }
    SelectionResult selectionResult = select(segments, requestIdInt, segmentStates, queryOptions);
    List<String> unavailableSegments = selectionResult.getUnavailableSegments();
    if (!failOpenEligible || unavailableSegments.isEmpty() || !_failOpenPolicy.isEnabled()) {
      return selectionResult;
    }
    SelectionResult failOpenResult =
        selectFailOpen(segments, selectionResult, requestIdInt, segmentStates, queryOptions);
    if (failOpenResult != null) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.FAIL_OPEN_ROUTING_SUCCESSES, 1);
      return failOpenResult;
    }
    _brokerMetrics.addMeteredGlobalValue(BrokerMeter.FAIL_OPEN_ROUTING_FAILURES, 1);
    if (FAIL_OPEN_ROUTING_FAILURE_LOG_RATE_LIMITER.tryAcquire()) {
      List<String> loggedUnavailableSegments = unavailableSegments.size() > MAX_LOGGED_UNAVAILABLE_SEGMENTS
          ? unavailableSegments.subList(0, MAX_LOGGED_UNAVAILABLE_SEGMENTS)
          : unavailableSegments;
      LOGGER.warn("Fail-open routing failed for table: {} with {} unavailable segments (sample: {})",
          _tableNameWithType, unavailableSegments.size(), loggedUnavailableSegments);
    }
    return selectionResult;
  }

  /// Attempts to route the unavailable segments of the given selection to their fail-open candidates: the candidates
  /// that are not administratively disabled, and that the failure detector reports as unhealthy.
  ///
  /// The candidate of a segment is picked by index, like the replica-group selection does: the segments with the same
  /// fail-open candidates are routed to the same instance, unless [#getFailOpenRotation] spreads them. This ignores
  /// the sticky and adaptive preferences of the normal selection.
  ///
  /// A selector whose selection of a segment depends on the other queried segments overrides this to select again
  /// for all the queried segments (see [MultiStageReplicaGroupSelector]).
  ///
  /// @param segments the queried segments, as given to the normal selection
  /// @param selectionResult the normal selection, which has unavailable segments
  /// @return a selection without unavailable segment, or `null` when an unavailable segment cannot be routed, in
  ///         which case the normal selection is used
  @Nullable
  protected SelectionResult selectFailOpen(Collection<String> segments, SelectionResult selectionResult,
      int requestId, SegmentStates segmentStates, Map<String, String> queryOptions) {
    List<String> unavailableSegments = selectionResult.getUnavailableSegments();
    Set<String> unhealthyServers = Set.copyOf(_failureDetector.getUnhealthyServers());
    int numSegments = unavailableSegments.size();
    int[] selectedSlots = new int[numSegments];
    // Fail-open slots of each group, computed once per query
    Int2ObjectOpenHashMap<int[]> failOpenSlotsByGroup = new Int2ObjectOpenHashMap<>();
    int rotation = getFailOpenRotation(queryOptions);
    int offset = 0;
    for (int i = 0; i < numSegments; i++) {
      int groupId = segmentStates.getGroupId(unavailableSegments.get(i));
      if (groupId == SegmentStates.UNKNOWN_SEGMENT) {
        return null;
      }
      int[] failOpenSlots = failOpenSlotsByGroup.get(groupId);
      if (failOpenSlots == null) {
        failOpenSlots = segmentStates.getFailOpenSlots(groupId, unhealthyServers);
        failOpenSlotsByGroup.put(groupId, failOpenSlots);
      }
      int numCandidates = failOpenSlots.length;
      if (numCandidates == 0) {
        return null;
      }
      selectedSlots[i] = failOpenSlots[Math.floorMod(requestId + offset, numCandidates)];
      if (rotation != UNBOUNDED_FAIL_OPEN_ROTATION && rotation > numCandidates) {
        rotation = numCandidates;
      }
      offset = (offset + 1) % rotation;
    }

    SegmentGroups segmentGroups = segmentStates._segmentGroups;
    Map<String, SegmentsToQuery> instanceToSegmentsMap = new HashMap<>(selectionResult.getInstanceToSegmentsMap());
    Int2IntOpenHashMap numSegmentsByPool = new Int2IntOpenHashMap(2);
    for (int i = 0; i < numSegments; i++) {
      int slot = selectedSlots[i];
      // Fail-open candidates are candidates of old segments, which are always online, so the segment is not optional
      instanceToSegmentsMap.computeIfAbsent(segmentGroups._slotInstances[slot],
          k -> new SegmentsToQuery(new ArrayList<>(), new ArrayList<>())).getSegments().add(unavailableSegments.get(i));
      numSegmentsByPool.addTo(segmentGroups._slotPools[slot], 1);
    }
    String preferredPoolTag = BrokerMetrics.getTagForPreferredPool(queryOptions);
    for (Int2IntMap.Entry entry : numSegmentsByPool.int2IntEntrySet()) {
      _brokerMetrics.addMeteredValue(BrokerMeter.POOL_SEG_QUERIES, entry.getIntValue(), preferredPoolTag,
          String.valueOf(entry.getIntKey()));
    }
    // Keep recovery owned by the failure detector. Async query responses need epoch-aware ordering before they can
    // safely update server health because an older success must not overwrite a newer failure.
    return new SelectionResult(instanceToSegmentsMap, List.of(), 0);
  }

  /// Returns the number of consecutive fail-open candidates to rotate the unavailable segments of a query over. The
  /// default of 1 routes the segments with the same fail-open candidates to the same instance.
  protected int getFailOpenRotation(Map<String, String> queryOptions) {
    return 1;
  }

  private static boolean hasFailOpenEligibleSegment(Collection<String> segments, SegmentStates segmentStates) {
    for (String segment : segments) {
      int groupId = segmentStates.getGroupId(segment);
      if (groupId != SegmentStates.UNKNOWN_SEGMENT && segmentStates.isFailOpenEligible(groupId)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public SegmentsToQuery selectOnAllInstances(Collection<String> segments) {
    // Read the volatile reference once, so that the whole selection has a consistent view of the state
    SegmentStates segmentStates = _segmentStates;
    // The states retire a new segment only when the assignment changes, so check its creation time against the clock
    long currentTimeMs = _clock.millis();
    long newSegmentExpirationMillis = _newSegmentExpirationTimeInSeconds * 1000;
    List<String> requiredSegments = new ArrayList<>(segments.size());
    List<String> optionalSegments = new ArrayList<>();
    for (String segment : segments) {
      if (segmentStates.isNewAndNotFullyOnline(segment, currentTimeMs, newSegmentExpirationMillis)) {
        optionalSegments.add(segment);
      } else {
        requiredSegments.add(segment);
      }
    }
    return new SegmentsToQuery(requiredSegments, optionalSegments);
  }

  @Override
  public Set<String> getServingInstances() {
    return _segmentStates.getServingInstances();
  }

  private int getPool(String instanceID) {
    int pool = FALLBACK_POOL_ID;
    ServerInstance server = _enabledServerStore.get(instanceID);
    if (server == null) {
      LOGGER.warn("Failed to find server {} in the enabledServerManager when building the candidate groups for "
          + "table {}", instanceID, _tableNameWithType);
    } else {
      pool = server.getPool();
    }
    return pool;
  }

  /// Selects, for every segment, the candidate at index `floorMod(baseIndex, numCandidates)`, so that the segments with
  /// the same number of candidates (e.g. the segments of mirror servers) are selected on the same candidate index.
  SelectionCollector selectSameCandidateIndex(Collection<String> segments, SegmentStates segmentStates, int baseIndex) {
    SelectionCollector collector = new SelectionCollector(segmentStates, segments.size(), false);
    int numCandidates = 0;
    int candidateIndex = 0;
    for (String segment : segments) {
      GroupRouting routing = collector.resolveRouting(segment);
      if (routing != null) {
        if (routing.getNumCandidates() != numCandidates) {
          numCandidates = routing.getNumCandidates();
          candidateIndex = Math.floorMod(baseIndex, numCandidates);
        }
        collector.add(routing, candidateIndex, segment);
      }
    }
    return collector;
  }

  /// Selects the server instances for the given segments based on the request id and segment states. Returns the
  /// segments to query on each selected instance, where the optional segments cover new segments that are not online
  /// yet: instead of simply skipping them at the broker, we can send them to servers and let servers decide how to
  /// handle them. Also returns the requested segments that are unavailable, in the order of the given segments.
  protected abstract SelectionResult select(Collection<String> segments, int requestId, SegmentStates segmentStates,
      Map<String, String> queryOptions);
}
