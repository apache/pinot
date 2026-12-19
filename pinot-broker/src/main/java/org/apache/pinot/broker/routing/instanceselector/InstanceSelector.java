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

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.routing.FailOpenPolicy;
import org.apache.pinot.broker.routing.adaptiveserverselector.AdaptiveServerSelector;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.TableConfig;


/// The instance selector selects server instances to serve the query based on the selected segments.
public interface InstanceSelector {
  static boolean isNewSegment(long creationTimeMs, long currentTimeMs, long newSegmentExpirationMillis) {
    return creationTimeMs > 0 && currentTimeMs - creationTimeMs <= newSegmentExpirationMillis;
  }

  /// Initializes the instance selector with the enabled instances, ideal state, external view and online segments
  /// (segments with ONLINE/CONSUMING instances in the ideal state and pre-selected by the
  /// [org.apache.pinot.broker.routing.segmentpreselector.SegmentPreSelector]). Should be called only once before
  /// calling other methods.
  void init(TableConfig tableConfig, ZkHelixPropertyStore<ZNRecord> propertyStore,
      BrokerMetrics brokerMetrics, @Nullable AdaptiveServerSelector adaptiveServerSelector, Clock clock,
      InstanceSelectorConfig config, Set<String> enabledInstances, Map<String, ServerInstance> enabledServerMap,
      IdealState idealState, ExternalView externalView, Set<String> onlineSegments);

  /// Configures optional fail-open routing after initialization.
  default void setFailOpenRouting(FailOpenPolicy failOpenPolicy, FailureDetector failureDetector) {
  }

  /// Processes the instances change. Changed instances are pre-computed based on the current and previous enabled
  /// instances only once on the caller side and passed to all the instance selectors.
  void onInstancesChange(Set<String> enabledInstances, List<String> changedInstances);

  /// Processes an instance change with separate snapshots of instances currently available for normal routing and
  /// instances eligible to be used as fail-open candidates. The latter includes instances excluded from normal
  /// routing by failure detection (but not administratively disabled), so they remain eligible for fail-open
  /// routing. Both arguments are immutable snapshots and may be retained by implementations. `changedInstances`
  /// contains the union of instances whose routable or fail-open-eligible membership changed. The default
  /// implementation preserves legacy behavior and ignores administrative membership. Implementations supporting
  /// fail-open routing must override this method.
  default void onInstancesChange(Set<String> routableInstances, Set<String> failOpenEligibleInstances,
      List<String> changedInstances) {
    onInstancesChange(routableInstances, changedInstances);
  }

  /// Processes the segment assignment (ideal state or external view) change based on the given online segments
  /// (segments with ONLINE/CONSUMING instances in the ideal state and pre-selected by the
  /// [org.apache.pinot.broker.routing.segmentpreselector.SegmentPreSelector]).
  void onAssignmentChange(IdealState idealState, ExternalView externalView, Set<String> onlineSegments);

  /// Selects the server instances for the given segments queried by the given broker request, returns the segments to
  /// query on each selected server instance and the unavailable segments (no enabled instance or all enabled instances
  /// are in ERROR state).
  ///
  /// @param brokerRequest BrokerRequest for the query
  /// @param segments distinct segments for which instance needs to be selected; neither modified nor retained
  /// @param requestId requestId generated by the Broker for a query
  /// @return instance of SelectionResult which describes the segments to query on each selected instance
  SelectionResult select(BrokerRequest brokerRequest, Collection<String> segments, long requestId);

  /// Returns the given segments as the segments to query on every instance serving the table, instead of on the
  /// instance [#select] picks for each of them. This is how a table that all of these instances hold in full is
  /// queried.
  ///
  /// The optional segments are the new segments that are not online on all of their instances yet, which an instance
  /// queries only if it has loaded them. The other segments are queried on every instance, whatever their state.
  ///
  /// The default implementation returns no optional segment.
  ///
  /// @param segments distinct segments queried by the broker request; neither modified nor retained
  default SegmentsToQuery selectOnAllInstances(Collection<String> segments) {
    return new SegmentsToQuery(new ArrayList<>(segments));
  }

  /// Returns the enabled server instances currently serving the table.
  Set<String> getServingInstances();

  /// Returns how well the table's segments are replicated across the instances this selector can route to,
  /// or `null` if this selector does not measure it. The routing manager reads this after each assignment
  /// and instance change and publishes it as the table's replica health gauges.
  ///
  /// Implementations must:
  /// - Measure the table's whole segment set, not a subset. The values are published under table level
  ///   gauges, so numbers derived from a subset would be read as the table's own.
  /// - Return an immutable snapshot, recomputed in [#onAssignmentChange] and [#onInstancesChange] and
  ///   published so that the manager's subsequent read observes it, rather than a live view.
  /// - Return `null` consistently rather than only sometimes: a selector that stops measuring has its
  ///   gauges dropped, so alternating would make the series flicker.
  @Nullable
  default TableReplicaHealth getReplicaHealth() {
    return null;
  }

  class SelectionResult {
    private final Map<String, SegmentsToQuery> _instanceToSegmentsMap;
    private final List<String> _unavailableSegments;
    private int _numPrunedSegments;

    public SelectionResult(Map<String, SegmentsToQuery> instanceToSegmentsMap, List<String> unavailableSegments,
        int numPrunedSegments) {
      _instanceToSegmentsMap = instanceToSegmentsMap;
      _unavailableSegments = unavailableSegments;
      _numPrunedSegments = numPrunedSegments;
    }

    public static SelectionResult empty(int numPrunedSegments) {
      return new SelectionResult(Map.of(), List.of(), numPrunedSegments);
    }

    /// Returns the map from selected server instance to the segments to query on it. The segments are the segments
    /// selected on the instance, and the optional segments are the segments not yet fully online that can be skipped
    /// by broker or server upon any issue w/o failing the query. An instance can have only optional segments. The
    /// lists are owned by the caller, and can be modified.
    public Map<String, SegmentsToQuery> getInstanceToSegmentsMap() {
      return _instanceToSegmentsMap;
    }

    /// Returns the unavailable segments (no enabled instance or all enabled instances are in ERROR state). Unlike the
    /// lists of segments to query, this list can be immutable.
    public List<String> getUnavailableSegments() {
      return _unavailableSegments;
    }

    /// Returns the number of segments pruned by the broker
    public int getNumPrunedSegments() {
      return _numPrunedSegments;
    }

    /// Sets the number of segments pruned by the broker
    public void setNumPrunedSegments(int numPrunedSegments) {
      _numPrunedSegments = numPrunedSegments;
    }
  }
}
