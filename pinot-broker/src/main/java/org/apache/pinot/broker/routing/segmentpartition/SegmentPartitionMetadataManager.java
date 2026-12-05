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
package org.apache.pinot.broker.routing.segmentpartition;

import com.google.common.annotations.VisibleForTesting;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.routing.instanceselector.InstanceSelector;
import org.apache.pinot.broker.routing.segmentmetadata.SegmentZkMetadataFetchListener;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.partition.function.ByteArrayPartitionFunction;
import org.apache.pinot.common.partition.function.FnvPartitionFunction;
import org.apache.pinot.common.partition.function.HashCodePartitionFunction;
import org.apache.pinot.common.partition.function.ModuloPartitionFunction;
import org.apache.pinot.common.partition.function.Murmur3PartitionFunction;
import org.apache.pinot.common.partition.function.MurmurPartitionFunction;
import org.apache.pinot.common.utils.SegmentUtils;
import org.apache.pinot.core.routing.TablePartitionInfo;
import org.apache.pinot.core.routing.TablePartitionReplicatedServersInfo;
import org.apache.pinot.core.routing.TablePartitionReplicatedServersInfo.PartitionInfo;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `PartitionDataManager` manages partitions of a table. It manages
///   1. all the online segments associated with the partition and their allocated servers
///   2. all the replica of a specific segment.
/// It provides API to query
///   1. For each partition ID, what are the servers that contains ALL segments belong to this partition ID.
///   2. For each server, what are all the partition IDs and list of segments of those partition IDs on this server.
public class SegmentPartitionMetadataManager implements SegmentZkMetadataFetchListener {
  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentPartitionMetadataManager.class);
  private static final int INVALID_PARTITION_ID = -1;
  private static final long INVALID_CREATION_TIME_MS = -1L;

  private final String _tableNameWithType;

  // static content, if anything changes for the following. a rebuild of routing table is needed.
  private final String _partitionColumn;
  private final String _partitionFunctionName;
  private final int _numPartitions;
  private final long _newSegmentExpirationMs;
  private final Clock _clock;

  // cache-able content, only follow changes if onlineSegments list (of ideal-state) is changed.
  private final Map<String, SegmentInfo> _segmentInfoMap = new HashMap<>();

  // Among the segments treated as new by the last computeTablePartitionReplicatedServersInfo(), the last time at which
  // the first of them to expire is still new, or Long.MAX_VALUE when there is no new segment.
  // Newness is re-evaluated against the clock only when the partition info is recomputed, so an assignment change that
  // does not otherwise change anything must still recompute once this time has passed.
  // Writer-private: only read and written by the rebuild thread.
  private long _nextNewSegmentExpirationTimeMs = Long.MAX_VALUE;

  // computed value based on status change.
  // NOTE: Volatile because they are written while the table's routing entry is built or updated, and read without any
  // lock by unrelated threads (e.g. query planner threads). The writers are serialized by BaseBrokerRoutingManager,
  // which holds the per-table routing table build lock around init() and around every subsequent update; this class'
  // own 'synchronized' does not cover init(). Both graphs are effectively immutable once published, so the volatile
  // write provides all the happens-before edge the readers need.
  private volatile TablePartitionInfo _tablePartitionInfo;
  private volatile TablePartitionReplicatedServersInfo _tablePartitionReplicatedServersInfo;

  public SegmentPartitionMetadataManager(String tableNameWithType, String partitionColumn, String partitionFunctionName,
      int numPartitions, long newSegmentExpirationMs) {
    this(tableNameWithType, partitionColumn, partitionFunctionName, numPartitions, newSegmentExpirationMs,
        Clock.systemUTC());
  }

  @VisibleForTesting
  SegmentPartitionMetadataManager(String tableNameWithType, String partitionColumn, String partitionFunctionName,
      int numPartitions, long newSegmentExpirationMs, Clock clock) {
    _tableNameWithType = tableNameWithType;
    _partitionColumn = partitionColumn;
    _partitionFunctionName = partitionFunctionName;
    _numPartitions = numPartitions;
    _newSegmentExpirationMs = newSegmentExpirationMs;
    _clock = clock;
  }

  @Override
  public void init(IdealState idealState, ExternalView externalView, List<String> onlineSegments,
      List<ZNRecord> znRecords) {
    Map<List<String>, List<String>> onlineServersCache = new HashMap<>();
    int numSegments = onlineSegments.size();
    for (int i = 0; i < numSegments; i++) {
      String segment = onlineSegments.get(i);
      ZNRecord znRecord = znRecords.get(i);
      SegmentInfo segmentInfo = new SegmentInfo(getPartitionInfo(segment, znRecord), getCreationTimeMs(znRecord),
          getOnlineServers(externalView.getStateMap(segment), onlineServersCache),
          getOnlineServers(idealState.getInstanceStateMap(segment), onlineServersCache));
      _segmentInfoMap.put(segment, segmentInfo);
    }
    computeAllTablePartitionInfo();
  }

  private SegmentPartitionInfo getPartitionInfo(String segment, @Nullable ZNRecord znRecord) {
    SegmentPartitionInfo info =
        SegmentPartitionUtils.extractPartitionInfo(_tableNameWithType, _partitionColumn, segment, znRecord);
    if (info == null || !_partitionColumn.equals(info.getPartitionColumn())) {
      return SegmentPartitionUtils.INVALID_PARTITION_INFO;
    }
    PartitionFunction function = info.getPartitionFunction();
    if (!_partitionFunctionName.equalsIgnoreCase(function.getName()) || _numPartitions != function.getNumPartitions()
        || info.getPartitions().size() != 1) {
      return SegmentPartitionUtils.INVALID_PARTITION_INFO;
    }
    return info;
  }

  private static long getCreationTimeMs(@Nullable ZNRecord znRecord) {
    if (znRecord == null) {
      return INVALID_CREATION_TIME_MS;
    }
    return SegmentUtils.getSegmentCreationTimeMs(new SegmentZKMetadata(znRecord));
  }

  /// Returns the immutable list of servers in ONLINE or CONSUMING state in `instanceStateMap`: the servers hosting the
  /// segment for an external view map, the servers it is assigned to for an ideal state map.
  ///
  /// Equal lists are shared through `onlineServersCache`, so that the many segments hosted on the same servers (e.g.
  /// with replica-group assignment) keep a single list instead of one per segment.
  private static List<String> getOnlineServers(@Nullable Map<String, String> instanceStateMap,
      Map<List<String>, List<String>> onlineServersCache) {
    if (instanceStateMap == null) {
      return List.of();
    }
    List<String> onlineServers = new ArrayList<>(instanceStateMap.size());
    for (Map.Entry<String, String> entry : instanceStateMap.entrySet()) {
      if (isOnline(entry.getValue())) {
        onlineServers.add(entry.getKey());
      }
    }
    if (onlineServers.isEmpty()) {
      return List.of();
    }
    return onlineServersCache.computeIfAbsent(onlineServers, Collections::unmodifiableList);
  }

  private static boolean isOnline(String instanceState) {
    return instanceState.equals(SegmentStateModel.ONLINE) || instanceState.equals(SegmentStateModel.CONSUMING);
  }


  /// Returns whether `onlineServers` holds exactly the servers in ONLINE or CONSUMING state in `instanceStateMap` (of
  /// either the external view or the ideal state).
  /// Does not allocate, so that the common case of an unchanged segment costs no garbage.
  private static boolean hasSameOnlineServers(List<String> onlineServers,
      @Nullable Map<String, String> instanceStateMap) {
    if (instanceStateMap == null) {
      return onlineServers.isEmpty();
    }
    int numOnlineServers = 0;
    for (Map.Entry<String, String> entry : instanceStateMap.entrySet()) {
      if (isOnline(entry.getValue())) {
        // NOTE: The list holds the keys of a map, so it has no duplicates and a size check is enough after this.
        if (!onlineServers.contains(entry.getKey())) {
          return false;
        }
        numOnlineServers++;
      }
    }
    return numOnlineServers == onlineServers.size();
  }

  @Override
  public synchronized void onAssignmentChange(IdealState idealState, ExternalView externalView,
      Set<String> onlineSegments, List<String> pulledSegments, List<ZNRecord> znRecords) {
    // Both published objects are recomputed only when their inputs change: TablePartitionInfo depends on the segments
    // and their partition metadata, TablePartitionReplicatedServersInfo also depends on their online servers
    // and on the clock (see _nextNewSegmentExpirationTimeMs).
    boolean partitionsChanged = false;
    // Set when the online (external view) or assigned (ideal state) servers of a segment change: either can decide
    // whether a new segment is still waiting for replicas.
    boolean serversChanged = false;
    Map<List<String>, List<String>> onlineServersCache = new HashMap<>();
    // Update segment partition id for the pulled segments
    // NOTE: Segments without ZK metadata are pulled again on every change, so compare with the existing info.
    int numSegments = pulledSegments.size();
    for (int i = 0; i < numSegments; i++) {
      String segment = pulledSegments.get(i);
      ZNRecord znRecord = znRecords.get(i);
      SegmentPartitionInfo partitionInfo = getPartitionInfo(segment, znRecord);
      long creationTimeMs = getCreationTimeMs(znRecord);
      SegmentInfo segmentInfo = _segmentInfoMap.get(segment);
      if (segmentInfo == null) {
        _segmentInfoMap.put(segment, new SegmentInfo(partitionInfo, creationTimeMs,
            getOnlineServers(externalView.getStateMap(segment), onlineServersCache),
            getOnlineServers(idealState.getInstanceStateMap(segment), onlineServersCache)));
        partitionsChanged = true;
      } else if (segmentInfo.updateMetadata(partitionInfo, creationTimeMs)) {
        partitionsChanged = true;
      }
    }
    // Update online servers for all online segments
    for (String segment : onlineSegments) {
      Map<String, String> instanceStateMap = externalView.getStateMap(segment);
      SegmentInfo segmentInfo = _segmentInfoMap.get(segment);
      if (segmentInfo == null) {
        // NOTE: This should not happen, but we still handle it gracefully by adding an invalid SegmentInfo
        LOGGER.error("Failed to find segment info for segment: {} in table: {} while handling assignment change",
            segment, _tableNameWithType);
        segmentInfo = new SegmentInfo(SegmentPartitionUtils.INVALID_PARTITION_INFO, INVALID_CREATION_TIME_MS,
            getOnlineServers(instanceStateMap, onlineServersCache),
            getOnlineServers(idealState.getInstanceStateMap(segment), onlineServersCache));
        _segmentInfoMap.put(segment, segmentInfo);
        partitionsChanged = true;
      } else {
        if (!hasSameOnlineServers(segmentInfo._onlineServers, instanceStateMap)) {
          segmentInfo._onlineServers = getOnlineServers(instanceStateMap, onlineServersCache);
          serversChanged = true;
        }
        Map<String, String> idealInstanceStateMap = idealState.getInstanceStateMap(segment);
        if (!hasSameOnlineServers(segmentInfo._assignedServers, idealInstanceStateMap)) {
          segmentInfo._assignedServers = getOnlineServers(idealInstanceStateMap, onlineServersCache);
          serversChanged = true;
        }
      }
    }
    if (_segmentInfoMap.keySet().retainAll(onlineSegments)) {
      partitionsChanged = true;
    }
    if (partitionsChanged) {
      computeAllTablePartitionInfo();
    } else if (serversChanged || _clock.millis() > _nextNewSegmentExpirationTimeMs) {
      computeTablePartitionReplicatedServersInfo();
    }
  }

  @Override
  public synchronized void refreshSegment(String segment, @Nullable ZNRecord znRecord) {
    SegmentPartitionInfo partitionInfo = getPartitionInfo(segment, znRecord);
    long pushTimeMs = getCreationTimeMs(znRecord);
    SegmentInfo segmentInfo = _segmentInfoMap.get(segment);
    if (segmentInfo == null) {
      // NOTE: This should not happen, but we still handle it gracefully by adding an invalid SegmentInfo
      LOGGER.error("Failed to find segment info for segment: {} in table: {} while handling segment refresh", segment,
          _tableNameWithType);
      segmentInfo = new SegmentInfo(partitionInfo, pushTimeMs, List.of(), List.of());
      _segmentInfoMap.put(segment, segmentInfo);
    } else {
      segmentInfo.updateMetadata(partitionInfo, pushTimeMs);
    }
    computeAllTablePartitionInfo();
  }

  public TablePartitionInfo getTablePartitionInfo() {
    return _tablePartitionInfo;
  }

  public TablePartitionReplicatedServersInfo getTablePartitionReplicatedServersInfo() {
    return _tablePartitionReplicatedServersInfo;
  }

  private void computeAllTablePartitionInfo() {
    computeTablePartitionReplicatedServersInfo();
    computeTablePartitionInfo();
  }

  private void computeTablePartitionReplicatedServersInfo() {
    PartitionInfo[] partitionInfoMap = new PartitionInfo[_numPartitions];
    List<String> segmentsWithInvalidPartition = new ArrayList<>();
    List<Pair<String, Integer>> unavailableSegments = new ArrayList<>();
    List<Triple<String, Integer, Integer>> segmentsReducingFullyReplicatedServers = new ArrayList<>();
    List<Map.Entry<String, SegmentInfo>> newSegmentInfoEntries = new ArrayList<>();
    long currentTimeMs = _clock.millis();
    long nextNewSegmentExpirationTimeMs = Long.MAX_VALUE;
    for (Map.Entry<String, SegmentInfo> entry : _segmentInfoMap.entrySet()) {
      String segment = entry.getKey();
      SegmentInfo segmentInfo = entry.getValue();
      int partitionId = segmentInfo._partitionId;
      if (partitionId < 0 || partitionId >= _numPartitions) {
        segmentsWithInvalidPartition.add(segment);
        continue;
      }
      // Process new segments in the end
      if (InstanceSelector.isNewSegment(segmentInfo._creationTimeMs, currentTimeMs, _newSegmentExpirationMs)) {
        newSegmentInfoEntries.add(entry);
        nextNewSegmentExpirationTimeMs =
            Math.min(nextNewSegmentExpirationTimeMs, getNewSegmentExpirationTimeMs(segmentInfo._creationTimeMs));
        continue;
      }
      List<String> onlineServers = segmentInfo._onlineServers;
      PartitionInfo partitionInfo = partitionInfoMap[partitionId];
      if (onlineServers.isEmpty()) {
        unavailableSegments.add(Pair.of(segment, partitionId));
        if (partitionInfo == null) {
          List<String> segments = new ArrayList<>();
          segments.add(segment);
          partitionInfo = new PartitionInfo(new HashSet<>(), segments);
          partitionInfoMap[partitionId] = partitionInfo;
        } else {
          partitionInfo._fullyReplicatedServers.clear();
          partitionInfo._segments.add(segment);
        }
      } else {
        if (partitionInfo == null) {
          Set<String> fullyReplicatedServers = new HashSet<>(onlineServers);
          List<String> segments = new ArrayList<>();
          segments.add(segment);
          partitionInfo = new PartitionInfo(fullyReplicatedServers, segments);
          partitionInfoMap[partitionId] = partitionInfo;
        } else {
          if (partitionInfo._fullyReplicatedServers.retainAll(onlineServers)) {
            segmentsReducingFullyReplicatedServers.add(
                Triple.of(segment, partitionId, partitionInfo._fullyReplicatedServers.size()));
          }
          partitionInfo._segments.add(segment);
        }
      }
    }
    if (!segmentsWithInvalidPartition.isEmpty()) {
      int numSegments = segmentsWithInvalidPartition.size();
      LOGGER.warn("(table-partition-rs-info) Found {} segments: {} with invalid partition in table: {}", numSegments,
          numSegments <= 10 ? segmentsWithInvalidPartition : segmentsWithInvalidPartition.subList(0, 10) + "...",
          _tableNameWithType);
    }
    if (!unavailableSegments.isEmpty()) {
      int numSegments = unavailableSegments.size();
      LOGGER.warn("Found {} unavailable segments (name,partition): {} in table: {}", numSegments,
          numSegments <= 10 ? unavailableSegments : unavailableSegments.subList(0, 10) + "...", _tableNameWithType);
    }
    if (!segmentsReducingFullyReplicatedServers.isEmpty()) {
      int numSegments = segmentsReducingFullyReplicatedServers.size();
      LOGGER.warn("Found {} segments (name,partition,reducedTo): {} reducing fully replicated servers in table: {}",
          numSegments, numSegments <= 10 ? segmentsReducingFullyReplicatedServers
              : segmentsReducingFullyReplicatedServers.subList(0, 10) + "...", _tableNameWithType);
    }
    // Process new segments
    // Partitions whose segments are all excluded below hold data but end up without partition info. Track them so that
    // consumers requiring a fully replicated server per partition can tell them apart from genuinely empty partitions.
    Set<Integer> partitionsWithOnlyDeferredSegments = Set.of();
    if (!newSegmentInfoEntries.isEmpty()) {
      // The new segments excluded from each partition. Sorted for deterministic reporting
      Map<Integer, List<String>> excludedNewSegmentsMap = new TreeMap<>();
      for (Map.Entry<String, SegmentInfo> entry : newSegmentInfoEntries) {
        String segment = entry.getKey();
        SegmentInfo segmentInfo = entry.getValue();
        int partitionId = segmentInfo._partitionId;
        List<String> onlineServers = segmentInfo._onlineServers;
        PartitionInfo partitionInfo = partitionInfoMap[partitionId];
        if (partitionInfo == null) {
          // If the new segment is the first segment of a partition, treat it as regular segment if it has available
          // replicas
          if (!onlineServers.isEmpty()) {
            Set<String> fullyReplicatedServers = new HashSet<>(onlineServers);
            List<String> segments = new ArrayList<>();
            segments.add(segment);
            partitionInfo = new PartitionInfo(fullyReplicatedServers, segments);
            partitionInfoMap[partitionId] = partitionInfo;
          } else {
            excludedNewSegmentsMap.computeIfAbsent(partitionId, k -> new ArrayList<>()).add(segment);
          }
        } else {
          // If the new segment is not the first segment of a partition, add it only if it won't reduce the fully
          // replicated servers. It is common that a new created segment (newly pushed, or a new consuming segment)
          // doesn't have all the replicas available yet, and we want to exclude it from the partition info until all
          // the replicas are available.
          //noinspection SlowListContainsAll
          if (onlineServers.containsAll(partitionInfo._fullyReplicatedServers)) {
            partitionInfo._segments.add(segment);
          } else if (segmentInfo.hasAllAssignedReplicasOnline()) {
            // Every replica the ideal state assigns is already online, so the segment is not waiting for replicas: it
            // is placed on other servers than the rest of its partition. Waiting would never change that, and
            // excluding it would make any consumer of this info (e.g. a partition-hinted multi-stage leaf) silently
            // skip its rows until it stops being new. Count it like an old segment instead, so the partition reports
            // the servers that really hold all of it -- possibly none.
            if (partitionInfo._fullyReplicatedServers.retainAll(onlineServers)) {
              segmentsReducingFullyReplicatedServers.add(
                  Triple.of(segment, partitionId, partitionInfo._fullyReplicatedServers.size()));
            }
            partitionInfo._segments.add(segment);
          } else {
            excludedNewSegmentsMap.computeIfAbsent(partitionId, k -> new ArrayList<>()).add(segment);
          }
        }
      }
      if (!excludedNewSegmentsMap.isEmpty()) {
        // NOTE: Decided against the final partition info map, i.e. after the whole new segment pass, rather than
        // latched when a segment is excluded: a partition can hold both an excluded new segment and one that ends up
        // populating the partition info, and which of the two is visited first depends on the iteration order of
        // _segmentInfoMap.
        List<String> excludedNewSegments = new ArrayList<>();
        // Sorted for deterministic reporting
        Set<Integer> partitionsWithoutInfo = new TreeSet<>();
        for (Map.Entry<Integer, List<String>> entry : excludedNewSegmentsMap.entrySet()) {
          int partitionId = entry.getKey();
          List<String> segments = entry.getValue();
          excludedNewSegments.addAll(segments);
          PartitionInfo partitionInfo = partitionInfoMap[partitionId];
          if (partitionInfo != null) {
            // The partition is served without them, and lists them as optional segments
            partitionInfoMap[partitionId] =
                new PartitionInfo(partitionInfo._fullyReplicatedServers, partitionInfo._segments, segments);
          } else {
            partitionsWithoutInfo.add(partitionId);
          }
        }
        int numSegments = excludedNewSegments.size();
        LOGGER.info("Excluded {} new segments: {}... without all replicas available in table: {}", numSegments,
            numSegments <= 10 ? excludedNewSegments : excludedNewSegments.subList(0, 10) + "...", _tableNameWithType);
        if (!partitionsWithoutInfo.isEmpty()) {
          // An unmodifiable view rather than Set.copyOf(): it enforces the accessor's effectively-immutable contract
          // and keeps the sorted iteration order.
          partitionsWithOnlyDeferredSegments = Collections.unmodifiableSet(partitionsWithoutInfo);
          int numAffectedPartitions = partitionsWithoutInfo.size();
          List<Integer> partitionsToLog = new ArrayList<>(partitionsWithoutInfo);
          LOGGER.warn("Found {} partitions: {} without partition info because all their segments are new segments "
                  + "without all replicas available in table: {}", numAffectedPartitions,
              numAffectedPartitions <= 10 ? partitionsToLog : partitionsToLog.subList(0, 10) + "...",
              _tableNameWithType);
        }
      }
    }
    _nextNewSegmentExpirationTimeMs = nextNewSegmentExpirationTimeMs;
    _tablePartitionReplicatedServersInfo =
        new TablePartitionReplicatedServersInfo(_tableNameWithType, _partitionColumn, _partitionFunctionName,
            _numPartitions, partitionInfoMap, segmentsWithInvalidPartition, partitionsWithOnlyDeferredSegments);
  }

  /// Returns the time after which a segment created at `creationTimeMs` is no longer new, i.e. the last time at which
  /// [InstanceSelector#isNewSegment] still returns `true` for it. Saturates instead of overflowing.
  private long getNewSegmentExpirationTimeMs(long creationTimeMs) {
    return creationTimeMs > Long.MAX_VALUE - _newSegmentExpirationMs ? Long.MAX_VALUE
        : creationTimeMs + _newSegmentExpirationMs;
  }

  private void computeTablePartitionInfo() {
    List<List<String>> segmentsByPartition = new ArrayList<>();
    for (int i = 0; i < _numPartitions; i++) {
      segmentsByPartition.add(new ArrayList<>());
    }
    List<String> segmentsWithInvalidPartition = new ArrayList<>();
    PartitionFunction commonFunction = null;
    boolean consistent = !_segmentInfoMap.isEmpty();
    for (Map.Entry<String, SegmentInfo> entry : _segmentInfoMap.entrySet()) {
      String segment = entry.getKey();
      SegmentInfo segmentInfo = entry.getValue();
      PartitionFunction function = segmentInfo._partitionFunction;
      if (commonFunction == null) {
        commonFunction = function;
      }
      consistent = consistent && function != null && function.equals(commonFunction);
      int partitionId = segmentInfo._partitionId;
      if (partitionId < 0) {
        segmentsWithInvalidPartition.add(segment);
      } else if (partitionId < segmentsByPartition.size()) {
        segmentsByPartition.get(partitionId).add(segment);
      } else {
        LOGGER.warn("Found segment: {} with partitionId: {} larger than numPartitions: {} in table: {}",
            segment, partitionId, _numPartitions, _tableNameWithType);
        segmentsWithInvalidPartition.add(segment);
      }
    }
    if (!segmentsWithInvalidPartition.isEmpty()) {
      int numSegments = segmentsWithInvalidPartition.size();
      LOGGER.warn("(table-partition-info) Found {} segments: {} with invalid partition in table: {}", numSegments,
          numSegments <= 10 ? segmentsWithInvalidPartition : segmentsWithInvalidPartition.subList(0, 10) + "...",
          _tableNameWithType);
    }
    _tablePartitionInfo =
        new TablePartitionInfo(_tableNameWithType, _partitionColumn, _partitionFunctionName, _numPartitions,
            segmentsByPartition, segmentsWithInvalidPartition, consistent && segmentsWithInvalidPartition.isEmpty());
  }

  private static class SegmentInfo {
    int _partitionId;
    @Nullable
    PartitionFunction _partitionFunction;
    long _creationTimeMs;
    List<String> _onlineServers;
    /// Servers the ideal state assigns the segment to in ONLINE or CONSUMING state; empty when the ideal state does
    /// not list it, or lists it only in other states (e.g. OFFLINE while it is being dropped).
    List<String> _assignedServers;

    SegmentInfo(SegmentPartitionInfo partitionInfo, long creationTimeMs, List<String> onlineServers,
        List<String> assignedServers) {
      updateMetadata(partitionInfo, creationTimeMs);
      _onlineServers = onlineServers;
      _assignedServers = assignedServers;
    }

    private boolean updateMetadata(SegmentPartitionInfo info, long creationTimeMs) {
      int partitionId = info == SegmentPartitionUtils.INVALID_PARTITION_INFO
          ? INVALID_PARTITION_ID
          : info.getPartitions().iterator().next();
      PartitionFunction function = comparableFunction(info.getPartitionFunction());
      boolean changed = _partitionId != partitionId || _creationTimeMs != creationTimeMs
          || !Objects.equals(_partitionFunction, function);
      _partitionId = partitionId;
      _partitionFunction = function;
      _creationTimeMs = creationTimeMs;
      return changed;
    }

    /// These built-ins persist their hash settings and implement value equality. HashCode, Modulo and ByteArray
    /// historically omitted their normalizer from segment metadata. For at most two partitions every normalizer
    /// gives the same valid id (parity for two), so that missing setting cannot change group placement.
    /// Plugin functions need an explicit contract for grouping on stored values and for settings persisted by older
    /// segments before they can opt in. Value equality alone only compares the reconstructed functions.
    @Nullable
    private static PartitionFunction comparableFunction(@Nullable PartitionFunction function) {
      if (function == null) {
        return null;
      }
      Class<?> type = function.getClass();
      if (type == MurmurPartitionFunction.class || type == Murmur3PartitionFunction.class
          || type == FnvPartitionFunction.class) {
        return function;
      }
      if (function.getNumPartitions() <= 2 && (type == HashCodePartitionFunction.class
          || type == ModuloPartitionFunction.class || type == ByteArrayPartitionFunction.class)) {
        return function;
      }
      return null;
    }

    /// Whether every server the ideal state assigns the segment to has it online, i.e. it is not still coming up.
    ///
    /// Compares the server sets rather than their sizes: the ideal state and external view are updated independently,
    /// so during a reassignment the external view can still list a server the ideal state has dropped, matching the
    /// assigned count while an assigned replica is still down. An empty assignment returns false, which keeps
    /// deferring a segment whose readiness cannot be judged -- the behaviour before assignments were tracked.
    boolean hasAllAssignedReplicasOnline() {
      //noinspection SlowListContainsAll
      return !_assignedServers.isEmpty() && _onlineServers.containsAll(_assignedServers);
    }
  }
}
