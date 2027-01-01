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
package org.apache.pinot.core.data.manager.offline;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.utils.SegmentUtils;
import org.apache.pinot.core.data.manager.BaseTableDataManager;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManagerFactory;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.local.utils.tablestate.TableStateUtils;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;


/// Table data manager for OFFLINE table.
///
/// For upsert, a segment add or replace also takes the snapshot and removes expired keys of its partition, once all
/// segments of that partition are loaded. Removing a key before an older row of it loads would make that row valid.
@ThreadSafe
public class OfflineTableDataManager extends BaseTableDataManager {
  private final BooleanSupplier _isServerReadyToServeQueries;
  private final Map<Integer, Object> _upsertPartitionLocks = new ConcurrentHashMap<>();
  // Partitions of segments not loaded yet, to read each from ZK once. Removed once the segment is loaded.
  private final Map<String, Integer> _loadingSegmentPartitions = new ConcurrentHashMap<>();
  // Whether each upsert partition is blocked by a segment not loaded, to warn once and to remove its gauge on shutdown
  private final Map<Integer, Boolean> _blockedUpsertPartitions = new ConcurrentHashMap<>();

  /// Without the readiness check, segments added at startup also run the loaded check.
  public OfflineTableDataManager() {
    this(() -> true);
  }

  /// @param isServerReadyToServeQueries whether the server finished loading segments at startup
  public OfflineTableDataManager(BooleanSupplier isServerReadyToServeQueries) {
    _isServerReadyToServeQueries = isServerReadyToServeQueries;
  }

  @Override
  protected void doInit() {
    Pair<TableConfig, Schema> tableConfigAndSchema = getCachedTableConfigAndSchema();
    TableConfig tableConfig = tableConfigAndSchema.getLeft();
    Schema schema = tableConfigAndSchema.getRight();
    if (tableConfig.isUpsertEnabled()) {
      _tableUpsertMetadataManager =
          TableUpsertMetadataManagerFactory.create(_instanceDataManagerConfig.getUpsertConfig(), tableConfig, schema,
              this, _segmentOperationsThrottlerSet);
    }
  }

  @Override
  protected void doStart() {
  }

  @Override
  protected void doShutdown() {
    if (_tableUpsertMetadataManager != null) {
      _tableUpsertMetadataManager.stop();
    }
    releaseAndRemoveAllSegments();
    if (_tableUpsertMetadataManager != null) {
      try {
        _tableUpsertMetadataManager.close();
      } catch (IOException e) {
        _logger.warn("Caught exception while closing upsert metadata manager", e);
      }
    }
    for (Integer partitionId : _blockedUpsertPartitions.keySet()) {
      _serverMetrics.removePartitionGauge(_tableNameWithType, partitionId, ServerGauge.UPSERT_PARTITION_BLOCKED);
    }
  }

  protected void doAddOnlineSegment(String segmentName)
      throws Exception {
    SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
    IndexLoadingConfig indexLoadingConfig = getCachedIndexLoadingConfig().withSegmentTier(zkMetadata.getTier());
    handleUpsertPreload(zkMetadata, indexLoadingConfig);
    SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
    if (segmentDataManager == null) {
      addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    } else if (hasUninitializedUpsertMetadata(segmentDataManager)) {
      reloadUninitializedUpsertSegment(segmentDataManager, zkMetadata, indexLoadingConfig);
    } else {
      replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, indexLoadingConfig);
    }
  }

  @Override
  protected void doAddSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata,
      boolean rebuildUpsertMetadata) {
    if (isUpsertEnabled()) {
      handleUpsert(immutableSegment, zkMetadata, rebuildUpsertMetadata);
      return;
    }
    super.doAddSegment(immutableSegment, zkMetadata, rebuildUpsertMetadata);
  }

  @Override
  protected void onUpsertSegmentAdded(int partitionId, PartitionUpsertMetadataManager partitionUpsertMetadataManager) {
    UpsertContext context = partitionUpsertMetadataManager.getContext();
    if ((!context.isSnapshotEnabled() && context.getMetadataTTL() <= 0 && context.getDeletedKeysTTL() <= 0)
        || !_isServerReadyToServeQueries.getAsBoolean()) {
      return;
    }
    try {
      if (_shutDown) {
        return;
      }
      boolean blocked = !arePartitionSegmentsLoaded(partitionId);
      Boolean wasBlocked = _blockedUpsertPartitions.put(partitionId, blocked);
      if (blocked && !Boolean.TRUE.equals(wasBlocked)) {
        _logger.warn("Upsert snapshot and removal of expired primary keys are blocked for partition: {} until all its "
            + "segments are loaded", partitionId);
      }
      _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, partitionId, ServerGauge.UPSERT_PARTITION_BLOCKED,
          blocked ? 1 : 0);
      if (blocked) {
        return;
      }
      synchronized (_upsertPartitionLocks.computeIfAbsent(partitionId, k -> new Object())) {
        partitionUpsertMetadataManager.takeSnapshotAndRemoveExpiredPrimaryKeys();
      }
    } catch (Exception e) {
      // Don't fail the add. The next add retries.
      _logger.warn("Caught exception while taking upsert snapshot or removing expired primary keys for partition: {}",
          partitionId, e);
    }
  }

  /// Returns whether all ONLINE segments of the partition on this server are loaded. A segment with an unknown
  /// partition blocks all partitions.
  private boolean arePartitionSegmentsLoaded(int partitionId) {
    List<String> segments =
        TableStateUtils.getSegmentsInGivenStateForThisInstance(_helixManager, _tableNameWithType,
            SegmentStateModel.ONLINE);
    if (segments.isEmpty()) {
      return false;
    }
    // Drop the segments no longer assigned to this server
    _loadingSegmentPartitions.keySet().retainAll(new HashSet<>(segments));
    for (String segmentName : segments) {
      if (_segmentDataManagerMap.get(segmentName) instanceof ImmutableSegmentDataManager segmentDataManager
          && segmentDataManager.isPartitionMetadataInitialized()) {
        _loadingSegmentPartitions.remove(segmentName);
        continue;
      }
      Integer segmentPartitionId = _loadingSegmentPartitions.get(segmentName);
      if (segmentPartitionId == null) {
        // Read ZK outside the map's lock
        try {
          segmentPartitionId = SegmentUtils.getSegmentPartitionId(segmentName, _tableNameWithType, _helixManager, null);
        } catch (Exception e) {
          _logger.warn("Failed to read the partition of segment: {}", segmentName, e);
        }
        if (segmentPartitionId == null) {
          _logger.warn("Skipping upsert snapshot and removal of expired primary keys for all partitions until "
              + "segment: {} with unknown partition is loaded", segmentName);
          return false;
        }
        _loadingSegmentPartitions.putIfAbsent(segmentName, segmentPartitionId);
      }
      if (segmentPartitionId == partitionId) {
        _logger.info("Skipping upsert snapshot and removal of expired primary keys for partition: {} until segment: "
            + "{} is loaded", partitionId, segmentName);
        return false;
      }
    }
    return true;
  }

  @Override
  public void addConsumingSegment(String segmentName) {
    throw new UnsupportedOperationException("Cannot add CONSUMING segment to OFFLINE table");
  }
}
