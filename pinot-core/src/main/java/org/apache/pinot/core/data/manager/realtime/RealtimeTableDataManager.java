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
package org.apache.pinot.core.data.manager.realtime;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalNotification;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.Lock;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.Utils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.restlet.resources.SegmentErrorInfo;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.SegmentUtils;
import org.apache.pinot.core.data.manager.BaseTableDataManager;
import org.apache.pinot.core.data.manager.offline.ImmutableSegmentDataManager;
import org.apache.pinot.core.util.PeerServerSegmentFinder;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.dedup.PartitionDedupMetadataManager;
import org.apache.pinot.segment.local.dedup.TableDedupMetadataManager;
import org.apache.pinot.segment.local.dedup.TableDedupMetadataManagerFactory;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentStatsHistory;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.virtualcolumn.VirtualColumnProviderFactory;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManagerFactory;
import org.apache.pinot.segment.local.utils.SchemaUtils;
import org.apache.pinot.segment.local.utils.tablestate.TableStateUtils;
import org.apache.pinot.segment.local.utils.tablestate.TableStateUtils.ReadinessSnapshot;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.apache.pinot.spi.stream.StreamMetadataProvider;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.retry.AttemptsExceededException;
import org.apache.pinot.spi.utils.retry.RetriableOperationException;


@ThreadSafe
public class RealtimeTableDataManager extends BaseTableDataManager {
  private SegmentBuildTimeLeaseExtender _leaseExtender;
  private RealtimeSegmentStatsHistory _statsHistory;
  private final Semaphore _segmentBuildSemaphore;

  // Maintains a map from partition id to consumer coordinator. The consumer coordinator uses a semaphore to ensure that
  // exactly one PartitionConsumer instance consumes from any stream partition.
  // In some streams, it's possible that having multiple consumers (with the same consumer name on the same host)
  // consuming from the same stream partition can lead to bugs.
  // We use semaphore of 1 permit instead of lock because the semaphore is shared across multiple threads, and it can be
  // released by a different thread than the one that acquired it. There is no out-of-box Lock implementation that
  // allows releasing the lock from a different thread.
  // The consumer coordinators will stay in the map even if the consuming partitions moved to a different server. We
  // expect a small number of consumer coordinators, so it should be fine to not remove them.
  private final Map<Integer, ConsumerCoordinator> _partitionIdToConsumerCoordinatorMap = new ConcurrentHashMap<>();
  // The old name of the stats file used to be stats.ser which we changed when we moved all packages
  // from com.linkedin to org.apache because of not being able to deserialize the old files using the newer classes
  private static final String STATS_FILE_NAME = "segment-stats.ser";
  private static final String CONSUMERS_DIR = "consumers";

  // Topics tend to have similar cardinality for values across partitions consumed during the same time.
  // Multiple partitions of a topic are likely to be consumed in each server, and these will tend to
  // transition from CONSUMING to ONLINE at roughly the same time. So, if we include statistics from
  // all partitions in the RealtimeSegmentStatsHistory we will over-weigh the most recent partition,
  // and cause spikes in memory allocation for dictionary. It is best to consider one partition as a sample
  // amongst the partitions that complete at the same time.
  //
  // It is not predictable which partitions, or how many partitions get allocated to a single server,
  // but it is likely that a partition takes more than half an hour to consume a full segment. So we set
  // the minimum interval between updates to RealtimeSegmentStatsHistory as 30 minutes. This way it is
  // likely that we get fresh data each time instead of multiple copies of roughly same data.
  private static final int MIN_INTERVAL_BETWEEN_STATS_UPDATES_MINUTES = 30;

  public static final long READY_TO_CONSUME_DATA_CHECK_INTERVAL_MS = TimeUnit.SECONDS.toMillis(5);
  private static final long READY_TO_CONSUME_DATA_CHECK_INTERVAL_NS =
      TimeUnit.MILLISECONDS.toNanos(READY_TO_CONSUME_DATA_CHECK_INTERVAL_MS);

  public static final long DEFAULT_SEGMENT_DOWNLOAD_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(10); // 10 minutes
  public static final long SLEEP_INTERVAL_MS = 30000; // 30 seconds sleep interval
  @Deprecated
  private static final String SEGMENT_DOWNLOAD_TIMEOUT_MINUTES = "segmentDownloadTimeoutMinutes";
  private static final Duration STREAM_METADATA_PROVIDER_CACHE_TTL = Duration.ofMinutes(10);

  protected Cache<String, StreamMetadataProvider> _streamMetadataProviderCache;

  // Share rejection checks across waiting consumers. Both fields are guarded by _readinessSnapshotLock.
  private final Object _readinessSnapshotLock = new Object();
  private ReadinessSnapshot _readinessSnapshot;
  private long _readinessSnapshotTimeNs;

  private final BooleanSupplier _isServerReadyToConsumeData;
  private final BooleanSupplier _isServerReadyToServeQueries;
  private final ServerIngestionOomProtectionManager.ServerThrottleState _serverIngestionOomProtectionThrottleState;

  // Object to track ingestion delay for all partitions
  private IngestionDelayTracker _ingestionDelayTracker;

  private TableDedupMetadataManager _tableDedupMetadataManager;
  private ServerIngestionOomProtectionManager _serverIngestionOomProtectionManager;
  private boolean _enforceConsumptionInOrder = false;

  public RealtimeTableDataManager(Semaphore segmentBuildSemaphore) {
    this(segmentBuildSemaphore, () -> true);
  }

  public RealtimeTableDataManager(Semaphore segmentBuildSemaphore, BooleanSupplier isServerReadyToServeQueries) {
    this(segmentBuildSemaphore, () -> true, isServerReadyToServeQueries,
        // Test/legacy: per-instance non-shared unregistered throttle; ignores cluster config; prod uses startup state.
        ServerIngestionOomProtectionManager.createServerThrottleState(null, ServerMetrics.get()));
  }

  /// @param isServerReadyToConsumeData returns `false` when consuming-segment ingestion should be held off
  ///     (e.g. while the server is still draining startup-time work). Each consuming segment checks this gate at the
  ///     entry of its consumer thread; once the gate clears, it is not consulted again for that segment.
  public RealtimeTableDataManager(Semaphore segmentBuildSemaphore, BooleanSupplier isServerReadyToConsumeData,
      BooleanSupplier isServerReadyToServeQueries,
      ServerIngestionOomProtectionManager.ServerThrottleState serverIngestionOomProtectionThrottleState) {
    _segmentBuildSemaphore = segmentBuildSemaphore;
    _isServerReadyToConsumeData = isServerReadyToConsumeData;
    _isServerReadyToServeQueries = isServerReadyToServeQueries;
    _serverIngestionOomProtectionThrottleState = serverIngestionOomProtectionThrottleState;
  }

  @Override
  protected void doInit() {
    _leaseExtender = SegmentBuildTimeLeaseExtender.getOrCreate(_instanceId, _serverMetrics, _tableNameWithType);
    // Tracks ingestion delay of all partitions being served for this table
    boolean periodicOffsetLagTrackingEnabled = _instanceDataManagerConfig.getConfig().getProperty(
        CommonConstants.Server.CONFIG_OF_PERIODIC_OFFSET_LAG_TRACKING_ENABLED,
        CommonConstants.Server.DEFAULT_PERIODIC_OFFSET_LAG_TRACKING_ENABLED);
    _ingestionDelayTracker = new IngestionDelayTracker(_serverMetrics, _tableNameWithType, this,
        periodicOffsetLagTrackingEnabled);
    File statsFile = new File(_tableDataDir, STATS_FILE_NAME);
    try {
      _statsHistory = RealtimeSegmentStatsHistory.deserializeFrom(statsFile);
    } catch (IOException | ClassNotFoundException e) {
      _logger.error("Caught exception while reading stats history from: {}", statsFile.getAbsolutePath(), e);
      File savedFile = new File(_tableDataDir, STATS_FILE_NAME + "." + UUID.randomUUID());
      try {
        FileUtils.moveFile(statsFile, savedFile);
      } catch (IOException e1) {
        _logger.error("Could not move {} to {}", statsFile.getAbsolutePath(), savedFile.getAbsolutePath(), e1);
        throw new RuntimeException(e);
      }
      _logger.warn("Saved unreadable {} into {}. Creating a fresh instance", statsFile.getAbsolutePath(),
          savedFile.getAbsolutePath());
      try {
        _statsHistory = RealtimeSegmentStatsHistory.deserializeFrom(statsFile);
      } catch (Exception e2) {
        Utils.rethrowException(e2);
      }
    }
    _statsHistory.setMinIntervalBetweenUpdatesMillis(
        TimeUnit.MILLISECONDS.convert(MIN_INTERVAL_BETWEEN_STATS_UPDATES_MINUTES, TimeUnit.MINUTES));

    String consumerDirPath = getConsumerDir();
    File consumerDir = new File(consumerDirPath);
    if (consumerDir.exists()) {
      File[] segmentFiles = consumerDir.listFiles((dir, name) -> !name.equals(STATS_FILE_NAME));
      Preconditions.checkState(segmentFiles != null, "Failed to list segment files from consumer dir: %s for table: %s",
          consumerDirPath, _tableNameWithType);
      for (File file : segmentFiles) {
        if (FileUtils.deleteQuietly(file)) {
          _logger.info("Deleted old file {}", file.getAbsolutePath());
        } else {
          _logger.error("Cannot delete file {}", file.getAbsolutePath());
        }
      }
    }

    // Set up dedup/upsert metadata manager
    // NOTE: Dedup/upsert has to be set up when starting the server. Changing the table config without restarting the
    //       server won't enable/disable them on the fly.
    Pair<TableConfig, Schema> tableConfigAndSchema = getCachedTableConfigAndSchema();
    TableConfig tableConfig = tableConfigAndSchema.getLeft();
    Schema schema = tableConfigAndSchema.getRight();
    if (tableConfig.isDedupEnabled()) {
      _tableDedupMetadataManager =
          TableDedupMetadataManagerFactory.create(_instanceDataManagerConfig.getDedupConfig(), tableConfig, schema,
              this, _segmentOperationsThrottlerSet);
    }
    if (tableConfig.isUpsertEnabled()) {
      Preconditions.checkState(_tableDedupMetadataManager == null,
          "Dedup and upsert cannot be both enabled for table: %s", _tableNameWithType);
      _tableUpsertMetadataManager =
          TableUpsertMetadataManagerFactory.create(_instanceDataManagerConfig.getUpsertConfig(), tableConfig, schema,
              this, _segmentOperationsThrottlerSet);
    }

    _enforceConsumptionInOrder = isEnforceConsumptionInOrder();
    _streamMetadataProviderCache = getStreamMetadataProviderCache();

    _serverIngestionOomProtectionManager = new ServerIngestionOomProtectionManager(
        () -> getCachedTableConfigAndSchema().getLeft(), () -> isUpsertEnabled() || isDedupEnabled(),
        _serverIngestionOomProtectionThrottleState);
  }

  /// Checks the assigned history again for each consumer, including partitions added after table initialization.
  /// The consumer thread polls this supplier before acquiring its permit, so segment loading is never blocked by it.
  /// TODO: Coordinate history removal (e.g. RESET or manual delete) with an already running consumer. This startup
  /// check does not prevent later removal from discarding a key's base value before its next partial update.
  @VisibleForTesting
  BooleanSupplier createReadyToConsumeDataSupplier(LLCSegmentName llcSegmentName) {
    if (!requiresHistoryForConsumption()) {
      return _isServerReadyToConsumeData;
    }
    long consumerCreationTimeNs = readinessCheckTimeNs();
    return () -> {
      if (!_isServerReadyToConsumeData.getAsBoolean()) {
        return false;
      }
      try {
        return isReadyToConsume(llcSegmentName, consumerCreationTimeNs);
      } catch (Exception e) {
        // Helix and its ZooKeeper client fail with several exception types. The consumer has not read anything yet, so
        // a failed check only delays it.
        _logger.warn("Failed to check readiness for segment: {}, will retry", llcSegmentName, e);
        return false;
      }
    };
  }

  /// Dedup and order-sensitive upsert modes need their assigned history before admitting a consumer.
  boolean requiresHistoryForConsumption() {
    return isDedupEnabled()
        || (_tableUpsertMetadataManager != null
            && _tableUpsertMetadataManager.getContext().isTableTypeInconsistentDuringConsumption());
  }

  private boolean isReadyToConsume(LLCSegmentName consumer, long consumerCreationTimeNs) {
    ReadinessSnapshot snapshot;
    synchronized (_readinessSnapshotLock) {
      long nowNs = readinessCheckTimeNs();
      if (_readinessSnapshot == null
          || _readinessSnapshotTimeNs - consumerCreationTimeNs < 0
          || nowNs - _readinessSnapshotTimeNs >= READY_TO_CONSUME_DATA_CHECK_INTERVAL_NS) {
        // A new consumer must see its own assignment. Record the read's start time, not its completion time.
        snapshot = TableStateUtils.getReadinessSnapshot(_helixManager, _tableNameWithType,
            this::isPartitionMetadataInitialized);
        _readinessSnapshot = snapshot;
        _readinessSnapshotTimeNs = nowNs;
        return snapshot.isReadyToConsume(consumer, this::isPartitionMetadataInitialized, true);
      }
      snapshot = _readinessSnapshot;
    }
    // Local completion can clear a cached rejection immediately, without waiting for the next ZooKeeper poll.
    // A cached success must never authorize consumption: assignment, current state, or partition metadata may change.
    return snapshot.isReadyToConsume(consumer, this::isPartitionMetadataInitialized)
        && TableStateUtils.isReadyToConsume(_helixManager, _tableNameWithType, consumer,
            this::isPartitionMetadataInitialized);
  }

  private boolean isPartitionMetadataInitialized(String segmentName) {
    SegmentDataManager manager = _segmentDataManagerMap.get(segmentName);
    // Pauseless release publishes completed mutable metadata; ordinary rollover publishes a ready immutable manager
    // before releasing the permit. Mere immutable presence is insufficient because initial upsert loading registers
    // the manager before its metadata is populated. Always inspect the currently registered manager.
    return manager instanceof RealtimeSegmentDataManager realtime && realtime.hasReleasedConsumerSemaphore()
        || manager instanceof ImmutableSegmentDataManager immutable && immutable.isPartitionMetadataInitialized();
  }

  @VisibleForTesting
  long readinessCheckTimeNs() {
    return System.nanoTime();
  }

  @VisibleForTesting
  protected Cache<String, StreamMetadataProvider> getStreamMetadataProviderCache() {
    return CacheBuilder.newBuilder()
        .expireAfterAccess(STREAM_METADATA_PROVIDER_CACHE_TTL)
        .removalListener((RemovalNotification<String, StreamMetadataProvider> notification) -> {
          StreamMetadataProvider provider = notification.getValue();
          if (provider != null) {
            try {
              provider.close();
            } catch (Exception e) {
              LOGGER.warn("Failed to close StreamMetadataProvider for key {}", notification.getKey(), e);
            }
          }
        })
        .build();
  }

  @Override
  protected void doStart() {
  }

  @Override
  protected void doShutdown() {
    // Make sure we do metric cleanup when we shut down the table.
    // Do this first, so we do not show ingestion lag during shutdown. A failure here must not skip releasing the
    // segments below, which is what stops the table's consumers.
    try {
      _ingestionDelayTracker.shutdown();
    } catch (Exception e) {
      _logger.error("Caught exception while shutting down the ingestion delay tracker", e);
    }
    // The tracker leaves the caller's interrupt set when its bounded wait is interrupted. Releasing the segments waits
    // on an executor, and that wait gives up at once under an interrupt and drops the queued offloads, which would
    // leave consuming segments running after the table is gone. So run the cleanup with the interrupt cleared and
    // restore it afterwards.
    boolean interrupted = Thread.interrupted();
    try {
      releaseSegmentsAndStopLeaseExtender();
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void releaseSegmentsAndStopLeaseExtender() {
    if (_tableUpsertMetadataManager != null || _tableDedupMetadataManager != null) {
      // Stop the upsert metadata manager first to prevent removing metadata when destroying segments
      if (_tableUpsertMetadataManager != null) {
        _tableUpsertMetadataManager.stop();
      }
      if (_tableDedupMetadataManager != null) {
        _tableDedupMetadataManager.stop();
      }
      releaseAndRemoveAllSegments();
      try {
        if (_tableUpsertMetadataManager != null) {
          _tableUpsertMetadataManager.close();
        }
        if (_tableDedupMetadataManager != null) {
          _tableDedupMetadataManager.close();
        }
      } catch (IOException e) {
        _logger.warn("Caught exception while closing upsert metadata manager", e);
      }
    } else {
      releaseAndRemoveAllSegments();
    }
    if (_leaseExtender != null) {
      _leaseExtender.shutDown();
    }
  }

  /// Updates the ingestion metrics for the given partition.
  ///
  /// @param segmentName                      name of the consuming segment
  /// @param partitionId                      partition id of the consuming segment (directly passed in to avoid parsing
  ///                                         the segment name)
  /// @param ingestionTimeMs                  ingestion time of the last consumed message (from
  ///                                         [org.apache.pinot.spi.stream.StreamMessageMetadata])
  /// @param firstStreamIngestionTimeMs ingestion time of the last consumed message in the first stream (from
  /// [org.apache.pinot.spi.stream.StreamMessageMetadata])
  /// @param currentOffset                    offset of the last consumed message (from
  ///                                         [org.apache.pinot.spi.stream.StreamMessageMetadata])
  public void updateIngestionMetrics(String segmentName, int partitionId, long ingestionTimeMs,
      long firstStreamIngestionTimeMs, @Nullable StreamPartitionMsgOffset currentOffset) {
    _ingestionDelayTracker.updateMetrics(segmentName, partitionId, ingestionTimeMs, firstStreamIngestionTimeMs,
        currentOffset);
  }

  /// Returns the ingestion time of the last consumed message for the partition of the given segment. Returns
  /// `Long.MIN_VALUE` when it is not available.
  public long getPartitionIngestionTimeMs(String segmentName) {
    return _ingestionDelayTracker.getPartitionIngestionTimeMs(new LLCSegmentName(segmentName).getPartitionGroupId());
  }

  /// Removes the ingestion metrics for the partition of the given segment, and also ignores the updates from the given
  /// segment. This is useful when we want to stop tracking the ingestion delay for a partition when the segment might
  /// still be consuming, e.g. when the new consuming segment is created on a different server.
  public void removeIngestionMetrics(String segmentName) {
    _ingestionDelayTracker.stopTrackingPartition(segmentName);
  }

  /// Method to handle CONSUMING -> DROPPED segment state transitions:
  /// We stop tracking partitions whose segments are dropped.
  ///
  /// @param segmentName name of segment which is transitioning state.
  @Override
  public void onConsumingToDropped(String segmentName) {
    // NOTE: No need to mark segment ignored here because it should have already been dropped.
    _ingestionDelayTracker.stopTrackingPartition(new LLCSegmentName(segmentName).getPartitionGroupId());
  }

  /// Method to handle CONSUMING -> OFFLINE segment state transitions:
  /// We stop tracking partitions whose segments are going OFFLINE. The reason is that offline segments are not queried.
  /// So ingestion delay for the offline replicas are not relevant. If there are more replicas with offline state,
  /// replica up metric will determine the severity of the issue.
  ///
  /// @param segmentName name of segment for which the state change is being handled
  @Override
  public void onConsumingToOffline(String segmentName) {
    _ingestionDelayTracker.stopTrackingPartition(segmentName);
  }

  /// Returns thread safe StreamMetadataProvider which is shared across different callers.
  public StreamMetadataProvider getStreamMetadataProvider(RealtimeSegmentDataManager realtimeSegmentDataManager) {
    String tableStreamName = realtimeSegmentDataManager.getTableStreamName();
    StreamConsumerFactory streamConsumerFactory = realtimeSegmentDataManager.getStreamConsumerFactory();
    try {
      return _streamMetadataProviderCache.get(tableStreamName,
          () -> streamConsumerFactory.createStreamMetadataProvider(tableStreamName, true));
    } catch (ExecutionException e) {
      LOGGER.error("Failed to get stream metadata provider for tableStream: {}", tableStreamName);
      throw new RuntimeException(e);
    }
  }

  /// Returns all partitionGroupIds for the partitions hosted by this server for current table.
  /// @apiNote this involves Zookeeper read and should not be used frequently due to efficiency concerns.
  public Set<Integer> getHostedPartitionsGroupIds() {
    Set<Integer> partitionsHostedByThisServer = new HashSet<>();
    List<String> segments = TableStateUtils.getSegmentsInGivenStateForThisInstance(_helixManager, _tableNameWithType,
        CommonConstants.Helix.StateModel.SegmentStateModel.CONSUMING);
    for (String segmentNameStr : segments) {
      LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
      partitionsHostedByThisServer.add(segmentName.getPartitionGroupId());
    }
    return partitionsHostedByThisServer;
  }

  public RealtimeSegmentStatsHistory getStatsHistory() {
    return _statsHistory;
  }

  public Semaphore getSegmentBuildSemaphore() {
    return _segmentBuildSemaphore;
  }

  public String getConsumerDir() {
    File consumerDir = getConsumerDirPath();
    if (!consumerDir.exists()) {
      if (!consumerDir.mkdirs()) {
        _logger.error("Failed to create consumer directory {}", consumerDir.getAbsolutePath());
      }
    }

    return consumerDir.getAbsolutePath();
  }

  public File getConsumerDirPath() {
    String consumerDirPath = _instanceDataManagerConfig.getConsumerDir();
    File consumerDir;
    // If a consumer directory has been configured, use it to create a per-table path under the consumer dir.
    // Otherwise, create a sub-dir under the table-specific data director and use it for consumer mmaps
    if (consumerDirPath != null) {
      consumerDir = new File(consumerDirPath, _tableNameWithType);
    } else {
      consumerDirPath = _tableDataDir + File.separator + CONSUMERS_DIR;
      consumerDir = new File(consumerDirPath);
    }
    return consumerDir;
  }

  public boolean isDedupEnabled() {
    return _tableDedupMetadataManager != null;
  }

  public boolean isPartialUpsertEnabled() {
    return _tableUpsertMetadataManager != null
        && _tableUpsertMetadataManager.getContext().getUpsertMode() == UpsertConfig.Mode.PARTIAL;
  }

  private void handleSegmentPreload(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig) {
    // Today a table can use either upsert or dedup but not both at the same time, so preloading is done by either the
    // upsert manager or the dedup manager.
    // TODO: if a table can enable both dedup and upsert in the future, we need to revisit the preloading logic here,
    //       as we can only preload segments once but have to restore metadata for both dedup and upsert managers.
    handleUpsertPreload(zkMetadata, indexLoadingConfig);
    handleDedupPreload(zkMetadata, indexLoadingConfig);
  }

  /// Handles dedup preload if the dedup preload is enabled.
  private void handleDedupPreload(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig) {
    if (_tableDedupMetadataManager == null || !_tableDedupMetadataManager.getContext().isPreloadEnabled()) {
      return;
    }
    Integer partitionId = SegmentUtils.getSegmentPartitionId(zkMetadata, null);
    Preconditions.checkState(partitionId != null,
        "Failed to get partition id for segment: %s in dedup-enabled table: %s", zkMetadata.getSegmentName(),
        _tableNameWithType);
    PartitionDedupMetadataManager partitionManager;
    synchronized (_segmentDataManagerMap) {
      Preconditions.checkState(!_shutDown, "Table data manager is already shut down, cannot preload table: %s",
          _tableNameWithType);
      partitionManager = _tableDedupMetadataManager.getOrCreatePartitionManager(partitionId);
    }
    partitionManager.preloadSegments(indexLoadingConfig);
  }

  protected void doAddOnlineSegment(String segmentName)
      throws Exception {
    SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
    Preconditions.checkState(zkMetadata.getStatus() != Status.IN_PROGRESS,
        "Segment: %s of table: %s is not committed, cannot make it ONLINE", segmentName, _tableNameWithType);
    IndexLoadingConfig indexLoadingConfig = getCachedIndexLoadingConfig().withSegmentTier(zkMetadata.getTier());
    handleSegmentPreload(zkMetadata, indexLoadingConfig);
    SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
    if (segmentDataManager == null) {
      addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    } else if (segmentDataManager instanceof RealtimeSegmentDataManager) {
      _logger.info("Changing segment: {} from CONSUMING to ONLINE", segmentName);
      // Table shutdown can drain and release the consuming segment while this thread catches it up or builds it.
      // Hold a reference for the transition so the mutable segment is destroyed by the last release rather than
      // underneath the build; shutdown still offloads it without waiting for the transition to finish.
      Preconditions.checkState(segmentDataManager.increaseReferenceCount(),
          "Table data manager is already shut down, cannot change segment: %s from CONSUMING to ONLINE in table: %s",
          segmentName, _tableNameWithType);
      try {
        ((RealtimeSegmentDataManager) segmentDataManager).goOnlineFromConsuming(zkMetadata);
      } finally {
        releaseSegment(segmentDataManager);
      }
    } else if (hasUninitializedUpsertMetadata(segmentDataManager)) {
      // Rebuild regardless of the commit status: the reload replaces the local copy only for a completed segment.
      reloadUninitializedUpsertSegment(segmentDataManager, zkMetadata, indexLoadingConfig);
    } else if (zkMetadata.getStatus().isCompleted()) {
      // For pauseless ingestion, the segment is marked ONLINE before it's built and before the COMMIT_END_METADATA
      // call completes.
      // The server should replace the segment only after the CRC is set by COMMIT_END_METADATA and the segment is
      // marked DONE.
      // This ensures the segment's download URL is available before discarding the locally built copy, preventing
      // data loss if COMMIT_END_METADATA fails.
      replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, indexLoadingConfig);
    }
    // Register the segment into the consumer coordinator if consumption order is enforced.
    if (_enforceConsumptionInOrder) {
      LLCSegmentName llcSegmentName = LLCSegmentName.of(segmentName);
      if (llcSegmentName != null) {
        getConsumerCoordinator(llcSegmentName.getPartitionGroupId()).register(llcSegmentName);
      }
    }
  }

  @Override
  public void addConsumingSegment(String segmentName)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot add CONSUMING segment: %s to table: %s", segmentName,
        _tableNameWithType);
    _logger.info("Adding CONSUMING segment: {}", segmentName);
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      doAddConsumingSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while adding CONSUMING segment", e));
      throw e;
    } finally {
      segmentLock.unlock();
    }
  }

  public Set<Integer> stopTrackingPartitionIngestionDelay(@Nullable Set<Integer> partitionIds) {
    if (CollectionUtils.isEmpty(partitionIds)) {
      return _ingestionDelayTracker.stopTrackingAllPartitions();
    }
    for (Integer partitionId: partitionIds) {
      _ingestionDelayTracker.stopTrackingPartition(partitionId);
    }
    return partitionIds;
  }

  private void doAddConsumingSegment(String segmentName)
      throws Exception {
    SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
    if (zkMetadata.getStatus().isCompleted()) {
      // NOTE:
      // 1. When segment is COMMITTING (for pauseless consumption), we still create the RealtimeSegmentDataManager
      //    because there is no guarantee that the segment will be committed soon. This way the slow server can still
      //    catch up.
      // 2. We do not throw exception here because the segment might have just been committed before the state
      //    transition is processed. We can skip adding this segment, and the segment will enter CONSUMING state in
      //    Helix, then we can rely on the following CONSUMING -> ONLINE state transition to add it.
      _logger.warn("Segment: {} is already completed, skipping adding it as CONSUMING segment", segmentName);
      return;
    }
    IndexLoadingConfig indexLoadingConfig = getCachedIndexLoadingConfig();
    LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
    int partitionGroupId = llcSegmentName.getPartitionGroupId();
    PartitionUpsertMetadataManager partitionUpsertMetadataManager;
    PartitionDedupMetadataManager partitionDedupMetadataManager;
    synchronized (_segmentDataManagerMap) {
      Preconditions.checkState(!_shutDown,
          "Table data manager is already shut down, cannot add CONSUMING segment: %s to table: %s", segmentName,
          _tableNameWithType);
      // Partition owners must be visible before shutdown stops/closes them. Preload and construction can be slow,
      // so run them outside this monitor and check admission again before publishing the segment.
      partitionUpsertMetadataManager = _tableUpsertMetadataManager != null
          ? _tableUpsertMetadataManager.getOrCreatePartitionManager(partitionGroupId)
          : null;
      partitionDedupMetadataManager = _tableDedupMetadataManager != null
          ? _tableDedupMetadataManager.getOrCreatePartitionManager(partitionGroupId)
          : null;
    }
    if (partitionUpsertMetadataManager != null && _tableUpsertMetadataManager.getContext().isPreloadEnabled()) {
      partitionUpsertMetadataManager.preloadSegments(indexLoadingConfig);
    }
    if (partitionDedupMetadataManager != null && _tableDedupMetadataManager.getContext().isPreloadEnabled()) {
      partitionDedupMetadataManager.preloadSegments(indexLoadingConfig);
    }
    beforeConsumingSegmentAdmissionRecheck(segmentName);
    synchronized (_segmentDataManagerMap) {
      // Shutdown does not wait for in-flight consuming adds, and after the table is deleted a same-name table can be
      // recreated over the same data directory. The per-segment lock (from the instance-wide SegmentLocks shared
      // across table data managers) keeps the recreated table's writers for this segment out until this add returns;
      // this re-check additionally aborts a stale add before it deletes the previous incarnation's leftover directory
      // or constructs a segment data manager that shutdown would only reject at publish time.
      Preconditions.checkState(!_shutDown,
          "Table data manager is already shut down, cannot add CONSUMING segment: %s to table: %s", segmentName,
          _tableNameWithType);
      SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
      if (segmentDataManager != null) {
        _logger.warn("Segment: {} ({}) already exists, skipping adding it as CONSUMING segment", segmentName,
            segmentDataManager instanceof RealtimeSegmentDataManager ? "CONSUMING" : "COMPLETED");
        return;
      }
    }

    _logger.info("Adding new CONSUMING segment: {}", segmentName);

    // Delete the segment directory if it already exists
    File segmentDir = new File(_indexDir, segmentName);
    FileUtils.deleteQuietly(segmentDir);

    TableConfig tableConfig = indexLoadingConfig.getTableConfig();
    Schema schema = indexLoadingConfig.getSchema();
    assert tableConfig != null && schema != null;
    // Clone a schema to avoid modifying the cached one
    schema = JsonUtils.jsonNodeToObject(schema.toJsonObject(), Schema.class);
    validate(tableConfig, schema);
    VirtualColumnProviderFactory.addBuiltInVirtualColumnsToSegmentSchema(schema, segmentName);
    setDefaultTimeValueIfInvalid(tableConfig, schema, zkMetadata);

    // Generates only one semaphore for every partition
    ConsumerCoordinator consumerCoordinator = getConsumerCoordinator(partitionGroupId);

    // Create the segment data manager and register it
    RealtimeSegmentDataManager realtimeSegmentDataManager =
        createRealtimeSegmentDataManager(zkMetadata, tableConfig, indexLoadingConfig, schema, llcSegmentName,
            consumerCoordinator, partitionUpsertMetadataManager, partitionDedupMetadataManager,
            createReadyToConsumeDataSupplier(llcSegmentName));
    // A segment can finish construction after table shutdown has drained the registered segments. Publish and start
    // it together so shutdown either owns its cleanup or rejects it before any consumer is started.
    // Query threads never take this monitor: they read the segment map lock-free and only take per-segment reference
    // counts and the upsert view locks. The upsert view locks acquired below (trackSegmentForUpsertView) are leaf
    // locks that never call back into the table data manager, so holding this monitor while taking them cannot
    // delay a query. Keep it that way: do not add callbacks from upsert view code into this class.
    synchronized (_segmentDataManagerMap) {
      if (!_shutDown) {
        registerSegment(segmentName, realtimeSegmentDataManager, partitionUpsertMetadataManager);
        if (partitionUpsertMetadataManager != null) {
          partitionUpsertMetadataManager.trackNewlyAddedSegment(segmentName);
        }
        realtimeSegmentDataManager.startConsumption();
        incrementSegmentCountGauge();
        _logger.info("Added new CONSUMING segment: {}", segmentName);
        return;
      }
    }
    // It was never published or counted in table gauges, so do not use releaseSegment/closeSegment here.
    realtimeSegmentDataManager.destroy();
    throw new IllegalStateException(
        "Table data manager is already shut down, cannot add CONSUMING segment: " + segmentName + " to table: "
            + _tableNameWithType);
  }

  /// Counts a published CONSUMING segment through the same deprecated `AbstractMetrics.addValueToTableGauge` API that
  /// `BaseTableDataManager.closeSegment` uses for the matching decrement, so the SEGMENT_COUNT gauge stays balanced
  /// until both sides migrate together.
  @SuppressWarnings("deprecation")
  private void incrementSegmentCountGauge() {
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.SEGMENT_COUNT, 1);
  }

  /// Invoked while adding a CONSUMING segment, after the initial admission and partition-manager preload, immediately
  /// before the shutdown re-check that guards the segment data directory cleanup. The per-segment lock is held.
  /// No-op in production; tests override it to pause an in-flight add inside the shutdown/recreation window.
  @VisibleForTesting
  void beforeConsumingSegmentAdmissionRecheck(String segmentName) {
  }

  @Override
  public File downloadSegment(SegmentZKMetadata zkMetadata)
      throws Exception {
    Status status = zkMetadata.getStatus();
    if (status.isCompleted()) {
      return super.downloadSegment(zkMetadata);
    }

    // The segment status is COMMITTING, indicating that the segment commit process is incomplete.
    // Attempting a waited download within the configured time limit.
    String segmentName = zkMetadata.getSegmentName();
    Preconditions.checkState(status == Status.COMMITTING, "Invalid status: %s for segment: %s to be downloaded", status,
        segmentName);
    long downloadTimeoutMs = getDownloadTimeoutMs(getCachedTableConfigAndSchema().getLeft());
    long deadlineMs = System.currentTimeMillis() + downloadTimeoutMs;
    while (System.currentTimeMillis() < deadlineMs) {
      // A deleted table's transition can wait here for minutes while holding the shared per-segment lock. Abort so a
      // recreated same-name table's operations on this segment are not blocked behind, or served by, a stale wait.
      Preconditions.checkState(!_shutDown,
          "Table data manager is already shut down, cannot download COMMITTING segment: %s of table: %s", segmentName,
          _tableNameWithType);
      // ZK Metadata may change during segment download process; fetch it on every retry.
      zkMetadata = fetchZKMetadata(segmentName);
      if (zkMetadata.getStatus().isCompleted()) {
        return super.downloadSegment(zkMetadata);
      }

      // Segment is still in COMMITTING status, but it might already be ONLINE on some peer servers. Try to find ONLINE
      // segment and download it from peers.
      if (_peerDownloadScheme != null) {
        try {
          List<URI> onlineServerURIs = new ArrayList<>();
          PeerServerSegmentFinder.getOnlineServersFromExternalView(_helixManager.getClusterManagmentTool(),
              _helixManager.getClusterName(), _tableNameWithType, zkMetadata.getSegmentName(), _peerDownloadScheme,
              onlineServerURIs);
          if (!onlineServerURIs.isEmpty()) {
            return downloadSegmentFromPeers(zkMetadata);
          }
        } catch (Exception e) {
          _logger.warn("Caught exception while trying to download segment: {} from peers, continue retrying",
              segmentName, e);
        }
      }

      long timeRemainingMs = deadlineMs - System.currentTimeMillis();
      if (timeRemainingMs <= 0) {
        break;
      }

      long sleepTimeMs = Math.min(SLEEP_INTERVAL_MS, timeRemainingMs);
      _logger.info("Sleeping for: {}ms waiting for segment: {} to be completed. Time remaining: {}ms", sleepTimeMs,
          segmentName, timeRemainingMs);
      //noinspection BusyWait
      Thread.sleep(sleepTimeMs);
    }

    // If we exit the loop without returning, throw an exception
    throw new TimeoutException(
        "Failed to download segment: " + segmentName + " after: " + downloadTimeoutMs + "ms of retrying");
  }

  private long getDownloadTimeoutMs(TableConfig tableConfig) {
    Map<String, String> streamConfigMap = IngestionConfigUtils.getFirstStreamConfigMap(tableConfig);
    String timeoutSeconds = streamConfigMap.get(StreamConfigProperties.PAUSELESS_SEGMENT_DOWNLOAD_TIMEOUT_SECONDS);
    if (timeoutSeconds != null) {
      return TimeUnit.SECONDS.toMillis(Integer.parseInt(timeoutSeconds));
    }
    String timeoutMinutes = streamConfigMap.get(SEGMENT_DOWNLOAD_TIMEOUT_MINUTES);
    if (timeoutMinutes != null) {
      return TimeUnit.MINUTES.toMillis(Integer.parseInt(timeoutMinutes));
    }
    return DEFAULT_SEGMENT_DOWNLOAD_TIMEOUT_MS;
  }

  @VisibleForTesting
  protected RealtimeSegmentDataManager createRealtimeSegmentDataManager(SegmentZKMetadata zkMetadata,
      TableConfig tableConfig, IndexLoadingConfig indexLoadingConfig, Schema schema, LLCSegmentName llcSegmentName,
      ConsumerCoordinator consumerCoordinator, @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager, BooleanSupplier isTableReadyToConsumeData)
      throws AttemptsExceededException, RetriableOperationException {
    return new RealtimeSegmentDataManager(zkMetadata, tableConfig, this, _indexDir.getAbsolutePath(),
        indexLoadingConfig, schema, llcSegmentName, consumerCoordinator, _serverMetrics, partitionUpsertMetadataManager,
        partitionDedupMetadataManager, isTableReadyToConsumeData);
  }

  /// Sets the default time value in the schema as the segment creation time if it is invalid. Time column is used to
  /// manage the segments, so its values have to be within the valid range.
  @VisibleForTesting
  static void setDefaultTimeValueIfInvalid(TableConfig tableConfig, Schema schema, SegmentZKMetadata zkMetadata) {
    String timeColumnName = tableConfig.getValidationConfig().getTimeColumnName();
    if (StringUtils.isEmpty(timeColumnName)) {
      return;
    }
    DateTimeFieldSpec timeColumnSpec = schema.getSpecForTimeColumn(timeColumnName);
    Preconditions.checkState(timeColumnSpec != null, "Failed to find time field: %s from schema: %s", timeColumnName,
        schema.getSchemaName());
    String defaultTimeString = timeColumnSpec.getDefaultNullValueString();
    DateTimeFormatSpec dateTimeFormatSpec = timeColumnSpec.getFormatSpec();
    try {
      long defaultTimeMs = dateTimeFormatSpec.fromFormatToMillis(defaultTimeString);
      if (TimeUtils.timeValueInValidRange(defaultTimeMs)) {
        return;
      }
    } catch (Exception e) {
      // Ignore
    }
    String creationTimeString = dateTimeFormatSpec.fromMillisToFormat(zkMetadata.getCreationTime());
    Object creationTime = timeColumnSpec.getDataType().convert(creationTimeString);
    timeColumnSpec.setDefaultNullValue(creationTime);
    LOGGER.info(
        "Default time: {} does not comply with format: {}, using creation time: {} as the default time for table: {}",
        defaultTimeString, timeColumnSpec.getFormat(), creationTime, tableConfig.getTableName());
  }

  @Override
  protected void doAddSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata,
      boolean rebuildUpsertMetadata) {
    if (isUpsertEnabled()) {
      handleUpsert(immutableSegment, zkMetadata, rebuildUpsertMetadata);
      return;
    }

    if (_tableDedupMetadataManager != null && immutableSegment instanceof ImmutableSegmentImpl && (zkMetadata == null
        || zkMetadata.getTier() == null || !_tableDedupMetadataManager.getContext().isIgnoreNonDefaultTiers())) {
      handleDedup((ImmutableSegmentImpl) immutableSegment);
    }

    super.doAddSegment(immutableSegment, zkMetadata, rebuildUpsertMetadata);
  }

  private void handleDedup(ImmutableSegmentImpl immutableSegment) {
    // TODO(saurabh) refactor commons code with handleUpsert
    String segmentName = immutableSegment.getSegmentName();
    _logger.info("Adding immutable segment: {} with dedup enabled", segmentName);
    Integer partitionId = SegmentUtils.getSegmentPartitionId(segmentName, _tableNameWithType, _helixManager, null);
    Preconditions.checkNotNull(partitionId, "PartitionId is not available for segment: '" + segmentName
        + "' (dedup-enabled table: " + _tableNameWithType + ")");
    PartitionDedupMetadataManager partitionDedupMetadataManager =
        _tableDedupMetadataManager.getOrCreatePartitionManager(partitionId);
    immutableSegment.enableDedup(partitionDedupMetadataManager);
    SegmentDataManager oldSegmentManager = _segmentDataManagerMap.get(segmentName);
    if (partitionDedupMetadataManager.isPreloading()) {
      partitionDedupMetadataManager.preloadSegment(immutableSegment);
      LOGGER.info("Preloaded immutable segment: {} with dedup enabled", segmentName);
      return;
    }
    if (oldSegmentManager == null) {
      partitionDedupMetadataManager.addSegment(immutableSegment);
      LOGGER.info("Added new immutable segment: {} with dedup enabled", segmentName);
    } else {
      IndexSegment oldSegment = oldSegmentManager.getSegment();
      partitionDedupMetadataManager.replaceSegment(oldSegment, immutableSegment);
      LOGGER.info("Replaced {} segment: {} with dedup enabled",
          oldSegment instanceof ImmutableSegment ? "immutable" : "mutable", segmentName);
    }
  }

  /// Replaces the CONSUMING segment with a downloaded committed one.
  public void downloadAndReplaceConsumingSegment(SegmentZKMetadata zkMetadata)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    _logger.info("Downloading and replacing CONSUMING segment: {} with committed one", segmentName);
    File indexDir = downloadSegment(zkMetadata);
    IndexLoadingConfig indexLoadingConfig = getCachedIndexLoadingConfig().withSegmentTier(zkMetadata.getTier());
    addSegment(ImmutableSegmentLoader.load(indexDir, indexLoadingConfig, _segmentOperationsThrottlerSet, zkMetadata),
        zkMetadata);
    _ingestionDelayTracker.markPartitionForVerification(segmentName);
    _logger.info("Downloaded and replaced CONSUMING segment: {}", segmentName);
  }

  /// Replaces the CONSUMING segment with the one sealed locally.
  @Deprecated
  public void replaceConsumingSegment(String segmentName)
      throws Exception {
    replaceConsumingSegment(segmentName, null);
  }

  /// Replaces the CONSUMING segment with the one sealed locally.
  /// This overloaded method avoids extra ZK call when the caller already has SegmentZKMetadata.
  public void replaceConsumingSegment(String segmentName, @Nullable SegmentZKMetadata zkMetadata)
      throws Exception {
    _logger.info("Replacing CONSUMING segment: {} with the one sealed locally", segmentName);
    File indexDir = new File(_indexDir, segmentName);
    IndexLoadingConfig indexLoadingConfig = getCachedIndexLoadingConfig();
    ImmutableSegment immutableSegment =
        ImmutableSegmentLoader.load(indexDir, indexLoadingConfig, _segmentOperationsThrottlerSet, zkMetadata);

    addSegment(immutableSegment, zkMetadata);
    _ingestionDelayTracker.markPartitionForVerification(segmentName);
    _logger.info("Replaced CONSUMING segment: {}", segmentName);
  }

  public String getServerInstance() {
    return _instanceId;
  }

  @VisibleForTesting
  public TableDedupMetadataManager getTableDedupMetadataManager() {
    return _tableDedupMetadataManager;
  }

  @Override
  public Map<Integer, Long> getPartitionToPrimaryKeyCount() {
    if (isUpsertEnabled()) {
      return _tableUpsertMetadataManager.getPartitionToPrimaryKeyCount();
    }
    if (isDedupEnabled()) {
      return _tableDedupMetadataManager.getPartitionToPrimaryKeyCount();
    }
    return Map.of();
  }

  @Nullable
  public StreamIngestionConfig getStreamIngestionConfig() {
    IngestionConfig ingestionConfig = getCachedTableConfigAndSchema().getLeft().getIngestionConfig();
    return ingestionConfig != null ? ingestionConfig.getStreamIngestionConfig() : null;
  }

  @VisibleForTesting
  ConsumerCoordinator getConsumerCoordinator(int partitionId) {
    return _partitionIdToConsumerCoordinatorMap.computeIfAbsent(partitionId,
        k -> new ConsumerCoordinator(_enforceConsumptionInOrder, this));
  }

  public boolean isEnforceConsumptionInOrderEnabled() {
    return _enforceConsumptionInOrder;
  }

  public void setEnforceConsumptionInOrder(boolean enforceConsumptionInOrder) {
    _enforceConsumptionInOrder = enforceConsumptionInOrder;
  }

  public BooleanSupplier getIsServerReadyToServeQueries() {
    return _isServerReadyToServeQueries;
  }

  ServerIngestionOomProtectionManager getServerIngestionOomProtectionManager() {
    return _serverIngestionOomProtectionManager;
  }

  /// Validate a schema against the table config for real-time record consumption.
  /// Ideally, we should validate these things when schema is added or table is created, but either of these
  /// may be changed while the table is already provisioned. For the change to take effect, we need to restart the
  /// servers, so  validation at this place is fine.
  ///
  /// As of now, the following validations are done:
  /// 1. Make sure that the sorted column, if specified, is not multi-valued.
  /// 2. Validate the schema itself
  ///
  /// We allow the user to specify multiple sorted columns, but only consider the first one for now.
  /// (secondary sort is not yet implemented).
  ///
  /// If we add more validations, it may make sense to split this method into multiple validation methods.
  /// But then, we are trying to figure out all the invalid cases before we return from this method...
  private void validate(TableConfig tableConfig, Schema schema) {
    // 1. Make sure that the sorted column is not a multi-value field.
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
    List<String> sortedColumns = indexingConfig.getSortedColumn();
    if (CollectionUtils.isNotEmpty(sortedColumns)) {
      String sortedColumn = sortedColumns.get(0);
      if (sortedColumns.size() > 1) {
        _logger.warn("More than one sorted column configured. Using {}", sortedColumn);
      }
      FieldSpec fieldSpec = schema.getFieldSpecFor(sortedColumn);
      Preconditions.checkArgument(fieldSpec != null, "Failed to find sorted column: %s in schema for table: %s",
          sortedColumn, _tableNameWithType);
      Preconditions.checkArgument(fieldSpec.isSingleValueField(),
          "Cannot configure multi-valued column %s as sorted column for table: %s", sortedColumn, _tableNameWithType);
    }
    // 2. Validate the schema itself
    SchemaUtils.validate(schema);
  }

  private boolean isEnforceConsumptionInOrder() {
    StreamIngestionConfig streamIngestionConfig = getStreamIngestionConfig();
    return streamIngestionConfig != null && streamIngestionConfig.isEnforceConsumptionInOrder();
  }
}
