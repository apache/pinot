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
package org.apache.pinot.core.data.manager;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.File;
import java.io.IOException;
import java.io.SyncFailedException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Phaser;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.HelixManager;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.restlet.resources.SegmentErrorInfo;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.common.utils.SegmentUtils;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.config.TierConfigUtils;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.core.data.manager.offline.ImmutableSegmentDataManager;
import org.apache.pinot.core.data.manager.realtime.RealtimeSegmentDataManager;
import org.apache.pinot.core.util.PeerServerSegmentFinder;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.StaleSegment;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.EmptyIndexSegment;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.index.dictionary.DictionaryIndexType;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.loader.LoaderUtils;
import org.apache.pinot.segment.local.segment.index.loader.invertedindex.MultiColumnTextIndexHandler;
import org.apache.pinot.segment.local.startree.StarTreeBuilderUtils;
import org.apache.pinot.segment.local.startree.v2.builder.StarTreeV2BuilderConfig;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottler;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.FieldIndexConfigsUtil;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.multicolumntext.MultiColumnTextMetadata;
import org.apache.pinot.segment.spi.index.startree.StarTreeV2;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoader;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderContext;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.loader.SegmentTierMoveException;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.TimestampIndexUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.util.Objects.requireNonNull;


@ThreadSafe
public abstract class BaseTableDataManager implements TableDataManager {
  protected static final Logger LOGGER = LoggerFactory.getLogger(BaseTableDataManager.class);

  protected final ConcurrentHashMap<String, SegmentDataManager> _segmentDataManagerMap = new ConcurrentHashMap<>();
  /// Admission barrier for immutable segment additions. One party belongs to shutdown. Additions register under the
  /// segment map monitor and finish without holding it, so metadata updates, lifecycle hooks and replacement cleanup
  /// complete before shutdown stops the partition managers and drains the map.
  private final Phaser _immutableSegmentAdds = new Phaser(1);
  protected final ServerMetrics _serverMetrics = ServerMetrics.get();
  protected TableUpsertMetadataManager _tableUpsertMetadataManager;

  protected InstanceDataManagerConfig _instanceDataManagerConfig;
  private StoredSegmentSourcePolicy _storedSegmentSourcePolicy;
  protected String _instanceId;
  protected HelixManager _helixManager;
  protected ZkHelixPropertyStore<ZNRecord> _propertyStore;
  protected SegmentLocks _segmentLocks;
  protected String _tableNameWithType;
  protected String _tableDataDir;
  protected File _indexDir;
  protected File _resourceTmpDir;
  protected Logger _logger;
  protected SegmentReloadSemaphore _segmentReloadSemaphore;
  /// @deprecated Use [#_segmentReloadExecutor] or [#_segmentRefreshExecutor] instead. Kept for binary
  /// compatibility with downstream extensions; refers to the shared underlying executor pool.
  @Deprecated
  protected ExecutorService _segmentReloadRefreshExecutor;
  protected ExecutorService _segmentReloadExecutor;
  protected ExecutorService _segmentRefreshExecutor;
  @Nullable
  protected ExecutorService _segmentPreloadExecutor;
  protected AuthProvider _authProvider;
  @Nullable
  protected String _peerDownloadScheme;
  protected long _streamSegmentDownloadUntarRateLimitBytesPerSec;
  protected boolean _isStreamSegmentDownloadUntar;
  protected boolean _syncSegmentOnLoad;
  @Nullable
  protected SegmentOperationsThrottlerSet _segmentOperationsThrottlerSet;

  // Semaphore to restrict the maximum number of parallel segment downloads from deep store for a table
  protected Semaphore _segmentDownloadSemaphore;
  protected AtomicInteger _numSegmentsAcquiredDownloadSemaphore;

  // Fixed size LRU cache with TableName - SegmentName pair as key, and segment related errors as the value.
  @Nullable
  protected Cache<Pair<String, String>, SegmentErrorInfo> _errorCache;
  // Cache used for identifying segments which could not be acquired since they were recently deleted.
  protected Cache<String, String> _recentlyDeletedSegments;

  // Caches the latest TableConfig and Schema pair. The cache should not be modified.
  protected volatile Pair<TableConfig, Schema> _cachedTableConfigAndSchema;
  protected volatile IndexLoadingConfig _cachedIndexLoadingConfig;

  protected volatile boolean _shutDown;
  protected volatile boolean _isDeleted;

  protected boolean _enableAsyncSegmentRefresh;
  protected ServerReloadJobStatusCache _reloadJobStatusCache;

  @Override
  public void init(InstanceDataManagerConfig instanceDataManagerConfig, HelixManager helixManager,
      SegmentLocks segmentLocks, TableConfig tableConfig, Schema schema, SegmentReloadSemaphore segmentReloadSemaphore,
      ExecutorService segmentReloadRefreshExecutor, @Nullable ExecutorService segmentPreloadExecutor,
      @Nullable Cache<Pair<String, String>, SegmentErrorInfo> errorCache,
      @Nullable SegmentOperationsThrottlerSet segmentOperationsThrottlerSet, boolean enableAsyncSegmentRefresh,
      ServerReloadJobStatusCache reloadJobStatusCache) {
    LOGGER.info("Initializing table data manager for table: {}", tableConfig.getTableName());

    _instanceDataManagerConfig = instanceDataManagerConfig;
    _reloadJobStatusCache = requireNonNull(reloadJobStatusCache, "reloadJobStatusCache cannot be null");
    _instanceId = instanceDataManagerConfig.getInstanceId();
    _helixManager = helixManager;
    _storedSegmentSourcePolicy = new StoredSegmentSourcePolicy(instanceDataManagerConfig, helixManager);
    _propertyStore = helixManager.getHelixPropertyStore();
    _segmentLocks = segmentLocks;
    _segmentReloadSemaphore = segmentReloadSemaphore;
    _segmentReloadRefreshExecutor = segmentReloadRefreshExecutor;
    // These two executors are using the same underlying thread pool, only that they're wrapped with different decorator
    _segmentReloadExecutor = new SegmentOperationsExecutorService(segmentReloadRefreshExecutor,
        SegmentOperationsTaskType.RELOAD, tableConfig.getTableName());
    _segmentRefreshExecutor = new SegmentOperationsExecutorService(segmentReloadRefreshExecutor,
        SegmentOperationsTaskType.REFRESH, tableConfig.getTableName());
    _segmentPreloadExecutor = segmentPreloadExecutor != null
        ? new SegmentOperationsExecutorService(segmentPreloadExecutor, SegmentOperationsTaskType.PRELOAD,
        tableConfig.getTableName())
        : null;
    _enableAsyncSegmentRefresh = enableAsyncSegmentRefresh;
    _authProvider = AuthProviderUtils.extractAuthProvider(instanceDataManagerConfig.getAuthConfig(), null);

    _tableNameWithType = tableConfig.getTableName();
    _tableDataDir = instanceDataManagerConfig.getInstanceDataDir() + File.separator + _tableNameWithType;
    _indexDir = new File(_tableDataDir);
    if (!_indexDir.exists()) {
      Preconditions.checkState(_indexDir.mkdirs(), "Unable to create index directory at %s. "
          + "Please check for available space and write-permissions for this directory.", _indexDir);
    }
    _resourceTmpDir = new File(_indexDir, "tmp");
    // This is meant to cleanup temp resources from TableDataManager. But other code using this same
    // directory will have those deleted as well.
    FileUtils.deleteQuietly(_resourceTmpDir);
    if (!_resourceTmpDir.exists()) {
      Preconditions.checkState(_resourceTmpDir.mkdirs(), "Unable to create temp resources directory at %s. "
          + "Please check for available space and write-permissions for this directory.", _resourceTmpDir);
    }
    _errorCache = errorCache;
    _segmentOperationsThrottlerSet = segmentOperationsThrottlerSet;
    _recentlyDeletedSegments = CacheBuilder.newBuilder()
        .maximumSize(instanceDataManagerConfig.getDeletedSegmentsCacheSize())
        .expireAfterWrite(instanceDataManagerConfig.getDeletedSegmentsCacheTtlMinutes(), TimeUnit.MINUTES)
        .build();
    updateCachedTableConfigAndSchema(tableConfig, schema);

    _peerDownloadScheme = tableConfig.getValidationConfig().getPeerSegmentDownloadScheme();
    if (_peerDownloadScheme == null) {
      _peerDownloadScheme = instanceDataManagerConfig.getSegmentPeerDownloadScheme();
    }
    if (_peerDownloadScheme != null) {
      _peerDownloadScheme = _peerDownloadScheme.toLowerCase();
      Preconditions.checkState(
          CommonConstants.HTTP_PROTOCOL.equals(_peerDownloadScheme) || CommonConstants.HTTPS_PROTOCOL.equals(
              _peerDownloadScheme), "Unsupported peer download scheme: %s for table: %s", _peerDownloadScheme,
          _tableNameWithType);
    }

    _streamSegmentDownloadUntarRateLimitBytesPerSec =
        instanceDataManagerConfig.getStreamSegmentDownloadUntarRateLimit();
    _isStreamSegmentDownloadUntar = instanceDataManagerConfig.isStreamSegmentDownloadUntar();
    _syncSegmentOnLoad = instanceDataManagerConfig.shouldSyncSegmentOnLoad();
    if (!_syncSegmentOnLoad) {
      LOGGER.warn("Syncing segments to disk on download and reload is disabled for table: {}", _tableNameWithType);
    }
    if (_isStreamSegmentDownloadUntar) {
      LOGGER.info("Using streamed download-untar for segment download! "
              + "The rate limit interval for streamed download-untar is {} bytes/s",
          _streamSegmentDownloadUntarRateLimitBytesPerSec);
    }
    int maxParallelSegmentDownloads = instanceDataManagerConfig.getMaxParallelSegmentDownloads();
    _numSegmentsAcquiredDownloadSemaphore = new AtomicInteger(0);
    _serverMetrics.setValueOfTableGauge(_tableNameWithType, ServerGauge.SEGMENT_TABLE_DOWNLOAD_COUNT, 0);
    if (maxParallelSegmentDownloads > 0) {
      LOGGER.info(
          "Construct segment download semaphore for Table: {}. Maximum number of parallel segment downloads: {}",
          _tableNameWithType, maxParallelSegmentDownloads);
      _segmentDownloadSemaphore = new Semaphore(maxParallelSegmentDownloads, true);
      _serverMetrics.setValueOfTableGauge(_tableNameWithType, ServerGauge.SEGMENT_TABLE_DOWNLOAD_THROTTLE_THRESHOLD,
          maxParallelSegmentDownloads);
    } else {
      _segmentDownloadSemaphore = null;
    }

    _logger = LoggerFactory.getLogger(_tableNameWithType + "-" + getClass().getSimpleName());

    _logger.info("Async segment refresh is {}!", _enableAsyncSegmentRefresh ? "enabled" : "disabled");

    doInit();

    _logger.info("Initialized table data manager with data directory: {}", _tableDataDir);
  }

  protected abstract void doInit();

  @Override
  public String getInstanceId() {
    return _instanceId;
  }

  @Override
  public InstanceDataManagerConfig getInstanceDataManagerConfig() {
    return _instanceDataManagerConfig;
  }

  @Override
  public synchronized void start() {
    _logger.info("Starting table data manager");
    doStart();
    _logger.info("Started table data manager");
  }

  protected abstract void doStart();

  @Override
  public synchronized void shutDown() {
    if (_shutDown) {
      _logger.warn("Table data manager is already shut down");
      return;
    }
    _logger.info("Shutting down table data manager");
    // Close admission atomically with immutable additions and consuming segment startup. Downloads, construction
    // and blocking cleanup must remain outside this monitor.
    synchronized (_segmentDataManagerMap) {
      _shutDown = true;
    }
    _immutableSegmentAdds.arriveAndAwaitAdvance();
    doShutdown();
    _logger.info("Shut down table data manager");
  }

  protected abstract void doShutdown();

  /// Releases and removes all segments tracked by the table data manager.
  protected void releaseAndRemoveAllSegments() {
    List<SegmentDataManager> segmentDataManagers;
    synchronized (_segmentDataManagerMap) {
      segmentDataManagers = new ArrayList<>(_segmentDataManagerMap.values());
      _segmentDataManagerMap.clear();
    }
    if (!segmentDataManagers.isEmpty()) {
      int numThreads = Math.min(Runtime.getRuntime().availableProcessors(), segmentDataManagers.size());
      ExecutorService stopExecutorService = Executors.newFixedThreadPool(numThreads);
      for (SegmentDataManager segmentDataManager : segmentDataManagers) {
        stopExecutorService.submit(() -> {
          segmentDataManager.offload();
          releaseSegment(segmentDataManager);
        });
      }
      stopExecutorService.shutdown();
      // Wait at most 10 minutes before exiting this method. An interrupt must not abandon the queued offloads, or a
      // consuming segment could keep running after its table is gone, so keep waiting and restore the interrupt once
      // the offloads are done.
      long deadlineNanos = System.nanoTime() + TimeUnit.MINUTES.toNanos(10);
      boolean interrupted = false;
      boolean terminated = false;
      long remainingNanos;
      while (!terminated && (remainingNanos = deadlineNanos - System.nanoTime()) > 0) {
        try {
          terminated = stopExecutorService.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
      if (!terminated) {
        stopExecutorService.shutdownNow();
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Override
  public boolean isShutDown() {
    return _shutDown;
  }

  @Override
  public Lock getSegmentLock(String segmentName) {
    return _segmentLocks.getLock(_tableNameWithType, segmentName);
  }

  @Override
  public boolean hasSegment(String segmentName) {
    return _segmentDataManagerMap.containsKey(segmentName);
  }

  /// {@inheritDoc}
  ///
  /// If one segment already exists with the same name, replaces it with the new one.
  ///
  /// Ensures that reference count of the old segment (if replaced) is reduced by 1, so that the last user of the old
  /// segment (or the calling thread, if there are none) remove the segment.
  ///
  /// The new segment is added with reference count of 1, so that is never removed until a drop command comes through.
  ///
  /// @param immutableSegment Immutable segment to add
  @Override
  public void addSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata) {
    addSegment(immutableSegment, zkMetadata, false);
  }

  /// Adds or replaces an immutable segment. `rebuildUpsertMetadata` is true when the segment comes from a reload that
  /// forced a download or asked for a repair, so an upsert table rebuilds its metadata from the rows instead of keeping
  /// the old copy's state.
  protected void addSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata,
      boolean rebuildUpsertMetadata) {
    boolean admitted;
    synchronized (_segmentDataManagerMap) {
      admitted = !_shutDown;
      if (admitted) {
        _immutableSegmentAdds.register();
      }
    }
    if (!admitted) {
      // Loading can complete after shutdown. This segment was never registered or counted in table gauges.
      immutableSegment.destroy();
      throw new IllegalStateException("Table data manager is already shut down, cannot add segment: "
          + immutableSegment.getSegmentName() + " to table: " + _tableNameWithType);
    }
    try {
      doAddSegment(immutableSegment, zkMetadata, rebuildUpsertMetadata);
    } finally {
      _immutableSegmentAdds.arriveAndDeregister();
    }
  }

  /// Adds an admitted immutable segment, including its metadata and replacement cleanup. Shutdown waits for this
  /// operation to finish before stopping partition managers and draining registered segments.
  protected void doAddSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata,
      boolean rebuildUpsertMetadata) {
    String segmentName = immutableSegment.getSegmentName();
    _logger.info("Adding immutable segment: {}", segmentName);
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.DOCUMENT_COUNT,
        immutableSegment.getSegmentMetadata().getTotalDocs());
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.SEGMENT_COUNT, 1L);

    ImmutableSegmentDataManager newSegmentManager = new ImmutableSegmentDataManager(immutableSegment);
    newSegmentManager.markPartitionMetadataInitialized();
    SegmentDataManager oldSegmentManager = registerSegment(segmentName, newSegmentManager);
    if (oldSegmentManager == null) {
      _logger.info("Added new immutable segment: {}", segmentName);
    } else {
      _logger.info("Replaced immutable segment: {}", segmentName);
      oldSegmentManager.offload();
      releaseSegment(oldSegmentManager);
    }
  }

  @Override
  public void addOnlineSegment(String segmentName)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot add ONLINE segment: %s to table: %s", segmentName,
        _tableNameWithType);
    _logger.info("Adding ONLINE segment: {}", segmentName);
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      doAddOnlineSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while adding ONLINE segment", e));
      throw e;
    } finally {
      segmentLock.unlock();
    }
  }

  protected abstract void doAddOnlineSegment(String segmentName)
      throws Exception;

  @Nullable
  public SegmentZKMetadata fetchZKMetadataNullable(String segmentName) {
    return ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, _tableNameWithType, segmentName);
  }

  @Override
  public SegmentZKMetadata fetchZKMetadata(String segmentName) {
    SegmentZKMetadata zkMetadata =
        ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, _tableNameWithType, segmentName);
    Preconditions.checkState(zkMetadata != null, "Failed to find ZK metadata for segment: %s of table: %s", segmentName,
        _tableNameWithType);
    return zkMetadata;
  }

  @Override
  public IndexLoadingConfig fetchIndexLoadingConfig() {
    TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, _tableNameWithType);
    Preconditions.checkState(tableConfig != null, "Failed to find table config for table: %s", _tableNameWithType);
    Schema schema = ZKMetadataProvider.getTableSchema(_propertyStore, _tableNameWithType);
    Preconditions.checkState(schema != null, "Failed to find schema for table: %s", _tableNameWithType);
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(_instanceDataManagerConfig, tableConfig, schema);
    indexLoadingConfig.setTableDataDir(_tableDataDir);
    updateCachedTableConfigAndSchema(tableConfig, schema);
    return indexLoadingConfig;
  }

  /// Returns the shared processed config for ordinary loads. Segment-specific settings are applied with the
  /// `with...` methods on [IndexLoadingConfig], which share its processed table-level state.
  /// Explicit reloads and config/schema refresh messages still use [#fetchIndexLoadingConfig()].
  protected IndexLoadingConfig getCachedIndexLoadingConfig() {
    Pair<TableConfig, Schema> cached = _cachedTableConfigAndSchema;
    IndexLoadingConfig indexLoadingConfig = _cachedIndexLoadingConfig;
    if (indexLoadingConfig == null || indexLoadingConfig.getTableConfig() != cached.getLeft()
        || indexLoadingConfig.getSchema() != cached.getRight()) {
      indexLoadingConfig = new IndexLoadingConfig(_instanceDataManagerConfig, cached.getLeft(), cached.getRight());
      indexLoadingConfig.setTableDataDir(_tableDataDir);
      _cachedIndexLoadingConfig = indexLoadingConfig;
    }
    return indexLoadingConfig;
  }

  @Override
  public Pair<TableConfig, Schema> getCachedTableConfigAndSchema() {
    return _cachedTableConfigAndSchema;
  }

  @Override
  public void updateCachedTableConfigAndSchema(TableConfig tableConfig, Schema schema) {
    // Normalize before publishing so segment loads never add timestamp fields to a shared schema.
    if (schema != null) {
      TimestampIndexUtils.applyTimestampIndex(tableConfig, schema);
    }
    _cachedTableConfigAndSchema = Pair.of(tableConfig, schema);
  }

  @Override
  public void onTableConfigOrSchemaRefresh() {
    // A genuine config/schema change: refresh the cached table config and schema from ZK. The returned index loading
    // config is not needed here; the side effect of updating the cache is the contract of this callback.
    fetchIndexLoadingConfig();
  }

  @Override
  public void addNewOnlineSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    _logger.info("Adding new ONLINE segment: {}", zkMetadata.getSegmentName());
    if (!tryLoadExistingSegment(zkMetadata, indexLoadingConfig)) {
      downloadAndLoadSegment(zkMetadata, indexLoadingConfig);
    }
  }

  /// Replaces an already loaded segment in a table if the segment has been overridden in the deep store (CRC mismatch).
  protected void replaceSegmentIfCrcMismatch(SegmentDataManager segmentDataManager, SegmentZKMetadata zkMetadata,
      IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = segmentDataManager.getSegmentName();
    Preconditions.checkState(segmentDataManager instanceof ImmutableSegmentDataManager,
        "Cannot replace CONSUMING segment: %s in table: %s", segmentName, _tableNameWithType);
    SegmentMetadata localMetadata = segmentDataManager.getSegment().getSegmentMetadata();
    if (hasSameCRC(zkMetadata, localMetadata)) {
      _logger.info("Segment: {} has CRC: {} same as before, not replacing it", segmentName, localMetadata.getCrc());
      return;
    }
    if (!_instanceDataManagerConfig.shouldCheckCRCOnSegmentLoad()) {
      _logger.info("Skipping replacing segment: {} even though its CRC has changed from: {} to: {} because "
              + "instance.check.crc.on.segment.load is set to false", segmentName, localMetadata.getCrc(),
          zkMetadata.getCrc());
      return;
    }
    _logger.info("Replacing segment: {} because its CRC has changed from: {} to: {}", segmentName,
        localMetadata.getCrc(), zkMetadata.getCrc());
    downloadAndLoadSegment(zkMetadata, indexLoadingConfig);
    _logger.info("Replaced segment: {} with new CRC: {}", segmentName, zkMetadata.getCrc());
  }

  /// Returns whether the registered segment is an upsert segment whose upsert metadata is not initialized. A new upsert
  /// segment is registered before its metadata is initialized, so a failed add leaves it registered with partial valid
  /// docs while its CRC still matches ZK.
  protected boolean hasUninitializedUpsertMetadata(SegmentDataManager segmentDataManager) {
    return isUpsertEnabled()
        && segmentDataManager instanceof ImmutableSegmentDataManager immutableSegmentDataManager
        && !immutableSegmentDataManager.isPartitionMetadataInitialized();
  }

  /// Rebuilds the upsert metadata of a registered segment by reloading the segment, from the local index directory when
  /// its CRC matches ZK, or from a download when a completed segment has a new CRC. The reload ignores the leftover
  /// validDocIds snapshot of the segment. The reloaded segment replaces the registered one with its upsert metadata
  /// initialized.
  protected void reloadUninitializedUpsertSegment(SegmentDataManager segmentDataManager, SegmentZKMetadata zkMetadata,
      IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = segmentDataManager.getSegmentName();
    _logger.info("Reloading segment: {} because its upsert metadata is not initialized", segmentName);
    SegmentMetadata localMetadata = segmentDataManager.getSegment().getSegmentMetadata();
    reloadSegment(segmentName, indexLoadingConfig, zkMetadata, localMetadata, false, false);
  }

  @Override
  public void downloadAndLoadSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    _logger.info("Downloading and loading segment: {}", segmentName);
    File indexDir = downloadSegment(zkMetadata, indexLoadingConfig);
    ImmutableSegment immutableSegment =
        ImmutableSegmentLoader.load(indexDir, indexLoadingConfig, _segmentOperationsThrottlerSet, zkMetadata);
    addSegment(immutableSegment, zkMetadata);
    _logger.info("Downloaded and loaded segment: {} with CRC: {} on tier: {}", segmentName, zkMetadata.getCrc(),
        TierConfigUtils.normalizeTierName(zkMetadata.getTier()));
  }

  @Override
  public void replaceSegment(String segmentName)
      throws Exception {
    if (_enableAsyncSegmentRefresh) {
      enqueueSegmentToReplace(segmentName);
    } else {
      replaceSegmentInternal(segmentName);
    }
  }

  protected void enqueueSegmentToReplace(String segmentName) {
    assert _enableAsyncSegmentRefresh;
    if (_shutDown) {
      _logger.warn("Shutdown in progress, skip enqueuing segment: {} to replace", segmentName);
      return;
    }
    _logger.info("Enqueuing segment: {} to be replaced", segmentName);
    _segmentRefreshExecutor.submit(() -> {
      try {
        replaceSegmentInternal(segmentName);
      } catch (Exception e) {
        LOGGER.error("Caught exception while replacing segment: {}", segmentName, e);
        _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.REFRESH_FAILURES, 1);
      }
    });
  }

  protected void replaceSegmentInternal(String segmentName)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot replace segment: %s in table: %s", segmentName,
        _tableNameWithType);
    _logger.info("Replacing segment: {}", segmentName);
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      doReplaceSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while replacing segment", e));
      throw e;
    } finally {
      segmentLock.unlock();
    }
  }

  protected void doReplaceSegment(String segmentName)
      throws Exception {
    SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
    if (segmentDataManager != null) {
      SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
      IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
      indexLoadingConfig.setSegmentTier(zkMetadata.getTier());
      _segmentReloadSemaphore.acquire(segmentName, _logger);
      try {
        replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, indexLoadingConfig);
      } finally {
        _segmentReloadSemaphore.release();
      }
    } else {
      _logger.warn("Failed to find segment: {}, skipping replacing it", segmentName);
    }
  }

  @Override
  public void offloadSegment(String segmentName) {
    // NOTE: Do not throw exception when data manager has been shut down. This is regular flow when a table is deleted.
    if (_shutDown) {
      _logger.info("Table data manager is already shut down, skipping offloading segment: {}", segmentName);
      return;
    }
    _logger.info("Offloading segment: {}", segmentName);
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      doOffloadSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while offloading segment", e));
      throw e;
    } finally {
      segmentLock.unlock();
    }
  }

  @Override
  public void offloadSegmentUnsafe(String segmentName) {
    if (_shutDown) {
      _logger.info("Table data manager is already shut down, skipping offloading segment: {} unsafe", segmentName);
      return;
    }
    _logger.info("Offloading segment: {} unsafe", segmentName);
    try {
      doOffloadSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while offloading segment unsafe", e));
      throw e;
    }
  }

  protected void doOffloadSegment(String segmentName) {
    SegmentDataManager segmentDataManager = unregisterSegment(segmentName);
    if (segmentDataManager != null) {
      segmentDataManager.offload();
      releaseSegment(segmentDataManager);
      _logger.info("Offloaded segment: {}", segmentName);
    } else {
      _logger.warn("Failed to find segment: {}, skipping offloading it", segmentName);
    }
  }

  @Override
  public void deleteSegment(String segmentName)
      throws Exception {
    _logger.info("Deleting segment: {}", segmentName);
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      if (hasSegment(segmentName)) {
        _logger.warn("Segment: {} is still loaded, offloading it before delete", segmentName);
        offloadSegment(segmentName);
      }
      doDeleteSegment(segmentName);
    } catch (Exception e) {
      addSegmentError(segmentName,
          new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while deleting segment", e));
      throw e;
    } finally {
      segmentLock.unlock();
    }
  }

  protected void doDeleteSegment(String segmentName)
      throws Exception {
    deleteSegmentFilesFromDisk(_tableDataDir, segmentName, _instanceDataManagerConfig);
    _logger.info("Deleted segment: {}", segmentName);
  }

  /// Removes the segment directory locally and does tier-aware cleanup too
  public static void deleteSegmentFilesFromDisk(String tableDataDir, String segmentName,
      InstanceDataManagerConfig instanceConfig)
      throws Exception {
    File segmentDir = new File(tableDataDir, segmentName);
    if (segmentDir.exists()) {
      FileUtils.deleteQuietly(segmentDir);
      LOGGER.info("Deleted segment directory {} on default tier", segmentDir);
    }
    SegmentDirectoryLoader segmentLoader =
        SegmentDirectoryLoaderRegistry.getSegmentDirectoryLoader(instanceConfig.getSegmentDirectoryLoader());
    if (segmentLoader != null) {
      LOGGER.info("Deleting segment: {} further with segment loader: {}", segmentName,
          instanceConfig.getSegmentDirectoryLoader());
      SegmentDirectoryLoaderContext ctx = new SegmentDirectoryLoaderContext.Builder().setSegmentName(segmentName)
          .setTableDataDir(tableDataDir)
          .build();
      segmentLoader.delete(ctx);
    }
  }

  @Override
  public void reloadSegment(String segmentName, boolean forceDownload, boolean onlyIfNeeded, boolean repair,
      String reloadJobId)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot reload segment: %s in table: %s", segmentName,
        _tableNameWithType);
    _logger.info("Reloading segment: {} with forceDownload: {}, onlyIfNeeded: {}, repair: {}", segmentName,
        forceDownload, onlyIfNeeded, repair);
    SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
    if (segmentDataManager != null) {
      IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
      logRepairStart(repair, 1, reloadJobId);
      if (onlyIfNeeded && !forceDownload && !repair && !checkReloadNeeded(segmentDataManager, indexLoadingConfig)) {
        _logger.info("Skipped segment: {} with onlyIfNeeded as it is already up to date", segmentName);
        if (reloadJobId != null) {
          _reloadJobStatusCache.recordSkipped(reloadJobId, List.of(segmentName));
        }
        return;
      }
      reloadSegment(segmentDataManager, indexLoadingConfig, forceDownload, repair);
    } else {
      _logger.warn("Failed to find segment: {}, skipping reloading it", segmentName);
    }
  }

  @Override
  public void reloadAllSegments(boolean forceDownload, boolean onlyIfNeeded, boolean repair, String reloadJobId)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot reload all segments in table: %s", _tableNameWithType);
    _logger.info("Reloading all segments with forceDownload: {}, onlyIfNeeded: {}, repair: {}", forceDownload,
        onlyIfNeeded, repair);
    List<SegmentDataManager> segmentDataManagers = new ArrayList<>(_segmentDataManagerMap.values());
    if (!segmentDataManagers.isEmpty()) {
      IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
      logRepairStart(repair, segmentDataManagers.size(), reloadJobId);
      List<SegmentDataManager> segmentsToReload = onlyIfNeeded && !forceDownload && !repair
          ? selectSegmentsNeedingReload(segmentDataManagers, indexLoadingConfig, reloadJobId) : segmentDataManagers;
      if (!segmentsToReload.isEmpty()) {
        reloadSegments(segmentsToReload, indexLoadingConfig, forceDownload, repair, reloadJobId);
      }
    }
    _logger.info("Reloaded all {} segments with forceDownload: {}, onlyIfNeeded: {}", segmentDataManagers.size(),
        forceDownload, onlyIfNeeded);
  }

  @Override
  public void reloadSegments(List<String> segmentNames, boolean forceDownload, boolean onlyIfNeeded, boolean repair,
      String reloadJobId)
      throws Exception {
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot reload segments: %s in table: %s", segmentNames,
        _tableNameWithType);
    _logger.info("Reloading segments: {} with forceDownload: {}, onlyIfNeeded: {}, repair: {}", segmentNames,
        forceDownload, onlyIfNeeded, repair);
    List<SegmentDataManager> segmentDataManagers = new ArrayList<>(segmentNames.size());
    List<String> missingSegments = new ArrayList<>();
    for (String segmentName : segmentNames) {
      SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
      if (segmentDataManager != null) {
        segmentDataManagers.add(segmentDataManager);
      } else {
        missingSegments.add(segmentName);
      }
    }
    if (!segmentDataManagers.isEmpty()) {
      IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
      logRepairStart(repair, segmentDataManagers.size(), reloadJobId);
      List<SegmentDataManager> segmentsToReload = onlyIfNeeded && !forceDownload && !repair
          ? selectSegmentsNeedingReload(segmentDataManagers, indexLoadingConfig, reloadJobId) : segmentDataManagers;
      if (!segmentsToReload.isEmpty()) {
        reloadSegments(segmentsToReload, indexLoadingConfig, forceDownload, repair, reloadJobId);
      }
    }
    if (missingSegments.isEmpty()) {
      _logger.info("Reloaded {} segments with forceDownload: {}, onlyIfNeeded: {}", segmentNames.size(), forceDownload,
          onlyIfNeeded);
    } else {
      _logger.warn("Reloaded {}/{} segments with forceDownload: {}, onlyIfNeeded: {}, missing segments: {}",
          segmentDataManagers.size(), segmentNames.size(), forceDownload, onlyIfNeeded, missingSegments);
    }
  }

  private void logRepairStart(boolean repair, int numSegments, @Nullable String reloadJobId) {
    if (repair) {
      _logger.info("Repairing {} segments of table: {} from local copies, reload job: {}", numSegments,
          _tableNameWithType, reloadJobId);
    }
  }

  /// Returns true if the given segment has been deleted recently. The time range is determined by
  /// [InstanceDataManagerConfig#getDeletedSegmentsCacheTtlMinutes()].
  @Override
  public boolean isSegmentDeletedRecently(String segmentName) {
    return _recentlyDeletedSegments.getIfPresent(segmentName) != null;
  }

  @Override
  public List<SegmentDataManager> acquireAllSegments() {
    List<SegmentDataManager> segmentDataManagers = new ArrayList<>();
    for (SegmentDataManager segmentDataManager : _segmentDataManagerMap.values()) {
      if (segmentDataManager.increaseReferenceCount()) {
        segmentDataManagers.add(segmentDataManager);
      }
    }
    return segmentDataManagers;
  }

  @Override
  public List<SegmentDataManager> acquireSegments(List<String> segmentNames, List<String> missingSegments) {
    return acquireSegments(segmentNames, null, missingSegments);
  }

  @Override
  public List<SegmentDataManager> acquireSegments(List<String> segmentNames,
      @Nullable List<String> optionalSegmentNames, List<String> missingSegments) {
    List<SegmentDataManager> segmentDataManagers = new ArrayList<>();
    for (String segmentName : segmentNames) {
      SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
      if (segmentDataManager != null && segmentDataManager.increaseReferenceCount()) {
        segmentDataManagers.add(segmentDataManager);
      } else {
        missingSegments.add(segmentName);
      }
    }
    if (optionalSegmentNames != null) {
      for (String segmentName : optionalSegmentNames) {
        SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
        // Optional segments are not counted to missing segments that are reported back in query exception.
        if (segmentDataManager != null && segmentDataManager.increaseReferenceCount()) {
          segmentDataManagers.add(segmentDataManager);
        }
      }
    }
    return segmentDataManagers;
  }

  @Nullable
  @Override
  public SegmentDataManager acquireSegment(String segmentName) {
    SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
    if (segmentDataManager != null && segmentDataManager.increaseReferenceCount()) {
      return segmentDataManager;
    } else {
      return null;
    }
  }

  @Override
  public void releaseSegment(SegmentDataManager segmentDataManager) {
    if (segmentDataManager.decreaseReferenceCount()) {
      closeSegment(segmentDataManager);
    }
  }

  protected void closeSegment(SegmentDataManager segmentDataManager) {
    String segmentName = segmentDataManager.getSegmentName();
    _logger.info("Closing segment: {}", segmentName);
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.SEGMENT_COUNT, -1L);
    _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.DELETED_SEGMENT_COUNT, 1L);
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.DOCUMENT_COUNT,
        -segmentDataManager.getSegment().getSegmentMetadata().getTotalDocs());
    segmentDataManager.destroy();
    _logger.info("Closed segment: {}", segmentName);
  }

  @Override
  public int getNumSegments() {
    return _segmentDataManagerMap.size();
  }

  @Override
  public String getTableName() {
    return _tableNameWithType;
  }

  @Override
  public File getTableDataDir() {
    return _indexDir;
  }

  @Override
  public HelixManager getHelixManager() {
    return _helixManager;
  }

  @Override
  public ExecutorService getSegmentPreloadExecutor() {
    return _segmentPreloadExecutor;
  }

  public ZkHelixPropertyStore<ZNRecord> getPropertyStore() {
    return _propertyStore;
  }

  @Nullable
  public SegmentDataManager getSegmentDataManager(String segmentName) {
    return _segmentDataManagerMap.get(segmentName);
  }

  public Collection<SegmentDataManager> getAllSegmentDataManagers() {
    return Collections.unmodifiableCollection(_segmentDataManagerMap.values());
  }

  public Logger getLogger() {
    return _logger;
  }

  public SegmentReloadSemaphore getSegmentReloadSemaphore() {
    return _segmentReloadSemaphore;
  }

  @Nullable
  public SegmentOperationsThrottlerSet getSegmentOperationsThrottlerSet() {
    return _segmentOperationsThrottlerSet;
  }

  public ServerMetrics getServerMetrics() {
    return _serverMetrics;
  }

  @Override
  public boolean isDeleted() {
    return _isDeleted;
  }

  @Override
  public void setDeleted(boolean deleted) {
    _isDeleted = deleted;
  }

  @Override
  public void addSegmentError(String segmentName, SegmentErrorInfo segmentErrorInfo) {
    if (_errorCache != null) {
      _errorCache.put(Pair.of(_tableNameWithType, segmentName), segmentErrorInfo);
    }
  }

  @Override
  public Map<String, SegmentErrorInfo> getSegmentErrors() {
    if (_errorCache != null) {
      // Filter out entries that match the table name
      Map<String, SegmentErrorInfo> segmentErrors = new HashMap<>();
      for (Map.Entry<Pair<String, String>, SegmentErrorInfo> entry : _errorCache.asMap().entrySet()) {
        Pair<String, String> tableSegmentPair = entry.getKey();
        if (tableSegmentPair.getLeft().equals(_tableNameWithType)) {
          segmentErrors.put(tableSegmentPair.getRight(), entry.getValue());
        }
      }
      return segmentErrors;
    } else {
      return Map.of();
    }
  }

  @Override
  public List<SegmentContext> getSegmentContexts(List<IndexSegment> selectedSegments,
      Map<String, String> queryOptions) {
    List<SegmentContext> segmentContexts = new ArrayList<>(selectedSegments.size());
    selectedSegments.forEach(s -> segmentContexts.add(new SegmentContext(s)));
    if (isUpsertEnabled() && !QueryOptionsUtils.isSkipUpsert(queryOptions)) {
      _tableUpsertMetadataManager.setSegmentContexts(segmentContexts, queryOptions);
    }
    return segmentContexts;
  }

  @Override
  public boolean isUpsertEnabled() {
    return _tableUpsertMetadataManager != null;
  }

  @VisibleForTesting
  @Override
  public TableUpsertMetadataManager getTableUpsertMetadataManager() {
    return _tableUpsertMetadataManager;
  }

  @Override
  public Map<Integer, Long> getPartitionToPrimaryKeyCount() {
    if (isUpsertEnabled()) {
      return _tableUpsertMetadataManager.getPartitionToPrimaryKeyCount();
    }
    return Map.of();
  }

  /// Handles upsert preload if the upsert preload is enabled.
  protected void handleUpsertPreload(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig) {
    if (_tableUpsertMetadataManager == null || !_tableUpsertMetadataManager.getContext().isPreloadEnabled()) {
      return;
    }
    Integer partitionId = SegmentUtils.getSegmentPartitionId(zkMetadata, null);
    Preconditions.checkState(partitionId != null,
        "Failed to get partition id for segment: %s in upsert-enabled table: %s", zkMetadata.getSegmentName(),
        _tableNameWithType);
    PartitionUpsertMetadataManager partitionManager;
    synchronized (_segmentDataManagerMap) {
      Preconditions.checkState(!_shutDown, "Table data manager is already shut down, cannot preload table: %s",
          _tableNameWithType);
      partitionManager = _tableUpsertMetadataManager.getOrCreatePartitionManager(partitionId);
    }
    partitionManager.preloadSegments(indexLoadingConfig);
  }

  protected void handleUpsert(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata,
      boolean rebuildUpsertMetadata) {
    String segmentName = immutableSegment.getSegmentName();
    _logger.info("Adding immutable segment: {} with upsert enabled", segmentName);
    Integer partitionId;
    if (zkMetadata == null && TableNameBuilder.isOfflineTableResource(_tableNameWithType)) {
      zkMetadata = ZKMetadataProvider.getSegmentZKMetadata(_helixManager.getHelixPropertyStore(), _tableNameWithType,
          segmentName);
    }
    setZkOperationTimeIfAvailable(immutableSegment, zkMetadata);
    if (TableNameBuilder.isOfflineTableResource(_tableNameWithType)) {
      Preconditions.checkState(zkMetadata != null,
          "Failed to find segment ZK metadata for segment: %s of OFFLINE table: %s", segmentName, _tableNameWithType);
      partitionId = SegmentUtils.getSegmentPartitionId(zkMetadata, null);
    } else {
      partitionId = SegmentUtils.getSegmentPartitionId(segmentName, _tableNameWithType, _helixManager, null);
    }

    Preconditions.checkNotNull(partitionId,
        "Failed to get partition id for segment: %s (upsert-enabled table: %s). "
            + "Segment must follow a naming convention that encodes partition id (e.g. LLCSegmentName, "
            + "UploadedRealtimeSegmentName), or have partition metadata configured via SegmentPartitionConfig.",
        segmentName, _tableNameWithType);
    PartitionUpsertMetadataManager partitionUpsertMetadataManager =
        _tableUpsertMetadataManager.getOrCreatePartitionManager(partitionId);

    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.DOCUMENT_COUNT,
        immutableSegment.getSegmentMetadata().getTotalDocs());
    _serverMetrics.addValueToTableGauge(_tableNameWithType, ServerGauge.SEGMENT_COUNT, 1L);
    ImmutableSegmentDataManager newSegmentManager = new ImmutableSegmentDataManager(immutableSegment);
    if (partitionUpsertMetadataManager.isPreloading()) {
      // Register segment after it is preloaded and has initialized its validDocIds. The order of preloading and
      // registering segment doesn't matter much as preloading happens before the table partition is ready for queries.
      partitionUpsertMetadataManager.preloadSegment(immutableSegment);
      newSegmentManager.markPartitionMetadataInitialized();
      registerSegment(segmentName, newSegmentManager, partitionUpsertMetadataManager);
      _logger.info("Preloaded immutable segment: {} with upsert enabled", segmentName);
      return;
    }
    SegmentDataManager oldSegmentManager = _segmentDataManagerMap.get(segmentName);
    if (oldSegmentManager == null) {
      // When adding a new segment, register it *before* partitionUpsertMetadataManager.addSegment() fully initializes
      // the validDocIds bitmap. This lets queries access the new segment immediately while the bitmap is being built.
      // Without early registration, docs in existing segments that get invalidated by this new segment would become
      // invisible to queries until addSegment() completes. If addSegment() fails, the segment stays registered with
      // partial metadata until the retried ONLINE transition rebuilds it (see hasUninitializedUpsertMetadata()).
      registerSegment(segmentName, newSegmentManager, partitionUpsertMetadataManager);
      partitionUpsertMetadataManager.trackNewlyAddedSegment(segmentName);
      partitionUpsertMetadataManager.addSegment(immutableSegment);
      newSegmentManager.markPartitionMetadataInitialized();
      _logger.info("Added new immutable segment: {} with upsert enabled", segmentName);
    } else {
      if (hasUninitializedUpsertMetadata(oldSegmentManager)) {
        // Brokers do not route a segment whose add failed. Track it as newly added again so that queries include it
        // while the replacement moves keys from other segments to it.
        partitionUpsertMetadataManager.trackNewlyAddedSegment(segmentName);
      }
      replaceUpsertSegment(segmentName, oldSegmentManager, newSegmentManager, partitionUpsertMetadataManager,
          rebuildUpsertMetadata);
    }
  }

  /// Replaces the old segment with the new one in the upsert metadata, then publishes the new segment and offloads the
  /// old one.
  ///
  /// When the upsert metadata replacement fails, the new segment stays loaded until a restart, because the upsert
  /// metadata can still point at it. If the next ONLINE transition replaces the old segment again, as it does for an
  /// old segment with uninitialized upsert metadata and for a consuming one, the old segment is registered on its own
  /// again so that the transition finds it. Under consistency modes SYNC and SNAPSHOT, the keys the failed replacement
  /// moved to the new segment are then not served until the transition replaces the old segment. Otherwise, under SYNC
  /// and SNAPSHOT, the `DuoSegmentDataManager` stays registered and keeps serving both segments.
  protected void replaceUpsertSegment(String segmentName, SegmentDataManager oldSegmentManager,
      ImmutableSegmentDataManager newSegmentManager, PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      boolean rebuildUpsertMetadata) {
    IndexSegment oldSegment = oldSegmentManager.getSegment();
    ImmutableSegment immutableSegment = newSegmentManager.getSegment();
    UpsertConfig.ConsistencyMode consistencyMode = _tableUpsertMetadataManager.getContext().getConsistencyMode();
    // A new copy of the same data, such as a reload that kept the local files, can take over the old copy's upsert
    // state without a replay. The two copies then share their valid docs, so the new copy replaces the old one in a
    // single registration, without the window below where queries can see both. A forced download and a repair always
    // replay, so an operator can rebuild the upsert state that the in place path would keep. On a table with snapshots
    // and a metadata or deleted keys TTL, that replay reads only the valid docs of the old copy's snapshot, so it does
    // not repair them. A segment whose add failed always replays too, because its old copy holds partial valid docs
    // that the replay must rebuild.
    if (!rebuildUpsertMetadata && !hasUninitializedUpsertMetadata(oldSegmentManager)
        && partitionUpsertMetadataManager.tryReplaceSegmentInPlace(immutableSegment, oldSegment)) {
      newSegmentManager.markPartitionMetadataInitialized();
      registerSegment(segmentName, newSegmentManager, partitionUpsertMetadataManager);
      oldSegmentManager.offload();
      releaseSegment(oldSegmentManager);
      return;
    }
    SegmentDataManager duoSegmentDataManager = null;
    if (consistencyMode != UpsertConfig.ConsistencyMode.NONE) {
      // For consistency modes, keep both old and new segments visible to queries during replacement so that queries
      // can see the new updates in the new segment while the old segment's validDocIds are still being updated.
      // Register the new segment to the upsert metadata manager before making it visible to queries so the upsert
      // view is updated before any query can access it.
      duoSegmentDataManager = new DuoSegmentDataManager(newSegmentManager, oldSegmentManager);
      registerSegment(segmentName, duoSegmentDataManager, partitionUpsertMetadataManager);
    }
    // Publish the replacement on its own only after its validDocIds and partition metadata are initialized, preserving
    // access to the old segment's valid docs during replacement. Mark completion before offload releases the permit.
    try {
      partitionUpsertMetadataManager.replaceSegment(immutableSegment, oldSegment);
    } catch (Throwable t) {
      // TODO: Revert the upsert metadata changes of a failed replacement, so that the new segment can be released and
      //   the old segment put back after any failed replacement. Until then, each failed replacement keeps its new
      //   segment loaded until a restart.
      if (hasUninitializedUpsertMetadata(oldSegmentManager) || oldSegment instanceof MutableSegment) {
        // The next ONLINE transition rebuilds an old segment with uninitialized upsert metadata, and downloads the
        // committed segment to replace a consuming one. It takes over the keys the failed replacement moved to the new
        // segment, which has the same name.
        _logger.warn("Failed to replace upsert segment: {}, keeping the old segment registered for the next ONLINE "
            + "transition to replace it, and the new segment loaded until a restart", segmentName);
        if (duoSegmentDataManager != null) {
          // The old segment has been serving all along, so put it back without firing the post-registration hook again
          boolean putBack;
          synchronized (_segmentDataManagerMap) {
            putBack = _segmentDataManagerMap.replace(segmentName, duoSegmentDataManager, oldSegmentManager);
          }
          if (putBack) {
            // Refresh the upsert view with the old segment's bitmap before untracking the new segment, which waits for
            // queries that acquired the DuoSegmentDataManager to get their views of the new segment
            partitionUpsertMetadataManager.trackSegmentForUpsertView(oldSegment);
          }
          partitionUpsertMetadataManager.untrackSegmentForUpsertView(immutableSegment);
        }
      }
      throw t;
    }
    newSegmentManager.markPartitionMetadataInitialized();
    registerSegment(segmentName, newSegmentManager, partitionUpsertMetadataManager);
    _logger.info("Replaced {} segment: {} with upsert enabled and consistency mode: {}",
        oldSegment instanceof ImmutableSegment ? "immutable" : "mutable", segmentName, consistencyMode);
    oldSegmentManager.offload();
    releaseSegment(oldSegmentManager);
  }

  protected void registerSegment(String segmentName, SegmentDataManager segmentDataManager,
      @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager) {
    if (partitionUpsertMetadataManager != null) {
      partitionUpsertMetadataManager.trackSegmentForUpsertView(segmentDataManager.getSegment());
    }
    registerSegment(segmentName, segmentDataManager);
  }

  protected void setZkOperationTimeIfAvailable(ImmutableSegment segment, @Nullable SegmentZKMetadata zkMetadata) {
    if (zkMetadata == null) {
      return;
    }
    SegmentMetadata segmentMetadata = segment.getSegmentMetadata();
    if (segmentMetadata instanceof SegmentMetadataImpl) {
      SegmentMetadataImpl segmentMetadataImpl = (SegmentMetadataImpl) segmentMetadata;
      if (zkMetadata.getCreationTime() > 0) {
        segmentMetadataImpl.setZkCreationTime(zkMetadata.getCreationTime());
      }
      if (zkMetadata.getPushTime() > 0) {
        segmentMetadataImpl.setZkPushTime(zkMetadata.getPushTime());
      }
      _logger.info("Set ZK creation time: {}, push time: {} for segment: {} in upsert table",
          zkMetadata.getCreationTime(), zkMetadata.getPushTime(), zkMetadata.getSegmentName());
    }
  }

  /// Returns the subset of `segmentDataManagers` that [#isReloadNeeded] reports as out of date, evaluating the check
  /// in parallel on the reload executor. Skipped segments are counted in the reload job status (as successful) when
  /// `reloadJobId` is set. A segment is kept (i.e. reloaded as usual) when its check fails, so an error never turns
  /// into a silently skipped reload.
  ///
  /// The check runs against the currently loaded copy without holding the segment lock. Skipping on that snapshot is
  /// safe: anything that later changes the segment (a replace or another reload) loads it against the then-current
  /// config, and a segment found to need reload still goes through the regular reload path, which re-evaluates
  /// everything under the lock.
  @VisibleForTesting
  List<SegmentDataManager> selectSegmentsNeedingReload(List<SegmentDataManager> segmentDataManagers,
      IndexLoadingConfig indexLoadingConfig, @Nullable String reloadJobId)
      throws Exception {
    boolean[] needReload = new boolean[segmentDataManagers.size()];
    CompletableFuture<?>[] futures = new CompletableFuture<?>[segmentDataManagers.size()];
    for (int i = 0; i < segmentDataManagers.size(); i++) {
      int index = i;
      SegmentDataManager segmentDataManager = segmentDataManagers.get(i);
      futures[i] = CompletableFuture.runAsync(
          () -> needReload[index] = checkReloadNeeded(segmentDataManager, indexLoadingConfig), _segmentReloadExecutor);
    }
    CompletableFuture.allOf(futures).get();

    List<SegmentDataManager> segmentsToReload = new ArrayList<>();
    List<String> skippedSegments = new ArrayList<>();
    for (int i = 0; i < segmentDataManagers.size(); i++) {
      if (needReload[i]) {
        segmentsToReload.add(segmentDataManagers.get(i));
      } else {
        skippedSegments.add(segmentDataManagers.get(i).getSegmentName());
      }
    }
    if (!skippedSegments.isEmpty()) {
      _logger.info("Skipping reload for {}/{} segments with onlyIfNeeded as they are already up to date",
          skippedSegments.size(), segmentDataManagers.size());
      if (reloadJobId != null) {
        _reloadJobStatusCache.recordSkipped(reloadJobId, skippedSegments);
      }
    }
    return segmentsToReload;
  }

  /// Runs [#isReloadNeeded] while holding a reference, so the segment cannot be destroyed while it is inspected.
  /// Returns `true` (i.e. reload as usual) when the segment is already being destroyed, as it was replaced or offloaded
  /// concurrently and the regular reload path handles that, or when the check fails, so an error never turns into a
  /// silently skipped reload.
  private boolean checkReloadNeeded(SegmentDataManager segmentDataManager, IndexLoadingConfig indexLoadingConfig) {
    if (!segmentDataManager.increaseReferenceCount()) {
      return true;
    }
    try {
      return isReloadNeeded(segmentDataManager, indexLoadingConfig);
    } catch (Exception e) {
      _logger.warn("Caught exception while checking whether segment: {} needs reload, reloading it",
          segmentDataManager.getSegmentName(), e);
      return true;
    } finally {
      releaseSegment(segmentDataManager);
    }
  }

  /// Returns whether reloading the segment would change what is loaded, i.e. whether the regular reload path would
  /// download a new copy (completed segment whose CRC differs from ZK), move it to a different tier, or preprocess it
  /// under the given index loading config. Consuming segments are never considered as needing reload, as reloading
  /// them means force committing. Segment types the check does not understand are considered as needing reload.
  protected boolean isReloadNeeded(SegmentDataManager segmentDataManager, IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    if (segmentDataManager instanceof RealtimeSegmentDataManager) {
      return false;
    }
    IndexSegment segment = segmentDataManager.getSegment();
    if (!(segment instanceof ImmutableSegmentImpl) && !(segment instanceof EmptyIndexSegment)) {
      return true;
    }
    String segmentName = segmentDataManager.getSegmentName();
    SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
    if (shouldDownloadForCrcMismatch(zkMetadata, segment.getSegmentMetadata())) {
      return true;
    }
    String segmentTier = getSegmentCurrentTier(segmentName);
    IndexLoadingConfig segmentIndexLoadingConfig = indexLoadingConfig.copyWithSegmentTier(segmentTier);
    SegmentDirectoryLoader segmentDirectoryLoader =
        SegmentDirectoryLoaderRegistry.getSegmentDirectoryLoader(segmentIndexLoadingConfig.getSegmentDirectoryLoader());
    if (segmentDirectoryLoader.needsTierMigration(zkMetadata.getTier(), segmentTier)) {
      return true;
    }
    // An empty segment has no indexes to preprocess: reloading it loads another empty segment
    return segment instanceof ImmutableSegmentImpl
        && ((ImmutableSegmentImpl) segment).isReloadNeeded(segmentIndexLoadingConfig);
  }

  /// Whether a completed segment has to be re-downloaded because its local CRC no longer matches ZK. The completed
  /// status confirms the new copy is available in deep store or with a peer before the local copy is discarded.
  protected boolean shouldDownloadForCrcMismatch(SegmentZKMetadata zkMetadata, SegmentMetadata localMetadata) {
    return isSegmentStatusCompleted(zkMetadata) && !hasSameCRC(zkMetadata, localMetadata)
        && _instanceDataManagerConfig.shouldCheckCRCOnSegmentLoad();
  }

  protected void reloadSegments(List<SegmentDataManager> segmentDataManagers, IndexLoadingConfig indexLoadingConfig,
      boolean forceDownload, boolean repair, String reloadJobId)
      throws Exception {
    List<String> failedSegments = new ArrayList<>();
    AtomicReference<Throwable> sampleException = new AtomicReference<>();
    CompletableFuture.allOf(segmentDataManagers.stream().map(segmentDataManager -> CompletableFuture.runAsync(() -> {
      String segmentName = segmentDataManager.getSegmentName();
      try {
        reloadSegment(segmentDataManager, indexLoadingConfig, forceDownload, repair);
      } catch (Throwable t) {
        _logger.error("Caught exception while reloading segment: {}", segmentName, t);
        failedSegments.add(segmentName);
        sampleException.set(t);
        if (reloadJobId != null) {
          _reloadJobStatusCache.recordFailure(reloadJobId, segmentName, t);
        }
      }
    }, _segmentReloadExecutor)).toArray(CompletableFuture[]::new)).get();
    if (sampleException.get() != null) {
      throw new RuntimeException(
          String.format("Failed to reload %d/%d segments: %s in table: %s", failedSegments.size(),
              segmentDataManagers.size(), failedSegments, _tableNameWithType), sampleException.get());
    }
  }

  protected void reloadSegment(SegmentDataManager segmentDataManager, IndexLoadingConfig indexLoadingConfig,
      boolean forceDownload, boolean repair)
      throws Exception {
    String segmentName = segmentDataManager.getSegmentName();
    if (segmentDataManager instanceof RealtimeSegmentDataManager) {
      // Use force commit to reload consuming segment
      if (_instanceDataManagerConfig.shouldReloadConsumingSegment()) {
        // Force-committing consuming segments is restricted only for tables with inconsistent state configs
        // (partial-upsert or dropOutOfOrderRecord=true with replication > 1).
        // For these tables, winner selection could incorrectly favor replicas with fewer consumed rows,
        // triggering unnecessary reconsumption and resulting in inconsistent upsert state.
        // To enable force commit for such tables, change the cluster config
        // `pinot.server.consuming.segment.consistency.mode` to PROTECTED for safer reload.
        TableConfig tableConfig = indexLoadingConfig.getTableConfig();
        ConsumingSegmentConsistencyModeListener config = ConsumingSegmentConsistencyModeListener.getInstance();
        boolean isTableTypeInconsistentDuringConsumption =
            TableConfigUtils.isTableTypeInconsistentDuringConsumption(tableConfig);
        // Allow force commit if:
        // 1. Table doesn't have inconsistent configs (non-upsert or standard upsert tables), OR
        // 2. Consistency mode is PROTECTED or UNSAFE (isForceCommitAllowed = true)
        if (tableConfig == null || (isTableTypeInconsistentDuringConsumption && !config.isForceCommitAllowed())) {
          _logger.warn("Skipping reload (force commit) on consuming segment: {} due to inconsistent state config. "
              + "Change the cluster config: {} to `PROTECTED` for safer commit", segmentName, config.getConfigKey());
        } else {
          _logger.info("Reloading (force committing) consuming segment: {}", segmentName);
          _segmentReloadSemaphore.acquire(segmentName, _logger);
          try {
            ((RealtimeSegmentDataManager) segmentDataManager).forceCommit();
          } finally {
            _segmentReloadSemaphore.release();
          }
        }
      } else {
        _logger.warn("Skip reloading consuming segment: {} as configured", segmentName);
      }
    } else {
      SegmentZKMetadata zkMetadata = fetchZKMetadata(segmentName);
      SegmentMetadata localMetadata = segmentDataManager.getSegment().getSegmentMetadata();
      reloadSegment(segmentName, indexLoadingConfig, zkMetadata, localMetadata, forceDownload, repair);
    }
  }

  /// `repair` keeps the local copy, like a plain reload, but makes an upsert table rebuild the segment's upsert
  /// metadata from its rows, like a forced download.
  @VisibleForTesting
  public void reloadSegment(String segmentName, IndexLoadingConfig indexLoadingConfig, SegmentZKMetadata zkMetadata,
      SegmentMetadata localMetadata, boolean forceDownload, boolean repair)
      throws Exception {
    String segmentTier = getSegmentCurrentTier(segmentName);
    indexLoadingConfig = indexLoadingConfig.copyWithSegmentTier(segmentTier);
    indexLoadingConfig.setTableDataDir(_tableDataDir);
    // The segment's directory on its current tier. The backup is created next to it, so failure recovery and backup
    // removal must use this path even when the reload loads the segment from somewhere else (see loadDir below).
    File indexDir = getSegmentDataDir(segmentName, segmentTier, indexLoadingConfig.getTableConfig());
    // Acquire segmentLock first, then _segmentReloadSemaphore second to prevent AB-BA deadlock with
    // replaceSegmentInternal/doReplaceSegment which acquires them in the same order (Issue #19611).
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      _segmentReloadSemaphore.acquire(segmentName, _logger);
      // The directory the reloaded segment is loaded from: indexDir, unless the segment is downloaded, which places it
      // on the default tier. The loader may then move it to the segment's target tier.
      File loadDir = indexDir;
      try {
        // Re-validate under the segment lock: the caller's map read in reloadSegment(String, boolean, String) is
        // unlocked, so a concurrent offloadSegment can remove the entry between that read and this lock acquisition.
        // Without this guard, reload would resurrect a segment the cluster has already dropped.
        SegmentDataManager segmentDataManager = _segmentDataManagerMap.get(segmentName);
        if (segmentDataManager == null) {
          _logger.warn("Skipping reload for segment: {} — concurrently offloaded after dispatch", segmentName);
          return;
        }
        // A segment whose upsert metadata is not initialized was never tracked for snapshots, so its validDocIds
        // snapshot comes from an earlier load and does not match the metadata. Delete it so that the reload rebuilds
        // the metadata from all the docs, as the initial add did.
        boolean upsertMetadataUninitialized = hasUninitializedUpsertMetadata(segmentDataManager);
        if (upsertMetadataUninitialized
            && segmentDataManager.getSegment() instanceof ImmutableSegmentImpl immutableSegment) {
          immutableSegment.deleteSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
          Preconditions.checkState(
              !immutableSegment.hasSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME),
              "Failed to delete stale validDocIds snapshot of segment: %s in table: %s", segmentName,
              _tableNameWithType);
        }
        /*
        Determines if a segment should be downloaded from deep storage based on:
        1. A forced download flag.
        2. The segment status being marked as "DONE" in ZK metadata and a CRC mismatch
           between ZK metadata and local metadata CRC.
           - The "DONE" status confirms that the COMMIT_END_METADATA call succeeded
             and the segment is available in deep storage or with a peer before discarding
             the local copy.

        Otherwise:
        - Copy the backup directory back to the original index directory.
        - Continue loading the segment from the index directory.
        */
        boolean crcMatch = hasSameCRC(zkMetadata, localMetadata);
        boolean shouldDownload = forceDownload || shouldDownloadForCrcMismatch(zkMetadata, localMetadata);
        // For an upsert table with metadata TTL and snapshots enabled, a reload must not blindly re-scan
        // the segment and re-add every primary key, as that would resurrect keys already expired (metadataTTL)
        // or deleted (deletedKeysTTL). Instead we rebuild the upsert metadata from the persisted validDocIds snapshot
        // (valid docs only). The snapshot is docId-position based, so it only maps to the segment being loaded when
        // the content (CRC) is unchanged. A CRC mismatch with shouldDownload means a different (downloaded) copy will
        // be loaded, so reusing the local snapshot could silently rebuild upsert state against the wrong docIds:
        // fail closed in that case. When CRC checking is disabled (instance.check.crc.on.segment.load=false) a
        // CRC-mismatched normal reload keeps the local segment (shouldDownload is false), so the local snapshot still
        // maps and the reload proceeds.
        UpsertContext upsertContext = isUpsertEnabled() ? _tableUpsertMetadataManager.getContext() : null;
        boolean restoreValidDocIdsOnDiskBitmap = upsertContext != null
            && !upsertMetadataUninitialized
            && upsertContext.isSnapshotEnabled()
            && (upsertContext.getMetadataTTL() > 0 || upsertContext.getDeletedKeysTTL() > 0);
        if (restoreValidDocIdsOnDiskBitmap && !crcMatch && shouldDownload) {
          throw new IllegalStateException(String.format(
              "Failing reload for segment: %s of upsert table with metadata TTL: %s because the segment CRC has "
                  + "changed from: %s to: %s and the docId-based validDocIds snapshot cannot be guaranteed to map to "
                  + "the reloaded segment. Reload once the local copy matches the deep-store segment, or recreate the "
                  + "snapshot from the new segment.", segmentName, _tableNameWithType, localMetadata.getCrc(),
              zkMetadata.getCrc()));
        }
        if (shouldDownload) {
          // Create backup directory to handle failure of segment reloading.
          createBackup(indexDir);
          // The validDocIds snapshot is a server-local file absent from the deep-store copy. createBackup moved it into
          // the backup dir; capture that path so it can be copied into the freshly downloaded segment dir below (the
          // non-download copyTo path already restores it via copyDirectory).
          File backupValidDocIdsOnDiskBitmapFile = restoreValidDocIdsOnDiskBitmap ? new File(
              SegmentDirectoryPaths.findSegmentDirectory(new File(indexDir.getParentFile(),
                  indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX)),
              V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME) : null;
          if (forceDownload) {
            _logger.info("Force downloading segment: {}", segmentName);
          } else {
            _logger.info("Downloading segment: {} because its CRC has changed from: {} to: {}", segmentName,
                localMetadata.getCrc(), zkMetadata.getCrc());
          }
          loadDir = downloadSegment(zkMetadata);
          if (backupValidDocIdsOnDiskBitmapFile != null && backupValidDocIdsOnDiskBitmapFile.exists()) {
            File validDocIdsOnDiskBitmapFile = new File(SegmentDirectoryPaths.findSegmentDirectory(loadDir),
                V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
            FileUtils.copyFile(backupValidDocIdsOnDiskBitmapFile, validDocIdsOnDiskBitmapFile);
            // The download was synced before this copy was added to it, and removeBackup() below deletes the only other
            // copy, so make the copy durable first. A failure restores the backup.
            if (_syncSegmentOnLoad) {
              org.apache.pinot.common.utils.FileUtils.syncFile(validDocIdsOnDiskBitmapFile);
              org.apache.pinot.common.utils.FileUtils.syncDirectory(validDocIdsOnDiskBitmapFile.getParentFile());
            }
          }
        } else {
          _logger.info("Reloading existing segment: {} on tier: {}", segmentName,
              TierConfigUtils.normalizeTierName(segmentTier));
          SegmentDirectory segmentDirectory =
              initSegmentDirectory(segmentName, zkMetadata.getCrc(), indexLoadingConfig, zkMetadata);
          // We should first try to reuse existing segment directory
          SegmentDirectory reusableDirectory;
          try {
            reusableDirectory =
                getReusableDirectoryForReload(zkMetadata, segmentTier, segmentDirectory, indexLoadingConfig);
          } catch (Exception e) {
            closeSegmentDirectoryQuietly(segmentDirectory);
            throw e;
          }
          if (reusableDirectory == segmentDirectory) {
            _logger.info("Reloading segment: {} using existing segment directory as no reprocessing needed",
                segmentName);
            // No reprocessing needed, reuse the same segment
            ImmutableSegment segment = ImmutableSegmentLoader.load(segmentDirectory, indexLoadingConfig);
            addSegment(segment, zkMetadata, forceDownload || repair);
            return;
          }
          if (reusableDirectory != null) {
            if (restoreValidDocIdsOnDiskBitmap) {
              // The validDocIds bitmap lives only in the local copy, so the reload must carry it over by copying.
              closeSegmentDirectoryQuietly(reusableDirectory);
            } else if (tryLoadReusedDirectory(indexDir, segmentDirectory, reusableDirectory, indexLoadingConfig,
                zkMetadata, repair)) {
              return;
            }
          }
          // Create backup directory to handle failure of segment reloading.
          createBackup(indexDir);
          // The indexDir is empty after calling createBackup, as it's renamed to a backup directory.
          // The SegmentDirectory should initialize accordingly. Like for SegmentLocalFSDirectory, it
          // doesn't load anything from an empty indexDir, but gets the info to complete the copyTo.
          try {
            indexLoadingConfig = indexLoadingConfig.withStagedVectorIndexes(segmentDirectory, zkMetadata.getTier());
            segmentDirectory.copyTo(indexDir);
          } finally {
            segmentDirectory.close();
          }
        }

        // Load from loadDir and replace the old segment in memory. What's inside loadDir
        // may come from SegmentDirectory.copyTo() or the segment downloaded from deep store.
        indexLoadingConfig.setSegmentTier(zkMetadata.getTier());
        _logger.info("Loading segment: {} from indexDir: {} to tier: {}", segmentName, loadDir,
            TierConfigUtils.normalizeTierName(zkMetadata.getTier()));
        ImmutableSegment segment = ImmutableSegmentLoader.load(loadDir, indexLoadingConfig,
            _segmentOperationsThrottlerSet, zkMetadata);
        // removeBackup() below deletes the only other copy, so make the reloaded segment durable first. A downloaded
        // segment already is: the download, the validDocIds snapshot copied into it, a move to another tier and any
        // reprocessing each synced what they wrote.
        // A segment copied back from the backup is not, as the copy is not synced.
        if (_syncSegmentOnLoad && !shouldDownload) {
          try {
            syncLoadedSegmentDirectory(segment);
          } catch (Exception e) {
            segment.destroy();
            throw e;
          }
        }
        addSegment(segment, zkMetadata, forceDownload || repair);

        // Remove backup directory to mark the completion of segment reloading.
        removeBackup(indexDir);
      } catch (Exception reloadFailureException) {
        if (!loadDir.equals(indexDir)) {
          // The download was not moved to the segment's tier, e.g. as the moved copy could not be synced. The segment
          // is restored on its tier below, so delete the download.
          FileUtils.deleteQuietly(loadDir);
        }
        try {
          LoaderUtils.reloadFailureRecovery(indexDir);
        } catch (Exception recoveryFailureException) {
          _logger.error("Failed to recover segment: {} after reload failure", segmentName, recoveryFailureException);
          ExceptionUtils.suppress(recoveryFailureException, reloadFailureException);
        }
        addSegmentError(segmentName,
            new SegmentErrorInfo(System.currentTimeMillis(), "Caught exception while reloading segment",
                reloadFailureException));
        throw reloadFailureException;
      } finally {
        _segmentReloadSemaphore.release();
      }
    } finally {
      segmentLock.unlock();
    }
    _logger.info("Reloaded segment: {}", segmentName);
  }

  protected boolean isSegmentStatusCompleted(SegmentZKMetadata zkMetadata) {
    return zkMetadata.getStatus() == CommonConstants.Segment.Realtime.Status.DONE
        || zkMetadata.getStatus() == CommonConstants.Segment.Realtime.Status.UPLOADED;
  }

  /// Returns a directory that a reload without download can load as is, or null when the reload must copy the current
  /// directory out and reprocess it, e.g. to move the segment to another tier.
  ///
  /// `currentDirectory` is the segment's directory on its current tier. The default returns it when the segment stays
  /// on that tier and needs no reprocessing.
  ///
  /// Extensions may return another directory, e.g. a copy of the segment that another replica already prepared on the
  /// target tier. Such a directory must hold the segment with the CRC in `zkMetadata`, be opened for the target tier
  /// (`zkMetadata.getTier()`), and need no reprocessing for it. Extensions should return one only when
  /// `currentDirectory` also has that CRC: a reload that gets here with another CRC keeps the local copy on purpose,
  /// e.g. with CRC checking on segment load disabled. The reload loads the returned directory, and only once it has
  /// loaded, closes `currentDirectory` and removes the local copy on the current tier. If it fails to load, the reload
  /// copies `currentDirectory` out and reprocesses it instead. A table that restores the validDocIds bitmap on reload
  /// never loads another directory, since the bitmap lives only in the local copy.
  ///
  /// The default returns `currentDirectory` when [#canReuseExistingDirectoryForReload] returns true, and null
  /// otherwise, so that existing overrides of that method keep working.
  ///
  /// Called under the segment lock.
  @Nullable
  protected SegmentDirectory getReusableDirectoryForReload(SegmentZKMetadata zkMetadata,
      @Nullable String currentSegmentTier, SegmentDirectory currentDirectory, IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    return canReuseExistingDirectoryForReload(zkMetadata, currentSegmentTier, currentDirectory, indexLoadingConfig)
        ? currentDirectory : null;
  }

  /// Returns whether a reload without download can load the current directory as is: the segment stays on its tier
  /// and needs no reprocessing.
  ///
  /// @deprecated Override [#getReusableDirectoryForReload] instead, which can also return another directory to load.
  /// Its default implementation still calls this method.
  @Deprecated
  protected boolean canReuseExistingDirectoryForReload(SegmentZKMetadata segmentZKMetadata, String currentSegmentTier,
      SegmentDirectory segmentDirectory, IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    SegmentDirectoryLoader segmentDirectoryLoader =
        SegmentDirectoryLoaderRegistry.getSegmentDirectoryLoader(indexLoadingConfig.getSegmentDirectoryLoader());
    return !segmentDirectoryLoader.needsTierMigration(segmentZKMetadata.getTier(), currentSegmentTier)
        && !ImmutableSegmentLoader.needPreprocess(segmentDirectory, indexLoadingConfig);
  }

  /// Loads a directory other than the current one, returned by [#getReusableDirectoryForReload], in place of the
  /// segment, and returns true once the segment is replaced. The directory serves the segment on its target tier, so
  /// the local copy on the current tier is then removed, so that no later load of the segment finds it.
  ///
  /// The local copy and `currentDirectory` stay as they are until the directory has loaded. If it fails to load, e.g.
  /// because an index in it is unreadable although it needs no reprocessing, it is closed and this returns false, so
  /// that the reload copies `currentDirectory` out and reprocesses it instead of failing on the same directory every
  /// time. An interrupt propagates, after closing both directories.
  private boolean tryLoadReusedDirectory(File indexDir, SegmentDirectory currentDirectory,
      SegmentDirectory reusableDirectory, IndexLoadingConfig indexLoadingConfig, SegmentZKMetadata zkMetadata,
      boolean repair)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    String targetTier = TierConfigUtils.normalizeTierName(zkMetadata.getTier());
    _logger.info("Reloading segment: {} using the directory already prepared on tier: {}", segmentName, targetTier);
    ImmutableSegment segment;
    try {
      segment = ImmutableSegmentLoader.load(reusableDirectory,
          indexLoadingConfig.copyWithSegmentTier(zkMetadata.getTier()));
    } catch (Exception e) {
      closeSegmentDirectoryQuietly(reusableDirectory);
      if (e instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
        closeSegmentDirectoryQuietly(currentDirectory);
        throw e;
      }
      _logger.warn("Failed to load the directory prepared on tier: {} for segment: {}, reprocessing the local copy "
          + "instead", targetTier, segmentName, e);
      return false;
    }
    closeSegmentDirectoryQuietly(currentDirectory);
    addSegment(segment, zkMetadata, repair);
    removeLocalCopy(indexDir);
    return true;
  }

  /// Removes the segment's local directory once the segment no longer serves from it. Renaming it to the temporary
  /// directory first is atomic, so a failure part way through the delete leaves only the temporary directory, which
  /// the next reload failure recovery deletes, and never a partial index directory.
  private static void removeLocalCopy(File indexDir)
      throws IOException {
    if (!indexDir.exists()) {
      return;
    }
    File segmentTempDir =
        new File(indexDir.getParentFile(), indexDir.getName() + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);
    Preconditions.checkState(indexDir.renameTo(segmentTempDir),
        "Failed to rename index directory: %s to segment temporary directory: %s", indexDir, segmentTempDir);
    FileUtils.deleteDirectory(segmentTempDir);
  }

  /// \_segmentDataManagerMap is used for fetching segments that need to be queried. If a new segment is created,
  /// calling this method ensures that all queries in the future can use the new segment. This method may replace an
  /// existing segment with the same name.
  @Nullable
  public SegmentDataManager registerSegment(String segmentName, SegmentDataManager segmentDataManager) {
    SegmentDataManager oldSegmentDataManager;
    synchronized (_segmentDataManagerMap) {
      oldSegmentDataManager = _segmentDataManagerMap.put(segmentName, segmentDataManager);
    }
    _recentlyDeletedSegments.invalidate(segmentName);
    // Fire the post-registration lifecycle hook now that the segment is swapped into the serving set
    fireOnSegmentAdded(segmentName, segmentDataManager);
    return oldSegmentDataManager;
  }

  /// Fires the post-registration lifecycle hook on the segments exposed by a newly registered segment data manager.
  ///
  /// The hook runs after the segment is swapped into the serving set, so a reference is held while it runs: without it
  /// a concurrent [#replaceSegment] / [#unregisterSegment] could drop the reference count to 0 and destroy
  /// the segment (closing its [org.apache.pinot.segment.spi.store.SegmentDirectory]) while the hook is still
  /// using it. A manager that is already destroyed cannot take a reference and has nothing left to notify, so it is
  /// skipped.
  ///
  /// Failures are contained here: the segment is already serving, so a failing hook must not fail the registration or
  /// the enclosing Helix state transition. This also keeps a manager that exposes a null segment (possible for a
  /// custom implementation, as the default [SegmentDataManager#getReportableSegments()] wraps
  /// [SegmentDataManager#getSegment()]) from aborting registration.
  private void fireOnSegmentAdded(String segmentName, SegmentDataManager segmentDataManager) {
    if (!segmentDataManager.increaseReferenceCount()) {
      return;
    }
    try {
      for (IndexSegment segment : segmentDataManager.getReportableSegments()) {
        if (segment != null) {
          segment.onSegmentAdded();
        }
      }
    } catch (Exception e) {
      _logger.warn("Caught exception while firing onSegmentAdded for segment: {}", segmentName, e);
    } finally {
      releaseSegment(segmentDataManager);
    }
  }

  /// De-registering a segment ensures that no query uses the given segment until a segment with that name is
  /// re-registered. There may be scenarios where the broker thinks that a segment is available even though it has
  /// been de-registered in the servers (either due to manual deletion or retention). In such cases, acquireSegments
  /// will mark those segments as missingSegments. The caller can use [#isSegmentDeletedRecently(String)] to
  /// identify this scenario.
  @Nullable
  public SegmentDataManager unregisterSegment(String segmentName) {
    _recentlyDeletedSegments.put(segmentName, segmentName);
    synchronized (_segmentDataManagerMap) {
      return _segmentDataManagerMap.remove(segmentName);
    }
  }

  /// Downloads an immutable segment into the index directory.
  /// Segment can be downloaded from deep store or from peer servers. Downloaded segment might be compressed or
  /// encrypted, and this method takes care of decompressing and decrypting the segment.
  public File downloadSegment(SegmentZKMetadata zkMetadata)
      throws Exception {
    return downloadSegment(zkMetadata, null);
  }

  /// Downloads an immutable segment into the index directory, like [#downloadSegment(SegmentZKMetadata)]. With
  /// `indexLoadingConfig` given and the server syncing segments on load, the segment is also reprocessed to reflect it
  /// before it is synced and moved into the index directory, so that loading it does not rewrite it in place.
  public File downloadSegment(SegmentZKMetadata zkMetadata, @Nullable IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    String downloadUrl = zkMetadata.getDownloadUrl();
    Preconditions.checkState(downloadUrl != null,
        "Failed to find download URL in ZK metadata for segment: %s of table: %s", segmentName, _tableNameWithType);
    try {
      if (!CommonConstants.Segment.METADATA_URI_FOR_PEER_DOWNLOAD.equals(downloadUrl)) {
        try {
          return downloadSegmentFromDeepStore(zkMetadata, indexLoadingConfig);
        } catch (Exception e) {
          if (_peerDownloadScheme != null) {
            _logger.warn("Deep store download failed for segment: {}, trying to download from peers", segmentName,
                e);
            return downloadSegmentFromPeers(zkMetadata, indexLoadingConfig);
          } else {
            throw e;
          }
        }
      } else {
        return downloadSegmentFromPeers(zkMetadata, indexLoadingConfig);
      }
    } catch (Exception e) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.SEGMENT_DOWNLOAD_FAILURES, 1);
      throw e;
    }
  }

  protected File downloadSegmentFromDeepStore(SegmentZKMetadata zkMetadata,
      @Nullable IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    File tempRootDir = getTmpSegmentDataDir("tmp-" + segmentName + "-" + UUID.randomUUID());
    try {
      File untarredSegmentDir = fetchSegmentFromDeepStore(zkMetadata, tempRootDir);
      // Outside the download permits, as reprocessing can take long.
      File indexDir = moveSegment(segmentName, untarredSegmentDir, indexLoadingConfig, zkMetadata);
      _logger.info("Downloaded segment: {} to: {}", segmentName, indexDir);
      return indexDir;
    } finally {
      FileUtils.deleteQuietly(tempRootDir);
    }
  }

  /// Fetches the segment from deep store and untars it under `tempRootDir`, holding the download permits.
  private File fetchSegmentFromDeepStore(SegmentZKMetadata zkMetadata, File tempRootDir)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    _logger.info("Downloading segment: {} from its stored location", segmentName);
    if (_segmentDownloadSemaphore != null) {
      long startTime = System.currentTimeMillis();
      _logger.info("Acquiring table level segment download semaphore for segment: {}, queue-length: {} ", segmentName,
          _segmentDownloadSemaphore.getQueueLength());
      _segmentDownloadSemaphore.acquire();
      _logger.info("Acquired table level segment download semaphore for segment: {} (lock-time={}ms, queue-length={}).",
          segmentName, System.currentTimeMillis() - startTime, _segmentDownloadSemaphore.getQueueLength());
    }
    try {
      if (_segmentOperationsThrottlerSet != null) {
        long startTime = System.currentTimeMillis();
        SegmentOperationsThrottler segmentDownloadThrottler =
            _segmentOperationsThrottlerSet.getSegmentDownloadThrottler();
        _logger.info("Acquiring instance level segment download semaphore for segment: {}, queue-length: {} ",
            segmentName, segmentDownloadThrottler.getQueueLength());
        segmentDownloadThrottler.acquire();
        _logger.info("Acquired instance level segment download semaphore for segment: {} (lock-time={}ms, "
                + "queue-length={}).", segmentName, System.currentTimeMillis() - startTime,
            segmentDownloadThrottler.getQueueLength());
      }
      _serverMetrics.setValueOfTableGauge(_tableNameWithType, ServerGauge.SEGMENT_TABLE_DOWNLOAD_COUNT,
          _numSegmentsAcquiredDownloadSemaphore.incrementAndGet());
      long downloadStartTime = System.currentTimeMillis();
      try {
        URI source = _storedSegmentSourcePolicy.validate(zkMetadata.getDownloadUrl(), _tableNameWithType, segmentName);
        File untarredSegmentDir;
        if (_isStreamSegmentDownloadUntar && zkMetadata.getCrypterName() == null) {
          _logger.info("Downloading segment: {} using streamed download-untar with maxStreamRateInByte: {}",
              segmentName, _streamSegmentDownloadUntarRateLimitBytesPerSec);
          AtomicInteger failedAttempts = new AtomicInteger(0);
          try {
            untarredSegmentDir = SegmentFetcherFactory.fetchAndStreamUntarStoredSegmentToLocal(source, tempRootDir,
                _streamSegmentDownloadUntarRateLimitBytesPerSec, failedAttempts);
            _logger.info("Downloaded and untarred segment: {}, failed attempts: {}", segmentName, failedAttempts.get());
          } finally {
            _serverMetrics.addMeteredTableValue(_tableNameWithType,
                ServerMeter.SEGMENT_STREAMED_DOWNLOAD_UNTAR_FAILURES, failedAttempts.get());
          }
        } else {
          File segmentTarFile = new File(tempRootDir, segmentName + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION);
          SegmentFetcherFactory.fetchAndDecryptStoredSegmentToLocal(source, segmentTarFile,
              zkMetadata.getCrypterName());
          _logger.info("Downloaded tarred segment: {} to: {}, file length: {}", segmentName, segmentTarFile,
              segmentTarFile.length());
          untarredSegmentDir = untarSegment(segmentName, segmentTarFile, tempRootDir);
        }
        return untarredSegmentDir;
      } catch (Exception e) {
        _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.SEGMENT_DOWNLOAD_FROM_REMOTE_FAILURES, 1);
        throw e;
      } finally {
        if (_segmentOperationsThrottlerSet != null) {
          _segmentOperationsThrottlerSet.getSegmentDownloadThrottler().release();
        }
        long downloadDuration = System.currentTimeMillis() - downloadStartTime;
        _serverMetrics.addTimedTableValue(_tableNameWithType, ServerTimer.SEGMENT_DOWNLOAD_FROM_DEEP_STORE_TIME_MS,
            downloadDuration, TimeUnit.MILLISECONDS);
      }
    } finally {
      if (_segmentDownloadSemaphore != null) {
        _segmentDownloadSemaphore.release();
      }
      _serverMetrics.setValueOfTableGauge(_tableNameWithType, ServerGauge.SEGMENT_TABLE_DOWNLOAD_COUNT,
          _numSegmentsAcquiredDownloadSemaphore.decrementAndGet());
    }
  }

  protected File downloadSegmentFromPeers(SegmentZKMetadata zkMetadata)
      throws Exception {
    return downloadSegmentFromPeers(zkMetadata, null);
  }

  protected File downloadSegmentFromPeers(SegmentZKMetadata zkMetadata, @Nullable IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    Preconditions.checkState(_peerDownloadScheme != null, "Peer download is not enabled for table: %s",
        _tableNameWithType);
    File tempRootDir = getTmpSegmentDataDir("tmp-" + segmentName + "-" + UUID.randomUUID());
    try {
      File untarredSegmentDir = fetchSegmentFromPeers(zkMetadata, tempRootDir);
      // Outside the download permit, as reprocessing can take long.
      File indexDir = moveSegment(segmentName, untarredSegmentDir, indexLoadingConfig, zkMetadata);
      _logger.info("Downloaded segment: {} from peers to: {}", segmentName, indexDir);
      return indexDir;
    } finally {
      FileUtils.deleteQuietly(tempRootDir);
    }
  }

  /// Fetches the segment from peers and untars it under `tempRootDir`, holding the download permit.
  private File fetchSegmentFromPeers(SegmentZKMetadata zkMetadata, File tempRootDir)
      throws Exception {
    String segmentName = zkMetadata.getSegmentName();
    _logger.info("Downloading segment: {} from peers", segmentName);
    File segmentTarFile = new File(tempRootDir, segmentName + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION);
    if (_segmentOperationsThrottlerSet != null) {
      long startTime = System.currentTimeMillis();
      SegmentOperationsThrottler segmentDownloadThrottler =
          _segmentOperationsThrottlerSet.getSegmentDownloadThrottler();
      _logger.info("Acquiring instance level segment download semaphore for peer downloading segment: {}, "
          + "queue-length: {} ", segmentName, segmentDownloadThrottler.getQueueLength());
      segmentDownloadThrottler.acquire();
      _logger.info("Acquired instance level segment download semaphore for peer downloading segment: {} "
              + "(lock-time={}ms, queue-length={}).", segmentName, System.currentTimeMillis() - startTime,
          segmentDownloadThrottler.getQueueLength());
    }
    long downloadStartTime = System.currentTimeMillis();
    try {
      SegmentFetcherFactory.fetchAndDecryptSegmentToLocal(segmentName, _peerDownloadScheme, () -> {
        List<URI> peerServerURIs =
            PeerServerSegmentFinder.getPeerServerURIs(_helixManager, _tableNameWithType, segmentName,
                _peerDownloadScheme);
        Collections.shuffle(peerServerURIs);
        return peerServerURIs;
      }, segmentTarFile, zkMetadata.getCrypterName());
      _logger.info("Downloaded tarred segment: {} from peers to: {}, file length: {}", segmentName, segmentTarFile,
          segmentTarFile.length());
      return untarSegment(segmentName, segmentTarFile, tempRootDir);
    } catch (Exception e) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.SEGMENT_DOWNLOAD_FROM_PEERS_FAILURES, 1);
      throw e;
    } finally {
      if (_segmentOperationsThrottlerSet != null) {
        _segmentOperationsThrottlerSet.getSegmentDownloadThrottler().release();
      }
      long downloadDuration = System.currentTimeMillis() - downloadStartTime;
      _serverMetrics.addTimedTableValue(_tableNameWithType, ServerTimer.SEGMENT_DOWNLOAD_FROM_PEERS_TIME_MS,
          downloadDuration, TimeUnit.MILLISECONDS);
    }
  }

  protected File untarSegment(String segmentName, File segmentTarFile, File tempRootDir)
      throws IOException {
    File untarDir = new File(tempRootDir, segmentName);
    _logger.info("Untarring segment: {} from: {} to: {}", segmentName, segmentTarFile, untarDir);
    try {
      // If an exception is thrown when untarring, it means the tar file is broken or not found after the retry. Thus,
      // there's no need to retry again.
      File untarredSegmentDir = TarCompressionUtils.untar(segmentTarFile, untarDir).get(0);
      _logger.info("Untarred segment: {} into: {}", segmentName, untarredSegmentDir);
      return untarredSegmentDir;
    } catch (Exception e) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.UNTAR_FAILURES, 1);
      throw e;
    }
  }

  /// Moves a downloaded segment into its index directory, like [#moveSegment(String, File)]. With
  /// `indexLoadingConfig` given and the server syncing segments on load, the segment is first reprocessed where it was
  /// downloaded, so that the move syncs the reprocessed segment before it is placed where it is loaded from: a failure
  /// or crash part way through never leaves an unsynced segment there, which a later load would serve as it is.
  protected File moveSegment(String segmentName, File untarredSegmentDir,
      @Nullable IndexLoadingConfig indexLoadingConfig, SegmentZKMetadata zkMetadata)
      throws Exception {
    if (indexLoadingConfig != null && _syncSegmentOnLoad) {
      ImmutableSegmentLoader.preprocessIfNeeded(untarredSegmentDir, indexLoadingConfig, _segmentOperationsThrottlerSet,
          zkMetadata, false);
    }
    return moveSegment(segmentName, untarredSegmentDir);
  }

  protected File moveSegment(String segmentName, File untarredSegmentDir)
      throws IOException {
    File indexDir = getSegmentDataDir(segmentName);
    // Replacing the segment data directory is destructive, and a deleted table shares the directory with a same-name
    // recreated table. Abort stale operations instead of mutating the directory after shutdown. Callers hold the
    // per-segment lock from the instance-wide SegmentLocks shared across table data managers, so the recreated
    // table's lock-holding operations on the same segment cannot interleave with this method.
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot replace data directory of segment: %s of table: %s",
        segmentName, _tableNameWithType);
    // Every download ends here. The untar wrote the files without syncing them, so make the downloaded segment durable
    // before it replaces the segment's directory and is loaded. If it cannot be synced, the directory is left as it
    // was and the downloaded segment is deleted with the temp dir.
    try {
      org.apache.pinot.common.utils.FileUtils.moveDirectoryDurably(untarredSegmentDir, indexDir, _syncSegmentOnLoad);
    } catch (SyncFailedException e) {
      throw e;
    } catch (Exception e) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.SEGMENT_DIR_MOVEMENT_FAILURES, 1);
      throw e;
    }
    return indexDir;
  }

  @VisibleForTesting
  File untarAndMoveSegment(String segmentName, File segmentTarFile, File tempRootDir)
      throws IOException {
    return moveSegment(segmentName, untarSegment(segmentName, segmentTarFile, tempRootDir));
  }

  @VisibleForTesting
  File getSegmentDataDir(String segmentName) {
    return new File(_indexDir, segmentName);
  }

  @Override
  public File getSegmentDataDir(String segmentName, @Nullable String segmentTier, TableConfig tableConfig) {
    if (segmentTier == null) {
      return getSegmentDataDir(segmentName);
    }
    String tierDataDir =
        TierConfigUtils.getDataDirForTier(tableConfig, segmentTier, _instanceDataManagerConfig.getTierConfigs());
    if (StringUtils.isEmpty(tierDataDir)) {
      return getSegmentDataDir(segmentName);
    }
    File tierTableDataDir = new File(tierDataDir, _tableNameWithType);
    return new File(tierTableDataDir, segmentName);
  }

  @Nullable
  protected String getSegmentCurrentTier(String segmentName) {
    SegmentDataManager segment = _segmentDataManagerMap.get(segmentName);
    if (segment != null && segment.getSegment() instanceof ImmutableSegment) {
      return ((ImmutableSegment) segment.getSegment()).getTier();
    }
    return null;
  }

  @VisibleForTesting
  protected File getTmpSegmentDataDir(String segmentName)
      throws IOException {
    File tmpDir = new File(_resourceTmpDir, segmentName);
    if (tmpDir.exists()) {
      FileUtils.deleteQuietly(tmpDir);
    }
    FileUtils.forceMkdir(tmpDir);
    return tmpDir;
  }

  /// Create a backup directory to handle failure of segment reloading.
  /// First rename index directory to segment backup directory so that original segment have all file
  /// descriptors point to the segment backup directory to ensure original segment serves queries properly.
  /// The original index directory is restored lazily, as depending on the conditions,
  /// it may be restored from the backup directory or segment downloaded from deep store.
  public void createBackup(File indexDir) {
    if (!indexDir.exists()) {
      return;
    }
    File parentDir = indexDir.getParentFile();
    File segmentBackupDir = new File(parentDir, indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    // Rename index directory to segment backup directory (atomic).
    Preconditions.checkState(indexDir.renameTo(segmentBackupDir),
        "Failed to rename index directory: %s to segment backup directory: %s", indexDir, segmentBackupDir);
  }

  /// Syncs the directory a reloaded segment was loaded from to durable storage before its backup is removed: every
  /// file, every directory bottom-up, and the segment directory's own entry in its parent. The reload may have copied,
  /// downloaded or rewritten it. The loaded directory is used rather than the original path because a tier-aware
  /// loader may have moved the segment. Segments without a local directory are skipped.
  private static void syncLoadedSegmentDirectory(ImmutableSegment segment)
      throws IOException {
    File loadedDir = segment.getSegmentMetadata().getIndexDir();
    if (loadedDir == null) {
      return;
    }
    org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(loadedDir);
    org.apache.pinot.common.utils.FileUtils.syncDirectory(loadedDir.getParentFile());
  }

  /// Remove the backup directory to mark the completion of segment reloading.
  /// First rename then delete is as renaming is an atomic operation, but deleting is not.
  /// When we rename the segment backup directory to segment temporary directory, we know the reload
  /// already succeeded, so that we can safely delete the segment temporary directory.
  public void removeBackup(File indexDir)
      throws IOException {
    File parentDir = indexDir.getParentFile();
    File segmentBackupDir = new File(parentDir, indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    if (!segmentBackupDir.exists()) {
      return;
    }
    // Rename segment backup directory to segment temporary directory (atomic).
    File segmentTempDir = new File(parentDir, indexDir.getName() + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);
    Preconditions.checkState(segmentBackupDir.renameTo(segmentTempDir),
        "Failed to rename segment backup directory: %s to segment temporary directory: %s", segmentBackupDir,
        segmentTempDir);
    FileUtils.deleteDirectory(segmentTempDir);
  }

  @Override
  public boolean tryLoadExistingSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig) {
    ImmutableSegment segment = tryLoadExistingSegmentWithoutRegistering(zkMetadata, indexLoadingConfig);
    if (segment == null) {
      return false;
    }
    addSegment(segment, zkMetadata);
    return true;
  }

  /// Just Loads a segment from the existing on-disk copy without registering it in `_segmentDataManagerMap` or
  /// invoking other hooks.
  /// Returns `null` when the on-disk copy is absent, has a stale CRC under or fails to load
  ///
  /// When the copy must be reprocessed to match the latest table config and schema and the server syncs segments on
  /// load, a copy of it is reprocessed and synced, then swapped in for it. The on-disk copy holds server-local state
  /// that the deep-store copy lacks, such as the upsert validDocIds snapshot. So if the copy cannot be made,
  /// reprocessed or synced, this throws instead of returning `null`: the segment fails to load rather than being
  /// replaced by a download, and the on-disk copy is left as it was, so that a retry reprocesses and syncs it again.
  @Nullable
  public ImmutableSegment tryLoadExistingSegmentWithoutRegistering(SegmentZKMetadata zkMetadata,
      IndexLoadingConfig indexLoadingConfig) {
    String segmentName = zkMetadata.getSegmentName();
    Preconditions.checkState(!_shutDown,
        "Table data manager is already shut down, cannot load existing segment: %s of table: %s", segmentName,
        _tableNameWithType);

    // Try to recover the segment from potential segment reloading failure.
    String segmentTier = zkMetadata.getTier();
    File indexDir = getSegmentDataDir(segmentName, segmentTier, indexLoadingConfig.getTableConfig());
    recoverReloadFailureQuietly(_tableNameWithType, segmentName, indexDir);

    // Creates the SegmentDirectory object to access the segment metadata.
    // The metadata is null if the segment doesn't exist yet.
    SegmentDirectory segmentDirectory =
        tryInitSegmentDirectory(segmentName, zkMetadata.getCrc(), indexLoadingConfig, zkMetadata);
    SegmentMetadataImpl segmentMetadata = (segmentDirectory == null) ? null : segmentDirectory.getSegmentMetadata();

    /*
    If:
    1. The segment doesn't exist on the server, or
    2. The segment status is marked as "DONE" in ZK metadata but there's a CRC mismatch
       between the ZK metadata and the local metadata CRC.
       - The "DONE" status confirms the COMMIT_END_METADATA call succeeded,
         and the segment is available either in deep storage or with a peer
         before discarding the local copy.
       The only exception is if the server does not check CRC on segment load.

    Then:
    We need to fall back to downloading the segment from deep storage to load it.
    */
    if (segmentMetadata == null) {
      _logger.info("Segment: {} does not exist", segmentName);
      closeSegmentDirectoryQuietly(segmentDirectory);
      return null;
    }
    if (isSegmentStatusCompleted(zkMetadata) && !hasSameCRC(zkMetadata, segmentMetadata)) {
      _logger.warn("Segment: {} has CRC changed from: {} to: {}", segmentName, segmentMetadata.getCrc(),
          zkMetadata.getCrc());
      if (_instanceDataManagerConfig.shouldCheckCRCOnSegmentLoad()) {
        closeSegmentDirectoryQuietly(segmentDirectory);
        return null;
      }
      _logger.info("Skipping CRC check for segment: {} as configured. Proceed to load segment.", segmentName);
    }

    // If the segment is still kept by the server, then we can
    // either load it directly if it's still consistent with latest table config and schema;
    // or reprocess it to reflect latest table config and schema before loading.
    // The directory the segment is reprocessed in: indexDir, or a copy of the segment when one is made.
    File preprocessDir = indexDir;
    try {
      if (!ImmutableSegmentLoader.needPreprocess(segmentDirectory, indexLoadingConfig)) {
        _logger.info("Segment: {} is consistent with latest table config and schema", segmentName);
      } else {
        _logger.info("Segment: {} needs reprocess to reflect latest table config and schema", segmentName);
        indexLoadingConfig = indexLoadingConfig.withStagedVectorIndexes(segmentDirectory, zkMetadata.getTier());
        if (indexLoadingConfig.isSyncSegmentOnLoad()) {
          // Reprocess a copy, so that the on-disk copy is unchanged until the reprocessed one is durable. The copy is
          // placed at the segment temporary directory, which the failure recovery at the start of a load deletes.
          // Without syncing, the reprocessed segment cannot be made durable anyway, so it is reprocessed in place.
          preprocessDir =
              new File(indexDir.getParentFile(), indexDir.getName() + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);
          if (preprocessDir.exists()) {
            FileUtils.forceDelete(preprocessDir);
          }
        }
        segmentDirectory.copyTo(preprocessDir);
        // Close the stale SegmentDirectory object and recreate it with reprocessed segment.
        closeSegmentDirectoryQuietly(segmentDirectory);
        segmentDirectory = null;
        ImmutableSegmentLoader.preprocess(preprocessDir, indexLoadingConfig, _segmentOperationsThrottlerSet,
            zkMetadata, false);
      }
    } catch (Exception e) {
      _logger.error("Failed to reprocess existing segment: {} with CRC: {} on tier: {}", segmentName,
          zkMetadata.getCrc(), TierConfigUtils.normalizeTierName(segmentTier), e);
      closeSegmentDirectoryQuietly(segmentDirectory);
      if (!preprocessDir.equals(indexDir)) {
        // Only the copy failed to be made or reprocessed, so the on-disk copy is unchanged. It may hold server-local
        // state that the deep-store copy lacks, so fail the load instead of replacing it with a download.
        FileUtils.deleteQuietly(preprocessDir);
        throw new RuntimeException("Failed to reprocess a copy of segment: " + segmentName, e);
      }
      return null;
    }
    if (!preprocessDir.equals(indexDir)) {
      // Outside the try above: a sync failure fails the load instead of falling back to a download.
      swapInReprocessedCopy(segmentName, preprocessDir, indexDir);
    }

    try {
      if (segmentDirectory == null) {
        segmentDirectory = initSegmentDirectory(segmentName, zkMetadata.getCrc(), indexLoadingConfig, zkMetadata);
      }
      ImmutableSegment segment = ImmutableSegmentLoader.load(segmentDirectory, indexLoadingConfig);
      _logger.info("Loaded existing segment: {} with CRC: {} on tier: {}", segmentName, zkMetadata.getCrc(),
          TierConfigUtils.normalizeTierName(segmentTier));
      return segment;
    } catch (Exception e) {
      _logger.error("Failed to load existing segment: {} with CRC: {} on tier: {}", segmentName, zkMetadata.getCrc(),
          TierConfigUtils.normalizeTierName(segmentTier), e);
      closeSegmentDirectoryQuietly(segmentDirectory);
      return null;
    }
  }

  /// Syncs the reprocessed copy of a segment and swaps it in for the segment's index directory, keeping the index
  /// directory as the backup until the swap is durable. A crash part way through leaves the backup, from which the
  /// next load restores the index directory, or the staging directory alone, which the next load deletes.
  ///
  /// @throws UncheckedIOException if the copy cannot be synced, in which case the copy is deleted and the index
  ///                              directory is left as it was. A failure to swap it in also throws, and the next load
  ///                              restores the index directory from the backup.
  private void swapInReprocessedCopy(String segmentName, File stagingDir, File indexDir) {
    try {
      org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(stagingDir);
    } catch (IOException e) {
      FileUtils.deleteQuietly(stagingDir);
      throw new UncheckedIOException(
          "Failed to sync reprocessed segment: " + segmentName + " of table: " + _tableNameWithType, e);
    }
    try {
      createBackup(indexDir);
      Preconditions.checkState(stagingDir.renameTo(indexDir), "Failed to rename: %s to: %s", stagingDir, indexDir);
      org.apache.pinot.common.utils.FileUtils.syncDirectory(indexDir.getParentFile());
      removeBackup(indexDir);
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to swap in reprocessed segment: " + segmentName + " of table: " + _tableNameWithType, e);
    }
  }

  @Nullable
  protected SegmentDirectory tryInitSegmentDirectory(String segmentName, long segmentCrc,
      IndexLoadingConfig indexLoadingConfig, @Nullable SegmentZKMetadata zkMetadata) {
    try {
      return initSegmentDirectory(segmentName, segmentCrc, indexLoadingConfig, zkMetadata);
    } catch (SegmentTierMoveException e) {
      // The segment could not be moved to another tier, e.g. its copy could not be made or synced. The segment is left
      // where it was, and may hold server-local state the deep-store copy lacks, so fail the load instead of
      // downloading the segment.
      throw new UncheckedIOException(
          "Failed to move segment: " + segmentName + " of table: " + _tableNameWithType + " to another tier", e);
    } catch (Exception e) {
      _logger.warn("Failed to initialize SegmentDirectory for segment: {} with error: {}", segmentName, e.getMessage());
      return null;
    }
  }

  /// Uses the same per-segment check as an only-if-needed reload ([#isReloadNeeded]), so this reports `true` exactly
  /// when such a reload would reload at least one segment. A segment whose check fails is reported as needing reload,
  /// matching how the reload treats it.
  @Override
  public boolean needReloadSegments()
      throws Exception {
    IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
    List<SegmentDataManager> segmentDataManagers = acquireAllSegments();
    boolean needReload = false;
    try {
      for (SegmentDataManager segmentDataManager : segmentDataManagers) {
        try {
          needReload = isReloadNeeded(segmentDataManager, indexLoadingConfig);
        } catch (Exception e) {
          _logger.warn("Caught exception while checking whether segment: {} needs reload",
              segmentDataManager.getSegmentName(), e);
          needReload = true;
        }
        if (needReload) {
          break;
        }
      }
    } finally {
      for (SegmentDataManager segmentDataManager : segmentDataManagers) {
        releaseSegment(segmentDataManager);
      }
    }
    return needReload;
  }

  @Override
  public List<StaleSegment> getStaleSegments() {
    IndexLoadingConfig indexLoadingConfig = fetchIndexLoadingConfig();
    List<StaleSegment> staleSegments = new ArrayList<>();
    List<SegmentDataManager> segmentDataManagers = acquireAllSegments();
    long startTimeMs = System.currentTimeMillis();
    try {
      for (SegmentDataManager segmentDataManager : segmentDataManagers) {
        StaleSegment response = isSegmentStale(indexLoadingConfig, segmentDataManager);
        if (response.isStale()) {
          staleSegments.add(response);
        }
      }
    } finally {
      for (SegmentDataManager segmentDataManager : segmentDataManagers) {
        releaseSegment(segmentDataManager);
      }
      LOGGER.info("Time Taken to get stale segments: {} ms", System.currentTimeMillis() - startTimeMs);
    }

    return staleSegments;
  }

  public StaleSegment isSegmentStale(IndexLoadingConfig indexLoadingConfig, SegmentDataManager segmentDataManager) {
    TableConfig tableConfig = indexLoadingConfig.getTableConfig();
    Schema schema = indexLoadingConfig.getSchema();
    assert tableConfig != null && schema != null;

    String tableNameWithType = tableConfig.getTableName();
    Map<String, FieldIndexConfigs> indexConfigsMap =
        FieldIndexConfigsUtil.createIndexConfigsByColName(tableConfig, schema);

    String segmentName = segmentDataManager.getSegmentName();
    IndexSegment segment = segmentDataManager.getSegment();
    SegmentMetadata segmentMetadata = segment.getSegmentMetadata();
    Set<String> segmentPhysicalColumns = segment.getPhysicalColumnNames();

    // Time column changed
    String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
    if (timeColumn != null) {
      if (segmentMetadata.getTimeColumn() == null || !segmentMetadata.getTimeColumn().equals(timeColumn)) {
        LOGGER.debug("tableNameWithType: {}, segmentName: {}, change: time column", tableNameWithType, segmentName);
        return new StaleSegment(segmentName, true, "time column");
      }
    }

    List<String> sortedColumns = tableConfig.getIndexingConfig().getSortedColumn();
    String sortedColumn = CollectionUtils.isNotEmpty(sortedColumns) ? sortedColumns.get(0) : null;

    String partitionColumn = null;
    ColumnPartitionConfig partitionConfig = null;
    SegmentPartitionConfig segmentPartitionConfig = tableConfig.getIndexingConfig().getSegmentPartitionConfig();
    // NOTE: Partition can only be enabled on a single column
    if (segmentPartitionConfig != null && segmentPartitionConfig.getColumnPartitionMap().size() == 1) {
      Map.Entry<String, ColumnPartitionConfig> entry =
          segmentPartitionConfig.getColumnPartitionMap().entrySet().iterator().next();
      partitionColumn = entry.getKey();
      partitionConfig = entry.getValue();
    }

    Set<String> columnsInSegment = segmentMetadata.getAllColumns();

    // Timestamp index changed: compare the set of $col$GRANULARITY columns expected by the current table config
    // against those physically present in the segment. Any mismatch (granularity added, granularity removed, or
    // index fully removed) means the segment must be reloaded so SegmentPreProcessor can add/drop the derived
    // columns. This check runs before the generic "column added" check to prevent $col$GRANULARITY columns from
    // being misreported as "column added" when a timestamp index is first configured.
    Set<String> expectedTimestampColumns = TimestampIndexUtils.extractColumnsWithGranularity(tableConfig);
    Set<String> segmentTimestampColumns = segmentPhysicalColumns.stream()
        .filter(TimestampIndexUtils::isValidColumnWithGranularity)
        .collect(Collectors.toSet());
    if (!expectedTimestampColumns.equals(segmentTimestampColumns)) {
      LOGGER.debug("tableNameWithType: {}, segmentName: {}, change: timestamp index", tableNameWithType, segmentName);
      return new StaleSegment(segmentName, true, "timestamp index changed");
    }

    // Column is added (exclude $col$GRANULARITY columns, which are managed by the timestamp index check above)
    Set<String> nonTimestampSchemaColumns = schema.getPhysicalColumnNames().stream()
        .filter(col -> !TimestampIndexUtils.isValidColumnWithGranularity(col))
        .collect(Collectors.toSet());
    if (!columnsInSegment.containsAll(nonTimestampSchemaColumns)) {
      LOGGER.debug("tableNameWithType: {}, segmentName: {}, change: column added", tableNameWithType, segmentName);
      return new StaleSegment(segmentName, true, "column added");
    }

    // Get Index configuration for the Table Config
    Set<String> noDictionaryColumns =
        FieldIndexConfigsUtil.columnsWithIndexDisabled(StandardIndexes.dictionary(), indexConfigsMap);
    Set<String> bloomFilters =
        FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.bloomFilter(), indexConfigsMap);
    Set<String> jsonIndex = FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.json(), indexConfigsMap);
    Set<String> invertedIndex =
        FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.inverted(), indexConfigsMap);
    Set<String> nullValueVectorIndex =
        FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.nullValueVector(), indexConfigsMap);
    Set<String> rangeIndex = FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.range(), indexConfigsMap);
    Set<String> h3Indexes = FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.h3(), indexConfigsMap);
    Set<String> fstIndexes = FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.fst(), indexConfigsMap);
    Set<String> textIndexes = FieldIndexConfigsUtil.columnsWithIndexEnabled(StandardIndexes.text(), indexConfigsMap);

    MultiColumnTextIndexConfig multiColumnTextIndex = tableConfig.getIndexingConfig().getMultiColumnTextIndexConfig();
    MultiColumnTextMetadata multiColumnTextMeta = segmentMetadata.getMultiColumnTextMetadata();
    if (MultiColumnTextIndexHandler.shouldModifyMultiColTextIndex(multiColumnTextIndex, multiColumnTextMeta)) {
      return new StaleSegment(segmentName, true, "multi-column text index");
    }

    List<StarTreeIndexConfig> starTreeIndexConfigsFromTableConfig =
        tableConfig.getIndexingConfig().getStarTreeIndexConfigs();

    // Get the index configuration for StarTree index from segment metadata as JsonNode.
    List<StarTreeV2> starTreeIndexMetadata = segment.getStarTrees();

    // Generate StarTree index builder config from the segment metadata.
    List<StarTreeV2BuilderConfig> builderConfigFromSegmentMetadata = new ArrayList<>();
    if (starTreeIndexMetadata != null) {
      for (StarTreeV2 starTreeV2 : starTreeIndexMetadata) {
        builderConfigFromSegmentMetadata.add(StarTreeV2BuilderConfig.fromMetadata(starTreeV2.getMetadata()));
      }
    }

    // Generate StarTree index builder configs from the table config.
    List<StarTreeV2BuilderConfig> builderConfigFromTableConfigs =
        StarTreeBuilderUtils.generateBuilderConfigs(starTreeIndexConfigsFromTableConfig,
            tableConfig.getIndexingConfig().isEnableDefaultStarTree(), segmentMetadata);

    // Check if there is a mismatch between the StarTree index builder configs from the table config and the segment
    // metadata.
    if (!StarTreeBuilderUtils.areStarTreeBuilderConfigListsEqual(builderConfigFromTableConfigs,
        builderConfigFromSegmentMetadata)) {
      return new StaleSegment(segmentName, true, "startree index");
    }

    for (String columnName : segmentPhysicalColumns) {
      // $col$GRANULARITY columns are fully managed by the dedicated timestamp index check above.
      // Skip them here to avoid false positives on "column deleted", "range index changed", etc.
      if (TimestampIndexUtils.isValidColumnWithGranularity(columnName)) {
        continue;
      }

      ColumnMetadata columnMetadata = segmentMetadata.getColumnMetadataFor(columnName);
      DataSource source = segment.getDataSource(columnName);
      assert columnMetadata != null && source != null;
      FieldSpec fieldSpecInSchema = schema.getFieldSpecFor(columnName);

      // Column is deleted
      if (fieldSpecInSchema == null) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: column deleted",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "column deleted: " + columnName);
      }

      // Field type changed
      if (columnMetadata.getFieldType().compareTo(fieldSpecInSchema.getFieldType()) != 0) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: field type", tableNameWithType,
            columnName, segmentName);
        return new StaleSegment(segmentName, true, "field type changed: " + columnName);
      }

      // Data type changed
      if (!columnMetadata.getDataType().equals(fieldSpecInSchema.getDataType())) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: data type", tableNameWithType,
            columnName, segmentName);
        return new StaleSegment(segmentName, true, "data type changed: " + columnName);
      }

      // SV/MV changed
      if (columnMetadata.isSingleValue() != fieldSpecInSchema.isSingleValueField()) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: single / multi value",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "single / multi value changed: " + columnName);
      }

      // TODO: detect if an index changes from Dictionary to Variable Length Dictionary or vice versa.
      // TODO: RV TEST
      boolean colHasDictionary = columnMetadata.hasDictionary();
      // Encoding changed
      if (colHasDictionary == noDictionaryColumns.contains(columnName)) {
        // Check if dictionary update is needed
        // 1. If the segment metadata has dictionary enabled and table has it disabled, its incompatible and refresh is
        // needed.
        // 2. If segment metadata has dictionary disabled, check if it has to be overridden. If not overridden,
        // refresh is needed, since table has it enabled.
        boolean incompatible = colHasDictionary || DictionaryIndexType.ignoreDictionaryOverride(
            tableConfig.getIndexingConfig().isOptimizeDictionary(),
            tableConfig.getIndexingConfig().isOptimizeDictionaryForMetrics(),
            tableConfig.getIndexingConfig().getNoDictionarySizeRatioThreshold(),
            tableConfig.getIndexingConfig().getNoDictionaryCardinalityRatioThreshold(), fieldSpecInSchema,
            indexConfigsMap.get(columnName), columnMetadata.getCardinality(), columnMetadata.getTotalNumberOfEntries());
        if (incompatible) {
          LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: dictionary encoding,",
              tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "dictionary encoding changed: " + columnName);
        } else {
          LOGGER.debug("tableNameWithType: {}, segmentName: {}, no change as dictionary overrides applied to col: {}",
              tableNameWithType, segmentName, columnName);
        }
      }

      // Sorted column not sorted
      if (columnName.equals(sortedColumn) && !columnMetadata.isSorted()) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: sort column", tableNameWithType,
            columnName, segmentName);
        return new StaleSegment(segmentName, true, "sort column changed: " + columnName);
      }

      if (Objects.isNull(source.getBloomFilter()) == bloomFilters.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: bloom filter changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "bloom filter changed: " + columnName);
      }

      if (Objects.isNull(source.getJsonIndex()) == jsonIndex.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: json index changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "json index changed: " + columnName);
      }

      if (Objects.isNull(source.getTextIndex()) == textIndexes.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: text index changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "text index changed: " + columnName);
      }

      if (Objects.isNull(source.getFSTIndex()) == fstIndexes.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: fst index changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "fst index changed: " + columnName);
      }

      if (Objects.isNull(source.getH3Index()) == h3Indexes.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: h3 index changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "hst index changed: " + columnName);
      }

      // If a segment is sorted then it will automatically be given an inverted index and that overrides the
      // TableConfig setting
      if (columnMetadata.isSorted()) {
        // If a column is sorted and does not have an inverted index but the table config does have an inverted index.
        // But do not remove the inverted index from a sorted column even if the table config has no inverted index.
        if (Objects.isNull(source.getInvertedIndex()) && invertedIndex.contains(columnName)) {
          LOGGER.debug(
              "tableNameWithType: {}, columnName: {}, segmentName: {}, change: inverted index added to sorted column",
              tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "invert index added to sort column: " + columnName);
        }
      } else {
        if ((Objects.isNull(source.getInvertedIndex())) == invertedIndex.contains(columnName)) {
          LOGGER.debug(
              "tableNameWithType: {}, columnName: {}, segmentName: {}, change: inverted index changed on unsorted "
                  + "column", tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "inverted index changed on unsorted column: " + columnName);
        }
      }

      // If a column has a NVV Reader and the Table Config says that it should not, then the NVV Reader can be removed.
      // BUT if a column does NOT have a NVV Reader it cannot be added after the segment is created. So, for this check
      // only check to see if an existing NVV Reader should be removed, but do not check if an NVV Reader needs to be
      // added.
      if (!Objects.isNull(source.getNullValueVector()) && !nullValueVectorIndex.contains(columnName)) {
        LOGGER.debug(
            "tableNameWithType: {}, columnName: {}, segmentName: {}, change: null value vector index removed from "
                + "column and cannot be added back to this segment.", tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "null value vector index removed from column: " + columnName);
      }

      if (Objects.isNull(source.getRangeIndex()) == rangeIndex.contains(columnName)) {
        LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: range index changed",
            tableNameWithType, columnName, segmentName);
        return new StaleSegment(segmentName, true, "range index changed: " + columnName);
      }

      // Partition changed or segment not properly partitioned
      if (columnName.equals(partitionColumn)) {
        PartitionFunction partitionFunction = columnMetadata.getPartitionFunction();
        if (partitionFunction == null) {
          LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: partition function",
              tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "partition function added: " + columnName);
        }
        if (!partitionFunction.getName().equalsIgnoreCase(partitionConfig.getFunctionName())) {
          LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: partition function name",
              tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "partition function name changed: " + columnName);
        }
        if (partitionFunction.getNumPartitions() != partitionConfig.getNumPartitions()) {
          LOGGER.debug("tableNameWithType: {}, columnName: {},, segmentName: {}, change: num partitions",
              tableNameWithType, columnName, segmentName);
          return new StaleSegment(segmentName, true, "num partitions changed: " + columnName);
        }
        Set<Integer> partitions = columnMetadata.getPartitions();
        if (partitions == null || partitions.size() != 1) {
          LOGGER.debug("tableNameWithType: {}, columnName: {}, segmentName: {}, change: partitions", tableNameWithType,
              columnName, segmentName);
          return new StaleSegment(segmentName, true, "partitions changed: " + columnName);
        }
      }
    }

    return new StaleSegment(segmentName, false, null);
  }

  protected SegmentDirectory initSegmentDirectory(String segmentName, long segmentCrc,
      IndexLoadingConfig indexLoadingConfig, @Nullable SegmentZKMetadata zkMetadata)
      throws Exception {
    SegmentDirectoryLoader segmentDirectoryLoader =
        SegmentDirectoryLoaderRegistry.getSegmentDirectoryLoader(indexLoadingConfig.getSegmentDirectoryLoader());
    File indexDir =
        getSegmentDataDir(segmentName, indexLoadingConfig.getSegmentTier(), indexLoadingConfig.getTableConfig());
    return segmentDirectoryLoader.load(indexDir.toURI(),
        createSegmentDirectoryLoaderContext(segmentName, segmentCrc, indexLoadingConfig, zkMetadata));
  }

  /// Creates the context with which [#initSegmentDirectory] loads the segment's directory on the tier of
  /// `indexLoadingConfig`.
  protected SegmentDirectoryLoaderContext createSegmentDirectoryLoaderContext(String segmentName, long segmentCrc,
      IndexLoadingConfig indexLoadingConfig, @Nullable SegmentZKMetadata zkMetadata) {
    SegmentDirectoryLoaderContext loaderContext = new SegmentDirectoryLoaderContext.Builder()
        .setReadMode(indexLoadingConfig.getReadMode())
        .setTableConfig(indexLoadingConfig.getTableConfig())
        .setSchema(indexLoadingConfig.getSchema())
        .setInstanceId(indexLoadingConfig.getInstanceId())
        .setTableDataDir(indexLoadingConfig.getTableDataDir())
        .setSegmentName(segmentName)
        .setSegmentCrc(segmentCrc)
        .setSegmentTier(indexLoadingConfig.getSegmentTier())
        .setInstanceTierConfigs(indexLoadingConfig.getInstanceTierConfigs())
        .setSegmentCustomConfigs(zkMetadata != null ? zkMetadata.getCustomMap() : Map.of())
        .setSyncSegmentOnLoad(indexLoadingConfig.isSyncSegmentOnLoad())
        .build();
    return indexLoadingConfig.isMappedSegmentMetadataEnabled() ? loaderContext.withMappedMetadataEnabled()
        : loaderContext;
  }

  // CRC check can be performed on both segment CRC and data CRC (if available) based on the ZK property value of
  // useDataCRC.
  public static boolean hasSameCRC(SegmentZKMetadata zkMetadata, SegmentMetadata localMetadata) {
    if (zkMetadata.getCrc() == localMetadata.getCrc()) {
      return true;
    }
    return zkMetadata.isUseDataCrc()
        && zkMetadata.getDataCrc() >= 0
        && localMetadata.getDataCrc() >= 0
        && zkMetadata.getDataCrc() == localMetadata.getDataCrc();
  }

  protected static void recoverReloadFailureQuietly(String tableNameWithType, String segmentName, File indexDir) {
    try {
      LoaderUtils.reloadFailureRecovery(indexDir);
    } catch (Exception e) {
      LOGGER.warn("Failed to recover segment: {} of table: {} due to error: {}", segmentName, tableNameWithType,
          e.getMessage());
    }
  }

  protected static void closeSegmentDirectoryQuietly(SegmentDirectory segmentDirectory) {
    if (segmentDirectory != null) {
      try {
        segmentDirectory.close();
      } catch (Exception e) {
        LOGGER.warn("Failed to close SegmentDirectory due to error: {}", e.getMessage());
      }
    }
  }

  /// Returns the configured peer download scheme if peer-to-peer download is enabled; otherwise null.
  @Nullable
  public String getPeerDownloadScheme() {
    return _peerDownloadScheme;
  }
}
