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
package org.apache.pinot.server.starter.helix;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixManager;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.config.provider.LogicalTableMetadataCache;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.restlet.resources.SegmentErrorInfo;
import org.apache.pinot.core.data.manager.BaseTableDataManager;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.data.manager.LogicalTableContext;
import org.apache.pinot.core.data.manager.provider.TableDataManagerProvider;
import org.apache.pinot.core.data.manager.realtime.PinotFSSegmentUploader;
import org.apache.pinot.core.data.manager.realtime.RealtimeSegmentDataManager;
import org.apache.pinot.core.data.manager.realtime.RealtimeTableDataManager;
import org.apache.pinot.core.data.manager.realtime.SegmentBuildTimeLeaseExtender;
import org.apache.pinot.core.data.manager.realtime.SegmentUploader;
import org.apache.pinot.core.data.manager.realtime.ServerIngestionOomProtectionManager;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.server.realtime.ServerSegmentCompletionProtocolHandler;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.TimestampIndexUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.util.Objects.requireNonNull;


/// The class `HelixInstanceDataManager` is the instance data manager based on Helix.
@ThreadSafe
public class HelixInstanceDataManager implements InstanceDataManager {
  private static final Logger LOGGER = LoggerFactory.getLogger(HelixInstanceDataManager.class);

  // Under the class lock, co-located servers share the lease executor until the last manager shuts down.
  private static int _leaseExecutorUsers;
  private boolean _ownsLeaseExecutor;

  private final Map<String, TableDataManager> _tableDataManagerMap = new ConcurrentHashMap<>();
  /// Serializes table creation with the previous owner's entire shutdown, including table-scoped resource cleanup
  /// such as the segment build time lease extender. Acquire it before changing [#_tableDataManagerMap], and release
  /// it before calling the table's segment-add methods. Values are weak so idle tables do not accumulate locks; a
  /// lock stays strongly reachable from its holder for as long as it is held.
  private final LoadingCache<String, Lock> _tableLifecycleLocks =
      CacheBuilder.newBuilder().weakValues().build(CacheLoader.from(() -> new ReentrantLock()));

  // Logical table metadata cache to cache logical table configs, schemas, and offline/realtime table configs.
  private final LogicalTableMetadataCache _logicalTableMetadataCache = new LogicalTableMetadataCache();

  /// Intentionally shared across all table data managers, including successive incarnations of the same table name:
  /// a deleted table's stale segment operation and a recreated same-name table's operation on a colliding segment
  /// name must serialize on one lock. The shutdown re-checks in `BaseTableDataManager.moveSegment` and
  /// `RealtimeTableDataManager.doAddConsumingSegment` rely on this, so do not make these locks per table.
  private final SegmentLocks _segmentLocks = new SegmentLocks();

  private HelixInstanceDataManagerConfig _instanceDataManagerConfig;
  private String _instanceId;
  private TableDataManagerProvider _tableDataManagerProvider;
  private ServerReloadJobStatusCache _reloadJobStatusCache;
  private HelixManager _helixManager;
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;
  private SegmentUploader _segmentUploader;
  private BooleanSupplier _isServerReadyToConsumeData = () -> false;
  private BooleanSupplier _isServerReadyToServeQueries = () -> false;
  private ServerIngestionOomProtectionManager.ServerThrottleState _serverIngestionOomProtectionThrottleState;

  // Fixed size LRU cache for storing last N errors on the instance.
  // Key is TableNameWithType-SegmentName pair.
  private Cache<Pair<String, String>, SegmentErrorInfo> _errorCache;
  // Cache for recently deleted tables to prevent re-creating them accidentally.
  // Key is table name with type, value is deletion time.
  protected Cache<String, Long> _recentlyDeletedTables;

  private SegmentReloadSemaphore _segmentReloadSemaphore;
  private ExecutorService _segmentReloadRefreshExecutor;

  private boolean _enableAsyncSegmentRefresh;

  @Nullable
  private ExecutorService _segmentPreloadExecutor;

  @Override
  public void setSupplierOfIsServerReadyToConsumeData(BooleanSupplier isServerReadyToConsumeData) {
    _isServerReadyToConsumeData = isServerReadyToConsumeData;
  }

  @Override
  public void setSupplierOfIsServerReadyToServeQueries(BooleanSupplier isServingQueries) {
    _isServerReadyToServeQueries = isServingQueries;
  }

  @Override
  public synchronized void init(PinotConfiguration config, HelixManager helixManager, ServerMetrics serverMetrics,
      @Nullable SegmentOperationsThrottlerSet segmentOperationsThrottlerSet,
      ServerReloadJobStatusCache reloadJobStatusCache)
      throws Exception {
    LOGGER.info("Initializing Helix instance data manager");

    _instanceDataManagerConfig = new HelixInstanceDataManagerConfig(config);
    LOGGER.info("HelixInstanceDataManagerConfig: {}", _instanceDataManagerConfig.getConfig());
    _instanceId = _instanceDataManagerConfig.getInstanceId();
    _helixManager = helixManager;
    _reloadJobStatusCache = requireNonNull(reloadJobStatusCache, "reloadJobStatusCache cannot be null");
    _serverIngestionOomProtectionThrottleState =
        ServerIngestionOomProtectionManager.createServerThrottleState(config, serverMetrics);
    String tableDataManagerProviderClass = _instanceDataManagerConfig.getTableDataManagerProviderClass();
    LOGGER.info("Initializing table data manager provider of class: {}", tableDataManagerProviderClass);
    _tableDataManagerProvider = PluginManager.get().createInstance(tableDataManagerProviderClass);
    _tableDataManagerProvider.init(_instanceDataManagerConfig, helixManager, _segmentLocks,
        segmentOperationsThrottlerSet,
        _reloadJobStatusCache);
    _segmentUploader = new PinotFSSegmentUploader(_instanceDataManagerConfig.getSegmentStoreUri(),
        ServerSegmentCompletionProtocolHandler.getSegmentUploadRequestTimeoutMs(), serverMetrics);

    initInstanceDataDir();
    initInstanceSegmentTarDir();

    // Initialize a semaphore and a fixed thread pool to reload/refresh segments in parallel.
    int maxParallelRefreshThreads = getMaxParallelRefreshThreads();
    Preconditions.checkArgument(maxParallelRefreshThreads > 0,
        "'pinot.server.instance.max.parallel.refresh.threads' must be positive, got: " + maxParallelRefreshThreads);
    _segmentReloadSemaphore = new SegmentReloadSemaphore(maxParallelRefreshThreads);
    _segmentReloadRefreshExecutor = Executors.newFixedThreadPool(maxParallelRefreshThreads,
        new ThreadFactoryBuilder().setNameFormat("segment-reload-refresh-thread-%d").build());
    LOGGER.info("Created SegmentReloadRefreshExecutor with pool size: {}", maxParallelRefreshThreads);
    int maxSegmentPreloadThreads = _instanceDataManagerConfig.getMaxSegmentPreloadThreads();
    if (maxSegmentPreloadThreads > 0) {
      _segmentPreloadExecutor = Executors.newFixedThreadPool(maxSegmentPreloadThreads,
          new ThreadFactoryBuilder().setNameFormat("segment-preload-thread-%d").build());
      LOGGER.info("Created SegmentPreloadExecutor with pool size: {}", maxSegmentPreloadThreads);
    } else {
      LOGGER.info("SegmentPreloadExecutor was not created with pool size: {}", maxSegmentPreloadThreads);
    }
    _enableAsyncSegmentRefresh = isAsyncSegmentRefreshEnabled();
    LOGGER.info("Segment refresh asynchronous handling is {}", _enableAsyncSegmentRefresh ? "enabled" : "disabled");
    LOGGER.info("Initialized Helix instance data manager");

    // Initialize the error cache and recently deleted tables cache
    _errorCache = CacheBuilder.newBuilder().maximumSize(_instanceDataManagerConfig.getErrorCacheSize()).build();
    _recentlyDeletedTables = CacheBuilder.newBuilder()
        .expireAfterWrite(_instanceDataManagerConfig.getDeletedTablesCacheTtlMinutes(), TimeUnit.MINUTES).build();
    synchronized (HelixInstanceDataManager.class) {
      if (!_ownsLeaseExecutor) {
        SegmentBuildTimeLeaseExtender.initExecutor();
        _leaseExecutorUsers++;
        _ownsLeaseExecutor = true;
      }
    }
  }

  ServerIngestionOomProtectionManager.ServerThrottleState getServerIngestionOomProtectionThrottleState() {
    return _serverIngestionOomProtectionThrottleState;
  }

  @VisibleForTesting
  void initInstanceDataDir() {
    File instanceDataDir = new File(_instanceDataManagerConfig.getInstanceDataDir());
    if (!instanceDataDir.exists()) {
      Preconditions.checkState(!_instanceDataManagerConfig.shouldFailOnMissingInstanceDataDir(),
          "Instance data dir does not exist: %s (%s=true)", instanceDataDir,
          Server.CONFIG_OF_INSTANCE_DATA_DIR_FAIL_ON_MISSING);
      Preconditions.checkState(instanceDataDir.mkdirs(), "Failed to create instance data dir: %s", instanceDataDir);
    } else {
      // Clean up the _tmp (consuming segments) dir and empty table data dir
      File[] tableDataDirs = instanceDataDir.listFiles((dir, name) -> TableNameBuilder.isTableResource(name));
      if (tableDataDirs != null) {
        for (File tableDataDir : tableDataDirs) {
          File resourceTempDir = new File(tableDataDir, RealtimeSegmentDataManager.RESOURCE_TEMP_DIR_NAME);
          try {
            FileUtils.deleteDirectory(resourceTempDir);
          } catch (IOException e) {
            LOGGER.error("Failed to delete temporary resource dir: {}, continue with error", resourceTempDir, e);
          }
          try {
            if (FileUtils.isEmptyDirectory(tableDataDir)) {
              FileUtils.deleteDirectory(tableDataDir);
            }
          } catch (IOException e) {
            LOGGER.error("Failed to delete empty table data dir: {}, continue with error", tableDataDir, e);
          }
        }
      }
    }
    ensureDirectoryWritable(instanceDataDir, "instance data dir");
  }

  @VisibleForTesting
  void initInstanceSegmentTarDir() {
    File instanceSegmentTarDir = new File(_instanceDataManagerConfig.getInstanceSegmentTarDir());
    if (!instanceSegmentTarDir.exists()) {
      Preconditions.checkState(instanceSegmentTarDir.mkdirs(), "Failed to create instance segment tar dir: %s",
          instanceSegmentTarDir);
    }
    ensureDirectoryWritable(instanceSegmentTarDir, "instance segment tar dir");
  }

  @VisibleForTesting
  static void ensureDirectoryWritable(File directory, String directoryDescription) {
    Preconditions.checkState(directory.isDirectory(), "Expected %s to be a directory: %s", directoryDescription,
        directory);

    File probeFile = null;
    try {
      probeFile = File.createTempFile(".pinot-writability-check-", ".tmp", directory);
    } catch (IOException e) {
      throw new IllegalStateException("Cannot write to the " + directoryDescription + ": " + directory, e);
    } finally {
      if (probeFile != null) {
        Preconditions.checkState(probeFile.delete(), "Failed to delete writability check file: %s", probeFile);
      }
    }
  }

  @Override
  public List<File> getConsumerDirPaths() {
    List<File> consumerDirs = new ArrayList<>();
    for (TableDataManager tableDataManager : _tableDataManagerMap.values()) {
      if (tableDataManager instanceof RealtimeTableDataManager) {
        File consumerDir = ((RealtimeTableDataManager) tableDataManager).getConsumerDirPath();
        consumerDirs.add(consumerDir);
      }
    }
    return consumerDirs;
  }

  @Override
  public String getInstanceDataDir() {
    return _instanceDataManagerConfig.getInstanceDataDir();
  }

  @Override
  public String getInstanceId() {
    return _instanceId;
  }

  @Override
  public synchronized void start() {
    _propertyStore = _helixManager.getHelixPropertyStore();
    // Initialize logical table metadata cache
    _logicalTableMetadataCache.init(_propertyStore);

    LOGGER.info("Helix instance data manager started");
  }

  @Override
  public synchronized void shutDown() {
    _segmentReloadRefreshExecutor.shutdownNow();
    if (_segmentPreloadExecutor != null) {
      _segmentPreloadExecutor.shutdownNow();
    }
    if (!_tableDataManagerMap.isEmpty()) {
      int numThreads = Math.min(Runtime.getRuntime().availableProcessors(), _tableDataManagerMap.size());
      ExecutorService stopExecutorService = Executors.newFixedThreadPool(numThreads);
      for (TableDataManager tableDataManager : _tableDataManagerMap.values()) {
        stopExecutorService.submit(tableDataManager::shutDown);
      }
      stopExecutorService.shutdown();
      try {
        // Wait at most 10 minutes before exiting this method.
        if (!stopExecutorService.awaitTermination(10, TimeUnit.MINUTES)) {
          stopExecutorService.shutdownNow();
        }
      } catch (InterruptedException e) {
        stopExecutorService.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }
    synchronized (HelixInstanceDataManager.class) {
      if (_ownsLeaseExecutor) {
        _ownsLeaseExecutor = false;
        if (--_leaseExecutorUsers == 0) {
          SegmentBuildTimeLeaseExtender.shutdownExecutor();
        }
      }
    }
    // shutdown logical table metadata cache
    _logicalTableMetadataCache.shutdown();
    LOGGER.info("Helix instance data manager shut down");
  }

  @Override
  public void deleteTable(String tableNameWithType, long deletionTimeMs)
      throws Exception {
    Lock lifecycleLock = _tableLifecycleLocks.getUnchecked(tableNameWithType);
    lifecycleLock.lock();
    try {
      // The first segment callback can arrive after deletion, before a manager has ever been created.
      // Keep the newest deletion timestamp when duplicate or out-of-order deletion messages arrive.
      _recentlyDeletedTables.asMap().merge(tableNameWithType, deletionTimeMs, Math::max);
      TableDataManager tableDataManager = _tableDataManagerMap.remove(tableNameWithType);
      if (tableDataManager == null) {
        LOGGER.warn("Failed to find table data manager for table: {}, skip deleting the table", tableNameWithType);
        return;
      }
      // Shutdown can wait for segment callbacks, so do not run it inside a map computation.
      LOGGER.info("Shutting down table data manager for table: {}", tableNameWithType);
      tableDataManager.setDeleted(true);
      tableDataManager.shutDown();
      LOGGER.info("Finished shutting down table data manager for table: {}", tableNameWithType);
    } finally {
      lifecycleLock.unlock();
    }
  }

  @Override
  public void addOnlineSegment(String tableNameWithType, String segmentName)
      throws Exception {
    getOrCreateTableDataManager(tableNameWithType).addOnlineSegment(segmentName);
  }

  @Override
  public void addConsumingSegment(String realtimeTableName, String segmentName)
      throws Exception {
    getOrCreateTableDataManager(realtimeTableName).addConsumingSegment(segmentName);
  }

  /// Returns the table data manager, creating and starting it under the table's lifecycle lock when absent. The
  /// lock-free fast path can return a manager that a concurrent [#deleteTable] is shutting down; that manager's
  /// segment-add methods reject the operation once shutdown has closed admission. The slow path waits for such a
  /// shutdown to finish before creating the replacement.
  private TableDataManager getOrCreateTableDataManager(String tableNameWithType) {
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      return tableDataManager;
    }
    Lock lifecycleLock = _tableLifecycleLocks.getUnchecked(tableNameWithType);
    lifecycleLock.lock();
    try {
      return _tableDataManagerMap.computeIfAbsent(tableNameWithType, this::createTableDataManager);
    } finally {
      lifecycleLock.unlock();
    }
  }

  /// Creates and starts a table data manager; callers must hold the table's lifecycle lock. A recently deleted table
  /// is recreated only from a table config created after its newest recorded deletion, and the deletion record is
  /// cleared only after the manager has started, so a failed creation keeps rejecting stale configs.
  @VisibleForTesting
  TableDataManager createTableDataManager(String tableNameWithType) {
    LOGGER.info("Creating table data manager for table: {}", tableNameWithType);
    Long tableDeleteTimeMs = _recentlyDeletedTables.getIfPresent(tableNameWithType);
    Stat recreatedTableStat = null;
    if (tableDeleteTimeMs != null) {
      long currentTimeMs = System.currentTimeMillis();
      LOGGER.info("Table: {} was recently deleted (deleted {}ms ago), checking table config creation timestamp",
          tableNameWithType, currentTimeMs - tableDeleteTimeMs);
      recreatedTableStat = _propertyStore.getStat(
          ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableNameWithType), AccessOption.PERSISTENT);
      Preconditions.checkState(recreatedTableStat != null, "Failed to find table config for table: %s",
          tableNameWithType);
      long tableCreationTimeMs = recreatedTableStat.getCtime();
      Preconditions.checkState(tableCreationTimeMs > tableDeleteTimeMs,
          "Table: %s was recently deleted (deleted %sms ago) but the table config was created before that (created "
              + "%sms ago)", tableNameWithType, currentTimeMs - tableDeleteTimeMs, currentTimeMs - tableCreationTimeMs);
    }
    // Read schema before config so a concurrent migration cannot remove transforms from both views.
    Schema schema = ZKMetadataProvider.getTableSchema(_propertyStore, tableNameWithType);
    Preconditions.checkState(schema != null, "Failed to find schema for table: %s", tableNameWithType);
    TableConfig tableConfig;
    if (recreatedTableStat != null) {
      Pair<TableConfig, Stat> tableConfigAndStat =
          ZKMetadataProvider.getTableConfigWithStat(_propertyStore, tableNameWithType);
      Preconditions.checkState(tableConfigAndStat != null
              && tableConfigAndStat.getRight().getCzxid() == recreatedTableStat.getCzxid()
              && tableConfigAndStat.getRight().getCtime() == recreatedTableStat.getCtime(),
          "Table: %s was deleted or recreated while reading its schema", tableNameWithType);
      tableConfig = tableConfigAndStat.getLeft();
    } else {
      tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
      Preconditions.checkState(tableConfig != null, "Failed to find table config for table: %s", tableNameWithType);
    }
    TimestampIndexUtils.applyTimestampIndex(tableConfig, schema);
    TableDataManager tableDataManager =
        _tableDataManagerProvider.getTableDataManager(tableConfig, schema, _segmentReloadSemaphore,
            _segmentReloadRefreshExecutor, _segmentPreloadExecutor, _errorCache, _isServerReadyToConsumeData,
            _isServerReadyToServeQueries, _serverIngestionOomProtectionThrottleState, _enableAsyncSegmentRefresh,
            _reloadJobStatusCache);
    tableDataManager.start();
    _recentlyDeletedTables.invalidate(tableNameWithType);
    LOGGER.info("Created table data manager for table: {}", tableNameWithType);
    return tableDataManager;
  }

  @Override
  public void replaceSegment(String tableNameWithType, String segmentName)
      throws Exception {
    LOGGER.info("Replacing segment: {} in table: {}", segmentName, tableNameWithType);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      tableDataManager.replaceSegment(segmentName);
    } else {
      LOGGER.warn("Failed to find data manager for table: {}, skipping replacing segment: {}", tableNameWithType,
          segmentName);
    }
  }

  @Override
  public void offloadSegment(String tableNameWithType, String segmentName)
      throws Exception {
    LOGGER.info("Offloading segment: {} from table: {}", segmentName, tableNameWithType);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      tableDataManager.offloadSegment(segmentName);
    } else {
      if (_recentlyDeletedTables.getIfPresent(tableNameWithType) != null) {
        LOGGER.info("Table: {} was recently deleted, skipping offloading segment: {}", tableNameWithType, segmentName);
      } else {
        LOGGER.warn("Failed to find data manager for table: {}, skipping offloading segment: {}", tableNameWithType,
            segmentName);
      }
    }
  }

  @Override
  public void deleteSegment(String tableNameWithType, String segmentName)
      throws Exception {
    LOGGER.info("Deleting segment: {} from table: {}", segmentName, tableNameWithType);
    // Hold the per-segment lock around the TDM lookup so the lookup + delete is atomic vs. removeTableDataManager
    // shutting the TDM down concurrently. The TDM's own deleteSegment re-acquires the same lock (ReentrantLock).
    Lock segmentLock = _segmentLocks.getLock(tableNameWithType, segmentName);
    segmentLock.lock();
    try {
      TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
      if (tableDataManager != null) {
        // The TDM owns the offload-if-loaded prelude, the on-disk dir delete, and the tier-aware
        // segment-directory-loader cleanup.
        tableDataManager.deleteSegment(segmentName);
      } else {
        // Fallback: TDM can be null if it was never instantiated, or has already been removed via deleteTable.
        // In that case, do a path-only cleanup keyed by segment name.
        String tableDataDir = _instanceDataManagerConfig.getInstanceDataDir() + "/" + tableNameWithType;
        BaseTableDataManager.deleteSegmentFilesFromDisk(tableDataDir, segmentName, _instanceDataManagerConfig);
        LOGGER.info("Deleted segment: {} from table: {}", segmentName, tableNameWithType);
      }
    } finally {
      segmentLock.unlock();
    }
  }

  @Override
  public void reloadSegment(String tableNameWithType, String segmentName, boolean forceDownload, boolean onlyIfNeeded,
      boolean repair, String reloadJobId)
      throws Exception {
    LOGGER.info("Reloading segment: {} in table: {}", segmentName, tableNameWithType);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      tableDataManager.reloadSegment(segmentName, forceDownload, onlyIfNeeded, repair, reloadJobId);
    } else {
      LOGGER.warn("Failed to find data manager for table: {}, skipping reloading segment: {}", tableNameWithType,
          segmentName);
    }
  }

  @Override
  public void reloadAllSegments(String tableNameWithType, boolean forceDownload, boolean onlyIfNeeded,
      boolean repair, String reloadJobId)
      throws Exception {
    LOGGER.info("Reloading all segments in table: {}", tableNameWithType);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      tableDataManager.reloadAllSegments(forceDownload, onlyIfNeeded, repair, reloadJobId);
    } else {
      LOGGER.warn("Failed to find data manager for table: {}, skipping reloading all segments", tableNameWithType);
    }
  }

  @Override
  public void reloadSegments(String tableNameWithType, List<String> segmentNames, boolean forceDownload,
      boolean onlyIfNeeded, boolean repair, String reloadJobId)
      throws Exception {
    LOGGER.info("Reloading segments: {} in table: {}", segmentNames, tableNameWithType);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      tableDataManager.reloadSegments(segmentNames, forceDownload, onlyIfNeeded, repair, reloadJobId);
    } else {
      LOGGER.warn("Failed to find data manager for table: {}, skipping reloading segments: {}", tableNameWithType,
          segmentNames);
    }
  }

  @Override
  public Set<String> getAllTables() {
    return _tableDataManagerMap.keySet();
  }

  @Nullable
  @Override
  public TableDataManager getTableDataManager(String tableNameWithType) {
    return _tableDataManagerMap.get(tableNameWithType);
  }

  @Nullable
  @Override
  public SegmentMetadata getSegmentMetadata(String tableNameWithType, String segmentName) {
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      SegmentDataManager segmentDataManager = tableDataManager.acquireSegment(segmentName);
      if (segmentDataManager == null) {
        return null;
      }
      try {
        return detachMappedMetadata(segmentDataManager);
      } finally {
        tableDataManager.releaseSegment(segmentDataManager);
      }
    }
    return null;
  }

  @Override
  public List<SegmentMetadata> getAllSegmentsMetadata(String tableNameWithType) {
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager == null) {
      return List.of();
    } else {
      List<SegmentDataManager> segmentDataManagers = tableDataManager.acquireAllSegments();
      try {
        List<SegmentMetadata> segmentsMetadata = new ArrayList<>(segmentDataManagers.size());
        for (SegmentDataManager segmentDataManager : segmentDataManagers) {
          segmentsMetadata.add(detachMappedMetadata(segmentDataManager));
        }
        return segmentsMetadata;
      } finally {
        for (SegmentDataManager segmentDataManager : segmentDataManagers) {
          tableDataManager.releaseSegment(segmentDataManager);
        }
      }
    }
  }

  private static SegmentMetadata detachMappedMetadata(SegmentDataManager segmentDataManager) {
    SegmentMetadata metadata = segmentDataManager.getSegment().getSegmentMetadata();
    if (metadata instanceof SegmentMetadataImpl segmentMetadata && segmentMetadata.isMapped()) {
      return segmentMetadata.detachedCopy();
    }
    return metadata;
  }

  /// Assemble the path to segment dir directly, when table mgr object is not
  /// created for the given table yet.
  @Override
  public File getSegmentDataDirectory(String tableNameWithType, String segmentName) {
    return new File(new File(_instanceDataManagerConfig.getInstanceDataDir(), tableNameWithType), segmentName);
  }

  @Override
  public String getSegmentFileDirectory() {
    return _instanceDataManagerConfig.getInstanceSegmentTarDir();
  }

  @Override
  public int getMaxParallelRefreshThreads() {
    return _instanceDataManagerConfig.getMaxParallelRefreshThreads();
  }

  @Override
  public boolean isAsyncSegmentRefreshEnabled() {
    return _instanceDataManagerConfig.isAsyncSegmentRefreshEnabled();
  }

  @Override
  public ZkHelixPropertyStore<ZNRecord> getPropertyStore() {
    return _propertyStore;
  }

  @Override
  public SegmentUploader getSegmentUploader() {
    return _segmentUploader;
  }

  @Override
  public void forceCommit(String tableNameWithType, Set<String> segmentNames) {
    Preconditions.checkArgument(TableNameBuilder.isRealtimeTableResource(tableNameWithType), String.format(
        "Force commit is only supported for segments of realtime tables - table name: %s segment names: %s",
        tableNameWithType, segmentNames));
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableNameWithType);
    if (tableDataManager != null) {
      // Use cached table config for performance - properties we check (replication, upsert mode)
      // rarely change after table creation, and cache is refreshed on reload
      TableConfig tableConfig = tableDataManager.getCachedTableConfigAndSchema().getLeft();
      boolean isTableTypeInconsistentDuringConsumption =
          TableConfigUtils.isTableTypeInconsistentDuringConsumption(tableConfig);
      ConsumingSegmentConsistencyModeListener config = ConsumingSegmentConsistencyModeListener.getInstance();

      // Only restrict force commit for tables with inconsistent state configs
      // (partial upsert or dropOutOfOrderRecord=true with replication > 1)
      // when mode is DEFAULT (isForceCommitAllowed = false)
      if (isTableTypeInconsistentDuringConsumption && !config.isForceCommitAllowed()) {
        LOGGER.warn("Force commit disabled for table: {} due to inconsistent state config. "
            + "Change the config to `PROTECTED` via cluster config: {}", tableNameWithType, config.getConfigKey());
        return;
      }

      segmentNames.forEach(segName -> {
        SegmentDataManager segmentDataManager = tableDataManager.acquireSegment(segName);
        if (segmentDataManager != null) {
          try {
            if (segmentDataManager instanceof RealtimeSegmentDataManager) {
              ((RealtimeSegmentDataManager) segmentDataManager).forceCommit();
            }
          } finally {
            tableDataManager.releaseSegment(segmentDataManager);
          }
        }
      });
    }
  }

  @Nullable
  @Override
  public LogicalTableContext getLogicalTableContext(String logicalTableName) {
    Schema schema = _logicalTableMetadataCache.getSchema(logicalTableName);
    if (schema == null) {
      LOGGER.warn("Failed to find schema for logical table: {}, skipping", logicalTableName);
      return null;
    }
    LogicalTableConfig logicalTableConfig = _logicalTableMetadataCache.getLogicalTableConfig(logicalTableName);
    if (logicalTableConfig == null) {
      LOGGER.warn("Failed to find logical table config for logical table: {}, skipping", logicalTableName);
      return null;
    }

    TableConfig offlineTableConfig = null;
    if (logicalTableConfig.getRefOfflineTableName() != null) {
      offlineTableConfig = _logicalTableMetadataCache.getTableConfig(logicalTableConfig.getRefOfflineTableName());
      if (offlineTableConfig == null) {
        LOGGER.warn("Failed to find offline table config for logical table: {}, skipping", logicalTableName);
        return null;
      }
    }

    TableConfig realtimeTableConfig = null;
    if (logicalTableConfig.getRefRealtimeTableName() != null) {
      realtimeTableConfig = _logicalTableMetadataCache.getTableConfig(logicalTableConfig.getRefRealtimeTableName());
      if (realtimeTableConfig == null) {
        LOGGER.warn("Failed to find realtime table config for logical table: {}, skipping", logicalTableName);
        return null;
      }
    }
    return new LogicalTableContext(logicalTableConfig, schema, offlineTableConfig, realtimeTableConfig);
  }
}
