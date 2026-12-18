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
package org.apache.pinot.broker.routing.manager;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.BaseDataAccessor;
import org.apache.helix.HelixConstants.ChangeType;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.broker.helix.ClusterChangeHandler;
import org.apache.pinot.broker.routing.adaptiveserverselector.AdaptiveServerSelector;
import org.apache.pinot.broker.routing.adaptiveserverselector.AdaptiveServerSelectorFactory;
import org.apache.pinot.broker.routing.instanceselector.InstanceSelector;
import org.apache.pinot.broker.routing.instanceselector.InstanceSelectorFactory;
import org.apache.pinot.broker.routing.instanceselector.TableReplicaHealth;
import org.apache.pinot.broker.routing.segmentmetadata.SegmentZkMetadataFetchListener;
import org.apache.pinot.broker.routing.segmentmetadata.SegmentZkMetadataFetcher;
import org.apache.pinot.broker.routing.segmentpartition.SegmentPartitionMetadataManager;
import org.apache.pinot.broker.routing.segmentpreselector.SegmentPreSelector;
import org.apache.pinot.broker.routing.segmentpreselector.SegmentPreSelectorFactory;
import org.apache.pinot.broker.routing.segmentpruner.SegmentPruner;
import org.apache.pinot.broker.routing.segmentpruner.SegmentPrunerFactory;
import org.apache.pinot.broker.routing.segmentselector.SegmentSelector;
import org.apache.pinot.broker.routing.segmentselector.SegmentSelectorFactory;
import org.apache.pinot.broker.routing.tablesampler.TableSampler;
import org.apache.pinot.broker.routing.tablesampler.TableSamplerFactory;
import org.apache.pinot.broker.routing.timeboundary.TimeBoundaryManager;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.BrokerGauge;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.metrics.BrokerTimer;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.utils.HashUtil;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.common.utils.helix.InstanceCapability;
import org.apache.pinot.common.utils.helix.InstanceCapabilityTracker;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.RoutingTable;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.routing.TablePartitionInfo;
import org.apache.pinot.core.routing.TablePartitionReplicatedServersInfo;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryInfo;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryStrategy;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryStrategyService;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.transport.server.routing.stats.ServerRoutingStatsManager;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.provider.PinotClusterConfigChangeListener;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.sampler.TableSamplerConfig;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.TimeBoundaryConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.InstanceTypeUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `RoutingManager` manages the routing of all tables hosted by the broker instance. It listens to the
/// cluster changes and updates the routing components accordingly.
///
/// The following methods are provided:
///   - [#buildRouting(String)]: Builds/rebuilds the routing for a table
///   - [#removeRouting(String)]: Removes the routing for a table
///   - [#refreshSegment(String, String)]: Refreshes the metadata for a segment
///   - [#routingExists(String)]: Returns whether the routing exists for a table
///   - [#getRoutingTable(BrokerRequest, long)]: Returns the routing table for a query
///   - [#getTimeBoundaryInfo(String)]: Returns the time boundary info for a table
///   - [#getQueryTimeoutMs(String)]: Returns the table-level query timeout in milliseconds for a table
///
/// LOCK ORDERING RULE: Always acquire locks in this order to prevent deadlocks:
/// 1. \_globalLock (read or write)
/// 2. \_routingTableBuildLocks (per rawTableName, grouping OFFLINE and REALTIME tables under a single lock)
/// Never hold table locks when trying to acquire global lock.
///
/// TODO: Expose RoutingEntry class to get a consistent view in the broker request handler and save the redundant map
///       lookups.
public abstract class BaseBrokerRoutingManager
    implements RoutingManager, ClusterChangeHandler, PinotClusterConfigChangeListener {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseBrokerRoutingManager.class);
  private static final long INITIAL_INSTANCE_CONFIG_RETRY_DELAY_MS = 1_000L;
  private static final long MAX_INSTANCE_CONFIG_RETRY_DELAY_MS = 30_000L;
  private static final long INSTANCE_CONFIG_RETRY_LOG_INTERVAL_MS = 60_000L;

  protected final BrokerMetrics _brokerMetrics;
  protected final Map<String, RoutingEntry> _routingEntryMap = new ConcurrentHashMap<>();
  private final Map<String, ServerInstance> _enabledServerInstanceMap = new ConcurrentHashMap<>();
  // Broker tracking stays active while the server-side readiness flag is off, allowing the server gate to be enabled
  // after brokers have the acknowledgement state. Each instance change scans routing entries for newly pending
  // servers, and retries retain only the unacknowledged per-table work.
  // A server is inserted with an empty marker before it is published in _enabledServerInstanceMap. Before it is
  // published in the routable map, the marker is replaced with the tables that can route to that server. Each table is
  // removed only after its selector processes the change, so a failure for an unrelated table does not block the
  // server's readiness acknowledgement. Table sets are installed under the global write lock and removals are
  // serialized by ConcurrentHashMap.computeIfPresent; the lock-free readiness path checks map membership only.
  private final Map<String, Set<String>> _serversPendingRoutingUpdate = new ConcurrentHashMap<>();
  // Failed instance changes retained per table. This is separate from server readiness because removals and failures
  // for unrelated tables still need retrying even though they must not hold a server's readiness acknowledgement.
  private final Map<String, Set<String>> _pendingRoutingUpdatesByTable = new ConcurrentHashMap<>();
  // NOTE: _excludedServers doesn't need to be concurrent because it is only accessed within the _globalLock write lock
  private final Set<String> _excludedServers = new HashSet<>();
  // Servers that were enabled at some point and are now disabled or shutting down but still part of the cluster, with
  // the instance each was last seen as, so that their later removal from the cluster can be reported (see
  // addServerRemovedCallback). An entry leaves when its server is enabled again, or when the server is removed from
  // the cluster altogether (its instance config is gone), so the map is bounded by the servers currently disabled.
  // Only accessed within the _globalLock write lock.
  private final Map<String, ServerInstance> _disabledServers = new HashMap<>();
  private final ServerRoutingStatsManager _serverRoutingStatsManager;
  private final PinotConfiguration _pinotConfig;
  private final boolean _enablePartitionMetadataManager;
  private final long _newSegmentExpirationMs;
  private final ExecutorService _executorService;
  private final ScheduledExecutorService _instanceConfigRetryExecutor;
  private final AtomicBoolean _instanceConfigRetryScheduled = new AtomicBoolean();
  private final AtomicLong _instanceConfigRetryDelayMs = new AtomicLong(INITIAL_INSTANCE_CONFIG_RETRY_DELAY_MS);
  private final AtomicLong _lastInstanceConfigRetryFailureLogMs = new AtomicLong();
  private final List<Consumer<ServerInstance>> _serverEnabledCallbacks = new CopyOnWriteArrayList<>();
  private final List<Consumer<ServerInstance>> _serverRemovedCallbacks = new CopyOnWriteArrayList<>();
  // The callback installed through setServerEnabledCallback, so that setting it again replaces it rather than piling up
  @Nullable
  private Consumer<ServerInstance> _serverEnabledCallback;

  // Providers of extra per-table segment ZK metadata fetch listeners, registered alongside the built-in segment
  // pruners on every table's routing entry. Each provider is invoked once per table (with the table name with type)
  // and may return null to skip that table. Lets deployments attach routing-adjacent metadata caches that observe the
  // same ZNRecords the routing manager already fetches, without extra ZK reads. CopyOnWriteArrayList because providers
  // are added once at startup but iterated concurrently across per-table routing builds.
  private final List<Function<String, SegmentZkMetadataFetchListener>> _extraFetchListenerProviders =
      new CopyOnWriteArrayList<>();

  // Global read-write lock for protecting the global data structures such as _enabledServerInstanceMap,
  // _excludedServers, and _routableServerInstanceMap. Write lock must be held if any of these are modified, read lock
  // must be held otherwise
  private final ReadWriteLock _globalLock = new ReentrantReadWriteLock(true);

  // Per-table locks to allow concurrent routing builds across different tables while serializing per-table operations
  // This must be keyed on the raw table name due to dependencies for TimeBoundaryManager creation between REALTIME
  // and OFFLINE tables. LogicalTables will also use the raw table name of the table list underneath
  private final Map<String, Object> _routingTableBuildLocks = new ConcurrentHashMap<>();

  // Per-table build start time in millis. Any request before this time should be ignored
  private final Map<String, Long> _routingTableBuildStartTimeMs = new ConcurrentHashMap<>();

  protected BaseDataAccessor<ZNRecord> _zkDataAccessor;
  protected String _externalViewPathPrefix;
  private String _idealStatePathPrefix;
  private String _instanceConfigsPath;
  protected ZkHelixPropertyStore<ZNRecord> _propertyStore;

  // The capabilities of the servers, fed with the instance configs that processInstanceConfigChangeInternal() reads.
  // Created in init(). Null before init(), which counts as no capability.
  private volatile InstanceCapabilityTracker _serverCapabilityTracker;

  private volatile int _partitionPruningPreparationThreshold =
      CommonConstants.Broker.DEFAULT_PARTITION_PRUNING_PREPARATION_THRESHOLD;

  /// Snapshot of `_enabledServerInstanceMap` restricted to enabled-minus-excluded servers. Replaced atomically under
  /// `_globalLock.writeLock()` whenever routing membership changes. Serves as the single source of truth for routable
  /// servers: its `keySet()` is passed to `InstanceSelector` for per-table selection, and callers that pick workers
  /// outside of per-table instance selection (MSE intermediate-stage worker picking) read the map directly so that
  /// FailureDetector-driven exclusions are honored.
  private volatile Map<String, ServerInstance> _routableServerInstanceMap = Map.of();
  // Process assignment change timestamp. Used to check if buildRouting needs to be re-run for a given table to avoid
  // race conditions with processSegmentAssignmentChange()
  private long _processAssignmentChangeSnapshotTimestampMs;

  public BaseBrokerRoutingManager(BrokerMetrics brokerMetrics, ServerRoutingStatsManager serverRoutingStatsManager,
      PinotConfiguration pinotConfig) {
    _brokerMetrics = brokerMetrics;
    _serverRoutingStatsManager = serverRoutingStatsManager;
    _pinotConfig = pinotConfig;
    _enablePartitionMetadataManager =
        pinotConfig.getProperty(CommonConstants.Broker.CONFIG_OF_ENABLE_PARTITION_METADATA_MANAGER,
            CommonConstants.Broker.DEFAULT_ENABLE_PARTITION_METADATA_MANAGER);
    _newSegmentExpirationMs = TimeUnit.SECONDS.toMillis(
        pinotConfig.getProperty(CommonConstants.Broker.CONFIG_OF_NEW_SEGMENT_EXPIRATION_SECONDS,
            CommonConstants.Broker.DEFAULT_VALUE_OF_NEW_SEGMENT_EXPIRATION_SECONDS));
    int processSegmentAssignmentChangeNumThreads =
        pinotConfig.getProperty(CommonConstants.Broker.CONFIG_OF_ROUTING_ASSIGNMENT_CHANGE_PROCESS_PARALLELISM,
            CommonConstants.Broker.DEFAULT_ROUTING_ASSIGNMENT_CHANGE_PROCESS_PARALLELISM);
    ThreadFactory threadFactory = new ThreadFactoryBuilder().setNameFormat("async-broker-assignment-change-%d").build();
    _executorService = Executors.newFixedThreadPool(processSegmentAssignmentChangeNumThreads, threadFactory);
    ThreadFactory retryThreadFactory = new ThreadFactoryBuilder().setDaemon(true)
        .setNameFormat("broker-instance-config-retry-%d").build();
    _instanceConfigRetryExecutor = Executors.newSingleThreadScheduledExecutor(retryThreadFactory);
  }

  @Override
  public void init(HelixManager helixManager) {
    HelixDataAccessor helixDataAccessor = helixManager.getHelixDataAccessor();
    _zkDataAccessor = helixDataAccessor.getBaseDataAccessor();
    _externalViewPathPrefix = helixDataAccessor.keyBuilder().externalViews().getPath() + "/";
    _idealStatePathPrefix = helixDataAccessor.keyBuilder().idealStates().getPath() + "/";
    _instanceConfigsPath = helixDataAccessor.keyBuilder().instanceConfigs().getPath();
    _propertyStore = helixManager.getHelixPropertyStore();
    _serverCapabilityTracker = new InstanceCapabilityTracker(helixManager.getClusterName(), InstanceType.SERVER);
  }

  @Override
  public void onChange(Set<String> changedConfigs, Map<String, String> clusterConfigs) {
    String key = CommonConstants.Broker.CONFIG_OF_PARTITION_PRUNING_PREPARATION_THRESHOLD;
    int updatedThreshold = CommonConstants.Broker.DEFAULT_PARTITION_PRUNING_PREPARATION_THRESHOLD;
    String value = clusterConfigs.get(key);
    if (value != null) {
      try {
        updatedThreshold = Integer.parseInt(value);
      } catch (NumberFormatException e) {
        LOGGER.warn("Ignoring invalid partition pruning threshold: {}={}", key, value);
      }
    }
    _partitionPruningPreparationThreshold = updatedThreshold;
  }

  int getPartitionPruningPreparationThreshold() {
    return _partitionPruningPreparationThreshold;
  }

  /// Registers a callback invoked with the [ServerInstance] of a server that becomes routable: when it starts, and when
  /// it is enabled again after it was disabled (for example while it restarted) or excluded. Callers use it to drop
  /// state that may be tied to a previous process of the server: gRPC reconnection backoff and connections to a stale
  /// address, cached Netty channels that may be half-open. Callbacks run on the Helix callback thread while the routing
  /// manager holds its write lock, so they must be quick and must not block.
  public void addServerEnabledCallback(Consumer<ServerInstance> callback) {
    _serverEnabledCallbacks.add(callback);
  }

  /// Sets a callback to be invoked when a server becomes routable, see [#addServerEnabledCallback(Consumer)]. Setting
  /// it again replaces the callback set before through this method, and only that one, so callbacks registered
  /// through `addServerEnabledCallback` are never dropped.
  public synchronized void setServerEnabledCallback(Consumer<ServerInstance> callback) {
    if (_serverEnabledCallback != null) {
      _serverEnabledCallbacks.remove(_serverEnabledCallback);
    }
    _serverEnabledCallback = callback;
    _serverEnabledCallbacks.add(callback);
  }

  /// Registers a callback invoked with the last known [ServerInstance] of a server that has been removed from the
  /// cluster altogether (its instance config is gone) after having been enabled at some point, and with the previous
  /// instance of a server that is back under the same id at a different address (see [#notifyIfAddressChanged]).
  /// Callers drop whatever they still hold for that instance, such as cached connections: a server later added back
  /// under the same id, or moved back to that address, is a new process. Same threading rules as
  /// [#addServerEnabledCallback(Consumer)].
  public void addServerRemovedCallback(Consumer<ServerInstance> callback) {
    _serverRemovedCallbacks.add(callback);
  }

  /// Registers a provider of an extra [SegmentZkMetadataFetchListener] that is attached to every table's routing
  /// entry, alongside the built-in segment pruners. The provider is invoked once per table with the table name with
  /// type and may return `null` to skip a table. Must be called before routing is built (i.e. before the cluster
  /// change mediator starts) so that all tables pick it up.
  public void addSegmentZkMetadataFetchListenerProvider(Function<String, SegmentZkMetadataFetchListener> provider) {
    _extraFetchListenerProviders.add(provider);
  }

  private Object getRoutingTableBuildLock(String tableNameWithType) {
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    return _routingTableBuildLocks.computeIfAbsent(rawTableName, k -> new Object());
  }

  private long getLastRoutingTableBuildStartTimeMs(String tableNameWithType) {
    return _routingTableBuildStartTimeMs.computeIfAbsent(tableNameWithType, k -> Long.MIN_VALUE);
  }

  /// This method is called from a method which is synchronized to prevent multiple calls to process cluster changes
  /// Thus, this cannot have contention with itself, but it can have contention with other methods in this class
  @Override
  public void processClusterChange(ChangeType changeType) {
    if (changeType == ChangeType.IDEAL_STATE || changeType == ChangeType.EXTERNAL_VIEW) {
      processSegmentAssignmentChange();
    } else if (changeType == ChangeType.INSTANCE_CONFIG) {
      processInstanceConfigChange();
    } else {
      // NOTE: We don't track live instances change because that will be reflected through the external view change
      throw new IllegalArgumentException("Illegal change type: " + changeType);
    }
  }

  private void processSegmentAssignmentChange() {
    _globalLock.readLock().lock();
    try {
      processSegmentAssignmentChangeInternal();
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  protected void processSegmentAssignmentChangeInternal() {
    LOGGER.info("Processing segment assignment change");
    long startTimeMs = System.currentTimeMillis();

    // Does not need to be protected by write lock because at a time, only one instance of this method can be running
    // Do not change ordering of this with taking the routingEntry snapshot to avoid races with adding new entries
    _processAssignmentChangeSnapshotTimestampMs = startTimeMs;

    Map<String, RoutingEntry> routingEntrySnapshot = new HashMap<>(_routingEntryMap);

    int numTables = routingEntrySnapshot.size();
    if (numTables == 0) {
      LOGGER.info("No table exists in the routing, skipping processing segment assignment change");
      return;
    }

    List<String> cachedTableNames = new ArrayList<>(numTables);
    List<String> idealStatePaths = new ArrayList<>(numTables);
    List<String> externalViewPaths = new ArrayList<>(numTables);
    for (Map.Entry<String, RoutingEntry> entry : routingEntrySnapshot.entrySet()) {
      cachedTableNames.add(entry.getValue().getTableNameWithType());
      idealStatePaths.add(entry.getValue()._idealStatePath);
      externalViewPaths.add(entry.getValue()._externalViewPath);
    }
    Stat[] idealStateStats = _zkDataAccessor.getStats(idealStatePaths, AccessOption.PERSISTENT);
    Stat[] externalViewStats = _zkDataAccessor.getStats(externalViewPaths, AccessOption.PERSISTENT);
    long fetchStatsEndTimeMs = System.currentTimeMillis();

    ConcurrentLinkedQueue<String> tablesUpdated = new ConcurrentLinkedQueue<>();
    List<Future<?>> futures = new ArrayList<>();
    for (int i = 0; i < numTables; i++) {
      Stat idealStateStat = idealStateStats[i];
      Stat externalViewStat = externalViewStats[i];
      if (idealStateStat != null && externalViewStat != null) {
        String tableNameWithType = cachedTableNames.get(i);
        futures.add(_executorService.submit(() -> {
          Object tableLock = getRoutingTableBuildLock(tableNameWithType);
          synchronized (tableLock) {
            // The routingEntry may have been removed from the _routingEntryMap by the time we get here in case
            // one of the other functions such as 'removeRouting' was called since taking the snapshot. Check for
            // existence before proceeding. Also note that if new entries were added since the snapshot was taken, we
            // will miss processing them in this call. The buildRouting() method tries to handle that by checking for
            // changes in the IS / EV version after adding a new entry
            RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
            if (routingEntry == null) {
              LOGGER.info("Table {} was removed while processing segment assignment change, skipping",
                  tableNameWithType);
              return;
            }
            boolean hasISOrEVVersionChanged = processAssignmentChangeForTable(idealStateStat.getVersion(),
                externalViewStat.getVersion(), routingEntry);
            if (hasISOrEVVersionChanged) {
              tablesUpdated.add(tableNameWithType);
            }
          }
        }));
      }
    }

    // Wait for all tasks to complete
    for (Future<?> future : futures) {
      try {
        future.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LOGGER.error("Thread interrupted while waiting for routing entry updates to complete", e);
      } catch (Exception e) {
        LOGGER.error("Unexpected exception during routing entry update task", e);
      }
    }

    long updateRoutingEntriesEndTimeMs = System.currentTimeMillis();

    LOGGER.info(
        "Processed segment assignment change in {}ms (fetch ideal state and external view stats for {} tables: {}ms, "
            + "update routing entry for {} tables ({}): {}ms)", updateRoutingEntriesEndTimeMs - startTimeMs, numTables,
        fetchStatsEndTimeMs - startTimeMs, tablesUpdated.size(), tablesUpdated,
        updateRoutingEntriesEndTimeMs - fetchStatsEndTimeMs);
  }

  @Nullable
  private IdealState getIdealState(String idealStatePath) {
    Stat stat = new Stat();
    ZNRecord znRecord = _zkDataAccessor.get(idealStatePath, stat, AccessOption.PERSISTENT);
    if (znRecord != null) {
      znRecord.setVersion(stat.getVersion());
      // Skips the copy of the outer segment map when the record comes from the compact reader
      return HelixHelper.toIdealState(znRecord);
    } else {
      return null;
    }
  }

  @Nullable
  private ExternalView getExternalView(String externalViewPath) {
    Stat stat = new Stat();
    ZNRecord znRecord = _zkDataAccessor.get(externalViewPath, stat, AccessOption.PERSISTENT);
    if (znRecord != null) {
      znRecord.setVersion(stat.getVersion());
      return HelixHelper.toExternalView(znRecord);
    } else {
      return null;
    }
  }

  /// Returns true if the IS / EV version has changed (irrespective of whether the routing entry was updated), otherwise
  /// return false
  private boolean processAssignmentChangeForTable(int idealStateVersion, int externalViewVersion,
      RoutingEntry routingEntry) {
    // Table lock must be held prior to calling this helper method
    if (idealStateVersion != routingEntry.getLastUpdateIdealStateVersion()
        || externalViewVersion != routingEntry.getLastUpdateExternalViewVersion()) {
      String tableNameWithType = routingEntry.getTableNameWithType();
      long startTimeNs = System.nanoTime();
      try {
        IdealState idealState = getIdealState(routingEntry._idealStatePath);
        if (idealState == null) {
          LOGGER.warn("Failed to find ideal state for table: {}, skipping updating routing entry", tableNameWithType);
          return true;
        }
        ExternalView externalView = getExternalView(routingEntry._externalViewPath);
        if (externalView == null) {
          LOGGER.warn("Failed to find external view for table: {}, skipping updating routing entry", tableNameWithType);
          return true;
        }
        routingEntry.onAssignmentChange(idealState, externalView);
        // Only successful updates are timed and counted, so that a table whose update keeps failing does not look
        // like a table with many assignment changes
        long updateTimeNs = System.nanoTime() - startTimeNs;
        _brokerMetrics.addTimedTableValue(tableNameWithType, BrokerTimer.ROUTING_TABLE_UPDATE_TIME, updateTimeNs,
            TimeUnit.NANOSECONDS);
        _brokerMetrics.addTimedValue(BrokerTimer.ROUTING_TABLE_UPDATE_TIME, updateTimeNs, TimeUnit.NANOSECONDS);
        _brokerMetrics.addMeteredTableValue(tableNameWithType, BrokerMeter.ROUTING_TABLE_UPDATE_SUCCESS, 1L);
      } catch (Exception e) {
        LOGGER.error("Caught unexpected exception while updating routing entry on segment assignment change for "
            + "table: {}", tableNameWithType, e);
        _brokerMetrics.addMeteredTableValue(tableNameWithType, BrokerMeter.ROUTING_TABLE_UPDATE_FAILURE, 1L);
      }
      updateRoutingSegmentsMetric(routingEntry);
      updateReplicaHealthMetrics(routingEntry);
      return true;
    }
    return false;
  }

  private void processInstanceConfigChange() {
    _globalLock.writeLock().lock();
    try {
      processInstanceConfigChangeInternal();
    } catch (RuntimeException e) {
      // A callback can fail before the first table pass (for example while finding relevant tables). Keep the
      // publication marker and arrange another pass even when no per-table failure has been recorded yet.
      if (!_serversPendingRoutingUpdate.isEmpty() || !_pendingRoutingUpdatesByTable.isEmpty()) {
        scheduleInstanceConfigRetry();
      }
      throw e;
    } finally {
      _globalLock.writeLock().unlock();
    }
  }

  private void processInstanceConfigChangeInternal() {
    LOGGER.info("Processing instance config change");
    long startTimeMs = System.currentTimeMillis();

    List<ZNRecord> instanceConfigZNRecords;
    try {
      instanceConfigZNRecords =
          _zkDataAccessor.getChildren(_instanceConfigsPath, null, AccessOption.PERSISTENT, Helix.ZkClient.RETRY_COUNT,
              Helix.ZkClient.RETRY_INTERVAL_MS);
    } catch (RuntimeException e) {
      // The previous snapshot no longer proves that a server supports a capability: the server can restart under the
      // same id on an older build. Support nothing until the next successful fetch.
      _serverCapabilityTracker.invalidate();
      throw e;
    }
    long fetchInstanceConfigsEndTimeMs = System.currentTimeMillis();

    // Feed the capability tracker with the same snapshot, so that it reads no ZooKeeper data of its own. A failure here
    // must not stop the routing update: the tracker then supports nothing until the next successful update.
    // The tracker publishes before the routing below changes. That order is safe: a new server lowers the minimum
    // before it becomes routable. The minimum goes up only when a server rewrites its own instance config with a newer
    // revision, or when its instance config is deleted, which needs the server to be down already.
    try {
      _serverCapabilityTracker.update(instanceConfigZNRecords);
    } catch (Exception e) {
      LOGGER.error("Caught exception while updating the server capabilities", e);
      _serverCapabilityTracker.invalidate();
    }

    // Calculate new enabled and disabled servers
    Set<String> enabledServers = new HashSet<>();
    // Every server that still has an instance config, enabled or not. Holds the raw ids from the records, while
    // _enabledServerInstanceMap and _disabledServers are keyed by the interned ids: lookups compare ids with equals(),
    // so the two match by value; interning only gives those maps an identity fast path.
    Set<String> presentServers = new HashSet<>();
    List<String> newEnabledServers = new ArrayList<>();
    for (ZNRecord instanceConfigZNRecord : instanceConfigZNRecords) {
      // Put instance initialization logics into try-catch block to prevent bad server configs affecting the entire
      // cluster
      String instanceId = instanceConfigZNRecord.getId();
      if (InstanceTypeUtils.isServer(instanceId)) {
        presentServers.add(instanceId);
      }
      try {
        if (isEnabledServer(instanceConfigZNRecord)) {
          // Always refresh the server instance with the latest instance config in case it changes
          InstanceConfig instanceConfig = new InstanceConfig(instanceConfigZNRecord);
          ServerInstance serverInstance = new ServerInstance(instanceConfig);
          // Key the maps by the interned instance id so that lookups with the Jackson-interned instance ids from IS/EV
          // hit the identity fast path
          instanceId = serverInstance.getInstanceId();
          enabledServers.add(instanceId);
          // Writers are serialized by _globalLock. Mark a new server pending before publishing it in the enabled map so
          // the lock-free readiness path cannot acknowledge it until all routing entries have processed the change.
          boolean newlyEnabled = !_enabledServerInstanceMap.containsKey(instanceId);
          if (newlyEnabled) {
            _serversPendingRoutingUpdate.put(instanceId, Set.of());
          }
          ServerInstance previousInstance = _enabledServerInstanceMap.put(instanceId, serverInstance);
          if (newlyEnabled) {
            newEnabledServers.add(instanceId);

            // NOTE: Remove new enabled server from excluded servers because the server is likely being restarted
            if (_excludedServers.remove(instanceId)) {
              LOGGER.info("Got excluded server: {} re-enabled, including it into the routing", instanceId);
            }
            notifyIfAddressChanged(_disabledServers.remove(instanceId), serverInstance);
            // The server likely restarted, possibly at a new address. The callbacks drop what may be tied to its
            // previous process: the GRPC channel's reconnection backoff, without which MSE queries to this server may
            // fail fast until the next backoff retry succeeds, and its stale resolved address; cached Netty channels
            // that may be half-open.
            notifyServerEnabled(serverInstance);
          } else {
            notifyIfAddressChanged(previousInstance, serverInstance);
          }
        }
      } catch (Exception e) {
        LOGGER.error("Caught exception while adding instance: {}, ignoring it", instanceId, e);
      }
    }
    List<String> newDisabledServers = new ArrayList<>();
    for (String instance : _enabledServerInstanceMap.keySet()) {
      if (!enabledServers.contains(instance)) {
        newDisabledServers.add(instance);
      }
    }
    // Disabled servers since removed from the cluster altogether are forgotten, and the listeners drop whatever they
    // still hold for them. Done before the early return below: a removal changes no routing, so nothing else notices.
    Iterator<Map.Entry<String, ServerInstance>> disabledServerIterator = _disabledServers.entrySet().iterator();
    while (disabledServerIterator.hasNext()) {
      Map.Entry<String, ServerInstance> entry = disabledServerIterator.next();
      if (!presentServers.contains(entry.getKey())) {
        disabledServerIterator.remove();
        notifyServerRemoved(entry.getValue());
      }
    }


    // Calculate the routable servers and the changed routable servers. Already pending servers are retried only for
    // their unacknowledged tables, so a failed table cannot repeatedly rebuild selectors that already succeeded.
    List<String> pendingEnabledServers = new ArrayList<>();
    for (String server : enabledServers) {
      if (_serversPendingRoutingUpdate.containsKey(server)) {
        pendingEnabledServers.add(server);
      }
    }
    List<String> changedServers = new ArrayList<>(newEnabledServers.size() + newDisabledServers.size());
    changedServers.addAll(newEnabledServers);
    // A disabled server must reach every selector regardless of whether a different server is excluded. Otherwise the
    // disabled server can remain in the selectors indefinitely.
    changedServers.addAll(newDisabledServers);
    markServersPendingRelevantTableUpdates(pendingEnabledServers);
    Set<String> routableServers = new HashSet<>(enabledServers);
    routableServers.removeAll(_excludedServers);
    _routableServerInstanceMap = buildRoutableServerInstanceMap(routableServers);
    long calculateChangedServersEndTimeMs = System.currentTimeMillis();

    // Early terminate only when there is neither a new change nor failed per-table work to retry.
    if (changedServers.isEmpty() && _pendingRoutingUpdatesByTable.isEmpty()
        && _serversPendingRoutingUpdate.isEmpty()) {
      _instanceConfigRetryDelayMs.set(INITIAL_INSTANCE_CONFIG_RETRY_DELAY_MS);
      LOGGER.info("Processed instance config change in {}ms "
              + "(fetch {} instance configs: {}ms, calculate changed servers: {}ms) without instance change",
          calculateChangedServersEndTimeMs - startTimeMs, instanceConfigZNRecords.size(),
          fetchInstanceConfigsEndTimeMs - startTimeMs,
          calculateChangedServersEndTimeMs - fetchInstanceConfigsEndTimeMs);
      return;
    }

    updateRoutingEntriesOnInstancesChange(changedServers);
    long updateRoutingEntriesEndTimeMs = System.currentTimeMillis();

    if (!_pendingRoutingUpdatesByTable.isEmpty()) {
      logInstanceConfigRetryFailure(
          "Keeping failed per-table instance changes pending for retry: {}", null,
          _pendingRoutingUpdatesByTable.keySet());
    }
    updateInstanceConfigRetrySchedule();

    // Remove new disabled servers from _enabledServerInstanceMap after updating all routing entries to ensure it
    // always contains the selected servers
    for (String newDisabledInstance : newDisabledServers) {
      _serversPendingRoutingUpdate.remove(newDisabledInstance);
      ServerInstance serverInstance = _enabledServerInstanceMap.remove(newDisabledInstance);
      if (serverInstance == null) {
        continue;
      }
      if (presentServers.contains(newDisabledInstance)) {
        // Still in the cluster, just disabled or shutting down: remember it so that a later removal is reported
        _disabledServers.put(newDisabledInstance, serverInstance);
      } else {
        // Went from enabled to removed in one step
        notifyServerRemoved(serverInstance);
      }
    }

    LOGGER.info("Processed instance config change in {}ms "
            + "(fetch {} instance configs: {}ms, calculate changed servers: {}ms, update {} routing entries: {}ms), "
            + "new enabled servers: {}, new disabled servers: {}, excluded servers: {}",
        updateRoutingEntriesEndTimeMs - startTimeMs, instanceConfigZNRecords.size(),
        fetchInstanceConfigsEndTimeMs - startTimeMs, calculateChangedServersEndTimeMs - fetchInstanceConfigsEndTimeMs,
        _routingEntryMap.size(), updateRoutingEntriesEndTimeMs - calculateChangedServersEndTimeMs, newEnabledServers,
        newDisabledServers, _excludedServers);
  }

  /// Initializes an empty publication marker with the tables whose primary selector can route to the server. A
  /// nonempty marker belongs to an earlier pass and retains its completed acknowledgements across retries. Must run
  /// before publishing the routable map so the lock-free readiness check observes the pending marker first.
  @GuardedBy("_globalLock.writeLock()")
  private void markServersPendingRelevantTableUpdates(List<String> servers) {
    for (String server : servers) {
      if (!_serversPendingRoutingUpdate.get(server).isEmpty()) {
        continue;
      }
      Set<String> relevantTables = new HashSet<>();
      for (RoutingEntry routingEntry : _routingEntryMap.values()) {
        if (routingEntry.isServerAssigned(server)) {
          relevantTables.add(routingEntry.getTableNameWithType());
        }
      }
      _serversPendingRoutingUpdate.put(server, relevantTables);
    }
  }

  /// Applies the current instance change plus any retained failed work independently to each table. Successful tables
  /// acknowledge only the servers they can route; failed tables retain their complete change set for the retry.
  @GuardedBy("_globalLock.writeLock()")
  private void updateRoutingEntriesOnInstancesChange(List<String> changedServers) {
    Map<String, List<String>> pendingServersByTable = new HashMap<>();
    _serversPendingRoutingUpdate.forEach((server, tables) -> {
      for (String table : tables) {
        pendingServersByTable.computeIfAbsent(table, ignored -> new ArrayList<>()).add(server);
      }
    });
    for (RoutingEntry routingEntry : _routingEntryMap.values()) {
      String tableNameWithType = routingEntry.getTableNameWithType();
      Set<String> tableChangedServers = new LinkedHashSet<>(changedServers);
      List<String> pendingAcknowledgements = pendingServersByTable.get(tableNameWithType);
      if (pendingAcknowledgements != null) {
        tableChangedServers.addAll(pendingAcknowledgements);
      }
      Set<String> pendingServers = _pendingRoutingUpdatesByTable.get(tableNameWithType);
      if (pendingServers != null) {
        tableChangedServers.addAll(pendingServers);
      }
      if (tableChangedServers.isEmpty()) {
        continue;
      }

      try {
        Object tableLock = getRoutingTableBuildLock(tableNameWithType);
        synchronized (tableLock) {
          updateRoutingEntryOnInstancesChange(routingEntry, _routableServerInstanceMap.keySet(),
              new ArrayList<>(tableChangedServers));
        }
        _pendingRoutingUpdatesByTable.remove(tableNameWithType);
        acknowledgeRoutingUpdate(tableNameWithType);
      } catch (Exception e) {
        _pendingRoutingUpdatesByTable.put(tableNameWithType, Set.copyOf(tableChangedServers));
        logInstanceConfigRetryFailure(
            "Caught unexpected exception while updating routing entry on instances change for table: "
                + tableNameWithType, e);
      }
    }

    // A table can disappear after work was retained but before a retry. It can no longer route to any server, so it
    // must neither be retried forever nor keep a readiness acknowledgement pending.
    for (String tableNameWithType : _pendingRoutingUpdatesByTable.keySet()) {
      if (!_routingEntryMap.containsKey(tableNameWithType)) {
        _pendingRoutingUpdatesByTable.remove(tableNameWithType);
        acknowledgeRoutingUpdate(tableNameWithType);
      }
    }

    // Empty values are publication markers for servers without a relevant table. They can be acknowledged only after
    // the routable map has been published and the update pass has completed.
    _serversPendingRoutingUpdate.entrySet().removeIf(entry -> entry.getValue().isEmpty());
  }

  private void acknowledgeRoutingUpdate(String tableNameWithType) {
    for (String server : _serversPendingRoutingUpdate.keySet()) {
      _serversPendingRoutingUpdate.computeIfPresent(server, (key, pendingTables) -> {
        if (!pendingTables.contains(tableNameWithType)) {
          return pendingTables;
        }
        pendingTables.remove(tableNameWithType);
        return pendingTables.isEmpty() ? null : pendingTables;
      });
    }
  }

  @GuardedBy("_globalLock.writeLock()")
  private void updateInstanceConfigRetrySchedule() {
    if (_pendingRoutingUpdatesByTable.isEmpty()) {
      _instanceConfigRetryDelayMs.set(INITIAL_INSTANCE_CONFIG_RETRY_DELAY_MS);
    } else {
      scheduleInstanceConfigRetry();
    }
  }

  void scheduleInstanceConfigRetry() {
    if (_instanceConfigRetryExecutor.isShutdown() || !_instanceConfigRetryScheduled.compareAndSet(false, true)) {
      return;
    }
    long baseDelayMs = _instanceConfigRetryDelayMs.getAndUpdate(
        delayMs -> Math.min(delayMs * 2, MAX_INSTANCE_CONFIG_RETRY_DELAY_MS));
    long jitterMs = ThreadLocalRandom.current().nextLong(Math.max(1L, baseDelayMs / 4L));
    try {
      _instanceConfigRetryExecutor.schedule(() -> {
        try {
          processInstanceConfigChange();
        } catch (Exception e) {
          logInstanceConfigRetryFailure("Caught exception while retrying instance config change", e);
        } finally {
          _instanceConfigRetryScheduled.set(false);
          if (!_pendingRoutingUpdatesByTable.isEmpty() || !_serversPendingRoutingUpdate.isEmpty()) {
            scheduleInstanceConfigRetry();
          }
        }
      }, baseDelayMs + jitterMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      _instanceConfigRetryScheduled.set(false);
      if (!_instanceConfigRetryExecutor.isShutdown()) {
        LOGGER.error("Failed to schedule instance config change retry", e);
      }
    }
  }

  private void logInstanceConfigRetryFailure(String message, @Nullable Throwable throwable, Object... arguments) {
    long currentTimeMs = System.currentTimeMillis();
    long lastLogTimeMs = _lastInstanceConfigRetryFailureLogMs.get();
    if (currentTimeMs - lastLogTimeMs >= INSTANCE_CONFIG_RETRY_LOG_INTERVAL_MS
        && _lastInstanceConfigRetryFailureLogMs.compareAndSet(lastLogTimeMs, currentTimeMs)) {
      if (throwable == null) {
        LOGGER.warn(message, arguments);
      } else {
        LOGGER.warn(message, throwable);
      }
    } else {
      LOGGER.debug(message, arguments);
    }
  }

  boolean isInstanceConfigRetryScheduled() {
    return _instanceConfigRetryScheduled.get();
  }

  boolean isInstanceConfigRetryExecutorShutdown() {
    return _instanceConfigRetryExecutor.isShutdown() || _instanceConfigRetryExecutor.isTerminated();
  }

  long getInstanceConfigRetryDelayMs() {
    return _instanceConfigRetryDelayMs.get();
  }

  private static boolean isEnabledServer(ZNRecord instanceConfigZNRecord) {
    String instanceId = instanceConfigZNRecord.getId();
    if (!InstanceTypeUtils.isServer(instanceId)) {
      return false;
    }
    if ("false".equalsIgnoreCase(
        instanceConfigZNRecord.getSimpleField(InstanceConfig.InstanceConfigProperty.HELIX_ENABLED.name()))) {
      return false;
    }
    if (Boolean.parseBoolean(instanceConfigZNRecord.getSimpleField(Helix.IS_SHUTDOWN_IN_PROGRESS))) {
      return false;
    }
    //noinspection RedundantIfStatement
    if (Boolean.parseBoolean(instanceConfigZNRecord.getSimpleField(Helix.QUERIES_DISABLED))) {
      return false;
    }
    return true;
  }

  private void notifyServerEnabled(ServerInstance serverInstance) {
    for (Consumer<ServerInstance> callback : _serverEnabledCallbacks) {
      try {
        callback.accept(serverInstance);
      } catch (Exception e) {
        LOGGER.error("Caught exception in server enabled callback for server: {}, ignoring it",
            serverInstance.getInstanceId(), e);
      }
    }
  }

  private void notifyServerRemoved(ServerInstance serverInstance) {
    LOGGER.info("Server: {} has been removed from the cluster", serverInstance.getInstanceId());
    invokeServerRemovedCallbacks(serverInstance);
  }

  /// A server back under the same id at a different address (hostname, Netty port or Netty TLS port) has left its
  /// previous address for good. Listeners key what they cache by address rather than by id, so they get the removed
  /// callback with the previous instance: otherwise its cached channels would never be dropped, and one gone
  /// half-open would be picked up again if the server ever moved back to that address. Channels at an address that
  /// did not change are dropped too: a server writes its address into its instance config as it starts up, so a
  /// changed address means a new process, those channels lead to the previous one like the others, and whatever was
  /// still in flight on them was sent to it.
  private void notifyIfAddressChanged(@Nullable ServerInstance previousInstance, ServerInstance serverInstance) {
    if (previousInstance == null || (previousInstance.getHostname().equals(serverInstance.getHostname())
        && previousInstance.getPort() == serverInstance.getPort()
        && previousInstance.getNettyTlsPort() == serverInstance.getNettyTlsPort())) {
      return;
    }
    LOGGER.info("Server: {} moved from {}:{} (TLS port {}) to {}:{} (TLS port {})", serverInstance.getInstanceId(),
        previousInstance.getHostname(), previousInstance.getPort(), previousInstance.getNettyTlsPort(),
        serverInstance.getHostname(), serverInstance.getPort(), serverInstance.getNettyTlsPort());
    invokeServerRemovedCallbacks(previousInstance);
  }

  private void invokeServerRemovedCallbacks(ServerInstance serverInstance) {
    for (Consumer<ServerInstance> callback : _serverRemovedCallbacks) {
      try {
        callback.accept(serverInstance);
      } catch (Exception e) {
        LOGGER.error("Caught exception in server removed callback for server: {}, ignoring it",
            serverInstance.getInstanceId(), e);
      }
    }
  }

  /// Excludes a server from the routing.
  public void excludeServerFromRouting(String instanceId) {
    _globalLock.writeLock().lock();
    try {
      excludeServerFromRoutingInternal(instanceId);
    } finally {
      _globalLock.writeLock().unlock();
    }
  }

  private void excludeServerFromRoutingInternal(String instanceId) {
    LOGGER.warn("Excluding server: {} from routing", instanceId);
    if (!_excludedServers.add(instanceId)) {
      LOGGER.info("Server: {} is already excluded from routing, skipping updating the routing", instanceId);
      return;
    }
    if (!_routableServerInstanceMap.containsKey(instanceId)) {
      LOGGER.info("Server: {} is not enabled, skipping updating the routing", instanceId);
      return;
    }

    // Update routing entry for all tables
    long startTimeMs = System.currentTimeMillis();
    Map<String, ServerInstance> routableServerInstanceMap = new HashMap<>(_routableServerInstanceMap);
    routableServerInstanceMap.remove(instanceId);
    _routableServerInstanceMap = routableServerInstanceMap;
    _serversPendingRoutingUpdate.remove(instanceId);
    List<String> changedServers = List.of(instanceId);
    updateRoutingEntriesOnInstancesChange(changedServers);
    updateInstanceConfigRetrySchedule();
    LOGGER.info("Excluded server: {} from routing in {}ms (updated {} routing entries)", instanceId,
        System.currentTimeMillis() - startTimeMs, _routingEntryMap.size());
  }

  /// Includes a previous excluded server to the routing.
  public void includeServerToRouting(String instanceId) {
    _globalLock.writeLock().lock();
    try {
      includeServerToRoutingInternal(instanceId);
    } catch (RuntimeException e) {
      // A failure while finding relevant tables happens before per-table retries are recorded. The exclusion has
      // already been removed, so another include call would be a no-op; let the instance refresh finish publication.
      if (_serversPendingRoutingUpdate.containsKey(instanceId)) {
        scheduleInstanceConfigRetry();
      }
      throw e;
    } finally {
      _globalLock.writeLock().unlock();
    }
  }

  private void includeServerToRoutingInternal(String instanceId) {
    LOGGER.info("Including server: {} to routing", instanceId);
    if (!_excludedServers.remove(instanceId)) {
      LOGGER.info("Server: {} is not previously excluded, skipping updating the routing", instanceId);
      return;
    }
    if (!_enabledServerInstanceMap.containsKey(instanceId)) {
      LOGGER.info("Server: {} is not enabled, skipping updating the routing", instanceId);
      return;
    }

    // Update routing entry for all tables
    long startTimeMs = System.currentTimeMillis();
    // The containsKey check above was performed under the write lock, so the get here must return non-null
    ServerInstance serverInstance = _enabledServerInstanceMap.get(instanceId);
    Preconditions.checkState(serverInstance != null,
        "Enabled server instance map missing entry for server: %s", instanceId);
    Map<String, ServerInstance> routableServerInstanceMap = new HashMap<>(_routableServerInstanceMap);
    _serversPendingRoutingUpdate.put(instanceId, Set.of());
    markServersPendingRelevantTableUpdates(List.of(instanceId));
    routableServerInstanceMap.put(instanceId, serverInstance);
    _routableServerInstanceMap = routableServerInstanceMap;
    List<String> changedServers = List.of(instanceId);
    updateRoutingEntriesOnInstancesChange(changedServers);
    updateInstanceConfigRetrySchedule();
    LOGGER.info("Included server: {} to routing in {}ms (updated {} routing entries)", instanceId,
        System.currentTimeMillis() - startTimeMs, _routingEntryMap.size());
  }

  /// Builds the routing for a logical table. This method is called when a logical table is created or updated.
  /// @param logicalTableName the name of the logical table
  public void buildRoutingForLogicalTable(String logicalTableName) {
    _globalLock.readLock().lock();
    try {
      buildRoutingForLogicalTableInternal(logicalTableName);
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  private void buildRoutingForLogicalTableInternal(String logicalTableName) {
    LogicalTableConfig logicalTableConfig =
        ZKMetadataProvider.getLogicalTableConfig(_propertyStore, logicalTableName);
    Preconditions.checkState(logicalTableConfig != null, "Failed to find logical table config for: %s",
        logicalTableConfig);
    if (!logicalTableConfig.isHybridLogicalTable()) {
      LOGGER.info("Skip time boundary manager setting for non hybrid logical table: {}", logicalTableName);
      return;
    }

    LOGGER.info("Setting time boundary manager for logical table: {}", logicalTableName);

    TimeBoundaryConfig timeBoundaryConfig = logicalTableConfig.getTimeBoundaryConfig();
    Preconditions.checkArgument(timeBoundaryConfig.getBoundaryStrategy().equals("min"),
        "Invalid time boundary strategy: %s", timeBoundaryConfig.getBoundaryStrategy());
    TimeBoundaryStrategy timeBoundaryStrategy =
        TimeBoundaryStrategyService.getInstance().getTimeBoundaryStrategy(timeBoundaryConfig.getBoundaryStrategy());
    List<String> timeBoundaryTableNames = timeBoundaryStrategy.getTimeBoundaryTableNames(logicalTableConfig);

    for (String tableNameWithType : timeBoundaryTableNames) {
      Object tableLock = getRoutingTableBuildLock(tableNameWithType);
      synchronized (tableLock) {
        Preconditions.checkArgument(TableNameBuilder.isOfflineTableResource(tableNameWithType),
            "Invalid table in the time boundary config: %s", tableNameWithType);
        try {
          // build routing if it does not exist for the offline table
          if (!_routingEntryMap.containsKey(tableNameWithType)) {
            buildRouting(tableNameWithType);
          }

          if (_routingEntryMap.get(tableNameWithType).getTimeBoundaryManager() != null) {
            LOGGER.info("Skip time boundary manager init for table: {}", tableNameWithType);
            continue;
          }

          // init time boundary manager for the table
          TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
          Preconditions.checkState(tableConfig != null, "Failed to find table config for table: %s",
              tableNameWithType);

          String idealStatePath = getIdealStatePath(tableNameWithType);
          IdealState idealState = getIdealState(idealStatePath);
          Preconditions.checkState(idealState != null, "Failed to find ideal state for table: %s", tableNameWithType);

          String externalViewPath = getExternalViewPath(tableNameWithType);
          ExternalView externalView = getExternalView(externalViewPath);

          Set<String> onlineSegments = getOnlineSegments(idealState);
          SegmentPreSelector segmentPreSelector =
              SegmentPreSelectorFactory.getSegmentPreSelector(tableConfig, _propertyStore);
          Set<String> preSelectedOnlineSegments = segmentPreSelector.preSelect(onlineSegments);

          TimeBoundaryManager timeBoundaryManager =
              new TimeBoundaryManager(tableConfig, _propertyStore, _brokerMetrics);
          timeBoundaryManager.init(idealState, externalView, preSelectedOnlineSegments);

          _routingEntryMap.get(tableNameWithType).setTimeBoundaryManager(timeBoundaryManager);
        } catch (Exception e) {
          LOGGER.error("Caught unexpected exception while setting time boundary manager for table: {}",
              tableNameWithType, e);
        }
      }
    }
  }

  /// Builds the routing for a table.
  /// @param tableNameWithType the name of the table
  public void buildRouting(String tableNameWithType) {
    _globalLock.readLock().lock();
    try {
      buildRoutingInternal(tableNameWithType);
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  /// Applies an instance change to the routing entry and re-reports its replica health gauges.
  ///
  /// The single entry point for the instance change paths, so that none of them can apply the change without
  /// refreshing the gauges it moves. Callers must hold the table's routing build lock.
  private void updateRoutingEntryOnInstancesChange(RoutingEntry routingEntry, Set<String> enabledInstances,
      List<String> changedInstances) {
    try {
      routingEntry.onInstancesChange(enabledInstances, changedInstances);
    } finally {
      // See processAssignmentChangeForTable for why the report is in a finally block. It cannot be folded into
      // the callers' own try/catch the way it is there: theirs wraps the synchronized block rather than sitting
      // inside it, and this must run under the table lock.
      updateReplicaHealthMetrics(routingEntry);
    }
  }

  /// Reports the table's replica health gauges from what its own instance selector currently measures.
  /// Called after every change that can move those numbers, so the gauges track the routing rather than a
  /// sampling interval.
  ///
  /// Only the routing entry's own selector is asked. The per-sampler selectors see a subset of the table's
  /// segments and share its name, so reporting from them would overwrite the table's real values with
  /// numbers measured over that subset. They still measure their own subset - the wasted work is a few
  /// counter updates per candidate group, cheap enough not to be worth a switch that could be set wrong.
  ///
  /// Callers must hold the table's routing build lock: that is what makes the `_disabled` read below see the
  /// value written by the assignment change, and what keeps two changes from interleaving a report with a
  /// removal.
  private void updateReplicaHealthMetrics(RoutingEntry routingEntry) {
    String tableNameWithType = routingEntry.getTableNameWithType();
    if (routingEntry.isDisabled()) {
      // A disabled table has every replica driven OFFLINE on purpose, so reporting it as unavailable would
      // be a false alarm. Drop the gauges instead, so the series disappears rather than reading as an
      // outage, and reappears when the table is enabled again.
      removeReplicaHealthMetrics(tableNameWithType);
      return;
    }
    TableReplicaHealth replicaHealth = routingEntry._instanceSelector.getReplicaHealth();
    if (replicaHealth == null) {
      // A custom instance selector that does not measure replica health. Drop rather than leave whatever a
      // previous selector reported, so that swapping the table to such a selector ends the series instead of
      // freezing it.
      removeReplicaHealthMetrics(tableNameWithType);
      return;
    }
    // All three are plain values: nothing here depends on the clock, so a snapshot is the whole truth
    _brokerMetrics.setValueOfTableGauge(tableNameWithType, BrokerGauge.PERCENT_OF_REPLICAS,
        replicaHealth.getMinPercentOfReplicas());
    _brokerMetrics.setValueOfTableGauge(tableNameWithType, BrokerGauge.SEGMENTS_AT_MIN_PERCENT_OF_REPLICAS,
        replicaHealth.getNumSegmentsAtMinPercentOfReplicas());
    _brokerMetrics.setValueOfTableGauge(tableNameWithType, BrokerGauge.UNAVAILABLE_SEGMENTS,
        replicaHealth.getNumUnavailableSegments());
  }

  /// Reports the number of segments the routing entry tracks. Callers must hold the table's routing build lock.
  private void updateRoutingSegmentsMetric(RoutingEntry routingEntry) {
    _brokerMetrics.setValueOfTableGauge(routingEntry.getTableNameWithType(), BrokerGauge.ROUTING_TABLE_SEGMENTS,
        routingEntry.getNumPreSelectedOnlineSegments());
  }

  /// Stops reporting the table's replica health gauges, so that they do not keep being exported frozen at a
  /// value that no longer describes the table.
  private void removeReplicaHealthMetrics(String tableNameWithType) {
    _brokerMetrics.removeTableGauge(tableNameWithType, BrokerGauge.PERCENT_OF_REPLICAS);
    _brokerMetrics.removeTableGauge(tableNameWithType, BrokerGauge.UNAVAILABLE_SEGMENTS);
    _brokerMetrics.removeTableGauge(tableNameWithType, BrokerGauge.SEGMENTS_AT_MIN_PERCENT_OF_REPLICAS);
  }

  private void buildRoutingInternal(String tableNameWithType) {
    long buildStartTimeMs = System.currentTimeMillis();
    Object tableLock = getRoutingTableBuildLock(tableNameWithType);
    synchronized (tableLock) {
      long lastBuildStartTimeMs = getLastRoutingTableBuildStartTimeMs(tableNameWithType);
      if (buildStartTimeMs <= lastBuildStartTimeMs) {
        LOGGER.info("Skipping routing build for table: {} because the build routing request timestamp {} "
                + "is earlier than the last build start time: {}",
            tableNameWithType, buildStartTimeMs, lastBuildStartTimeMs);
        return;
      }

      // Record build start time to gate older requests and to use to compare with the timestamp for when
      // the global processSegmentAssignmentChange() was last called
      _routingTableBuildStartTimeMs.put(tableNameWithType, System.currentTimeMillis());

      LOGGER.info("Building routing for table: {}", tableNameWithType);

      TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
      Preconditions.checkState(tableConfig != null, "Failed to find table config for table: %s", tableNameWithType);

      String idealStatePath = getIdealStatePath(tableNameWithType);
      IdealState idealState = getIdealState(idealStatePath);
      Preconditions.checkState(idealState != null, "Failed to find ideal state for table: %s", tableNameWithType);
      int idealStateVersion = idealState.getRecord().getVersion();

      String externalViewPath = getExternalViewPath(tableNameWithType);
      ExternalView externalView = getExternalView(externalViewPath);
      int externalViewVersion;
      // NOTE: External view might be null for new created tables. In such case, create an empty one and set the
      // version to -1 to ensure the version does not match the next external view
      if (externalView == null) {
        externalView = new ExternalView(tableNameWithType);
        externalViewVersion = -1;
      } else {
        externalViewVersion = externalView.getRecord().getVersion();
      }

      Set<String> onlineSegments = getOnlineSegments(idealState);

      SegmentPreSelector segmentPreSelector =
          SegmentPreSelectorFactory.getSegmentPreSelector(tableConfig, _propertyStore);
      Set<String> preSelectedOnlineSegments = segmentPreSelector.preSelect(onlineSegments);
      SegmentSelector segmentSelector = SegmentSelectorFactory.getSegmentSelector(tableConfig);
      segmentSelector.init(idealState, externalView, preSelectedOnlineSegments);

      // Register segment pruners and initialize segment zk metadata fetcher.
      List<SegmentPruner> segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore,
          this::getPartitionPruningPreparationThreshold);

      AdaptiveServerSelector adaptiveServerSelector =
          AdaptiveServerSelectorFactory.getAdaptiveServerSelector(_serverRoutingStatsManager, _pinotConfig);
      // For StrictReplicaGroupInstanceSelector tables, pool-level adaptive routing is used,
      // preserving the same-replica-group guarantee while benefiting from adaptive server selection.
      InstanceSelector instanceSelector =
          InstanceSelectorFactory.getInstanceSelector(tableConfig, _propertyStore, _brokerMetrics,
              adaptiveServerSelector, _pinotConfig, _routableServerInstanceMap.keySet(), _enabledServerInstanceMap,
              idealState, externalView, preSelectedOnlineSegments);

      // Add time boundary manager if both offline and real-time part exist for a hybrid table
      TimeBoundaryManager timeBoundaryManager = null;
      String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
      if (TableNameBuilder.isOfflineTableResource(tableNameWithType)) {
        // Current table is offline
        String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);
        if (_routingEntryMap.containsKey(realtimeTableName)) {
          LOGGER.info("Adding time boundary manager for table: {}", tableNameWithType);
          timeBoundaryManager = new TimeBoundaryManager(tableConfig, _propertyStore, _brokerMetrics);
          timeBoundaryManager.init(idealState, externalView, preSelectedOnlineSegments);
        }
      } else {
        // Current table is real-time
        String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
        RoutingEntry offlineTableRoutingEntry = _routingEntryMap.get(offlineTableName);
        if (offlineTableRoutingEntry != null && offlineTableRoutingEntry.getTimeBoundaryManager() == null) {
          LOGGER.info("Adding time boundary manager for table: {}", offlineTableName);

          // NOTE: Add time boundary manager to the offline part before adding the routing for the real-time part to
          // ensure no overlapping data getting queried
          TableConfig offlineTableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, offlineTableName);
          Preconditions.checkState(offlineTableConfig != null, "Failed to find table config for table: %s",
              offlineTableName);
          IdealState offlineTableIdealState = getIdealState(getIdealStatePath(offlineTableName));
          Preconditions.checkState(offlineTableIdealState != null, "Failed to find ideal state for table: %s",
              offlineTableName);
          // NOTE: External view might be null for new created tables. In such case, create an empty one.
          ExternalView offlineTableExternalView = getExternalView(getExternalViewPath(offlineTableName));
          if (offlineTableExternalView == null) {
            offlineTableExternalView = new ExternalView(offlineTableName);
          }
          Set<String> offlineTableOnlineSegments = getOnlineSegments(offlineTableIdealState);
          SegmentPreSelector offlineTableSegmentPreSelector =
              SegmentPreSelectorFactory.getSegmentPreSelector(offlineTableConfig, _propertyStore);
          Set<String> offlineTablePreSelectedOnlineSegments =
              offlineTableSegmentPreSelector.preSelect(offlineTableOnlineSegments);
          TimeBoundaryManager offlineTableTimeBoundaryManager =
              new TimeBoundaryManager(offlineTableConfig, _propertyStore, _brokerMetrics);
          offlineTableTimeBoundaryManager.init(offlineTableIdealState, offlineTableExternalView,
              offlineTablePreSelectedOnlineSegments);
          offlineTableRoutingEntry.setTimeBoundaryManager(offlineTableTimeBoundaryManager);
        }
      }

      SegmentPartitionMetadataManager partitionMetadataManager = null;
      // TODO: Support multiple partition columns
      // TODO: Make partition pruner on top of the partition metadata manager to avoid keeping 2 copies of the
      //       metadata
      if (_enablePartitionMetadataManager) {
        SegmentPartitionConfig segmentPartitionConfig = tableConfig.getIndexingConfig().getSegmentPartitionConfig();
        if (segmentPartitionConfig != null) {
          Map<String, ColumnPartitionConfig> columnPartitionMap = segmentPartitionConfig.getColumnPartitionMap();
          if (columnPartitionMap.size() == 1) {
            Map.Entry<String, ColumnPartitionConfig> partitionConfig =
                columnPartitionMap.entrySet().iterator().next();
            LOGGER.info("Enabling SegmentPartitionMetadataManager for table: {} on partition column: {}",
                tableNameWithType, partitionConfig.getKey());
            partitionMetadataManager = new SegmentPartitionMetadataManager(tableNameWithType, partitionConfig.getKey(),
                partitionConfig.getValue().getFunctionName(), partitionConfig.getValue().getNumPartitions(),
                _newSegmentExpirationMs);
          } else {
            LOGGER.warn(
                "Cannot enable SegmentPartitionMetadataManager for table: {} with multiple partition columns: {}",
                tableNameWithType, columnPartitionMap.keySet());
          }
        }
      }

      QueryConfig queryConfig = tableConfig.getQueryConfig();
      Long queryTimeoutMs = queryConfig != null ? queryConfig.getTimeoutMs() : null;

      SegmentZkMetadataFetcher segmentZkMetadataFetcher =
          new SegmentZkMetadataFetcher(tableNameWithType, _propertyStore);
      for (SegmentZkMetadataFetchListener listener : segmentPruners) {
        segmentZkMetadataFetcher.register(listener);
      }
      if (partitionMetadataManager != null) {
        segmentZkMetadataFetcher.register(partitionMetadataManager);
      }
      for (Function<String, SegmentZkMetadataFetchListener> provider : _extraFetchListenerProviders) {
        SegmentZkMetadataFetchListener listener = provider.apply(tableNameWithType);
        if (listener != null) {
          segmentZkMetadataFetcher.register(listener);
        }
      }
      segmentZkMetadataFetcher.init(idealState, externalView, preSelectedOnlineSegments);

      // Build table sampler contexts keyed by normalized sampler name.
      Map<String, SamplerInfo> samplerInfos = Map.of();
      List<TableSamplerConfig> tableSamplerConfigs = tableConfig.getTableSamplers();
      if (CollectionUtils.isNotEmpty(tableSamplerConfigs)) {
        Map<String, SamplerInfo> configuredSamplerInfos = Maps.newHashMapWithExpectedSize(tableSamplerConfigs.size());
        for (TableSamplerConfig samplerConfig : tableSamplerConfigs) {
          String samplerName = samplerConfig.getName();
          String samplerType = samplerConfig.getType();
          if (StringUtils.isBlank(samplerName) || StringUtils.isBlank(samplerType)) {
            LOGGER.warn("Skipping invalid table sampler config for table: {}, samplerName: {}, samplerType: {}",
                tableNameWithType, samplerName, samplerType);
            continue;
          }
          String normalizedSamplerName = normalizeSamplerName(samplerName);
          if (configuredSamplerInfos.containsKey(normalizedSamplerName)) {
            LOGGER.warn("Skipping duplicate normalized table sampler name: '{}' for table: {}", samplerName,
                tableNameWithType);
            continue;
          }
          try {
            TableSampler sampler = TableSamplerFactory.create(samplerType);
            sampler.init(tableConfig, samplerConfig, _propertyStore);
            Set<String> samplerPreSelectedOnlineSegments = sampler.sampleSegments(preSelectedOnlineSegments);
            SegmentSelector samplerSegmentSelector = SegmentSelectorFactory.getSegmentSelector(tableConfig);
            samplerSegmentSelector.init(idealState, externalView, samplerPreSelectedOnlineSegments);
            InstanceSelector samplerInstanceSelector =
                InstanceSelectorFactory.getInstanceSelector(tableConfig, _propertyStore, _brokerMetrics,
                    adaptiveServerSelector, _pinotConfig, _routableServerInstanceMap.keySet(),
                    _enabledServerInstanceMap, idealState, externalView, samplerPreSelectedOnlineSegments);
            configuredSamplerInfos.put(normalizedSamplerName,
                new SamplerInfo(sampler, samplerSegmentSelector, samplerInstanceSelector));
          } catch (Exception e) {
            LOGGER.error("Caught unexpected exception while building routing for table sampler: {} for table: {}",
                samplerName, tableNameWithType, e);
          }
        }
        if (!configuredSamplerInfos.isEmpty()) {
          samplerInfos = configuredSamplerInfos;
        }
      }

      RoutingEntry routingEntry =
          new RoutingEntry(tableNameWithType, idealStatePath, externalViewPath, segmentPreSelector, segmentSelector,
              segmentPruners, instanceSelector, idealStateVersion, externalViewVersion, segmentZkMetadataFetcher,
              timeBoundaryManager, partitionMetadataManager, queryTimeoutMs, samplerInfos,
              !idealState.isEnabled(), preSelectedOnlineSegments.size());
      if (_routingEntryMap.put(tableNameWithType, routingEntry) == null) {
        LOGGER.info("Built routing for table: {}", tableNameWithType);
      } else {
        LOGGER.info("Rebuilt routing for table: {}", tableNameWithType);
      }
      // Initialization used the current routable-server snapshot, so a successful build also completes any retained
      // instance update for this table.
      _pendingRoutingUpdatesByTable.remove(tableNameWithType);
      acknowledgeRoutingUpdate(tableNameWithType);
      // Reported only once the entry is stored, so that a build that failed earlier cannot leave gauges
      // behind with no routing entry to ever clean them up. The IS / EV re-check below reports again if it
      // ends up updating the entry.
      updateRoutingSegmentsMetric(routingEntry);
      updateReplicaHealthMetrics(routingEntry);

      // Check for updates to the IS / EV after adding the routing entry, as it is possible that the
      // processSegmentAssignmentChange() may have run and missed updating this newly added entry. Only update
      // the entry if:
      // - The calculated build time for this table is older than the processSegmentAssignmentChange() timestamp, and
      // - The IS or EV version has changed since the entry was added
      if (_routingTableBuildStartTimeMs.get(tableNameWithType) < _processAssignmentChangeSnapshotTimestampMs) {
        LOGGER.info("processSegmentAssignmentChange started after build routing for table was started, check if "
            + "routing entry needs to be updated for table: {} to prevent missed updates", tableNameWithType);
        idealStatePath = getIdealStatePath(tableNameWithType);
        idealState = getIdealState(idealStatePath);
        Preconditions.checkState(idealState != null, "Failed to find ideal state for table: %s", tableNameWithType);
        idealStateVersion = idealState.getRecord().getVersion();

        externalViewPath = getExternalViewPath(tableNameWithType);
        externalView = getExternalView(externalViewPath);
        // NOTE: External view might be null for new created tables. In such case, create an empty one and set the
        // version to -1 to ensure the version does not match the next external view
        if (externalView == null) {
          externalViewVersion = -1;
        } else {
          externalViewVersion = externalView.getRecord().getVersion();
        }

        // Okay to directly reuse the routingEntry here since the table-level lock is still held
        boolean hasISOrEvVersionChanged = processAssignmentChangeForTable(idealStateVersion, externalViewVersion,
            routingEntry);
        if (!hasISOrEvVersionChanged) {
          LOGGER.info("No need to update the routing entry for table {} as IS / EV version has not changed",
              tableNameWithType);
        } else {
          LOGGER.info("The IS / EV version has changed since the routing entry was added for table: {}, updated "
              + "it if both IS and EV exist", tableNameWithType);
        }
      }
    }
  }

  /// Returns the online segments (with ONLINE/CONSUMING instances) in the given ideal state.
  private static Set<String> getOnlineSegments(IdealState idealState) {
    Map<String, Map<String, String>> segmentAssignment = idealState.getRecord().getMapFields();
    Set<String> onlineSegments = new HashSet<>(HashUtil.getHashMapCapacity(segmentAssignment.size()));
    for (Map.Entry<String, Map<String, String>> entry : segmentAssignment.entrySet()) {
      Map<String, String> instanceStateMap = entry.getValue();
      if (instanceStateMap.containsValue(SegmentStateModel.ONLINE)
          || instanceStateMap.containsValue(SegmentStateModel.CONSUMING)) {
        onlineSegments.add(entry.getKey());
      }
    }
    return onlineSegments;
  }

  /// Removes the routing for the given table.
  public void removeRouting(String tableNameWithType) {
    _globalLock.readLock().lock();
    try {
      removeRoutingInternal(tableNameWithType);
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  private void removeRoutingInternal(String tableNameWithType) {
    boolean tableCounterPartExists;
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    Object tableLock = getRoutingTableBuildLock(tableNameWithType);
    synchronized (tableLock) {
      LOGGER.info("Removing routing for table: {}", tableNameWithType);

      // Assess if the REALTIME / OFFLINE table counterpart exists, to decide whether it is safe to delete the
      // table level lock or not (since this is shared by OFFLINE and REALTIME tables)
      if (TableNameBuilder.isRealtimeTableResource(tableNameWithType)) {
        tableCounterPartExists = _routingEntryMap.containsKey(TableNameBuilder.OFFLINE.tableNameWithType(rawTableName));
      } else {
        tableCounterPartExists = _routingEntryMap.containsKey(
            TableNameBuilder.REALTIME.tableNameWithType(rawTableName));
      }

      if (_routingEntryMap.remove(tableNameWithType) != null) {
        LOGGER.info("Removed routing for table: {}", tableNameWithType);

        _pendingRoutingUpdatesByTable.remove(tableNameWithType);
        acknowledgeRoutingUpdate(tableNameWithType);

        // Stop reporting the table level gauges owned by the routing, otherwise they keep being exported
        // for a table this broker no longer serves
        removeReplicaHealthMetrics(tableNameWithType);
        _brokerMetrics.removeTableGauge(tableNameWithType, BrokerGauge.ROUTING_TABLE_SEGMENTS);

        // Remove time boundary manager for the offline part routing if the removed routing is the real-time part of a
        // hybrid table
        if (TableNameBuilder.isRealtimeTableResource(tableNameWithType)) {
          String offlineTableName =
              TableNameBuilder.OFFLINE.tableNameWithType(TableNameBuilder.extractRawTableName(tableNameWithType));
          RoutingEntry routingEntry = _routingEntryMap.get(offlineTableName);
          if (routingEntry != null) {
            routingEntry.setTimeBoundaryManager(null);
            LOGGER.info("Removed time boundary manager for table: {}", offlineTableName);
          }
        }

        // Clean up any per-table build data structures / locks as the routing for this table has been removed
        _routingTableBuildStartTimeMs.remove(tableNameWithType);
        if (!tableCounterPartExists) {
          _routingTableBuildLocks.remove(rawTableName);
        }
      } else {
        LOGGER.warn("Routing does not exist for table: {}, skipping removing routing", tableNameWithType);
      }
    }
  }

  /// Removes routing for logical tables
  public void removeRoutingForLogicalTable(String logicalTableName) {
    _globalLock.readLock().lock();
    try {
      removeRoutingForLogicalTableInternal(logicalTableName);
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  private void removeRoutingForLogicalTableInternal(String logicalTableName) {
    LOGGER.info("Removing time boundary manager for logical table: {}", logicalTableName);
    LogicalTableConfig logicalTableConfig =
        ZKMetadataProvider.getLogicalTableConfig(_propertyStore, logicalTableName);
    Preconditions.checkState(logicalTableConfig != null, "Failed to find logical table config for: %s",
        logicalTableName);
    if (!logicalTableConfig.isHybridLogicalTable()) {
      LOGGER.info("Skip removing time boundary manager for non hybrid logical table: {}", logicalTableName);
      return;
    }
    String strategy = logicalTableConfig.getTimeBoundaryConfig().getBoundaryStrategy();
    TimeBoundaryStrategy timeBoundaryStrategy =
        TimeBoundaryStrategyService.getInstance().getTimeBoundaryStrategy(strategy);
    List<String> timeBoundaryTableNames = timeBoundaryStrategy.getTimeBoundaryTableNames(logicalTableConfig);
    for (String tableNameWithType : timeBoundaryTableNames) {

      Object tableLock = getRoutingTableBuildLock(tableNameWithType);
      synchronized (tableLock) {
        if (TableNameBuilder.isRealtimeTableResource(tableNameWithType)) {
          LOGGER.info("Skipping removing time boundary manager for real-time table: {}", tableNameWithType);
          continue;
        }

        String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
        String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);
        if (_routingEntryMap.containsKey(realtimeTableName)) {
          LOGGER.info("Skipping removing time boundary manager for hybrid physical table: {}", rawTableName);
          continue;
        }

        RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
        if (routingEntry != null) {
          routingEntry.setTimeBoundaryManager(null);
          LOGGER.info("Removed time boundary manager for table: {}", tableNameWithType);
        } else {
          LOGGER.warn("Routing does not exist for table: {}, skipping", tableNameWithType);
        }
      }
    }
  }

  /// Refreshes the metadata for the given segment (called when segment is getting refreshed).
  public void refreshSegment(String tableNameWithType, String segment) {
    _globalLock.readLock().lock();
    try {
      refreshSegmentInternal(tableNameWithType, segment);
    } finally {
      _globalLock.readLock().unlock();
    }
  }

  private void refreshSegmentInternal(String tableNameWithType, String segment) {
    Object tableLock = getRoutingTableBuildLock(tableNameWithType);
    synchronized (tableLock) {
      LOGGER.info("Refreshing segment: {} for table: {}", segment, tableNameWithType);
      RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
      if (routingEntry != null) {
        routingEntry.refreshSegment(segment);
        LOGGER.info("Refreshed segment: {} for table: {}", segment, tableNameWithType);
      } else {
        LOGGER.warn("Routing does not exist for table: {}, skipping refreshing segment", tableNameWithType);
      }
    }
  }

  /// Returns `true` if the routing exists for the given table.
  @Override
  public boolean routingExists(String tableNameWithType) {
    return _routingEntryMap.containsKey(tableNameWithType);
  }

  /// Returns whether the given table is enabled
  /// @param tableNameWithType Table name with type
  /// @return Whether the given table is enabled
  @Override
  public boolean isTableDisabled(String tableNameWithType) {
    RoutingEntry routingEntry = _routingEntryMap.getOrDefault(tableNameWithType, null);
    if (routingEntry == null) {
      return false;
    } else {
      return routingEntry.isDisabled();
    }
  }

  /// Returns the routing table (a map from server instance to list of segments hosted by the server, and a list of
  /// unavailable segments) based on the broker request, or `null` if the routing does not exist.
  ///
  /// NOTE: The broker request should already have the table suffix (\_OFFLINE or \_REALTIME) appended.
  @Nullable
  @Override
  public RoutingTable getRoutingTable(BrokerRequest brokerRequest, long requestId) {
    String tableNameWithType = brokerRequest.getQuerySource().getTableName();
    return getRoutingTable(brokerRequest, tableNameWithType, requestId);
  }

  @Nullable
  @Override
  public RoutingTable getRoutingTable(BrokerRequest brokerRequest, String tableNameWithType, long requestId) {
    return getRoutingTable(brokerRequest, tableNameWithType, requestId, false);
  }

  @Nullable
  @Override
  public RoutingTable getRoutingTableWithMissingServerSegments(BrokerRequest brokerRequest, long requestId) {
    return getRoutingTable(brokerRequest, brokerRequest.getQuerySource().getTableName(), requestId, true);
  }

  @Nullable
  private RoutingTable getRoutingTable(BrokerRequest brokerRequest, String tableNameWithType, long requestId,
      boolean reportMissingServerSegments) {
    RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
    if (routingEntry == null) {
      return null;
    }
    String samplerName = extractSamplerName(brokerRequest);
    InstanceSelector.SelectionResult selectionResult =
        routingEntry.calculateRouting(brokerRequest, requestId, samplerName);
    List<String> unavailableSegments = selectionResult.getUnavailableSegments();
    List<String> unavailableSegmentsWithMissingServers = null;
    Map<String, SegmentsToQuery> instanceToSegmentsMap = selectionResult.getInstanceToSegmentsMap();
    Map<ServerInstance, SegmentsToQuery> serverInstanceToSegmentsMap =
        Maps.newHashMapWithExpectedSize(instanceToSegmentsMap.size());
    for (Map.Entry<String, SegmentsToQuery> entry : instanceToSegmentsMap.entrySet()) {
      SegmentsToQuery segmentsToQuery = entry.getValue();
      int numSegments = segmentsToQuery.getSegments().size();
      // Query optional segments only on servers with required segments.
      if (numSegments == 0) {
        continue;
      }
      // The server instance is looked up per query because an instance config change replaces it.
      ServerInstance serverInstance = _enabledServerInstanceMap.get(entry.getKey());
      if (serverInstance != null) {
        serverInstanceToSegmentsMap.put(serverInstance, segmentsToQuery);
      } else {
        _brokerMetrics.addMeteredTableValue(tableNameWithType, BrokerMeter.SERVER_MISSING_FOR_ROUTING, numSegments);
        if (reportMissingServerSegments) {
          if (unavailableSegmentsWithMissingServers == null) {
            unavailableSegmentsWithMissingServers = new ArrayList<>(unavailableSegments);
          }
          unavailableSegmentsWithMissingServers.addAll(segmentsToQuery.getSegments());
        }
      }
    }
    return new RoutingTable(serverInstanceToSegmentsMap,
        unavailableSegmentsWithMissingServers != null ? unavailableSegmentsWithMissingServers : unavailableSegments,
        selectionResult.getNumPrunedSegments());
  }

  @Nullable
  @Override
  public SegmentsToQuery getSegmentsToQuery(BrokerRequest brokerRequest, @Nullable String samplerName) {
    RoutingEntry routingEntry = _routingEntryMap.get(brokerRequest.getQuerySource().getTableName());
    return routingEntry != null ? routingEntry.getSegmentsToQuery(brokerRequest, samplerName) : null;
  }

  @Nullable
  @Override
  public Set<String> getPrunedSegments(BrokerRequest brokerRequest) {
    RoutingEntry routingEntry = _routingEntryMap.get(brokerRequest.getQuerySource().getTableName());
    if (routingEntry == null) {
      return null;
    }
    return routingEntry.getPrunedSegments(brokerRequest, extractSamplerName(brokerRequest));
  }

  private static String normalizeSamplerName(String samplerName) {
    return samplerName.trim().toLowerCase(Locale.ROOT);
  }

  @Nullable
  private static String extractSamplerName(BrokerRequest brokerRequest) {
    if (!brokerRequest.isSetPinotQuery()) {
      return null;
    }
    return QueryOptionsUtils.getTableSampler(brokerRequest.getPinotQuery().getQueryOptions());
  }

  @Override
  public Map<String, ServerInstance> getEnabledServerInstanceMap() {
    return _enabledServerInstanceMap;
  }

  @Override
  public Map<String, ServerInstance> getRoutableServerInstanceMap() {
    return _routableServerInstanceMap;
  }

  @Override
  public int getMinServerCapabilityRevision(InstanceCapability capability) {
    InstanceCapabilityTracker serverCapabilityTracker = _serverCapabilityTracker;
    return serverCapabilityTracker != null ? serverCapabilityTracker.getMinRevision(capability) : 0;
  }

  @Override
  public Set<String> getRoutableTables() {
    return Set.copyOf(_routingEntryMap.keySet());
  }

  /// Must be called under `_globalLock.writeLock()` when rebuilding `_routableServerInstanceMap` from a freshly
  /// computed set of routable server IDs.
  @GuardedBy("_globalLock.writeLock()")
  private Map<String, ServerInstance> buildRoutableServerInstanceMap(Set<String> routableServers) {
    assert ((ReentrantReadWriteLock) _globalLock).isWriteLockedByCurrentThread()
        : "buildRoutableServerInstanceMap must be called under _globalLock.writeLock()";
    if (routableServers.isEmpty()) {
      return Map.of();
    }
    Map<String, ServerInstance> map = Maps.newHashMapWithExpectedSize(routableServers.size());
    for (String instanceId : routableServers) {
      ServerInstance instance = _enabledServerInstanceMap.get(instanceId);
      if (instance != null) {
        map.put(instanceId, instance);
      }
    }
    return map;
  }

  private String getIdealStatePath(String tableNameWithType) {
    return _idealStatePathPrefix + tableNameWithType;
  }

  private String getExternalViewPath(String tableNameWithType) {
    return _externalViewPathPrefix + tableNameWithType;
  }

  /// Returns the time boundary info for the given offline table, or `null` if the routing or time boundary does
  /// not exist.
  ///
  /// NOTE: Time boundary info is only available for the offline part of the hybrid table.
  @Nullable
  @Override
  public TimeBoundaryInfo getTimeBoundaryInfo(String offlineTableName) {
    RoutingEntry routingEntry = _routingEntryMap.get(offlineTableName);
    if (routingEntry == null) {
      return null;
    }
    TimeBoundaryManager timeBoundaryManager = routingEntry.getTimeBoundaryManager();
    return timeBoundaryManager != null ? timeBoundaryManager.getTimeBoundaryInfo() : null;
  }

  @Nullable
  @Override
  public TablePartitionInfo getTablePartitionInfo(String tableNameWithType) {
    RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
    if (routingEntry == null) {
      return null;
    }
    SegmentPartitionMetadataManager partitionMetadataManager = routingEntry.getPartitionMetadataManager();
    return partitionMetadataManager != null ? partitionMetadataManager.getTablePartitionInfo() : null;
  }

  @Nullable
  @Override
  public TablePartitionReplicatedServersInfo getTablePartitionReplicatedServersInfo(String tableNameWithType) {
    RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
    if (routingEntry == null) {
      return null;
    }
    SegmentPartitionMetadataManager partitionMetadataManager = routingEntry.getPartitionMetadataManager();
    return partitionMetadataManager != null ? partitionMetadataManager.getTablePartitionReplicatedServersInfo() : null;
  }

  @Nullable
  @Override
  public Set<String> getServingInstances(String tableNameWithType) {
    RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
    if (routingEntry == null) {
      return null;
    }
    return routingEntry._instanceSelector.getServingInstances();
  }

  /// Returns whether the broker sees the server as routable.
  public boolean isServerRoutable(String instanceId) {
    // A new entry is inserted only after the server is marked pending, and removing the pending marker publishes all
    // routing-entry updates that precede it. Recheck the map snapshot so a concurrent exclusion cannot clear the
    // marker between the two reads and produce a false acknowledgement.
    Map<String, ServerInstance> routableSnapshot = _routableServerInstanceMap;
    if (!routableSnapshot.containsKey(instanceId) || _serversPendingRoutingUpdate.containsKey(instanceId)) {
      return false;
    }
    return routableSnapshot == _routableServerInstanceMap;
  }

  /// Returns the table-level query timeout in milliseconds for the given table, or `null` if the timeout is not
  /// configured in the table config.
  @Nullable
  public Long getQueryTimeoutMs(String tableNameWithType) {
    RoutingEntry routingEntry = _routingEntryMap.get(tableNameWithType);
    return routingEntry != null ? routingEntry.getQueryTimeoutMs() : null;
  }

  public void stop() {
    _instanceConfigRetryExecutor.shutdownNow();
    try {
      _instanceConfigRetryExecutor.awaitTermination(10L, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn("Interrupted while waiting for the instance config retry executor to terminate", e);
    }
    LOGGER.info("Stopping executor service for BrokerRoutingManager");
    _executorService.shutdownNow();
    try {
      _executorService.awaitTermination(10L, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      LOGGER.warn("Interrupted while waiting termination for the BrokerRoutingManager executor service", e);
    }
  }

  private static final class SamplerInfo {
    final TableSampler _tableSampler;
    final SegmentSelector _segmentSelector;
    final InstanceSelector _instanceSelector;

    SamplerInfo(TableSampler tableSampler, SegmentSelector segmentSelector, InstanceSelector instanceSelector) {
      _tableSampler = tableSampler;
      _segmentSelector = segmentSelector;
      _instanceSelector = instanceSelector;
    }
  }

  private static class RoutingEntry {
    final String _tableNameWithType;
    final String _idealStatePath;
    final String _externalViewPath;
    final SegmentPreSelector _segmentPreSelector;
    final SegmentSelector _segmentSelector;
    final List<SegmentPruner> _segmentPruners;
    final SegmentPartitionMetadataManager _partitionMetadataManager;
    final InstanceSelector _instanceSelector;
    final Long _queryTimeoutMs;
    final Map<String, SamplerInfo> _samplerInfos;
    final SegmentZkMetadataFetcher _segmentZkMetadataFetcher;

    // Cache IdealState and ExternalView version for the last update
    transient int _lastUpdateIdealStateVersion;
    transient int _lastUpdateExternalViewVersion;
    // Time boundary manager is only available for the offline part of the hybrid table
    transient TimeBoundaryManager _timeBoundaryManager;

    transient boolean _disabled;

    // Number of pre-selected online segments at the last build or assignment change
    transient int _numPreSelectedOnlineSegments;

    RoutingEntry(String tableNameWithType, String idealStatePath, String externalViewPath,
        SegmentPreSelector segmentPreSelector, SegmentSelector segmentSelector, List<SegmentPruner> segmentPruners,
        InstanceSelector instanceSelector, int lastUpdateIdealStateVersion, int lastUpdateExternalViewVersion,
        SegmentZkMetadataFetcher segmentZkMetadataFetcher, @Nullable TimeBoundaryManager timeBoundaryManager,
        @Nullable SegmentPartitionMetadataManager partitionMetadataManager, @Nullable Long queryTimeoutMs,
        Map<String, SamplerInfo> samplerInfos, boolean disabled, int numPreSelectedOnlineSegments) {
      _tableNameWithType = tableNameWithType;
      _idealStatePath = idealStatePath;
      _externalViewPath = externalViewPath;
      _segmentPreSelector = segmentPreSelector;
      _segmentSelector = segmentSelector;
      _segmentPruners = segmentPruners;
      _instanceSelector = instanceSelector;
      _lastUpdateIdealStateVersion = lastUpdateIdealStateVersion;
      _lastUpdateExternalViewVersion = lastUpdateExternalViewVersion;
      _timeBoundaryManager = timeBoundaryManager;
      _partitionMetadataManager = partitionMetadataManager;
      _queryTimeoutMs = queryTimeoutMs;
      _samplerInfos = samplerInfos;
      _segmentZkMetadataFetcher = segmentZkMetadataFetcher;
      _disabled = disabled;
      _numPreSelectedOnlineSegments = numPreSelectedOnlineSegments;
    }

    String getTableNameWithType() {
      return _tableNameWithType;
    }

    int getLastUpdateIdealStateVersion() {
      return _lastUpdateIdealStateVersion;
    }

    int getLastUpdateExternalViewVersion() {
      return _lastUpdateExternalViewVersion;
    }

    void setTimeBoundaryManager(@Nullable TimeBoundaryManager timeBoundaryManager) {
      _timeBoundaryManager = timeBoundaryManager;
    }

    @Nullable
    TimeBoundaryManager getTimeBoundaryManager() {
      return _timeBoundaryManager;
    }

    @Nullable
    SegmentPartitionMetadataManager getPartitionMetadataManager() {
      return _partitionMetadataManager;
    }

    Long getQueryTimeoutMs() {
      return _queryTimeoutMs;
    }

    boolean isDisabled() {
      return _disabled;
    }

    boolean isServerAssigned(String instanceId) {
      return !_disabled && _instanceSelector.isServerAssigned(instanceId);
    }

    int getNumPreSelectedOnlineSegments() {
      return _numPreSelectedOnlineSegments;
    }

    private void updateSamplerInfos(IdealState idealState, ExternalView externalView,
        Set<String> preSelectedOnlineSegments) {
      if (_samplerInfos.isEmpty()) {
        return;
      }
      for (Map.Entry<String, SamplerInfo> entry : _samplerInfos.entrySet()) {
        String samplerName = entry.getKey();
        SamplerInfo samplerInfo = entry.getValue();
        try {
          Set<String> samplerPreSelectedOnlineSegments =
              samplerInfo._tableSampler.sampleSegments(preSelectedOnlineSegments);
          samplerInfo._segmentSelector.onAssignmentChange(idealState, externalView, samplerPreSelectedOnlineSegments);
          samplerInfo._instanceSelector.onAssignmentChange(idealState, externalView, samplerPreSelectedOnlineSegments);
        } catch (Exception e) {
          LOGGER.error("Caught unexpected exception while sampling segments for sampler: {} for table: {}", samplerName,
              _tableNameWithType, e);
        }
      }
    }

    @Nullable
    private SamplerInfo getSamplerInfo(@Nullable String samplerName) {
      if (StringUtils.isBlank(samplerName)) {
        return null;
      }
      SamplerInfo samplerInfo = _samplerInfos.get(normalizeSamplerName(samplerName));
      if (samplerInfo != null) {
        return samplerInfo;
      }
      LOGGER.warn("Requested sampler '{}' not found for table '{}'; falling back to default routing entry",
          samplerName, _tableNameWithType);
      return null;
    }

    // NOTE: The change gets applied in sequence, and before change applied to all components, there could be some
    // inconsistency between components, which is fine because the inconsistency only exists for the newly changed
    // segments and only lasts for a very short time.
    void onAssignmentChange(IdealState idealState, ExternalView externalView) {
      // Derived purely from the ideal state, so it is set up front: a component failing partway through the
      // update must not leave this reading the previous ideal state, since the replica health reporting
      // decides from it whether the table's gauges are reported or dropped
      _disabled = !idealState.isEnabled();
      Set<String> onlineSegments = getOnlineSegments(idealState);
      Set<String> preSelectedOnlineSegments = _segmentPreSelector.preSelect(onlineSegments);
      _numPreSelectedOnlineSegments = preSelectedOnlineSegments.size();
      _segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, preSelectedOnlineSegments);
      _segmentSelector.onAssignmentChange(idealState, externalView, preSelectedOnlineSegments);
      _instanceSelector.onAssignmentChange(idealState, externalView, preSelectedOnlineSegments);
      if (_timeBoundaryManager != null) {
        _timeBoundaryManager.onAssignmentChange(idealState, externalView, preSelectedOnlineSegments);
      }
      updateSamplerInfos(idealState, externalView, preSelectedOnlineSegments);
      _lastUpdateIdealStateVersion = idealState.getStat().getVersion();
      _lastUpdateExternalViewVersion = externalView.getStat().getVersion();
    }

    void onInstancesChange(Set<String> enabledInstances, List<String> changedInstances) {
      _instanceSelector.onInstancesChange(enabledInstances, changedInstances);
      if (!_samplerInfos.isEmpty()) {
        for (SamplerInfo samplerInfo : _samplerInfos.values()) {
          samplerInfo._instanceSelector.onInstancesChange(enabledInstances, changedInstances);
        }
      }
    }

    void refreshSegment(String segment) {
      _segmentZkMetadataFetcher.refreshSegment(segment);
      if (_timeBoundaryManager != null) {
        _timeBoundaryManager.refreshSegment(segment);
      }
    }

    /// Runs selection and then the pruner chain, which is the one place that decides what a query sees. Every caller
    /// goes through here on purpose: the routing table, the plain segment list and the planner's emptiness proof must
    /// all be judged by the same selector and the same pruners. A second copy of this sequence that drifted would let
    /// the planner prove a partition empty that a real query would still have scanned, and that loses rows with no
    /// error anywhere.
    private SelectedSegments selectThenPrune(BrokerRequest brokerRequest, @Nullable SamplerInfo samplerInfo) {
      SegmentSelector segmentSelector = samplerInfo != null ? samplerInfo._segmentSelector : _segmentSelector;
      Set<String> selectedSegments = segmentSelector.select(brokerRequest);
      Set<String> survivingSegments = selectedSegments;
      if (!selectedSegments.isEmpty()) {
        for (SegmentPruner segmentPruner : _segmentPruners) {
          survivingSegments = segmentPruner.prune(brokerRequest, survivingSegments);
        }
      }
      return new SelectedSegments(selectedSegments, survivingSegments);
    }

    InstanceSelector.SelectionResult calculateRouting(BrokerRequest brokerRequest, long requestId,
        @Nullable String samplerName) {
      SamplerInfo samplerInfo = getSamplerInfo(samplerName);
      InstanceSelector instanceSelector = samplerInfo != null ? samplerInfo._instanceSelector : _instanceSelector;
      SelectedSegments selectedSegments = selectThenPrune(brokerRequest, samplerInfo);
      Set<String> survivingSegments = selectedSegments._surviving;
      int numPrunedSegments = selectedSegments.getNumPruned();
      if (!survivingSegments.isEmpty()) {
        InstanceSelector.SelectionResult selectionResult =
            instanceSelector.select(brokerRequest, survivingSegments, requestId);
        selectionResult.setNumPrunedSegments(numPrunedSegments);
        return selectionResult;
      } else {
        return InstanceSelector.SelectionResult.empty(numPrunedSegments);
      }
    }

    /// See [RoutingManager#getSegmentsToQuery].
    SegmentsToQuery getSegmentsToQuery(BrokerRequest brokerRequest, @Nullable String samplerName) {
      SamplerInfo samplerInfo = getSamplerInfo(samplerName);
      InstanceSelector instanceSelector = samplerInfo != null ? samplerInfo._instanceSelector : _instanceSelector;
      return instanceSelector.selectOnAllInstances(selectThenPrune(brokerRequest, samplerInfo)._surviving);
    }

    /// See [RoutingManager#getPrunedSegments]. The sampler is honoured for the same reason the query path honours it:
    /// a narrower selection only ever shrinks what this can prove, never widens it.
    ///
    /// The pruners return a new set rather than editing the one they are handed, so taking the difference costs
    /// nothing unless something was actually pruned. If one ever did edit in place the two sets would be the same
    /// object, the difference would come out empty, and this would fall back to proving nothing -- the safe direction.
    Set<String> getPrunedSegments(BrokerRequest brokerRequest, @Nullable String samplerName) {
      SelectedSegments selectedSegments = selectThenPrune(brokerRequest, getSamplerInfo(samplerName));
      int numPruned = selectedSegments.getNumPruned();
      if (numPruned == 0) {
        return Set.of();
      }
      // Built up rather than copied down: the count is already known and is usually a small fraction of the table's
      // segments, so copying every selected segment only to remove most of them again would size the allocation to
      // the table instead of to the answer.
      Set<String> prunedSegments = Sets.newHashSetWithExpectedSize(numPruned);
      for (String segment : selectedSegments._selected) {
        if (!selectedSegments._surviving.contains(segment)) {
          prunedSegments.add(segment);
        }
      }
      return prunedSegments;
    }
  }

  /// What one run of [RoutingEntry#selectThenPrune] decided: the segments selection offered, and the ones the pruners
  /// left. Both are needed because the difference between them is the only sound proof that a segment cannot match.
  private static class SelectedSegments {
    final Set<String> _selected;
    final Set<String> _surviving;

    SelectedSegments(Set<String> selected, Set<String> surviving) {
      _selected = selected;
      _surviving = surviving;
    }

    int getNumPruned() {
      return _selected.size() - _surviving.size();
    }
  }
}
