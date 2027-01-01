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
package org.apache.pinot.controller.helix.core;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.ClientErrorException;
import javax.ws.rs.NotFoundException;
import javax.ws.rs.core.Response;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.AccessOption;
import org.apache.helix.ClusterMessagingService;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.PropertyKey.Builder;
import org.apache.helix.PropertyPathBuilder;
import org.apache.helix.api.listeners.BatchMode;
import org.apache.helix.api.listeners.InstanceConfigChangeListener;
import org.apache.helix.api.listeners.PreFetch;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.HelixConfigScope;
import org.apache.helix.model.HelixConfigScope.ConfigScopeProperty;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.Message;
import org.apache.helix.model.ParticipantHistory;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.model.builder.HelixConfigScopeBuilder;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordSerializer;
import org.apache.helix.zookeeper.impl.client.ZkClient;
import org.apache.helix.zookeeper.zkclient.exception.ZkBadVersionException;
import org.apache.helix.zookeeper.zkclient.exception.ZkException;
import org.apache.helix.zookeeper.zkclient.exception.ZkNoNodeException;
import org.apache.pinot.common.assignment.InstanceAssignmentConfigUtils;
import org.apache.pinot.common.assignment.InstancePartitions;
import org.apache.pinot.common.assignment.InstancePartitionsUtils;
import org.apache.pinot.common.assignment.PartitionAssignmentUtils;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.config.provider.ZkTableCache;
import org.apache.pinot.common.exception.InvalidConfigException;
import org.apache.pinot.common.exception.SchemaAlreadyExistsException;
import org.apache.pinot.common.exception.SchemaBackwardIncompatibleException;
import org.apache.pinot.common.exception.SchemaNotFoundException;
import org.apache.pinot.common.exception.TableConfigBackwardIncompatibleException;
import org.apache.pinot.common.exception.TableConfigVersionMismatchException;
import org.apache.pinot.common.exception.TableNotFoundException;
import org.apache.pinot.common.lineage.LineageEntry;
import org.apache.pinot.common.lineage.LineageEntryState;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.lineage.SegmentLineageAccessHelper;
import org.apache.pinot.common.lineage.SegmentLineageUtils;
import org.apache.pinot.common.messages.ApplicationQpsQuotaRefreshMessage;
import org.apache.pinot.common.messages.DatabaseConfigRefreshMessage;
import org.apache.pinot.common.messages.LogicalTableConfigRefreshMessage;
import org.apache.pinot.common.messages.RoutingTableRebuildMessage;
import org.apache.pinot.common.messages.RunPeriodicTaskMessage;
import org.apache.pinot.common.messages.SegmentRefreshMessage;
import org.apache.pinot.common.messages.SegmentReloadMessage;
import org.apache.pinot.common.messages.TableConfigRefreshMessage;
import org.apache.pinot.common.messages.TableConfigSchemaRefreshMessage;
import org.apache.pinot.common.messages.TableDeletionMessage;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadataUtils;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.minion.MinionTaskMetadataUtils;
import org.apache.pinot.common.restlet.resources.EndReplaceSegmentsRequest;
import org.apache.pinot.common.restlet.resources.RevertReplaceSegmentsRequest;
import org.apache.pinot.common.tier.Tier;
import org.apache.pinot.common.tier.TierFactory;
import org.apache.pinot.common.tier.TierSegmentSelector;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.HashUtil;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.LogicalTableConfigUtils;
import org.apache.pinot.common.utils.ZkStarter;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.common.utils.config.InstanceUtils;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.common.utils.config.TagNameUtils;
import org.apache.pinot.common.utils.config.TierConfigUtils;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.common.utils.helix.PinotHelixPropertyStoreZnRecordProvider;
import org.apache.pinot.common.utils.helix.ZkMultiWriteBuilder;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.exception.InvalidTableConfigException;
import org.apache.pinot.controller.api.exception.TableAlreadyExistsException;
import org.apache.pinot.controller.api.exception.UserAlreadyExistsException;
import org.apache.pinot.controller.api.resources.InstanceInfo;
import org.apache.pinot.controller.api.resources.OperationValidationResponse;
import org.apache.pinot.controller.api.resources.PeriodicTaskInvocationResponse;
import org.apache.pinot.controller.api.resources.StateType;
import org.apache.pinot.controller.helix.core.assignment.instance.InstanceAssignmentUtils;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignment;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignmentFactory;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignmentUtils;
import org.apache.pinot.controller.helix.core.controllerjob.ControllerJobTypes;
import org.apache.pinot.controller.helix.core.lineage.LineageManager;
import org.apache.pinot.controller.helix.core.lineage.LineageManagerFactory;
import org.apache.pinot.controller.helix.core.lineage.SegmentsInLineageException;
import org.apache.pinot.controller.helix.core.minion.PinotTaskManager;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.controller.helix.core.util.ControllerZkHelixUtils;
import org.apache.pinot.controller.helix.core.util.MessagingServiceUtils;
import org.apache.pinot.controller.util.PageCacheWarmupControllerExecutor;
import org.apache.pinot.controller.workload.QueryWorkloadManager;
import org.apache.pinot.core.util.NumberUtils;
import org.apache.pinot.core.util.NumericException;
import org.apache.pinot.materializedview.analysis.MaterializedViewAnalyzer;
import org.apache.pinot.materializedview.consistency.MaterializedViewConsistencyManager;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadata;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadataBuilder;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadataUtils;
import org.apache.pinot.materializedview.metadata.MaterializedViewRuntimeMetadataUtils;
import org.apache.pinot.segment.local.utils.SchemaUtils;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.ConfigUtils;
import org.apache.pinot.spi.config.DatabaseConfig;
import org.apache.pinot.spi.config.instance.Instance;
import org.apache.pinot.spi.config.instance.InstanceConfigValidatorRegistry;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigValidatorRegistry;
import org.apache.pinot.spi.config.table.TableStatsHumanReadable;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TagOverrideConfig;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.config.table.TierConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.tenant.Tenant;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.RoleType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.config.workload.QueryWorkloadConfig;
import org.apache.pinot.spi.controller.ControllerJobType;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamMetadata;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.BrokerResourceStateModel;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.InstanceTypeUtils;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.TableConfigDecoratorRegistry;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.spi.utils.retry.RetryPolicies;
import org.apache.pinot.spi.utils.retry.RetryPolicy;
import org.apache.pinot.sql.ddl.compile.DdlCompiler;
import org.apache.pinot.sql.ddl.compile.MaterializedViewDdlHandler;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class PinotHelixResourceManager {
  private static final Logger LOGGER = LoggerFactory.getLogger(PinotHelixResourceManager.class);
  private static final long CACHE_ENTRY_EXPIRE_TIME_HOURS = 6L;
  private static final RetryPolicy DEFAULT_RETRY_POLICY = RetryPolicies.exponentialBackoffRetryPolicy(5, 1000L, 2.0f);
  private static final int DEFAULT_SEGMENT_LINEAGE_UPDATE_NUM_RETRY = 5;
  private static final int MAX_SEGMENT_ZK_METADATA_REMOVAL_ATTEMPTS = 5;
  public static final String APPEND = "APPEND";
  private static final int DEFAULT_LINEAGE_UPDATER_LOCKERS_SIZE = 500;
  private static final String MIGRATION_GENERATION_ROOT = "/CONFIGS/CONFIG_MIGRATION_GENERATION";
  private static final String API_REQUEST_ID_PREFIX = "api-";

  private enum LineageUpdateType {
    START, END, REVERT
  }

  // Default values for the endReplaceSegments IdealState -> ExternalView convergence wait,
  // overridable via controller config (see ControllerConf#getSegmentReplaceExternalView*). The
  // resolved values live in the _segmentReplace* / _endReplaceSegmentsRetryPolicy fields.
  public static final long EXTERNAL_VIEW_ONLINE_SEGMENTS_MAX_WAIT_MS = 10 * 60_000L; // 10 minutes
  public static final long EXTERNAL_VIEW_CHECK_INTERVAL_MS = 1_000L; // 1 second

  private static final DateTimeFormatter SIMPLE_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);

  private final Map<String, Map<String, Long>> _segmentCrcMap = new HashMap<>();
  private final Map<String, Map<String, Integer>> _lastKnownSegmentMetadataVersionMap = new HashMap<>();
  private final Object[] _lineageUpdaterLocks;

  private final LoadingCache<String, String> _instanceAdminEndpointCache;

  private final String _helixClusterName;
  private final String _dataDir;
  private final boolean _isSingleTenantCluster;
  private final int _deletedSegmentsRetentionInDays;
  private final boolean _enableTieredSegmentAssignment;
  @Nullable
  private final ControllerConf _controllerConf;
  private final AuthProvider _serverAdminAuthProvider;
  // endReplaceSegments IdealState -> ExternalView convergence knobs, resolved once from controller
  // config (or the static defaults when no config is supplied).
  private final long _segmentReplaceExternalViewMaxWaitMs;
  private final long _segmentReplaceExternalViewCheckIntervalMs;
  private final RetryPolicy _endReplaceSegmentsRetryPolicy;

  private HelixManager _helixZkManager;
  private HelixAdmin _helixAdmin;
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;
  private HelixDataAccessor _helixDataAccessor;
  private Builder _keyBuilder;
  private ControllerMetrics _controllerMetrics;
  private SegmentDeletionManager _segmentDeletionManager;
  private PinotLLCRealtimeSegmentManager _pinotLLCRealtimeSegmentManager;
  private TableCache _tableCache;
  private final LineageManager _lineageManager;
  private QueryWorkloadManager _queryWorkloadManager;
  private final PageCacheWarmupControllerExecutor _pageCacheWarmupControllerExecutor;
  // Dedicated ZkClient for transactional multi-path writes (atomic ZK multi()). Lazily built on
  // first multiWriteZK call. A dedicated session is used because Helix 1.3.2 does not expose
  // multi() on BaseDataAccessor, and the underlying ZkClient inside ZKHelixManager is not publicly
  // reachable — reusing it would require reflection, which breaks on Helix point-release field
  // renames. The resulting extra session is consistent with the controller's existing footprint
  // (_propertyStore cache client, _leadControllerManager manager client are each distinct).
  private volatile ZkClient _zkClient;
  private volatile MaterializedViewConsistencyManager _materializedViewConsistencyManager;

  public PinotHelixResourceManager(String helixClusterName, @Nullable String dataDir, boolean isSingleTenantCluster,
      int deletedSegmentsRetentionInDays, boolean enableTieredSegmentAssignment, LineageManager lineageManager,
      @Nullable ControllerConf controllerConf) {
    _helixClusterName = helixClusterName;
    _dataDir = dataDir;
    _isSingleTenantCluster = isSingleTenantCluster;
    _deletedSegmentsRetentionInDays = deletedSegmentsRetentionInDays;
    _enableTieredSegmentAssignment = enableTieredSegmentAssignment;
    _controllerConf = controllerConf;
    _serverAdminAuthProvider =
        AuthProviderUtils.extractAuthProvider(controllerConf, ControllerConf.CONTROLLER_SERVER_ADMIN_AUTH_PREFIX);
    if (controllerConf != null) {
      _segmentReplaceExternalViewMaxWaitMs = controllerConf.getSegmentReplaceExternalViewMaxWaitMs();
      _segmentReplaceExternalViewCheckIntervalMs = controllerConf.getSegmentReplaceExternalViewCheckIntervalMs();
      _endReplaceSegmentsRetryPolicy =
          RetryPolicies.exponentialBackoffRetryPolicy(controllerConf.getSegmentReplaceMaxRetryAttempts(), 1000L, 2.0f);
    } else {
      _segmentReplaceExternalViewMaxWaitMs = EXTERNAL_VIEW_ONLINE_SEGMENTS_MAX_WAIT_MS;
      _segmentReplaceExternalViewCheckIntervalMs = EXTERNAL_VIEW_CHECK_INTERVAL_MS;
      _endReplaceSegmentsRetryPolicy = DEFAULT_RETRY_POLICY;
    }
    _instanceAdminEndpointCache = CacheBuilder.newBuilder()
        .expireAfterWrite(Duration.ofHours(CACHE_ENTRY_EXPIRE_TIME_HOURS))
        .build(new CacheLoader<>() {
          @Override
          public String load(String instanceId) {
            InstanceConfig instanceConfig = getHelixInstanceConfig(instanceId);
            Preconditions.checkNotNull(instanceConfig, "Failed to find instance config for: %s", instanceId);
            return InstanceUtils.getServerAdminEndpoint(instanceConfig);
          }
        });
    _lineageUpdaterLocks = new Object[DEFAULT_LINEAGE_UPDATER_LOCKERS_SIZE];
    for (int i = 0; i < _lineageUpdaterLocks.length; i++) {
      _lineageUpdaterLocks[i] = new Object();
    }
    _lineageManager = lineageManager;
    _pageCacheWarmupControllerExecutor = new PageCacheWarmupControllerExecutor(this, controllerConf);
  }

  public PinotHelixResourceManager(ControllerConf controllerConf) {
    this(controllerConf.getHelixClusterName(), controllerConf.getDataDir(), controllerConf.tenantIsolationEnabled(),
        controllerConf.getDeletedSegmentsRetentionInDays(), controllerConf.tieredSegmentAssignmentEnabled(),
        LineageManagerFactory.create(controllerConf), controllerConf);
  }

  /// Starts a Pinot controller instance.
  /// Note: Helix instance type should be explicitly set to PARTICIPANT ONLY in ControllerStarter.
  /// Other places like PerfBenchmarkDriver which directly call [PinotHelixResourceManager] should NOT register
  /// as PARTICIPANT,
  /// which would be put to lead controller resource and mess up the leadership assignment. Those places should use
  /// SPECTATOR other than PARTICIPANT.
  /// TODO:For the [backwards incompatible change](https://github.com/apache/pinot/pull/10451), this is a
  /// reminder to clean up old Zk nodes when the controller starts up.
  public synchronized void start(HelixManager helixZkManager, @Nullable ControllerMetrics controllerMetrics) {
    _helixZkManager = helixZkManager;
    _helixAdmin = _helixZkManager.getClusterManagmentTool();
    _propertyStore = _helixZkManager.getHelixPropertyStore();
    _helixDataAccessor = _helixZkManager.getHelixDataAccessor();
    _keyBuilder = _helixDataAccessor.keyBuilder();
    _controllerMetrics = controllerMetrics;
    _segmentDeletionManager = createSegmentDeletionManager(_dataDir, _helixAdmin, _helixClusterName, _propertyStore,
        _deletedSegmentsRetentionInDays);
    ZKMetadataProvider.setClusterTenantIsolationEnabled(_propertyStore, _isSingleTenantCluster);

    // Add listener on instance config changes to invalidate _instanceAdminEndpointCache
    try {
      helixZkManager.addInstanceConfigChangeListener(new InstanceConfigChangeListener() {
        @BatchMode(enabled = false)
        @PreFetch(enabled = false)
        @Override
        public void onInstanceConfigChange(List<InstanceConfig> instanceConfigs, NotificationContext context) {
          NotificationContext.Type type = context.getType();
          if (type == NotificationContext.Type.INIT || type == NotificationContext.Type.FINALIZE
              || context.getIsChildChange()) {
            // Invalid all entries when the change is not within the instance config (e.g. set up the listener, add or
            // delete an instance config)
            _instanceAdminEndpointCache.invalidateAll();
          } else {
            String pathChanged = context.getPathChanged();
            String instanceName = pathChanged.substring(pathChanged.lastIndexOf('/') + 1);
            _instanceAdminEndpointCache.invalidate(instanceName);
          }
        }
      });
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while adding InstanceConfigChangeListener");
    }
    // Initialize TableCache
    HelixConfigScope helixConfigScope =
        new HelixConfigScopeBuilder(ConfigScopeProperty.CLUSTER).forCluster(_helixClusterName).build();
    Map<String, String> configs =
        _helixAdmin.getConfig(helixConfigScope, Arrays.asList(Helix.ENABLE_CASE_INSENSITIVE_KEY));
    boolean caseInsensitive = Boolean.parseBoolean(configs.getOrDefault(Helix.ENABLE_CASE_INSENSITIVE_KEY,
        Boolean.toString(Helix.DEFAULT_ENABLE_CASE_INSENSITIVE)));
    _tableCache = new ZkTableCache(_propertyStore, caseInsensitive);
  }

  /// Stop the Pinot controller instance.
  public synchronized void stop() {
    _segmentDeletionManager.stop();
    _pageCacheWarmupControllerExecutor.shutdown();
    ZkClient zkClient = _zkClient;
    if (zkClient != null) {
      _zkClient = null;
      LOGGER.info("Closing dedicated multiWriteZK ZkClient");
      ZkStarter.closeAsync(zkClient);
    }
  }

  /// Get the tablecache object.
  ///
  /// @return TableCache object
  public TableCache getTableCache() {
    return _tableCache;
  }

  /// Get the Helix cluster name.
  ///
  /// @return Helix cluster name
  public String getHelixClusterName() {
    return _helixClusterName;
  }

  /// Get the data directory path.
  ///
  /// @return Data directory path
  public String getDataDir() {
    return _dataDir;
  }

  /// Get the segment deletion manager.
  ///
  /// @return Segment deletion manager
  public SegmentDeletionManager getSegmentDeletionManager() {
    return _segmentDeletionManager;
  }

  protected SegmentDeletionManager createSegmentDeletionManager(String dataDir, HelixAdmin helixAdmin,
      String helixClusterName, ZkHelixPropertyStore<ZNRecord> propertyStore, int deletedSegmentsRetentionInDays) {
    return new SegmentDeletionManager(dataDir, helixAdmin, helixClusterName, propertyStore,
        deletedSegmentsRetentionInDays, _controllerConf != null && _controllerConf.isDeletedSegmentsPreserveMetadata());
  }

  /// Get the Helix manager.
  ///
  /// @return Helix manager
  public HelixManager getHelixZkManager() {
    return _helixZkManager;
  }

  /// Get the Helix admin.
  ///
  /// @return Helix admin
  public HelixAdmin getHelixAdmin() {
    return _helixAdmin;
  }

  /// Get the Helix property store.
  ///
  /// @return Helix property store
  public ZkHelixPropertyStore<ZNRecord> getPropertyStore() {
    return _propertyStore;
  }

  /// Get the realtime segment manager
  ///
  /// @return Realtime segment manager
  public PinotLLCRealtimeSegmentManager getRealtimeSegmentManager() {
    return _pinotLLCRealtimeSegmentManager;
  }

  /// Get the linage manager.
  ///
  /// @return lineage manager
  public LineageManager getLineageManager() {
    return _lineageManager;
  }

  /// Instance related APIs

  /// Get all instance Ids.
  ///
  /// @return List of instance Ids
  public List<String> getAllInstances() {
    return _helixAdmin.getInstancesInCluster(_helixClusterName);
  }

  /// Get Ids of all instance with the given tag.
  ///
  /// @return List of instance Ids
  public List<String> getAllInstancesWithTag(String tag) {
    return HelixHelper.getInstancesWithTag(_helixZkManager, tag);
  }

  /// Get all live instance Ids.
  ///
  /// @return List of live instance Ids
  public List<String> getAllLiveInstances() {
    return _helixDataAccessor.getChildNames(_keyBuilder.liveInstances());
  }

  /// Returns the config for all the Helix instances in the cluster.
  public List<InstanceConfig> getAllHelixInstanceConfigs() {
    return HelixHelper.getInstanceConfigs(_helixZkManager);
  }

  /// Get the Helix instance config for the given instance Id.
  ///
  /// @param instanceId Instance Id
  /// @return Helix instance config
  @Nullable
  public InstanceConfig getHelixInstanceConfig(String instanceId) {
    return _helixDataAccessor.getProperty(_keyBuilder.instanceConfig(instanceId));
  }

  /// Get all the broker instances for the given table name.
  ///
  /// @param tableName Table name with or without type suffix
  /// @return List of broker instance Ids
  public List<String> getBrokerInstancesFor(String tableName) {
    List<InstanceConfig> instanceConfigList = getBrokerInstancesConfigsFor(tableName);
    return instanceConfigList.stream().map(InstanceConfig::getInstanceName).collect(Collectors.toList());
  }

  public List<InstanceConfig> getBrokerInstancesConfigsFor(String tableName) {
    String brokerTenantName = getBrokerTenantName(tableName);
    return HelixHelper.getInstancesConfigsWithTag(HelixHelper.getInstanceConfigs(_helixZkManager),
        TagNameUtils.getBrokerTagForTenant(brokerTenantName));
  }

  @Nullable
  private String getBrokerTenantName(String physicalOrLogicalTableName) {
    TableConfig offlineTableConfig =
        ZKMetadataProvider.getOfflineTableConfig(_propertyStore, physicalOrLogicalTableName);
    if (offlineTableConfig != null) {
      return offlineTableConfig.getTenantConfig().getBroker();
    }

    TableConfig realtimeTableConfig =
        ZKMetadataProvider.getRealtimeTableConfig(_propertyStore, physicalOrLogicalTableName);
    if (realtimeTableConfig != null) {
      return realtimeTableConfig.getTenantConfig().getBroker();
    }

    // If the table is not found, check if it is a logical table
    LogicalTableConfig logicalTableConfig =
        ZKMetadataProvider.getLogicalTableConfig(_propertyStore, physicalOrLogicalTableName);
    if (logicalTableConfig != null) {
      return logicalTableConfig.getBrokerTenant();
    }

    return null;
  }

  public List<String> getAllBrokerInstances() {
    return HelixHelper.getAllInstances(_helixAdmin, _helixClusterName)
        .stream()
        .filter(InstanceTypeUtils::isBroker)
        .collect(Collectors.toList());
  }

  public List<InstanceConfig> getAllBrokerInstanceConfigs() {
    return HelixHelper.getInstanceConfigs(_helixZkManager)
        .stream()
        .filter(instance -> InstanceTypeUtils.isBroker(instance.getId()))
        .collect(Collectors.toList());
  }

  public List<InstanceConfig> getAllControllerInstanceConfigs() {
    return HelixHelper.getInstanceConfigs(_helixZkManager)
        .stream()
        .filter(instance -> InstanceTypeUtils.isController(instance.getId()))
        .collect(Collectors.toList());
  }

  public List<InstanceConfig> getAllMinionInstanceConfigs() {
    return HelixHelper.getInstanceConfigs(_helixZkManager)
        .stream()
        .filter(instance -> InstanceTypeUtils.isMinion(instance.getId()))
        .collect(Collectors.toList());
  }

  public List<String> getAllServerInstances() {
    return HelixHelper.getAllInstances(_helixAdmin, _helixClusterName)
        .stream()
        .filter(InstanceTypeUtils::isServer)
        .collect(Collectors.toList());
  }

  /// Get all instances with the given tag
  public List<String> getInstancesWithTag(String tag) {
    return HelixHelper.getInstancesWithTag(_helixZkManager, tag);
  }

  /// Add an instance into the Helix cluster.
  ///
  /// @param instance Instance to be added
  /// @param updateBrokerResource Whether to update broker resource for broker instance
  /// @return Request response
  public synchronized PinotResourceManagerResponse addInstance(Instance instance, boolean updateBrokerResource) {
    String instanceId = InstanceUtils.getHelixInstanceId(instance);
    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceId);
    if (instanceConfig != null) {
      throw new ClientErrorException("Instance: " + instanceId + " already exists", Response.Status.CONFLICT);
    }

    InstanceConfigValidatorRegistry.validate(instance);

    instanceConfig = InstanceUtils.toHelixInstanceConfig(instance);
    _helixAdmin.addInstance(_helixClusterName, instanceConfig);

    // Update broker resource if necessary
    boolean shouldUpdateBrokerResource = false;
    List<String> newBrokerTags = null;
    if (InstanceTypeUtils.isBroker(instanceId) && updateBrokerResource) {
      List<String> newTags = instance.getTags();
      if (CollectionUtils.isNotEmpty(newTags)) {
        newBrokerTags = newTags.stream().filter(TagNameUtils::isBrokerTag).sorted().collect(Collectors.toList());
        shouldUpdateBrokerResource = !newBrokerTags.isEmpty();
      }
    }
    if (shouldUpdateBrokerResource) {
      long startTimeMs = System.currentTimeMillis();
      List<String> tablesAdded = new ArrayList<>();
      HelixHelper.updateBrokerResource(_helixZkManager, instanceId, newBrokerTags, tablesAdded, null,
          _queryWorkloadManager);
      LOGGER.info("Updated broker resource for broker: {} with tags: {} in {}ms, tables added: {}", instanceId,
          newBrokerTags, System.currentTimeMillis() - startTimeMs, tablesAdded);
      return PinotResourceManagerResponse.success(
          "Added instance: " + instanceId + ", and updated broker resource - " + "tables added: " + tablesAdded);
    } else {
      return PinotResourceManagerResponse.success("Added instance: " + instanceId);
    }
  }

  /// Update a given instance for the specified Instance ID
  public synchronized PinotResourceManagerResponse updateInstance(String instanceId, Instance newInstance,
      boolean updateBrokerResource) {
    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceId);
    if (instanceConfig == null) {
      throw new NotFoundException("Failed to find instance config for instance: " + instanceId);
    }

    InstanceConfigValidatorRegistry.validate(newInstance);

    List<String> newTags = newInstance.getTags();
    List<String> oldTags = instanceConfig.getTags();
    // Apply request-owned fields to the latest Helix record. A participant can update its
    // own fields (for example pinotVersion and capabilities) after the read above but before
    // this write. A full-record setProperty would overwrite those newer values; updateProperty
    // runs this updater against the current record and preserves fields not changed here.
    AtomicBoolean preservedQueriesDisabled = new AtomicBoolean();
    boolean updated = _helixDataAccessor.updateProperty(_keyBuilder.instanceConfig(instanceId), record -> {
      InstanceConfig currentConfig = new InstanceConfig(record);
      boolean liveQueriesDisabled =
          Boolean.parseBoolean(record.getSimpleField(CommonConstants.Helix.QUERIES_DISABLED));
      InstanceUtils.updateHelixInstanceConfig(currentConfig, newInstance);
      // Preserve the operator-controlled flag when the request body supplies its default false.
      // An explicit true in the request remains supported for the legacy update path.
      boolean shouldPreserveQueriesDisabled = liveQueriesDisabled && !newInstance.isQueriesDisabled();
      if (shouldPreserveQueriesDisabled) {
        currentConfig.getRecord().setSimpleField(CommonConstants.Helix.QUERIES_DISABLED, Boolean.TRUE.toString());
      }
      preservedQueriesDisabled.set(shouldPreserveQueriesDisabled);
      return currentConfig.getRecord();
    }, instanceConfig);
    if (!updated) {
      throw new RuntimeException("Failed to update instance config for instance: " + instanceId);
    }
    if (preservedQueriesDisabled.get()) {
      LOGGER.warn("Ignoring request body's queriesDisabled=false for instance: {} because the live config has "
              + "queriesDisabled=true; use PUT /instances/{}/state?state=QUERIES_ENABLE to clear the flag.", instanceId,
          instanceId);
    }

    // Update broker resource if necessary
    boolean shouldUpdateBrokerResource = false;
    List<String> newBrokerTags = null;
    if (InstanceTypeUtils.isBroker(instanceId) && updateBrokerResource) {
      newBrokerTags =
          newTags != null ? newTags.stream().filter(TagNameUtils::isBrokerTag).sorted().collect(Collectors.toList())
              : List.of();
      List<String> oldBrokerTags =
          oldTags.stream().filter(TagNameUtils::isBrokerTag).sorted().collect(Collectors.toList());
      shouldUpdateBrokerResource = !newBrokerTags.equals(oldBrokerTags);
    }
    if (shouldUpdateBrokerResource) {
      long startTimeMs = System.currentTimeMillis();
      List<String> tablesAdded = new ArrayList<>();
      List<String> tablesRemoved = new ArrayList<>();
      HelixHelper.updateBrokerResource(_helixZkManager, instanceId, newBrokerTags, tablesAdded, tablesRemoved,
          _queryWorkloadManager);
      LOGGER.info("Updated broker resource for broker: {} with tags: {} in {}ms, tables added: {}, tables removed: {}",
          instanceId, newBrokerTags, System.currentTimeMillis() - startTimeMs, tablesAdded, tablesRemoved);
      return PinotResourceManagerResponse.success(
          "Updated instance: " + instanceId + ", and updated broker resource - " + "tables added: " + tablesAdded
              + ", tables removed: " + tablesRemoved);
    } else {
      return PinotResourceManagerResponse.success("Updated instance: " + instanceId);
    }
  }

  /// Sets the `queriesDisabled` flag on the instance config using a field-scoped Helix write.
  ///
  /// This avoids clobbering other fields (e.g. `shutdownInProgress`) that are concurrently set
  /// by other field-scoped writes during rolling upgrades. Full-record writes ([#updateInstance])
  /// preserve this flag explicitly; see that method for details.
  ///
  /// @param serverInstanceName the Helix participant id (must be a server instance)
  /// @param disabled `true` to disable query routing, `false` to re-enable it
  /// @throws IllegalArgumentException if `serverInstanceName` is not a server instance
  public synchronized void setQueriesDisabled(String serverInstanceName, boolean disabled) {
    Preconditions.checkArgument(InstanceTypeUtils.isServer(serverInstanceName),
        "setQueriesDisabled only applies to server instances, got: %s", serverInstanceName);
    Map<String, String> propToUpdate = Map.of(CommonConstants.Helix.QUERIES_DISABLED, Boolean.toString(disabled));
    HelixConfigScope scope = new HelixConfigScopeBuilder(ConfigScopeProperty.PARTICIPANT, _helixClusterName)
        .forParticipant(serverInstanceName)
        .build();
    LOGGER.info("Setting queriesDisabled={} for server instance: {}", disabled, serverInstanceName);
    _helixAdmin.setConfig(scope, propToUpdate);
  }

  /// Updates the tags of the specified instance ID
  public synchronized PinotResourceManagerResponse updateInstanceTags(String instanceId, String tagsString,
      boolean updateBrokerResource) {
    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceId);
    if (instanceConfig == null) {
      throw new NotFoundException("Failed to find instance config for instance: " + instanceId);
    }

    List<String> newTags = Arrays.asList(StringUtils.split(tagsString, ','));
    List<String> oldTags = instanceConfig.getTags();

    // Apply new tags in-memory, validate, then persist. Safe: instanceConfig is a fresh local fetch,
    // oldTags is captured above, and if validation throws the mutated config is never persisted.
    instanceConfig.getRecord().setListField(InstanceConfig.InstanceConfigProperty.TAG_LIST.name(), newTags);
    InstanceConfigValidatorRegistry.validate(InstanceUtils.toInstance(instanceConfig));

    if (!_helixDataAccessor.setProperty(_keyBuilder.instanceConfig(instanceId), instanceConfig)) {
      throw new RuntimeException("Failed to set instance config for instance: " + instanceId);
    }

    // Update broker resource if necessary
    boolean shouldUpdateBrokerResource = false;
    List<String> newBrokerTags = null;
    if (InstanceTypeUtils.isBroker(instanceId) && updateBrokerResource) {
      newBrokerTags = newTags.stream().filter(TagNameUtils::isBrokerTag).sorted().collect(Collectors.toList());
      List<String> oldBrokerTags =
          oldTags.stream().filter(TagNameUtils::isBrokerTag).sorted().collect(Collectors.toList());
      shouldUpdateBrokerResource = !newBrokerTags.equals(oldBrokerTags);
    }
    if (shouldUpdateBrokerResource) {
      long startTimeMs = System.currentTimeMillis();
      List<String> tablesAdded = new ArrayList<>();
      List<String> tablesRemoved = new ArrayList<>();
      HelixHelper.updateBrokerResource(_helixZkManager, instanceId, newBrokerTags, tablesAdded, tablesRemoved,
          _queryWorkloadManager);
      LOGGER.info("Updated broker resource for broker: {} with tags: {} in {}ms, tables added: {}, tables removed: {}",
          instanceId, newBrokerTags, System.currentTimeMillis() - startTimeMs, tablesAdded, tablesRemoved);
      return PinotResourceManagerResponse.success(
          "Updated tags: " + newTags + " for instance: " + instanceId + ", and updated broker resource - tables added: "
              + tablesAdded + ", tables removed: " + tablesRemoved);
    } else {
      return PinotResourceManagerResponse.success("Updated tags: " + newTags + " for instance: " + instanceId);
    }
  }

  /// Updates the tables served by the specified broker instance in the broker resource.
  /// NOTE: This method will read all the table configs, so can be costly.
  public PinotResourceManagerResponse updateBrokerResource(String instanceId) {
    if (!InstanceTypeUtils.isBroker(instanceId)) {
      throw new BadRequestException("Cannot update broker resource for non-broker instance: " + instanceId);
    }
    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceId);
    if (instanceConfig == null) {
      throw new NotFoundException("Failed to find instance config for instance: " + instanceId);
    }

    long startTimeMs = System.currentTimeMillis();
    List<String> brokerTags =
        instanceConfig.getTags().stream().filter(TagNameUtils::isBrokerTag).collect(Collectors.toList());
    List<String> tablesAdded = new ArrayList<>();
    List<String> tablesRemoved = new ArrayList<>();
    HelixHelper.updateBrokerResource(_helixZkManager, instanceId, brokerTags, tablesAdded, tablesRemoved,
        _queryWorkloadManager);
    LOGGER.info("Updated broker resource for broker: {} with tags: {} in {}ms, tables added: {}, tables removed: {}",
        instanceId, brokerTags, System.currentTimeMillis() - startTimeMs, tablesAdded, tablesRemoved);
    return PinotResourceManagerResponse.success(
        "Updated broker resource for broker: " + instanceId + " - tables added: " + tablesAdded + ", tables removed: "
            + tablesRemoved);
  }

  /// Validates whether an instance is offline for certain amount of time.
  /// Since ZNodes under "/LIVEINSTANCES" are ephemeral, if there is a ZK session expire (e.g. due to network issue),
  /// the ZNode under "/LIVEINSTANCES" will be deleted. Thus, such race condition can happen when this task is running.
  /// In order to double confirm the live status of an instance, the field "LAST_OFFLINE_TIME" in ZNode under
  /// "/INSTANCES/<instance_id>/HISTORY" needs to be checked. If the value is "-1", that means the instance is ONLINE;
  /// if the value is a timestamp, that means the instance starts to be OFFLINE since that time.
  /// @param instanceId instance id
  /// @param offlineTimeRangeMs the time range in milliseconds that it's valid for an instance to be offline
  public boolean isInstanceOfflineFor(String instanceId, long offlineTimeRangeMs) {
    // Check if the instance is included in /LIVEINSTANCES
    if (_helixDataAccessor.getProperty(_keyBuilder.liveInstance(instanceId)) != null) {
      return false;
    }
    ParticipantHistory participantHistory = _helixDataAccessor.getProperty(_keyBuilder.participantHistory(instanceId));
    // returns false if there is no history for this participant.
    if (participantHistory == null) {
      return false;
    }
    long lastOfflineTime = participantHistory.getLastOfflineTime();
    // returns false if the last offline time is a negative number.
    if (lastOfflineTime < 0) {
      return false;
    }
    if (System.currentTimeMillis() - lastOfflineTime > offlineTimeRangeMs) {
      LOGGER.info("Instance: {} has been offline for more than {}ms", instanceId, offlineTimeRangeMs);
      return true;
    }
    // Still within the offline time range (e.g. due to zk session expire).
    return false;
  }

  /// Tenant related APIs
  // TODO: move tenant related APIs here

  /// Resource related APIs

  /// Get all resource names.
  ///
  /// @return List of resource names
  public List<String> getAllResources() {
    return _helixAdmin.getResourcesInCluster(_helixClusterName);
  }

  /// Get all table names (with type suffix) in all databases.
  ///
  /// @return List of table names
  public List<String> getAllTables() {
    return getAllResources().stream().filter(TableNameBuilder::isTableResource).collect(Collectors.toList());
  }

  /// Returns all logical table names in the cluster. Used by broker resource validation to repair logical table
  /// broker assignments (and to add missing logical tables to the broker resource when needed).
  public List<String> getBrokerResourceLogicalTables() {
    return getAllLogicalTableNames();
  }

  /// Get all table names (with type suffix) from provided database.
  ///
  /// @param databaseName database name
  /// @return List of table names in provided database name
  public List<String> getAllTables(@Nullable String databaseName) {
    return getAllResources().stream()
        .filter(resourceName -> TableNameBuilder.isTableResource(resourceName) && DatabaseUtils.isPartOfDatabase(
            resourceName, databaseName))
        .collect(Collectors.toList());
  }

  /// Get all offline table names from all databases.
  ///
  /// @return List of offline table names
  public List<String> getAllOfflineTables() {
    return getAllResources().stream().filter(TableNameBuilder::isOfflineTableResource).collect(Collectors.toList());
  }

  /// Get all offline table names from provided database name.
  ///
  /// @param databaseName database name
  /// @return List of offline table names in provided database name
  public List<String> getAllOfflineTables(@Nullable String databaseName) {
    return getAllResources().stream()
        .filter(resourceName -> TableNameBuilder.isOfflineTableResource(resourceName) && DatabaseUtils.isPartOfDatabase(
            resourceName, databaseName))
        .collect(Collectors.toList());
  }

  /// Get all dimension table names from all databases.
  ///
  /// @return List of dimension table names
  public List<String> getAllDimensionTables() {
    return _tableCache.getAllDimensionTables();
  }

  /// Get all dimension table names from provided database name.
  ///
  /// @param databaseName database name
  /// @return List of dimension table names in provided database name
  public List<String> getAllDimensionTables(@Nullable String databaseName) {
    return _tableCache.getAllDimensionTables()
        .stream()
        .filter(table -> DatabaseUtils.isPartOfDatabase(table, databaseName))
        .collect(Collectors.toList());
  }

  /// Get all realtime table names from all databases.
  ///
  /// @return List of realtime table names
  public List<String> getAllRealtimeTables() {
    return getAllResources().stream().filter(TableNameBuilder::isRealtimeTableResource).collect(Collectors.toList());
  }

  /// Get all realtime table names from provided database name.
  ///
  /// @param databaseName database name
  /// @return List of realtime table names in provided database name
  public List<String> getAllRealtimeTables(@Nullable String databaseName) {
    return getAllResources().stream()
        .filter(
            resourceName -> TableNameBuilder.isRealtimeTableResource(resourceName) && DatabaseUtils.isPartOfDatabase(
                resourceName, databaseName))
        .collect(Collectors.toList());
  }

  /// Get all raw table names in all databases.
  ///
  /// @return List of raw table names
  public List<String> getAllRawTables() {
    return getAllResources().stream()
        .filter(TableNameBuilder::isTableResource)
        .map(TableNameBuilder::extractRawTableName)
        .distinct()
        .collect(Collectors.toList());
  }

  /// Get all raw table names from provided database name.
  ///
  /// @param databaseName database name
  /// @return List of raw table names in provided database name
  public List<String> getAllRawTables(@Nullable String databaseName) {
    return getAllResources().stream()
        .filter(resourceName -> TableNameBuilder.isTableResource(resourceName) && DatabaseUtils.isPartOfDatabase(
            resourceName, databaseName))
        .map(TableNameBuilder::extractRawTableName)
        .distinct()
        .collect(Collectors.toList());
  }

  /// Get all raw materialized view names from provided database name. Backs
  /// `SHOW MATERIALIZED VIEWS [FROM db]`.
  ///
  /// Identity is decided by [org.apache.pinot.spi.config.table.TableConfig#isMaterializedView()],
  /// the canonical MV flag (PR #18564), rather than by inferring MV-ness from the presence of a
  /// `MaterializedViewTask` block. Reading the flag from TableConfig keeps this listing
  /// aligned with every other MV-aware code site in the controller and surfaces corruption
  /// (e.g. a definition znode that was created without its TableConfig) instead of hiding it.
  ///
  /// An MV is always realized as an OFFLINE physical table, so only OFFLINE resources are
  /// considered; REALTIME resources are skipped without a ZK round-trip. Resources whose
  /// TableConfig fetch fails or returns null are dropped silently — a single corrupted znode
  /// must not break the entire listing for an operator running SHOW MATERIALIZED VIEWS to
  /// diagnose cluster state.
  ///
  /// Returned names are raw (no `_OFFLINE` suffix), matching [#getAllRawTables]
  /// so callers can pipe the result directly into `SHOW CREATE MATERIALIZED VIEW` or
  /// `DROP MATERIALIZED VIEW` (neither of which accepts a type suffix).
  ///
  /// @param databaseName database name; `null` returns MVs from every database (callers
  ///                     scoping by database should pass an explicit name).
  /// @return List of raw materialized view names in the provided database, in resource-iteration
  ///         order; deduplicated by raw name.
  public List<String> getAllRawMaterializedViewNames(@Nullable String databaseName) {
    return getAllResources().stream()
        .filter(TableNameBuilder::isOfflineTableResource)
        .filter(resourceName -> DatabaseUtils.isPartOfDatabase(resourceName, databaseName))
        .filter(this::isMaterializedViewResource)
        .map(TableNameBuilder::extractRawTableName)
        .distinct()
        .collect(Collectors.toList());
  }

  /// Returns true iff `tableNameWithType` is an OFFLINE resource whose stored TableConfig
  /// has `isMaterializedView=true`. Returns false (rather than throwing) when the
  /// TableConfig is missing or the read fails — the caller is a best-effort listing that must
  /// tolerate a single broken znode without aborting.
  private boolean isMaterializedViewResource(String tableNameWithType) {
    try {
      TableConfig tableConfig =
          ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType, false, false);
      return tableConfig != null && tableConfig.isMaterializedView();
    } catch (Exception e) {
      LOGGER.warn("Failed to read TableConfig for {} while filtering MVs; treating as non-MV ({})",
          tableNameWithType, e.getClass().getName());
      return false;
    }
  }

  /// Given a table name in any case, returns the table name as defined in Helix/Segment/Schema
  /// @param tableName tableName in any case.
  /// @return tableName actually defined in Pinot (matches case) and exists ,else, return the input value
  public String getActualTableName(String tableName, @Nullable String databaseName) {
    tableName = DatabaseUtils.translateTableName(tableName, databaseName, _tableCache.isIgnoreCase());
    String actualTableName = _tableCache.getActualTableName(tableName);
    return actualTableName != null ? actualTableName : tableName;
  }

  /// Given a logical table name in any case, returns the logical table name as defined in Helix/Segment/Schema
  /// @param logicalTableName logical tableName in any case.
  /// @return logicalTableName actually defined in Pinot (matches case) and exists ,else, return the input value
  public String getActualLogicalTableName(String logicalTableName, @Nullable String databaseName) {
    logicalTableName = DatabaseUtils.translateTableName(logicalTableName, databaseName, _tableCache.isIgnoreCase());
    String actualTableName = _tableCache.getActualLogicalTableName(logicalTableName);
    return actualTableName != null ? actualTableName : logicalTableName;
  }

  /// Table related APIs
  // TODO: move table related APIs here

  /// Segment related APIs

  /// Returns the segments for the given table from the ideal state.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @param shouldExcludeReplacedSegments whether to return the list of segments that doesn't contain replaced
  ///                                      segments.
  /// @return List of segment names
  public List<String> getSegmentsFor(String tableNameWithType, boolean shouldExcludeReplacedSegments) {
    return getSegmentsFor(tableNameWithType, shouldExcludeReplacedSegments, Long.MIN_VALUE, Long.MAX_VALUE, false);
  }

  /// Returns the segments for the given table from the ideal state.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @param shouldExcludeReplacedSegments whether to return the list of segments that doesn't contain replaced
  ///                                      segments.
  /// @param startTimestamp  start timestamp in milliseconds (inclusive)
  /// @param endTimestamp  end timestamp in milliseconds (exclusive)
  /// @param excludeOverlapping  whether to exclude the segments overlapping with the timestamps
  /// @return List of segment names
  public List<String> getSegmentsFor(String tableNameWithType, boolean shouldExcludeReplacedSegments,
      long startTimestamp, long endTimestamp, boolean excludeOverlapping) {
    IdealState idealState = getTableIdealState(tableNameWithType);
    Preconditions.checkState(idealState != null, "Failed to find ideal state for table: %s", tableNameWithType);
    Set<String> segmentSet = idealState.getPartitionSet();
    List<String> selectedSegments;
    if (startTimestamp == Long.MIN_VALUE && endTimestamp == Long.MAX_VALUE) {
      selectedSegments = new ArrayList<>(segmentSet);
    } else {
      selectedSegments = new ArrayList<>();
      List<SegmentZKMetadata> segmentZKMetadataList = getSegmentsZKMetadata(tableNameWithType);
      ArrayList<String> filteredSegments = new ArrayList<>();
      for (SegmentZKMetadata segmentZKMetadata : segmentZKMetadataList) {
        String segmentName = segmentZKMetadata.getSegmentName();
        // Compute the intersection of segmentZK metadata and idealstate for valid segments
        if (!segmentSet.contains(segmentName)) {
          filteredSegments.add(segmentName);
          continue;
        }
        // Filter by time if the time range is specified
        if (isSegmentWithinTimeStamps(segmentZKMetadata, startTimestamp, endTimestamp, excludeOverlapping)) {
          selectedSegments.add(segmentName);
        }
      }
      LOGGER.info(
          "Successfully computed the segments for table : {}. # of filtered segments: {}, the filtered segment list: "
              + "{}. Only showing up to 100 filtered segments.", tableNameWithType, filteredSegments.size(),
          filteredSegments.size() > 100 ? filteredSegments.subList(0, 100) : filteredSegments);
    }
    return shouldExcludeReplacedSegments ? excludeReplacedSegments(tableNameWithType, selectedSegments)
        : selectedSegments;
  }

  /// Returns the segments for the given table from the property store. This API is useful to track the orphan segments
  /// that are removed from the ideal state but not the property store.
  public List<String> getSegmentsFromPropertyStore(String tableNameWithType) {
    return ZKMetadataProvider.getSegments(_propertyStore, tableNameWithType);
  }

  /// Given the list of segment names, exclude all the replaced segments which cannot be queried.
  /// @param tableNameWithType table name with type
  /// @param segments list of input segment names
  private List<String> excludeReplacedSegments(String tableNameWithType, List<String> segments) {
    // Fetch the segment lineage metadata, and filter segments based on segment lineage.
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, tableNameWithType);
    if (segmentLineage == null) {
      return segments;
    } else {
      Set<String> selectedSegmentSet = new HashSet<>(segments);
      SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(selectedSegmentSet, segmentLineage);
      return new ArrayList<>(selectedSegmentSet);
    }
  }

  /// Checks whether the segment is within the time range between the start and end timestamps.
  /// @param segmentMetadata  the segmentMetadata associated with the segment
  /// @param startTimestamp  start timestamp
  /// @param endTimestamp  end timestamp
  /// @param excludeOverlapping  whether to exclude the segments overlapping with the timestamps
  private boolean isSegmentWithinTimeStamps(SegmentZKMetadata segmentMetadata, long startTimestamp, long endTimestamp,
      boolean excludeOverlapping) {
    if (segmentMetadata == null) {
      return false;
    }
    // if endtime is specified, do not return the consuming segment
    if (endTimestamp != Long.MAX_VALUE
        && segmentMetadata.getStatus() == CommonConstants.Segment.Realtime.Status.IN_PROGRESS) {
      return false;
    }
    long startTimeMsInSegment = segmentMetadata.getStartTimeMs();
    long endTimeMsInSegment = segmentMetadata.getEndTimeMs();
    if (startTimeMsInSegment == -1 && endTimeMsInSegment == -1) {
      // No time column specified in the metadata and no minmax value either.
      return true;
    }
    if (startTimeMsInSegment > endTimeMsInSegment) {
      LOGGER.warn("Invalid start and end time for segment: {}. Start time: {}. End time: {}",
          segmentMetadata.getSegmentName(), startTimeMsInSegment, endTimeMsInSegment);
      return false;
    }
    if (startTimestamp <= startTimeMsInSegment && endTimeMsInSegment < endTimestamp) {
      // The segment is within the start and end time range.
      return true;
    } else if (endTimeMsInSegment < startTimestamp || startTimeMsInSegment >= endTimestamp) {
      // The segment is outside of the start and end time range.
      return false;
    }
    // If the segment happens to overlap with the start and end time range,
    // check the excludeOverlapping flag to determine whether to include the segment.
    return !excludeOverlapping;
  }

  @Nullable
  public SegmentZKMetadata getSegmentZKMetadata(String tableNameWithType, String segmentName) {
    return ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, tableNameWithType, segmentName);
  }

  public List<SegmentZKMetadata> getSegmentsZKMetadata(String tableNameWithType) {
    return ZKMetadataProvider.getSegmentsZKMetadata(_propertyStore, tableNameWithType);
  }

  /// Reads the ZK metadata of the named segments in a single batched request, index-aligned with `segmentNames` and
  /// holding `null` for segments whose znode could not be read. See
  /// [ZKMetadataProvider#getSegmentsZKMetadata(ZkHelixPropertyStore, String, List, List)] for the full contract,
  /// including the `stats` out-parameter that carries the znodes' modification times.
  public List<SegmentZKMetadata> getSegmentsZKMetadata(String tableNameWithType, List<String> segmentNames,
      @Nullable List<Stat> stats) {
    return ZKMetadataProvider.getSegmentsZKMetadata(_propertyStore, tableNameWithType, segmentNames, stats);
  }

  public Collection<String> getLastLLCCompletedSegments(String tableNameWithType) {
    return getLastLLCCompletedSegments(getSegmentsZKMetadata(tableNameWithType));
  }

  /// Overload that operates on a caller-supplied list of [SegmentZKMetadata], avoiding a
  /// redundant ZK fetch when the caller already holds the list (e.g. periodic tasks that scan all
  /// segments of a table and want to derive the last-completed LLC segment per partition without
  /// re-reading the property store).
  public Collection<String> getLastLLCCompletedSegments(List<? extends SegmentZKMetadata> segmentZKMetadataList) {
    Map<Integer, String> partitionIdToLastLLCCompletedSegmentMap = new HashMap<>();
    for (SegmentZKMetadata zkMetadata : segmentZKMetadataList) {
      if (zkMetadata.getStatus() == CommonConstants.Segment.Realtime.Status.DONE) {
        LLCSegmentName llcName = LLCSegmentName.of(zkMetadata.getSegmentName());
        if (llcName == null) {
          // llcName can be null if the segment is uploaded through offline ingestion
          continue;
        }
        int partitionGroupId = llcName.getPartitionGroupId();
        int sequenceNumber = llcName.getSequenceNumber();
        String lastCompletedSegName = partitionIdToLastLLCCompletedSegmentMap.get(partitionGroupId);
        if (lastCompletedSegName == null
            || LLCSegmentName.of(lastCompletedSegName).getSequenceNumber() < sequenceNumber) {
          partitionIdToLastLLCCompletedSegmentMap.put(partitionGroupId, zkMetadata.getSegmentName());
        }
      }
    }
    return partitionIdToLastLLCCompletedSegmentMap.values();
  }

  public PinotResourceManagerResponse deleteSegments(String tableNameWithType, List<String> segmentNames) {
    return deleteSegments(tableNameWithType, segmentNames, null);
  }

  /// Delete a list of segments from ideal state and remove them from the local storage.
  ///
  /// Pre-checks the table's segment lineage znode and rejects the whole batch with a failure response if any
  /// target segment participates in a live lineage entry (signalled internally via [SegmentsInLineageException]).
  /// If we don't do this and a segment is deleted while it is being replaced, it could lead to the deleted data
  /// resurfacing with the replaced segment. To prevent that, we will block segment deletion if its part of the FROM
  /// list in an IN_PROGRESS / COMPLETED Segment Lineage entry.
  ///
  /// Cleanup paths that already coordinated with the lineage lifecycle must call
  /// [#deleteSegmentsForLineageCleanup] instead.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @param segmentNames List of names of segment to be deleted
  /// @param retentionPeriod The retention period of the deleted segments.
  /// @return Request response
  public PinotResourceManagerResponse deleteSegments(String tableNameWithType, List<String> segmentNames,
      @Nullable String retentionPeriod) {
    return deleteSegmentsInternal(tableNameWithType, segmentNames, retentionPeriod, false);
  }

  /// Lineage-aware delete path that skips the cross-check against the live lineage entries. Reserved for callers
  /// that have already coordinated with the lineage lifecycle: proactive cleanup in `startReplaceSegments`,
  /// post-revert cleanup in `revertReplaceSegments`, and `RetentionManager`'s lineage-cleanup pass.
  /// External call sites (REST handlers, retention based on table config, minion task generators, push-failure
  /// cleanup) must continue to use the public [#deleteSegments] overloads.
  public PinotResourceManagerResponse deleteSegmentsForLineageCleanup(String tableNameWithType,
      List<String> segmentNames) {
    return deleteSegmentsInternal(tableNameWithType, segmentNames, null, true);
  }

  private PinotResourceManagerResponse deleteSegmentsInternal(String tableNameWithType, List<String> segmentNames,
      @Nullable String retentionPeriod, boolean bypassLineageCheck) {
    if (segmentNames.isEmpty()) {
      return PinotResourceManagerResponse.success("No segments to delete");
    }
    try {
      LOGGER.info("Trying to delete segments: {} from table: {} ", segmentNames, tableNameWithType);
      Preconditions.checkArgument(TableNameBuilder.isTableResource(tableNameWithType),
          "Table name: %s is not a valid table name with type suffix", tableNameWithType);
      if (!bypassLineageCheck && isLineageExclusiveDeleteEnabled()) {
        // Reject the whole batch if any target segment participates in a live lineage entry.
        rejectIfTargetsLineageLockedSegments(tableNameWithType, segmentNames);
      }
      HelixHelper.removeSegmentsFromIdealState(_helixZkManager, tableNameWithType, segmentNames);
      if (retentionPeriod != null) {
        _segmentDeletionManager.deleteSegments(tableNameWithType, segmentNames,
            TimeUtils.convertPeriodToMillis(retentionPeriod));
      } else {
        TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
        _segmentDeletionManager.deleteSegments(tableNameWithType, segmentNames, tableConfig);
      }
      return PinotResourceManagerResponse.success("Segment " + segmentNames + " deleted");
    } catch (SegmentsInLineageException e) {
      LOGGER.warn("Refusing to delete segments from table: {}. {}", tableNameWithType, e.getMessage());
      return PinotResourceManagerResponse.failure(e.getMessage());
    } catch (final Exception e) {
      LOGGER.error("Caught exception while deleting segment: {} from table: {}", segmentNames, tableNameWithType, e);
      return PinotResourceManagerResponse.failure(e.getMessage());
    }
  }

  /// Reads the current segment lineage znode (if any) and throws [SegmentsInLineageException] when the
  /// delete batch intersects the lineage-locked set.
  private void rejectIfTargetsLineageLockedSegments(String tableNameWithType, List<String> segmentNames) {
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, tableNameWithType);
    if (segmentLineage == null) {
      return;
    }
    Set<String> blocked = SegmentLineageUtils.getDeleteBlockedSegments(segmentLineage);
    if (blocked.isEmpty()) {
      return;
    }
    List<String> blockingTargets = new ArrayList<>();
    for (String segment : segmentNames) {
      if (blocked.contains(segment)) {
        blockingTargets.add(segment);
      }
    }
    if (blockingTargets.isEmpty()) {
      return;
    }
    if (_controllerMetrics != null) {
      _controllerMetrics.addMeteredTableValue(tableNameWithType, ControllerMeter.LINEAGE_BLOCKED_DELETE_COUNT, 1L);
    }
    throw new SegmentsInLineageException(tableNameWithType, blockingTargets);
  }

  private boolean isLineageExclusiveDeleteEnabled() {
    return _controllerConf == null || _controllerConf.isLineageExclusiveDeleteEnabled();
  }

  /// Delete a single segment from ideal state and remove it from the local storage.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @param segmentName Name of segment to be deleted
  /// @return Request response
  public synchronized PinotResourceManagerResponse deleteSegment(String tableNameWithType, String segmentName) {
    return deleteSegments(tableNameWithType, List.of(segmentName));
  }

  public PinotResourceManagerResponse updateBrokerTenant(Tenant tenant) {
    String brokerTenantTag = TagNameUtils.getBrokerTagForTenant(tenant.getTenantName());
    List<String> instancesInClusterWithTag = HelixHelper.getInstancesWithTag(_helixZkManager, brokerTenantTag);
    if (instancesInClusterWithTag.size() > tenant.getNumberOfInstances()) {
      return scaleDownBroker(tenant, brokerTenantTag, instancesInClusterWithTag);
    }
    if (instancesInClusterWithTag.size() < tenant.getNumberOfInstances()) {
      return scaleUpBroker(tenant, brokerTenantTag, instancesInClusterWithTag);
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  private PinotResourceManagerResponse scaleUpBroker(Tenant tenant, String brokerTenantTag,
      List<String> instancesInClusterWithTag) {
    List<String> unTaggedInstanceList = getOnlineUnTaggedBrokerInstanceList();
    int numberOfInstancesToAdd = tenant.getNumberOfInstances() - instancesInClusterWithTag.size();
    if (unTaggedInstanceList.size() < numberOfInstancesToAdd) {
      String message = "Failed to allocate broker instances to Tag : " + tenant.getTenantName()
          + ", Current number of untagged broker instances : " + unTaggedInstanceList.size()
          + ", Current number of tagged broker instances : " + instancesInClusterWithTag.size()
          + ", Request asked number is : " + tenant.getNumberOfInstances();
      LOGGER.error(message);
      return PinotResourceManagerResponse.failure(message);
    }
    for (int i = 0; i < numberOfInstancesToAdd; i++) {
      String instanceName = unTaggedInstanceList.get(i);
      retagInstance(instanceName, Helix.UNTAGGED_BROKER_INSTANCE, brokerTenantTag);
      // Update idealState by adding new instance to table mapping.
      addInstanceToBrokerIdealState(brokerTenantTag, instanceName);
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  public PinotResourceManagerResponse rebuildBrokerResourceFromHelixTags(String tableNameWithType)
      throws Exception {
    Set<String> brokerInstances;
    try {
      TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
      if (tableConfig != null) {
        brokerInstances = getAllInstancesForBrokerTenant(tableConfig.getTenantConfig().getBroker());
      } else {
        LogicalTableConfig logicalTableConfig =
            ZKMetadataProvider.getLogicalTableConfig(_propertyStore, tableNameWithType);
        Preconditions.checkNotNull(logicalTableConfig, "No table config or logical table config found for %s",
            tableNameWithType);
        brokerInstances = getAllInstancesForBrokerTenant(logicalTableConfig.getBrokerTenant());
      }
    } catch (Exception e) {
      LOGGER.warn("Caught exception while getting config for table {}", tableNameWithType, e);
      throw new InvalidConfigException(
          "Failed to fetch broker config for table " + tableNameWithType + " due to exception: " + e.getMessage());
    }
    return rebuildBrokerResource(tableNameWithType, brokerInstances);
  }

  public PinotResourceManagerResponse rebuildBrokerResource(String tableNameWithType, Set<String> brokerInstances) {
    IdealState brokerIdealState = HelixHelper.getBrokerIdealStates(_helixAdmin, _helixClusterName);
    Set<String> brokerInstancesInIdealState = brokerIdealState.getInstanceSet(tableNameWithType);
    if (brokerInstancesInIdealState.equals(brokerInstances)) {
      return PinotResourceManagerResponse.success(
          "Broker resource is not rebuilt because ideal state is the same for table: " + tableNameWithType);
    }

    // Update ideal state with the new broker instances
    try {
      HelixHelper.updateIdealState(getHelixZkManager(), Helix.BROKER_RESOURCE_INSTANCE, idealState -> {
        assert idealState != null;
        Map<String, String> instanceStateMap = idealState.getInstanceStateMap(tableNameWithType);
        if (instanceStateMap != null) {
          instanceStateMap.clear();
        }
        for (String brokerInstance : brokerInstances) {
          idealState.setPartitionState(tableNameWithType, brokerInstance, BrokerResourceStateModel.ONLINE);
        }
        return idealState;
      }, DEFAULT_RETRY_POLICY);

      LOGGER.info("Successfully rebuilt brokerResource for table: {}", tableNameWithType);
      return PinotResourceManagerResponse.success("Rebuilt brokerResource for table: " + tableNameWithType);
    } catch (Exception e) {
      LOGGER.error("Caught exception while rebuilding broker resource for table: {}", tableNameWithType, e);
      throw e;
    }
  }

  private void addInstanceToBrokerIdealState(String brokerTenantTag, String instanceName) {
    // Use atomic read-modify-write so updates (including for logical tables) are persisted and not lost to races.
    HelixHelper.updateIdealState(getHelixZkManager(), Helix.BROKER_RESOURCE_INSTANCE, idealState -> {
      Preconditions.checkNotNull(idealState, "Broker ideal state must not be null");
      for (String partitionName : idealState.getPartitionSet()) {
        String brokerTag = resolveBrokerTagForTable(partitionName);
        if (brokerTag.equals(brokerTenantTag)) {
          idealState.setPartitionState(partitionName, instanceName, BrokerResourceStateModel.ONLINE);
        }
      }
      return idealState;
    }, DEFAULT_RETRY_POLICY);
  }

  /// Resolves the broker tag for a table in the broker resource. Tries physical table config first,
  /// then logical table config.
  ///
  /// @param tableName table name in broker ideal state (physical table name with type or logical table name)
  /// @return broker tag for the table, or throw exception if the table name cannot be resolved
  private String resolveBrokerTagForTable(String tableName) {
    TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableName);
    if (tableConfig != null) {
      return TagNameUtils.extractBrokerTag(tableConfig.getTenantConfig());
    }
    LogicalTableConfig logicalTableConfig = ZKMetadataProvider.getLogicalTableConfig(_propertyStore, tableName);
    if (logicalTableConfig != null) {
      return TagNameUtils.getBrokerTagForTenant(logicalTableConfig.getBrokerTenant());
    }
    throw new InvalidTableConfigException("Failed to resolve broker tag for table " + tableName
        + " because no table config or logical table config found");
  }

  private PinotResourceManagerResponse scaleDownBroker(Tenant tenant, String brokerTenantTag,
      List<String> instancesInClusterWithTag) {
    int numberBrokersToUntag = instancesInClusterWithTag.size() - tenant.getNumberOfInstances();
    for (int i = 0; i < numberBrokersToUntag; i++) {
      retagInstance(instancesInClusterWithTag.get(i), brokerTenantTag, Helix.UNTAGGED_BROKER_INSTANCE);
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  private void retagInstance(String instanceName, String oldTag, String newTag) {
    PropertyKey instanceConfigKey = _keyBuilder.instanceConfig(instanceName);
    InstanceConfig instanceConfig = _helixDataAccessor.getProperty(instanceConfigKey);
    if (instanceConfig == null) {
      throw new NotFoundException("Failed to find instance config for instance: " + instanceName);
    }
    instanceConfig.removeTag(oldTag);
    instanceConfig.addTag(newTag);
    if (!_helixDataAccessor.setProperty(instanceConfigKey, instanceConfig)) {
      throw new RuntimeException("Failed to set instance config for instance: " + instanceName);
    }
  }

  public PinotResourceManagerResponse updateServerTenant(Tenant serverTenant) {
    String realtimeServerTag = TagNameUtils.getRealtimeTagForTenant(serverTenant.getTenantName());
    List<String> taggedRealtimeServers = HelixHelper.getInstancesWithTag(_helixZkManager, realtimeServerTag);
    String offlineServerTag = TagNameUtils.getOfflineTagForTenant(serverTenant.getTenantName());
    List<String> taggedOfflineServers = HelixHelper.getInstancesWithTag(_helixZkManager, offlineServerTag);
    Set<String> allServingServers = new HashSet<>();
    allServingServers.addAll(taggedOfflineServers);
    allServingServers.addAll(taggedRealtimeServers);
    boolean isCurrentTenantColocated =
        (allServingServers.size() < taggedOfflineServers.size() + taggedRealtimeServers.size());
    if (isCurrentTenantColocated != serverTenant.isCoLocated()) {
      String message = "Not support different colocated type request for update request: " + serverTenant;
      LOGGER.error(message);
      return PinotResourceManagerResponse.failure(message);
    }
    if (serverTenant.getNumberOfInstances() < allServingServers.size()
        || serverTenant.getOfflineInstances() < taggedOfflineServers.size()
        || serverTenant.getRealtimeInstances() < taggedRealtimeServers.size()) {
      return scaleDownServer(serverTenant, taggedRealtimeServers, taggedOfflineServers, allServingServers);
    }
    return scaleUpServerTenant(serverTenant, realtimeServerTag, taggedRealtimeServers, offlineServerTag,
        taggedOfflineServers, allServingServers);
  }

  private PinotResourceManagerResponse scaleUpServerTenant(Tenant serverTenant, String realtimeServerTag,
      List<String> taggedRealtimeServers, String offlineServerTag, List<String> taggedOfflineServers,
      Set<String> allServingServers) {
    int incInstances = serverTenant.getNumberOfInstances() - allServingServers.size();
    List<String> unTaggedInstanceList = getOnlineUnTaggedServerInstanceList();
    if (unTaggedInstanceList.size() < incInstances) {
      String message = "Failed to allocate hardware resources with tenant info: " + serverTenant
          + ", Current number of untagged instances : " + unTaggedInstanceList.size()
          + ", Current number of serving instances : " + allServingServers.size()
          + ", Current number of tagged offline server instances : " + taggedOfflineServers.size()
          + ", Current number of tagged realtime server instances : " + taggedRealtimeServers.size();
      LOGGER.error(message);
      return PinotResourceManagerResponse.failure(message);
    }
    if (serverTenant.isCoLocated()) {
      return updateColocatedServerTenant(serverTenant, realtimeServerTag, taggedRealtimeServers, offlineServerTag,
          taggedOfflineServers, incInstances, unTaggedInstanceList);
    } else {
      return updateIndependentServerTenant(serverTenant, realtimeServerTag, taggedRealtimeServers, offlineServerTag,
          taggedOfflineServers, unTaggedInstanceList);
    }
  }

  private PinotResourceManagerResponse updateIndependentServerTenant(Tenant serverTenant, String realtimeServerTag,
      List<String> taggedRealtimeServers, String offlineServerTag, List<String> taggedOfflineServers,
      List<String> unTaggedInstanceList) {
    int incOffline = serverTenant.getOfflineInstances() - taggedOfflineServers.size();
    int incRealtime = serverTenant.getRealtimeInstances() - taggedRealtimeServers.size();
    for (int i = 0; i < incOffline; i++) {
      retagInstance(unTaggedInstanceList.get(i), Helix.UNTAGGED_SERVER_INSTANCE, offlineServerTag);
    }
    for (int i = incOffline; i < incOffline + incRealtime; i++) {
      String instanceName = unTaggedInstanceList.get(i);
      retagInstance(instanceName, Helix.UNTAGGED_SERVER_INSTANCE, realtimeServerTag);
      // TODO: update idealStates & instanceZkMetadata
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  private PinotResourceManagerResponse updateColocatedServerTenant(Tenant serverTenant, String realtimeServerTag,
      List<String> taggedRealtimeServers, String offlineServerTag, List<String> taggedOfflineServers, int incInstances,
      List<String> unTaggedInstanceList) {
    int incOffline = serverTenant.getOfflineInstances() - taggedOfflineServers.size();
    int incRealtime = serverTenant.getRealtimeInstances() - taggedRealtimeServers.size();
    taggedRealtimeServers.removeAll(taggedOfflineServers);
    taggedOfflineServers.removeAll(taggedRealtimeServers);
    for (int i = 0; i < incOffline; i++) {
      if (i < incInstances) {
        retagInstance(unTaggedInstanceList.get(i), Helix.UNTAGGED_SERVER_INSTANCE, offlineServerTag);
      } else {
        _helixAdmin.addInstanceTag(_helixClusterName, taggedRealtimeServers.get(i - incInstances), offlineServerTag);
      }
    }
    for (int i = incOffline; i < incOffline + incRealtime; i++) {
      if (i < incInstances) {
        retagInstance(unTaggedInstanceList.get(i), Helix.UNTAGGED_SERVER_INSTANCE, realtimeServerTag);
        // TODO: update idealStates & instanceZkMetadata
      } else {
        _helixAdmin.addInstanceTag(_helixClusterName, taggedOfflineServers.get(i - Math.max(incInstances, incOffline)),
            realtimeServerTag);
        // TODO: update idealStates & instanceZkMetadata
      }
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  private PinotResourceManagerResponse scaleDownServer(Tenant serverTenant, List<String> taggedRealtimeServers,
      List<String> taggedOfflineServers, Set<String> allServingServers) {
    String message = "Not support to size down the current server cluster with tenant info: " + serverTenant
        + ", Current number of serving instances : " + allServingServers.size()
        + ", Current number of tagged offline server instances : " + taggedOfflineServers.size()
        + ", Current number of tagged realtime server instances : " + taggedRealtimeServers.size();
    LOGGER.error(message);
    return PinotResourceManagerResponse.failure(message);
  }

  public boolean isBrokerTenantDeletable(String tenantName) {
    String brokerTag = TagNameUtils.getBrokerTagForTenant(tenantName);
    Set<String> taggedInstances = new HashSet<>(HelixHelper.getInstancesWithTag(_helixZkManager, brokerTag));
    String brokerName = Helix.BROKER_RESOURCE_INSTANCE;
    IdealState brokerIdealState = _helixAdmin.getResourceIdealState(_helixClusterName, brokerName);
    if (brokerIdealState == null) {
      return true;
    }
    for (String partition : brokerIdealState.getPartitionSet()) {
      for (String instance : brokerIdealState.getInstanceSet(partition)) {
        if (taggedInstances.contains(instance)) {
          return false;
        }
      }
    }
    return true;
  }

  public boolean isServerTenantDeletable(String tenantName) {
    Set<String> taggedInstances = new HashSet<>(
        HelixHelper.getInstancesWithTag(_helixZkManager, TagNameUtils.getOfflineTagForTenant(tenantName)));
    taggedInstances.addAll(
        HelixHelper.getInstancesWithTag(_helixZkManager, TagNameUtils.getRealtimeTagForTenant(tenantName)));
    for (String resourceName : getAllResources()) {
      if (!TableNameBuilder.isTableResource(resourceName)) {
        continue;
      }
      IdealState tableIdealState = _helixAdmin.getResourceIdealState(_helixClusterName, resourceName);
      if (tableIdealState == null) {
        continue;
      }
      for (String partition : tableIdealState.getPartitionSet()) {
        for (String instance : tableIdealState.getInstanceSet(partition)) {
          if (taggedInstances.contains(instance)) {
            return false;
          }
        }
      }
      // The instances of the partition assignment are in use although they might host no segment
      if (CollectionUtils.containsAny(taggedInstances, PartitionAssignmentUtils.getAllInstances(tableIdealState))) {
        return false;
      }
    }
    return true;
  }

  public Set<String> getAllBrokerTenantNames() {
    Set<String> tenantSet = new HashSet<>();
    List<InstanceConfig> instanceConfigs = getAllHelixInstanceConfigs();
    for (InstanceConfig instanceConfig : instanceConfigs) {
      for (String tag : instanceConfig.getTags()) {
        if (TagNameUtils.isBrokerTag(tag)) {
          tenantSet.add(TagNameUtils.getTenantFromTag(tag));
        }
      }
    }
    return tenantSet;
  }

  public Set<String> getAllServerTenantNames() {
    Set<String> tenantSet = new HashSet<>();
    List<InstanceConfig> instanceConfigs = getAllHelixInstanceConfigs();
    for (InstanceConfig instanceConfig : instanceConfigs) {
      for (String tag : instanceConfig.getTags()) {
        if (TagNameUtils.isServerTag(tag)) {
          tenantSet.add(TagNameUtils.getTenantFromTag(tag));
        }
      }
    }
    return tenantSet;
  }

  public List<String> getTagsForInstance(String instanceName) {
    InstanceConfig config = _helixDataAccessor.getProperty(_keyBuilder.instanceConfig(instanceName));
    return config.getTags();
  }

  public PinotResourceManagerResponse createServerTenant(Tenant serverTenant) {
    int numInstances = serverTenant.getNumberOfInstances();
    int numOfflineInstances = serverTenant.getOfflineInstances();
    int numRealtimeInstances = serverTenant.getRealtimeInstances();
    if (numInstances < numOfflineInstances || numInstances < numRealtimeInstances) {
      throw new BadRequestException(
          "Cannot request more offline instances: " + numOfflineInstances + " or realtime instances: "
              + numRealtimeInstances + " than total instances: " + numInstances);
    }
    // TODO: Consider throwing BadRequestException
    List<String> untaggedInstances = getOnlineUnTaggedServerInstanceList();
    if (untaggedInstances.size() < numInstances) {
      String message = "Failed to allocate server instances to Tag : " + serverTenant.getTenantName()
          + ", Current number of untagged server instances : " + untaggedInstances.size()
          + ", Request asked number is : " + serverTenant.getNumberOfInstances();
      LOGGER.error(message);
      return PinotResourceManagerResponse.failure(message);
    }
    int index = 0;
    if (numOfflineInstances > 0) {
      String offlineServerTag = TagNameUtils.getOfflineTagForTenant(serverTenant.getTenantName());
      for (int i = 0; i < numOfflineInstances; i++) {
        retagInstance(untaggedInstances.get(index), Helix.UNTAGGED_SERVER_INSTANCE, offlineServerTag);
        index = (index + 1) % numInstances;
      }
    }
    if (numRealtimeInstances > 0) {
      String realtimeServerTag = TagNameUtils.getRealtimeTagForTenant(serverTenant.getTenantName());
      for (int i = 0; i < numRealtimeInstances; i++) {
        retagInstance(untaggedInstances.get(index), Helix.UNTAGGED_SERVER_INSTANCE, realtimeServerTag);
        index = (index + 1) % numInstances;
      }
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  public PinotResourceManagerResponse createBrokerTenant(Tenant brokerTenant) {
    List<String> unTaggedInstanceList = getOnlineUnTaggedBrokerInstanceList();
    int numberOfInstances = brokerTenant.getNumberOfInstances();
    if (unTaggedInstanceList.size() < numberOfInstances) {
      String message = "Failed to allocate broker instances to Tag : " + brokerTenant.getTenantName()
          + ", Current number of untagged broker instances : " + unTaggedInstanceList.size()
          + ", Request asked number is : " + brokerTenant.getNumberOfInstances();
      LOGGER.error(message);
      return PinotResourceManagerResponse.failure(message);
    }
    String brokerTag = TagNameUtils.getBrokerTagForTenant(brokerTenant.getTenantName());
    for (int i = 0; i < brokerTenant.getNumberOfInstances(); i++) {
      retagInstance(unTaggedInstanceList.get(i), Helix.UNTAGGED_BROKER_INSTANCE, brokerTag);
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  public PinotResourceManagerResponse deleteOfflineServerTenantFor(String tenantName) {
    String offlineTenantTag = TagNameUtils.getOfflineTagForTenant(tenantName);
    List<String> instancesInClusterWithTag = HelixHelper.getInstancesWithTag(_helixZkManager, offlineTenantTag);
    for (String instanceName : instancesInClusterWithTag) {
      _helixAdmin.removeInstanceTag(_helixClusterName, instanceName, offlineTenantTag);
      if (getTagsForInstance(instanceName).isEmpty()) {
        _helixAdmin.addInstanceTag(_helixClusterName, instanceName, Helix.UNTAGGED_SERVER_INSTANCE);
      }
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  public PinotResourceManagerResponse deleteRealtimeServerTenantFor(String tenantName) {
    String realtimeTenantTag = TagNameUtils.getRealtimeTagForTenant(tenantName);
    List<String> instancesInClusterWithTag = HelixHelper.getInstancesWithTag(_helixZkManager, realtimeTenantTag);
    for (String instanceName : instancesInClusterWithTag) {
      _helixAdmin.removeInstanceTag(_helixClusterName, instanceName, realtimeTenantTag);
      if (getTagsForInstance(instanceName).isEmpty()) {
        _helixAdmin.addInstanceTag(_helixClusterName, instanceName, Helix.UNTAGGED_SERVER_INSTANCE);
      }
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  public PinotResourceManagerResponse deleteBrokerTenantFor(String tenantName) {
    String brokerTag = TagNameUtils.getBrokerTagForTenant(tenantName);
    List<String> instancesInClusterWithTag = HelixHelper.getInstancesWithTag(_helixZkManager, brokerTag);
    for (String instance : instancesInClusterWithTag) {
      retagInstance(instance, brokerTag, Helix.UNTAGGED_BROKER_INSTANCE);
    }
    return PinotResourceManagerResponse.SUCCESS;
  }

  /// TODO: refactor code to use this method over [#getAllInstancesForServerTenant(String)] if applicable to reuse
  /// instance configs in order to reduce ZK accesses
  public Set<String> getAllInstancesForServerTenant(List<InstanceConfig> instanceConfigs, String tenantName) {
    return HelixHelper.getServerInstancesForTenant(instanceConfigs, tenantName);
  }

  public Set<String> getAllInstancesForServerTenant(String tenantName) {
    return getAllInstancesForServerTenant(HelixHelper.getInstanceConfigs(_helixZkManager), tenantName);
  }

  public Set<String> getAllInstancesForServerTenantWithType(List<InstanceConfig> instanceConfigs, String tenantName,
      TableType tableType) {
    return HelixHelper.getServerInstancesForTenantWithType(instanceConfigs, tenantName, tableType);
  }

  /// TODO: refactor code to use this method over [#getAllInstancesForBrokerTenant(String)] if applicable to reuse
  /// instance configs in order to reduce ZK accesses
  public Set<String> getAllInstancesForBrokerTenant(List<InstanceConfig> instanceConfigs, String tenantName) {
    return HelixHelper.getBrokerInstancesForTenant(instanceConfigs, tenantName);
  }

  public Set<String> getAllInstancesForBrokerTenant(String tenantName) {
    return getAllInstancesForBrokerTenant(HelixHelper.getInstanceConfigs(_helixZkManager), tenantName);
  }

  public Set<InstanceConfig> getAllInstancesConfigsForBrokerTenant(String tenantName) {
    return HelixHelper.getBrokerInstanceConfigsForTenant(HelixHelper.getInstanceConfigs(_helixZkManager), tenantName);
  }

  /*
   * Database APIs
   */

  public List<String> getDatabaseNames() {
    Set<String> databaseNames = new HashSet<>();
    for (String resourceName : getAllResources()) {
      if (TableNameBuilder.isTableResource(resourceName)) {
        String[] split = StringUtils.split(resourceName, '.');
        databaseNames.add(split.length == 2 ? split[0] : CommonConstants.DEFAULT_DATABASE);
      }
    }
    return new ArrayList<>(databaseNames);
  }

  /*
   * API 2.0
   */

  /*
   * Schema APIs
   */

  /// Schema and generation used by a single validation and write. Only version -1 means absent.
  public record SchemaSnapshot(@Nullable Schema schema, int version, int generation) {
  }

  public SchemaSnapshot getSchemaForUpdate(String schemaName) {
    String path = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    promoteFallbackRecord(path);
    int generation = getConfigMigrationGeneration(schemaName);
    Stat stat = new Stat();
    ZNRecord record = _propertyStore.get(path, stat, AccessOption.PERSISTENT);
    if (record == null) {
      return new SchemaSnapshot(null, -1, generation);
    }
    try {
      return new SchemaSnapshot(SchemaSerDeUtils.fromZNRecord(record), stat.getVersion(), generation);
    } catch (IOException | RuntimeException e) {
      // Preserve the version for an explicit repair without logging the stored payload.
      return new SchemaSnapshot(null, stat.getVersion(), generation);
    }
  }

  public void addSchema(Schema schema, boolean override, boolean force)
      throws SchemaAlreadyExistsException, SchemaBackwardIncompatibleException {
    addSchema(schema, override, force, getSchemaForUpdate(schema.getSchemaName()));
  }

  public void addSchema(Schema schema, boolean override, boolean force, SchemaSnapshot snapshot)
      throws SchemaAlreadyExistsException, SchemaBackwardIncompatibleException {
    String schemaName = schema.getSchemaName();
    if (snapshot.version() >= 0 && !override) {
      throw new SchemaAlreadyExistsException("Schema: " + schemaName + " already exists");
    }
    try {
      persistSchemaUpdate(schema, snapshot, force);
    } catch (ConcurrentModificationException e) {
      if (!override && e.getCause() instanceof KeeperException.NodeExistsException
          && ZKMetadataProvider.isSchemaExists(_propertyStore, schemaName)) {
        throw new SchemaAlreadyExistsException("Schema: " + schemaName + " already exists");
      }
      throw e;
    }
    if (snapshot.version() >= 0) {
      refreshTablesUsingSchema(schemaName);
    }
  }

  public void updateSegmentsZKTimeInterval(String tableNameWithType, DateTimeFieldSpec timeColumnFieldSpec) {
    LOGGER.info("Updating segment time interval in ZK metadata for table: {}", tableNameWithType);

    List<SegmentZKMetadata> segmentZKMetadataList = getSegmentsZKMetadata(tableNameWithType);
    for (SegmentZKMetadata segmentZKMetadata : segmentZKMetadataList) {
      int version = segmentZKMetadata.toZNRecord().getVersion();
      updateZkTimeInterval(segmentZKMetadata, timeColumnFieldSpec);
      updateZkMetadata(tableNameWithType, segmentZKMetadata, version);
    }
  }

  public void updateSchema(Schema schema, boolean reload, boolean forceTableSchemaUpdate)
      throws SchemaNotFoundException, SchemaBackwardIncompatibleException, TableNotFoundException {
    updateSchema(schema, reload, forceTableSchemaUpdate, getSchemaForUpdate(schema.getSchemaName()));
  }

  public void updateSchema(Schema schema, boolean reload, boolean forceTableSchemaUpdate, SchemaSnapshot snapshot)
      throws SchemaNotFoundException, SchemaBackwardIncompatibleException, TableNotFoundException {
    String schemaName = schema.getSchemaName();
    if (snapshot.schema() == null) {
      throw new SchemaNotFoundException("Schema: " + schemaName + " does not exist");
    }
    persistSchemaUpdate(schema, snapshot, forceTableSchemaUpdate);
    refreshSchema(schemaName, reload);
  }

  private void refreshSchema(String schemaName, boolean reload)
      throws TableNotFoundException {
    if (reload) {
      reloadTablesUsingSchema(schemaName);
    } else {
      refreshTablesUsingSchema(schemaName);
    }
  }

  /// Updates an existing schema with optimistic concurrency and refreshes its servers only after a successful write.
  /// Returns false for an unchanged schema, a stale version, a deleted schema, or a rejected persistence operation.
  public boolean updateSchema(Schema schema, int expectedVersion, int expectedGeneration)
      throws SchemaBackwardIncompatibleException, KeeperException {
    Schema oldSchema = getSchemaForVersionedUpdate(schema.getSchemaName(), expectedVersion);
    if (oldSchema == null) {
      return false;
    }
    schema.validate();
    if (!prepareSchemaUpdate(schema, oldSchema, false)) {
      return false;
    }
    try {
      versionedConfigWrite(schema.getSchemaName(), expectedGeneration, false)
          .set(ZKMetadataProvider.constructPropertyStorePathForSchema(schema.getSchemaName()),
              SchemaSerDeUtils.toZNRecord(schema), expectedVersion).execute();
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException
        | KeeperException.NodeExistsException e) {
      return false;
    }
    refreshTablesUsingSchema(schema.getSchemaName());
    return true;
  }

  /// Finds every stored physical table sharing a schema, including configs that cannot currently be read or decorated.
  /// Migration must validate all of these records before removing shared schema transforms.
  public List<String> getTableNamesForSchemaMigration(String schemaName)
      throws TableNotFoundException {
    List<String> tableNames = new ArrayList<>(2);
    for (TableType tableType : List.of(TableType.OFFLINE, TableType.REALTIME)) {
      String tableName = TableNameBuilder.forType(tableType).tableNameWithType(schemaName);
      if (ZKMetadataProvider.isTableConfigExists(_propertyStore, tableName)) {
        tableNames.add(tableName);
      }
    }
    if (tableNames.isEmpty()) {
      throw new TableNotFoundException("Table '" + schemaName + "' not found.");
    }
    return tableNames;
  }

  /// Atomically updates affected table configs before removing their shared schema's legacy transforms.
  /// Every table version is checked, including tables whose existing overrides require no config change.
  /// Stale/deleted records leave all definitions unchanged, and refreshes are sent only after the transaction succeeds.
  public boolean updateSchemaAndTableConfigs(Schema schema, int expectedSchemaVersion,
      Map<String, Pair<TableConfig, Integer>> tableConfigs, int expectedGeneration)
      throws SchemaBackwardIncompatibleException, TableConfigBackwardIncompatibleException, TableNotFoundException,
      IOException, KeeperException {
    Schema oldSchema = getSchemaForVersionedUpdate(schema.getSchemaName(), expectedSchemaVersion);
    if (oldSchema == null || !prepareSchemaUpdate(schema, oldSchema, false)) {
      return false;
    }
    ZkMultiWriteBuilder transaction = versionedConfigWrite(schema.getSchemaName(), expectedGeneration, false);
    List<TableConfig> effectiveConfigs = new ArrayList<>(tableConfigs.size());
    List<String> changedTables = new ArrayList<>(tableConfigs.size());
    for (Map.Entry<String, Pair<TableConfig, Integer>> entry : tableConfigs.entrySet()) {
      String tableName = entry.getKey();
      TableConfig rawConfig = entry.getValue().getLeft();
      int expectedVersion = entry.getValue().getRight();
      Preconditions.checkArgument(expectedVersion >= 0 && tableName.equals(rawConfig.getTableName())
              && schema.getSchemaName().equals(TableNameBuilder.extractRawTableName(tableName)),
          "Expected a versioned physical table using schema: %s", schema.getSchemaName());
      Pair<TableConfig, Integer> original =
          ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName, false, false);
      if (original == null || original.getRight() != expectedVersion) {
        return false;
      }
      TableConfig effective = TableConfigDecoratorRegistry.applyDecorator(
          ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(rawConfig));
      TableConfig existingEffective = TableConfigDecoratorRegistry.applyDecorator(
          ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(original.getLeft()));
      TableConfigUtils.validate(effective, schema, null, existingEffective);
      TableConfigValidatorRegistry.validate(effective, schema);
      validateExistingTableConfig(rawConfig, effective, expectedVersion, false, true);
      effectiveConfigs.add(effective);
      String path = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName);
      transaction.check(path, expectedVersion);
      if (!JsonUtils.objectToJsonNode(rawConfig).equals(JsonUtils.objectToJsonNode(original.getLeft()))) {
        transaction.set(path, TableConfigSerDeUtils.toZNRecord(rawConfig), expectedVersion);
        changedTables.add(tableName);
      }
    }
    SchemaUtils.validate(schema, effectiveConfigs, false, oldSchema);
    if (!new HashSet<>(getTableNamesForSchemaMigration(schema.getSchemaName())).equals(tableConfigs.keySet())) {
      return false;
    }
    transaction.set(ZKMetadataProvider.constructPropertyStorePathForSchema(schema.getSchemaName()),
        SchemaSerDeUtils.toZNRecord(schema), expectedSchemaVersion);
    try {
      transaction.execute();
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException
        | KeeperException.NodeExistsException e) {
      return false;
    }
    for (String tableName : changedTables) {
      sendTableConfigRefreshMessage(tableName);
    }
    refreshTablesUsingSchema(schema.getSchemaName());
    return true;
  }

  @Nullable
  private Schema getSchemaForVersionedUpdate(String schemaName, int expectedVersion) {
    Preconditions.checkArgument(expectedVersion >= 0, "Expected schema version must be nonnegative");
    Pair<Schema, Integer> schemaAndVersion =
        ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    if (schemaAndVersion == null || schemaAndVersion.getRight() != expectedVersion) {
      return null;
    }
    Stat stat = new Stat();
    ZNRecord stored = _propertyStore.get(ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName),
        stat, AccessOption.PERSISTENT);
    if (stored == null || stat.getVersion() != expectedVersion
        || !preservesStoredRecord(stored, SchemaSerDeUtils.toZNRecord(schemaAndVersion.getLeft()))) {
      return null;
    }
    return schemaAndVersion.getLeft();
  }

  /// Reloads all segments of the tables using the given schema. Logical table schemas are skipped because no
  /// segments are backed by them.
  private void reloadTablesUsingSchema(String schemaName)
      throws TableNotFoundException {
    if (ZKMetadataProvider.isLogicalTableExists(_propertyStore, schemaName)) {
      LOGGER.info("Logical table schema: {} updated, no need to reload segments", schemaName);
      return;
    }
    LOGGER.info("Reloading tables with name: {}", schemaName);
    for (String tableNameWithType : getExistingTableNamesWithType(schemaName, null)) {
      reloadAllSegments(tableNameWithType, false, null);
    }
  }

  /// Sends the table config and schema refresh message to the servers hosting the tables using the given schema.
  /// Servers reuse their cached schema for ordinary segment loads and only refresh it on this message, an explicit
  /// reload or a table config update, so every schema update has to send it or newly loaded segments keep being
  /// processed against the previous schema. Logical table schemas are skipped because no segments are backed by them.
  private void refreshTablesUsingSchema(String schemaName) {
    if (ZKMetadataProvider.isLogicalTableExists(_propertyStore, schemaName)) {
      LOGGER.info("Logical table schema: {} updated, no need to send schema refresh messages", schemaName);
      return;
    }
    LOGGER.info("Refreshing schema for tables with name: {}", schemaName);
    try {
      for (String tableNameWithType : getExistingTableNamesWithType(schemaName, null)) {
        sendTableConfigSchemaRefreshMessage(tableNameWithType);
      }
    } catch (TableNotFoundException e) {
      // A schema can exist before any table uses it
      LOGGER.warn("No tables found for schema (refresh only): {}", schemaName, e);
    }
  }

  /// Even a no-op must check the snapshot before acknowledging the validated schema.
  private void persistSchemaUpdate(Schema schema, SchemaSnapshot snapshot, boolean force)
      throws SchemaBackwardIncompatibleException {
    String name = schema.getSchemaName();
    String path = ZKMetadataProvider.constructPropertyStorePathForSchema(name);
    ZkMultiWriteBuilder transaction = versionedConfigWrite(name, snapshot.generation(), false);
    if (snapshot.version() == -1) {
      String parent = path.substring(0, path.lastIndexOf('/'));
      _propertyStore.create(parent, new ZNRecord(parent.substring(parent.lastIndexOf('/') + 1)),
          AccessOption.PERSISTENT);
      transaction.create(path, SchemaSerDeUtils.toZNRecord(schema));
    } else if (snapshot.schema() == null && !force) {
      throw new SchemaBackwardIncompatibleException("Cannot validate against unreadable schema: " + name
          + ". Use an explicit forced override to repair it");
    } else if (snapshot.schema() == null || prepareSchemaUpdate(schema, snapshot.schema(), force)) {
      transaction.set(path, SchemaSerDeUtils.toZNRecord(schema), snapshot.version());
    } else {
      transaction.check(path, snapshot.version());
    }
    try {
      transaction.execute();
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException
        | KeeperException.NodeExistsException e) {
      throw new ConcurrentModificationException("Schema changed during validation: " + name, e);
    } catch (KeeperException e) {
      throw new IllegalStateException("Failed to store schema: " + name, e);
    }
  }

  /// Applies compatibility-preserving normalization and validates an update without writing it.
  ///
  /// @return true when the schema differs from the stored schema and must be written
  private boolean prepareSchemaUpdate(Schema schema, Schema oldSchema, boolean forceTableSchemaUpdate)
      throws SchemaBackwardIncompatibleException {
    String schemaName = schema.getSchemaName();
    schema.updateBooleanFieldsIfNeeded(oldSchema);
    if (schema.equals(oldSchema)) {
      LOGGER.info("New schema: {} is the same as the existing schema, not updating it", schemaName);
      return false;
    }

    // Query names that stop resolving, or resolve to another column, break queries as dropping a column does
    List<String> changedQueryNames =
        ColumnNameResolver.getChangedQueryNames(oldSchema, schema, getTableCache().isIgnoreCase());
    boolean isBackwardCompatible = schema.isBackwardCompatibleWith(oldSchema) && changedQueryNames.isEmpty();
    if (!isBackwardCompatible) {
      if (forceTableSchemaUpdate) {
        LOGGER.warn("Force updated schema: {} which is backward incompatible with the existing schema", oldSchema);
      } else {
        // Build detailed error message with incompatibility reasons
        StringBuilder errorMsg = new StringBuilder();
        errorMsg.append("New schema: ")
            .append(schemaName)
            .append(" is not backward-compatible with the existing schema.");
        errorMsg.append("\n\nIncompatibility Details:");

        // Check for primary key column changes
        // Allow adding primary keys if not present. Helps add upsert and dedup configs to existing tables.
        List<String> oldPrimaryKeys = oldSchema.getPrimaryKeyColumns();
        List<String> newPrimaryKeys = schema.getPrimaryKeyColumns();
        if (CollectionUtils.isNotEmpty(oldPrimaryKeys)) {
          if (!Objects.equals(oldPrimaryKeys, newPrimaryKeys)) {
            errorMsg.append("\n- Primary key columns changed (")
                .append(oldPrimaryKeys)
                .append(" -> ")
                .append(newPrimaryKeys)
                .append(")");
          }
        }

        // Check for missing columns
        Set<String> newSchemaColumns = schema.getColumnNames();
        List<String> missingColumns = new ArrayList<>();
        for (String oldColumn : oldSchema.getColumnNames()) {
          if (!newSchemaColumns.contains(oldColumn)) {
            missingColumns.add(oldColumn);
          }
        }

        if (!missingColumns.isEmpty()) {
          errorMsg.append("\n- Missing columns (present in old schema but not in new): ").append(missingColumns);
        }

        // Check for incompatible field specs
        List<String> incompatibleFields = new ArrayList<>();
        for (Map.Entry<String, FieldSpec> entry : oldSchema.getFieldSpecMap().entrySet()) {
          String columnName = entry.getKey();
          if (newSchemaColumns.contains(columnName)) {
            FieldSpec oldFieldSpec = entry.getValue();
            FieldSpec newFieldSpec = schema.getFieldSpecFor(columnName);
            if (!newFieldSpec.isBackwardCompatibleWith(oldFieldSpec)) {
              incompatibleFields.add(
                  String.format("%s (old: %s %s, new: %s %s)", columnName, oldFieldSpec.getFieldType(),
                      oldFieldSpec.getDataType(), newFieldSpec.getFieldType(), newFieldSpec.getDataType()));
            }
          }
        }

        if (!incompatibleFields.isEmpty()) {
          errorMsg.append("\n- Incompatible field specifications: ").append(incompatibleFields);
        }

        if (!changedQueryNames.isEmpty()) {
          errorMsg.append("\n- Query names that no longer resolve to the same column (column name mode: ")
              .append(oldSchema.getColumnNameMode()).append(" -> ").append(schema.getColumnNameMode()).append("): ")
              .append(changedQueryNames);
        }

        // Add suggestions
        errorMsg.append("\n\nSuggestions to fix:");
        errorMsg.append("\n1. Ensure all columns from the existing schema are retained in the new schema");
        errorMsg.append("\n2. Do not change the data type or field type of existing columns");
        errorMsg.append("\n3. Do not change primary key columns, and do not remove or move aliases used as query "
            + "names");
        errorMsg.append("\n4. New columns should be added as optional fields with default values");
        errorMsg.append("\n5. If you must make breaking changes, consider creating a new schema version or use "
            + "force=true (use with caution)");

        throw new SchemaBackwardIncompatibleException(errorMsg.toString());
      }
    }
    return true;
  }

  /// Deletes the given schema. Returns `true` when schema exists, `false` when schema does not exist.
  public boolean deleteSchema(String schemaName) {
    LOGGER.info("Deleting schema: {}", schemaName);
    String propertyStorePath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    if (!_propertyStore.exists(propertyStorePath, AccessOption.PERSISTENT)) {
      return false;
    }
    // Delete both copies when the schema was promoted from the legacy root. Advancing the generation in
    // the same transaction fences migration snapshots even if a subsequent create resets the schema version.
    promoteFallbackRecord(propertyStorePath);
    String currentRoot = PropertyPathBuilder.propertyStore(_helixClusterName);
    String fallbackPath = "/" + _helixClusterName + "/HELIX_PROPERTYSTORE" + propertyStorePath;
    ZkMultiWriteBuilder transaction = new ZkMultiWriteBuilder(getOrBuildMultiWriteZkClient(), "");
    if (_helixDataAccessor.getBaseDataAccessor().exists(fallbackPath, AccessOption.PERSISTENT)) {
      transaction.delete(fallbackPath);
    }
    String generationPath = prepareConfigMigrationGeneration(schemaName);
    try {
      transaction.set(currentRoot + generationPath, new ZNRecord(schemaName))
          .delete(currentRoot + propertyStorePath).execute();
    } catch (KeeperException.NoNodeException e) {
      return false;
    } catch (KeeperException e) {
      throw new IllegalStateException("Failed to delete schema: " + schemaName, e);
    }
    LOGGER.info("Deleted schema: {}", schemaName);
    return true;
  }

  @Nullable
  public Schema getSchema(String schemaName) {
    return ZKMetadataProvider.getSchema(_propertyStore, schemaName);
  }

  /// Get the schema and ZK version from one read.
  ///
  /// @return a pair of schema and current version, or null if the schema does not exist
  @Nullable
  public Pair<Schema, Integer> getSchemaWithVersion(String schemaName) {
    return ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
  }

  @Nullable
  public Schema getTableSchema(String tableName) {
    return ZKMetadataProvider.getTableSchema(_propertyStore, tableName);
  }

  /// Get all schema names in the cluster across all databases.
  /// @return List of schema names
  public List<String> getAllSchemaNames() {
    return _propertyStore.getChildNames(
        PinotHelixPropertyStoreZnRecordProvider.forSchema(_propertyStore).getRelativePath(), AccessOption.PERSISTENT);
  }

  /// Get all schema names in the cluster for default database.
  /// @return List of schema names
  public List<String> getSchemaNames() {
    return getSchemaNames(null);
  }

  /// Get all schema names in the cluster for a given database.
  /// @param databaseName Database name to filter schema names
  /// @return List of schema names
  public List<String> getSchemaNames(@Nullable String databaseName) {
    List<String> schemas = _propertyStore.getChildNames(
        PinotHelixPropertyStoreZnRecordProvider.forSchema(_propertyStore).getRelativePath(), AccessOption.PERSISTENT);
    if (schemas != null) {
      return schemas.stream()
          .filter(schemaName -> DatabaseUtils.isPartOfDatabase(schemaName, databaseName))
          .collect(Collectors.toList());
    }
    return List.of();
  }

  public void initUserACLConfig(ControllerConf controllerConf)
      throws IOException {
    if (CollectionUtils.isEmpty(ZKMetadataProvider.getAllUserName(_propertyStore))) {
      String initUsername = controllerConf.getInitAccessControlUsername();
      String initPassword = controllerConf.getInitAccessControlPassword();
      addUser(
          new UserConfig(initUsername, initPassword, ComponentType.CONTROLLER.name(), RoleType.ADMIN.name(), null, null,
              null));
      addUser(new UserConfig(initUsername, initPassword, ComponentType.BROKER.name(), RoleType.ADMIN.name(), null, null,
          null));
      addUser(new UserConfig(initUsername, initPassword, ComponentType.SERVER.name(), RoleType.ADMIN.name(), null, null,
          null));
    }
  }

  public void addUser(UserConfig userConfig)
      throws IOException {
    String usernamePrefix = userConfig.getUserName() + "_" + userConfig.getComponentType();
    boolean isExists = Optional.ofNullable(ZKMetadataProvider.getAllUserConfig(_propertyStore))
        .orElseGet(ArrayList::new)
        .contains(userConfig);
    if (isExists) {
      throw new UserAlreadyExistsException("User " + usernamePrefix + " already exists");
    }
    userConfig.setPassword(BcryptUtils.encrypt(userConfig.getPassword()));
    ZKMetadataProvider.setUserConfig(_propertyStore, usernamePrefix,
        AccessControlUserConfigUtils.toZNRecord(userConfig));
    LOGGER.info("Successfully add user:{}", usernamePrefix);
  }

  /// Creates database config and sends out a database config refresh message.
  /// @param databaseConfig database config to be created
  public void addDatabaseConfig(DatabaseConfig databaseConfig) {
    if (!ZKMetadataProvider.createDatabaseConfig(_propertyStore, databaseConfig)) {
      throw new RuntimeException("Failed to create database config for database: " + databaseConfig.getDatabaseName());
    }
    sendDatabaseConfigRefreshMessage(databaseConfig.getDatabaseName());
  }

  /// Updates application quota and sends out a refresh message.
  ///
  /// @param applicationName name of application to set quota for
  /// @param value           quota value to set
  public void updateApplicationQpsQuota(String applicationName, Double value) {
    if (!ZKMetadataProvider.setApplicationQpsQuota(_propertyStore, applicationName, value)) {
      throw new RuntimeException("Failed to create query quota for application: " + applicationName);
    }
    sendApplicationQpsQuotaRefreshMessage(applicationName);
  }

  /// Updates database config and sends out a database config refresh message.
  /// @param databaseConfig database config to be created
  public void updateDatabaseConfig(DatabaseConfig databaseConfig) {
    if (!ZKMetadataProvider.setDatabaseConfig(_propertyStore, databaseConfig)) {
      throw new RuntimeException(
          "Failed to update database config in Zookeeper for database: " + databaseConfig.getDatabaseName());
    }
    sendDatabaseConfigRefreshMessage(databaseConfig.getDatabaseName());
  }

  /// Performs validations of table config and adds the table to zookeeper
  /// @throws InvalidTableConfigException if validations fail
  /// @throws TableAlreadyExistsException if the table already exists
  public void addTable(TableConfig tableConfig)
      throws IOException {
    addTable(tableConfig, List.of());
  }

  /// Performs validations of table config and adds the table to zookeeper
  ///
  /// Call this api when you wanted to create a realtime table with consuming segments starting to ingest from
  /// designated offset and being assigned with a segment sequence number per partition. Otherwise, you should
  /// directly call the [#addTable(TableConfig)] which will further call this api with an empty list.
  /// @param tableConfig The config for the table to be created.
  /// @param streamMetadataList A list of [StreamMetadata], each containing partition group metadata with
  ///                           sequence numbers. This is used to start ingestion from a specific offset.
  /// @throws InvalidTableConfigException if validations fail
  /// @throws TableAlreadyExistsException if the table already exists
  public void addTable(TableConfig tableConfig, List<StreamMetadata> streamMetadataList)
      throws IOException {
    // Reject existing table conflicts before potentially promoting a legacy definition.
    checkTableCreationConflicts(tableConfig);
    prepareTableConfigUpdate(tableConfig.getTableName());
    String schemaName = TableNameBuilder.extractRawTableName(tableConfig.getTableName());
    int generation = getConfigMigrationGeneration(schemaName);
    Pair<Schema, Integer> schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    if (schemaAndVersion == null || schemaAndVersion.getLeft() == null) {
      throw new InvalidTableConfigException("No readable schema defined for table: " + tableConfig.getTableName());
    }
    addTable(tableConfig, streamMetadataList, schemaAndVersion.getRight(), generation);
  }

  /// Creates a table only while the schema used to validate its candidate remains current.
  /// After [#prepareTableConfigUpdate(String)], capture the generation first, then the schema version.
  public void addTable(TableConfig tableConfig, List<StreamMetadata> streamMetadataList, int expectedSchemaVersion,
      int expectedGeneration)
      throws IOException {
    Preconditions.checkArgument(expectedSchemaVersion >= 0, "Expected schema version must be nonnegative");
    validateTableAddition(tableConfig, streamMetadataList);
    createTableConfigWithSchemaVersion(tableConfig, expectedSchemaVersion, expectedGeneration);
    finishAddingTable(tableConfig, streamMetadataList);
  }

  /// Preflight grouped creation before writing its schema. Creation repeats these checks after the schema write.
  public void validateTableAddition(TableConfig tableConfig, List<StreamMetadata> streamMetadataList) {
    String tableNameWithType = tableConfig.getTableName();
    LOGGER.info("Adding table {}: Start", tableNameWithType);
    if (streamMetadataList != null && !streamMetadataList.isEmpty()) {
      LOGGER.info("Adding table {} with {} stream metadata entries", tableNameWithType, streamMetadataList.size());
    }

    checkTableCreationConflicts(tableConfig);
    TableType tableType = tableConfig.getTableType();

    LOGGER.info("Adding table {}: Validate table configs", tableNameWithType);
    validateTableTenantConfig(tableConfig);

    LOGGER.info("Adding table {}: Validate table task minion instance configs", tableNameWithType);
    validateTableTaskMinionInstanceTagConfig(tableConfig);

    LOGGER.info("Adding table {}: Successfully validated added table", tableNameWithType);

    Preconditions.checkState(tableType == TableType.OFFLINE || tableType == TableType.REALTIME,
        "Invalid table type: %s", tableType);
  }

  private void finishAddingTable(TableConfig tableConfig, List<StreamMetadata> streamMetadataList)
      throws IOException {
    String tableNameWithType = tableConfig.getTableName();
    TableType tableType = tableConfig.getTableType();
    IdealState idealState =
        PinotTableIdealStateBuilder.buildEmptyIdealStateFor(tableNameWithType, tableConfig.getReplication());
    try {
      // Read table config from ZK to ensure we get consistent view across all APIs (e.g. environment variables applied,
      // unknown fields dropped)
      tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
      Preconditions.checkState(tableConfig != null, "Failed to read table config for table: %s", tableNameWithType);

      // Assign instances
      assignInstances(tableConfig, true);
      LOGGER.info("Adding table {}: Assigned instances", tableNameWithType);

      if (tableType == TableType.OFFLINE) {
        // Add ideal state
        _helixAdmin.addResource(_helixClusterName, tableNameWithType, idealState);
        LOGGER.info("Adding table {}: Added ideal state for offline table", tableNameWithType);
      } else if (streamMetadataList == null || streamMetadataList.isEmpty()) {
        // Add ideal state with the first CONSUMING segment
        _pinotLLCRealtimeSegmentManager.setUpNewTable(tableConfig, idealState);
        LOGGER.info("Adding table {}: Added ideal state with first consuming segment", tableNameWithType);
      } else {
        // Add ideal state with consuming segments from designated stream metadata
        _pinotLLCRealtimeSegmentManager.setUpNewTable(tableConfig, idealState, streamMetadataList);
        LOGGER.info("Adding table {}: Added consuming segments ideal state given the designated stream metadata",
            tableNameWithType);
      }
    } catch (Exception e) {
      LOGGER.error("Caught exception while setting up table: {}, cleaning it up", tableNameWithType, e);
      deleteTable(tableNameWithType, tableType, null);
      throw e;
    }

    LOGGER.info("Adding table {}: Updating BrokerResource for table", tableNameWithType);
    List<String> brokers =
        HelixHelper.getInstancesWithTag(_helixZkManager, TagNameUtils.extractBrokerTag(tableConfig.getTenantConfig()));
    HelixHelper.updateBrokerResource(_helixZkManager, tableNameWithType,
        SegmentAssignmentUtils.getInstanceStateMap(brokers, BrokerResourceStateModel.ONLINE), _queryWorkloadManager);
    // Persist the MV definition znode BEFORE notify so the consistency manager registration
    // below reads the authoritative `baseTables` list rather than relying on its
    // `extractSourceTableName(definedSQL)` fallback. The write is best-effort: a transient
    // ZK glitch must not undo a successfully created table, and the notify fallback path
    // remains correct because every MV that reaches this method has already passed
    // `MaterializedViewAnalyzer.analyze` (single-FROM, simple-name source).
    // Runtime MV metadata is consumed by broker rewriting and must describe the same resolved SQL used to populate
    // the view. Display endpoints independently source and redact the unresolved TableConfig.
    persistMaterializedViewDefinitionMetadataBestEffort(tableConfig);
    notifyMaterializedViewConsistencyManagerForTableCreate(tableConfig);
    LOGGER.info("Adding table {}: Successfully added table", tableNameWithType);
  }

  /// Checks for existing metadata or shared names that conflict with creating the table.
  /// @throws TableAlreadyExistsException if the table cannot be created because of a conflict
  public void checkTableCreationConflicts(TableConfig tableConfig) {
    String tableNameWithType = tableConfig.getTableName();
    if (getTableConfig(tableNameWithType) != null) {
      throw new TableAlreadyExistsException("Table config for " + tableNameWithType
          + " already exists. If this is unexpected, try deleting the table to remove all metadata associated"
          + " with it before attempting to recreate.");
    }

    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    if (ZKMetadataProvider.isLogicalTableExists(_propertyStore, rawTableName)) {
      throw new TableAlreadyExistsException(
          "Logical table '" + rawTableName + "' already exists. Please use a different name for the physical table.");
    }
    // The OFFLINE and REALTIME variants share segment storage under the raw table name.
    if (TableNameBuilder.isRealtimeTableResource(tableNameWithType)) {
      String offlineTableName = rawTableName + "_" + TableType.OFFLINE;
      TableConfig offlineConfig = getTableConfig(offlineTableName);
      String definitionPath = ZKMetadataProvider.constructPropertyStorePathForMaterializedViewDefinition(
          offlineTableName);
      if ((offlineConfig != null && offlineConfig.isMaterializedView())
          || _propertyStore.exists(definitionPath, AccessOption.PERSISTENT)) {
        throw new TableAlreadyExistsException(
            "A materialized view already uses the REALTIME table name '" + rawTableName + "'.");
      }
    } else if (tableConfig.isMaterializedView()
        && getTableConfig(rawTableName + "_" + TableType.REALTIME) != null) {
      throw new TableAlreadyExistsException(
          "A REALTIME table already uses the materialized view name '" + rawTableName + "'.");
    }
    if (_helixAdmin.getResourceExternalView(_helixClusterName, tableNameWithType) != null) {
      throw new TableAlreadyExistsException("External view for " + tableNameWithType
          + " still exists. If the table is just deleted, please wait for the clean up to finish before recreating it. "
          + "If the external view is not removed after a long time, try restarting the servers showing up in the "
          + "external view");
    }
  }

  /// Physical-table creation and schema deletion advance this persistent znode in the same transaction.
  /// Capture its version before taking migration snapshots to detect replacements and new hybrid siblings.
  /// A missing node means the tables predate this fence.
  public int getConfigMigrationGeneration(String schemaName) {
    Stat stat = _propertyStore.getStat(MIGRATION_GENERATION_ROOT + "/" + schemaName, AccessOption.PERSISTENT);
    return stat != null ? stat.getVersion() : -1;
  }

  /// Checks the generation captured before validation, advancing it on a physical table creation.
  private ZkMultiWriteBuilder versionedConfigWrite(String schemaName, int expectedGeneration, boolean advance) {
    Preconditions.checkArgument(expectedGeneration >= -1, "Expected generation must be -1 or nonnegative");
    ZkMultiWriteBuilder transaction = multiWriteZK();
    String path = MIGRATION_GENERATION_ROOT + "/" + schemaName;
    if (expectedGeneration >= 0) {
      return advance
          ? transaction.set(path, new ZNRecord(schemaName), expectedGeneration)
          : transaction.check(path, expectedGeneration);
    }
    if (!_propertyStore.exists(MIGRATION_GENERATION_ROOT, AccessOption.PERSISTENT)) {
      _propertyStore.create(MIGRATION_GENERATION_ROOT, new ZNRecord("CONFIG_MIGRATION_GENERATION"),
          AccessOption.PERSISTENT);
    }
    transaction.create(path, new ZNRecord(schemaName));
    // ZooKeeper has no check-absent operation. A create followed by a delete asserts absence atomically.
    return advance ? transaction : transaction.delete(path, 0);
  }

  private String prepareConfigMigrationGeneration(String schemaName) {
    String path = MIGRATION_GENERATION_ROOT + "/" + schemaName;
    if (!_propertyStore.exists(path, AccessOption.PERSISTENT)) {
      // Concurrent writers can initialize this record. Each write transaction advances its current version.
      _propertyStore.create(path, new ZNRecord(schemaName), AccessOption.PERSISTENT);
    }
    return path;
  }

  /// Fences schema cleanup against new physical tables without including the schema payload in the transaction.
  @VisibleForTesting
  void createTableConfigWithSchemaVersion(TableConfig tableConfig)
      throws IOException {
    createTableConfigWithSchemaVersion(tableConfig, -1,
        getConfigMigrationGeneration(TableNameBuilder.extractRawTableName(tableConfig.getTableName())));
  }

  private void createTableConfigWithSchemaVersion(TableConfig tableConfig, int expectedSchemaVersion,
      int expectedGeneration)
      throws IOException {
    String tableName = tableConfig.getTableName();
    String schemaName = TableNameBuilder.extractRawTableName(tableName);
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName);
    String tableParent = tablePath.substring(0, tablePath.lastIndexOf('/'));
    for (int attempt = 0; attempt < 3; attempt++) {
      Stat stat = new Stat();
      ZNRecord schemaRecord = _propertyStore.get(schemaPath, stat, AccessOption.PERSISTENT);
      if (schemaRecord == null) {
        throw new InvalidTableConfigException("No schema defined for table: " + tableName);
      }
      if (expectedSchemaVersion >= 0 && stat.getVersion() != expectedSchemaVersion) {
        throw new ConcurrentModificationException("Schema changed while creating table: " + tableName
            + "; retry the request with the current definitions");
      }
      try {
        Preconditions.checkNotNull(SchemaSerDeUtils.fromZNRecord(schemaRecord));
      } catch (Exception e) {
        throw new InvalidTableConfigException("Invalid schema defined for table: " + tableName, e);
      }
      // create() targets the current root, while exists() can find only a legacy fallback parent.
      _propertyStore.create(tableParent, new ZNRecord("TABLE"), AccessOption.PERSISTENT);
      try {
        versionedConfigWrite(schemaName, expectedGeneration, true).check(schemaPath, stat.getVersion())
            .create(tablePath, TableConfigSerDeUtils.toZNRecord(tableConfig)).execute();
        return;
      } catch (KeeperException.BadVersionException e) {
        if (expectedSchemaVersion >= 0) {
          throw new ConcurrentModificationException("Schema changed while creating table: " + tableName
              + "; retry the request with the current definitions", e);
        }
        if (attempt == 2) {
          throw new IOException("Schema changed while creating table: " + tableName + "; retry the request", e);
        }
      } catch (KeeperException.NodeExistsException e) {
        if (_propertyStore.exists(tablePath, AccessOption.PERSISTENT)) {
          throw new TableAlreadyExistsException("Table config for " + tableName + " already exists");
        }
        throw new ConcurrentModificationException("Definition changed while creating table: " + tableName
            + "; retry the request with the current definitions", e);
      } catch (KeeperException.NoNodeException e) {
        if (expectedSchemaVersion >= 0) {
          throw new ConcurrentModificationException("Schema changed while creating table: " + tableName
              + "; retry the request with the current definitions", e);
        }
        if (!_propertyStore.exists(schemaPath, AccessOption.PERSISTENT)) {
          throw new InvalidTableConfigException("No schema defined for table: " + tableName);
        }
        // AutoFallbackPropertyStore can read a schema that exists only in HELIX_PROPERTYSTORE. An identity update
        // promotes its exact raw record to PROPERTYSTORE before retrying the version-fenced transaction.
        if (!_propertyStore.update(schemaPath, existing -> existing, AccessOption.PERSISTENT)) {
          throw new IOException("Failed to promote schema while creating table: " + tableName, e);
        }
      } catch (KeeperException e) {
        throw new IOException("Failed to create table config for table: " + tableName, e);
      }
    }
    throw new IOException("Schema changed while creating table: " + tableName + "; retry the request");
  }

  /// Adds a logical table.
  /// @param logicalTableConfig The logical table config to be added
  /// @throws TableAlreadyExistsException If the logical table already exists
  public void addLogicalTableConfig(LogicalTableConfig logicalTableConfig)
      throws TableAlreadyExistsException {
    String tableName = logicalTableConfig.getTableName();
    LOGGER.info("Adding logical table {}: Start", tableName);

    if (StringUtils.isEmpty(logicalTableConfig.getBrokerTenant())) {
      logicalTableConfig.setBrokerTenant("DefaultTenant");
    }

    validateNewLogicalTableConfig(logicalTableConfig);
    validatePhysicalTablesExist(logicalTableConfig);

    LOGGER.info("Adding logical table {}: Creating logical table config in the property store", tableName);
    ZKMetadataProvider.setLogicalTableConfig(_propertyStore, logicalTableConfig);

    LOGGER.info("Adding logical table {}: Updating BrokerResource for table", tableName);
    updateBrokerResourceForLogicalTable(logicalTableConfig, tableName);

    LOGGER.info("Added logical table {}: Successfully added table", tableName);
  }

  /// Validates the tenant config for the table. In case of a single tenant cluster,
  /// if the server and broker tenants are not specified in the config, they're
  /// auto-populated with the default tenant name. In case of a multi-tenant cluster,
  /// these parameters must be specified in the table config.
  @VisibleForTesting
  public void validateTableTenantConfig(TableConfig tableConfig) {
    TenantConfig tenantConfig = tableConfig.getTenantConfig();
    String tableNameWithType = tableConfig.getTableName();
    String brokerTag = tenantConfig.getBroker();
    String serverTag = tenantConfig.getServer();
    if (brokerTag == null || serverTag == null) {
      if (!_isSingleTenantCluster) {
        throw new InvalidTableConfigException(
            "server and broker tenants must be specified for multi-tenant cluster for table: " + tableNameWithType);
      }

      String newBrokerTag = brokerTag == null ? TagNameUtils.DEFAULT_TENANT_NAME : brokerTag;
      String newServerTag = serverTag == null ? TagNameUtils.DEFAULT_TENANT_NAME : serverTag;
      tableConfig.setTenantConfig(new TenantConfig(newBrokerTag, newServerTag, tenantConfig.getTagOverrideConfig()));
    }

    // Check if tenant exists before creating the table
    Set<String> tagsToCheck = new TreeSet<>();
    tagsToCheck.add(TagNameUtils.extractBrokerTag(tenantConfig));

    // The dimension table is an OFFLINE table but it will be deployed to the same tenant as the fact table.
    // Thus, check if any REALTIME or OFFLINE tagged servers exists before creating dimension table.
    if (tableConfig.isDimTable()) {
      String offlineTag = TagNameUtils.extractOfflineServerTag(tenantConfig);
      String realtimeTag = TagNameUtils.extractRealtimeServerTag(tenantConfig);

      if (getInstancesWithTag(offlineTag).isEmpty() && getInstancesWithTag(realtimeTag).isEmpty()) {
        throw new InvalidTableConfigException("Failed to find instances for dimension table: " + tableNameWithType);
      }
    } else if (tableConfig.getTableType() == TableType.OFFLINE) {
      tagsToCheck.add(TagNameUtils.extractOfflineServerTag(tenantConfig));
    } else {
      String consumingServerTag = TagNameUtils.extractConsumingServerTag(tenantConfig);
      if (!TagNameUtils.isServerTag(consumingServerTag)) {
        throw new InvalidTableConfigException(
            "Invalid CONSUMING server tag: " + consumingServerTag + " for table: " + tableNameWithType);
      }
      tagsToCheck.add(consumingServerTag);
      String completedServerTag = TagNameUtils.extractCompletedServerTag(tenantConfig);
      if (!TagNameUtils.isServerTag(completedServerTag)) {
        throw new InvalidTableConfigException(
            "Invalid COMPLETED server tag: " + completedServerTag + " for table: " + tableNameWithType);
      }
      tagsToCheck.add(completedServerTag);
    }
    for (String tag : tagsToCheck) {
      if (getInstancesWithTag(tag).isEmpty()) {
        throw new InvalidTableConfigException(
            "Failed to find instances with tag: " + tag + " for table: " + tableNameWithType);
      }
    }
    // Check if serverTags as configured in tierConfigs are valid.
    List<TierConfig> tierConfigList = tableConfig.getTierConfigsList();
    if (CollectionUtils.isNotEmpty(tierConfigList)) {
      for (TierConfig tierConfig : tierConfigList) {
        if (getInstancesWithTag(tierConfig.getServerTag()).isEmpty()) {
          throw new InvalidTableConfigException(
              "Failed to find instances with tag: " + tierConfig.getServerTag() + " as used by tier: "
                  + tierConfig.getName() + " for table: " + tableNameWithType);
        }
      }
    }
  }

  /// Validates if a minion instance is configured for each task type in the table config.
  /// This is useful to verify as a config validation to not miss out on the task execution.
  /// The validation will run only when the task is set to be scheduled (has the schedule config param set).
  @VisibleForTesting
  public void validateTableTaskMinionInstanceTagConfig(TableConfig tableConfig) {

    List<InstanceConfig> allMinionWorkerInstanceConfigs = getAllMinionInstanceConfigs();

    //extract all minionInstanceTags from allMinionWorkerInstanceConfigs
    Set<String> minionInstanceTagSet = allMinionWorkerInstanceConfigs.stream()
        .map(InstanceConfig::getTags)
        .collect(HashSet::new, Set::addAll, Set::addAll);

    if (tableConfig.getTaskConfig() != null && tableConfig.getTaskConfig().getTaskTypeConfigsMap() != null) {
      tableConfig.getTaskConfig().getTaskTypeConfigsMap().forEach((taskType, taskTypeConfig) -> {

        if (taskTypeConfig.containsKey(PinotTaskManager.SCHEDULE_KEY)) {
          String taskInstanceTag = taskTypeConfig.getOrDefault(PinotTaskManager.MINION_INSTANCE_TAG_CONFIG,
              CommonConstants.Helix.UNTAGGED_MINION_INSTANCE);
          if (!minionInstanceTagSet.contains(taskInstanceTag)) {
            throw new InvalidTableConfigException(
                "Failed to find minion instances with tag: " + taskInstanceTag + " for table: "
                    + tableConfig.getTableName()
                    + ". If the task is not required to run, remove the schedule parameter from the task config");
          }
        }
        // Skip the validation if the task is not scheduled to run, because it's possible that the task is not required
        // but configs are still present if required in future.
      });
    }
  }

  public boolean setZKData(String path, ZNRecord record, int expectedVersion, int accessOption) {
    return _helixDataAccessor.getBaseDataAccessor().set(path, record, expectedVersion, accessOption);
  }

  /// Returns a fresh [ZkMultiWriteBuilder] for submitting an atomic ZooKeeper `multi()`
  /// transaction over Helix property-store paths (set / create / delete / version-check ops on any
  /// combination of property-store znodes). Either every op commits or none do.
  ///
  /// Op paths are property-store-relative (e.g. `/SEGMENTS/{table}/{segment}`); the builder
  /// prepends `/{cluster}/PROPERTYSTORE` before submitting to ZK. Multi-path writes outside
  /// the property store are intentionally not supported.
  ///
  /// Requires [#start] to have been called (so the ZK address is reachable via the Helix
  /// manager); throws [IllegalStateException] otherwise.
  ///
  /// The builder's `execute()` throws [org.apache.zookeeper.KeeperException] on atomic
  /// rollback (the subtype identifies the cause: `BadVersionException`, `NoNodeException`,
  /// `NodeExistsException`, ...). Connectivity / session failures propagate as the original
  /// [org.apache.helix.zookeeper.zkclient.exception.ZkException].
  ///
  /// The dedicated underlying [ZkClient] honors the controller's
  /// {@value CommonConstants.Helix.ZkClient#ZK_CLIENT_SESSION_TIMEOUT_MS_CONFIG} and
  /// {@value CommonConstants.Helix.ZkClient#ZK_CLIENT_CONNECTION_TIMEOUT_MS_CONFIG} overrides; JVM-level
  /// ZooKeeper system properties (e.g. `jute.maxbuffer`) are picked up automatically by the
  /// ZooKeeper client library itself.
  public ZkMultiWriteBuilder multiWriteZK() {
    return new ZkMultiWriteBuilder(getOrBuildMultiWriteZkClient(),
        PropertyPathBuilder.propertyStore(_helixClusterName));
  }

  private ZkClient getOrBuildMultiWriteZkClient() {
    ZkClient c = _zkClient;
    if (c != null) {
      return c;
    }
    synchronized (this) {
      if (_zkClient == null) {
        Preconditions.checkState(_helixZkManager != null,
            "multiWriteZK unavailable: PinotHelixResourceManager has not been started");
        String zkAddress = _helixZkManager.getMetadataStoreConnectionString();
        int sessionTimeoutMs = _controllerConf != null ? _controllerConf.getProperty(
            CommonConstants.Helix.ZkClient.ZK_CLIENT_SESSION_TIMEOUT_MS_CONFIG,
            CommonConstants.Helix.ZkClient.DEFAULT_SESSION_TIMEOUT_MS)
            : CommonConstants.Helix.ZkClient.DEFAULT_SESSION_TIMEOUT_MS;
        int connectTimeoutMs = _controllerConf != null ? _controllerConf.getProperty(
            CommonConstants.Helix.ZkClient.ZK_CLIENT_CONNECTION_TIMEOUT_MS_CONFIG,
            CommonConstants.Helix.ZkClient.DEFAULT_CONNECT_TIMEOUT_MS)
            : CommonConstants.Helix.ZkClient.DEFAULT_CONNECT_TIMEOUT_MS;
        LOGGER.info("Building dedicated multiWriteZK ZkClient at {} (session={}ms, connect={}ms)", zkAddress,
            sessionTimeoutMs, connectTimeoutMs);
        ZkClient built = new ZkClient.Builder().setZkServer(zkAddress)
            .setSessionTimeout(sessionTimeoutMs)
            .setConnectionTimeout(connectTimeoutMs)
            .setZkSerializer(new ZNRecordSerializer())
            .build();
        if (!built.waitUntilConnected(connectTimeoutMs, TimeUnit.MILLISECONDS)) {
          ZkStarter.closeAsync(built);
          throw new RuntimeException(
              "Timed out connecting to ZK at " + zkAddress + " after " + connectTimeoutMs + "ms for multiWriteZK");
        }
        _zkClient = built;
      }
      return _zkClient;
    }
  }

  /// Removes the ZK metadata of the given segments that are IN_PROGRESS and not in the IdealState of the table, i.e.
  /// new consuming segments that were not added to the IdealState, and returns the segments whose ZK metadata was
  /// removed.
  ///
  /// The removal is submitted in one ZK `multi()` transaction with version-checked deletes of the segment ZK metadata
  /// read here, and a version-checked write of the unchanged IdealState:
  /// - An IdealState update that read the IdealState before the transaction fails its version check. An updater that
  ///   reads the segment ZK metadata again when it retries, like the one of RealtimeSegmentValidationManager, then no
  ///   longer finds the removed segments.
  /// - If the IdealState, or the ZK metadata of one of the segments, is updated after it was read here, the transaction
  ///   fails and is retried.
  ///
  /// The data versions cannot tell a segment ZK metadata deleted and recreated with the same name since it was read,
  /// e.g. by an upload under the same name, from the one that was read. As the IdealState is outside the property
  /// store, the transaction uses the multi-write ZkClient directly instead of [ZkMultiWriteBuilder].
  public Set<String> removeInProgressSegmentsZKMetadataNotInIdealState(String tableNameWithType,
      Collection<String> segmentNames) {
    return removeInProgressSegmentsZKMetadataNotInIdealState(tableNameWithType, segmentNames, () -> {
    });
  }

  /// @param afterRead Runs after reading the IdealState and the segment ZK metadata, before removing it
  @VisibleForTesting
  Set<String> removeInProgressSegmentsZKMetadataNotInIdealState(String tableNameWithType,
      Collection<String> segmentNames, Runnable afterRead) {
    ZkClient zkClient = getOrBuildMultiWriteZkClient();
    String idealStatePath = PropertyPathBuilder.idealState(_helixClusterName, tableNameWithType);
    String propertyStoreRoot = PropertyPathBuilder.propertyStore(_helixClusterName);
    for (int attempt = 1; ; attempt++) {
      Stat idealStateStat = new Stat();
      ZNRecord idealState;
      try {
        idealState = zkClient.readData(idealStatePath, idealStateStat);
      } catch (ZkNoNodeException e) {
        idealState = null;
      }
      if (idealState == null) {
        // The table was deleted
        return Set.of();
      }
      List<Op> segmentDeletes = new ArrayList<>();
      Set<String> segmentsToRemove = new HashSet<>();
      for (String segmentName : segmentNames) {
        if (idealState.getMapFields().containsKey(segmentName)) {
          continue;
        }
        String segmentPath =
            propertyStoreRoot + ZKMetadataProvider.constructPropertyStorePathForSegment(tableNameWithType, segmentName);
        Stat segmentStat = new Stat();
        ZNRecord segmentRecord;
        try {
          segmentRecord = zkClient.readData(segmentPath, segmentStat);
        } catch (ZkNoNodeException e) {
          continue;
        }
        if (new SegmentZKMetadata(segmentRecord).getStatus() == CommonConstants.Segment.Realtime.Status.IN_PROGRESS) {
          segmentDeletes.add(Op.delete(segmentPath, segmentStat.getVersion()));
          segmentsToRemove.add(segmentName);
        }
      }
      if (segmentsToRemove.isEmpty()) {
        return segmentsToRemove;
      }
      afterRead.run();
      List<Op> ops = new ArrayList<>(segmentDeletes.size() + 1);
      ops.add(Op.setData(idealStatePath, zkClient.serialize(idealState, idealStatePath), idealStateStat.getVersion()));
      ops.addAll(segmentDeletes);
      try {
        zkClient.multi(ops);
        return segmentsToRemove;
      } catch (ZkException e) {
        // As in ZkMultiWriteBuilder#execute(), the ZkClient wraps the KeeperException of an atomic rollback. A version
        // mismatch or a missing node means that the IdealState or a segment ZK metadata changed concurrently.
        boolean concurrentChange = e.getCause() instanceof KeeperException.BadVersionException
            || e.getCause() instanceof KeeperException.NoNodeException;
        if (!concurrentChange || attempt == MAX_SEGMENT_ZK_METADATA_REMOVAL_ATTEMPTS) {
          throw e;
        }
        LOGGER.info("Retrying to remove segment ZK metadata for segments: {} of table: {} after a concurrent change",
            segmentsToRemove, tableNameWithType);
      }
    }
  }

  public boolean createZKNode(String path, ZNRecord record, int accessOption, long ttl) {
    return _helixDataAccessor.getBaseDataAccessor().create(path, record, accessOption, ttl);
  }

  public boolean deleteZKPath(String path) {
    return _helixDataAccessor.getBaseDataAccessor().remove(path, -1);
  }

  /// Removes only a leaf, even if children are added concurrently.
  public boolean deleteZKLeaf(String path) {
    return _helixDataAccessor.getBaseDataAccessor().removeWithExpectedVersion(path, AccessOption.PERSISTENT, -1);
  }

  public ZNRecord readZKData(String path) {
    return _helixDataAccessor.getBaseDataAccessor().get(path, null, -1);
  }

  public List<ZNRecord> getZKChildren(String path) {
    return _helixDataAccessor.getBaseDataAccessor()
        .getChildren(path, null, -1, CommonConstants.Helix.ZkClient.RETRY_COUNT,
            CommonConstants.Helix.ZkClient.RETRY_INTERVAL_MS);
  }

  public List<String> getZKChildNames(String path) {
    return _helixDataAccessor.getBaseDataAccessor().getChildNames(path, -1);
  }

  public Map<String, Stat> getZKChildrenStats(String path) {
    List<String> childNames = _helixDataAccessor.getBaseDataAccessor().getChildNames(path, -1);
    List<String> childPaths =
        childNames.stream().map(name -> (path + "/" + name).replaceAll("//", "/")).collect(Collectors.toList());
    Stat[] stats = _helixDataAccessor.getBaseDataAccessor().getStats(childPaths, -1);
    Map<String, Stat> statsMap = new LinkedHashMap<>(childNames.size());
    for (int i = 0; i < childNames.size(); i++) {
      statsMap.put(childNames.get(i), stats[i]);
    }
    return statsMap;
  }

  public Stat getZKStat(String path) {
    return _helixDataAccessor.getBaseDataAccessor().getStat(path, -1);
  }

  public void registerPinotLLCRealtimeSegmentManager(PinotLLCRealtimeSegmentManager pinotLLCRealtimeSegmentManager) {
    _pinotLLCRealtimeSegmentManager = pinotLLCRealtimeSegmentManager;
  }

  public void registerMaterializedViewConsistencyManager(
      MaterializedViewConsistencyManager materializedViewConsistencyManager) {
    _materializedViewConsistencyManager = materializedViewConsistencyManager;
  }

  private void assignInstances(TableConfig tableConfig, boolean override) {
    String tableNameWithType = tableConfig.getTableName();
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);

    List<InstancePartitionsType> instancePartitionsTypesToAssign = new ArrayList<>();
    for (InstancePartitionsType instancePartitionsType : InstancePartitionsType.values()) {
      if (InstanceAssignmentConfigUtils.allowInstanceAssignment(tableConfig, instancePartitionsType)) {
        if (override || InstancePartitionsUtils.fetchInstancePartitions(_propertyStore,
            instancePartitionsType.getInstancePartitionsName(rawTableName)) == null) {
          instancePartitionsTypesToAssign.add(instancePartitionsType);
        }
      }
    }

    List<InstanceConfig> instanceConfigs = getAllHelixInstanceConfigs();
    if (!instancePartitionsTypesToAssign.isEmpty()) {
      LOGGER.info("Assigning {} instances to table: {}", instancePartitionsTypesToAssign, tableNameWithType);
      for (InstancePartitionsType instancePartitionsType : instancePartitionsTypesToAssign) {
        InstancePartitions instancePartitions =
            InstanceAssignmentUtils.computeInstancePartitions(tableConfig, instancePartitionsType, _propertyStore,
                instanceConfigs, null);
        LOGGER.info("Persisting instance partitions: {}", instancePartitions);
        InstancePartitionsUtils.persistInstancePartitions(_propertyStore, instancePartitions, _queryWorkloadManager);
      }
    }

    // Process and persist tier config instancePartitions
    if (CollectionUtils.isNotEmpty(tableConfig.getTierConfigsList())
        && tableConfig.getInstanceAssignmentConfigMap() != null) {
      for (TierConfig tierConfig : tableConfig.getTierConfigsList()) {
        if (tableConfig.getInstanceAssignmentConfigMap().containsKey(tierConfig.getName())) {
          if (override || InstancePartitionsUtils.fetchInstancePartitions(_propertyStore,
              InstancePartitionsUtils.getInstancePartitionsNameForTier(tableNameWithType, tierConfig.getName()))
              == null) {
            LOGGER.info("Calculating instance partitions for tier: {}, table : {}", tierConfig.getName(),
                tableNameWithType);
            InstancePartitions instancePartitions =
                InstanceAssignmentUtils.assignInstances(tableConfig, tierConfig.getName(), instanceConfigs, null,
                    tableConfig.getInstanceAssignmentConfigMap().get(tierConfig.getName()));
            LOGGER.info("Persisting instance partitions: {}", instancePartitions);
            InstancePartitionsUtils.persistInstancePartitions(_propertyStore, instancePartitions,
                _queryWorkloadManager);
          }
        }
      }
    }
  }

  public void updateUserConfig(UserConfig userConfig)
      throws IOException {
    updateUserConfig(userConfig, -1);
  }

  public boolean updateUserConfig(UserConfig userConfig, int expectedVersion)
      throws IOException {
    String path = ZKMetadataProvider.constructPropertyStorePathForUserConfig(userConfig.getUsernameWithComponent());
    return _propertyStore.set(path, AccessControlUserConfigUtils.toZNRecord(userConfig), expectedVersion,
        AccessOption.PERSISTENT);
  }

  /// Validate the table config and update it
  /// @throws IOException
  /// @throws TableConfigBackwardIncompatibleException if config changes are backward incompatible
  public void updateTableConfig(TableConfig tableConfig)
      throws IOException, TableConfigBackwardIncompatibleException {
    updateTableConfig(tableConfig, false);
  }

  /// Validate the table config and update it
  /// @param tableConfig the table config to update
  /// @param force if true, allows upsert/dedup config changes with a warning
  /// @throws IOException
  /// @throws TableConfigBackwardIncompatibleException if config changes are backward incompatible and force is false
  public void updateTableConfig(TableConfig tableConfig, boolean force)
      throws IOException, TableConfigBackwardIncompatibleException {
    String tableName = tableConfig.getTableName();
    prepareTableConfigUpdate(tableName);
    String schemaName = TableNameBuilder.extractRawTableName(tableName);
    int generation = getConfigMigrationGeneration(schemaName);
    Pair<Schema, Integer> schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    Pair<TableConfig, Integer> tableAndVersion =
        ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName);
    Preconditions.checkState(schemaAndVersion != null && schemaAndVersion.getLeft() != null && tableAndVersion != null,
        "Missing schema or table config for table: %s", tableName);
    updateTableConfig(tableConfig, force, tableAndVersion.getRight(), schemaAndVersion.getRight(), generation);
  }

  /// Validate the table config and update it with the expected ZK version.
  ///
  /// @param tableConfig the table config to update
  /// @param expectedVersion the expected version (-1 to ignore version check)
  /// @param force if true, allows upsert/dedup config changes with a warning
  /// @throws IOException
  /// @throws TableConfigBackwardIncompatibleException if config changes are backward incompatible and force is false
  /// @throws TableConfigVersionMismatchException if the table config changed after it was read
  public void updateTableConfig(TableConfig tableConfig, int expectedVersion, boolean force)
      throws IOException, TableConfigBackwardIncompatibleException {
    validateTableTenantConfig(tableConfig);
    validateTableTaskMinionInstanceTagConfig(tableConfig);
    setExistingTableConfig(tableConfig, expectedVersion, force);
  }

  /// Atomically updates multiple existing table configs from one versioned read snapshot.
  public void updateTableConfigsAtomically(Map<TableType, TableConfig> tableConfigs,
      Map<TableType, Integer> expectedVersions, boolean force)
      throws IOException, SchemaBackwardIncompatibleException, TableConfigBackwardIncompatibleException,
      TableNotFoundException {
    doUpdateTableConfigsAtomically(null, null, tableConfigs, expectedVersions, false, force, false, null);
  }

  /// Atomically updates table configs while checking that the schema used for validation is unchanged.
  public void updateTableConfigsAtomicallyWithSchemaCheck(Schema schema, int expectedSchemaVersion,
      Map<TableType, TableConfig> tableConfigs, Map<TableType, Integer> expectedVersions, boolean force, int generation)
      throws IOException, SchemaBackwardIncompatibleException, TableConfigBackwardIncompatibleException,
      TableNotFoundException {
    doUpdateTableConfigsAtomically(schema, expectedSchemaVersion, tableConfigs, expectedVersions, false, force, true,
        generation);
  }

  /// Atomically updates a schema and multiple existing table configs from one versioned read snapshot.
  public void updateTableConfigsAtomically(Schema schema, int expectedSchemaVersion,
      Map<TableType, TableConfig> tableConfigs, Map<TableType, Integer> expectedVersions, boolean reload,
      boolean force, int generation)
      throws IOException, SchemaBackwardIncompatibleException, TableConfigBackwardIncompatibleException,
      TableNotFoundException {
    doUpdateTableConfigsAtomically(schema, expectedSchemaVersion, tableConfigs, expectedVersions, reload, force,
        false, generation);
  }

  private void doUpdateTableConfigsAtomically(@Nullable Schema schema, @Nullable Integer expectedSchemaVersion,
      Map<TableType, TableConfig> tableConfigs, Map<TableType, Integer> expectedVersions, boolean reload,
      boolean force, boolean checkSchemaOnly, @Nullable Integer generation)
      throws IOException, SchemaBackwardIncompatibleException, TableConfigBackwardIncompatibleException,
      TableNotFoundException {
    Preconditions.checkArgument(!tableConfigs.isEmpty() || (schema != null && !checkSchemaOnly),
        "At least one definition is required");
    Preconditions.checkArgument(tableConfigs.keySet().equals(expectedVersions.keySet()),
        "Expected versions must exactly match table config types");
    Map<TableType, TableConfig> preparedTableConfigs = new EnumMap<>(TableType.class);
    for (Map.Entry<TableType, TableConfig> entry : tableConfigs.entrySet()) {
      TableConfig tableConfig = Preconditions.checkNotNull(entry.getValue());
      Preconditions.checkArgument(entry.getKey() == tableConfig.getTableType(),
          "Table config key must match table type");
      Preconditions.checkArgument(expectedVersions.get(entry.getKey()) >= 0,
          "Existing table config updates require non-negative versions");
      validateTableTenantConfig(tableConfig);
      validateTableTaskMinionInstanceTagConfig(tableConfig);
      Pair<TableConfig, Integer> storedTableConfigWithVersion = ZKMetadataProvider.getTableConfigForUpdate(
          _propertyStore, tableConfig.getTableName());
      if (storedTableConfigWithVersion == null
          || !expectedVersions.get(entry.getKey()).equals(storedTableConfigWithVersion.getRight())) {
        throw new TableConfigVersionMismatchException();
      }
      preparedTableConfigs.put(entry.getKey(),
          prepareExistingTableConfigUpdate(tableConfig, storedTableConfigWithVersion.getLeft(), force));
    }

    boolean schemaChanged = false;
    if (schema != null) {
      Preconditions.checkNotNull(expectedSchemaVersion);
      Pair<Schema, Integer> storedSchemaWithVersion = getSchemaWithVersion(schema.getSchemaName());
      if (storedSchemaWithVersion == null || !expectedSchemaVersion.equals(storedSchemaWithVersion.getRight())) {
        throw new TableConfigVersionMismatchException();
      }
      if (checkSchemaOnly) {
        Preconditions.checkArgument(schema.equals(storedSchemaWithVersion.getLeft()),
            "Check-only schema must match the stored schema");
      } else {
        schemaChanged = prepareSchemaUpdate(schema, storedSchemaWithVersion.getLeft(), force);
      }
    }

    ZkMultiWriteBuilder multiWrite = schema == null ? multiWriteZK()
        : versionedConfigWrite(schema.getSchemaName(), Preconditions.checkNotNull(generation), false);
    if (schema != null) {
      String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schema.getSchemaName());
      if (schemaChanged) {
        multiWrite.set(schemaPath, SchemaSerDeUtils.toZNRecord(schema), expectedSchemaVersion);
      } else {
        multiWrite.check(schemaPath, expectedSchemaVersion);
      }
    }
    for (Map.Entry<TableType, TableConfig> entry : preparedTableConfigs.entrySet()) {
      TableConfig tableConfig = entry.getValue();
      multiWrite.set(ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableConfig.getTableName()),
          TableConfigSerDeUtils.toZNRecord(tableConfig), expectedVersions.get(entry.getKey()));
    }
    try {
      multiWrite.execute();
    } catch (KeeperException e) {
      throw new TableConfigVersionMismatchException(e);
    }

    RuntimeException sideEffectFailure = null;
    for (TableConfig tableConfig : preparedTableConfigs.values()) {
      try {
        applyExistingTableConfigUpdate(tableConfig);
      } catch (RuntimeException e) {
        LOGGER.error("Table config was stored, but post-update actions failed for table: {} ({})",
            tableConfig.getTableName(), e.getClass().getSimpleName());
        if (sideEffectFailure == null) {
          sideEffectFailure = e;
        } else {
          sideEffectFailure.addSuppressed(e);
        }
      }
    }
    if (schema != null && !checkSchemaOnly) {
      try {
        refreshSchema(schema.getSchemaName(), reload);
      } catch (TableNotFoundException e) {
        LOGGER.error("Schema was stored, but post-update actions failed for schema: {} ({})", schema.getSchemaName(),
            e.getClass().getSimpleName());
        if (sideEffectFailure == null) {
          sideEffectFailure = new RuntimeException(e);
        } else {
          sideEffectFailure.addSuppressed(e);
        }
      }
    }
    if (sideEffectFailure != null) {
      throw sideEffectFailure;
    }
  }

  /// Applies an explicit table-only edit to the incarnation and version from which it was derived.
  public void updateTableConfigAtVersion(TableConfig tableConfig, boolean force, int expectedTableVersion,
      int expectedGeneration)
      throws IOException, TableConfigBackwardIncompatibleException {
    updateTableConfigAtVersion(tableConfig, force, expectedTableVersion, -1, expectedGeneration);
  }

  /// Atomically fences a table update against both definitions used during validation. A stale candidate must be
  /// rebuilt and validated again; retrying it after schema transforms move into the table would lose derived values.
  /// After [#prepareTableConfigUpdate(String)], capture the generation first, then both definition versions.
  public void updateTableConfig(TableConfig tableConfig, boolean force, int expectedTableVersion,
      int expectedSchemaVersion, int expectedGeneration)
      throws IOException, TableConfigBackwardIncompatibleException {
    Preconditions.checkArgument(expectedSchemaVersion >= 0, "Expected schema version must be nonnegative");
    updateTableConfigAtVersion(tableConfig, force, expectedTableVersion, expectedSchemaVersion, expectedGeneration);
  }

  private void updateTableConfigAtVersion(TableConfig tableConfig, boolean force, int expectedTableVersion,
      int expectedSchemaVersion, int expectedGeneration)
      throws IOException, TableConfigBackwardIncompatibleException {
    Preconditions.checkArgument(expectedTableVersion >= 0, "Expected table version must be nonnegative");
    validateTableTenantConfig(tableConfig);
    validateTableTaskMinionInstanceTagConfig(tableConfig);
    tableConfig = validateExistingTableConfig(tableConfig, tableConfig, expectedTableVersion, force, false);
    String tableName = tableConfig.getTableName();
    String schemaName = TableNameBuilder.extractRawTableName(tableName);
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName);
    try {
      ZkMultiWriteBuilder transaction = versionedConfigWrite(schemaName, expectedGeneration, false);
      if (expectedSchemaVersion >= 0) {
        transaction.check(ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName), expectedSchemaVersion);
      }
      transaction.set(tablePath, TableConfigSerDeUtils.toZNRecord(tableConfig), expectedTableVersion).execute();
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException
        | KeeperException.NodeExistsException e) {
      throw new ConcurrentModificationException("Schema or table config changed while updating table: " + tableName
          + "; retry the request with the current definitions", e);
    } catch (KeeperException e) {
      throw new IOException("Failed to update table config for table: " + tableName, e);
    }
    applyExistingTableConfigUpdate(tableConfig);
  }

  /// Promotes legacy-only definitions before capturing versions for an explicit write or enabled migration.
  /// Versions from different roots can coincide, so promotion must never occur after validation snapshots are taken.
  public void prepareTableConfigUpdate(String tableName) {
    promoteFallbackRecord(ZKMetadataProvider.constructPropertyStorePathForSchema(
        TableNameBuilder.extractRawTableName(tableName)));
    promoteFallbackRecord(ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName));
  }

  private void promoteFallbackRecord(String path) {
    String clusterPath = "/" + getHelixClusterName();
    String currentPath = PropertyPathBuilder.propertyStore(getHelixClusterName()) + path;
    var accessor = _helixDataAccessor.getBaseDataAccessor();
    if (accessor.exists(currentPath, AccessOption.PERSISTENT)) {
      return;
    }
    String fallbackPath = clusterPath + "/HELIX_PROPERTYSTORE" + path;
    Stat stat = new Stat();
    ZNRecord record = accessor.get(fallbackPath, stat, AccessOption.PERSISTENT);
    if (record == null) {
      return;
    }
    String parent = path.substring(0, path.lastIndexOf('/'));
    _propertyStore.create(parent, new ZNRecord(parent.substring(parent.lastIndexOf('/') + 1)), AccessOption.PERSISTENT);
    try {
      // Fence fallback edits/deletion as well as current-root creation; never resurrect a deleted definition.
      new ZkMultiWriteBuilder(getOrBuildMultiWriteZkClient(), "").check(fallbackPath, stat.getVersion())
          .create(currentPath, record).execute();
    } catch (KeeperException.NodeExistsException e) {
      // A concurrent writer already promoted the definition. The caller will capture its current version next.
    } catch (KeeperException.BadVersionException | KeeperException.NoNodeException e) {
      throw new ConcurrentModificationException("Definition changed while preparing table update: " + path, e);
    } catch (KeeperException e) {
      throw new IllegalStateException("Failed to prepare table update: " + path, e);
    }
  }

  /// Sets the given table config into zookeeper bypassing validations in updateTableConfig
  /// TODO - Make this private and always use updateTableConfig ?
  public void setExistingTableConfig(TableConfig tableConfig)
      throws IOException, TableConfigBackwardIncompatibleException {
    setExistingTableConfig(tableConfig, -1);
  }

  /// Update the logical table config.
  /// @param logicalTableConfig The logical table config to be updated
  /// @throws TableNotFoundException If the logical table does not exist
  public void updateLogicalTableConfig(LogicalTableConfig logicalTableConfig)
      throws TableNotFoundException {
    String tableName = logicalTableConfig.getTableName();
    LOGGER.info("Updating logical table {}: Start", tableName);

    if (StringUtils.isEmpty(logicalTableConfig.getBrokerTenant())) {
      logicalTableConfig.setBrokerTenant("DefaultTenant");
    }

    validateLogicalTableConfig(logicalTableConfig);
    validatePhysicalTablesExist(logicalTableConfig);

    LogicalTableConfig oldLogicalTableConfig = ZKMetadataProvider.getLogicalTableConfig(_propertyStore, tableName);
    if (oldLogicalTableConfig == null) {
      throw new TableNotFoundException("Logical table: " + tableName + " does not exist");
    }

    LOGGER.info("Updating logical table {}: Updating logical table config in the property store", tableName);
    ZKMetadataProvider.setLogicalTableConfig(_propertyStore, logicalTableConfig);

    if (!oldLogicalTableConfig.getBrokerTenant().equals(logicalTableConfig.getBrokerTenant())) {
      LOGGER.info("Updating logical table {}: Updating BrokerResource for table", tableName);
      updateBrokerResourceForLogicalTable(logicalTableConfig, tableName);
    }

    sendLogicalTableConfigRefreshMessage(logicalTableConfig.getTableName());

    LOGGER.info("Updated logical table {}: Successfully updated table", tableName);
  }

  public void validatePhysicalTablesExist(LogicalTableConfig logicalTableConfig) {
    for (Map.Entry<String, PhysicalTableConfig> entry : logicalTableConfig.getPhysicalTableConfigMap().entrySet()) {
      PhysicalTableConfig physicalTableConfig = entry.getValue();
      String physicalTableName = entry.getKey();
      // Skip existence validation for multi-cluster physical tables
      if (!physicalTableConfig.isMultiCluster()) {
        // validate physical table exists
        if (!PinotHelixPropertyStoreZnRecordProvider.forTable(_propertyStore).exist(physicalTableName)) {
          throw new IllegalArgumentException(
              "Invalid logical table. Reason: '" + physicalTableName + "' should be one of the existing tables");
        }
      }
    }
  }

  private void updateBrokerResourceForLogicalTable(LogicalTableConfig logicalTableConfig, String tableName) {
    List<String> brokers = HelixHelper.getInstancesWithTag(_helixZkManager,
        TagNameUtils.getBrokerTagForTenant(logicalTableConfig.getBrokerTenant()));
    HelixHelper.updateBrokerResource(_helixZkManager, tableName,
        SegmentAssignmentUtils.getInstanceStateMap(brokers, BrokerResourceStateModel.ONLINE), _queryWorkloadManager);
  }

  public void validateNewLogicalTableConfig(LogicalTableConfig logicalTableConfig) {
    String tableName = logicalTableConfig.getTableName();
    validateLogicalTableConfig(logicalTableConfig);
    // Check if the logical table name is already used
    if (ZKMetadataProvider.isLogicalTableExists(_propertyStore, tableName)) {
      throw new TableAlreadyExistsException("Logical table: " + tableName + " already exists");
    }

    // Check if the table name is already used by a physical table
    PinotHelixPropertyStoreZnRecordProvider pinotHelixPropertyStoreZnRecordProvider =
        PinotHelixPropertyStoreZnRecordProvider.forTable(_propertyStore);
    if (pinotHelixPropertyStoreZnRecordProvider.exist(TableNameBuilder.OFFLINE.tableNameWithType(tableName))
        || pinotHelixPropertyStoreZnRecordProvider.exist(TableNameBuilder.REALTIME.tableNameWithType(tableName))) {
      throw new TableAlreadyExistsException("Table name: " + tableName + " already exists");
    }
  }

  public void validateLogicalTableConfig(LogicalTableConfig logicalTableConfig) {
    LogicalTableConfigUtils.validateLogicalTableConfig(logicalTableConfig);
    // validate broker tenant exists
    String brokerTenant = logicalTableConfig.getBrokerTenant();
    if (!getAllBrokerTenantNames().contains(brokerTenant)) {
      throw new IllegalArgumentException(
          "Invalid logical table. Reason: '" + brokerTenant + "' should be one of the existing broker tenants");
    }
    // Validate schema with same name as logical table exists
    if (!ZKMetadataProvider.isSchemaExists(_propertyStore, logicalTableConfig.getTableName())) {
      throw new IllegalArgumentException(
          "Invalid logical table. Reason: Schema with same name as logical table '" + logicalTableConfig.getTableName()
              + "' does not exist");
    }
  }

  /// Sets the given table config into zookeeper with the expected version, which is the previous tableConfig znRecord
  /// version. If the expected version is -1, the version check is ignored.
  ///
  /// @throws TableConfigBackwardIncompatibleException if config changes are backward incompatible
  public void setExistingTableConfig(TableConfig tableConfig, int expectedVersion)
      throws TableConfigBackwardIncompatibleException {
    setExistingTableConfig(tableConfig, expectedVersion, false);
  }

  /// Sets the given table config into zookeeper with the expected version.
  ///
  /// @param tableConfig the table config to set
  /// @param expectedVersion the expected version (-1 to ignore version check)
  /// @param force if true, allows upsert/dedup config changes with a warning
  /// @throws TableConfigBackwardIncompatibleException if config changes are backward incompatible and force is false
  public void setExistingTableConfig(TableConfig tableConfig, int expectedVersion, boolean force)
      throws TableConfigBackwardIncompatibleException {
    String tableNameWithType = tableConfig.getTableName();
    tableConfig = prepareExistingTableConfigUpdate(tableConfig, getTableConfig(tableNameWithType), force);

    try {
      if (!ZKMetadataProvider.setTableConfig(_propertyStore, tableConfig, expectedVersion)) {
        if (expectedVersion >= 0) {
          throw new TableConfigVersionMismatchException();
        }
        throw new RuntimeException("Failed to update table config in Zookeeper for table: " + tableNameWithType);
      }
    } catch (ZkBadVersionException e) {
      throw new TableConfigVersionMismatchException(e);
    }

    applyExistingTableConfigUpdate(tableConfig);
  }

  /// Version-checks a migration against both the config and the generation in which it was read. Ingestion
  /// migrations only refresh cached metadata: reapplying placement could undo a later operator update.
  public void updateTableConfigForMigration(TableConfig rawTableConfig, TableConfig tableConfig, int expectedVersion,
      int expectedGeneration)
      throws TableConfigBackwardIncompatibleException, IOException, KeeperException {
    Preconditions.checkArgument(expectedVersion >= 0, "Expected table config version must be nonnegative");
    validateExistingTableConfig(rawTableConfig, tableConfig, expectedVersion, false, true);
    String tableName = rawTableConfig.getTableName();
    versionedConfigWrite(TableNameBuilder.extractRawTableName(tableName), expectedGeneration, false)
        .set(ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName),
            TableConfigSerDeUtils.toZNRecord(rawTableConfig), expectedVersion).execute();
    sendTableConfigRefreshMessage(tableName);
    sendTableConfigSchemaRefreshMessage(tableName);
  }

  /// Explicit updates persist the normalized config. Migrations validate the effective config but persist the raw one.
  private TableConfig validateExistingTableConfig(TableConfig rawTableConfig, TableConfig tableConfig,
      int expectedVersion, boolean force, boolean checkRoundTrip)
      throws TableConfigBackwardIncompatibleException {
    Preconditions.checkArgument(rawTableConfig.getTableName().equals(tableConfig.getTableName()),
        "Stored and effective table config names must match");
    String tableNameWithType = tableConfig.getTableName();
    if (checkRoundTrip) {
      Stat stat = new Stat();
      String path = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableNameWithType);
      ZNRecord stored = _propertyStore.get(path, stat, AccessOption.PERSISTENT);
      Preconditions.checkState(stored != null && stat.getVersion() == expectedVersion,
          "Stored table config changed before migration: %s", tableNameWithType);
      try {
        Preconditions.checkState(preservesStoredRecord(stored,
                TableConfigSerDeUtils.toZNRecord(TableConfigSerDeUtils.fromZNRecord(stored))),
            "Automatic migration would lose stored table config fields: %s", tableNameWithType);
      } catch (IOException e) {
        throw new IllegalStateException("Failed to check stored table config: " + tableNameWithType, e);
      }
    }
    TableConfig existingTableConfig = getTableConfig(tableNameWithType);
    return prepareExistingTableConfigUpdate(tableConfig, existingTableConfig, force);
  }

  private TableConfig prepareExistingTableConfigUpdate(TableConfig tableConfig,
      @Nullable TableConfig existingTableConfig, boolean force)
      throws TableConfigBackwardIncompatibleException {
    if (existingTableConfig != null) {
      if (existingTableConfig.isMaterializedView() && tableConfig.isMaterializedView()) {
        MaterializedViewDdlHandler handler = DdlCompiler.getMaterializedViewDdlHandler();
        existingTableConfig = handler.normalizeRefreshTask(existingTableConfig);
        tableConfig = handler.normalizeRefreshTask(tableConfig);
      }
      List<String> violations = TableConfigUtils.validateBackwardCompatibility(tableConfig, existingTableConfig);
      if (!violations.isEmpty()) {
        String tableName = tableConfig.getTableName();
        if (force && !existingTableConfig.isMaterializedView() && !tableConfig.isMaterializedView()) {
          LOGGER.warn("Forcing a config update for table: {} with violations: {}."
              + "This may cause data inconsistencies or data loss. Be cautious during compactions, and "
              + "pause consumption beforehand and disable SNAPSHOT mode in upsertConfig and restart for the changes"
              + " to kick in. If in doubt, recreate the table with the new configuration.", tableName, violations);
        } else {
          throw new TableConfigBackwardIncompatibleException(String.format(
              "Failed to update table '%s': Cannot modify %s as it may lead to data inconsistencies. "
                  + "Please create a new table instead.", tableName, violations));
        }
      }
    }
    return tableConfig;
  }

  private void applyExistingTableConfigUpdate(TableConfig tableConfig) {
    String tableNameWithType = tableConfig.getTableName();
    // Update IdealState replication
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    Preconditions.checkArgument(idealState != null,
        "Ideal state is not present for the table " + tableNameWithType + ". "
            + "Its possible due to ongoing/incomplete table deletion. "
            + "Please re-trigger the table delete operation to clean it up and recreate the table");
    String replicationConfigured = Integer.toString(tableConfig.getReplication());
    if (!idealState.getReplicas().equals(replicationConfigured)) {
      HelixHelper.updateIdealState(_helixZkManager, tableNameWithType, is -> {
        assert is != null;
        is.setReplicas(replicationConfigured);
        return is;
      }, RetryPolicies.exponentialBackoffRetryPolicy(5, 1000L, 1.2f));
    }

    // Assign instances
    assignInstances(tableConfig, false);

    // Refresh brokers and servers so in-memory table config caches observe the update.
    sendTableConfigRefreshMessage(tableNameWithType);
    sendTableConfigSchemaRefreshMessage(tableNameWithType);
  }

  /// Automatic migration must not discard fields understood by another version or a plugin. Added defaults are
  /// harmless, but every stored value (including empty containers and extra ZNRecord fields) must survive parsing.
  private static boolean preservesStoredRecord(ZNRecord stored, ZNRecord roundTripped) {
    return Objects.equals(stored.getId(), roundTripped.getId())
        && Arrays.equals(stored.getRawPayload(), roundTripped.getRawPayload())
        && preservesStoredJson(JsonUtils.objectToJsonNode(stored.getSimpleFields()),
            JsonUtils.objectToJsonNode(roundTripped.getSimpleFields()))
        && preservesStoredJson(JsonUtils.objectToJsonNode(stored.getMapFields()),
            JsonUtils.objectToJsonNode(roundTripped.getMapFields()))
        && preservesStoredJson(JsonUtils.objectToJsonNode(stored.getListFields()),
            JsonUtils.objectToJsonNode(roundTripped.getListFields()));
  }

  private static boolean preservesStoredJson(JsonNode stored, @Nullable JsonNode roundTripped) {
    if (stored.equals(roundTripped)) {
      return true;
    }
    if (roundTripped == null) {
      return false;
    }
    if (stored.isObject()) {
      if (!roundTripped.isObject()) {
        return false;
      }
      for (Map.Entry<String, JsonNode> field : stored.properties()) {
        if (!preservesStoredJson(field.getValue(), roundTripped.get(field.getKey()))) {
          return false;
        }
      }
      return true;
    }
    if (stored.isArray()) {
      if (!roundTripped.isArray() || stored.size() != roundTripped.size()) {
        return false;
      }
      for (int i = 0; i < stored.size(); i++) {
        if (!preservesStoredJson(stored.get(i), roundTripped.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (stored.isTextual() && roundTripped.isTextual()) {
      try {
        return preservesStoredJson(JsonUtils.stringToJsonNode(stored.textValue()),
            JsonUtils.stringToJsonNode(roundTripped.textValue()));
      } catch (IOException e) {
        return false;
      }
    }
    return false;
  }

  public void deleteUser(String username) {
    ZKMetadataProvider.removeUserConfigFromPropertyStore(_propertyStore, username);
    LOGGER.info("Deleting user{}: Removed from user resouces", username);
    LOGGER.info("Deleting user{} finished", username);
  }

  public void deleteOfflineTable(String tableName) {
    deleteOfflineTable(tableName, null);
  }

  public void deleteOfflineTable(String tableName, @Nullable String retentionPeriod) {
    deleteTable(tableName, TableType.OFFLINE, retentionPeriod);
  }

  public void deleteRealtimeTable(String tableName) {
    deleteRealtimeTable(tableName, null);
  }

  public void deleteRealtimeTable(String tableName, @Nullable String retentionPeriod) {
    deleteTable(tableName, TableType.REALTIME, retentionPeriod);
  }

  public void deleteTable(String tableName, TableType tableType, @Nullable String retentionPeriod) {
    String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(tableName);
    LOGGER.info("Deleting table {}: Start", tableNameWithType);

    // Block the delete when materialized views depend on this base table. Orphaning an MV
    // leaves its runtime znode pointing at a base that no longer exists; the MV's task
    // generator would then fail forever on every cycle, and the broker rewrite engine (PR 2)
    // would keep serving the now-orphaned MV partitions as if the base were intact — silent
    // stale data. Force the operator to drop dependent MVs first.
    MaterializedViewConsistencyManager mvMgr = _materializedViewConsistencyManager;
    if (mvMgr != null) {
      String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
      List<String> dependentMVs = new ArrayList<>(mvMgr.getDependentMaterializedViews(rawTableName));
      // Don't block when the table being dropped IS an MV (self-reference impossible, but the
      // index entry exists for MVs over MVs — currently unsupported, but the guard is cheap).
      dependentMVs.remove(tableNameWithType);
      if (!dependentMVs.isEmpty()) {
        throw new IllegalStateException(String.format(
            "Cannot delete table '%s': %d materialized view(s) depend on it: %s. "
                + "Drop the dependent materialized views first.", tableNameWithType, dependentMVs.size(),
            dependentMVs));
      }
    }

    // Remove the table from brokerResource
    HelixHelper.removeResourceFromBrokerIdealState(_helixZkManager, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed from broker resource", tableNameWithType);

    // Delete the table on servers
    deleteTableOnServers(tableNameWithType);

    // Remove ideal state
    _helixDataAccessor.removeProperty(_keyBuilder.idealStates(tableNameWithType));
    LOGGER.info("Deleting table {}: Removed ideal state", tableNameWithType);

    // Remove all stored segments for the table
    Long retentionPeriodMs = retentionPeriod != null ? TimeUtils.convertPeriodToMillis(retentionPeriod) : null;
    _segmentDeletionManager.removeSegmentsFromStoreInBatch(tableNameWithType,
        getSegmentsFromPropertyStore(tableNameWithType), retentionPeriodMs);
    LOGGER.info("Deleting table {}: Removed stored segments", tableNameWithType);

    // Remove segment metadata
    ZKMetadataProvider.removeResourceSegmentsFromPropertyStore(_propertyStore, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed segment metadata", tableNameWithType);

    // Remove COMMITTING segment list
    if (tableType == TableType.REALTIME) {
      if (ZKMetadataProvider.removePauselessDebugMetadata(_propertyStore, tableNameWithType)) {
        LOGGER.info("Deleting table {}: Removed pauseless debug metadata", tableNameWithType);
      } else {
        LOGGER.info("Deleting table {}: Failed to remove pauseless debug metadata.", tableNameWithType);
      }
    }

    // Remove instance partitions
    if (tableType == TableType.OFFLINE) {
      InstancePartitionsUtils.removeInstancePartitions(_propertyStore, tableNameWithType);
    } else {
      String rawTableName = TableNameBuilder.extractRawTableName(tableName);
      InstancePartitionsUtils.removeInstancePartitions(_propertyStore,
          InstancePartitionsType.CONSUMING.getInstancePartitionsName(rawTableName));
      InstancePartitionsUtils.removeInstancePartitions(_propertyStore,
          InstancePartitionsType.COMPLETED.getInstancePartitionsName(rawTableName));
    }
    LOGGER.info("Deleting table {}: Removed instance partitions", tableNameWithType);

    // Remove tier instance partitions
    InstancePartitionsUtils.removeTierInstancePartitions(_propertyStore, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed tier instance partitions", tableNameWithType);

    // Remove segment lineage
    SegmentLineageAccessHelper.deleteSegmentLineage(_propertyStore, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed segment lineage", tableNameWithType);

    // Remove task related metadata
    MinionTaskMetadataUtils.deleteTaskMetadata(_propertyStore, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed all minion task metadata", tableNameWithType);

    // Remove materialized view metadata (if any) and unregister from consistency manager
    notifyMaterializedViewConsistencyManagerForTableDrop(tableNameWithType);
    try {
      MaterializedViewDefinitionMetadataUtils.delete(_propertyStore, tableNameWithType);
      LOGGER.info("Deleting table {}: Removed MV definition metadata", tableNameWithType);
    } catch (Exception e) {
      LOGGER.debug("Deleting table {}: No MV definition metadata to remove or removal failed", tableNameWithType, e);
    }
    try {
      MaterializedViewRuntimeMetadataUtils.delete(_propertyStore, tableNameWithType);
      LOGGER.info("Deleting table {}: Removed MV runtime metadata", tableNameWithType);
    } catch (Exception e) {
      LOGGER.debug("Deleting table {}: No MV runtime metadata to remove or removal failed", tableNameWithType, e);
    }

    // Remove table config
    // NOTE: This should always be the last step for deletion to avoid race condition in table re-create
    ZKMetadataProvider.removeResourceConfigFromPropertyStore(_propertyStore, tableNameWithType);
    LOGGER.info("Deleting table {}: Removed table config", tableNameWithType);

    LOGGER.info("Deleting table {}: Finish", tableNameWithType);
  }

  /// Deletes the logical table.
  /// @param tableName The logical table name
  /// @return True if the logical table was deleted, false otherwise
  public boolean deleteLogicalTableConfig(String tableName) {
    LOGGER.info("Deleting logical table {}: Start", tableName);
    if (!ZKMetadataProvider.isLogicalTableExists(_propertyStore, tableName)) {
      throw new ControllerApplicationException(LOGGER, "Logical table: " + tableName + " does not exists.",
          Response.Status.NOT_FOUND);
    }

    LOGGER.info("Deleting logical table {}: Removing BrokerResource for logical table", tableName);
    HelixHelper.updateIdealState(_helixZkManager, Helix.BROKER_RESOURCE_INSTANCE, is -> {
      assert is != null;
      is.getRecord().getMapFields().remove(tableName);
      return is;
    });

    LOGGER.info("Deleting logical table {}: Removing logical table config from the property store", tableName);
    String propertyStorePath = ZKMetadataProvider.constructPropertyStorePathForLogical(tableName);
    boolean result = _propertyStore.remove(propertyStorePath, AccessOption.PERSISTENT);

    LOGGER.info("Deleted logical table {}: Successfully deleted table", tableName);
    return result;
  }

  /// Toggles the state (ONLINE|OFFLINE|DROP) of the given table.
  public PinotResourceManagerResponse toggleTableState(String tableNameWithType, StateType stateType) {
    if (!hasTable(tableNameWithType)) {
      return PinotResourceManagerResponse.failure("Table: " + tableNameWithType + " not found");
    }
    switch (stateType) {
      case ENABLE:
        _helixAdmin.enableResource(_helixClusterName, tableNameWithType, true);
        // Reset segments in ERROR state
        boolean resetSuccessful = false;
        try {
          _helixAdmin.resetResource(_helixClusterName, List.of(tableNameWithType));
          resetSuccessful = true;
        } catch (HelixException e) {
          LOGGER.warn("Caught exception while resetting resource: {}", tableNameWithType, e);
        }
        return PinotResourceManagerResponse.success(
            "Table: " + tableNameWithType + " enabled (reset success = " + resetSuccessful + ")");
      case DISABLE:
        _helixAdmin.enableResource(_helixClusterName, tableNameWithType, false);
        return PinotResourceManagerResponse.success("Table: " + tableNameWithType + " disabled");
      case DROP:
        TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
        if (tableType == TableType.OFFLINE) {
          deleteOfflineTable(tableNameWithType);
        } else {
          deleteRealtimeTable(tableNameWithType);
        }
        return PinotResourceManagerResponse.success("Table: " + tableNameWithType + " dropped");
      default:
        throw new IllegalStateException();
    }
  }

  public LogicalTableConfig getLogicalTableConfig(String tableName) {
    return ZKMetadataProvider.getLogicalTableConfig(_propertyStore, tableName);
  }

  /// Returns all logical table names in the cluster regardless of their database name.
  /// @return List of logical table names
  public List<String> getAllLogicalTableNames() {
    List<String> logicalTableNames = _propertyStore.getChildNames(
        PinotHelixPropertyStoreZnRecordProvider.forLogicalTable(_propertyStore).getRelativePath(),
        AccessOption.PERSISTENT);
    return logicalTableNames != null ? logicalTableNames : List.of();
  }

  /// Returns all logical table names in the cluster that belong to the given database.
  /// @param databaseName The name of the database
  /// @return List of logical table names that belong to the given database
  public List<String> getAllLogicalTableNames(String databaseName) {
    return getAllLogicalTableNames().stream()
        .filter(tableName -> DatabaseUtils.isPartOfDatabase(tableName, databaseName))
        .collect(Collectors.toList());
  }

  /// Returns the ZK metdata for the given jobId and jobType
  /// @param jobId the id of the job
  /// @param jobType the type of the job to figure out where job metadata is kept in ZK
  /// @return Map representing the job's ZK properties
  @Nullable
  public Map<String, String> getControllerJobZKMetadata(String jobId, ControllerJobType jobType) {
    String jobResourcePath = ZKMetadataProvider.constructPropertyStorePathForControllerJob(jobType.name());
    ZNRecord jobsZnRecord = _propertyStore.get(jobResourcePath, null, AccessOption.PERSISTENT);
    return jobsZnRecord != null ? jobsZnRecord.getMapFields().get(jobId) : null;
  }

  /// Returns a Map of jobId to job's ZK metadata that passes the checker, like for specific tables.
  /// @return A Map of jobId to job properties
  public Map<String, Map<String, String>> getAllJobs(Set<ControllerJobType> jobTypes,
      Predicate<Map<String, String>> jobMetadataChecker) {
    return ControllerZkHelixUtils.getAllControllerJobs(jobTypes, jobMetadataChecker, _propertyStore);
  }

  /// Adds a new reload segment job metadata into ZK
  /// @param tableNameWithType Table for which job is to be added
  /// @param segmentNames Name of the segments being reloaded, separated by comma
  /// @param instanceName Name of the instance done the segment reloading, optional.
  /// @param jobId job's UUID
  /// @param jobSubmissionTimeMs time at which the job was submitted
  /// @param numMessagesSent number of messages that were sent to servers. Saved as metadata
  /// @return boolean representing success / failure of the ZK write step
  public boolean addNewReloadSegmentJob(String tableNameWithType, String segmentNames, @Nullable String instanceName,
      String jobId, long jobSubmissionTimeMs, int numMessagesSent) {
    return addNewReloadSegmentJob(tableNameWithType, segmentNames, instanceName, jobId, jobSubmissionTimeMs,
        numMessagesSent, null);
  }

  /// Adds a new reload segment job metadata into ZK
  /// @param tableNameWithType Table for which job is to be added
  /// @param segmentNames Name of the segments being reloaded, separated by comma
  /// @param instanceName Name of the instance doing the segment reloading, optional.
  /// @param jobId job's UUID
  /// @param jobSubmissionTimeMs time at which the job was submitted
  /// @param numMessagesSent number of messages that were sent to servers. Saved as metadata
  /// @param instanceToSegmentsMapJson exact instance-to-segments mapping targeted by the job, optional.
  /// @return boolean representing success / failure of the ZK write step
  public boolean addNewReloadSegmentJob(String tableNameWithType, String segmentNames, @Nullable String instanceName,
      String jobId, long jobSubmissionTimeMs, int numMessagesSent, @Nullable String instanceToSegmentsMapJson) {
    Map<String, String> jobMetadata = new HashMap<>();
    jobMetadata.put(CommonConstants.ControllerJob.JOB_ID, jobId);
    jobMetadata.put(CommonConstants.ControllerJob.TABLE_NAME_WITH_TYPE, tableNameWithType);
    jobMetadata.put(CommonConstants.ControllerJob.JOB_TYPE, ControllerJobTypes.RELOAD_SEGMENT.name());
    jobMetadata.put(CommonConstants.ControllerJob.SUBMISSION_TIME_MS, Long.toString(jobSubmissionTimeMs));
    jobMetadata.put(CommonConstants.ControllerJob.MESSAGE_COUNT, Integer.toString(numMessagesSent));
    jobMetadata.put(CommonConstants.ControllerJob.SEGMENT_RELOAD_JOB_SEGMENT_NAME, segmentNames);
    if (instanceName != null) {
      jobMetadata.put(CommonConstants.ControllerJob.SEGMENT_RELOAD_JOB_INSTANCE_NAME, instanceName);
    }
    if (instanceToSegmentsMapJson != null) {
      jobMetadata.put(CommonConstants.ControllerJob.SEGMENT_RELOAD_JOB_INSTANCE_TO_SEGMENTS_MAP,
          instanceToSegmentsMapJson);
    }
    return addControllerJobToZK(jobId, jobMetadata, ControllerJobTypes.RELOAD_SEGMENT);
  }

  /// Adds a new reload segment job metadata into ZK
  /// @param tableNameWithType Table for which job is to be added
  /// @param instanceName Name of the instance done the segment reloading, optional.
  /// @param jobId job's UUID
  /// @param jobSubmissionTimeMs time at which the job was submitted
  /// @param numberOfMessagesSent number of messages that were sent to servers. Saved as metadata
  /// @return boolean representing success / failure of the ZK write step
  public boolean addNewReloadAllSegmentsJob(String tableNameWithType, @Nullable String instanceName, String jobId,
      long jobSubmissionTimeMs, int numberOfMessagesSent) {
    Map<String, String> jobMetadata = new HashMap<>();
    jobMetadata.put(CommonConstants.ControllerJob.JOB_ID, jobId);
    jobMetadata.put(CommonConstants.ControllerJob.TABLE_NAME_WITH_TYPE, tableNameWithType);
    jobMetadata.put(CommonConstants.ControllerJob.JOB_TYPE, ControllerJobTypes.RELOAD_SEGMENT.name());
    jobMetadata.put(CommonConstants.ControllerJob.SUBMISSION_TIME_MS, Long.toString(jobSubmissionTimeMs));
    jobMetadata.put(CommonConstants.ControllerJob.MESSAGE_COUNT, Integer.toString(numberOfMessagesSent));
    if (instanceName != null) {
      jobMetadata.put(CommonConstants.ControllerJob.SEGMENT_RELOAD_JOB_INSTANCE_NAME, instanceName);
    }
    return addControllerJobToZK(jobId, jobMetadata, ControllerJobTypes.RELOAD_SEGMENT);
  }

  public boolean addNewForceCommitJob(String tableNameWithType, String jobId, long jobSubmissionTimeMs,
      Set<String> consumingSegmentsCommitted)
      throws JsonProcessingException {
    Map<String, String> jobMetadata = new HashMap<>();
    jobMetadata.put(CommonConstants.ControllerJob.JOB_ID, jobId);
    jobMetadata.put(CommonConstants.ControllerJob.TABLE_NAME_WITH_TYPE, tableNameWithType);
    jobMetadata.put(CommonConstants.ControllerJob.JOB_TYPE, ControllerJobTypes.FORCE_COMMIT.name());
    jobMetadata.put(CommonConstants.ControllerJob.SUBMISSION_TIME_MS, Long.toString(jobSubmissionTimeMs));
    jobMetadata.put(CommonConstants.ControllerJob.CONSUMING_SEGMENTS_FORCE_COMMITTED_LIST,
        JsonUtils.objectToString(consumingSegmentsCommitted));
    return addControllerJobToZK(jobId, jobMetadata, ControllerJobTypes.FORCE_COMMIT);
  }

  /// Adds a new job metadata for controller job like table rebalance or reload into ZK
  /// @param jobId job's UUID
  /// @param jobMetadata the job metadata
  /// @param jobType the type of the job to figure out where job metadata is kept in ZK
  /// @return boolean representing success / failure of the ZK write step
  public boolean addControllerJobToZK(String jobId, Map<String, String> jobMetadata, ControllerJobType jobType) {
    return addControllerJobToZK(jobId, jobMetadata, jobType, prev -> true);
  }

  /// Adds a new job metadata for controller job like table rebalance or reload into ZK
  /// @param jobId job's UUID
  /// @param jobMetadata the job metadata
  /// @param jobType the type of the job to figure out where job metadata is kept in ZK
  /// @param prevJobMetadataChecker an additional check to see if there's a need to update
  /// @return boolean representing success / failure of the ZK write step
  public boolean addControllerJobToZK(String jobId, Map<String, String> jobMetadata, ControllerJobType jobType,
      Predicate<Map<String, String>> prevJobMetadataChecker) {
    return ControllerZkHelixUtils.addControllerJobToZK(_propertyStore, jobId, jobMetadata, jobType,
        prevJobMetadataChecker);
  }

  /// Update existing job metadata belong to the table
  /// @param tableNameWithType whose job metadata to be updated
  /// @param jobType the type of the job to figure out where job metadata is kept in ZK
  /// @param updater to modify the job metadata in place
  /// @return boolean representing success / failure of the ZK write step
  public boolean updateJobsForTable(String tableNameWithType, ControllerJobType jobType,
      Consumer<Map<String, String>> updater) {
    String jobResourcePath = ZKMetadataProvider.constructPropertyStorePathForControllerJob(jobType.name());
    Stat stat = new Stat();
    ZNRecord jobsZnRecord = _propertyStore.get(jobResourcePath, stat, AccessOption.PERSISTENT);
    if (jobsZnRecord == null) {
      return true;
    }
    Map<String, Map<String, String>> jobMetadataMap = jobsZnRecord.getMapFields();
    for (Map<String, String> jobMetadata : jobMetadataMap.values()) {
      if (jobMetadata.get(CommonConstants.ControllerJob.TABLE_NAME_WITH_TYPE).equals(tableNameWithType)) {
        updater.accept(jobMetadata);
      }
    }
    jobsZnRecord.setMapFields(jobMetadataMap);
    return _propertyStore.set(jobResourcePath, jobsZnRecord, stat.getVersion(), AccessOption.PERSISTENT);
  }

  @VisibleForTesting
  public void addNewSegment(String tableNameWithType, SegmentMetadata segmentMetadata, String downloadUrl) {
    TableConfig tableConfig = getTableConfig(tableNameWithType);
    Preconditions.checkState(tableConfig != null, "Failed to find table config for table: " + tableNameWithType);

    // NOTE: must first set the segment ZK metadata before assigning segment to instances because segment assignment
    // might need them to determine the partition of the segment, and server will need them to download the segment
    SegmentZKMetadata segmentZKMetadata =
        SegmentZKMetadataUtils.createSegmentZKMetadata(tableNameWithType, segmentMetadata, downloadUrl, null, -1);

    // Update segment tier to support direct assignment for multiple data directories
    if (needTieredSegmentAssignment(tableConfig)) {
      updateSegmentTargetTier(tableNameWithType, segmentZKMetadata, getSortedTiers(tableConfig));
    }

    String segmentName = segmentMetadata.getName();
    Preconditions.checkState(createSegmentZkMetadata(tableNameWithType, segmentZKMetadata),
        "Failed to create ZK metadata for table: " + tableNameWithType + ", segment: " + segmentName);
    LOGGER.info("Added segment: {} of table: {} to property store", segmentName, tableNameWithType);

    assignSegment(tableConfig, segmentZKMetadata);
    // MV notify fires inside createSegmentZkMetadata above; no separate call needed here.
  }

  public boolean needTieredSegmentAssignment(TableConfig tableConfig) {
    return _enableTieredSegmentAssignment && CollectionUtils.isNotEmpty(tableConfig.getTierConfigsList());
  }

  public List<Tier> getSortedTiers(TableConfig tableConfig) {
    return TierConfigUtils.getSortedTiersForStorageType(tableConfig.getTierConfigsList(),
        TierFactory.PINOT_SERVER_STORAGE_TYPE);
  }

  public void assignSegment(TableConfig tableConfig, SegmentZKMetadata segmentZKMetadata) {
    String tableNameWithType = tableConfig.getTableName();
    String segmentName = segmentZKMetadata.getSegmentName();

    // Assign instances for the segment and add it into IdealState
    try {
      Map<InstancePartitionsType, InstancePartitions> instancePartitionsMap;
      // TODO: Support direct tier assignment for UPLOADED real-time segments
      if (TableNameBuilder.isOfflineTableResource(tableNameWithType)) {
        instancePartitionsMap = getInstancePartitionsMap(tableConfig, segmentZKMetadata.getTier());
      } else {
        instancePartitionsMap = fetchOrComputeInstancePartitions(tableNameWithType, tableConfig);
      }

      SegmentAssignment segmentAssignment = SegmentAssignmentFactory.getSegmentAssignment(_helixZkManager, tableConfig);
      HelixHelper.updateIdealState(_helixZkManager, tableNameWithType, idealState -> {
        assert idealState != null;
        Map<String, Map<String, String>> currentAssignment = idealState.getRecord().getMapFields();
        if (currentAssignment.containsKey(segmentName)) {
          LOGGER.warn("Segment: {} already exists in the IdealState for table: {}, do not update", segmentName,
              tableNameWithType);
        } else {
          List<String> assignedInstances =
              segmentAssignment.assignSegment(segmentName, idealState, instancePartitionsMap);
          LOGGER.info("Assigning segment: {} to instances: {} for table: {}", segmentName, assignedInstances,
              tableNameWithType);
          currentAssignment.put(segmentName,
              SegmentAssignmentUtils.getInstanceStateMap(assignedInstances, SegmentStateModel.ONLINE));
        }
        return idealState;
      });
      LOGGER.info("Added segment: {} to IdealState for table: {}", segmentName, tableNameWithType);
    } catch (Exception e) {
      LOGGER.error(
          "Caught exception while adding segment: {} to IdealState for table: {}, deleting segment ZK metadata",
          segmentName, tableNameWithType, e);
      if (removeSegmentZKMetadata(tableNameWithType, segmentName)) {
        LOGGER.info("Deleted segment ZK metadata for segment: {} of table: {}", segmentName, tableNameWithType);
      } else {
        LOGGER.error("Failed to deleted segment ZK metadata for segment: {} of table: {}", segmentName,
            tableNameWithType);
      }
      throw e;
    }
  }

  private Map<InstancePartitionsType, InstancePartitions> getInstancePartitionsMap(TableConfig tableConfig,
      @Nullable String tierName) {
    if (tierName != null) {
      assert tableConfig.getTierConfigsList() != null;
      Tier tier = TierConfigUtils.getTier(tableConfig.getTierConfigsList(), tierName);
      InstancePartitions tieredInstancePartitions =
          TierConfigUtils.getTieredInstancePartitions(tableConfig, tier, _helixZkManager);
      return Map.of(InstancePartitionsType.OFFLINE, tieredInstancePartitions);
    } else {
      return fetchOrComputeInstancePartitions(tableConfig.getTableName(), tableConfig);
    }
  }

  // Assign a list of segments in batch mode
  public void assignSegments(TableConfig tableConfig, Map<String, SegmentZKMetadata> segmentZKMetadataMap) {
    String tableNameWithType = tableConfig.getTableName();
    Set<String> segments = segmentZKMetadataMap.keySet();

    try {
      Map<InstancePartitionsType, InstancePartitions> nonTierInstancePartitionsMap;
      Map<String, Map<InstancePartitionsType, InstancePartitions>> tierToInstancePartitionsMap;

      // Initialize tier information only in case direct tier assignment is configured
      // TODO: Support direct tier assignment for UPLOADED real-time segments
      if (needTieredSegmentAssignment(tableConfig) && TableNameBuilder.isOfflineTableResource(tableNameWithType)) {
        nonTierInstancePartitionsMap = null;
        tierToInstancePartitionsMap = new HashMap<>();
        for (Map.Entry<String, SegmentZKMetadata> entry : segmentZKMetadataMap.entrySet()) {
          SegmentZKMetadata segmentZKMetadata = entry.getValue();
          tierToInstancePartitionsMap.computeIfAbsent(segmentZKMetadata.getTier(),
              k -> getInstancePartitionsMap(tableConfig, k));
        }
      } else {
        nonTierInstancePartitionsMap = fetchOrComputeInstancePartitions(tableNameWithType, tableConfig);
        tierToInstancePartitionsMap = null;
      }

      SegmentAssignment segmentAssignment = SegmentAssignmentFactory.getSegmentAssignment(_helixZkManager, tableConfig);
      long segmentAssignmentStartMs = System.currentTimeMillis();
      HelixHelper.updateIdealState(_helixZkManager, tableNameWithType, idealState -> {
        assert idealState != null;
        Map<String, Map<String, String>> currentAssignment = idealState.getRecord().getMapFields();
        for (Map.Entry<String, SegmentZKMetadata> entry : segmentZKMetadataMap.entrySet()) {
          String segmentName = entry.getKey();
          SegmentZKMetadata segmentZKMetadata = entry.getValue();
          if (currentAssignment.containsKey(segmentName)) {
            LOGGER.warn("Segment: {} already exists in the IdealState for table: {}, do not update", segmentName,
                tableNameWithType);
          } else {
            Map<InstancePartitionsType, InstancePartitions> instancePartitionsMap;
            if (nonTierInstancePartitionsMap != null) {
              instancePartitionsMap = nonTierInstancePartitionsMap;
            } else {
              instancePartitionsMap = tierToInstancePartitionsMap.get(segmentZKMetadata.getTier());
            }
            List<String> assignedInstances =
                segmentAssignment.assignSegment(segmentName, idealState, instancePartitionsMap);
            LOGGER.info("Assigning segment: {} to instances: {} for table: {}", segmentName, assignedInstances,
                tableNameWithType);
            currentAssignment.put(segmentName,
                SegmentAssignmentUtils.getInstanceStateMap(assignedInstances, SegmentStateModel.ONLINE));
          }
        }
        return idealState;
      });
      LOGGER.info("Added {} segments: {} to IdealState for table: {} in {} ms", segmentZKMetadataMap.size(), segments,
          tableNameWithType, System.currentTimeMillis() - segmentAssignmentStartMs);
    } catch (Exception e) {
      LOGGER.error(
          "Caught exception while adding segments: {} to IdealState for table: {}, deleting segments ZK metadata",
          segments, tableNameWithType, e);
      for (String segmentName : segments) {
        if (removeSegmentZKMetadata(tableNameWithType, segmentName)) {
          LOGGER.info("Deleted segment ZK metadata for segment: {} of table: {}", segmentName, tableNameWithType);
        } else {
          LOGGER.error("Failed to delete segment ZK metadata for segment: {} of table: {}", segmentName,
              tableNameWithType);
        }
      }
      throw e;
    }
  }

  /// Fetches or computes the default instance partitions for non-consuming segments.
  private Map<InstancePartitionsType, InstancePartitions> fetchOrComputeInstancePartitions(String tableNameWithType,
      TableConfig tableConfig) {
    InstancePartitionsType instancePartitionsType;
    if (TableNameBuilder.isOfflineTableResource(tableNameWithType)) {
      instancePartitionsType = InstancePartitionsType.OFFLINE;
    } else {
      if (tableConfig.isUpsertEnabled()) {
        // For upsert table, always use CONSUMING type to ensure all segments of the same partition are assigned to the
        // same servers
        instancePartitionsType = InstancePartitionsType.CONSUMING;
      } else {
        // For non-upsert table, use COMPLETED instance partitions if exists
        InstancePartitions instancePartitions = InstancePartitionsUtils.fetchInstancePartitions(_propertyStore,
            InstancePartitionsUtils.getInstancePartitionsName(tableNameWithType, InstancePartitionsType.COMPLETED));
        if (instancePartitions != null) {
          return Map.of(InstancePartitionsType.COMPLETED, instancePartitions);
        }
        // Use COMPLETED type when completed tag override is configured
        TagOverrideConfig tagOverrideConfig = tableConfig.getTenantConfig().getTagOverrideConfig();
        if (tagOverrideConfig != null && tagOverrideConfig.getRealtimeCompleted() != null) {
          instancePartitionsType = InstancePartitionsType.COMPLETED;
        } else {
          instancePartitionsType = InstancePartitionsType.CONSUMING;
        }
      }
    }
    return Map.of(instancePartitionsType,
        InstancePartitionsUtils.fetchOrComputeInstancePartitions(_helixZkManager, tableConfig, instancePartitionsType));
  }

  public Object getLineageUpdaterLock(String tableNameWithType) {
    return _lineageUpdaterLocks[(tableNameWithType.hashCode() & Integer.MAX_VALUE) % _lineageUpdaterLocks.length];
  }

  @Nullable
  public ZNRecord getSegmentMetadataZnRecord(String tableNameWithType, String segmentName) {
    return ZKMetadataProvider.getZnRecord(_propertyStore,
        ZKMetadataProvider.constructPropertyStorePathForSegment(tableNameWithType, segmentName));
  }

  /// Creates a new SegmentZkMetadata entry. This call is atomic and ensures that only of the create calls succeeds.
  ///
  /// @param tableNameWithType
  /// @param segmentZKMetadata
  /// @return
  public boolean createSegmentZkMetadata(String tableNameWithType, SegmentZKMetadata segmentZKMetadata) {
    boolean created = ZKMetadataProvider.createSegmentZkMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
    if (created) {
      // Notify the MV consistency manager so any partition of a dependent MV that overlaps the
      // new segment's time range is marked STALE.  This hook covers the OFFLINE segment-upload
      // paths that route through `ZKOperator.processNewSegment` (REST `/segments` upload) and
      // the legacy `addNewSegment` helper.
      //
      // NOTE: the LLC realtime-segment-commit path (`PinotLLCRealtimeSegmentManager
      // .persistSegmentZKMetadata`) writes directly via `_propertyStore.set` and does NOT
      // route through this method.  `MaterializedViewAnalyzer.validateSourceTable` rejects
      // REALTIME source tables at create time precisely because of this gap; if/when realtime
      // sources are supported in a later PR the LLC commit path must also gain a notify hook.
      notifyMaterializedViewConsistencyManager(tableNameWithType, segmentZKMetadata.getStartTimeMs(),
          segmentZKMetadata.getEndTimeMs());
    }
    return created;
  }

  public boolean updateZkMetadata(String tableNameWithType, SegmentZKMetadata segmentZKMetadata, int expectedVersion) {
    boolean updated =
        ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata, expectedVersion);
    if (updated) {
      // Segment metadata updates (e.g. refresh, CRC change) may shift the segment's time range
      // or replace its content.  Notify so MV partitions that overlap pick up STALE.
      notifyMaterializedViewConsistencyManager(tableNameWithType, segmentZKMetadata.getStartTimeMs(),
          segmentZKMetadata.getEndTimeMs());
    }
    return updated;
  }

  public boolean updateZkMetadata(String tableNameWithType, SegmentZKMetadata segmentZKMetadata) {
    boolean updated = ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
    if (updated) {
      notifyMaterializedViewConsistencyManager(tableNameWithType, segmentZKMetadata.getStartTimeMs(),
          segmentZKMetadata.getEndTimeMs());
    }
    return updated;
  }

  public boolean removeSegmentZKMetadata(String tableNameWithType, String segmentName) {
    return ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, tableNameWithType, segmentName);
  }

  /// Delete the table on servers by sending table deletion messages.
  private void deleteTableOnServers(String tableNameWithType) {
    LOGGER.info("Sending delete table messages for table: {}", tableNameWithType);
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    TableDeletionMessage message = new TableDeletionMessage(tableNameWithType);
    int numMessagesSent = MessagingServiceUtils.send(messagingService, message, tableNameWithType);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} delete table messages for table: {}", numMessagesSent, tableNameWithType);
    } else {
      LOGGER.warn("No delete table message sent for table: {}", tableNameWithType);
    }
  }

  public void updateZkTimeInterval(SegmentZKMetadata segmentZKMetadata, DateTimeFieldSpec timeColumnFieldSpec) {
    SegmentZKMetadataUtils.updateSegmentZKTimeInterval(segmentZKMetadata, timeColumnFieldSpec);
  }

  @VisibleForTesting
  public void refreshSegment(String tableNameWithType, SegmentMetadata segmentMetadata,
      SegmentZKMetadata segmentZKMetadata, int expectedVersion, String downloadUrl) {
    String segmentName = segmentMetadata.getName();

    // NOTE: Must first set the segment ZK metadata before trying to refresh because servers and brokers rely on segment
    // ZK metadata to refresh the segment (server will compare the segment ZK metadata with the local metadata to decide
    // whether to download the new segment; broker will update the segment partition info & time boundary based on the
    // segment ZK metadata)
    SegmentZKMetadataUtils.refreshSegmentZKMetadata(tableNameWithType, segmentZKMetadata, segmentMetadata, downloadUrl,
        null, -1);
    if (!ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata,
        expectedVersion)) {
      throw new RuntimeException(
          "Failed to update ZK metadata for segment: " + segmentName + " of table: " + tableNameWithType);
    }
    LOGGER.info("Updated segment: {} of table: {} to property store", segmentName, tableNameWithType);

    // Send a message to servers and brokers hosting the table to refresh the segment
    sendSegmentRefreshMessage(tableNameWithType, segmentName, true, true);
  }

  public Map<String, Integer> reloadSegments(String tableNameWithType, boolean forceDownload,
      Map<String, List<String>> instanceToSegmentsMap, String reloadJobId) {
    return reloadSegments(tableNameWithType, forceDownload, false, false, instanceToSegmentsMap, reloadJobId);
  }

  /// Sends reload messages for the given segments to their target instances. When `onlyIfNeeded` is true, servers
  /// reload only the segments whose loaded copy is out of date and skip the rest. When `repair` is true, servers
  /// rebuild the upsert metadata of each segment.
  public Map<String, Integer> reloadSegments(String tableNameWithType, boolean forceDownload, boolean onlyIfNeeded,
      boolean repair, Map<String, List<String>> instanceToSegmentsMap, String reloadJobId) {
    LOGGER.info("Sending reload messages for table: {} with forceDownload: {}, onlyIfNeeded: {}, repair: {}, and "
        + "instanceToSegmentsMap: {}", tableNameWithType, forceDownload, onlyIfNeeded, repair, instanceToSegmentsMap);

    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    Map<String, Integer> instanceMsgInfoMap = new HashMap<>();
    for (Map.Entry<String, List<String>> entry : instanceToSegmentsMap.entrySet()) {
      String targetInstance = entry.getKey();
      SegmentReloadMessage message =
          new SegmentReloadMessage(tableNameWithType, entry.getValue(), forceDownload, onlyIfNeeded, repair,
              reloadJobId);
      int numMessagesSent =
          MessagingServiceUtils.send(messagingService, message, tableNameWithType, null, targetInstance);
      if (numMessagesSent > 0) {
        LOGGER.info("Sent {} reload messages to instance: {} for table: {}", numMessagesSent, targetInstance,
            tableNameWithType);
      } else {
        LOGGER.warn("No reload message sent to instance: {} for table: {}", targetInstance, tableNameWithType);
      }
      instanceMsgInfoMap.put(targetInstance, numMessagesSent);
    }
    return instanceMsgInfoMap;
  }

  public Pair<Integer, String> reloadAllSegments(String tableNameWithType, boolean forceDownload,
      @Nullable String targetInstance) {
    return reloadAllSegments(tableNameWithType, forceDownload, false, false, targetInstance);
  }

  /// Sends a reload message for all segments of the table. When `onlyIfNeeded` is true, servers reload only the
  /// segments whose loaded copy is out of date and skip the rest.
  public Pair<Integer, String> reloadAllSegments(String tableNameWithType, boolean forceDownload,
      boolean onlyIfNeeded, boolean repair, @Nullable String targetInstance) {
    LOGGER.info("Sending reload message for table: {} with forceDownload: {}, onlyIfNeeded: {}, repair: {}, and "
            + "target: {}", tableNameWithType, forceDownload, onlyIfNeeded, repair,
        targetInstance == null ? "every instance" : targetInstance);

    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    SegmentReloadMessage message =
        new SegmentReloadMessage(tableNameWithType, null, forceDownload, onlyIfNeeded, repair, null);
    int numMessagesSent =
        MessagingServiceUtils.send(messagingService, message, tableNameWithType, null, targetInstance);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} reload messages for table: {}", numMessagesSent, tableNameWithType);
    } else {
      LOGGER.warn("No reload message sent for table: {}", tableNameWithType);
    }

    return Pair.of(numMessagesSent, message.getReloadJobId());
  }

  public Pair<Integer, String> reloadSegment(String tableNameWithType, String segmentName, boolean forceDownload,
      @Nullable String targetInstance) {
    return reloadSegment(tableNameWithType, segmentName, forceDownload, false, false, targetInstance);
  }

  /// Sends a reload message for a single segment. When `onlyIfNeeded` is true, servers skip the reload if the loaded
  /// copy is already up to date.
  public Pair<Integer, String> reloadSegment(String tableNameWithType, String segmentName, boolean forceDownload,
      boolean onlyIfNeeded, boolean repair, @Nullable String targetInstance) {
    LOGGER.info("Sending reload message for segment: {} in table: {} with forceDownload: {}, onlyIfNeeded: {}, "
            + "repair: {}, and target: {}", segmentName, tableNameWithType, forceDownload, onlyIfNeeded, repair,
        targetInstance == null ? "every instance" : targetInstance);

    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    SegmentReloadMessage message =
        new SegmentReloadMessage(tableNameWithType, List.of(segmentName), forceDownload, onlyIfNeeded, repair, null);
    int numMessagesSent =
        MessagingServiceUtils.send(messagingService, message, tableNameWithType, segmentName, targetInstance);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} reload messages for segment: {} in table: {}", numMessagesSent, segmentName,
          tableNameWithType);
    } else {
      LOGGER.warn("No reload message sent for segment: {} in table: {}", segmentName, tableNameWithType);
    }

    return Pair.of(numMessagesSent, message.getReloadJobId());
  }

  /// Resets a segment. This operation invoke resetPartition via state transition message.
  public void resetSegment(String tableNameWithType, String segmentName, @Nullable String targetInstance) {
    IdealState idealState = getTableIdealState(tableNameWithType);
    Preconditions.checkState(idealState != null, "Could not find ideal state for table: %s", tableNameWithType);
    ExternalView externalView = getTableExternalView(tableNameWithType);
    Preconditions.checkState(externalView != null, "Could not find external view for table: %s", tableNameWithType);
    Set<String> instanceSet = parseInstanceSet(idealState, segmentName, targetInstance);
    Map<String, String> externalViewStateMap = externalView.getStateMap(segmentName);

    List<String> failedInstances = new ArrayList<>();
    for (String instance : instanceSet) {
      if (externalViewStateMap == null || SegmentStateModel.OFFLINE.equals(externalViewStateMap.get(instance))) {
        LOGGER.info("Skipping resetting for segment: {} of table: {} on instance: {}", segmentName, tableNameWithType,
            instance);
      } else {
        LOGGER.info("Resetting segment: {} of table: {} on instance: {}", segmentName, tableNameWithType, instance);
        resetPartitionAllState(instance, tableNameWithType, Set.of(segmentName), failedInstances);
      }
    }

    if (!failedInstances.isEmpty()) {
      throw new RuntimeException(
          "Reset segment failed for table: " + tableNameWithType + ", segment: " + segmentName + ", instances: "
              + failedInstances);
    }
  }

  /// Resets all segments or segments with Error state of a table. This operation invoke resetPartition via state
  /// transition message.
  public void resetSegments(String tableNameWithType, @Nullable String targetInstance, boolean errorSegmentsOnly) {
    IdealState idealState = getTableIdealState(tableNameWithType);
    Preconditions.checkState(idealState != null, "Could not find ideal state for table: %s", tableNameWithType);
    ExternalView externalView = getTableExternalView(tableNameWithType);
    Preconditions.checkState(externalView != null, "Could not find external view for table: %s", tableNameWithType);

    Map<String, Set<String>> instanceToResetSegmentsMap = new HashMap<>();
    Map<String, Set<String>> instanceToSkippedSegmentsMap = new HashMap<>();

    for (String segmentName : idealState.getPartitionSet()) {
      Set<String> instanceSet = parseInstanceSet(idealState, segmentName, targetInstance);
      Map<String, String> externalViewStateMap = externalView.getStateMap(segmentName);
      for (String instance : instanceSet) {
        if (errorSegmentsOnly) {
          if (externalViewStateMap != null && SegmentStateModel.ERROR.equals(externalViewStateMap.get(instance))) {
            instanceToResetSegmentsMap.computeIfAbsent(instance, i -> new HashSet<>()).add(segmentName);
          }
        } else {
          if (externalViewStateMap == null || SegmentStateModel.OFFLINE.equals(externalViewStateMap.get(instance))) {
            instanceToSkippedSegmentsMap.computeIfAbsent(instance, i -> new HashSet<>()).add(segmentName);
          } else {
            instanceToResetSegmentsMap.computeIfAbsent(instance, i -> new HashSet<>()).add(segmentName);
          }
        }
      }
    }

    if (instanceToResetSegmentsMap.isEmpty()) {
      LOGGER.info("No segments to reset for table: {}", tableNameWithType);
      return;
    }

    LOGGER.info("Resetting segments: {} of table: {}", instanceToResetSegmentsMap, tableNameWithType);

    List<String> failedInstances = new ArrayList<>();
    for (Map.Entry<String, Set<String>> entry : instanceToResetSegmentsMap.entrySet()) {
      resetPartitionAllState(entry.getKey(), tableNameWithType, entry.getValue(), failedInstances);
    }

    LOGGER.info("Reset segments for table {} finished. With the following segments skipped: {}", tableNameWithType,
        instanceToSkippedSegmentsMap);

    if (!failedInstances.isEmpty()) {
      throw new RuntimeException(
          "Reset segment failed for table: " + tableNameWithType + ", instances: " + failedInstances);
    }
  }

  /// Resets the replicas of the given segments that are in ERROR state, leaving the other replicas untouched. The ideal
  /// state and external view are read once, when the resets are sent, to find the ERROR replicas; a replica on an
  /// instance the ideal state no longer assigns the segment to is skipped. The resets are sent in one batch per
  /// instance, only for the segments still in ERROR in the instance's current state, and the instance discards a reset
  /// if the segment has left ERROR by the time it processes it.
  ///
  /// @return the segments whose reset failed on at least one instance
  public Set<String> resetErrorReplicas(String tableNameWithType, Set<String> segmentNames) {
    IdealState idealState = getTableIdealState(tableNameWithType);
    Preconditions.checkState(idealState != null, "Could not find ideal state for table: %s", tableNameWithType);
    ExternalView externalView = getTableExternalView(tableNameWithType);
    Preconditions.checkState(externalView != null, "Could not find external view for table: %s", tableNameWithType);

    Map<String, Set<String>> instanceToResetSegmentsMap = new HashMap<>();
    for (String segmentName : segmentNames) {
      Map<String, String> externalViewStateMap = externalView.getStateMap(segmentName);
      Map<String, String> idealStateMap = idealState.getInstanceStateMap(segmentName);
      if (externalViewStateMap == null || idealStateMap == null) {
        continue;
      }
      for (Map.Entry<String, String> entry : externalViewStateMap.entrySet()) {
        String instance = entry.getKey();
        if (!SegmentStateModel.ERROR.equals(entry.getValue())) {
          continue;
        }
        if (idealStateMap.containsKey(instance)) {
          instanceToResetSegmentsMap.computeIfAbsent(instance, i -> new HashSet<>()).add(segmentName);
        } else {
          LOGGER.warn("Skipping reset of ERROR segment: {} of table: {} on instance: {} which the ideal state no "
              + "longer assigns it to", segmentName, tableNameWithType, instance);
        }
      }
    }

    Set<String> failedSegments = new HashSet<>();
    for (Map.Entry<String, Set<String>> entry : instanceToResetSegmentsMap.entrySet()) {
      String instance = entry.getKey();
      Set<String> resetSegments = entry.getValue();
      try {
        resetPartitions(instance, tableNameWithType, resetSegments, true);
      } catch (Exception e) {
        LOGGER.error("Failed to reset ERROR segments: {} of table: {} on instance: {}", resetSegments,
            tableNameWithType, instance, e);
        failedSegments.addAll(resetSegments);
      }
    }
    return failedSegments;
  }

  private void resetPartitionAllState(String instance, String tableNameWithType, Set<String> segmentNames,
      List<String> failedInstances) {
    try {
      resetPartitionAllState(instance, tableNameWithType, segmentNames);
    } catch (Exception e) {
      LOGGER.error("Failed to reset segment: {} of table: {} on instance: {}", segmentNames, tableNameWithType,
          instance, e);
      failedInstances.add(instance);
    }
  }

  private static Set<String> parseInstanceSet(IdealState idealState, String segmentName,
      @Nullable String targetInstance) {
    Set<String> instanceSet = idealState.getInstanceSet(segmentName);
    Preconditions.checkState(CollectionUtils.isNotEmpty(instanceSet), "Could not find segment: %s in ideal state",
        segmentName);
    if (targetInstance != null) {
      return instanceSet.contains(targetInstance) ? Set.of(targetInstance) : Set.of();
    } else {
      return instanceSet;
    }
  }

  /// This util is similar to [HelixAdmin#resetPartition(String, String, String, List)].
  /// However instead of resetting only the ERROR state to its initial state. we reset all state regardless.
  @VisibleForTesting
  void resetPartitionAllState(String instanceName, String resourceName, Set<String> resetPartitionNames) {
    resetPartitions(instanceName, resourceName, resetPartitionNames, false);
  }

  /// Resets the given partitions on the instance to the initial state.
  ///
  /// With `errorStateOnly`, like [HelixAdmin#resetPartition(String, String, String, List)], only the partitions in
  /// ERROR state in the instance's current state are reset, and each message is sent from ERROR, so the instance
  /// discards it if the partition has left ERROR by the time it processes it. A partition with a pending state
  /// transition message is skipped. Otherwise every partition is reset from its current state, and a pending state
  /// transition message for any of them fails the call.
  @VisibleForTesting
  void resetPartitions(String instanceName, String resourceName, Set<String> resetPartitionNames,
      boolean errorStateOnly) {
    LOGGER.info("Resetting partitions: {} for resource: {} on instance: {}", resetPartitionNames, resourceName,
        instanceName);
    HelixDataAccessor accessor = getHelixZkManager().getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();

    // check the instance is alive
    LiveInstance liveInstance = accessor.getProperty(keyBuilder.liveInstance(instanceName));
    if (liveInstance == null) {
      // check if the instance exists in the cluster
      String instanceConfigPath = PropertyPathBuilder.instanceConfig(_helixClusterName, instanceName);
      throw new RuntimeException("Can't find instance: " + instanceName + " on " + instanceConfigPath);
    }

    // gather metadata for sending state transition message.
    // we skip through the sanity checks normally done on Helix because in Pinot these are guaranteed to be safe.
    // TODO: these are static in Pinot's resource reset (for each resource type).
    IdealState idealState = accessor.getProperty(keyBuilder.idealStates(resourceName));
    String stateModelDef = idealState.getStateModelDefRef();
    StateModelDefinition stateModel = accessor.getProperty(keyBuilder.stateModelDef(stateModelDef));

    // get current state.
    String sessionId = liveInstance.getEphemeralOwner();
    CurrentState curState = accessor.getProperty(keyBuilder.currentState(instanceName, sessionId, resourceName));

    // check there is no pending messages for the partitions exist
    Set<String> partitionsWithPendingMessage = new HashSet<>();
    List<Message> messages = accessor.getChildValues(keyBuilder.messages(instanceName), true);
    for (Message message : messages) {
      if (!Message.MessageType.STATE_TRANSITION.name().equalsIgnoreCase(message.getMsgType()) || !sessionId.equals(
          message.getTgtSessionId()) || !resourceName.equals(message.getResourceName())
          || !resetPartitionNames.contains(message.getPartitionName())) {
        continue;
      }
      if (!errorStateOnly) {
        throw new RuntimeException(
            "Can't reset state for " + resourceName + "." + resetPartitionNames + " on " + instanceName
                + ", because a pending message " + message + " exists for resource " + message.getResourceName());
      }
      partitionsWithPendingMessage.add(message.getPartitionName());
    }

    String adminName;
    try {
      adminName = InetAddress.getLocalHost().getCanonicalHostName() + "-ADMIN";
    } catch (UnknownHostException e) {
      // can ignore it
      LOGGER.info("Unable to get host name. Will set it to UNKNOWN, mostly ignorable", e);
      adminName = "UNKNOWN";
    }

    List<Message> resetMessages = new ArrayList<>();
    List<PropertyKey> messageKeys = new ArrayList<>();
    for (String partitionName : resetPartitionNames) {
      String fromState = curState.getState(partitionName);
      if (errorStateOnly) {
        if (!SegmentStateModel.ERROR.equals(fromState)) {
          LOGGER.info("Skipping reset of partition: {} for resource: {} on instance: {} in state: {}", partitionName,
              resourceName, instanceName, fromState);
          continue;
        }
        if (partitionsWithPendingMessage.contains(partitionName)) {
          LOGGER.info("Skipping reset of partition: {} for resource: {} on instance: {} with a pending message",
              partitionName, resourceName, instanceName);
          continue;
        }
      }
      // send currentState to initialState message
      String msgId = UUID.randomUUID().toString();
      Message message = new Message(Message.MessageType.STATE_TRANSITION, msgId);
      message.setSrcName(adminName);
      message.setTgtName(instanceName);
      message.setMsgState(Message.MessageState.NEW);
      message.setPartitionName(partitionName);
      message.setResourceName(resourceName);
      message.setTgtSessionId(sessionId);
      message.setStateModelDef(stateModelDef);
      message.setFromState(fromState);
      message.setToState(stateModel.getInitialState());
      message.setStateModelFactoryName(idealState.getStateModelFactoryName());

      if (idealState.getResourceGroupName() != null) {
        message.setResourceGroupName(idealState.getResourceGroupName());
      }
      if (idealState.getInstanceGroupTag() != null) {
        message.setResourceTag(idealState.getInstanceGroupTag());
      }

      resetMessages.add(message);
      messageKeys.add(keyBuilder.message(instanceName, message.getId()));
    }

    if (resetMessages.isEmpty()) {
      return;
    }
    boolean[] results = accessor.setChildren(messageKeys, resetMessages);
    List<String> failedPartitions = new ArrayList<>();
    for (int i = 0; i < results.length; i++) {
      if (!results[i]) {
        failedPartitions.add(resetMessages.get(i).getPartitionName());
      }
    }
    if (!failedPartitions.isEmpty()) {
      throw new RuntimeException(
          "Failed to send reset messages for partitions: " + failedPartitions + " of resource: " + resourceName
              + " on instance: " + instanceName);
    }
  }

  /// Sends a segment refresh message to:
  ///
  /// - Server: Refresh (replace) the segment by downloading a new one based on the segment ZK metadata
  /// - Broker: Refresh the routing for the segment based on the segment ZK metadata
  ///
  /// This method can be used to refresh the segment when segment ZK metadata changed. It does not wait for any
  /// acknowledgements. The message is sent as session-specific, so if a new zk session is created (e.g. server
  /// restarts) it will not get the message.
  public void sendSegmentRefreshMessage(String tableNameWithType, String segmentName, boolean refreshServerSegment,
      boolean refreshBrokerRouting) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    SegmentRefreshMessage message = new SegmentRefreshMessage(tableNameWithType, segmentName);

    // Send segment refresh message to servers
    if (refreshServerSegment) {
      int numMessagesSent = MessagingServiceUtils.send(messagingService, message, tableNameWithType, segmentName, null);
      if (numMessagesSent > 0) {
        // TODO: Would be nice if we can get the name of the instances to which messages were sent
        LOGGER.info("Sent {} segment refresh messages to servers for segment: {} of table: {}", numMessagesSent,
            segmentName, tableNameWithType);
      } else {
        LOGGER.warn("No segment refresh message sent to servers for segment: {} of table: {}", segmentName,
            tableNameWithType);
      }
    }

    // Send segment refresh message to brokers
    if (refreshBrokerRouting) {
      int numMessagesSent =
          MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE, tableNameWithType,
              null);
      if (numMessagesSent > 0) {
        // TODO: Would be nice if we can get the name of the instances to which messages were sent
        LOGGER.info("Sent {} segment refresh messages to brokers for segment: {} of table: {}", numMessagesSent,
            segmentName, tableNameWithType);
      } else {
        LOGGER.warn("No segment refresh message sent to brokers for segment: {} of table: {}", segmentName,
            tableNameWithType);
      }
    }
  }

  /// Sends table config refresh message to brokers.
  public void sendTableConfigRefreshMessage(String tableNameWithType) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    TableConfigRefreshMessage message = new TableConfigRefreshMessage(tableNameWithType);
    int numMessagesSent =
        MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE, tableNameWithType, null);
    if (numMessagesSent > 0) {
      // TODO: Would be nice if we can get the name of the instances to which messages were sent
      LOGGER.info("Sent {} table config refresh messages to brokers for table: {}", numMessagesSent, tableNameWithType);
    } else {
      LOGGER.warn("No table config refresh message sent to brokers for table: {}", tableNameWithType);
    }
  }

  /// Sends table config and schema refresh message to servers.
  public void sendTableConfigSchemaRefreshMessage(String tableNameWithType) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    TableConfigSchemaRefreshMessage message = new TableConfigSchemaRefreshMessage(tableNameWithType);
    int numMessagesSent = MessagingServiceUtils.send(messagingService, message, tableNameWithType);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} table config and schema refresh messages for table: {}", numMessagesSent, tableNameWithType);
    } else {
      LOGGER.warn("No table config and schema refresh message sent for table: {}", tableNameWithType);
    }
  }

  public void sendLogicalTableConfigRefreshMessage(String logicalTableName) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    LogicalTableConfigRefreshMessage message = new LogicalTableConfigRefreshMessage(logicalTableName);
    int numMessagesSent =
        MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE, logicalTableName, null);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} logical table config refresh messages to brokers for table: {}", numMessagesSent,
          logicalTableName);
    } else {
      LOGGER.warn("No logical table config refresh message sent to brokers for table: {}", logicalTableName);
    }
  }

  public void sendApplicationQpsQuotaRefreshMessage(String appName) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    ApplicationQpsQuotaRefreshMessage message = new ApplicationQpsQuotaRefreshMessage(appName);
    int numMessagesSent = MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} application qps quota refresh messages to brokers for application: {}", numMessagesSent,
          appName);
    } else {
      LOGGER.warn("No application qps quota refresh message sent to brokers for application: {}", appName);
    }
  }

  public void sendDatabaseConfigRefreshMessage(String databaseName) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    DatabaseConfigRefreshMessage message = new DatabaseConfigRefreshMessage(databaseName);
    int numMessagesSent = MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE);
    if (numMessagesSent > 0) {
      LOGGER.info("Sent {} database config refresh messages to brokers for database: {}", numMessagesSent,
          databaseName);
    } else {
      LOGGER.warn("No database config refresh message sent to brokers for database: {}", databaseName);
    }
  }

  public void sendRoutingTableRebuildMessage(String tableNameWithType) {
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    RoutingTableRebuildMessage message = new RoutingTableRebuildMessage(tableNameWithType);
    int numMessagesSent =
        MessagingServiceUtils.send(messagingService, message, Helix.BROKER_RESOURCE_INSTANCE, tableNameWithType, null);
    if (numMessagesSent > 0) {
      // TODO: Would be nice if we can get the name of the instances to which messages were sent
      LOGGER.info("Sent {} routing table rebuild messages to brokers for table: {}", numMessagesSent,
          tableNameWithType);
    } else {
      LOGGER.warn("No routing table rebuild message sent to brokers for table: {}", tableNameWithType);
    }
  }

  /// Update the instance config given the broker instance id
  public void toggleQueryQuotaStateForBroker(String brokerInstanceName, String state) {
    Map<String, String> propToUpdate = new HashMap<>();
    propToUpdate.put(Helix.QUERY_RATE_LIMIT_DISABLED, Boolean.toString("DISABLE".equals(state)));
    HelixConfigScope scope =
        new HelixConfigScopeBuilder(ConfigScopeProperty.PARTICIPANT, _helixClusterName).forParticipant(
            brokerInstanceName).build();
    _helixAdmin.setConfig(scope, propToUpdate);
  }

  /// Returns a map from server instance to list of segments it serves for the given table. Ignore OFFLINE segments from
  /// the ideal state because they are not supposed to be served.
  public Map<String, List<String>> getServerToSegmentsMap(String tableNameWithType) {
    return getServerToSegmentsMap(tableNameWithType, null, true);
  }

  public Map<String, List<String>> getServerToSegmentsMap(String tableNameWithType, @Nullable String targetServer,
      boolean includeReplacedSegments) {
    Map<String, List<String>> serverToSegmentsMap = new TreeMap<>();
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Ideal state does not exist for table: " + tableNameWithType);
    }

    Map<String, Map<String, String>> idealStateMap = idealState.getRecord().getMapFields();
    Set<String> segments = idealStateMap.keySet();

    if (!includeReplacedSegments) {
      SegmentLineage segmentLineage =
          SegmentLineageAccessHelper.getSegmentLineage(getPropertyStore(), tableNameWithType);
      SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(segments, segmentLineage);
    }

    for (Map.Entry<String, Map<String, String>> entry : idealStateMap.entrySet()) {
      String segmentName = entry.getKey();
      for (Map.Entry<String, String> instanceStateEntry : entry.getValue().entrySet()) {
        String server = instanceStateEntry.getKey();
        if (targetServer != null && !server.equals(targetServer)) {
          continue;
        }
        if (!instanceStateEntry.getValue().equals(SegmentStateModel.OFFLINE)) {
          serverToSegmentsMap.computeIfAbsent(server, key -> new ArrayList<>()).add(segmentName);
        }
      }
    }
    return serverToSegmentsMap;
  }

  /// Get the servers to segments map for which servers are ONLINE in external view for those segments in IDEAL STATE
  public Map<String, List<String>> getServerToOnlineSegmentsMapFromEV(String tableNameWithType,
      boolean includeReplacedSegments) {
    Map<String, List<String>> serverToSegmentsMap = new TreeMap<>();
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    ExternalView externalView = _helixAdmin.getResourceExternalView(_helixClusterName, tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Ideal State does not exist for table: " + tableNameWithType);
    }
    if (externalView == null) {
      throw new IllegalStateException("External View state does not exist for table: " + tableNameWithType);
    }

    Map<String, Map<String, String>> idealStateMap = idealState.getRecord().getMapFields();
    Set<String> segments = idealStateMap.keySet();
    if (!includeReplacedSegments) {
      SegmentLineage segmentLineage =
          SegmentLineageAccessHelper.getSegmentLineage(getPropertyStore(), tableNameWithType);
      SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(segments, segmentLineage);
    }

    for (Map.Entry<String, Map<String, String>> entry : idealStateMap.entrySet()) {
      String segmentName = entry.getKey();
      Map<String, String> externalViewStateMap = externalView.getStateMap(segmentName);
      if (externalViewStateMap != null) {
        for (Map.Entry<String, String> instanceStateEntry : externalViewStateMap.entrySet()) {
          String server = instanceStateEntry.getKey();
          if (instanceStateEntry.getValue().equals(SegmentStateModel.ONLINE)) {
            serverToSegmentsMap.computeIfAbsent(server, key -> new ArrayList<>()).add(segmentName);
          }
        }
      }
    }
    return serverToSegmentsMap;
  }

  /// Returns a map from server instance to count of segments it serves for the given table. Ignore OFFLINE segments
  /// from the ideal state because they are not supposed to be served.
  public Map<String, Integer> getServerToSegmentsCountMap(String tableNameWithType) {
    Map<String, Integer> serverToSegmentCountMap = new TreeMap<>();
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Ideal state does not exist for table: " + tableNameWithType);
    }
    for (Map.Entry<String, Map<String, String>> entry : idealState.getRecord().getMapFields().entrySet()) {
      for (Map.Entry<String, String> instanceStateEntry : entry.getValue().entrySet()) {
        if (!instanceStateEntry.getValue().equals(SegmentStateModel.OFFLINE)) {
          serverToSegmentCountMap.merge(instanceStateEntry.getKey(), 1, Integer::sum);
        }
      }
    }
    return serverToSegmentCountMap;
  }

  /// Returns a set of server instances for a given table and segment. Ignore OFFLINE segments from the ideal state
  /// because they are not supposed to be served.
  public Set<String> getServers(String tableNameWithType, String segmentName) {
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Ideal state does not exist for table: " + tableNameWithType);
    }
    Map<String, String> instanceStateMap = idealState.getInstanceStateMap(segmentName);
    Preconditions.checkState(instanceStateMap != null, "Segment: %s does not exist in the ideal state of table: %s",
        segmentName, tableNameWithType);
    Set<String> servers = new TreeSet<>();
    for (Map.Entry<String, String> entry : instanceStateMap.entrySet()) {
      if (!entry.getValue().equals(SegmentStateModel.OFFLINE)) {
        servers.add(entry.getKey());
      }
    }
    return servers;
  }

  /// Returns a set of CONSUMING segments for the given realtime table.
  public Set<String> getConsumingSegments(String tableNameWithType) {
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Ideal state does not exist for table: " + tableNameWithType);
    }
    Set<String> consumingSegments = new HashSet<>();
    for (String segment : idealState.getPartitionSet()) {
      Map<String, String> instanceStateMap = idealState.getInstanceStateMap(segment);
      if (instanceStateMap.containsValue(SegmentStateModel.CONSUMING)) {
        consumingSegments.add(segment);
      }
    }
    return consumingSegments;
  }

  public synchronized Map<String, String> getSegmentsCrcForTable(String tableNameWithType) {
    // Get the segment list for this table
    IdealState is = _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
    List<String> segmentList = new ArrayList<>(is.getPartitionSet());

    // Make a list of segment metadata for the given table
    List<String> segmentMetadataPaths = new ArrayList<>(segmentList.size());
    for (String segmentName : segmentList) {
      segmentMetadataPaths.add(buildPathForSegmentMetadata(tableNameWithType, segmentName));
    }

    // Initialize cache if it is the first time to process the table.
    if (!_segmentCrcMap.containsKey(tableNameWithType)) {
      _lastKnownSegmentMetadataVersionMap.put(tableNameWithType, new HashMap<>());
      _segmentCrcMap.put(tableNameWithType, new HashMap<>());
    }

    // Get ZNode stats for all segment metadata
    Stat[] metadataStats = _propertyStore.getStats(segmentMetadataPaths, AccessOption.PERSISTENT);

    // Update the crc information for segments that are updated
    for (int i = 0; i < metadataStats.length; i++) {
      String currentSegment = segmentList.get(i);
      Stat metadataStat = metadataStats[i];
      // metadataStat can be null in some cases:
      // 1. SegmentZkMetadata is somehow missing due to system inconsistency.
      // 2. A segment is deleted after we fetch the list from idealstate and before reaching this part of the code.
      if (metadataStat != null) {
        int currentVersion = metadataStat.getVersion();
        if (_lastKnownSegmentMetadataVersionMap.get(tableNameWithType).containsKey(currentSegment)) {
          int lastKnownVersion = _lastKnownSegmentMetadataVersionMap.get(tableNameWithType).get(currentSegment);
          if (lastKnownVersion != currentVersion) {
            updateSegmentMetadataCrc(tableNameWithType, currentSegment, currentVersion);
          }
        } else {
          // not in version map because it's the first time to fetch this segment metadata
          updateSegmentMetadataCrc(tableNameWithType, currentSegment, currentVersion);
        }
      }
    }

    // Clean up the cache for the segments no longer exist.
    Set<String> segmentsSet = is.getPartitionSet();
    Iterator<Map.Entry<String, Long>> iter = _segmentCrcMap.get(tableNameWithType).entrySet().iterator();
    while (iter.hasNext()) {
      Map.Entry<String, Long> entry = iter.next();
      String segmentName = entry.getKey();
      if (!segmentsSet.contains(segmentName)) {
        iter.remove();
        _lastKnownSegmentMetadataVersionMap.get(tableNameWithType).remove(segmentName);
      }
    }

    // Create crc information
    Map<String, String> resultCrcMap = new TreeMap<>();
    for (String segment : segmentList) {
      resultCrcMap.put(segment, String.valueOf(_segmentCrcMap.get(tableNameWithType).get(segment)));
    }

    return resultCrcMap;
  }

  private void updateSegmentMetadataCrc(String tableNameWithType, String segmentName, int currentVersion) {
    SegmentZKMetadata segmentZKMetadata =
        ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, tableNameWithType, segmentName);
    assert segmentZKMetadata != null;
    _lastKnownSegmentMetadataVersionMap.get(tableNameWithType).put(segmentName, currentVersion);
    _segmentCrcMap.get(tableNameWithType).put(segmentName, segmentZKMetadata.getCrc());
  }

  public String buildPathForSegmentMetadata(String tableNameWithType, String segmentName) {
    return "/SEGMENTS/" + tableNameWithType + "/" + segmentName;
  }

  public boolean hasUser(String username, String component) {
    return ZKMetadataProvider.getAllUserConfig(_propertyStore)
        .stream()
        .anyMatch(user -> user.isExist(username, ComponentType.valueOf(component)));
  }

  public boolean hasTable(String tableNameWithType) {
    return _helixDataAccessor.getBaseDataAccessor()
        .exists(_keyBuilder.idealStates(tableNameWithType).getPath(), AccessOption.PERSISTENT);
  }

  public boolean hasOfflineTable(String tableName) {
    return hasTable(TableNameBuilder.OFFLINE.tableNameWithType(tableName));
  }

  public boolean hasRealtimeTable(String tableName) {
    return hasTable(TableNameBuilder.REALTIME.tableNameWithType(tableName));
  }

  /// Check if the table enabled
  /// @param tableNameWithType Table name with suffix
  /// @return boolean true for enable | false for disabled
  /// throws [TableNotFoundException]
  public boolean isTableEnabled(String tableNameWithType)
      throws TableNotFoundException {
    IdealState idealState = getTableIdealState(tableNameWithType);
    if (idealState == null) {
      throw new TableNotFoundException("Failed to find ideal state for table: " + tableNameWithType);
    }

    return idealState.isEnabled();
  }

  /// Gets the ideal state of the table
  /// @param tableNameWithType Table name with suffix
  /// @return IdealState of tableNameWithType
  @Nullable
  public IdealState getTableIdealState(String tableNameWithType) {
    return _helixAdmin.getResourceIdealState(_helixClusterName, tableNameWithType);
  }

  /// Gets the external view of the table
  /// @param tableNameWithType Table name with suffix
  /// @return ExternalView of tableNameWithType
  @Nullable
  public ExternalView getTableExternalView(String tableNameWithType) {
    return _helixAdmin.getResourceExternalView(_helixClusterName, tableNameWithType);
  }

  /// Get the database config for the given database name.
  ///
  /// @param databaseName database name
  /// @return Database config
  @Nullable
  public DatabaseConfig getDatabaseConfig(String databaseName) {
    return ZKMetadataProvider.getDatabaseConfig(_propertyStore, databaseName);
  }

  /// Get the database config for the given database name.
  ///
  /// @return map of application name to quotas
  @Nullable
  public Map<String, Double> getApplicationQuotas() {
    return ZKMetadataProvider.getApplicationQpsQuotas(_propertyStore);
  }

  /// Get the table config for the given table name with type suffix.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @return Table config
  @Nullable
  public TableConfig getTableConfig(String tableNameWithType) {
    return ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
  }

  /// Get the table config and ZK version from one read.
  ///
  /// @param tableNameWithType Table name with type suffix
  /// @param replaceVariables Whether to replace environment variables and system properties with their actual values
  /// @param applyDecorator Whether to apply the table config decorator
  /// @return a pair of table config and current version, or null if the table config does not exist
  @Nullable
  public Pair<TableConfig, Integer> getTableConfigWithVersion(String tableNameWithType, boolean replaceVariables,
      boolean applyDecorator) {
    return ZKMetadataProvider.getTableConfigWithVersion(
        _propertyStore, tableNameWithType, replaceVariables, applyDecorator);
  }

  /// Reads raw credentials and retains the version of an unreadable record for explicit repair.
  @Nullable
  public Pair<TableConfig, Integer> getTableConfigForUpdate(String tableNameWithType) {
    return ZKMetadataProvider.getTableConfigForUpdate(_propertyStore, tableNameWithType);
  }

  /// Get all table configs.
  ///
  /// @return List of table configs. Empty list in case of tables configs does not exist.
  public List<TableConfig> getAllTableConfigs() {
    return ZKMetadataProvider.getAllTableConfigs(_propertyStore);
  }

  /// Get the offline table config for the given table name. Any environment variables and system properties will be
  /// replaced with their actual values.
  ///
  /// @param tableName Table name with or without type suffix
  /// @return Table config
  @Nullable
  public TableConfig getOfflineTableConfig(String tableName) {
    return getOfflineTableConfig(tableName, true, true);
  }

  /// Get the offline table config for the given table name.
  ///
  /// @param tableName Table name with or without type suffix
  /// @param replaceVariables Whether to replace environment variables and system properties with their actual values
  /// @param applyDecorator Whether to apply decorator to the table config
  /// @return Table config
  @Nullable
  public TableConfig getOfflineTableConfig(String tableName, boolean replaceVariables, boolean applyDecorator) {
    return ZKMetadataProvider.getOfflineTableConfig(_propertyStore, tableName, replaceVariables, applyDecorator);
  }

  /// Get the realtime table config for the given table name. Any environment variables and system properties will be
  /// replaced with their actual values.
  ///
  /// @param tableName Table name with or without type suffix
  /// @return Table config
  @Nullable
  public TableConfig getRealtimeTableConfig(String tableName) {
    return getRealtimeTableConfig(tableName, true, true);
  }

  /// Get the realtime table config for the given table name.
  ///
  /// @param tableName Table name with or without type suffix
  /// @param replaceVariables Whether to replace environment variables and system properties with their actual values
  /// @param applyDecorator Whether to apply decorator to the table config
  /// @return Table config
  @Nullable
  public TableConfig getRealtimeTableConfig(String tableName, boolean replaceVariables, boolean applyDecorator) {
    return ZKMetadataProvider.getRealtimeTableConfig(_propertyStore, tableName, replaceVariables, applyDecorator);
  }

  /// Get the table config for the given table name and table type.
  ///
  /// @param tableName Table name with or without type suffix
  /// @return Table config
  @Nullable
  public TableConfig getTableConfig(String tableName, TableType tableType) {
    if (tableType == TableType.OFFLINE) {
      return getOfflineTableConfig(tableName);
    } else {
      return getRealtimeTableConfig(tableName);
    }
  }

  /// Get all tableConfigs (offline and realtime) using this schema.
  /// If tables have not been created, this will return empty list.
  /// If table config raw name doesn't match schema, they will not be fetched.
  ///
  /// @param schemaName Schema name
  /// @return list of table configs using this schema.
  public List<TableConfig> getTableConfigsForSchema(String schemaName) {
    List<TableConfig> tableConfigs = new ArrayList<>();
    TableConfig offlineTableConfig = getOfflineTableConfig(schemaName);
    if (offlineTableConfig != null) {
      tableConfigs.add(offlineTableConfig);
    }
    TableConfig realtimeTableConfig = getRealtimeTableConfig(schemaName);
    if (realtimeTableConfig != null) {
      tableConfigs.add(realtimeTableConfig);
    }
    return tableConfigs;
  }

  /// Get all server instances that host at least a segment for a given table based on the ideal state.
  ///
  /// @param tableName Table name with or without type suffix
  /// @param tableType Table type
  /// @return List of server instances
  public List<String> getServerInstancesForTable(String tableName, TableType tableType) {
    Set<String> serverInstances = new HashSet<>();
    IdealState idealState = getTableIdealState(TableNameBuilder.forType(tableType).tableNameWithType(tableName));
    ZNRecord record = idealState.getRecord();
    if (record == null) {
      return new ArrayList<>();
    }
    record.getMapFields().forEach((key, value) -> serverInstances.addAll(value.keySet()));
    return new ArrayList<>(serverInstances);
  }

  public List<String> getBrokerInstancesForTable(String tableName, TableType tableType) {
    TableConfig tableConfig = getTableConfig(tableName, tableType);
    Preconditions.checkNotNull(tableConfig);
    return HelixHelper.getInstancesWithTag(_helixZkManager,
        TagNameUtils.extractBrokerTag(tableConfig.getTenantConfig()));
  }

  public PinotResourceManagerResponse enableInstance(String instanceName) {
    return enableInstance(instanceName, true, 10_000L);
  }

  public PinotResourceManagerResponse disableInstance(String instanceName) {
    return enableInstance(instanceName, false, 10_000L);
  }

  /// Drops the given instance from the Helix cluster.
  ///
  /// Instance can be dropped if:
  ///
  /// - It's not a live instance
  /// - No ideal state includes the instance
  public PinotResourceManagerResponse dropInstance(String instanceName) {
    OperationValidationResponse check = instanceDropSafetyCheck(instanceName);
    if (!check.isSafe()) {
      return PinotResourceManagerResponse.failure(check.getIssueMessage(0));
    }

    // Remove '/INSTANCES/<instanceName>'
    try {
      DEFAULT_RETRY_POLICY.attempt(() -> _helixDataAccessor.removeProperty(_keyBuilder.instance(instanceName)));
    } catch (Exception e) {
      return PinotResourceManagerResponse.failure("Failed to remove /INSTANCES/" + instanceName);
    }

    // Remove '/CONFIGS/PARTICIPANT/<instanceName>'
    try {
      DEFAULT_RETRY_POLICY.attempt(() -> _helixDataAccessor.removeProperty(_keyBuilder.instanceConfig(instanceName)));
    } catch (Exception e) {
      return PinotResourceManagerResponse.failure(
          "Failed to remove /CONFIGS/PARTICIPANT/" + instanceName + ". Make sure to remove /CONFIGS/PARTICIPANT/"
              + instanceName + " manually since /INSTANCES/" + instanceName + " has already been removed");
    }

    return PinotResourceManagerResponse.success("Instance " + instanceName + " dropped");
  }

  /// Drains a minion instance by preventing new task assignments while allowing existing tasks to complete.
  /// This is achieved by replacing all instance tags with minion_drained. Since Helix uses containsTag()
  /// for task assignment matching, keeping any existing tags would still allow task assignments.
  ///
  /// @param instanceName Name of the minion instance to drain
  /// @return Response indicating success or failure
  /// @throws UnsupportedOperationException if the minion is already drained
  public synchronized PinotResourceManagerResponse drainMinionInstance(String instanceName) {
    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceName);
    if (instanceConfig == null) {
      return PinotResourceManagerResponse.failure("Instance " + instanceName + " not found");
    }

    // Validate that minion is not already drained
    List<String> currentTags = instanceConfig.getTags();
    if (currentTags != null && currentTags.contains(Helix.DRAINED_MINION_INSTANCE)) {
      return PinotResourceManagerResponse.failure("Minion instance " + instanceName + " is already drained");
    }

    // Store original tags so they can be restored when enabling the minion
    if (currentTags != null && !currentTags.isEmpty()) {
      instanceConfig.getRecord().setListField(Helix.PREVIOUS_TAGS, new ArrayList<>(currentTags));
    }

    // Replace all tags with minion_drained to prevent any task assignments
    List<String> updatedTags = List.of(Helix.DRAINED_MINION_INSTANCE);
    instanceConfig.getRecord().setListField(InstanceConfig.InstanceConfigProperty.TAG_LIST.name(), updatedTags);

    // Save to Helix
    if (!_helixDataAccessor.setProperty(_keyBuilder.instanceConfig(instanceName), instanceConfig)) {
      return PinotResourceManagerResponse.failure("Failed to set instance config for instance: " + instanceName);
    }

    LOGGER.info("Successfully drained minion instance: {}", instanceName);
    return PinotResourceManagerResponse.success("Successfully drained minion instance: " + instanceName);
  }

  /// Utility to perform a safety check of the operation to drop an instance.
  /// If the resource is not safe to drop the utility lists all the possible reasons.
  ///
  /// The cluster-wide IdealState scan is skipped for minion instances: minions never appear in any
  /// resource IdealState (their task assignments live in the Helix Task Framework
  /// `JobContext`/`WorkflowContext`, not in IdealState), so the scan can only ever return
  /// empty for them. Skipping it avoids pulling every IdealState into the controller heap, which is a
  /// significant source of heap pressure when many minions are dropped in succession.
  /// @param instanceName Pinot instance name
  /// @return [OperationValidationResponse]
  public OperationValidationResponse instanceDropSafetyCheck(String instanceName) {
    OperationValidationResponse response = new OperationValidationResponse().setInstanceName(instanceName);
    // Check if the instance is live
    if (_helixDataAccessor.getProperty(_keyBuilder.liveInstance(instanceName)) != null) {
      response.putIssue(OperationValidationResponse.ErrorCode.IS_ALIVE, instanceName);
    }
    // Check if any ideal state includes the instance. Minions never host any resource, so skip the
    // expensive scan for them. Controllers/servers/brokers can host resources (e.g. controllers are
    // participants in the lead controller resource), so the scan is still required for them.
    if (!InstanceTypeUtils.isMinion(instanceName)) {
      getAllResources().forEach(resource -> {
        IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, resource);
        if (isInstanceInIdealState(idealState, instanceName)) {
          response.putIssue(OperationValidationResponse.ErrorCode.CONTAINS_RESOURCE, instanceName, resource);
        }
      });
    }
    return response.setSafe(response.getIssues().isEmpty());
  }

  /// Returns whether the given instance is in the given IdealState: it is assigned a partition (a segment of a table),
  /// or it is in the partition assignment of a table (see [PartitionAssignmentUtils]), whose new segments are assigned
  /// to the instances of their partition.
  private static boolean isInstanceInIdealState(IdealState idealState, String instanceName) {
    for (String partition : idealState.getPartitionSet()) {
      if (idealState.getInstanceSet(partition).contains(instanceName)) {
        return true;
      }
    }
    return PartitionAssignmentUtils.getAllInstances(idealState).contains(instanceName);
  }

  /// Restores previous tags for a drained minion instance if applicable.
  /// When a minion is drained, its original tags are stored and replaced with minion_drained.
  /// This method restores those original tags when enabling the instance.
  ///
  /// @param instanceName: Name of the instance to check and restore tags for
  /// @return PinotResourceManagerResponse indicating failure if restoration fails, or null if no action is needed
  private PinotResourceManagerResponse restoreMinionTagsIfDrained(String instanceName) {
    if (!InstanceTypeUtils.isMinion(instanceName)) {
      return null;
    }

    InstanceConfig instanceConfig = getHelixInstanceConfig(instanceName);
    // we can skip the null check for instanceConfig because instance existence is already
    // validated in enableInstance method before this method is called
    List<String> currentTags = instanceConfig.getTags();
    if (currentTags == null || !currentTags.contains(Helix.DRAINED_MINION_INSTANCE)) {
      // Not a drained minion, no action needed
      return null;
    }

    // Restore pre-drain tags
    List<String> preDrainTags = instanceConfig.getRecord().getListField(Helix.PREVIOUS_TAGS);
    if (preDrainTags == null || preDrainTags.isEmpty()) {
      // No previous tags to restore, just return null to continue with normal flow
      instanceConfig.getRecord().setListField(InstanceConfig.InstanceConfigProperty.TAG_LIST.name(), new ArrayList<>());
    } else {
      instanceConfig.getRecord()
          .setListField(InstanceConfig.InstanceConfigProperty.TAG_LIST.name(), new ArrayList<>(preDrainTags));
      // Clear the stored pre-drain tags
      instanceConfig.getRecord().getListFields().remove(Helix.PREVIOUS_TAGS);
    }

    // Save the updated config
    if (!_helixDataAccessor.setProperty(_keyBuilder.instanceConfig(instanceName), instanceConfig)) {
      return PinotResourceManagerResponse.failure("Failed to restore tags for minion instance: " + instanceName);
    }

    LOGGER.info("Successfully restored tags for minion instance: {}", instanceName);
    // Return null to continue with normal enable flow
    return null;
  }

  /// Toggle the status of an Instance between OFFLINE and ONLINE.
  /// Keeps checking until ideal-state is successfully updated or times out.
  ///
  /// @param instanceName: Name of Instance for which the status needs to be toggled.
  /// @param enableInstance: 'True' for enabling the instance and 'False' for disabling the instance.
  /// @param timeOutMs: Time-out for setting ideal-state.
  /// @return
  private PinotResourceManagerResponse enableInstance(String instanceName, boolean enableInstance, long timeOutMs) {
    if (!instanceExists(instanceName)) {
      return PinotResourceManagerResponse.failure("Instance " + instanceName + " not found");
    }

    // If enabling a drained minion, restore its previous tags
    if (enableInstance) {
      PinotResourceManagerResponse restoreResponse = restoreMinionTagsIfDrained(instanceName);
      if (restoreResponse != null) {
        // Failed to restore tags for a drained minion
        return restoreResponse;
      }
    }

    _helixAdmin.enableInstance(_helixClusterName, instanceName, enableInstance);
    long intervalWaitTimeMs = 500L;
    long deadline = System.currentTimeMillis() + timeOutMs;
    String offlineState = SegmentStateModel.OFFLINE;

    while (System.currentTimeMillis() < deadline) {
      PropertyKey liveInstanceKey = _keyBuilder.liveInstance(instanceName);
      LiveInstance liveInstance = _helixDataAccessor.getProperty(liveInstanceKey);
      if (liveInstance == null) {
        if (!enableInstance) {
          // If we disable the instance, we actually don't care whether live instance being null. Thus, returning
          // success should be good.
          // Otherwise, wait until timeout.
          return PinotResourceManagerResponse.SUCCESS;
        }
      } else {
        boolean toggleSucceeded = true;
        // Checks all the current states fall into the target states
        PropertyKey instanceCurrentStatesKey = _keyBuilder.currentStates(instanceName, liveInstance.getSessionId());
        List<CurrentState> instanceCurrentStates = _helixDataAccessor.getChildValues(instanceCurrentStatesKey, true);
        if (instanceCurrentStates.isEmpty()) {
          return PinotResourceManagerResponse.SUCCESS;
        } else {
          for (CurrentState currentState : instanceCurrentStates) {
            for (String state : currentState.getPartitionStateMap().values()) {
              // If instance is enabled, all the partitions should not eventually be offline.
              // If instance is disabled, all the partitions should eventually be offline.
              // TODO: Handle the case when realtime segments are in OFFLINE state because there're some problem with
              //  realtime segment consumption,
              //  and realtime segment will mark itself as OFFLINE in ideal state.
              //  Issue: https://github.com/apache/pinot/issues/4653
              if (enableInstance) {
                // Instance enabled, every partition should not eventually be offline.
                if (offlineState.equals(state)) {
                  toggleSucceeded = false;
                  break;
                }
              } else {
                // Instance disabled, every partition should eventually be offline.
                if (!offlineState.equals(state)) {
                  toggleSucceeded = false;
                  break;
                }
              }
            }
            if (!toggleSucceeded) {
              break;
            }
          }
        }
        if (toggleSucceeded) {
          return (enableInstance) ? PinotResourceManagerResponse.success("Instance " + instanceName + " enabled")
              : PinotResourceManagerResponse.success("Instance " + instanceName + " disabled");
        }
      }

      try {
        Thread.sleep(intervalWaitTimeMs);
      } catch (InterruptedException e) {
        LOGGER.warn("Got interrupted when sleeping for {}ms to wait until the current state matched for instance: {}",
            intervalWaitTimeMs, instanceName);
        return PinotResourceManagerResponse.failure(
            "Got interrupted when waiting for instance: " + instanceName + " to be " + (enableInstance ? "enabled"
                : "disabled"));
      }
    }
    return PinotResourceManagerResponse.failure(
        "Instance: " + instanceName + (enableInstance ? " enable" : " disable") + " failed, timeout");
  }

  /// Calculates the target tier for the segments within a table, updates the segment ZK metadata and persists the
  /// update to ZK.
  public Map<String, Set<String>> updateTargetTier(String rebalanceJobId, String tableNameWithType,
      TableConfig tableConfig) {
    List<Tier> sortedTiers =
        CollectionUtils.isNotEmpty(tableConfig.getTierConfigsList()) ? getSortedTiers(tableConfig) : List.of();
    LOGGER.info("For rebalanceId: {}, updating target tiers for segments of table: {} with tierConfigs: {}",
        rebalanceJobId, tableNameWithType, sortedTiers);
    Map<String, Set<String>> tierToSegmentsMap = new HashMap<>();
    for (String segmentName : getSegmentsFor(tableNameWithType, true)) {
      ZNRecord segmentMetadataZNRecord = getSegmentMetadataZnRecord(tableNameWithType, segmentName);
      if (segmentMetadataZNRecord == null) {
        LOGGER.warn("Failed to find ZK metadata for segment: {} of table: {}, skipping updating target tier",
            segmentName, tableNameWithType);
        continue;
      }
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentMetadataZNRecord);
      String tier = segmentZKMetadata.getTier();
      if (updateSegmentTargetTier(tableNameWithType, segmentZKMetadata, sortedTiers)) {
        if (updateZkMetadata(tableNameWithType, segmentZKMetadata, segmentMetadataZNRecord.getVersion())) {
          tier = segmentZKMetadata.getTier();
        } else {
          LOGGER.warn("Failed to persist ZK metadata for segment: {} of table: {} because of version change, skipping "
              + "updating target tier", segmentName, tableNameWithType);
        }
      }
      if (tier != null) {
        tierToSegmentsMap.computeIfAbsent(tier, t -> new HashSet<>()).add(segmentName);
      }
    }
    return tierToSegmentsMap;
  }

  /// Calculates the target tier for the segment and set it into the segment ZK metadata. Returns `true` if the segment
  /// ZK metadata is updated, `false` otherwise. This method does NOT persist the segment ZK metadata update to ZK.
  public boolean updateSegmentTargetTier(String tableNameWithType, SegmentZKMetadata segmentZKMetadata,
      List<Tier> sortedTiers) {
    String segmentName = segmentZKMetadata.getSegmentName();
    Tier targetTier = null;
    for (Tier tier : sortedTiers) {
      TierSegmentSelector tierSegmentSelector = tier.getSegmentSelector();
      if (tierSegmentSelector.selectSegment(tableNameWithType, segmentZKMetadata)) {
        targetTier = tier;
        break;
      }
    }
    if (targetTier == null) {
      if (segmentZKMetadata.getTier() == null) {
        LOGGER.debug("Segment: {} of table: {} is already set to go to default tier", segmentName, tableNameWithType);
        return false;
      }
      LOGGER.info("Segment: {} of table: {} is put back on default tier", segmentName, tableNameWithType);
      segmentZKMetadata.setTier(null);
      return true;
    } else {
      String targetTierName = targetTier.getName();
      if (targetTierName.equals(segmentZKMetadata.getTier())) {
        LOGGER.debug("Segment: {} of table: {} is already set to go to target tier: {}", segmentName, tableNameWithType,
            targetTierName);
        return false;
      }
      LOGGER.info("Segment: {} of table: {} is put onto new tier: {}", segmentName, tableNameWithType, targetTierName);
      segmentZKMetadata.setTier(targetTierName);
      return true;
    }
  }

  /// Check if an Instance exists in the Helix cluster.
  ///
  /// @param instanceName: Name of instance to check.
  /// @return True if instance exists in the Helix cluster, False otherwise.
  public boolean instanceExists(String instanceName) {
    return getHelixInstanceConfig(instanceName) != null;
  }

  /// Computes the broker nodes that are untagged and free to be used.
  /// @return List of online untagged broker instances.
  public List<String> getOnlineUnTaggedBrokerInstanceList() {
    List<String> instanceList = HelixHelper.getInstancesWithTag(_helixZkManager, Helix.UNTAGGED_BROKER_INSTANCE);
    List<String> liveInstances = _helixDataAccessor.getChildNames(_keyBuilder.liveInstances());
    instanceList.retainAll(liveInstances);
    return instanceList;
  }

  /// Computes the server nodes that are untagged and free to be used.
  /// @return List of untagged online server instances.
  public List<String> getOnlineUnTaggedServerInstanceList() {
    List<String> instanceListWithoutTags =
        HelixHelper.getInstancesWithoutTag(_helixZkManager, Helix.UNTAGGED_SERVER_INSTANCE);
    List<String> liveInstances = _helixDataAccessor.getChildNames(_keyBuilder.liveInstances());

    instanceListWithoutTags.retainAll(liveInstances);
    return instanceListWithoutTags;
  }

  public List<String> getOnlineInstanceList() {
    return _helixDataAccessor.getChildNames(_keyBuilder.liveInstances());
  }

  /// Provides admin endpoints for the provided data instances
  /// @param instances instances for which to read endpoints
  /// @return returns map of instances to their admin endpoints.
  /// The return value is a biMap because admin instances are typically used for
  /// http requests. So, on response, we need mapping from the endpoint to the
  /// server instances. With BiMap, both mappings are easily available
  public BiMap<String, String> getDataInstanceAdminEndpoints(Set<String> instances)
      throws InvalidConfigException {
    BiMap<String, String> instanceToEndpoint = HashBiMap.create(instances.size());
    for (String instance : instances) {
      String instanceAdminEndpoint;
      try {
        instanceAdminEndpoint = _instanceAdminEndpointCache.get(instance);
      } catch (Exception e) {
        String errorMessage =
            "Caught exception while getting instance admin endpoint for instance: " + instance + ". Error message: "
                + e.getMessage();
        LOGGER.error(errorMessage, e);
        throw new InvalidConfigException(errorMessage);
      }
      instanceToEndpoint.put(instance, instanceAdminEndpoint);
    }
    return instanceToEndpoint;
  }

  /// Returns the service identity provider used for outbound Server admin API requests.
  ///
  /// Callers must resolve the headers for each request so providers that rotate credentials are honored.
  public AuthProvider getServerAdminAuthProvider() {
    return _serverAdminAuthProvider;
  }

  /// Helper method to return a list of tables that exists and matches the given table name and type, or throws
  /// [ControllerApplicationException] if no table found.
  ///
  /// When table type is `null`, try to match both OFFLINE and REALTIME table.
  ///
  /// @param tableName Table name with or without type suffix
  /// @param tableType Table type
  /// @return List of existing table names with type suffix
  public List<String> getExistingTableNamesWithType(String tableName, @Nullable TableType tableType)
      throws TableNotFoundException {
    List<String> tableNamesWithType = new ArrayList<>(2);

    TableType tableTypeFromTableName = TableNameBuilder.getTableTypeFromTableName(tableName);
    if (tableTypeFromTableName != null) {
      // Table name has type suffix

      if (tableType != null && tableType != tableTypeFromTableName) {
        throw new IllegalArgumentException("Table name: " + tableName + " does not match table type: " + tableType);
      }

      if (getTableConfig(tableName) != null) {
        tableNamesWithType.add(tableName);
      }
    } else {
      // Raw table name

      if (tableType == null || tableType == TableType.OFFLINE) {
        String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(tableName);
        if (getTableConfig(offlineTableName) != null) {
          tableNamesWithType.add(offlineTableName);
        }
      }
      if (tableType == null || tableType == TableType.REALTIME) {
        String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(tableName);
        if (getTableConfig(realtimeTableName) != null) {
          tableNamesWithType.add(realtimeTableName);
        }
      }
    }

    if (tableNamesWithType.isEmpty()) {
      throw new TableNotFoundException(
          "Table '" + tableName + (tableType != null ? "_" + tableType : "") + "' not found.");
    }

    return tableNamesWithType;
  }

  /// Computes the start segment replace phase
  ///
  /// 1. Generate a segment lineage entry id
  /// 2. Compute validation on the user inputs
  /// 3. Add the new lineage entry to the segment lineage metadata in the property store
  ///
  /// If the previous lineage entry is "IN_PROGRESS" while having the same "segmentsFrom", this means that some other
  /// job is attempting to replace the same target segments or some previous attempt failed in the middle. Default
  /// behavior to handle this case is to throw the exception and block the protocol. If "forceCleanup=true", we
  /// proactively set the previous lineage to be "REVERTED" and move forward with the existing replacement attempt.
  ///
  /// Update is done with retry logic along with read-modify-write block for achieving atomic update of the lineage
  /// metadata.
  ///
  /// @param tableNameWithType Table name with type
  /// @param segmentsFrom a list of segments to be merged
  /// @param segmentsTo a list of merged segments
  /// @param forceCleanup True for enabling the force segment cleanup
  /// @param customMap
  /// @return Segment lineage entry id
  public String startReplaceSegments(String tableNameWithType, List<String> segmentsFrom, List<String> segmentsTo,
      boolean forceCleanup, Map<String, String> customMap) {
    long startReplaceSegmentsTs = System.currentTimeMillis();
    // Create a segment lineage entry id
    String segmentLineageEntryId = SegmentLineageUtils.generateLineageEntryId();

    validateSegmentsForStartReplace(tableNameWithType, segmentsFrom, segmentsTo,
        new HashSet<>(getSegmentsFor(tableNameWithType, true)));
    Set<String> segmentsFromSet = new HashSet<>(segmentsFrom);
    Set<String> segmentsToSet = new HashSet<>(segmentsTo);
    List<String> segmentsToCleanUp = new ArrayList<>();
    int attemptCount;
    synchronized (getLineageUpdaterLock(tableNameWithType)) {
      try {
        attemptCount = DEFAULT_RETRY_POLICY.attempt(() -> {
          long startReplaceSegmentsTsForAttempt = System.currentTimeMillis();
          // Fetch table config
          TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
          Preconditions.checkState(tableConfig != null, "Failed to find table config for table: %s", tableNameWithType);

          // Fetch the segment lineage metadata
          ZNRecord segmentLineageZNRecord =
              SegmentLineageAccessHelper.getSegmentLineageZNRecord(_propertyStore, tableNameWithType);
          SegmentLineage segmentLineage;
          int expectedVersion;
          if (segmentLineageZNRecord == null) {
            segmentLineage = new SegmentLineage(tableNameWithType);
            expectedVersion = -1;
          } else {
            segmentLineage = SegmentLineage.fromZNRecord(segmentLineageZNRecord);
            expectedVersion = segmentLineageZNRecord.getVersion();
          }
          // Check that the segment lineage entry id doesn't exist in the segment lineage
          Preconditions.checkState(segmentLineage.getLineageEntry(segmentLineageEntryId) == null,
              "Entry id: %s already exists in the segment lineage for table: %s", segmentLineageEntryId,
              tableNameWithType);

          // The check before the lock can be stale because a concurrent 'endReplaceSegments' or revert may change which
          // segments are served. Re-run it against the lineage read here, which the versioned write below guards.
          Set<String> servedSegments = new HashSet<>(getSegmentsFor(tableNameWithType, false));
          SegmentLineageUtils.filterSegmentsBasedOnLineageInPlace(servedSegments, segmentLineage);
          validateSegmentsForStartReplace(tableNameWithType, segmentsFrom, segmentsTo, servedSegments);

          Iterator<Map.Entry<String, LineageEntry>> entryIterator =
              segmentLineage.getLineageEntries().entrySet().iterator();
          while (entryIterator.hasNext()) {
            Map.Entry<String, LineageEntry> entry = entryIterator.next();
            String entryId = entry.getKey();
            LineageEntry lineageEntry = entry.getValue();

            // If the lineage entry is in 'REVERTED' state, no need to go through the validation because we can regard
            // the entry as not existing.
            if (lineageEntry.getState() == LineageEntryState.REVERTED) {
              // When 'forceCleanup' is enabled, proactively clean up 'segmentsTo' since it's safe to do so.
              if (forceCleanup) {
                segmentsToCleanUp.addAll(lineageEntry.getSegmentsTo());
              }
              continue;
            }

            // By here, the lineage entry is either 'IN_PROGRESS' or 'COMPLETED'.

            // When 'forceCleanup' is enabled, we need to proactively clean up at the following cases:
            // 1. Revert the lineage entry when we find the lineage entry with overlapped 'segmentsFrom' or 'segmentsTo'
            //    values. This is used to un-block the segment replacement protocol if the previous attempt failed in
            //    the middle.
            // 2. Proactively delete the oldest data snapshot to make sure that we only keep at most 2 data snapshots
            //    at any time in case of REFRESH use case.
            if (forceCleanup) {
              if (lineageEntry.getState() == LineageEntryState.IN_PROGRESS && (
                  !Collections.disjoint(segmentsFromSet, lineageEntry.getSegmentsFrom()) || !Collections.disjoint(
                      segmentsToSet, lineageEntry.getSegmentsTo()))) {
                LOGGER.info(
                    "Detected the incomplete lineage entry with overlapped 'segmentsFrom' or 'segmentsTo'. Deleting or "
                        + "reverting the lineage entry to unblock the new segment protocol. tableNameWithType={}, "
                        + "entryId={}, segmentsFrom={}, segmentsTo={}", tableNameWithType, entryId,
                    lineageEntry.getSegmentsFrom(), lineageEntry.getSegmentsTo());

                // Delete the 'IN_PROGRESS' entry or update it to 'REVERTED'
                // Delete or update segmentsTo of the entry to revert to handle the case of rerunning the protocol:
                // Initial state:
                //   Entry1: { segmentsFrom: [s1, s2], segmentsTo: [s3, s4], status: IN_PROGRESS}
                // 1. Rerunning the protocol with s4 and s5, s4 should not be deleted to avoid race conditions of
                // concurrent data pushes and deletions:
                //   Entry1: { segmentsFrom: [s1, s2], segmentsTo: [s3], status: REVERTED}
                //   Entry2: { segmentsFrom: [s1, s2], segmentsTo: [s4, s5], status: IN_PROGRESS}
                // 2. Rerunning the protocol with s3 and s4, we can simply remove the 'IN_PROGRESS' entry:
                //   Entry2: { segmentsFrom: [s1, s2], segmentsTo: [s3, s4], status: IN_PROGRESS}
                List<String> segmentsToForEntryToRevert = new ArrayList<>(lineageEntry.getSegmentsTo());
                segmentsToForEntryToRevert.removeAll(segmentsTo);
                if (segmentsToForEntryToRevert.isEmpty()) {
                  // Delete 'IN_PROGRESS' entry if the segmentsTo is empty
                  entryIterator.remove();
                } else {
                  // Update the lineage entry to 'REVERTED'
                  entry.setValue(new LineageEntry(lineageEntry.getSegmentsFrom(), segmentsToForEntryToRevert,
                      LineageEntryState.REVERTED, System.currentTimeMillis(),
                      lineageEntry.isAutoCompleteLineageEntry()));
                }

                // Add segments for proactive clean-up.
                segmentsToCleanUp.addAll(segmentsToForEntryToRevert);
              } else if (lineageEntry.getState() == LineageEntryState.COMPLETED && "REFRESH".equalsIgnoreCase(
                  IngestionConfigUtils.getBatchSegmentIngestionType(tableConfig)) && CollectionUtils.isEqualCollection(
                  segmentsFrom, lineageEntry.getSegmentsTo())) {
                // This part of code assumes that we only allow at most 2 data snapshots at a time by proactively
                // deleting the older snapshots (for REFRESH tables).
                //
                // e.g. (Seg_0, Seg_1, Seg_2) -> (Seg_3, Seg_4, Seg_5)  // previous lineage
                //      (Seg_3, Seg_4, Seg_5) -> (Seg_6, Seg_7, Seg_8)  // current lineage to be updated
                // -> proactively delete (Seg_0, Seg_1, Seg_2) since we want to keep 2 data snapshots
                //    (Seg_3, Seg_4, Seg_5), (Seg_6, Seg_7, Seg_8) only to avoid the disk space waste.
                //
                // TODO: make the number of allowed snapshots configurable to allow users to keep at most N snapshots
                //       of data. We need to traverse the lineage by N steps instead of 2 steps. We can build the
                //       reverse hash map (segmentsTo -> segmentsFrom) and traverse up to N times before deleting.
                LOGGER.info(
                    "Proactively deleting the replaced segments for REFRESH table to avoid the excessive disk waste. "
                        + "tableNameWithType={}, segmentsToCleanUp={}", tableNameWithType,
                    lineageEntry.getSegmentsFrom());
                segmentsToCleanUp.addAll(lineageEntry.getSegmentsFrom());
              }
            } else {
              // Check that any segment from 'segmentsFrom' does not appear twice.
              if (!segmentsFrom.isEmpty()) {
                Set<String> segmentsFromInLineageEntry = new HashSet<>(lineageEntry.getSegmentsFrom());
                if (!segmentsFromInLineageEntry.isEmpty()) {
                  for (String segment : segmentsFrom) {
                    Preconditions.checkState(!segmentsFromInLineageEntry.contains(segment),
                        "Segment: %s from 'segmentsFrom' exists in table: %s, entry id: %s as 'segmentsFrom'"
                            + " (replacing a replaced segment)", segment, tableNameWithType, entryId);
                  }
                }
              }

              if (!segmentsTo.isEmpty()) {
                Set<String> segmentsToInLineageEntry = new HashSet<>(lineageEntry.getSegmentsTo());
                if (!segmentsToInLineageEntry.isEmpty()) {
                  for (String segment : segmentsTo) {
                    Preconditions.checkState(!segmentsToInLineageEntry.contains(segment),
                        "Segment: %s from 'segmentsTo' exists in table: %s, entry id: %s as 'segmentTo'"
                            + " (name conflict)", segment, tableNameWithType, entryId);
                  }
                }
              }
            }
          }

          // Update lineage entry
          segmentLineage.addLineageEntry(segmentLineageEntryId,
              new LineageEntry(segmentsFrom, segmentsTo, LineageEntryState.IN_PROGRESS, System.currentTimeMillis()));

          _lineageManager.updateLineageForStartReplaceSegments(tableConfig, segmentLineageEntryId, customMap,
              segmentLineage);
          // Write back to the lineage entry to the property store
          if (SegmentLineageAccessHelper.writeSegmentLineage(_propertyStore, segmentLineage, expectedVersion)) {
            LOGGER.info("startReplaceSegments completed in {} ms.",
                System.currentTimeMillis() - startReplaceSegmentsTsForAttempt);
            return true;
          } else {
            LOGGER.warn("Failed to write segment lineage for table: {}", tableNameWithType);
            return false;
          }
        });
      } catch (Exception e) {
        String errorMsg =
            "Failed to update the segment lineage during startReplaceSegments. (tableName = " + tableNameWithType
                + ", segmentsFrom = " + segmentsFrom + ", segmentsTo = " + segmentsTo + ")";
        LOGGER.error(errorMsg, e);
        throw new RuntimeException(errorMsg, e);
      }
    }

    // Trigger the proactive segment clean up if needed. Once the lineage is updated in the property store, it
    // is safe to physically delete segments.
    if (!segmentsToCleanUp.isEmpty()) {
      LOGGER.info("Cleaning up the segments while startReplaceSegments: {}", segmentsToCleanUp);
      deleteSegmentsForLineageCleanup(tableNameWithType, segmentsToCleanUp);
    }

    // Only successful attempt can reach here
    LOGGER.info("startReplaceSegments is successfully processed in {} ms on attempt: {}. "
            + "(tableNameWithType = {}, segmentsFrom = {}, segmentsTo = {}, segmentLineageEntryId = {})",
        System.currentTimeMillis() - startReplaceSegmentsTs, attemptCount + 1, tableNameWithType, segmentsFrom,
        segmentsTo, segmentLineageEntryId);
    return segmentLineageEntryId;
  }

  /// Checks that every segment in 'segmentsFrom' is served and no segment in 'segmentsTo' is. 'servedSegments' must
  /// exclude the segments hidden by the segment lineage.
  private static void validateSegmentsForStartReplace(String tableNameWithType, List<String> segmentsFrom,
      List<String> segmentsTo, Set<String> servedSegments) {
    for (String segment : segmentsFrom) {
      Preconditions.checkState(servedSegments.contains(segment),
          "Segment: %s from 'segmentsFrom' does not exist in table: %s", segment, tableNameWithType);
    }
    for (String segment : segmentsTo) {
      Preconditions.checkState(!servedSegments.contains(segment), "Segment: %s from 'segmentsTo' exists in table: %s",
          segment, tableNameWithType);
    }
  }

  /// Computes the end segment replace phase
  ///
  /// 1. Compute validation
  /// 2. Update the lineage entry state to "COMPLETED" and write metadata to the property store
  ///
  /// Update is done with retry logic along with read-modify-write block for achieving atomic update of the lineage
  /// metadata.
  /// @param tableNameWithType
  /// @param segmentLineageEntryId
  /// @param endReplaceSegmentsRequest
  public void endReplaceSegments(String tableNameWithType, String segmentLineageEntryId,
      @Nullable EndReplaceSegmentsRequest endReplaceSegmentsRequest) {
    long endReplaceSegmentsTs = System.currentTimeMillis();
    int attemptCount;
    try {
      attemptCount = _endReplaceSegmentsRetryPolicy.attempt(() -> {
        long endReplaceSegmentsTsForAttempt = System.currentTimeMillis();
        // Fetch the segment lineage and look up the lineage entry based on the entry id.
        SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, tableNameWithType);
        Preconditions.checkState(segmentLineage != null, "Failed to find segment lineage for table: %s",
            tableNameWithType);

        LineageEntry lineageEntry = segmentLineage.getLineageEntry(segmentLineageEntryId);
        Preconditions.checkState(lineageEntry != null, "Failed to find entry id: %s from segment lineage for table: %s",
            segmentLineageEntryId, tableNameWithType);

        // NO-OPS if the entry is already 'COMPLETED', reject if the entry is 'REVERTED'
        if (lineageEntry.getState() == LineageEntryState.COMPLETED) {
          LOGGER.info("Found lineage entry is already in COMPLETED status. (tableNameWithType = {}, "
              + "segmentLineageEntryId = {})", tableNameWithType, segmentLineageEntryId);
          return true;
        } else if (lineageEntry.getState() == LineageEntryState.REVERTED) {
          String errorMsg = "The target lineage entry state is not 'IN_PROGRESS'. Cannot update to 'COMPLETED' state. "
              + "(tableNameWithType=" + tableNameWithType + ", segmentLineageEntryId=" + segmentLineageEntryId
              + ", state=" + lineageEntry.getState() + ")";
          LOGGER.error(errorMsg);
          throw new RuntimeException(errorMsg);
        }

        Set<String> segmentsForTable = new HashSet<>(getSegmentsFor(tableNameWithType, false));
        // Re-validate that every segmentsFrom is still present in IdealState.
        // If a segment was deleted concurrently while it was added in the LineageEntry,
        // the lineage entry is now corrupt and should be reverted.
        List<String> missingSegmentsFrom = new ArrayList<>();
        for (String segment : lineageEntry.getSegmentsFrom()) {
          if (!segmentsForTable.contains(segment)) {
            missingSegmentsFrom.add(segment);
          }
        }
        if (!missingSegmentsFrom.isEmpty()) {
          String errorMsg = "Cannot complete segment replacement: segments from 'segmentsFrom' no longer exist in "
              + "IdealState (likely deleted by a concurrent request). Recover by calling revertReplaceSegments with "
              + "forceRevert=true. (tableNameWithType=" + tableNameWithType + ", segmentLineageEntryId="
              + segmentLineageEntryId + ", missingSegmentsFrom=" + missingSegmentsFrom + ")";
          LOGGER.error(errorMsg);
          throw new RuntimeException(errorMsg);
        }

        List<String> segmentsTo = lineageEntry.getSegmentsTo();
        if (endReplaceSegmentsRequest != null && !endReplaceSegmentsRequest.getSegmentsTo().isEmpty()) {
          Set<String> segmentsToInSet = new HashSet<>(segmentsTo);
          // Check that the segments generated is a subset of the original segmentsTo list.
          for (String segment : endReplaceSegmentsRequest.getSegmentsTo()) {
            Preconditions.checkState(segmentsToInSet.contains(segment),
                "Segment: %s from EndReplaceSegmentsRequest does not exist in original segmentsTo list "
                    + "used while starting segment replacement: %s", segment, tableNameWithType);
          }
          segmentsTo = endReplaceSegmentsRequest.getSegmentsTo();
        }

        // Check that all the segments from 'segmentsTo' exist in the table
        for (String segment : segmentsTo) {
          Preconditions.checkState(segmentsForTable.contains(segment),
              "Segment: %s from 'segmentsTo' does not exist in table: %s", segment, tableNameWithType);
        }

        // Check that all the segments from 'segmentsTo' become ONLINE in the external view
        if (!waitForSegmentsBecomeOnline(tableNameWithType, segmentsTo)) {
          return false;
        }
        // Could be used to perform operation before segments replacement
        preSegmentReplaceUpdateRouting(tableNameWithType, segmentsTo, lineageEntry.getSegmentsFrom());
        // Update lineage entry
        LineageEntry lineageEntryToUpdate =
            new LineageEntry(lineageEntry.getSegmentsFrom(), segmentsTo, LineageEntryState.COMPLETED,
                System.currentTimeMillis(), lineageEntry.isAutoCompleteLineageEntry());

        TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
        Map<String, String> customMap =
            endReplaceSegmentsRequest == null ? null : endReplaceSegmentsRequest.getCustomMap();
        if (writeLineageEntryWithLock(tableConfig, segmentLineageEntryId, lineageEntryToUpdate, lineageEntry,
            _propertyStore, LineageUpdateType.END, customMap)) {
          // If the segment lineage metadata is successfully updated, we need to trigger brokers to rebuild the
          // routing table because it is possible that there has been no EV change but the routing result may be
          // different after updating the lineage entry.
          sendRoutingTableRebuildMessage(tableNameWithType);
          LOGGER.info("endReplaceSegments completed in {} ms.",
              System.currentTimeMillis() - endReplaceSegmentsTsForAttempt);
          return true;
        } else {
          LOGGER.warn("Failed to write segment lineage for table: {}", tableNameWithType);
          return false;
        }
      });
    } catch (Exception e) {
      String errorMsg =
          "Failed to update the segment lineage during endReplaceSegments. (tableName = " + tableNameWithType
              + ", segmentLineageEntryId = " + segmentLineageEntryId + ")";
      LOGGER.error(errorMsg, e);
      throw new RuntimeException(errorMsg, e);
    }

    // Only successful attempt can reach here
    LOGGER.info("endReplaceSegments is successfully processed in {} ms on attempt: {}. (tableNameWithType = {}, "
            + "segmentLineageEntryId = {})", System.currentTimeMillis() - endReplaceSegmentsTs, attemptCount + 1,
        tableNameWithType, segmentLineageEntryId);

    notifyMaterializedViewConsistencyManagerForReplace(tableNameWithType, segmentLineageEntryId);
  }

  /// This method can be overridden to perform custom operations before updating the routing table
  /// to switch routing from the old segments (`segmentsFrom`) to the new segments (`segmentsTo`).
  /// One example usage of this method could be triggering a pageCache warmup operation on the server
  /// for the specified table and segments. For refresh tables, this ensures that the new segments
  /// are warmed up and ready for query availability before the routing table is updated.
  ///
  /// Example:
  /// To warm up specific segments of the "salesData_OFFLINE" table:
  ///   - tableNameWithType: "salesData_OFFLINE"
  ///   - segmentsTo: \["newSegment1", "newSegment2", "newSegment3"\]
  ///   - segmentsFrom: \["oldSegment1", "oldSegment2", "oldSegment3"\]
  ///
  /// @param tableNameWithType The name and type of the table for which operations need to be performed
  ///                          before switching routing from `segmentsFrom` to `segmentsTo`.
  /// @param segmentsTo A list of new segments that need to be prepared (e.g., warmed up) before
  ///                   they are made available for querying.
  /// @param segmentsFrom A list of old segments that are currently routed for queries, in case some operation is needed
  ///                     on it.
  protected void preSegmentReplaceUpdateRouting(String tableNameWithType, List<String> segmentsTo,
      List<String> segmentsFrom) {
    _pageCacheWarmupControllerExecutor.triggerPageCacheWarmup(tableNameWithType, segmentsTo);
  }

  /// List the segment lineage
  ///
  /// @param tableNameWithType
  public SegmentLineage listSegmentLineage(String tableNameWithType) {
    return SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, tableNameWithType);
  }

  /// Revert the segment replacement
  ///
  /// 1. Compute validation
  /// 2. Update the lineage entry state to "REVERTED" and write metadata to the property store
  ///
  /// Update is done with retry logic along with read-modify-write block for achieving atomic update of the lineage
  /// metadata.
  /// @param tableNameWithType
  /// @param segmentLineageEntryId
  /// @param revertReplaceSegmentsRequest
  public void revertReplaceSegments(String tableNameWithType, String segmentLineageEntryId, boolean forceRevert,
      @Nullable RevertReplaceSegmentsRequest revertReplaceSegmentsRequest) {
    try {
      DEFAULT_RETRY_POLICY.attempt(() -> {
        // Fetch the segment lineage metadata
        ZNRecord segmentLineageZNRecord =
            SegmentLineageAccessHelper.getSegmentLineageZNRecord(_propertyStore, tableNameWithType);
        Preconditions.checkState(segmentLineageZNRecord != null, "Failed to find segment lineage for table: %s",
            tableNameWithType);
        SegmentLineage segmentLineage = SegmentLineage.fromZNRecord(segmentLineageZNRecord);

        // Look up the lineage entry based on the segment lineage entry id
        LineageEntry lineageEntry = segmentLineage.getLineageEntry(segmentLineageEntryId);
        Preconditions.checkState(lineageEntry != null, "Failed to find entry id: %s from segment lineage for table: %s",
            segmentLineageEntryId, tableNameWithType);

        // Do not allow reverting 'REVERTED' lineage entry. Allow reverting 'IN_PROGRESS' lineage entry only when
        // 'forceRevert' is set to true
        Preconditions.checkState(lineageEntry.getState() != LineageEntryState.REVERTED && (
                lineageEntry.getState() != LineageEntryState.IN_PROGRESS || forceRevert),
            "Lineage state is not valid. Cannot update the lineage entry to be 'REVERTED'. (tableNameWithType=%s, "
                + "segmentLineageEntryId=%s, segmentLineageEntryState=%s, forceRevert=%s)", tableNameWithType,
            segmentLineageEntryId, lineageEntry.getState(), forceRevert);

        // Do not allow reverting 'COMPLETED' lineage entry when 'segmentsFrom' do not exist in the ideal state
        if (lineageEntry.getState() == LineageEntryState.COMPLETED) {
          Set<String> onlineSegments = getOnlineSegmentsFromIdealState(tableNameWithType, true);
          for (String segment : lineageEntry.getSegmentsFrom()) {
            Preconditions.checkState(onlineSegments.contains(segment),
                "Segment: %s from 'segmentsFrom' does not exist in table: %s (reverting a deleted segment)", segment,
                tableNameWithType);
          }
        }

        // Do not allow reverting the lineage entry which segments in 'segmentsTo' appear in 'segmentsFrom' of other
        // 'IN_PROGRESS' or 'COMPLETED' entries. E.g. we do not allow reverting entry1 because it will block reverting
        // entry2.
        // entry1: {(Seg_0, Seg_1, Seg_2) -> (Seg_3, Seg_4, Seg_5), COMPLETED}
        // entry2: {(Seg_3, Seg_4, Seg_5) -> (Seg_6, Seg_7, Seg_8), IN_PROGRESS/COMPLETED}
        // TODO: need to expand the logic to revert multiple entries in one go when we support > 2 data snapshots
        List<String> segmentsTo = lineageEntry.getSegmentsTo();
        if (!segmentsTo.isEmpty()) {
          for (Map.Entry<String, LineageEntry> entry : segmentLineage.getLineageEntries().entrySet()) {
            String currentEntryId = entry.getKey();
            LineageEntry currentLineageEntry = entry.getValue();
            if (currentLineageEntry.getState() == LineageEntryState.IN_PROGRESS
                || currentLineageEntry.getState() == LineageEntryState.COMPLETED) {
              Set<String> segmentsFromInLineageEntry = new HashSet<>(currentLineageEntry.getSegmentsFrom());
              if (!segmentsFromInLineageEntry.isEmpty()) {
                for (String segment : segmentsTo) {
                  Preconditions.checkState(!segmentsFromInLineageEntry.contains(segment),
                      "Segment: %s from 'segmentsTo' exists in table: %s, entry id: %s as 'segmentsTo'"
                          + " (reverting a merged segment)", segment, tableNameWithType, currentEntryId);
                }
              }
            }
          }
        }

        // Update segment lineage entry to 'REVERTED'
        LineageEntry lineageEntryToUpdate =
            new LineageEntry(lineageEntry.getSegmentsFrom(), lineageEntry.getSegmentsTo(), LineageEntryState.REVERTED,
                System.currentTimeMillis(), lineageEntry.isAutoCompleteLineageEntry());

        TableConfig tableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
        Map<String, String> customMap =
            revertReplaceSegmentsRequest == null ? null : revertReplaceSegmentsRequest.getCustomMap();
        if (writeLineageEntryWithLock(tableConfig, segmentLineageEntryId, lineageEntryToUpdate, lineageEntry,
            _propertyStore, LineageUpdateType.REVERT, customMap)) {
          // If the segment lineage metadata is successfully updated, we need to trigger brokers to rebuild the
          // routing table because it is possible that there has been no EV change but the routing result may be
          // different after updating the lineage entry.
          sendRoutingTableRebuildMessage(tableNameWithType);

          // Invoke the proactive clean-up for segments that we no longer needs
          if (!segmentsTo.isEmpty()) {
            deleteSegmentsForLineageCleanup(tableNameWithType, segmentsTo);
          }
          return true;
        } else {
          LOGGER.warn("Failed to write segment lineage for table: {}", tableNameWithType);
          return false;
        }
      });
    } catch (Exception e) {
      String errorMsg =
          "Failed to update the segment lineage during revertReplaceSegments. (tableName = " + tableNameWithType
              + ", segmentLineageEntryId = " + segmentLineageEntryId + ")";
      LOGGER.error(errorMsg, e);
      throw new RuntimeException(errorMsg, e);
    }

    // Only successful attempt can reach here
    LOGGER.info("revertReplaceSegments is successfully processed. (tableNameWithType = {}, segmentLineageEntryId = {})",
        tableNameWithType, segmentLineageEntryId);
  }

  /// Update the lineage entry post acquiring the lineage update lock to increase the chance for successful ZK write.
  /// @param tableConfig table config
  /// @param lineageEntryId lineage entry id
  /// @param lineageEntryToUpdate lineage entry that needs to be updated
  /// @param lineageEntryToMatch lineage entry that needs to match with the entry from the newly fetched segment
  ///                            lineage.
  /// @param propertyStore property store
  /// @param lineageUpdateType
  /// @param customMap
  private boolean writeLineageEntryWithLock(TableConfig tableConfig, String lineageEntryId,
      LineageEntry lineageEntryToUpdate, LineageEntry lineageEntryToMatch, ZkHelixPropertyStore<ZNRecord> propertyStore,
      LineageUpdateType lineageUpdateType, Map<String, String> customMap) {
    String tableNameWithType = tableConfig.getTableName();
    synchronized (getLineageUpdaterLock(tableNameWithType)) {
      // retry attempts are made to account for the distributed update from other controllers
      for (int i = 0; i < DEFAULT_SEGMENT_LINEAGE_UPDATE_NUM_RETRY; i++) {
        // Fetch the segment lineage
        ZNRecord segmentLineageToUpdateZNRecord =
            SegmentLineageAccessHelper.getSegmentLineageZNRecord(propertyStore, tableConfig.getTableName());
        int expectedVersion = segmentLineageToUpdateZNRecord.getVersion();
        SegmentLineage segmentLineageToUpdate = SegmentLineage.fromZNRecord(segmentLineageToUpdateZNRecord);
        LineageEntry currentLineageEntry = segmentLineageToUpdate.getLineageEntry(lineageEntryId);

        // If the lineage entry doesn't match with the previously fetched lineage, we need to fail the request.
        if (!currentLineageEntry.equals(lineageEntryToMatch)) {
          String errorMsg =
              "Aborting the to update lineage entry since we find that the entry has been modified for " + "table "
                  + tableConfig.getTableName() + ", entry id: " + lineageEntryId;
          LOGGER.error(errorMsg);
          throw new RuntimeException(errorMsg);
        }

        // Update lineage entry
        segmentLineageToUpdate.updateLineageEntry(lineageEntryId, lineageEntryToUpdate);
        switch (lineageUpdateType) {
          case END:
            _lineageManager.updateLineageForEndReplaceSegments(tableConfig, lineageEntryId, customMap,
                segmentLineageToUpdate);
            break;
          case REVERT:
            _lineageManager.updateLineageForRevertReplaceSegments(tableConfig, lineageEntryId, customMap,
                segmentLineageToUpdate);
            break;
          default:
            String errorMsg = "Aborting the lineage entry update with type: " + lineageUpdateType + ", as the allowed "
                + "update types in this method are END and REVERT";
            throw new IllegalStateException(errorMsg);
        }

        // Write back to the lineage entry
        if (SegmentLineageAccessHelper.writeSegmentLineage(propertyStore, segmentLineageToUpdate, expectedVersion)) {
          return true;
        }
      }
    }
    return false;
  }

  private boolean waitForSegmentsBecomeOnline(String tableNameWithType, List<String> segmentsToCheck)
      throws InterruptedException {
    long endTimeMs = System.currentTimeMillis() + _segmentReplaceExternalViewMaxWaitMs;
    String segmentNotOnline;
    do {
      segmentNotOnline = null;
      Set<String> onlineSegments = getOnlineSegmentsFromExternalView(tableNameWithType);
      for (String segment : segmentsToCheck) {
        if (!onlineSegments.contains(segment)) {
          segmentNotOnline = segment;
          break;
        }
      }
      if (segmentNotOnline == null) {
        return true;
      }
      Thread.sleep(_segmentReplaceExternalViewCheckIntervalMs);
    } while (System.currentTimeMillis() < endTimeMs);
    LOGGER.warn("Timed out while waiting for segment: {} to become ONLINE for table: {}", segmentNotOnline,
        tableNameWithType);
    return false;
  }

  public Set<String> getOnlineSegmentsFromIdealState(String tableNameWithType, boolean includeConsuming) {
    IdealState tableIdealState = getTableIdealState(tableNameWithType);
    Preconditions.checkState((tableIdealState != null), "Table ideal state is null");
    Map<String, Map<String, String>> segmentAssignment = tableIdealState.getRecord().getMapFields();
    Set<String> matchingSegments = new HashSet<>(HashUtil.getHashMapCapacity(segmentAssignment.size()));
    for (Map.Entry<String, Map<String, String>> entry : segmentAssignment.entrySet()) {
      Map<String, String> instanceStateMap = entry.getValue();
      if (instanceStateMap.containsValue(SegmentStateModel.ONLINE) || (includeConsuming
          && instanceStateMap.containsValue(SegmentStateModel.CONSUMING))) {
        matchingSegments.add(entry.getKey());
      }
    }
    return matchingSegments;
  }

  public Set<String> getOnlineSegmentsFromExternalView(String tableNameWithType) {
    ExternalView externalView = getTableExternalView(tableNameWithType);
    if (externalView == null) {
      LOGGER.warn("External view is null for table ({})", tableNameWithType);
      return Set.of();
    }
    Map<String, Map<String, String>> segmentAssignment = externalView.getRecord().getMapFields();
    Set<String> onlineSegments = new HashSet<>(HashUtil.getHashMapCapacity(segmentAssignment.size()));
    for (Map.Entry<String, Map<String, String>> entry : segmentAssignment.entrySet()) {
      Map<String, String> instanceStateMap = entry.getValue();
      if (instanceStateMap.containsValue(SegmentStateModel.ONLINE) || instanceStateMap.containsValue(
          SegmentStateModel.CONSUMING)) {
        onlineSegments.add(entry.getKey());
      }
    }
    return onlineSegments;
  }

  public TableStatsHumanReadable getTableStatsHumanReadable(String tableNameWithType) {
    String zkPath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableNameWithType);
    Stat stat = _propertyStore.getStat(zkPath, AccessOption.PERSISTENT);
    Preconditions.checkState(stat != null, "Failed to read ZK stats for table: %s", tableNameWithType);
    String creationTime = SIMPLE_DATE_FORMAT.format(Instant.ofEpochMilli(stat.getCtime()));
    return new TableStatsHumanReadable(creationTime);
  }

  public Stat getTableStat(String tableNameWithType) {
    String zkPath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableNameWithType);
    return _propertyStore.getStat(zkPath, AccessOption.PERSISTENT);
  }

  public Stat getSchemaStat(String schemaName) {
    String zkPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    return _propertyStore.getStat(zkPath, AccessOption.PERSISTENT);
  }

  /// Returns map of tableName in default database to list of live brokers
  /// @return Map of tableName to list of ONLINE brokers serving the table
  public Map<String, List<InstanceInfo>> getTableToLiveBrokersMapping() {
    return getTableToLiveBrokersMapping(null, null);
  }

  /// Returns map of tableName to list of live brokers
  /// @param databaseName database to get the tables from
  /// @return Map of tableName to list of ONLINE brokers serving the table
  public Map<String, List<InstanceInfo>> getTableToLiveBrokersMapping(@Nullable String databaseName) {
    return getTableToLiveBrokersMapping(databaseName, null);
  }

  /// Returns map of tableName in default database to list of live brokers
  /// @param tables table list to get the tables from
  /// @return Map of tableName to list of ONLINE brokers serving the table
  public Map<String, List<InstanceInfo>> getTableToLiveBrokersMapping(@Nullable List<String> tables) {
    return getTableToLiveBrokersMapping(null, tables);
  }

  /// Returns map of tableName to list of live brokers
  /// @param databaseName database to get the tables from
  /// @param tables table list to get the tables from
  /// @return Map of tableName to list of ONLINE brokers serving the table
  public Map<String, List<InstanceInfo>> getTableToLiveBrokersMapping(@Nullable String databaseName,
      @Nullable List<String> tables) {
    ExternalView ev = _helixDataAccessor.getProperty(_keyBuilder.externalView(Helix.BROKER_RESOURCE_INSTANCE));
    if (ev == null) {
      throw new IllegalStateException("Failed to find external view for " + Helix.BROKER_RESOURCE_INSTANCE);
    }

    Set<String> tableSet = null;
    if (CollectionUtils.isNotEmpty(tables)) {
      tableSet = Sets.newHashSetWithExpectedSize(tables.size());
      for (String table : tables) {
        tableSet.add(DatabaseUtils.translateTableName(table, databaseName));
      }
    }

    // Map of instanceId -> InstanceConfig
    Map<String, InstanceConfig> instanceConfigMap = HelixHelper.getInstanceConfigs(_helixZkManager)
        .stream()
        .collect(Collectors.toMap(InstanceConfig::getInstanceName, Function.identity()));

    Map<String, List<InstanceInfo>> result = new HashMap<>();
    ZNRecord znRecord = ev.getRecord();
    for (Map.Entry<String, Map<String, String>> tableToBrokersEntry : znRecord.getMapFields().entrySet()) {
      String tableNameWithType = tableToBrokersEntry.getKey();
      if (!DatabaseUtils.isPartOfDatabase(tableNameWithType, databaseName)) {
        continue;
      }
      if (tableSet != null && !tableSet.contains(tableNameWithType) && !tableSet.contains(
          TableNameBuilder.extractRawTableName(tableNameWithType))) {
        continue;
      }
      Map<String, String> brokersToState = tableToBrokersEntry.getValue();
      List<InstanceInfo> hosts = new ArrayList<>();
      for (Map.Entry<String, String> brokerEntry : brokersToState.entrySet()) {
        if ("ONLINE".equalsIgnoreCase(brokerEntry.getValue()) && instanceConfigMap.containsKey(brokerEntry.getKey())) {
          InstanceConfig instanceConfig = instanceConfigMap.get(brokerEntry.getKey());
          hosts.add(new InstanceInfo(instanceConfig.getInstanceName(), instanceConfig.getHostName(),
              Integer.parseInt(instanceConfig.getPort()), Integer.parseInt(HelixHelper.getGrpcPort(instanceConfig))));
        }
      }
      if (!hosts.isEmpty()) {
        result.put(tableNameWithType, hosts);
      }
    }
    return result;
  }

  /// Return the list of live brokers serving the corresponding table. Based on the
  /// input tableName, there can be 3 cases:
  ///
  /// 1. If the tableName has a type-suffix, then brokers for only that table-type
  ///    will be returned.
  /// 2. If the tableName doesn't have a type-suffix and there's only 1 type for that
  ///    table, then the brokers for that table-type would be returned.
  /// 3. If the tableName doesn't have a type-suffix and there are both REALTIME
  ///    and OFFLINE tables, then the intersection of the brokers for the two table-types
  ///    would be returned. Intersection is taken since the method guarantees to return
  ///    brokers which can serve the given table.
  ///
  /// @param tableName name of table with or without type suffix.
  /// @return list of brokers serving the given table in the format: Broker_hostname_port.
  /// @throws TableNotFoundException when no table exists with the given name.
  public List<String> getLiveBrokersForTable(String tableName)
      throws TableNotFoundException {
    ExternalView ev = _helixDataAccessor.getProperty(_keyBuilder.externalView(Helix.BROKER_RESOURCE_INSTANCE));
    if (ev == null) {
      throw new IllegalStateException("Failed to find external view for " + Helix.BROKER_RESOURCE_INSTANCE);
    }
    TableType inputTableType = TableNameBuilder.getTableTypeFromTableName(tableName);
    if (inputTableType != null) {
      if (!hasTable(tableName)) {
        throw new TableNotFoundException("Table=" + tableName + " not found");
      }
      return getLiveBrokersForTable(ev, tableName);
    }
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(tableName);
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(tableName);
    boolean hasOfflineTable = hasTable(offlineTableName);
    boolean hasRealtimeTable = hasTable(realtimeTableName);
    if (!hasOfflineTable && !hasRealtimeTable) {
      throw new TableNotFoundException("Table=" + tableName + " not found");
    }
    if (hasOfflineTable && hasRealtimeTable) {
      Set<String> offlineTables = new HashSet<>(getLiveBrokersForTable(ev, offlineTableName));
      return getLiveBrokersForTable(ev, realtimeTableName).stream()
          .filter(offlineTables::contains)
          .collect(Collectors.toList());
    } else {
      return getLiveBrokersForTable(ev, hasOfflineTable ? offlineTableName : realtimeTableName);
    }
  }

  private List<String> getLiveBrokersForTable(ExternalView ev, String tableNameWithType) {
    Map<String, String> brokerToStateMap = ev.getStateMap(tableNameWithType);
    List<String> hosts = new ArrayList<>();
    if (brokerToStateMap != null) {
      for (Map.Entry<String, String> entry : brokerToStateMap.entrySet()) {
        if ("ONLINE".equalsIgnoreCase(entry.getValue())) {
          hosts.add(entry.getKey());
        }
      }
    }
    return hosts;
  }

  /// Returns the number of replicas for a given table config
  public int getNumReplicas(TableConfig tableConfig) {
    if (tableConfig.isDimTable()) {
      // If the table is a dimension table then fetch the tenant config and get the number of server belonging
      // to the tenant
      TenantConfig tenantConfig = tableConfig.getTenantConfig();
      Set<String> serverInstances = getAllInstancesForServerTenant(tenantConfig.getServer());
      return serverInstances.size();
    }
    return tableConfig.getReplication();
  }

  /// Trigger controller periodic task using helix messaging service
  /// @param tableName Name of table against which task is to be run
  /// @param periodicTaskName Task name
  /// @param taskProperties Extra properties to be passed along
  /// @return Task id for filtering logs, along with success status (whether helix messeages were sent)
  public PeriodicTaskInvocationResponse invokeControllerPeriodicTask(String tableName, String periodicTaskName,
      Map<String, String> taskProperties) {
    String periodicTaskRequestId = API_REQUEST_ID_PREFIX + UUID.randomUUID().toString().substring(0, 8);
    LOGGER.info("[TaskRequestId: {}] Sending periodic task message to all controllers for running task {} against {},"
            + " with properties {}.\"", periodicTaskRequestId, periodicTaskName,
        tableName != null ? " table '" + tableName + "'" : "all tables", taskProperties);
    ClusterMessagingService messagingService = _helixZkManager.getMessagingService();
    RunPeriodicTaskMessage message =
        new RunPeriodicTaskMessage(periodicTaskRequestId, periodicTaskName, tableName, taskProperties);
    int numMessagesSent =
        MessagingServiceUtils.sendIncludingSelf(messagingService, message, Helix.LEAD_CONTROLLER_RESOURCE_NAME);
    LOGGER.info("[TaskRequestId: {}] Periodic task execution message sent to {} controllers.", periodicTaskRequestId,
        numMessagesSent);
    return new PeriodicTaskInvocationResponse(periodicTaskRequestId, numMessagesSent > 0);
  }

  /// Construct a map of all the tags and their respective minimum instance requirements.
  /// The minimum instance requirement is computed by
  /// - for BROKER tenant tag set it to 1 if it hosts any table else set it to 0
  /// - for SERVER tenant tag iterate over all the tables of that tenant and find the maximum table replication.
  /// - for rest of the tags just set it to 0
  /// @return map of tags and their minimum instance requirements
  public Map<String, Integer> minimumInstancesRequiredForTags() {
    Map<String, Integer> tagMinInstanceMap = new HashMap<>();
    for (InstanceConfig instanceConfig : getAllHelixInstanceConfigs()) {
      for (String tag : instanceConfig.getTags()) {
        tagMinInstanceMap.put(tag, 0);
      }
    }
    for (TableConfig tableConfig : getAllTableConfigs()) {
      String tag =
          TagNameUtils.getServerTagForTenant(tableConfig.getTenantConfig().getServer(), tableConfig.getTableType());
      tagMinInstanceMap.put(tag, Math.max(tagMinInstanceMap.getOrDefault(tag, 0), tableConfig.getReplication()));
      String brokerTag = TagNameUtils.getBrokerTagForTenant(tableConfig.getTenantConfig().getBroker());
      tagMinInstanceMap.put(brokerTag, 1);
    }
    return tagMinInstanceMap;
  }

  public List<QueryWorkloadConfig> getAllQueryWorkloadConfigs() {
    return ZKMetadataProvider.getAllQueryWorkloadConfigs(_propertyStore);
  }

  @Nullable
  public QueryWorkloadConfig getQueryWorkloadConfig(String queryWorkloadName) {
    return ZKMetadataProvider.getQueryWorkloadConfig(_propertyStore, queryWorkloadName);
  }

  public void setQueryWorkloadConfig(QueryWorkloadConfig queryWorkloadConfig) {
    String workloadName = queryWorkloadConfig.getQueryWorkloadName();
    try {
      _queryWorkloadManager.propagateWorkloadUpdateMessage(queryWorkloadConfig);
      // Update the workload config in property store only if the propagation is successful
      if (!ZKMetadataProvider.setQueryWorkloadConfig(_propertyStore, queryWorkloadConfig)) {
        throw new RuntimeException(
            "Failed to set workload config for queryWorkloadName: " + queryWorkloadConfig.getQueryWorkloadName());
      }
    } catch (Exception e) {
      String errorMsg = "Failed to propagate workload update message for queryWorkloadName: " + workloadName;
      LOGGER.error(errorMsg, e);
      throw new RuntimeException(errorMsg, e);
    }
  }

  public void deleteQueryWorkloadConfig(String workload) {
    QueryWorkloadConfig queryWorkloadConfig = getQueryWorkloadConfig(workload);
    if (queryWorkloadConfig == null) {
      LOGGER.warn("Query workload config for {} does not exist, skipping deletion", workload);
      return;
    }
    _queryWorkloadManager.propagateDeleteWorkloadMessage(queryWorkloadConfig);
    ZKMetadataProvider.deleteQueryWorkloadConfig(_propertyStore, workload);
  }

  public QueryWorkloadManager getQueryWorkloadManager() {
    return _queryWorkloadManager;
  }

  /// Retrieves the consumer watermark for a given real-time table.
  ///
  /// The watermark represents the next offset to be consumed for each partition group.
  /// If the latest segment of a partition is in a DONE state, the watermark is the end offset of the completed segment.
  /// Otherwise, it is the start offset of the current consuming segment.
  ///
  /// @param tableName The name of the real-time table (without type suffix).
  /// @return A [WatermarkInductionResult] containing a list of watermarks for each partition group.
  /// @throws TableNotFoundException if the specified real-time table does not exist.
  /// @throws IllegalStateException if the IdealState for the table is not found.
  public WatermarkInductionResult getConsumerWatermarks(String tableName)
      throws TableNotFoundException {
    String tableNameWithType = TableNameBuilder.REALTIME.tableNameWithType(tableName);
    if (!hasRealtimeTable(tableName)) {
      throw new TableNotFoundException("Table " + tableNameWithType + " does not exist");
    }
    TableConfig tableConfig = getTableConfig(tableNameWithType);
    Preconditions.checkNotNull(tableConfig, "Table " + tableNameWithType + "exists but null tableConfig");
    List<StreamConfig> streamConfigs = IngestionConfigUtils.getStreamConfigs(tableConfig);
    IdealState idealState = _helixAdmin.getResourceIdealState(getHelixClusterName(), tableNameWithType);
    if (idealState == null) {
      throw new IllegalStateException("Null IdealState of the table " + tableNameWithType);
    }
    List<PartitionGroupConsumptionStatus> lst =
        _pinotLLCRealtimeSegmentManager.getPartitionGroupConsumptionStatusList(idealState, streamConfigs);
    List<WatermarkInductionResult.Watermark> watermarks = lst.stream().map(status -> {
      int seq = status.getSequenceNumber();
      long startOffset;
      try {
        if ("DONE".equalsIgnoreCase(status.getStatus())) {
          Preconditions.checkNotNull(status.getEndOffset());
          startOffset = NumberUtils.parseLong(status.getEndOffset().toString());
          seq++;
        } else {
          startOffset = NumberUtils.parseLong(status.getStartOffset().toString());
        }
      } catch (NumericException e) {
        throw new RuntimeException(e);
      }
      return new WatermarkInductionResult.Watermark(status.getPartitionGroupId(), seq, startOffset);
    }).collect(Collectors.toList());
    return new WatermarkInductionResult(watermarks);
  }

  public void setQueryWorkloadManager(QueryWorkloadManager queryWorkloadManager) {
    _queryWorkloadManager = queryWorkloadManager;
  }

  /*
   * Uncomment and use for testing on a real cluster
  public static void main(String[] args) throws Exception {
    final String testZk = "test1.zk.com:12345/pinot-cluster";
    final String realZk = "test2.zk.com:12345/pinot-cluster";
    final String zkURL = realZk;
    final String clusterName = "mpSprintDemoCluster";
    final String helixClusterName = clusterName;
    final String controllerInstanceId = "local-hostname";
    final String localDiskDir = "/var/tmp/Controller";
    final long externalViewOnlineToOfflineTimeoutMillis = 100L;
    final boolean isSingleTenantCluster = false;
    final boolean isUpdateStateModel = false;
    MetricsRegistry metricsRegistry = new MetricsRegistry();
    final boolean dryRun = true;
    final String tableName = "testTable";
    final TableType tableType = TableType.OFFLINE;
    PinotHelixResourceManager helixResourceManager =
        new PinotHelixResourceManager(zkURL, helixClusterName, controllerInstanceId, localDiskDir,
            externalViewOnlineToOfflineTimeoutMillis, isSingleTenantCluster, isUpdateStateModel);
    helixResourceManager.start();
    ZNRecord record = helixResourceManager.rebalanceTable(tableName, dryRun, tableType);
    ObjectMapper mapper = new ObjectMapper();
    System.out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(record));
  }
   */

  // ── MV Consistency Manager helpers ──

  /// Persists [MaterializedViewDefinitionMetadata] to ZooKeeper for an MV table at create
  /// time so [#notifyMaterializedViewConsistencyManagerForTableCreate] can register the MV
  /// against the authoritative `baseTables` list rather than depending on its `definedSQL`
  /// re-parse fallback. The scheduler's cold-start path will also find the znode and skip
  /// its own lazy initialisation (see
  /// [org.apache.pinot.materializedview.scheduler.MaterializedViewTaskScheduler#getWatermarkMs]).
  ///
  /// Write semantics:
  ///
  ///   - **Best-effort**: this runs after the table is otherwise fully set up
  ///       (TableConfig persisted, ideal state assigned, BrokerResource updated). Throwing
  ///       here would leave the cluster in a half-committed state — the table is already
  ///       visible to brokers and the rollback handler at the top of `addTable` has been
  ///       passed. Any exception is logged at WARN and we continue; the notify path's
  ///       `extractSourceTableName` fallback keeps registration correct.
  ///   - **`createIfAbsent`**: an existing znode from a prior scheduler cold-start or a
  ///       prior CREATE retry is left in place. The scheduler's createIfAbsent uses the same
  ///       contract, and the
  ///       [MaterializedViewDefinitionMetadataBuilder] produces byte-identical content for
  ///       the same MV, so an existing znode is by construction equivalent to what we would
  ///       write.
  ///   - **Non-MV tables**: early-returns without any ZK round-trips.
  private void persistMaterializedViewDefinitionMetadataBestEffort(TableConfig tableConfig) {
    if (!tableConfig.isMaterializedView()) {
      return;
    }
    String tableNameWithType = tableConfig.getTableName();
    try {
      Map<String, String> taskConfigs = tableConfig.getMaterializedViewTaskConfigs();
      if (taskConfigs == null) {
        // This MV is not materialized by the built-in MaterializedViewTask. A downstream
        // MaterializedViewDdlHandler / task type may materialize it via its own minion runtime; by
        // contract (see MaterializedViewDdlHandler) that runtime also owns its definition metadata
        // and consistency tracking, so the built-in machinery here intentionally does not manage it.
        if (tableConfig.hasMaterializedViewTaskWithDefinedSql()) {
          LOGGER.info("MV table {} uses a non-built-in MV task type; its definition metadata is owned "
                  + "by that task type's runtime — skipping built-in MaterializedViewTask metadata persist",
              tableNameWithType);
        } else {
          LOGGER.warn("MV table {} has no MaterializedViewTask config; skipping definition metadata persist",
              tableNameWithType);
        }
        return;
      }
      String definedSql = taskConfigs.get(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY);
      if (definedSql == null || definedSql.isEmpty()) {
        LOGGER.warn("MV table {} has no definedSQL; skipping definition metadata persist", tableNameWithType);
        return;
      }
      // The source table name MUST be a simple identifier — `MaterializedViewAnalyzer` rejects
      // anything else at validate time, so this call is safe for any MV that reached addTable.
      String sourceRawTableName = MaterializedViewAnalyzer.extractSourceTableName(definedSql);

      String sourceTableWithType = TableNameBuilder.OFFLINE.tableNameWithType(sourceRawTableName);
      TableConfig sourceTableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, sourceTableWithType);
      if (sourceTableConfig == null) {
        sourceTableWithType = TableNameBuilder.REALTIME.tableNameWithType(sourceRawTableName);
        sourceTableConfig = ZKMetadataProvider.getTableConfig(_propertyStore, sourceTableWithType);
      }
      if (sourceTableConfig == null) {
        LOGGER.warn("MV table {} source table '{}' not found in OFFLINE or REALTIME variants; "
            + "skipping definition metadata persist", tableNameWithType, sourceRawTableName);
        return;
      }
      Schema sourceSchema = ZKMetadataProvider.getSchema(_propertyStore, sourceRawTableName);
      if (sourceSchema == null) {
        LOGGER.warn("MV table {} source table '{}' has no schema; skipping definition metadata persist",
            tableNameWithType, sourceRawTableName);
        return;
      }
      String viewRawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
      Schema viewSchema = ZKMetadataProvider.getSchema(_propertyStore, viewRawTableName);
      if (viewSchema == null) {
        LOGGER.warn("MV table {} has no schema; skipping definition metadata persist", tableNameWithType);
        return;
      }

      // partitionExprMaps comes from analyzer post-validation; we re-extract from the
      // already-validated definedSQL + viewSchema, which is cheap (single Calcite parse).
      Map<String, String> partitionExprMaps = MaterializedViewAnalyzer.extractPartitionExprMaps(definedSql, viewSchema);

      MaterializedViewDefinitionMetadata definition =
          MaterializedViewDefinitionMetadataBuilder.build(tableNameWithType, tableConfig, viewSchema, sourceTableConfig,
              sourceSchema, sourceRawTableName, definedSql, partitionExprMaps);
      if (MaterializedViewDefinitionMetadataUtils.createIfAbsent(_propertyStore, definition)) {
        LOGGER.info("Adding table {}: Persisted MV definition metadata (baseTables={})", tableNameWithType,
            definition.getBaseTables());
      } else {
        LOGGER.info("Adding table {}: MV definition metadata already exists; leaving in place", tableNameWithType);
      }
    } catch (Exception e) {
      LOGGER.warn("Adding table {}: Best-effort MV definition metadata persist failed; "
          + "consistency manager will fall back to extractSourceTableName ({})", tableNameWithType,
          e.getClass().getName());
    }
  }

  /// Backfills the [MaterializedViewConsistencyManager]'s reverse index against the
  /// authoritative TableConfig list at controller startup, closing the post-restart orphan
  /// window for MVs whose definition znode is missing.
  ///
  /// ## Why this is needed
  ///
  /// The consistency manager's startup `rebuildReverseIndex` only scans existing definition
  /// znodes, while the in-session [#persistMaterializedViewDefinitionMetadataBestEffort]
  /// is best-effort: a transient ZK failure at create time leaves an MV with
  /// `tableConfig.isMaterializedView()=true` but no definition znode.  Same controller session
  /// is fine — [#notifyMaterializedViewConsistencyManagerForTableCreate] also
  /// `extractSourceTableName`-falls back into the in-memory reverse index.  But on restart
  /// `rebuildReverseIndex` would not see that MV at all, and the `DROP TABLE` delete-guard
  /// (which consults only the in-memory reverse index) would let an operator silently orphan
  /// the MV by dropping its base table.  The same hole applies to MVs created on a controller
  /// version older than definition znodes (none ever existed for them) and to znodes lost
  /// to manual ZK surgery.
  ///
  /// ## What it does
  ///
  /// Walks [#getAllRawMaterializedViewNames] (filtered by
  /// `TableConfig.isMaterializedView()`) and, for every MV missing a definition znode:
  ///
  ///   1. Resolves `baseTables` via [MaterializedViewAnalyzer#extractSourceTableName] on
  ///      the persisted `definedSQL` — same fallback used by the in-session create path, so
  ///      post-restart and same-session reverse indexes are by construction byte-identical.
  ///   2. Registers the MV with the consistency manager in memory.  Idempotent: the manager
  ///      dedupes inside `onMaterializedViewTableCreated`.
  ///   3. Best-effort writes the definition znode via
  ///      [#persistMaterializedViewDefinitionMetadataBestEffort] so the next restart
  ///      doesn't have to backfill again, and so the listener-driven rebuilds stay self-healing.
  ///
  /// ## Two-phase ordering
  ///
  /// In-memory registration runs to completion BEFORE any znode write — phase 2's writes fire
  /// `DefinitionChangeListener.handleChildChange` which clears+rebuilds the reverse index
  /// from znodes, so kicking off znode writes mid-iteration would race against partially
  /// rebuilt in-memory state and force MVs with missing source tables out of the index. By
  /// finishing phase 1 first, even MVs that ultimately can't have their znode written keep the
  /// in-memory protection until the next listener-driven rebuild (and that rebuild only wipes
  /// MVs whose source is gone — for which the DROP-base-table orphan path is moot anyway).
  ///
  /// ## Failure isolation
  ///
  /// Per-MV try/catch.  A single corrupt `definedSQL`, missing source, or ZK glitch logs WARN
  /// and continues — controller startup must not be held hostage by one broken MV.
  ///
  /// ## Caller contract
  ///
  /// Must be called exactly once at controller startup, AFTER
  /// [MaterializedViewConsistencyManager#init] and BEFORE
  /// [#registerMaterializedViewConsistencyManager] so the reverse index is fully
  /// populated before any segment / table notify path can short-circuit on a missing entry.
  public void backfillMaterializedViewReverseIndex(MaterializedViewConsistencyManager mgr) {
    if (mgr == null) {
      return;
    }
    List<String> mvRawNames;
    try {
      mvRawNames = getAllRawMaterializedViewNames(null);
    } catch (Exception e) {
      LOGGER.error("MV reverse-index backfill: failed to enumerate MVs; skipping backfill", e);
      return;
    }
    if (mvRawNames.isEmpty()) {
      LOGGER.info("MV reverse-index backfill: no MVs in cluster; nothing to do");
      return;
    }

    // Phase 1: register every missing-znode MV in memory using the same extractSourceTableName
    // fallback the in-session create path uses.  No znode writes here, so no listener firings,
    // so phase 1's in-memory state is fully built before any clear+rebuild can interleave.
    List<TableConfig> mvsNeedingZnodePersist = new ArrayList<>();
    int registered = 0;
    for (String rawName : mvRawNames) {
      String tableNameWithType = TableNameBuilder.OFFLINE.tableNameWithType(rawName);
      try {
        TableConfig cfg = ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType);
        // Defensive re-check — getAllRawMaterializedViewNames already filtered, but the
        // TableConfig could have flipped (or been deleted) between that scan and here.
        if (cfg == null || !cfg.isMaterializedView()) {
          continue;
        }
        // Skip MVs whose authoritative definition znode is already present — the manager's
        // init() already picked them up via rebuildReverseIndex.  Avoid the redundant
        // in-memory register and the redundant phase-2 znode build.
        if (MaterializedViewDefinitionMetadataUtils.fetch(_propertyStore, tableNameWithType) != null) {
          continue;
        }
        List<String> baseTables = resolveBaseTablesForBackfill(cfg);
        if (baseTables == null || baseTables.isEmpty()) {
          continue;
        }
        mgr.onMaterializedViewTableCreated(tableNameWithType, baseTables);
        mvsNeedingZnodePersist.add(cfg);
        registered++;
      } catch (Exception e) {
        LOGGER.warn("MV reverse-index backfill: failed to register {} in memory; skipping ({})",
            tableNameWithType, e.getClass().getName());
      }
    }
    LOGGER.info("MV reverse-index backfill phase 1: scanned {} MV(s), registered {} missing entries", mvRawNames.size(),
        registered);

    if (mvsNeedingZnodePersist.isEmpty()) {
      return;
    }

    // Phase 2: best-effort persist the definition znode so the next restart doesn't have to
    // re-backfill, and so MVs whose source is intact transition cleanly to "znode-backed".
    // persistMaterializedViewDefinitionMetadataBestEffort handles the source-missing /
    // schema-missing cases internally and is itself try/catch-wrapped, so a single MV's
    // failure here cannot abort the loop.
    int znodeAttempted = 0;
    for (TableConfig cfg : mvsNeedingZnodePersist) {
      try {
        persistMaterializedViewDefinitionMetadataBestEffort(cfg);
        znodeAttempted++;
      } catch (Exception e) {
        LOGGER.warn("MV reverse-index backfill: best-effort znode persist threw for {}; continuing ({})",
            cfg.getTableName(), e.getClass().getName());
      }
    }
    LOGGER.info("MV reverse-index backfill phase 2: attempted znode persist for {} MV(s)", znodeAttempted);
  }

  /// Resolves the `baseTables` list for an MV during reverse-index backfill, using the
  /// same [MaterializedViewAnalyzer#extractSourceTableName] fallback as the in-session
  /// create path so post-restart and same-session reverse indexes are byte-identical.
  ///
  /// Returns `null` when the MV is not currently registerable (no taskConfigs, no
  /// `definedSQL`, or unparseable SQL) — the caller logs and skips.  The caller has already
  /// checked the authoritative znode path; this helper is only the fallback.
  @Nullable
  private List<String> resolveBaseTablesForBackfill(TableConfig cfg) {
    String tableNameWithType = cfg.getTableName();
    Map<String, String> taskCfg = cfg.getMaterializedViewTaskConfigs();
    if (taskCfg == null) {
      LOGGER.warn("MV reverse-index backfill: MV table {} has no MaterializedViewTask config; skipping",
          tableNameWithType);
      return null;
    }
    String definedSql = taskCfg.get(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY);
    if (definedSql == null || definedSql.isEmpty()) {
      LOGGER.warn("MV reverse-index backfill: MV table {} has no definedSQL; skipping", tableNameWithType);
      return null;
    }
    try {
      String sourceTable = MaterializedViewAnalyzer.extractSourceTableName(definedSql);
      return List.of(sourceTable);
    } catch (Exception e) {
      LOGGER.warn("MV reverse-index backfill: failed to extract source table from definedSQL "
          + "for MV table {}; skipping ({})", tableNameWithType, e.getClass().getName());
      return null;
    }
  }

  private void notifyMaterializedViewConsistencyManagerForTableCreate(TableConfig tableConfig) {
    MaterializedViewConsistencyManager mgr = _materializedViewConsistencyManager;
    if (mgr == null || !tableConfig.isMaterializedView()) {
      return;
    }
    try {
      MaterializedViewDefinitionMetadata definition =
          MaterializedViewDefinitionMetadataUtils.fetch(_propertyStore, tableConfig.getTableName());
      if (definition != null && definition.getBaseTables() != null && !definition.getBaseTables().isEmpty()) {
        mgr.onMaterializedViewTableCreated(tableConfig.getTableName(), definition.getBaseTables());
        return;
      }
      Map<String, String> materializedViewTaskConfigs = tableConfig.getMaterializedViewTaskConfigs();
      if (materializedViewTaskConfigs == null) {
        // Not a built-in MaterializedViewTask MV: a downstream task type materializes it and, by
        // contract (see MaterializedViewDdlHandler), owns its own consistency tracking. The built-in
        // MaterializedViewConsistencyManager intentionally does not register it here.
        if (tableConfig.hasMaterializedViewTaskWithDefinedSql()) {
          LOGGER.info("MV table {} uses a non-built-in MV task type; consistency is owned by that task "
              + "type's runtime — skipping built-in consistency registration", tableConfig.getTableName());
        } else {
          LOGGER.warn("MV table {} has no MaterializedViewTask config for consistency registration",
              tableConfig.getTableName());
        }
        return;
      }
      String definedSQL = materializedViewTaskConfigs.get(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY);
      if (definedSQL == null || definedSQL.isEmpty()) {
        return;
      }
      String sourceTable = MaterializedViewAnalyzer.extractSourceTableName(definedSQL);
      mgr.onMaterializedViewTableCreated(tableConfig.getTableName(), List.of(sourceTable));
    } catch (Exception e) {
      LOGGER.warn("Failed to register MV table {} with consistency manager ({})",
          tableConfig.getTableName(), e.getClass().getName());
    }
  }

  private void notifyMaterializedViewConsistencyManagerForTableDrop(String tableNameWithType) {
    MaterializedViewConsistencyManager mgr = _materializedViewConsistencyManager;
    if (mgr == null) {
      return;
    }
    try {
      TableConfig tableConfig =
          ZKMetadataProvider.getTableConfig(_propertyStore, tableNameWithType, false, false);
      if (tableConfig != null && !tableConfig.isMaterializedView()) {
        return;
      }
      MaterializedViewDefinitionMetadata materializedViewDefinition =
          MaterializedViewDefinitionMetadataUtils.fetch(_propertyStore, tableNameWithType);
      if (materializedViewDefinition != null && materializedViewDefinition.getBaseTables() != null
          && !materializedViewDefinition.getBaseTables().isEmpty()) {
        mgr.onMaterializedViewTableDropped(tableNameWithType, materializedViewDefinition.getBaseTables());
      } else if (tableConfig != null && tableConfig.isMaterializedView()) {
        // Definition znode missing but the MV exists — fall back to extractSourceTableName
        // from the persisted definedSQL, mirroring the symmetric in-session fallback used by
        // notifyMaterializedViewConsistencyManagerForTableCreate.  Without this, an MV whose
        // znode persist failed at create time (best-effort path) would be unregisterable on
        // drop, leaking a ghost reverse-index entry that subsequently blocks legitimate
        // DROP TABLE on its (now genuinely independent) base table.
        Map<String, String> mvTaskCfgs = tableConfig.getMaterializedViewTaskConfigs();
        String definedSqlForDrop =
            mvTaskCfgs == null ? null : mvTaskCfgs.get(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY);
        if (definedSqlForDrop != null && !definedSqlForDrop.isEmpty()) {
          try {
            String src = MaterializedViewAnalyzer.extractSourceTableName(definedSqlForDrop);
            mgr.onMaterializedViewTableDropped(tableNameWithType, List.of(src));
            LOGGER.info("MV table {} dropped via definedSQL fallback (definition znode absent)", tableNameWithType);
            return;
          } catch (Exception ignore) {
            // fall through to the warn below — the SQL is unparseable so the in-memory entry
            // (if any) was registered with a different key and we cannot deterministically
            // reverse it.  Operator action required.
          }
        }
        LOGGER.warn("MV table {} dropped without recoverable definition; " + "consistency reverse index may be stale",
            tableNameWithType);
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to unregister MV table {} from consistency manager ({})",
          tableNameWithType, e.getClass().getName());
    }
  }

  private void notifyMaterializedViewConsistencyManager(String tableNameWithType, long startTimeMs, long endTimeMs) {
    MaterializedViewConsistencyManager mgr = _materializedViewConsistencyManager;
    if (mgr == null) {
      return;
    }
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    // Fast-path: skip ALL further work — including any log emission — when no MV depends on
    // this base table.  This method is called on every controller-side ZK segment-metadata
    // write (createSegmentZkMetadata + updateZkMetadata), which on a realtime table fires at
    // the per-consuming-segment commit rate.  Without this early bail, even a no-op notify
    // chain (extract name + WARN log + onBaseTableFullInvalidation → fast-path inside) would
    // multiply controller CPU + log volume on every realtime commit.  Verified by
    // PauselessRealtimeIngestionIntegrationTest#testNewSegmentMetadataCreationFailure, which timed out at 100s when
    // the per-commit WARN log was unconditionally emitted.
    if (mgr.getDependentMaterializedViews(rawTableName).isEmpty()) {
      return;
    }
    if (startTimeMs < 0 || endTimeMs < 0) {
      // Consuming/realtime segments and segments built from records with null timestamps
      // can carry -1 startTime/endTime in their ZK metadata. Skipping the notification would
      // leave any MV defined on top of this base table with stale VALID partitions; we instead
      // signal a full-range invalidation so the consistency manager marks every affected
      // partition STALE.
      LOGGER.warn("Base table {} segment update reports startTimeMs={}, endTimeMs={}; treating "
          + "as full-range MV invalidation.", tableNameWithType, startTimeMs, endTimeMs);
      mgr.onBaseTableFullInvalidation(rawTableName);
      return;
    }
    mgr.onBaseTableDataChange(rawTableName, startTimeMs, endTimeMs);
  }

  private void notifyMaterializedViewConsistencyManagerForReplace(String tableNameWithType,
      String segmentLineageEntryId) {
    MaterializedViewConsistencyManager mgr = _materializedViewConsistencyManager;
    if (mgr == null) {
      return;
    }
    try {
      SegmentLineage lineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, tableNameWithType);
      if (lineage == null) {
        return;
      }
      LineageEntry entry = lineage.getLineageEntry(segmentLineageEntryId);
      if (entry == null) {
        return;
      }
      long minStart = Long.MAX_VALUE;
      long maxEnd = Long.MIN_VALUE;
      for (String segName : entry.getSegmentsFrom()) {
        SegmentZKMetadata meta = getSegmentZKMetadata(tableNameWithType, segName);
        if (meta != null) {
          minStart = Math.min(minStart, meta.getStartTimeMs());
          maxEnd = Math.max(maxEnd, meta.getEndTimeMs());
        }
      }
      for (String segName : entry.getSegmentsTo()) {
        SegmentZKMetadata meta = getSegmentZKMetadata(tableNameWithType, segName);
        if (meta != null) {
          minStart = Math.min(minStart, meta.getStartTimeMs());
          maxEnd = Math.max(maxEnd, meta.getEndTimeMs());
        }
      }
      if (minStart != Long.MAX_VALUE && maxEnd != Long.MIN_VALUE) {
        String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
        mgr.onBaseTableDataChange(rawTableName, minStart, maxEnd);
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to notify MV consistency manager for segment replace on table: {}", tableNameWithType, e);
    }
  }
}
