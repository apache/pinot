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
package org.apache.pinot.controller;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.primitives.Longs;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.netty.handler.ssl.SslContext;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import javax.inject.Singleton;
import javax.net.ssl.SSLContext;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerRequestFilter;
import javax.ws.rs.container.PreMatching;
import javax.ws.rs.core.Response;
import nl.altindag.ssl.SSLFactory;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.util.Timeout;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixManager;
import org.apache.helix.HelixManagerFactory;
import org.apache.helix.InstanceType;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.api.listeners.ControllerChangeListener;
import org.apache.helix.manager.zk.ZKHelixManager;
import org.apache.helix.model.ClusterConstraints;
import org.apache.helix.model.ConstraintItem;
import org.apache.helix.model.HelixConfigScope;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.MasterSlaveSMD;
import org.apache.helix.model.Message;
import org.apache.helix.model.builder.HelixConfigScopeBuilder;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.task.TaskDriver;
import org.apache.helix.zookeeper.constant.ZkSystemPropertyKeys;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.Utils;
import org.apache.pinot.common.audit.AuditServiceBinder;
import org.apache.pinot.common.config.DefaultClusterConfigChangeHandler;
import org.apache.pinot.common.config.TlsConfig;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.http.PoolingHttpClientConnectionManagerHelper;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.ControllerGauge;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.metrics.ControllerTimer;
import org.apache.pinot.common.metrics.ValidationMetrics;
import org.apache.pinot.common.minion.InMemoryTaskManagerStatusCache;
import org.apache.pinot.common.minion.TaskGeneratorMostRecentRunInfo;
import org.apache.pinot.common.minion.TaskManagerStatusCache;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.common.utils.PinotAppConfigs;
import org.apache.pinot.common.utils.ServiceStartableUtils;
import org.apache.pinot.common.utils.ServiceStatus;
import org.apache.pinot.common.utils.config.QueryOptionConfigListener;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.common.utils.grpc.ServerGrpcQueryClient;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.common.utils.helix.IdealStateGroupCommit;
import org.apache.pinot.common.utils.helix.LeadControllerUtils;
import org.apache.pinot.common.utils.log.DummyLogFileServer;
import org.apache.pinot.common.utils.log.LocalLogFileServer;
import org.apache.pinot.common.utils.log.LogFileServer;
import org.apache.pinot.common.utils.tls.PinotInsecureMode;
import org.apache.pinot.common.utils.tls.RenewableTlsUtils;
import org.apache.pinot.common.utils.tls.TlsUtils;
import org.apache.pinot.common.version.PinotVersion;
import org.apache.pinot.controller.api.ControllerAdminApiApplication;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.events.MetadataEventNotifierFactory;
import org.apache.pinot.controller.api.resources.ControllerFilePathProvider;
import org.apache.pinot.controller.api.resources.InvalidControllerConfigException;
import org.apache.pinot.controller.api.upload.SegmentUploadSourcePolicy;
import org.apache.pinot.controller.helix.RealtimeConsumerMonitor;
import org.apache.pinot.controller.helix.SegmentStatusChecker;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.cleanup.StaleInstancesCleanupTask;
import org.apache.pinot.controller.helix.core.controllerjob.ControllerJobTypes;
import org.apache.pinot.controller.helix.core.minion.PinotHelixTaskResourceManager;
import org.apache.pinot.controller.helix.core.minion.PinotTaskManager;
import org.apache.pinot.controller.helix.core.minion.TaskMetricsEmitter;
import org.apache.pinot.controller.helix.core.periodictask.ControllerPeriodicTask;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig;
import org.apache.pinot.controller.helix.core.realtime.SegmentCompletionManager;
import org.apache.pinot.controller.helix.core.rebalance.RebalanceChecker;
import org.apache.pinot.controller.helix.core.rebalance.RebalancePreChecker;
import org.apache.pinot.controller.helix.core.rebalance.RebalancePreCheckerFactory;
import org.apache.pinot.controller.helix.core.rebalance.TableRebalanceManager;
import org.apache.pinot.controller.helix.core.rebalance.tenant.TenantRebalanceChecker;
import org.apache.pinot.controller.helix.core.rebalance.tenant.TenantRebalancer;
import org.apache.pinot.controller.helix.core.relocation.SegmentRelocator;
import org.apache.pinot.controller.helix.core.retention.RetentionManager;
import org.apache.pinot.controller.helix.core.statemodel.LeadControllerResourceMasterSlaveStateModelFactory;
import org.apache.pinot.controller.helix.core.util.HelixSetupUtils;
import org.apache.pinot.controller.helix.starter.HelixConfig;
import org.apache.pinot.controller.services.PinotTableReloadService;
import org.apache.pinot.controller.services.PinotTableReloadStatusReporter;
import org.apache.pinot.controller.tuner.TableConfigTunerRegistry;
import org.apache.pinot.controller.util.BrokerServiceHelper;
import org.apache.pinot.controller.util.TableSizeReader;
import org.apache.pinot.controller.validation.BrokerResourceValidationManager;
import org.apache.pinot.controller.validation.DiskUtilizationChecker;
import org.apache.pinot.controller.validation.OfflineSegmentValidationManager;
import org.apache.pinot.controller.validation.RealtimeOffsetAutoResetManager;
import org.apache.pinot.controller.validation.RealtimeSegmentValidationManager;
import org.apache.pinot.controller.validation.ResourceUtilizationChecker;
import org.apache.pinot.controller.validation.ResourceUtilizationManager;
import org.apache.pinot.controller.validation.StorageQuotaChecker;
import org.apache.pinot.controller.validation.UtilizationChecker;
import org.apache.pinot.controller.workload.QueryWorkloadManager;
import org.apache.pinot.core.instance.context.ControllerContext;
import org.apache.pinot.core.periodictask.PeriodicTask;
import org.apache.pinot.core.periodictask.PeriodicTaskScheduler;
import org.apache.pinot.core.query.executor.sql.SqlQueryExecutor;
import org.apache.pinot.core.segment.processing.lifecycle.PinotSegmentLifecycleEventListenerManager;
import org.apache.pinot.core.transport.ListenerConfig;
import org.apache.pinot.core.transport.grpc.GrpcQueryServer;
import org.apache.pinot.core.util.ListenerConfigUtil;
import org.apache.pinot.core.util.trace.ContinuousJfrStarter;
import org.apache.pinot.materializedview.consistency.MaterializedViewConsistencyManager;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.partition.PartitionFunctionFactory;
import org.apache.pinot.spi.config.instance.InstanceConfigValidatorRegistry;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigValidatorRegistry;
import org.apache.pinot.spi.crypt.PinotCrypterFactory;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.metrics.PinotMetricUtils;
import org.apache.pinot.spi.metrics.PinotMetricsRegistry;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.services.ServiceRole;
import org.apache.pinot.spi.services.ServiceStartable;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.InstanceTypeUtils;
import org.apache.pinot.spi.utils.NetUtils;
import org.apache.pinot.spi.utils.PinotMd5Mode;
import org.apache.pinot.sql.parsers.rewriter.QueryRewriterFactory;
import org.glassfish.hk2.utilities.binding.AbstractBinder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Base class for controller startables
public abstract class BaseControllerStarter implements ServiceStartable {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseControllerStarter.class);

  public static final String CONTROLLER_INSTANCE_ID = "controllerInstanceId";
  private static final String METRICS_REGISTRY_NAME = "pinot.controller.metrics";
  private static final Long DATA_DIRECTORY_MISSING_VALUE = 1000000L;
  private static final Long DATA_DIRECTORY_EXCEPTION_VALUE = 1100000L;
  private static final String MAX_STATE_TRANSITIONS_PER_INSTANCE = "MaxStateTransitionsPerInstance";
  private static final String MAX_STATE_TRANSITIONS_PER_RESOURCE = "MaxStateTransitionsPerResource";

  protected ControllerConf _config;
  protected List<ListenerConfig> _listenerConfigs;
  protected ControllerAdminApiApplication _adminApp;
  // TODO: rename this variable once it's full separated with Helix controller.
  protected PinotHelixResourceManager _helixResourceManager;
  protected ExecutorService _executorService;
  protected String _helixZkURL;
  protected String _helixClusterName;
  protected String _hostname;
  protected int _port;
  protected int _tlsPort;
  protected String _helixControllerInstanceId;
  protected String _helixParticipantInstanceId;
  protected boolean _isUpdateStateModel;
  protected ControllerConf.ControllerMode _controllerMode;
  protected HelixManager _helixControllerManager;
  protected HelixManager _helixParticipantManager;
  protected PinotMetricsRegistry _metricsRegistry;
  protected ControllerMetrics _controllerMetrics;
  protected ValidationMetrics _validationMetrics;
  protected SqlQueryExecutor _sqlQueryExecutor;
  // Can only be constructed after resource manager getting started
  protected OfflineSegmentValidationManager _offlineSegmentValidationManager;
  protected RealtimeOffsetAutoResetManager _realtimeOffsetAutoResetManager;
  protected RealtimeSegmentValidationManager _realtimeSegmentValidationManager;
  protected BrokerResourceValidationManager _brokerResourceValidationManager;
  protected SegmentRelocator _segmentRelocator;
  protected RetentionManager _retentionManager;
  protected SegmentStatusChecker _segmentStatusChecker;
  protected RebalanceChecker _rebalanceChecker;
  protected RealtimeConsumerMonitor _realtimeConsumerMonitor;
  protected PinotTaskManager _taskManager;
  protected TaskManagerStatusCache<TaskGeneratorMostRecentRunInfo> _taskManagerStatusCache;
  protected PeriodicTaskScheduler _periodicTaskScheduler;
  protected PinotHelixTaskResourceManager _helixTaskResourceManager;
  protected PinotLLCRealtimeSegmentManager _pinotLLCRealtimeSegmentManager;
  protected SegmentCompletionManager _segmentCompletionManager;
  protected LeadControllerManager _leadControllerManager;
  protected List<ServiceStatus.ServiceStatusCallback> _serviceStatusCallbackList;
  protected StaleInstancesCleanupTask _staleInstancesCleanupTask;
  protected TaskMetricsEmitter _taskMetricsEmitter;
  protected PoolingHttpClientConnectionManager _connectionManager;
  protected TenantRebalancer _tenantRebalancer;
  // This executor should be used by all code paths for user initiated rebalances, so that the controller config
  // CONTROLLER_EXECUTOR_REBALANCE_NUM_THREADS is honored.
  protected ExecutorService _rebalancerExecutorService;
  protected TableSizeReader _tableSizeReader;
  protected StorageQuotaChecker _storageQuotaChecker;
  protected final List<UtilizationChecker> _utilizationCheckers = new ArrayList<>();
  protected ResourceUtilizationChecker _resourceUtilizationChecker;
  protected ResourceUtilizationManager _resourceUtilizationManager;
  protected RebalancePreChecker _rebalancePreChecker;
  protected TableRebalanceManager _tableRebalanceManager;
  protected DefaultClusterConfigChangeHandler _clusterConfigChangeHandler;
  private final Object _ingestionGroovyPolicyLock = new Object();
  private boolean _ingestionGroovyPolicyActive;
  @Nullable
  private ControllerAdminApiApplication _drainingAdminApp;
  @Nullable
  private ContinuousJfrStarter _continuousJfrStarter;
  protected MaterializedViewConsistencyManager _materializedViewConsistencyManager;

  @Override
  public void init(PinotConfiguration pinotConfiguration)
      throws Exception {
    _config = new ControllerConf(pinotConfiguration.toMap());
    _clusterConfigChangeHandler = new DefaultClusterConfigChangeHandler();
    _clusterConfigChangeHandler.registerClusterConfigChangeListener((changedConfigs, clusterConfigs) ->
        applyIngestionGroovyPolicy(CommonConstants.Groovy.isControllerIngestionGroovyDisabled(clusterConfigs)));
    _helixZkURL = HelixConfig.getAbsoluteZkPathForHelix(_config.getZkStr());
    _helixClusterName = _config.getHelixClusterName();
    _controllerMode = _config.getControllerMode();
    if (_controllerMode == ControllerConf.ControllerMode.DUAL
        || _controllerMode == ControllerConf.ControllerMode.HELIX_ONLY) {
      HelixSetupUtils.setupHelixClusterWithDefaultConfigs(_helixZkURL, _helixClusterName, getDefaultClusterConfigs());
    }
    ServiceStartableUtils.applyClusterConfig(_config, _helixZkURL, _helixClusterName, ServiceRole.CONTROLLER);
    // Preserve the authoritative cluster policy across custom instance configuration hooks.
    boolean ingestionGroovyDisabled = _config.getProperty(ControllerConf.DISABLE_GROOVY,
        ControllerConf.DEFAULT_DISABLE_GROOVY);
    applyCustomConfigs(_config);
    _config.validateSegmentMetadataEntryLimits();
    _config.validateSegmentUploadArchiveLimits();
    SegmentUploadSourcePolicy.validateConfiguredSources(_config);
    _config.setClusterIngestionGroovyDisabled(ingestionGroovyDisabled);

    PinotInsecureMode.setPinotInInsecureMode(_config.getProperty(CommonConstants.CONFIG_OF_PINOT_INSECURE_MODE, false));
    PinotMd5Mode.setPinotMd5Disabled(_config.getProperty(CommonConstants.CONFIG_OF_PINOT_MD5_DISABLED,
        PinotMd5Mode.isPinotMd5Disabled()));

    setupHelixSystemProperties();
    IdealStateGroupCommit.setMinNumCharsInISToTurnOnCompression(_config.getMinNumCharsInISToTurnOnCompression());
    _listenerConfigs = ListenerConfigUtil.buildControllerConfigs(_config);
    inferHostnameIfNeeded(_config);
    _hostname = _config.getControllerHost();
    _port = _listenerConfigs.get(0).getPort();
    _tlsPort = ListenerConfigUtil.findLastTlsPort(_listenerConfigs, 0);
    // NOTE: Use <hostname>_<port> as Helix controller instance id because ControllerLeaderLocator relies on this format
    //       to parse the leader controller's hostname and port
    // TODO: Use the same instance id for controller and participant when leadControllerResource is always enabled after
    //       releasing 0.8.0
    _helixControllerInstanceId = _hostname + "_" + _port;
    _helixParticipantInstanceId = _config.getInstanceId();
    if (_helixParticipantInstanceId != null) {
      // NOTE: Force all instances to have the same prefix in order to derive the instance type based on the instance id
      Preconditions.checkState(InstanceTypeUtils.isController(_helixParticipantInstanceId),
          "Instance id must have prefix '%s', got '%s'", Helix.PREFIX_OF_CONTROLLER_INSTANCE,
          _helixParticipantInstanceId);
    } else {
      _helixParticipantInstanceId = LeadControllerUtils.generateParticipantInstanceId(_hostname, _port);
    }
    _isUpdateStateModel = _config.isUpdateSegmentStateModel();

    _serviceStatusCallbackList = new ArrayList<>();
    if (_controllerMode == ControllerConf.ControllerMode.HELIX_ONLY) {
      _adminApp = null;
      _helixResourceManager = null;
      _executorService = null;
    } else {
      // Initialize FunctionRegistry and PartitionFunctionFactory before starting the admin application
      // (PinotQueryResource requires the function registry to compile queries; the partition factory must be
      // populated before any segment metadata is read)
      FunctionRegistry.init();
      PartitionFunctionFactory.init();
      _adminApp = createControllerAdminApp();
      // This executor service is used to do async tasks from multiget util or table rebalancing.
      _executorService = createExecutorService(_config.getControllerExecutorNumThreads(), "async-task-thread-%d");
      // Do not use this before the invocation of {@link PinotHelixResourceManager::start()}, which happens in {@link
      // ControllerStarter::start()}
      _helixResourceManager = createHelixResourceManager();
    }

    // Initialize the table config tuner registry.
    TableConfigTunerRegistry.init(_config.getTableConfigTunerPackages());

    TableConfigUtils.setDisableGroovy(_config.isDisableIngestionGroovy());
    TableConfigUtils.setEnforcePoolBasedAssignment(_config.isEnforcePoolBasedAssignmentEnabled());

    ControllerJobTypes.init(_config);
  }

  /// Returns the default cluster configs to be stored in ZK as Helix cluster config. These configs will then be
  /// propagated to all the instance configs to control the default behavior for each component.
  /// Can be overridden to add more configs.
  protected Map<String, String> getDefaultClusterConfigs() {
    Map<String, String> configs = new HashMap<>();
    configs.put(ZKHelixManager.ALLOW_PARTICIPANT_AUTO_JOIN, "true");
    configs.put(Helix.ENABLE_CASE_INSENSITIVE_KEY, Boolean.toString(Helix.DEFAULT_ENABLE_CASE_INSENSITIVE));
    configs.put(Helix.DEFAULT_HYPERLOGLOG_LOG2M_KEY, Integer.toString(Helix.DEFAULT_HYPERLOGLOG_LOG2M));
    configs.put(CommonConstants.Broker.CONFIG_OF_ENABLE_QUERY_LIMIT_OVERRIDE, "true");
    return configs;
  }

  /// Can be overridden to apply custom configs to the controller conf.
  protected void applyCustomConfigs(ControllerConf controllerConf) {
  }

  // If thread pool size is not configured executor will use cached thread pool
  private ExecutorService createExecutorService(int numThreadPool, String threadNameFormat) {
    ThreadFactory threadFactory = new ThreadFactoryBuilder().setNameFormat(threadNameFormat).build();
    return (numThreadPool <= 0) ? Executors.newCachedThreadPool(threadFactory)
        : Executors.newFixedThreadPool(numThreadPool, threadFactory);
  }

  private void inferHostnameIfNeeded(ControllerConf config) {
    if (config.getControllerHost() == null) {
      if (config.getProperty(Helix.SET_INSTANCE_ID_TO_HOSTNAME_KEY, false)) {
        final String inferredHostname = NetUtils.getHostnameOrAddress();
        if (inferredHostname != null) {
          config.setControllerHost(inferredHostname);
        } else {
          throw new RuntimeException(
              "Failed to infer controller hostname, please set controller instanceId explicitly in config file.");
        }
      }
    }
  }

  private void setupHelixSystemProperties() {
    // NOTE: Helix will disconnect the manager and disable the instance if it detects flapping (too frequent disconnect
    // from ZooKeeper). Setting flapping time window to a small value can avoid this from happening. Helix ignores the
    // non-positive value, so set the default value as 1.
    System.setProperty(SystemPropertyKeys.FLAPPING_TIME_WINDOW,
        _config.getProperty(Helix.CONFIG_OF_CONTROLLER_FLAPPING_TIME_WINDOW_MS, Helix.DEFAULT_FLAPPING_TIME_WINDOW_MS));
  }

  private void setupHelixClusterConstraints() {
    // Set up the INSTANCE level state transition constraint. This provides an upper-bound on the total state transition
    // messages that can be in the Helix messages queue for a given instance
    String maxStateTransitions = _config.getProperty(Helix.CONFIG_OF_HELIX_INSTANCE_MAX_STATE_TRANSITIONS,
        Helix.DEFAULT_HELIX_INSTANCE_MAX_STATE_TRANSITIONS);
    Map<ClusterConstraints.ConstraintAttribute, String> constraintAttributes = new HashMap<>();
    constraintAttributes.put(ClusterConstraints.ConstraintAttribute.INSTANCE, ".*");
    constraintAttributes.put(ClusterConstraints.ConstraintAttribute.MESSAGE_TYPE,
        Message.MessageType.STATE_TRANSITION.name());
    ConstraintItem constraintItem = new ConstraintItem(constraintAttributes, maxStateTransitions);

    _helixControllerManager.getClusterManagmentTool()
        .setConstraint(_helixClusterName, ClusterConstraints.ConstraintType.MESSAGE_CONSTRAINT,
            MAX_STATE_TRANSITIONS_PER_INSTANCE, constraintItem);

    // Set up the RESOURCE level state transition constraint, this applies per-resource per-instance
    String maxStateTransitionsPerResource = _config.getProperty(Helix.CONFIG_OF_MAX_STATE_TRANSITIONS_PER_RESOURCE,
        Helix.DEFAULT_HELIX_INSTANCE_MAX_STATE_TRANSITIONS_PER_RESOURCE);
    Map<ClusterConstraints.ConstraintAttribute, String> constraintAttributesResource = new HashMap<>();
    constraintAttributesResource.put(ClusterConstraints.ConstraintAttribute.RESOURCE, ".*");
    constraintAttributesResource.put(ClusterConstraints.ConstraintAttribute.INSTANCE, ".*");
    constraintAttributesResource.put(ClusterConstraints.ConstraintAttribute.MESSAGE_TYPE,
        Message.MessageType.STATE_TRANSITION.name());
    ConstraintItem constraintItemResource = new ConstraintItem(constraintAttributesResource,
        maxStateTransitionsPerResource);

    _helixControllerManager.getClusterManagmentTool()
        .setConstraint(_helixClusterName, ClusterConstraints.ConstraintType.MESSAGE_CONSTRAINT,
            MAX_STATE_TRANSITIONS_PER_RESOURCE, constraintItemResource);
  }

  protected boolean shouldAddUtilizationChecker(boolean isSpecificUtilizationCheckerEnabled) {
    // Add utilization checker if:
    // 1. All resource utilization checkers are enabled (on by default for backwards compatibility), OR
    // 2. This specific utilization checker is enabled
    return _config.isAllResourceUtilizationCheckersEnabled() || isSpecificUtilizationCheckerEnabled;
  }

  protected void addUtilizationChecker(UtilizationChecker utilizationChecker) {
    _utilizationCheckers.add(utilizationChecker);
  }

  /// Creates an instance of PinotHelixResourceManager.
  ///
  /// This method can be overridden by subclasses to instantiate the object
  /// with subclasses of PinotHelixResourceManager.
  /// By default, it returns a new PinotHelixResourceManager using the current configuration.
  ///
  /// @return A new instance of PinotHelixResourceManager.
  protected PinotHelixResourceManager createHelixResourceManager() {
    return new PinotHelixResourceManager(_config);
  }

  public PinotHelixResourceManager getHelixResourceManager() {
    return _helixResourceManager;
  }

  /// Gets the Helix Manager connected as Helix controller.
  public HelixManager getHelixControllerManager() {
    return _helixControllerManager;
  }

  public LeadControllerManager getLeadControllerManager() {
    return _leadControllerManager;
  }

  public OfflineSegmentValidationManager getOfflineSegmentValidationManager() {
    return _offlineSegmentValidationManager;
  }

  public RealtimeOffsetAutoResetManager getRealtimeOffsetAutoResetManager() {
    return _realtimeOffsetAutoResetManager;
  }

  public RealtimeSegmentValidationManager getRealtimeSegmentValidationManager() {
    return _realtimeSegmentValidationManager;
  }

  public RetentionManager getRetentionManager() {
    return _retentionManager;
  }

  public BrokerResourceValidationManager getBrokerResourceValidationManager() {
    return _brokerResourceValidationManager;
  }

  public PinotHelixTaskResourceManager getHelixTaskResourceManager() {
    return _helixTaskResourceManager;
  }

  public PinotTaskManager getTaskManager() {
    return _taskManager;
  }

  public StaleInstancesCleanupTask getStaleInstancesCleanupTask() {
    return _staleInstancesCleanupTask;
  }

  public TableRebalanceManager getTableRebalanceManager() {
    return _tableRebalanceManager;
  }

  public TableSizeReader getTableSizeReader() {
    return _tableSizeReader;
  }

  @Override
  public ServiceRole getServiceRole() {
    return ServiceRole.CONTROLLER;
  }

  @Override
  public String getInstanceId() {
    return _helixParticipantInstanceId;
  }

  @Override
  public ControllerConf getConfig() {
    return _config;
  }

  @Override
  public void start()
      throws Exception {
    try {
      startController();
    } catch (Throwable t) {
      cleanupFailedStart(t);
      throw t;
    }
  }

  /// A failed starter is never registered with the service manager, so it cannot rely on a later stop().
  /// Release the resources this instance acquired without shutting down shared registries or PinotFS.
  private void cleanupFailedStart(Throwable failure) {
    // Stop accepting requests immediately. Scheduler shutdown can block on running jobs.
    boolean interrupted = false;
    try {
      stopAdminApp();
    } catch (InterruptedException e) {
      interrupted = true;
    } catch (Exception e) {
      ExceptionUtils.suppress(e, failure);
    }
    cleanup(failure, _continuousJfrStarter, ContinuousJfrStarter::close);
    cleanup(failure, _periodicTaskScheduler, PeriodicTaskScheduler::stop);
    cleanup(failure, _taskManager, PinotTaskManager::stopScheduler);
    cleanup(failure, _leadControllerManager, LeadControllerManager::stop);
    cleanup(failure, _pinotLLCRealtimeSegmentManager, PinotLLCRealtimeSegmentManager::stop);
    cleanup(failure, _materializedViewConsistencyManager, MaterializedViewConsistencyManager::stop);
    cleanup(failure, _helixResourceManager, manager -> {
      if (manager.getSegmentDeletionManager() != null) {
        manager.stop();
      }
    });
    // Even if another cleanup failed, the closed API must no longer own lead-controller partitions.
    cleanup(failure, _helixParticipantManager, HelixManager::disconnect);
    cleanup(failure, _helixControllerManager, HelixManager::disconnect);
    cleanup(failure, _connectionManager, PoolingHttpClientConnectionManager::close);
    cleanup(failure, _executorService, this::shutdownControllerExecutor);
    cleanup(failure, _rebalancerExecutorService, ExecutorService::shutdownNow);
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static <T> void cleanup(Throwable failure, @Nullable T resource, Consumer<T> action) {
    if (resource != null) {
      try {
        action.accept(resource);
      } catch (Exception e) {
        ExceptionUtils.suppress(e, failure);
      }
    }
  }

  private void stopAdminApp()
      throws InterruptedException {
    if (_adminApp == null) {
      return;
    }
    _adminApp.stop();
    boolean drained = false;
    try {
      drained = _adminApp.awaitRequests(10L, TimeUnit.SECONDS);
    } finally {
      if (drained) {
        setIngestionGroovyPolicyActive(false);
      } else {
        releasePolicyAfterRequests(_adminApp);
      }
    }
  }

  private void shutdownControllerExecutor(ExecutorService executor) {
    boolean draining;
    synchronized (_ingestionGroovyPolicyLock) {
      draining = _drainingAdminApp != null;
    }
    if (draining) {
      // MultiHttpRequest waits for one completion per submitted task. Dropping queued tasks would strand the
      // request and prevent the controller from releasing its Groovy policy.
      executor.shutdown();
    } else {
      executor.shutdownNow();
    }
  }

  /// The service manager drops the starter after stop() returns. If the bounded wait timed out or was interrupted,
  /// keep the policy until the last request exits, independently of the controller's own executors.
  private void releasePolicyAfterRequests(ControllerAdminApiApplication adminApp) {
    synchronized (_ingestionGroovyPolicyLock) {
      if (_drainingAdminApp == adminApp) {
        return;
      }
      _drainingAdminApp = adminApp;
    }
    LOGGER.warn("Deferring release of the controller's ingestion Groovy setting until admin API requests finish");
    Thread.startVirtualThread(() -> {
      adminApp.awaitRequestsUninterruptibly();
      synchronized (_ingestionGroovyPolicyLock) {
        if (_drainingAdminApp == adminApp) {
          setIngestionGroovyPolicyActive(false);
        }
      }
    });
  }

  /// Grizzly opens its listeners before startup finishes. Reject requests until the controller can commit writes
  /// without losing pending MV invalidations on rollback. The startup thread publishes readiness to Jersey workers.
  @PreMatching
  private static final class StartupFilter implements ContainerRequestFilter {
    private volatile boolean _ready;

    @Override
    public void filter(ContainerRequestContext request) {
      if (!_ready) {
        request.abortWith(Response.status(Response.Status.SERVICE_UNAVAILABLE).build());
      }
    }
  }

  private void startController()
      throws Exception {
    LOGGER.info("Starting Pinot controller in mode: {}. (Version: {})", _controllerMode.name(), PinotVersion.VERSION);
    LOGGER.info("Controller configs: {}", new PinotAppConfigs(getConfig()).toJSONString());
    long startTimeMs = System.currentTimeMillis();
    Utils.logVersions();

    // Set up controller metrics
    initControllerMetrics();

    StartupFilter startupFilter = new StartupFilter();
    if (_adminApp != null) {
      _adminApp.register(startupFilter);
    }

    switch (_controllerMode) {
      case DUAL:
        setUpHelixController();
        setUpPinotController();
        break;
      case PINOT_ONLY:
        setUpPinotController();
        break;
      case HELIX_ONLY:
        setUpHelixController();
        break;
      default:
        LOGGER.error("Invalid mode: {}", _controllerMode);
        break;
    }

    // Initializing Groovy execution security
    GroovyFunctionEvaluator.configureGroovySecurity(
        _config.getProperty(CommonConstants.Groovy.GROOVY_INGESTION_STATIC_ANALYZER_CONFIG,
            _config.getProperty(CommonConstants.Groovy.GROOVY_ALL_STATIC_ANALYZER_CONFIG)));

    _controllerMetrics.addTimedValue(ControllerTimer.STARTUP_SUCCESS_DURATION_MS,
        System.currentTimeMillis() - startTimeMs, TimeUnit.MILLISECONDS);
    ServiceStatus.setServiceStatusCallback(_helixParticipantInstanceId,
        new ServiceStatus.MultipleCallbackServiceStatusCallback(_serviceStatusCallbackList));
    startupFilter._ready = true;
  }

  private void setUpHelixController() {
    // Register and connect instance as Helix controller.
    LOGGER.info("Starting Helix controller");
    _helixControllerManager =
        HelixSetupUtils.setupHelixController(_helixClusterName, _helixZkURL, _helixControllerInstanceId);

    // Emit helix controller metrics
    _controllerMetrics.addCallbackGauge(Helix.INSTANCE_CONNECTED_METRIC_NAME,
        () -> _helixControllerManager.isConnected() ? 1L : 0L);
    // Deprecated, since getting the leadership of Helix does not mean Helix has been ready for pinot.
    _controllerMetrics.addCallbackGauge("helix.leader", () -> _helixControllerManager.isLeader() ? 1L : 0L);
    _helixControllerManager.addPreConnectCallback(
        () -> _controllerMetrics.addMeteredGlobalValue(ControllerMeter.HELIX_ZOOKEEPER_RECONNECTS, 1L));

    _serviceStatusCallbackList.add(generateServiceStatusCallback(_helixControllerManager));

    // setup up constraint
    setupHelixClusterConstraints();
  }

  private void setUpPinotController() {
    setIngestionGroovyPolicyActive(true);

    // install default SSL context if necessary (even if not force-enabled everywhere)
    TlsConfig tlsDefaults = TlsUtils.extractTlsConfig(_config, ControllerConf.CONTROLLER_TLS_PREFIX);
    if (StringUtils.isNotBlank(tlsDefaults.getKeyStorePath()) || StringUtils.isNotBlank(
        tlsDefaults.getTrustStorePath())) {
      LOGGER.info("Installing default SSL context for any client requests");
      TlsUtils.installDefaultSSLSocketFactory(tlsDefaults);
      SSLFactory sslFactory =
          RenewableTlsUtils.createSSLFactoryAndEnableAutoRenewalWhenUsingFileStores(tlsDefaults,
              PinotInsecureMode::isPinotInInsecureMode);
      SSLContext sslContext = sslFactory.getSslContext();
      ControllerContext controllerContext = ControllerContext.getInstance();
      if (controllerContext.getClientHttpsContext() != null) {
        LOGGER.warn("Overriding controller client HTTPS context during startup");
      }
      controllerContext.setClientHttpsContext(sslContext);
      if (controllerContext.getServerHttpsContext() != null) {
        LOGGER.warn("Overriding controller server HTTPS context during startup");
      }
      controllerContext.setServerHttpsContext(sslContext);
      if (controllerContext.getClientGrpcSslContext() != null) {
        LOGGER.warn("Overriding controller client gRPC SSL context during startup");
      }
      SslContext clientSslContext = ServerGrpcQueryClient.buildSslContext(tlsDefaults);
      controllerContext.setClientGrpcSslContext(clientSslContext);
      if (controllerContext.getServerGrpcSslContext() != null) {
        LOGGER.warn("Overriding controller server gRPC SSL context during startup");
      }
      SslContext serverSslContext = GrpcQueryServer.buildGrpcSslContext(tlsDefaults);
      controllerContext.setServerGrpcSslContext(serverSslContext);
    }

    // Set up Pinot cluster in Helix if needed
    HelixSetupUtils.setupPinotCluster(_helixClusterName, _helixZkURL, _isUpdateStateModel, _config);

    // Start all components
    initPinotFSFactory();
    initControllerFilePathProvider();
    initSegmentFetcherFactory();
    initPinotCrypterFactory();

    LOGGER.info("Initializing QueryRewriterFactory");
    QueryRewriterFactory.init(
        _config.getProperty(CommonConstants.Controller.CONFIG_OF_CONTROLLER_QUERY_REWRITER_CLASS_NAMES));

    LOGGER.info("Initializing Helix participant manager");
    _helixParticipantManager =
        HelixManagerFactory.getZKHelixManager(_helixClusterName, _helixParticipantInstanceId, InstanceType.PARTICIPANT,
            _helixZkURL);

    // LeadControllerManager needs to be initialized before registering as Helix participant.
    LOGGER.info("Initializing lead controller manager");
    _leadControllerManager =
        new LeadControllerManager(_helixControllerInstanceId, _helixParticipantManager, _controllerMetrics);

    LOGGER.info("Registering and connecting Helix participant manager as Helix Participant role");
    registerAndConnectAsHelixParticipant();
    subscribeToClusterConfig();

    // LeadControllerManager needs to be started after the connection
    // as it can check Helix leadership and resource config only after connecting to Helix cluster.
    LOGGER.info("Starting lead controller manager");
    _leadControllerManager.start();

    LOGGER.info("Starting Pinot Helix resource manager and connecting to Zookeeper");
    _helixResourceManager.start(_helixParticipantManager, _controllerMetrics);

    // Register MV consistency manager BEFORE any other lifecycle listener initialization.
    // PinotHelixResourceManager.notifyMaterializedView* methods are entered as soon as
    // _helixResourceManager.start() returns (segment add/delete/replace handlers no-op if
    // the manager is null), so we want this to be the very first thing wired up so any
    // segment events arriving immediately after Helix participant becomes online will
    // correctly trigger STALE marking.
    LOGGER.info("Initializing MaterializedView consistency manager");
    _materializedViewConsistencyManager = new MaterializedViewConsistencyManager();
    _materializedViewConsistencyManager.init(_helixResourceManager.getPropertyStore());
    // Wire a live cluster-config reader so caps like the consistency-manager debounce window
    // can be overridden via `pinot-admin.sh ClusterConfig` without a controller restart.
    final HelixAdmin helixAdminForMv = _helixResourceManager.getHelixAdmin();
    final String helixClusterName = _helixResourceManager.getHelixClusterName();
    _materializedViewConsistencyManager.setClusterConfigReader(configName -> {
      try {
        HelixConfigScope scope = new HelixConfigScopeBuilder(HelixConfigScope.ConfigScopeProperty.CLUSTER)
            .forCluster(helixClusterName).build();
        Map<String, String> values = helixAdminForMv.getConfig(scope, List.of(configName));
        return values == null ? null : values.get(configName);
      } catch (Exception e) {
        return null;
      }
    });
    // Backfill the reverse index against the authoritative TableConfig list before exposing
    // the consistency manager to controller-side notify paths.  init() above only seeds the
    // index from existing definition znodes, so MVs whose znode is missing — best-effort
    // persist failures, znodes lost to manual ZK surgery, or MVs created on a controller
    // version older than definition znodes — would be invisible to the DROP TABLE delete-guard
    // and an operator could silently orphan them by dropping their base table.  Backfill must
    // run BEFORE the register* calls below so segment / table notifies that begin firing as
    // soon as `_materializedViewConsistencyManager` is non-null already see a complete index.
    _helixResourceManager.backfillMaterializedViewReverseIndex(_materializedViewConsistencyManager);
    _helixResourceManager.registerMaterializedViewConsistencyManager(_materializedViewConsistencyManager);
    _helixResourceManager.getSegmentDeletionManager()
        .registerMaterializedViewConsistencyManager(_materializedViewConsistencyManager);

    // Initialize segment lifecycle event listeners (registered after MV manager so any
    // listener that fires immediately on registration sees a fully-wired notify path).
    PinotSegmentLifecycleEventListenerManager.getInstance().init(_helixParticipantManager);

    LOGGER.info("Starting task resource manager");
    _helixTaskResourceManager =
        new PinotHelixTaskResourceManager(_helixResourceManager, new TaskDriver(_helixParticipantManager),
            _config.getPinotTaskExpireTimeInMs(), _config.getPinotTaskTerminalStateExpireTimeInMs(),
            _config.getPinotTaskQueueCapacity());

    // Helix resource manager must be started in order to create PinotLLCRealtimeSegmentManager
    LOGGER.info("Starting realtime segment manager");
    _pinotLLCRealtimeSegmentManager = createPinotLLCRealtimeSegmentManager();
    // TODO: Need to put this inside HelixResourceManager when HelixControllerLeadershipManager is removed.
    _helixResourceManager.registerPinotLLCRealtimeSegmentManager(_pinotLLCRealtimeSegmentManager);

    SegmentCompletionConfig segmentCompletionConfig = new SegmentCompletionConfig(_config);

    _segmentCompletionManager =
        new SegmentCompletionManager(_helixParticipantManager, _pinotLLCRealtimeSegmentManager, _controllerMetrics,
            _leadControllerManager, _config.getSegmentCommitTimeoutSeconds(), segmentCompletionConfig);

    _connectionManager = PoolingHttpClientConnectionManagerHelper.createWithSocketFactory();
    _connectionManager.setDefaultSocketConfig(
        SocketConfig.custom()
            .setSoTimeout(Timeout.of(_config.getServerAdminRequestTimeoutSeconds() * 1000, TimeUnit.MILLISECONDS))
            .build());
    _tableSizeReader =
        new TableSizeReader(_executorService, _connectionManager, _controllerMetrics, _helixResourceManager,
            _leadControllerManager);
    _storageQuotaChecker = new StorageQuotaChecker(_tableSizeReader, _controllerMetrics, _leadControllerManager,
        _helixResourceManager, _config);

    DiskUtilizationChecker diskUtilizationChecker = new DiskUtilizationChecker(_helixResourceManager, _config);
    if (shouldAddUtilizationChecker(_config.isDiskUtilizationCheckerEnabled())) {
      addUtilizationChecker(diskUtilizationChecker);
    }
    _resourceUtilizationManager = new ResourceUtilizationManager(_config, _utilizationCheckers);
    _rebalancePreChecker = RebalancePreCheckerFactory.create(_config.getRebalancePreCheckerClass());
    _rebalancePreChecker.init(_helixResourceManager, _executorService, _config.getRebalanceDiskUtilizationThreshold());
    _rebalancerExecutorService = createExecutorService(_config.getControllerExecutorRebalanceNumThreads(),
        "rebalance-thread-%d");
    _helixResourceManager.setQueryWorkloadManager(new QueryWorkloadManager(_helixResourceManager, _config,
        _controllerMetrics));
    _tableRebalanceManager =
        new TableRebalanceManager(_helixResourceManager, _controllerMetrics, _rebalancePreChecker, _tableSizeReader,
            _rebalancerExecutorService);
    _tenantRebalancer =
        new TenantRebalancer(_tableRebalanceManager, _helixResourceManager, _rebalancerExecutorService);

    // Setting up periodic tasks
    List<PeriodicTask> controllerPeriodicTasks = setupControllerPeriodicTasks();

    // Register ControllerPeriodicTasks as cluster config change listeners
    LOGGER.info("Registering ControllerPeriodicTasks as cluster config change listeners");
    for (PeriodicTask periodicTask : controllerPeriodicTasks) {
      if (periodicTask instanceof ControllerPeriodicTask) {
        ControllerPeriodicTask<?> controllerPeriodicTask = (ControllerPeriodicTask<?>) periodicTask;
        _clusterConfigChangeHandler.registerClusterConfigChangeListener(controllerPeriodicTask);
        LOGGER.info("Registered {} as config change listener", controllerPeriodicTask.getTaskName());
      }
    }
    // Register PinotLLCRealtimeSegmentManager before _adminApp.start() so that
    // max.segment.completion.time.millis is seeded from cluster config before serving requests.
    _clusterConfigChangeHandler.registerClusterConfigChangeListener(_pinotLLCRealtimeSegmentManager);
    LOGGER.info("Registered PinotLLCRealtimeSegmentManager as cluster config change listener");
    // Keeps the legacy OPTION(...) syntax mode cluster config in effect for the statements the controller parses on
    // /sql, including the DML it executes itself (a DELETE carrying legacy options fails in IGNORE and REJECT mode).
    // The mode is JVM-wide (QueryOptionsUtils.getLegacyOptionSyntaxMode, read by every parse), so it also governs
    // the other statements the controller parses: the recommender (InputManager), /query/tableNames
    // (TableNameExtractor) and validateMultiStageQuery. A cluster that rejects or ignores OPTION(...) does so on
    // those endpoints too, which matches what the broker would do with the same statement at runtime.
    // The query option validation mode is not applied here: the broker validates every query the controller forwards,
    // and the REJECT allowlist of registered SET keys is per JVM (broker plugins register their keys in the broker
    // only), so applying it here would reject options the broker accepts
    _clusterConfigChangeHandler.registerClusterConfigChangeListener(QueryOptionConfigListener.legacySyntaxModeOnly());

    LOGGER.info("Init controller periodic tasks scheduler");
    _periodicTaskScheduler = new PeriodicTaskScheduler();
    _periodicTaskScheduler.init(controllerPeriodicTasks);
    _periodicTaskScheduler.start();

    // Register message handler for incoming user-defined helix messages.
    _helixParticipantManager.getMessagingService()
        .registerMessageHandlerFactory(Message.MessageType.USER_DEFINE_MSG.toString(),
            new ControllerUserDefinedMessageHandlerFactory(_periodicTaskScheduler));

    String accessControlFactoryClass = _config.getAccessControlFactoryClass();
    LOGGER.info("Use class: {} as the AccessControlFactory", accessControlFactoryClass);
    final AccessControlFactory accessControlFactory;
    try {
      accessControlFactory =
          (AccessControlFactory) Class.forName(accessControlFactoryClass).getDeclaredConstructor().newInstance();
      accessControlFactory.init(_config, _helixResourceManager);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while creating new AccessControlFactory instance", e);
    }

    final MetadataEventNotifierFactory metadataEventNotifierFactory = MetadataEventNotifierFactory.loadFactory(
        _config.subset(CommonConstants.Minion.METADATA_EVENT_OBSERVER_PREFIX), _helixResourceManager);

    // Created once the components an executor may use exist, see the Javadoc of the hook
    _sqlQueryExecutor = createSqlQueryExecutor();

    LOGGER.info("Controller download url base: {}", _config.generateVipUrl());
    LOGGER.info("Injecting configuration and resource managers to the API context");
    // register all the controller objects for injection to jersey resources
    Instant controllerStartTime = Instant.now();
    _adminApp.registerBinder(new AbstractBinder() {
      @Override
      protected void configure() {
        bind(_config).to(ControllerConf.class);
        bind(_helixParticipantInstanceId).named(CONTROLLER_INSTANCE_ID);
        bind(_helixResourceManager).to(PinotHelixResourceManager.class);
        bind(_helixTaskResourceManager).to(PinotHelixTaskResourceManager.class);
        bind(_tableRebalanceManager).to(TableRebalanceManager.class);
        bind(_segmentCompletionManager).to(SegmentCompletionManager.class);
        bind(_taskManager).to(PinotTaskManager.class);
        bind(_taskManagerStatusCache).to(TaskManagerStatusCache.class);
        bind(_connectionManager).to(HttpClientConnectionManager.class);
        bind(_executorService).to(Executor.class);
        bind(_controllerMetrics).to(ControllerMetrics.class);
        bind(accessControlFactory).to(AccessControlFactory.class);
        bind(metadataEventNotifierFactory).to(MetadataEventNotifierFactory.class);
        bind(_leadControllerManager).to(LeadControllerManager.class);
        bind(_periodicTaskScheduler).to(PeriodicTaskScheduler.class);
        bind(_sqlQueryExecutor).to(SqlQueryExecutor.class);
        bind(_pinotLLCRealtimeSegmentManager).to(PinotLLCRealtimeSegmentManager.class);
        bind(_tenantRebalancer).to(TenantRebalancer.class);
        bind(_tableSizeReader).to(TableSizeReader.class);
        bind(_storageQuotaChecker).to(StorageQuotaChecker.class);
        bind(_resourceUtilizationManager).to(ResourceUtilizationManager.class);
        bind(controllerStartTime).named(ControllerAdminApiApplication.START_TIME);

        bindAsContract(PinotTableReloadService.class).in(Singleton.class);
        bindAsContract(PinotTableReloadStatusReporter.class).in(Singleton.class);

        String loggerRootDir = _config.getProperty(CommonConstants.Controller.CONFIG_OF_LOGGER_ROOT_DIR);
        if (loggerRootDir != null) {
          bind(new LocalLogFileServer(loggerRootDir)).to(LogFileServer.class);
        } else {
          bind(new DummyLogFileServer()).to(LogFileServer.class);
        }
      }
    });

    // Register audit services binder
    _adminApp.registerBinder(new AuditServiceBinder(_clusterConfigChangeHandler, getServiceRole(), _controllerMetrics));

    LOGGER.info("Starting controller admin application on: {}", ListenerConfigUtil.toString(_listenerConfigs));
    _adminApp.start(_listenerConfigs, _controllerMetrics);

    enforceTableConfigAndSchema();

    _controllerMetrics.addCallbackGauge("dataDir.exists", () -> new File(_config.getDataDir()).exists() ? 1L : 0L);
    _controllerMetrics.addCallbackGauge("dataDir.fileOpLatencyMs", () -> {
      File dataDir = new File(_config.getDataDir());
      if (dataDir.exists()) {
        try {
          long startTime = System.currentTimeMillis();
          File testFile = new File(dataDir, _config.getControllerHost());
          try (OutputStream outputStream = new FileOutputStream(testFile, false)) {
            outputStream.write(Longs.toByteArray(System.currentTimeMillis()));
          }
          FileUtils.deleteQuietly(testFile);
          return System.currentTimeMillis() - startTime;
        } catch (IOException e) {
          LOGGER.warn("Caught exception while checking the data directory operation latency", e);
          return DATA_DIRECTORY_EXCEPTION_VALUE;
        }
      } else {
        return DATA_DIRECTORY_MISSING_VALUE;
      }
    });

    _serviceStatusCallbackList.add(generateServiceStatusCallback(_helixParticipantManager));
    if (_config.isResourceUtilizationCheckerCollectUsageAtStartup()) {
      _serviceStatusCallbackList.add(generateResourceUtilizationCheckerStatusCallback());
    }

    _continuousJfrStarter = new ContinuousJfrStarter(_helixParticipantInstanceId);
    _clusterConfigChangeHandler.registerClusterConfigChangeListener(_continuousJfrStarter);
    _clusterConfigChangeHandler.registerClusterConfigChangeListener(
        ConsumingSegmentConsistencyModeListener.getInstance());
    LOGGER.info("Registered ConsumingSegmentConsistencyModeListener as cluster config change listener");
  }

  protected PinotLLCRealtimeSegmentManager createPinotLLCRealtimeSegmentManager() {
    return new PinotLLCRealtimeSegmentManager(_helixResourceManager, _config, _controllerMetrics);
  }

  /// Creates the executor of the DML statements sent to the controller `/sql` endpoint. Override it to execute the
  /// statements that Pinot parses but does not execute itself, e.g. `DELETE` (see `SqlQueryExecutor#executeDelete`).
  ///
  /// It runs once the components an executor may rely on are initialized: `_config`, `_controllerMetrics`,
  /// `_executorService`, `_leadControllerManager` (started), `_helixResourceManager` (started),
  /// `_helixTaskResourceManager`, `_pinotLLCRealtimeSegmentManager`, `_connectionManager`, `_taskManager` and the
  /// other periodic tasks (created, their scheduler started). The admin application is not started yet.
  ///
  /// The broker has the same hook, `BaseBrokerStarter#createSqlQueryExecutor`: a statement is executed by the role
  /// that receives it, so both hooks must be overridden for a DELETE to be executed consistently whichever role it is
  /// sent to.
  ///
  /// The controller applies no row-level security to a `DELETE`: its access control has no row-level security
  /// surface, while a broker denies a `DELETE` on a table its row-level security filters (see
  /// `PinotQueryResource#authorizeDelete`). A deployment that relies on the row-level security of its brokers must
  /// therefore not install an executor that deletes rows here, or must enforce equivalent filtering in that
  /// executor: otherwise a statement a broker refuses can be sent to the controller and executed.
  protected SqlQueryExecutor createSqlQueryExecutor() {
    return new SqlQueryExecutor(_config.generateVipUrl());
  }

  /// Scan all table resources in the cluster and ensure table config and schema exist for each table.
  /// TODO: Cleanup orphan table config and schema
  private void enforceTableConfigAndSchema() {
    ZkHelixPropertyStore<ZNRecord> propertyStore = _helixResourceManager.getPropertyStore();
    List<String> tablesWithoutTableConfig = new ArrayList<>();
    List<String> tablesWithoutSchema = new ArrayList<>();
    for (String tableNameWithType : _helixResourceManager.getAllTables()) {
      TableConfig tableConfig = ZKMetadataProvider.getTableConfig(propertyStore, tableNameWithType);
      if (tableConfig == null) {
        tablesWithoutTableConfig.add(tableNameWithType);
        continue;
      }
      Schema schema = ZKMetadataProvider.getTableSchema(propertyStore, tableNameWithType);
      if (schema == null) {
        tablesWithoutSchema.add(tableNameWithType);
      }
    }
    if (!tablesWithoutTableConfig.isEmpty()) {
      LOGGER.error("[CRITICAL!!!] Failed to find table config for tables: {}", tablesWithoutTableConfig);
      if (_config.isExitOnTableConfigCheckFailure()) {
        throw new IllegalStateException("Failed to find table config for tables: " + tablesWithoutTableConfig
            + ", exiting! Please set controller.startup.exitOnTableConfigCheckFailure=false to not exit and fix these "
            + "tables.");
      } else {
        _controllerMetrics.setValueOfGlobalGauge(ControllerGauge.TABLE_WITHOUT_TABLE_CONFIG_COUNT,
            tablesWithoutTableConfig.size());
      }
    }
    if (!tablesWithoutSchema.isEmpty()) {
      LOGGER.error("[CRITICAL!!!] Failed to find schema for tables: {}", tablesWithoutSchema);
      if (_config.isExitOnSchemaCheckFailure()) {
        throw new IllegalStateException("Failed to find schema for tables: " + tablesWithoutSchema
            + ", exiting! Please set controller.startup.exitOnSchemaCheckFailure=false to not exit and fix these "
            + "tables.");
      } else {
        _controllerMetrics.setValueOfGlobalGauge(ControllerGauge.TABLE_WITHOUT_SCHEMA_COUNT,
            tablesWithoutSchema.size());
      }
    }
  }

  private ServiceStatus.ServiceStatusCallback generateServiceStatusCallback(HelixManager helixManager) {
    return new ServiceStatus.ServiceStatusCallback() {
      private volatile boolean _isStarted = false;
      private volatile String _statusDescription = "Helix ZK Not connected as " + helixManager.getInstanceType();

      @Override
      public ServiceStatus.Status getServiceStatus() {
        if (_isStarted) {
          // If we've connected to Helix at some point, the instance status depends on being connected to ZK
          if (helixManager.isConnected()) {
            return ServiceStatus.Status.GOOD;
          } else {
            return ServiceStatus.Status.BAD;
          }
        }

        // Return starting until zk is connected
        if (!helixManager.isConnected()) {
          return ServiceStatus.Status.STARTING;
        } else {
          _isStarted = true;
          _statusDescription = ServiceStatus.STATUS_DESCRIPTION_NONE;
          return ServiceStatus.Status.GOOD;
        }
      }

      @Override
      public String getStatusDescription() {
        return _statusDescription;
      }
    };
  }

  /// Service status callback that waits for the resource utilization checker to fetch servers' resource information.
  private ServiceStatus.ServiceStatusCallback generateResourceUtilizationCheckerStatusCallback() {
    return new ServiceStatus.ServiceStatusCallback() {
      private volatile String _statusDescription =
          "Waiting for resource utilization checker to fetch servers' resource information";

      @Override
      public ServiceStatus.Status getServiceStatus() {
        if (_resourceUtilizationChecker.hasCompletedAtLeastOnce()) {
          _statusDescription = ServiceStatus.STATUS_DESCRIPTION_NONE;
          return ServiceStatus.Status.GOOD;
        }

        return ServiceStatus.Status.STARTING;
      }

      @Override
      public String getStatusDescription() {
        return _statusDescription;
      }
    };
  }

  private void initControllerMetrics() {
    _metricsRegistry = PinotMetricUtils.getPinotMetricsRegistry(_config.subset(METRICS_REGISTRY_NAME));
    _controllerMetrics = new ControllerMetrics(_config.getMetricsPrefix(), _metricsRegistry);
    _controllerMetrics.initializeGlobalMeters();
    _controllerMetrics.setValueOfGlobalGauge(ControllerGauge.VERSION, PinotVersion.VERSION_METRIC_NAME, 1);
    // log zookeeper's JUTE_MAX_BUFFER value, default is 0xfffff bytes (just under 1MB)
    _controllerMetrics.setValueOfGlobalGauge(ControllerGauge.ZK_JUTE_MAX_BUFFER,
        Integer.getInteger(ZkSystemPropertyKeys.JUTE_MAXBUFFER, 0xfffff));
    ControllerMetrics.register(_controllerMetrics);
    _validationMetrics = new ValidationMetrics(_metricsRegistry);
  }

  private void initPinotFSFactory() {
    LOGGER.info("Initializing PinotFSFactory");

    PinotFSFactory.init(_config.subset(CommonConstants.Controller.PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY));
  }

  private void initControllerFilePathProvider() {
    LOGGER.info("Initializing ControllerFilePathProvider");
    try {
      ControllerFilePathProvider.init(_config);
    } catch (InvalidControllerConfigException e) {
      throw new RuntimeException("Caught exception while initializing ControllerFilePathProvider", e);
    }
  }

  private void initSegmentFetcherFactory() {
    PinotConfiguration segmentFetcherFactoryConfig =
        _config.subset(CommonConstants.Controller.PREFIX_OF_CONFIG_OF_SEGMENT_FETCHER_FACTORY);
    LOGGER.info("Initializing SegmentFetcherFactory");
    try {
      SegmentFetcherFactory.init(segmentFetcherFactoryConfig);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while initializing SegmentFetcherFactory", e);
    }
  }

  private void initPinotCrypterFactory() {
    PinotConfiguration pinotCrypterConfig =
        _config.subset(CommonConstants.Controller.PREFIX_OF_CONFIG_OF_PINOT_CRYPTER);
    LOGGER.info("Initializing PinotCrypterFactory");
    try {
      PinotCrypterFactory.init(pinotCrypterConfig);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while initializing PinotCrypterFactory", e);
    }
  }

  /// Registers, connects to Helix cluster as PARTICIPANT role, and adds listeners.
  private void registerAndConnectAsHelixParticipant() {
    // Registers customized Master-Slave state model to state machine engine, which is for calculating participant
    // assignment in lead controller resource.
    _helixParticipantManager.getStateMachineEngine().registerStateModelFactory(MasterSlaveSMD.name,
        new LeadControllerResourceMasterSlaveStateModelFactory(_leadControllerManager));

    // Connects to cluster.
    try {
      _helixParticipantManager.connect();
    } catch (Exception e) {
      String errorMsg = String.format("Exception when connecting the instance %s as Participant role to Helix.",
          _helixParticipantInstanceId);
      LOGGER.error(errorMsg, e);
      throw new RuntimeException(errorMsg);
    }
    updateInstanceConfigIfNeeded();

    LOGGER.info("Registering helix controller listener");
    // This registration is not needed when the leadControllerResource is enabled.
    // However, the resource can be disabled sometime while the cluster is in operation, so we keep it here. Plus, it
    // does not add much overhead.
    // At some point in future when we stop supporting the disabled resource, we will remove this line altogether and
    // the logic that goes with it.
    _helixParticipantManager.addControllerListener(
        (ControllerChangeListener) changeContext -> _leadControllerManager.onHelixControllerChange());

    LOGGER.info("Registering resource config listener");
    try {
      _helixParticipantManager.addResourceConfigChangeListener(
          (resourceConfigList, changeContext) -> _leadControllerManager.onResourceConfigChange());
    } catch (Exception e) {
      throw new RuntimeException(
          "Error registering resource config listener for " + Helix.LEAD_CONTROLLER_RESOURCE_NAME, e);
    }
  }

  private void applyIngestionGroovyPolicy(boolean disabled) {
    synchronized (_ingestionGroovyPolicyLock) {
      TableConfigUtils.setDisableGroovy(disabled);
      GroovyFunctionEvaluator.setControllerIngestionGroovyDisabled(this, _ingestionGroovyPolicyActive && disabled);
      _config.setClusterIngestionGroovyDisabled(disabled);
    }
  }

  @VisibleForTesting
  void setIngestionGroovyPolicyActive(boolean active) {
    synchronized (_ingestionGroovyPolicyLock) {
      _drainingAdminApp = null;
      _ingestionGroovyPolicyActive = active;
      GroovyFunctionEvaluator.setControllerIngestionGroovyDisabled(this,
          active && _config.isDisableIngestionGroovy());
    }
  }

  @VisibleForTesting
  void subscribeToClusterConfig() {
    _clusterConfigChangeHandler.subscribe(_helixParticipantManager, () -> applyIngestionGroovyPolicy(true), () -> {
      if (_helixControllerManager != null) {
        stopHelixController();
      }
    }, _executorService::shutdownNow);
  }

  private void updateInstanceConfigIfNeeded() {
    InstanceConfig instanceConfig =
        HelixHelper.getInstanceConfig(_helixParticipantManager, _helixParticipantInstanceId);
    boolean updated = HelixHelper.updateHostnamePort(instanceConfig, _hostname, _port);
    if (_tlsPort > 0) {
      updated |= HelixHelper.updateTlsPort(instanceConfig, _tlsPort);
    } else {
      // If no TLS port from listener configs, check if VIP is configured with HTTPS
      // This supports scenarios where SSL termination is handled externally (e.g. NGINX)
      String vipProtocol = _config.getControllerVipProtocol();
      if (CommonConstants.HTTPS_PROTOCOL.equalsIgnoreCase(vipProtocol)) {
        String vipPort = _config.getControllerVipPort();
        if (vipPort != null) {
          try {
            int httpsPort = Integer.parseInt(vipPort);
            LOGGER.info("Setting VIP HTTPS port {} in InstanceConfig (external SSL termination)", httpsPort);
            updated |= HelixHelper.updateTlsPort(instanceConfig, httpsPort);
          } catch (NumberFormatException e) {
            LOGGER.warn("Invalid controller.vip.port value: {}", vipPort);
          }
        }
      }
    }
    String controllerVip = _config.generateVipUrl();
    ExtraInstanceConfig extraConfig = new ExtraInstanceConfig(instanceConfig);
    if (!controllerVip.equals(extraConfig.getControllerVipUrl())) {
      extraConfig.setControllerVipUrl(controllerVip);
      updated = true;
    }
    updated |= HelixHelper.addDefaultTags(instanceConfig, () -> List.of(Helix.CONTROLLER_INSTANCE));
    updated |= HelixHelper.removeDisabledPartitions(instanceConfig);
    updated |= HelixHelper.updatePinotVersion(instanceConfig);

    if (updated) {
      HelixHelper.updateInstanceConfig(_helixParticipantManager, instanceConfig);
    }
  }

  public ControllerConf.ControllerMode getControllerMode() {
    return _controllerMode;
  }

  protected TaskManagerStatusCache<TaskGeneratorMostRecentRunInfo> getTaskManagerStatusCache() {
    return new InMemoryTaskManagerStatusCache();
  }

  @VisibleForTesting
  protected List<PeriodicTask> setupControllerPeriodicTasks() {
    LOGGER.info("Setting up periodic tasks");
    List<PeriodicTask> periodicTasks = new ArrayList<>();
    _taskManagerStatusCache = getTaskManagerStatusCache();
    // Create and add task manager
    _taskManager = createTaskManager();
    _taskManager.init();
    periodicTasks.add(_taskManager);
    initRealtimeOffsetAutoResetManager(periodicTasks);
    BrokerServiceHelper brokerServiceHelper =
        new BrokerServiceHelper(_helixResourceManager, _config, _executorService, _connectionManager);
    _retentionManager = createRetentionManager(brokerServiceHelper);
    periodicTasks.add(_retentionManager);
    _offlineSegmentValidationManager =
        new OfflineSegmentValidationManager(_config, _helixResourceManager, _leadControllerManager,
            new ValidationMetrics(_metricsRegistry), _controllerMetrics, _resourceUtilizationManager);
    periodicTasks.add(_offlineSegmentValidationManager);
    _realtimeSegmentValidationManager =
        new RealtimeSegmentValidationManager(_config, _helixResourceManager, _leadControllerManager,
            _pinotLLCRealtimeSegmentManager, _validationMetrics, _controllerMetrics, _storageQuotaChecker,
            _resourceUtilizationManager);
    periodicTasks.add(_realtimeSegmentValidationManager);
    _brokerResourceValidationManager =
        new BrokerResourceValidationManager(_config, _helixResourceManager, _leadControllerManager, _controllerMetrics);
    periodicTasks.add(_brokerResourceValidationManager);
    _segmentStatusChecker =
        new SegmentStatusChecker(_helixResourceManager, _leadControllerManager, _config, _controllerMetrics,
            _tableSizeReader);
    periodicTasks.add(_segmentStatusChecker);
    _rebalanceChecker =
        new RebalanceChecker(_tableRebalanceManager, _helixResourceManager, _leadControllerManager, _config,
            _controllerMetrics);
    periodicTasks.add(_rebalanceChecker);
    _realtimeConsumerMonitor =
        new RealtimeConsumerMonitor(_config, _helixResourceManager, _leadControllerManager, _controllerMetrics,
            _executorService);
    periodicTasks.add(_realtimeConsumerMonitor);
    _segmentRelocator =
        new SegmentRelocator(_tableRebalanceManager, _helixResourceManager, _leadControllerManager, _config,
            _controllerMetrics, _executorService, _connectionManager);
    periodicTasks.add(_segmentRelocator);
    _staleInstancesCleanupTask =
        new StaleInstancesCleanupTask(_helixResourceManager, _leadControllerManager, _config, _controllerMetrics);
    periodicTasks.add(_staleInstancesCleanupTask);
    _taskMetricsEmitter =
        new TaskMetricsEmitter(_helixResourceManager, _helixTaskResourceManager, _leadControllerManager, _config,
            _controllerMetrics);
    periodicTasks.add(_taskMetricsEmitter);
    _resourceUtilizationChecker = new ResourceUtilizationChecker(_config, _connectionManager,
        _controllerMetrics, _utilizationCheckers, _executorService, _helixResourceManager);
    periodicTasks.add(_resourceUtilizationChecker);
    PeriodicTask tenantRebalanceChecker =
        new TenantRebalanceChecker(_config, _helixResourceManager, _tenantRebalancer);
    periodicTasks.add(tenantRebalanceChecker);

    return periodicTasks;
  }

  private void initRealtimeOffsetAutoResetManager(List<PeriodicTask> periodicTasks) {
    if (!_config.isRealtimeOffsetAutoResetBackfillEnabled()) {
      LOGGER.info("Realtime offset auto reset is disabled, skipping initialization");
      return;
    }
    _realtimeOffsetAutoResetManager =
        new RealtimeOffsetAutoResetManager(_config, _helixResourceManager, _leadControllerManager,
            _pinotLLCRealtimeSegmentManager, _controllerMetrics);
    periodicTasks.add(_realtimeOffsetAutoResetManager);
  }

  /// Factory hook for the controller's [RetentionManager]. Subclasses override to install a
  /// deployment-specific retention manager (e.g. to extend the untracked-segment sweep with names
  /// tracked outside the standard per-segment ZK znodes). The default constructs the stock
  /// [RetentionManager].
  protected RetentionManager createRetentionManager(BrokerServiceHelper brokerServiceHelper) {
    return new RetentionManager(_helixResourceManager, _leadControllerManager, _config, _controllerMetrics,
        brokerServiceHelper);
  }

  /// Creates a TaskManager instance  as specified in the configuration.
  protected PinotTaskManager createTaskManager() {
    String taskManagerClass = _config.getProperty(CommonConstants.Controller.CONFIG_OF_TASK_MANAGER_CLASS,
        CommonConstants.Controller.DEFAULT_TASK_MANAGER_CLASS);
    LOGGER.info("Creating TaskManager with class: {}", taskManagerClass);
    try {
      return PluginManager.get().createInstance(taskManagerClass,
          new Class[]{
              PinotHelixTaskResourceManager.class, PinotHelixResourceManager.class, LeadControllerManager.class,
              ControllerConf.class, ControllerMetrics.class, TaskManagerStatusCache.class,
              Executor.class, PoolingHttpClientConnectionManager.class, ResourceUtilizationManager.class
          },
          new Object[]{
              _helixTaskResourceManager, _helixResourceManager, _leadControllerManager,
              _config, _controllerMetrics, _taskManagerStatusCache, _executorService,
              _connectionManager, _resourceUtilizationManager
          });
    } catch (Exception e) {
      LOGGER.error("Failed to create task manager with class: {}", taskManagerClass, e);
      throw new RuntimeException("Failed to create task manager with class: " + taskManagerClass, e);
    }
  }

  @Override
  public void stop() {
    if (_continuousJfrStarter != null) {
      _continuousJfrStarter.close();
    }
    boolean interrupted = false;
    switch (_controllerMode) {
      case DUAL:
        interrupted = stopPinotController();
        stopHelixController();
        break;
      case PINOT_ONLY:
        interrupted = stopPinotController();
        break;
      case HELIX_ONLY:
        stopHelixController();
        break;
      default:
        break;
    }
    LOGGER.info("Deregistering service status handler");
    ServiceStatus.removeServiceStatusCallback(_helixParticipantInstanceId);
    LOGGER.info("Shutdown Controller Metrics Registry");
    _metricsRegistry.shutdown();
    // Clear validator registries so in-process restart (e.g. integration tests reusing one JVM) does not leak
    // validators that hold references to the now-disconnected HelixAdmin/HelixManager.
    LOGGER.info("Clearing config validator registries");
    TableConfigValidatorRegistry.reset();
    InstanceConfigValidatorRegistry.reset();
    LOGGER.info("Finish shutting down Pinot controller for {}", _helixParticipantInstanceId);
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private void stopHelixController() {
    LOGGER.info("Disconnecting helix controller zk manager");
    _helixControllerManager.disconnect();
  }

  /// Returns whether the thread was interrupted while it waited for admin API requests. The interrupt is cleared, so
  /// that it does not disturb the rest of the shutdown, and the caller restores it at the end.
  private boolean stopPinotController() {
    boolean interrupted = false;
    try {
      // Stopping periodic tasks has to be done before stopping HelixResourceManager.
      // Stop controller periodic task.
      LOGGER.info("Stopping controller periodic tasks");
      _periodicTaskScheduler.stop();

      // Also has to be done before stopping HelixResourceManager: the task manager runs its cron jobs on a
      // scheduler of its own, which is separate from the periodic task scheduler stopped above.
      LOGGER.info("Stopping task scheduler");
      _taskManager.stopScheduler();

      LOGGER.info("Stopping lead controller manager");
      _leadControllerManager.stop();

      // Stop PinotLLCSegmentManager before stopping Jersey API. It is possible that stopping Jersey API
      // may interrupt the handlers waiting on an I/O.
      _pinotLLCRealtimeSegmentManager.stop();

      LOGGER.info("Closing PinotFS classes");
      PinotFSFactory.shutdown();

      LOGGER.info("Stopping Jersey admin API");
      try {
        stopAdminApp();
      } catch (InterruptedException e) {
        interrupted = true;
      }

      if (_materializedViewConsistencyManager != null) {
        LOGGER.info("Stopping MV consistency manager");
        _materializedViewConsistencyManager.stop();
      }

      LOGGER.info("Stopping resource manager");
      _helixResourceManager.stop();

      LOGGER.info("Disconnecting helix participant zk manager");
      _helixParticipantManager.disconnect();

      LOGGER.info("Shutting down http connection manager");
      _connectionManager.close();

      LOGGER.info("Shutting down executor service");
      shutdownControllerExecutor(_executorService);
      _executorService.awaitTermination(10L, TimeUnit.SECONDS);
      _rebalancerExecutorService.shutdownNow();
      _rebalancerExecutorService.awaitTermination(10L, TimeUnit.SECONDS);
    } catch (final Exception e) {
      LOGGER.error("Caught exception while shutting down", e);
    }
    return interrupted;
  }

  public PinotMetricsRegistry getMetricsRegistry() {
    return _metricsRegistry;
  }

  @VisibleForTesting
  public ControllerMetrics getControllerMetrics() {
    return _controllerMetrics;
  }

  protected ControllerAdminApiApplication createControllerAdminApp() {
    return new ControllerAdminApiApplication(_config);
  }

  /// Return the PeriodicTaskScheduler instance so that the periodic tasks can be tested.
  /// @return PeriodicTaskScheduler.
  @VisibleForTesting
  public PeriodicTaskScheduler getPeriodicTaskScheduler() {
    return _periodicTaskScheduler;
  }
}
