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

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.configuration2.ex.ConversionException;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.controller.rebalancer.strategy.AutoRebalanceStrategy;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.restlet.resources.RebalanceConfig;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.spi.config.table.DisasterRecoveryMode;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.tsdb.spi.PinotTimeSeriesConfiguration;

import static org.apache.pinot.spi.utils.CommonConstants.Controller.CONFIG_OF_CONTROLLER_METRICS_PREFIX;
import static org.apache.pinot.spi.utils.CommonConstants.Controller.CONFIG_OF_INSTANCE_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Controller.DEFAULT_METRICS_PREFIX;
import static org.apache.pinot.spi.utils.CommonConstants.ControllerJob;


public class ControllerConf extends PinotConfiguration {
  public static final List<String> SUPPORTED_PROTOCOLS =
      Arrays.asList(CommonConstants.HTTP_PROTOCOL, CommonConstants.HTTPS_PROTOCOL);

  public static final String CONTROLLER_VIP_HOST = "controller.vip.host";
  public static final String CONTROLLER_VIP_PORT = "controller.vip.port";
  public static final String CONTROLLER_VIP_PROTOCOL = "controller.vip.protocol";
  public static final String CONTROLLER_BROKER_PROTOCOL = "controller.broker.protocol";
  public static final String CONTROLLER_BROKER_PORT_OVERRIDE = "controller.broker.port.override";
  public static final String CONTROLLER_BROKER_TLS_PREFIX = "controller.broker.tls";
  public static final String CONTROLLER_BROKER_AUTH_PREFIX = "controller.broker.auth";
  /// Namespace for the service credentials used by the controller when invoking Server admin APIs.
  public static final String CONTROLLER_SERVER_ADMIN_AUTH_PREFIX = "controller.server.admin.auth";
  public static final String CONTROLLER_TLS_PREFIX = "controller.tls";
  public static final String CONTROLLER_HOST = "controller.host";
  public static final String CONTROLLER_PORT = "controller.port";
  public static final String CONTROLLER_ACCESS_PROTOCOLS = "controller.access.protocols";
  public static final String DATA_DIR = "controller.data.dir";
  // Potentially same as data dir if local
  public static final String LOCAL_TEMP_DIR = "controller.local.temp.dir";
  public static final String ZK_STR = "controller.zk.str";
  // boolean: Update the statemodel on boot?
  public static final String UPDATE_SEGMENT_STATE_MODEL = "controller.update_segment_state_model";
  public static final String MIN_NUM_CHARS_IN_IS_TO_TURN_ON_COMPRESSION = "controller.min_is_size_for_compression";
  public static final String HELIX_CLUSTER_NAME = "controller.helix.cluster.name";
  public static final String CLUSTER_TENANT_ISOLATION_ENABLE = "cluster.tenant.isolation.enable";
  public static final String CONSOLE_WEBAPP_ROOT_PATH = "controller.query.console";
  public static final String CONSOLE_SWAGGER_ENABLE = "controller.swagger.enable";
  public static final String CONSOLE_SWAGGER_USE_HTTPS = "controller.swagger.use.https";
  public static final String CONTROLLER_MODE = "controller.mode";
  public static final String LEAD_CONTROLLER_RESOURCE_REBALANCE_STRATEGY = "controller.resource.rebalance.strategy";
  public static final String LEAD_CONTROLLER_RESOURCE_REBALANCE_DELAY_MS = "controller.resource.rebalance.delay_ms";

  //boolean Check if dataDir is avaiable on boot?
  public static final String CONTINUE_WITHOUT_DEEP_STORE = "controller.startup.continueWithoutDeepStore";

  // Comma separated list of packages that contain TableConfigTuners to be added to the registry
  public static final String TABLE_CONFIG_TUNER_PACKAGES = "controller.table.config.tuner.packages";
  public static final String DEFAULT_TABLE_CONFIG_TUNER_PACKAGES = "org.apache.pinot";

  // Comma separated list of packages that contains javax service resources.
  public static final String CONTROLLER_RESOURCE_PACKAGES = "controller.restlet.api.resource.packages";
  public static final String DEFAULT_CONTROLLER_RESOURCE_PACKAGES = "org.apache.pinot.controller.api.resources";

  // Consider tierConfigs when assigning new offline segment
  public static final String CONTROLLER_ENABLE_TIERED_SEGMENT_ASSIGNMENT = "controller.segment.enableTieredAssignment";

  // Used to determine whether to use group commit idealstate on segment completion
  public static final String CONTROLLER_SEGMENT_COMPLETION_GROUP_COMMIT_ENABLED =
      "controller.segment.completion.group.commit.enabled";

  public enum ControllerMode {
    DUAL, PINOT_ONLY, HELIX_ONLY
  }

  public static class ControllerPeriodicTasksConf {
    // frequency configs
    public static final String RETENTION_MANAGER_FREQUENCY_PERIOD = "controller.retention.frequencyPeriod";
    public static final String RETENTION_MANAGER_CRON_EXPRESSION = "controller.retention.cronExpression";
    public static final String OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD =
        "controller.offline.segment.interval.checker.frequencyPeriod";
    public static final String REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD =
        "controller.realtime.segment.validation.frequencyPeriod";
    public static final String REALTIME_SEGMENT_VALIDATION_CRON_EXPRESSION =
        "controller.realtime.segment.validation.cronExpression";
    public static final String REALTIME_SEGMENT_VALIDATION_INITIAL_DELAY_IN_SECONDS =
        "controller.realtime.segment.validation.initialDelayInSeconds";
    public static final String REALTIME_OFFSET_AUTO_RESET_BACKFILL_ENABLED =
        "controller.realtime.offsetAutoReset.backfill.enabled";
    public static final String REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD =
        "controller.realtime.offsetAutoReset.backfill.frequencyPeriod";
    public static final String REALTIME_OFFSET_AUTO_RESET_BACKFILL_CRON_EXPRESSION =
        "controller.realtime.offsetAutoReset.backfill.cronExpression";
    public static final String REALTIME_OFFSET_AUTO_RESET_BACKFILL_INITIAL_DELAY_IN_SECONDS =
        "controller.realtime.offsetAutoReset.backfill.initialDelayInSeconds";
    public static final String BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD =
        "controller.broker.resource.validation.frequencyPeriod";
    public static final String BROKER_RESOURCE_VALIDATION_CRON_EXPRESSION =
        "controller.broker.resource.validation.cronExpression";
    public static final String BROKER_RESOURCE_VALIDATION_INITIAL_DELAY_IN_SECONDS =
        "controller.broker.resource.validation.initialDelayInSeconds";
    public static final String STATUS_CHECKER_FREQUENCY_PERIOD = "controller.statuschecker.frequencyPeriod";
    public static final String STATUS_CHECKER_CRON_EXPRESSION = "controller.statuschecker.cronExpression";
    public static final String STATUS_CHECKER_WAIT_FOR_PUSH_TIME_PERIOD =
        "controller.statuschecker.waitForPushTimePeriod";
    public static final String TASK_MANAGER_FREQUENCY_PERIOD = "controller.task.frequencyPeriod";
    public static final String TASK_MANAGER_SKIP_LATE_CRON_SCHEDULE = "controller.task.skipLateCronSchedule";
    public static final String TASK_MANAGER_MAX_CRON_SCHEDULE_DELAY_IN_SECONDS =
        "controller.task.maxCronScheduleDelayInSeconds";

    public static final String STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD =
        "controller.stale.instances.cleanup.task.frequencyPeriod";
    public static final String STALE_INSTANCES_CLEANUP_TASK_CRON_EXPRESSION =
        "controller.stale.instances.cleanup.task.cronExpression";
    public static final String STALE_INSTANCES_CLEANUP_TASK_INITIAL_DELAY_SECONDS =
        "controller.stale.instances.cleanup.task.initialDelaySeconds";
    public static final String STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD =
        "controller.stale.instances.cleanup.task.minOfflineTimeBeforeDeletionPeriod";

    // Cluster config: applies to both schemas and table configs without restarting controllers.
    public static final String CONFIG_MIGRATION_AUTO_UPDATE_ENABLED = "controller.config.migration.auto.update.enabled";
    public static final String CONFIG_MIGRATION_FREQUENCY_PERIOD = "controller.config.migration.frequencyPeriod";
    public static final String CONFIG_MIGRATION_INITIAL_DELAY_SECONDS =
        "controller.config.migration.initialDelaySeconds";
    public static final String CONFIG_MIGRATION_CRON_EXPRESSION = "controller.config.migration.cronExpression";

    public static final String TASK_METRICS_EMITTER_FREQUENCY_PERIOD =
        "controller.minion.task.metrics.emitter.frequencyPeriod";
    public static final String TASK_METRICS_EMITTER_CRON_EXPRESSION =
        "controller.minion.task.metrics.emitter.cronExpression";

    public static final String PINOT_TASK_MANAGER_SCHEDULER_ENABLED = "controller.task.scheduler.enabled";
    // This is the expiry for the ended tasks. Helix cleans up the task info from ZK after the expiry time from the
    // end of the task.
    public static final String PINOT_TASK_EXPIRE_TIME_MS = "controller.task.expire.time.ms";
    public static final long DEFAULT_TASK_EXPIRE_TIME_MS = 24 * 60 * 60 * 1000L; // 24 hours

    // Terminal state expiry for FAILED/TIMED_OUT jobs. Helix uses this to determine when to purge
    // jobs in terminal states other than COMPLETED from ZK.
    public static final String PINOT_TASK_TERMINAL_STATE_EXPIRE_TIME_MS =
        "controller.task.terminalState.expire.time.ms";
    public static final long DEFAULT_TERMINAL_STATE_EXPIRE_TIME_MS = 72 * 60 * 60 * 1000L; // 72 hours

    // Maximum number of jobs allowed in a task queue before triggering count-based cleanup.
    // -1 means disabled (no count-based cleanup).
    public static final String PINOT_TASK_QUEUE_MAX_SIZE = "controller.task.queue.maxSize";
    public static final int DEFAULT_TASK_QUEUE_MAX_SIZE = -1;

    // Maximum number of terminal jobs to delete per count based cleanup cycle to bound ZK write overhead.
    public static final String PINOT_TASK_QUEUE_MAX_DELETES_PER_CYCLE = "controller.task.queue.maxDeletesPerCycle";
    public static final int DEFAULT_TASK_QUEUE_MAX_DELETES_PER_CYCLE = 100;

    // Helix WorkflowConfig.capacity: hard ceiling on the number of jobs in a task queue.
    // When reached during enqueue, Helix purges expired jobs first; if still full, enqueue
    // fails with HelixException. Only applies to newly created queues (existing queues retain
    // their original capacity). -1 means unlimited (Integer.MAX_VALUE).
    // This is a safety net complementing Pinot's own count-based trimming (maxSize).
    public static final String PINOT_TASK_QUEUE_CAPACITY = "controller.task.queue.capacity";
    public static final int DEFAULT_TASK_QUEUE_CAPACITY = -1;

    // Queue size threshold above which a warning is logged during prepTaskQueue.
    public static final String PINOT_TASK_QUEUE_WARNING_THRESHOLD = "controller.task.queue.warningThreshold";
    public static final int DEFAULT_TASK_QUEUE_WARNING_THRESHOLD = 5000;

    // Distributed lock enablement for PinotTaskManager
    public static final String ENABLE_DISTRIBUTED_LOCKING = "controller.task.enableDistributedLocking";
    public static final boolean DEFAULT_ENABLE_DISTRIBUTED_LOCKING = false;

    // Cluster-level default for PinotTaskManager concurrent task scheduling. When true, scheduleTasks
    // uses per-table JVM locks (plus the distributed ZK lock if enabled) instead of a global
    // controller-wide synchronized lock, allowing task generation for different tables to run in
    // parallel. Can be overridden per table via TableTaskConfig.concurrentSchedulingEnabled.
    public static final String CONCURRENT_SCHEDULING_ENABLED = "controller.task.concurrentSchedulingEnabled";
    public static final boolean DEFAULT_CONCURRENT_SCHEDULING_ENABLED = false;

    public static final String SEGMENT_RELOCATOR_FREQUENCY_PERIOD = "controller.segment.relocator.frequencyPeriod";
    public static final String SEGMENT_RELOCATOR_CRON_EXPRESSION = "controller.segment.relocator.cronExpression";
    public static final String SEGMENT_RELOCATOR_REASSIGN_INSTANCES = "controller.segment.relocator.reassignInstances";
    public static final String SEGMENT_RELOCATOR_BOOTSTRAP = "controller.segment.relocator.bootstrap";
    public static final String SEGMENT_RELOCATOR_DOWNTIME = "controller.segment.relocator.downtime";
    // For no-downtime rebalance, minimum number of replicas to keep alive during rebalance, or maximum number of
    // replicas allowed to be unavailable if value is negative. Default value is -1 (only allowing one replica down).
    public static final String SEGMENT_RELOCATOR_MIN_AVAILABLE_REPLICAS =
        "controller.segment.relocator.minAvailableReplicas";
    // Whether segment relocator should do a best-efforts rebalance. Default is 'true'.
    public static final String SEGMENT_RELOCATOR_BEST_EFFORTS = "controller.segment.relocator.bestEfforts";
    public static final String SEGMENT_RELOCATOR_EXTERNAL_VIEW_CHECK_INTERVAL_IN_MS =
        "controller.segmentRelocator.externalViewCheckIntervalInMs";
    public static final String SEGMENT_RELOCATOR_EXTERNAL_VIEW_STABILIZATION_TIMEOUT_IN_MS =
        "controller.segmentRelocator.externalViewStabilizationTimeoutInMs";
    public static final String SEGMENT_RELOCATOR_ENABLE_LOCAL_TIER_MIGRATION =
        "controller.segmentRelocator.enableLocalTierMigration";
    public static final String SEGMENT_RELOCATOR_REBALANCE_TABLES_SEQUENTIALLY =
        "controller.segmentRelocator.rebalanceTablesSequentially";
    public static final String SEGMENT_RELOCATOR_INCLUDE_CONSUMING =
        "controller.segmentRelocator.includeConsuming";
    // Available options are: "ENABLE", "DISABLE", "DEFAULT"
    public static final String SEGMENT_RELOCATOR_MINIMIZE_DATA_MOVEMENT =
        "controller.segmentRelocator.minimizeDataMovement";
    public static final String SEGMENT_RELOCATOR_BATCH_SIZE_PER_SERVER =
        "controller.segmentRelocator.batchSizePerServer";

    public static final String REBALANCE_CHECKER_FREQUENCY_PERIOD = "controller.rebalance.checker.frequencyPeriod";
    public static final String REBALANCE_CHECKER_CRON_EXPRESSION = "controller.rebalance.checker.cronExpression";
    // Because segment level validation is expensive and requires heavy ZK access, we run segment level validation
    // with a separate interval
    public static final String SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD =
        "controller.segment.level.validation.intervalPeriod";

    public static final String AUTO_RESET_ERROR_SEGMENTS_VALIDATION =
        "controller.segment.error.autoReset";
    public static final String ENABLE_PARTIAL_OFFLINE_REPLICA_REPAIR =
        "controller.realtime.segment.partialOfflineReplicaRepairEnabled";
    public static final String DISASTER_RECOVERY_MODE_CONFIG_KEY = "controller.segment.disaster.recovery.mode";

    // Initial delays
    public static final String STATUS_CHECKER_INITIAL_DELAY_IN_SECONDS =
        "controller.statusChecker.initialDelayInSeconds";
    public static final String RETENTION_MANAGER_INITIAL_DELAY_IN_SECONDS =
        "controller.retentionManager.initialDelayInSeconds";
    public static final String OFFLINE_SEGMENT_INTERVAL_CHECKER_INITIAL_DELAY_IN_SECONDS =
        "controller.offlineSegmentIntervalChecker.initialDelayInSeconds";
    public static final String OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD =
        "controller.offline.segment.validation.frequencyPeriod";
    public static final String OFFLINE_SEGMENT_VALIDATION_CRON_EXPRESSION =
        "controller.offline.segment.validation.cronExpression";
    public static final String SEGMENT_RELOCATOR_INITIAL_DELAY_IN_SECONDS =
        "controller.segmentRelocator.initialDelayInSeconds";
    public static final String REBALANCE_CHECKER_INITIAL_DELAY_IN_SECONDS =
        "controller.rebalanceChecker.initialDelayInSeconds";
    public static final String TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD =
        "controller.tenant.rebalance.checker.frequencyPeriod";
    public static final String TENANT_REBALANCE_CHECKER_CRON_EXPRESSION =
        "controller.tenant.rebalance.checker.cronExpression";
    public static final String TENANT_REBALANCE_CHECKER_INITIAL_DELAY_IN_SECONDS =
        "controller.tenant.rebalance.checker.initialDelayInSeconds";

    // The flag to indicate if controller periodic job will fix the missing LLC segment deep store copy.
    // Default value is false.
    public static final String ENABLE_DEEP_STORE_RETRY_UPLOAD_LLC_SEGMENT =
        "controller.realtime.segment.deepStoreUploadRetryEnabled";
    public static final String DEEP_STORE_RETRY_UPLOAD_TIMEOUT_MS =
        "controller.realtime.segment.deepStoreUploadRetry.timeoutMs";
    public static final String DEEP_STORE_RETRY_UPLOAD_PARALLELISM =
        "controller.realtime.segment.deepStoreUploadRetry.parallelism";
    public static final String ENABLE_TMP_SEGMENT_ASYNC_DELETION =
        "controller.realtime.segment.tmpFileAsyncDeletionEnabled";
    // temporary segments within expiration won't be deleted so that ongoing split commit won't be impacted.
    public static final String TMP_SEGMENT_RETENTION_IN_SECONDS =
        "controller.realtime.segment.tmpFileRetentionInSeconds";

    // Enables the deletion of untracked segments during the retention manager run.
    // Untracked segments are those that exist in deep store but have no corresponding entry in the ZK property store.
    public static final String ENABLE_UNTRACKED_SEGMENT_DELETION =
        "controller.retentionManager.untrackedSegmentDeletionEnabled";
    public static final boolean DEFAULT_ENABLE_UNTRACKED_SEGMENT_DELETION = false;
    public static final String UNTRACKED_SEGMENTS_RETENTION_TIME_IN_DAYS =
        "controller.retentionManager.untrackedSegmentsRetentionTimeInDays";
    public static final int DEFAULT_UNTRACKED_SEGMENTS_RETENTION_TIME_IN_DAYS = 3;
    public static final String AGED_SEGMENTS_DELETION_BATCH_SIZE =
        "controller.retentionManager.agedSegmentsDeletionBatchSize";
    public static final int DEFAULT_AGED_SEGMENTS_DELETION_BATCH_SIZE = 1000;

    // When enabled, the retention manager will fall back to using segment creation time for retention decisions
    // when the segment end time is invalid (e.g., time column populated with 0).
    public static final String ENABLE_RETENTION_CREATION_TIME_FALLBACK =
        "controller.retentionManager.enableCreationTimeFallback";
    public static final boolean DEFAULT_ENABLE_RETENTION_CREATION_TIME_FALLBACK = false;
    public static final int MIN_INITIAL_DELAY_IN_SECONDS = 120;
    public static final int MAX_INITIAL_DELAY_IN_SECONDS = 300;
    public static final int DEFAULT_SPLIT_COMMIT_TMP_SEGMENT_LIFETIME_SECOND = 60 * 60; // 1 Hour.
    public static final int DEFAULT_DEEP_STORE_RETRY_UPLOAD_PARALLELISM = 1;

    public static final Random RANDOM = new Random();

    public static long getRandomInitialDelayInSeconds() {
      return MIN_INITIAL_DELAY_IN_SECONDS + RANDOM.nextInt(MAX_INITIAL_DELAY_IN_SECONDS - MIN_INITIAL_DELAY_IN_SECONDS);
    }

    // Default values as period strings
    public static final String DEFAULT_RETENTION_MANAGER_FREQUENCY_PERIOD = "6h";
    public static final String DEFAULT_OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD = "24h";
    public static final String DEFAULT_OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD = "1h";
    public static final String DEFAULT_REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD = "1h";
    public static final String DEFAULT_REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD = "1h";
    public static final String DEFAULT_BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD = "1h";
    public static final String DEFAULT_STATUS_CHECKER_FREQUENCY_PERIOD = "5m";
    public static final String DEFAULT_REBALANCE_CHECKER_FREQUENCY_PERIOD = "5m";
    public static final String DEFAULT_TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD = "5m";
    public static final String DEFAULT_TASK_METRICS_EMITTER_FREQUENCY_PERIOD = "5m";
    public static final String DEFAULT_STATUS_CONTROLLER_WAIT_FOR_PUSH_TIME_PERIOD = "10m";
    public static final String DEFAULT_TASK_MANAGER_FREQUENCY_PERIOD = "-1s"; // Disabled
    // NOTE:
    //   StaleInstancesCleanupTask is disabled by default because there is a race condition between this task removing
    //   instance and instance of the same name joining the cluster, which could end up leaving a live instance without
    //   InstanceConfig, and breaks Helix controller.
    public static final String DEFAULT_STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD = "-1s"; // Disabled
    // TODO: Consider making it longer (e.g. 24 hours) to avoid deleting instances that are temporarily down
    public static final String DEFAULT_STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD = "1h";

    public static final String DEFAULT_SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD = "24h";
    public static final String DEFAULT_SEGMENT_RELOCATOR_FREQUENCY_PERIOD = "1h";

    // Inspect stored definitions by default. Rewriting them requires explicit opt-in after upgrading all nodes,
    // because the new format may not be accepted by a previous release during rollback.
    public static final boolean DEFAULT_CONFIG_MIGRATION_AUTO_UPDATE_ENABLED = false;
    public static final String DEFAULT_CONFIG_MIGRATION_FREQUENCY_PERIOD = "1h";

    // Realtime Consumer Monitor
    public static final String RT_CONSUMER_MONITOR_FREQUENCY_PERIOD =
        "controller.realtimeConsumerMonitor.frequencyPeriod";
    public static final String RT_CONSUMER_MONITOR_INITIAL_DELAY_IN_SECONDS =
        "controller.realtimeConsumerMonitor.initialDelayInSeconds";
    public static final String RT_CONSUMER_MONITOR_CRON_EXPRESSION =
        "controller.realtimeConsumerMonitor.cronExpression";
    public static final String DEFAULT_RT_CONSUMER_MONITOR_FREQUENCY_PERIOD = "-1s"; // Disabled by default
  }

  public static final String SERVER_ADMIN_REQUEST_TIMEOUT_SECONDS = "server.request.timeoutSeconds";
  public static final String MINION_ADMIN_REQUEST_TIMEOUT_SECONDS = "minion.request.timeoutSeconds";
  // Entries the segments metadata API fetches when the maxEntries query param is omitted
  public static final String SEGMENT_METADATA_DEFAULT_ENTRY_LIMIT = "controller.segment.metadata.default.entry.limit";
  // Upper bound on the maxEntries query param of the segments metadata API
  public static final String SEGMENT_METADATA_MAX_ENTRY_LIMIT = "controller.segment.metadata.max.entry.limit";
  public static final String SEGMENT_COMMIT_TIMEOUT_SECONDS = "controller.realtime.segment.commit.timeoutSeconds";
  public static final String CONTROLLER_EXECUTOR_NUM_THREADS = "controller.executor.numThreads";
  public static final String CONTROLLER_EXECUTOR_REBALANCE_NUM_THREADS = "controller.executor.rebalance.numThreads";
  public static final String CONTROLLER_WORKLOAD_PROPAGATION_REQUESTS_PER_SECOND =
      "controller.workload.propagation.requestsPerSecond";
  public static final String CONTROLLER_WORKLOAD_EXECUTOR_THREADS = "controller.workload.executor.threads";
  public static final String CONTROLLER_WORKLOAD_EXECUTOR_QUEUE_SIZE = "controller.workload.executor.queueSize";
  public static final String CONTROLLER_WORKLOAD_HTTP_EXECUTOR_THREADS = "controller.workload.http.executor.threads";
  public static final String CONTROLLER_WORKLOAD_HTTP_EXECUTOR_QUEUE_SIZE =
      "controller.workload.http.executor.queueSize";
  public static final String CONTROLLER_WORKLOAD_PROPAGATION_TIMEOUT_SECONDS =
      "controller.workload.propagation.timeoutSeconds";
  public static final String CONTROLLER_ENABLE_BROKER_CHANGE_PROPAGATION = "controller.enable.table.change.propagation";
  public static final String CONTROLLER_ENABLE_INSTANCE_CHANGE_PROPAGATION =
      "controller.enable.instance.change.propagation";
  public static final String DELETED_SEGMENTS_RETENTION_IN_DAYS = "controller.deleted.segments.retentionInDays";
  // When enabled, a segment's metadata sidecar (<segment>.metadata.tar.gz) is kept under
  // Deleted_Segments_Metadata/<table>/ when the segment is deleted with retention > 0; otherwise (or when disabled) it
  // is deleted with the segment.
  public static final String DELETED_SEGMENTS_PRESERVE_METADATA = "controller.deleted.segments.preserveMetadata";
  public static final String TABLE_MIN_REPLICAS = "table.minReplicas";
  public static final String JERSEY_ADMIN_API_PORT = "jersey.admin.api.port";
  public static final String JERSEY_ADMIN_IS_PRIMARY = "jersey.admin.isprimary";
  /// Compatibility-only opt-in for local sources passed to `/ingestFromURI`. Enabling this allows callers with
  /// access to the endpoint to read files visible to the controller process. Keep disabled unless callers and source
  /// paths are fully trusted.
  public static final String INGEST_FROM_URI_ALLOW_LOCAL_FILE_SYSTEM =
      "controller.ingestFromURI.allowLocalFileSystem";
  public static final String ACCESS_CONTROL_FACTORY_CLASS = "controller.admin.access.control.factory.class";
  public static final String ACCESS_CONTROL_USERNAME = "access.control.init.username";
  public static final String ACCESS_CONTROL_PASSWORD = "access.control.init.password";
  public static final String LINEAGE_MANAGER_CLASS = "controller.lineage.manager.class";
  public static final String REBALANCE_PRE_CHECKER_CLASS = "controller.rebalance.pre.checker.class";
  // Amount of the time the segment can take from the beginning of upload to the end of upload. Used when parallel push
  // protection is enabled. If the upload does not finish within the timeout, next upload can override the previous one.
  public static final String SEGMENT_UPLOAD_TIMEOUT_IN_MILLIS = "controller.segment.upload.timeoutInMillis";
  /// Comma-separated trusted source directories for segment uploads. Use rawTableName=directoryURI to scope a
  /// directory to one table, or directoryURI for a staging area shared by all authorized uploaders.
  /// Match the stored raw table name exactly, including case, even when table lookup is case-insensitive.
  /// Percent-encode commas in directory URI paths as %2C.
  /// Trust each configured HTTP(S) origin and its resolved private addresses. The origin receives any configured
  /// segment fetcher credentials, so use a dedicated staging origin and credentials scoped to that origin.
  public static final String SEGMENT_UPLOAD_ALLOWED_SOURCES = "controller.segment.upload.allowedSources";
  /// Maximum bytes for both the expanded metadata TAR (including framing) and the total extracted file size of
  /// each batch segment upload. Defaults to 512 MiB. Larger batches return HTTP 413 and must be submitted as smaller
  /// jobs or use a higher controller limit.
  public static final String BATCH_SEGMENT_METADATA_MAX_EXPANDED_BYTES =
      "controller.segment.upload.batch.metadata.max.expanded.bytes";
  /// Maximum number of files and directories in each batch upload metadata TAR. Defaults to 100,000.
  public static final String BATCH_SEGMENT_METADATA_MAX_ENTRIES =
      "controller.segment.upload.batch.metadata.max.entries";
  /// Maximum bytes for both the expanded TAR (including framing) and the total extracted file size of a single
  /// metadata archive, including reingest and per-segment metadata within a batch. Defaults to 512 MiB.
  public static final String SEGMENT_UPLOAD_METADATA_MAX_EXPANDED_BYTES =
      "controller.segment.upload.metadata.max.expanded.bytes";
  /// Maximum number of files and directories in each single segment metadata TAR. Defaults to 100,000.
  public static final String SEGMENT_UPLOAD_METADATA_MAX_ENTRIES = "controller.segment.upload.metadata.max.entries";
  /// Maximum bytes for both the expanded TAR (including framing) and the total extracted file size of a full
  /// segment archive in SEGMENT or URI mode. Defaults to 16 GiB. Increase it if valid uploads return HTTP 413.
  public static final String SEGMENT_UPLOAD_ARCHIVE_MAX_EXPANDED_BYTES =
      "controller.segment.upload.archive.max.expanded.bytes";
  /// Maximum number of files and directories in each full segment TAR. Defaults to 100,000.
  public static final String SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRIES = "controller.segment.upload.archive.max.entries";
  /// Positive maximum number of path components in a segment upload archive entry.
  public static final String SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_DEPTH =
      "controller.segment.upload.archive.max.path.depth";
  /// Positive maximum number of characters in a segment upload archive entry name.
  public static final String SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRY_NAME_LENGTH =
      "controller.segment.upload.archive.max.entry.name.length";
  /// Positive path-work budget shared by all archive extractions in a single segment upload request.
  public static final String SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_WORK =
      "controller.segment.upload.archive.max.path.work";
  /// If true, the controller may reject single-segment uploads with HTTP 403 when segment data end is past the table
  /// data retention window (see {@link org.apache.pinot.controller.api.upload.SegmentValidationUtils}).
  ///
  /// This also applies to minion task uploads that push through `POST /segments`: always for Purge, UpsertCompaction
  /// and RefreshSegment, and for RealtimeToOffline, MergeRollup and UpsertCompactMerge unless `batchSegmentUpload` is
  /// on.
  /// A rejected RealtimeToOffline upload does not advance its watermark, so the task retries the same window until the
  /// source segments age out (indefinitely with the hybrid retention strategy, since the time boundary cannot advance).
  /// Review task schedules and buffer periods against table retention before enabling.
  public static final String SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION =
      "controller.segment.upload.reject.out.of.retention";
  public static final String REALTIME_SEGMENT_METADATA_COMMIT_NUMLOCKS =
      "controller.realtime.segment.metadata.commit.numLocks";
  public static final String ENABLE_STORAGE_QUOTA_CHECK = "controller.enable.storage.quota.check";
  public static final String REBALANCE_DISK_UTILIZATION_THRESHOLD = "controller.rebalance.disk.utilization.threshold";
  public static final String DISK_UTILIZATION_THRESHOLD = "controller.disk.utilization.threshold"; // 0 < threshold < 1
  public static final String DISK_UTILIZATION_CHECK_TIMEOUT_MS = "controller.disk.utilization.check.timeoutMs";
  public static final String DISK_UTILIZATION_PATH = "controller.disk.utilization.path";
  public static final String ENABLE_RESOURCE_UTILIZATION_CHECK = "controller.enable.resource.utilization.check";
  // Explicitly enables all resource utilization checkers
  public static final String ENABLE_ALL_RESOURCE_UTILIZATION_CHECKERS =
      "controller.enable.all.resource.utilization.checkers";
  // If controller.enable.all.resource.utilization.checkers = false, each individual utilization checker can be enabled.
  // When a new resource utilization checker is added, a new config must be added to have the option to specifically
  // enable/disable it.
  public static final String ENABLE_DISK_UTILIZATION_CHECKER =
      "controller.enable.disk.utilization.checker";
  public static final String RESOURCE_UTILIZATION_CHECKER_INITIAL_DELAY =
      "controller.resource.utilization.checker.initial.delay";
  public static final String RESOURCE_UTILIZATION_CHECKER_FREQUENCY =
      "controller.resource.utilization.checker.frequency";
  // Wait for the resource utilization checker to collect resource usage during controller startup, before marking
  // the controller as ready. When enabled, controller.resource.utilization.checker.initial.delay is set to 0.
  public static final String RESOURCE_UTILIZATION_CHECKER_COLLECT_USAGE_AT_STARTUP =
      "controller.resource.utilization.checker.collect.usage.at.startup";
  public static final String ENABLE_HYBRID_TABLE_RETENTION_STRATEGY =
      "controller.enable.hybrid.table.retention.strategy";
  // When true (default), segment deletion refuses to remove segments that participate in a live segment lineage
  // entry (IN_PROGRESS, or COMPLETED.segmentsFrom).
  public static final String LINEAGE_EXCLUSIVE_DELETE_ENABLED = "controller.lineage.exclusive.delete.enabled";
  public static final String DIM_TABLE_MAX_SIZE = "controller.dimTable.maxSize";

  // Defines the kind of storage and the underlying PinotFS implementation
  public static final String PINOT_FS_FACTORY_CLASS_LOCAL = "controller.storage.factory.class.file";

  public static final int DEFAULT_SERVER_ADMIN_REQUEST_TIMEOUT_SECONDS = 30;
  public static final int DEFAULT_MINION_ADMIN_REQUEST_TIMEOUT_SECONDS = 30;
  public static final int DEFAULT_SEGMENT_METADATA_DEFAULT_ENTRY_LIMIT = 50_000;
  public static final int DEFAULT_SEGMENT_METADATA_MAX_ENTRY_LIMIT = 100_000;
  public static final int DEFAULT_DELETED_SEGMENTS_RETENTION_IN_DAYS = 7;
  public static final boolean DEFAULT_DELETED_SEGMENTS_PRESERVE_METADATA = false;
  public static final int DEFAULT_TABLE_MIN_REPLICAS = 1;
  public static final int DEFAULT_JERSEY_ADMIN_PORT = 21000;
  public static final boolean DEFAULT_INGEST_FROM_URI_ALLOW_LOCAL_FILE_SYSTEM = false;
  public static final String DEFAULT_ACCESS_CONTROL_FACTORY_CLASS =
      "org.apache.pinot.controller.api.access.AllowAllAccessFactory";
  public static final String DEFAULT_ACCESS_CONTROL_USERNAME = "admin";
  public static final String DEFAULT_LINEAGE_MANAGER =
      "org.apache.pinot.controller.helix.core.lineage.DefaultLineageManager";
  public static final String DEFAULT_REBALANCE_PRE_CHECKER =
      "org.apache.pinot.controller.helix.core.rebalance.DefaultRebalancePreChecker";
  public static final long DEFAULT_SEGMENT_UPLOAD_TIMEOUT_IN_MILLIS = 600_000L; // 10 minutes
  public static final long DEFAULT_BATCH_SEGMENT_METADATA_MAX_EXPANDED_BYTES = 512L * 1024 * 1024;
  public static final int DEFAULT_BATCH_SEGMENT_METADATA_MAX_ENTRIES = 100_000;
  public static final long DEFAULT_SEGMENT_UPLOAD_METADATA_MAX_EXPANDED_BYTES = 512L * 1024 * 1024;
  public static final int DEFAULT_SEGMENT_UPLOAD_METADATA_MAX_ENTRIES = 100_000;
  public static final long DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_EXPANDED_BYTES = 16L * 1024 * 1024 * 1024;
  public static final int DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRIES = 100_000;
  public static final int DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_DEPTH = 32;
  public static final int DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRY_NAME_LENGTH = 4_096;
  public static final long DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_WORK = 64L * 1024 * 1024;
  /// Default for {@link #SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION}: disabled until explicitly enabled.
  public static final boolean DEFAULT_SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION = false;
  public static final int DEFAULT_MIN_NUM_CHARS_IN_IS_TO_TURN_ON_COMPRESSION = -1;
  public static final int DEFAULT_REALTIME_SEGMENT_METADATA_COMMIT_NUMLOCKS = 64;
  public static final boolean DEFAULT_ENABLE_STORAGE_QUOTA_CHECK = true;
  public static final double DEFAULT_REBALANCE_DISK_UTILIZATION_THRESHOLD = 0.9;
  public static final double DEFAULT_DISK_UTILIZATION_THRESHOLD = 0.95;
  public static final int DEFAULT_DISK_UTILIZATION_CHECK_TIMEOUT_MS = 30_000;
  public static final String DEFAULT_DISK_UTILIZATION_PATH = "/home/pinot/data";
  public static final boolean DEFAULT_ENABLE_RESOURCE_UTILIZATION_CHECK = false;
  // Include all resource utilization checkers by default
  public static final boolean DEFAULT_ENABLE_ALL_RESOURCE_UTILIZATION_CHECKERS = true;
  public static final boolean DEFAULT_ENABLE_DISK_UTILIZATION_CHECKER = false;
  public static final long DEFAULT_RESOURCE_UTILIZATION_CHECKER_INITIAL_DELAY = 300L; // 5 minutes
  public static final long DEFAULT_RESOURCE_UTILIZATION_CHECKER_FREQUENCY = 300L; // 5 minutes
  public static final boolean DEFAULT_RESOURCE_UTILIZATION_CHECKER_COLLECT_USAGE_AT_STARTUP = false;
  public static final boolean DEFAULT_ENABLE_HYBRID_TABLE_RETENTION_STRATEGY = false;
  public static final boolean DEFAULT_LINEAGE_EXCLUSIVE_DELETE_ENABLED = true;
  public static final String DEFAULT_CONTROLLER_MODE = ControllerMode.DUAL.name();
  public static final String DEFAULT_LEAD_CONTROLLER_RESOURCE_REBALANCE_STRATEGY =
      AutoRebalanceStrategy.class.getName();
  public static final int DEFAULT_LEAD_CONTROLLER_RESOURCE_REBALANCE_DELAY_MS = 300_000; // 5 minutes
  public static final String DEFAULT_DIM_TABLE_MAX_SIZE = "200M";
  public static final int UNSPECIFIED_THREAD_POOL = -1;

  public static final String DEFAULT_PINOT_FS_FACTORY_CLASS_LOCAL = LocalPinotFS.class.getName();

  public static final String DISABLE_GROOVY = CommonConstants.Groovy.DISABLE_INGESTION_GROOVY;
  public static final boolean DEFAULT_DISABLE_GROOVY = CommonConstants.Groovy.DEFAULT_DISABLE_INGESTION_GROOVY;

  public static final String ENFORCE_POOL_BASED_ASSIGNMENT_KEY = "enforce.pool.based.assignment";
  public static final boolean DEFAULT_ENFORCE_POOL_BASED_ASSIGNMENT = false;

  public static final String EXIT_ON_TABLE_CONFIG_CHECK_FAILURE = "controller.startup.exitOnTableConfigCheckFailure";
  public static final boolean DEFAULT_EXIT_ON_TABLE_CONFIG_CHECK_FAILURE = true;
  public static final String EXIT_ON_SCHEMA_CHECK_FAILURE = "controller.startup.exitOnSchemaCheckFailure";
  public static final boolean DEFAULT_EXIT_ON_SCHEMA_CHECK_FAILURE = true;
  public static final String DEFAULT_PAGE_CACHE_WARMUP_QUERIES_DATA_DIR = "/home/pinot/data/pageCacheWarmupQueries";
  public static final String CONFIG_OF_PAGE_CACHE_WARMUP_DURATION_MS = "controller.page.cache.warmup.duration.ms";
  public static final long DEFAULT_PAGE_CACHE_WARMUP_DURATION_MS = 180_000L;

  public static final String CONFIG_OF_MAX_TABLE_REBALANCE_JOBS_IN_ZK = "controller.table.rebalance.maxJobsInZK";
  public static final String CONFIG_OF_MAX_TENANT_REBALANCE_JOBS_IN_ZK = "controller.tenant.rebalance.maxJobsInZK";
  public static final String CONFIG_OF_MAX_RELOAD_SEGMENT_JOBS_IN_ZK = "controller.reload.segment.maxJobsInZK";
  public static final String CONFIG_OF_MAX_FORCE_COMMIT_JOBS_IN_ZK = "controller.force.commit.maxJobsInZK";
  public static final String CONFIG_OF_PAGE_CACHE_WARMUP_QUERIES_DATA_DIR =
      "controller.page.cache.warmup.queries.dataDir";

  // Knobs governing how long endReplaceSegments blocks while waiting for the new segments to become
  // ONLINE in the ExternalView (IdealState -> ExternalView convergence). The per-attempt wait is
  // retried up to the configured number of attempts, so the worst-case block is
  // maxWaitMs * maxRetryAttempts. Defaults preserve the historical hard-coded values.
  public static final String CONFIG_OF_SEGMENT_REPLACE_EXTERNAL_VIEW_MAX_WAIT_MS =
      "controller.segment.replace.externalViewMaxWaitMs";
  public static final String CONFIG_OF_SEGMENT_REPLACE_EXTERNAL_VIEW_CHECK_INTERVAL_MS =
      "controller.segment.replace.externalViewCheckIntervalMs";
  public static final String CONFIG_OF_SEGMENT_REPLACE_MAX_RETRY_ATTEMPTS =
      "controller.segment.replace.maxRetryAttempts";
  public static final int DEFAULT_SEGMENT_REPLACE_MAX_RETRY_ATTEMPTS = 5;

  private final Map<String, String> _invalidConfigs = new ConcurrentHashMap<>();
  private volatile Boolean _clusterIngestionGroovyDisabled;

  public ControllerConf() {
    super(new HashMap<>());
  }

  public ControllerConf(Map<String, Object> baseProperties) {
    super(baseProperties);
  }

  public ControllerConf(Configuration baseConfiguration) {
    super(baseConfiguration);
  }

  public void setLocalTempDir(String localTempDir) {
    setProperty(LOCAL_TEMP_DIR, localTempDir);
  }

  public String getLocalTempDir() {
    return getProperty(LOCAL_TEMP_DIR);
  }

  public void setPinotFSFactoryClasses(Configuration pinotFSFactoryClasses) {
    setProperty(PINOT_FS_FACTORY_CLASS_LOCAL, DEFAULT_PINOT_FS_FACTORY_CLASS_LOCAL);

    if (pinotFSFactoryClasses != null) {
      pinotFSFactoryClasses.getKeys().forEachRemaining(key -> setProperty(key, pinotFSFactoryClasses.getProperty(key)));
    }
  }

  public void setQueryConsolePath(String path) {
    setProperty(CONSOLE_WEBAPP_ROOT_PATH, path);
  }

  public String getQueryConsoleWebappPath() {
    return Optional.ofNullable(getProperty(CONSOLE_WEBAPP_ROOT_PATH))

        .orElseGet(() -> ControllerConf.class.getClassLoader().getResource("webapp").toExternalForm());
  }

  public void setJerseyAdminPrimary(String jerseyAdminPrimary) {
    setProperty(JERSEY_ADMIN_IS_PRIMARY, jerseyAdminPrimary);
  }

  public void setHelixClusterName(String clusterName) {
    setProperty(CommonConstants.Helix.CONFIG_OF_CLUSTER_NAME, clusterName);
  }

  public void setControllerHost(String host) {
    setProperty(CONTROLLER_HOST, host);
  }

  public void setControllerVipHost(String vipHost) {
    setProperty(CONTROLLER_VIP_HOST, vipHost);
  }

  public void setControllerVipPort(String vipPort) {
    setProperty(CONTROLLER_VIP_PORT, vipPort);
  }

  public void setControllerVipProtocol(String vipProtocol) {
    setProperty(CONTROLLER_VIP_PROTOCOL, vipProtocol);
  }

  public void setControllerBrokerProtocol(String protocol) {
    setProperty(CONTROLLER_BROKER_PROTOCOL, protocol);
  }

  public void setControllerPort(String port) {
    setProperty(CONTROLLER_PORT, port);
  }

  public void setDataDir(String dataDir) {
    setProperty(DATA_DIR, StringUtils.removeEnd(dataDir, "/"));
  }

  public void setRealtimeSegmentCommitTimeoutSeconds(int timeoutSec) {
    setProperty(SEGMENT_COMMIT_TIMEOUT_SECONDS, Integer.toString(timeoutSec));
  }

  public void setControllerExecutorNumThreads(int numThreads) {
    setProperty(CONTROLLER_EXECUTOR_NUM_THREADS, Integer.toString(numThreads));
  }

  public void setControllerExecutorRebalanceNumThreads(int numThreads) {
    setProperty(CONTROLLER_EXECUTOR_REBALANCE_NUM_THREADS, Integer.toString(numThreads));
  }

  public void setUpdateSegmentStateModel(String updateStateModel) {
    setProperty(UPDATE_SEGMENT_STATE_MODEL, updateStateModel);
  }

  public void setMinISSizeForCompression(int minSize) {
    setProperty(MIN_NUM_CHARS_IN_IS_TO_TURN_ON_COMPRESSION, minSize);
  }

  public void setZkStr(String zkStr) {
    setProperty(CommonConstants.Helix.CONFIG_OF_ZOOKEEPER_SERVER, zkStr);
  }

  public void setDimTableMaxSize(String size) {
    setProperty(DIM_TABLE_MAX_SIZE, size);
  }

  public String getDimTableMaxSize() {
    return getProperty(DIM_TABLE_MAX_SIZE, DEFAULT_DIM_TABLE_MAX_SIZE);
  }

  // A boolean to decide whether Jersey API should be the primary one. For now, we set this to be false,
  // but we turn it on to true when we are sure that jersey api has no backward compatibility problems.
  public boolean isJerseyAdminPrimary() {
    return getProperty(JERSEY_ADMIN_IS_PRIMARY, true);
  }

  public String getHelixClusterName() {
    return containsKey(CommonConstants.Helix.CONFIG_OF_CLUSTER_NAME) ? getProperty(
        CommonConstants.Helix.CONFIG_OF_CLUSTER_NAME) : getProperty(HELIX_CLUSTER_NAME);
  }

  public String getControllerHost() {
    return getProperty(CONTROLLER_HOST);
  }

  public String getControllerPort() {
    return getProperty(CONTROLLER_PORT);
  }

  public String getInstanceId() {
    return getProperty(CONFIG_OF_INSTANCE_ID);
  }

  public List<String> getControllerAccessProtocols() {
    return getCommaSeparatedList(CONTROLLER_ACCESS_PROTOCOLS,
        getControllerPort() == null ? List.of("http") : List.of());
  }

  public String getControllerAccessProtocolProperty(String protocol, String property) {
    return getProperty(CONTROLLER_ACCESS_PROTOCOLS + "." + protocol + "." + property);
  }

  public String getControllerAccessProtocolProperty(String protocol, String property, String defaultValue) {
    return getProperty(CONTROLLER_ACCESS_PROTOCOLS + "." + protocol + "." + property, defaultValue);
  }

  public boolean getControllerAccessProtocolProperty(String protocol, String property, boolean defaultValue) {
    return getProperty(CONTROLLER_ACCESS_PROTOCOLS + "." + protocol + "." + property, defaultValue);
  }

  public String getDataDir() {
    return getProperty(DATA_DIR);
  }

  public int getSegmentCommitTimeoutSeconds() {
    return getProperty(SEGMENT_COMMIT_TIMEOUT_SECONDS,
        SegmentCompletionProtocol.getDefaultMaxSegmentCommitTimeSeconds());
  }

  public int getControllerExecutorNumThreads() {
    return getProperty(CONTROLLER_EXECUTOR_NUM_THREADS, UNSPECIFIED_THREAD_POOL);
  }

  public int getControllerExecutorRebalanceNumThreads() {
    return getProperty(CONTROLLER_EXECUTOR_REBALANCE_NUM_THREADS, UNSPECIFIED_THREAD_POOL);
  }

  /// Rate limit the number of http request object created by controller.
  /// During load testing we saw a higher value (> 20K) can lead to memory pressure on controller.
  public double getControllerWorkloadPropagationRequestsPerSecond() {
    return getProperty(CONTROLLER_WORKLOAD_PROPAGATION_REQUESTS_PER_SECOND, 1000.0);
  }

  /// Number of threads to used when sending/response for HTTP requests to servers/brokers.
  public int getControllerWorkloadExecutorThreads() {
    // We did benchmarking and found that having 5 threads helps us support about 50 requests per second with latency
    // of about 500ms and CPU utilization of 1% on a 40 core machine and memory consumption of about 100MB.
    return getProperty(CONTROLLER_WORKLOAD_EXECUTOR_THREADS, 5);
  }

  /// Size of the bounded queue for workload propagation tasks.
  public int getControllerWorkloadExecutorQueueSize() {
    // We did benchmarking and found that each workload request queuing takes about 100K of memory.
    // So with default of 10,000 queue size we are using about 1GB of memory for queuing in worst case.
    return getProperty(CONTROLLER_WORKLOAD_EXECUTOR_QUEUE_SIZE, 10000);
  }

  /// Number of threads for HTTP callback processing.
  public int getControllerWorkloadHttpExecutorThreads() {
    return getProperty(CONTROLLER_WORKLOAD_HTTP_EXECUTOR_THREADS, 5);
  }

  /// Size of the bounded queue for HTTP callback tasks.
  public int getControllerWorkloadHttpExecutorQueueSize() {
    // We did benchmarking and found that each HTTP callback queuing takes about 10K of memory.
    // So with default of 10,000 queue size we are using about 100MB of memory for queuing in worst case.
    return getProperty(CONTROLLER_WORKLOAD_HTTP_EXECUTOR_QUEUE_SIZE, 10000);
  }

  /// Timeout in seconds for workload propagation and cost computation operations.
  public long getControllerWorkloadPropagationTimeoutSeconds() {
    return getProperty(CONTROLLER_WORKLOAD_PROPAGATION_TIMEOUT_SECONDS, 120L);
  }

  public boolean enableInstanceChangePropagation() {
    return getProperty(CONTROLLER_ENABLE_INSTANCE_CHANGE_PROPAGATION, false);
  }

  public boolean enableBrokerChangePropagation() {
    return getProperty(CONTROLLER_ENABLE_BROKER_CHANGE_PROPAGATION, false);
  }

  public boolean isUpdateSegmentStateModel() {
    return getProperty(UPDATE_SEGMENT_STATE_MODEL, false);
  }

  public boolean isContinueWithoutDeepStore() {
    return getProperty(CONTINUE_WITHOUT_DEEP_STORE, false);
  }

  public String generateVipUrl() {
    return getControllerVipProtocol() + "://" + getControllerVipHost() + ":" + getControllerVipPort();
  }

  public String generateVipUrl(String host, String port) {
    return getControllerVipProtocol() + "://" + host + ":" + port;
  }

  public String getZkStr() {
    String zkAddress = containsKey(CommonConstants.Helix.CONFIG_OF_ZOOKEEPER_SERVER) ? getProperty(
        CommonConstants.Helix.CONFIG_OF_ZOOKEEPER_SERVER) : getProperty(ZK_STR);
    Preconditions.checkState(zkAddress != null,
        "ZK address is not configured. Please configure it using the config: 'pinot.zk.server'");
    return zkAddress;
  }

  @Override
  public String toString() {
    return super.toString();
  }

  public String getControllerVipHost() {
    return Optional.ofNullable(getProperty(CONTROLLER_VIP_HOST))

        .filter(controllerVipHost -> !controllerVipHost.isEmpty())

        .orElseGet(() -> getProperty(CONTROLLER_HOST));
  }

  public String getControllerVipPort() {
    return Optional.ofNullable(getProperty(CONTROLLER_VIP_PORT))

        .filter(controllerVipPort -> !controllerVipPort.isEmpty())

        .orElseGet(() -> getControllerAccessProtocols().stream()

            .filter(protocol -> getControllerAccessProtocolProperty(protocol, "vip", false))

            .map(protocol -> Optional.ofNullable(getControllerAccessProtocolProperty(protocol, "port")))

            .filter(Optional::isPresent)

            .map(Optional::get)

            .findFirst()

            // No protocol defines a port as VIP. Fallback on legacy controller.port property.
            .orElseGet(this::getControllerPort));
  }

  public String getControllerVipProtocol() {
    return getSupportedProtocol(CONTROLLER_VIP_PROTOCOL);
  }

  public String getControllerBrokerProtocol() {
    return getSupportedProtocol(CONTROLLER_BROKER_PROTOCOL);
  }

  public int getRetentionControllerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.RETENTION_MANAGER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_RETENTION_MANAGER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.RETENTION_MANAGER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_RETENTION_MANAGER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getRetentionControllerCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.RETENTION_MANAGER_CRON_EXPRESSION);
  }

  public void setRetentionControllerFrequencyInSeconds(int retentionFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.RETENTION_MANAGER_FREQUENCY_PERIOD,
        Long.toString(retentionFrequencyInSeconds) + "s");
  }

  public void setRetentionControllerCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.RETENTION_MANAGER_CRON_EXPRESSION, cronExpression);
  }

  /// Returns the offline segment interval checker frequency in seconds.
  /// Reads `controller.offline.segment.interval.checker.frequencyPeriod` as a period string (e.g. "24h"),
  /// falling back to `DEFAULT_OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD` if absent or invalid.
  ///
  /// @return the configured frequency in seconds
  public int getOfflineSegmentIntervalCheckerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf
        .OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public void setOfflineSegmentIntervalCheckerFrequencyInSeconds(int validationFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_INTERVAL_CHECKER_FREQUENCY_PERIOD,
        Long.toString(validationFrequencyInSeconds) + "s");
  }

  /// Returns the realtime segment validation frequency in seconds.
  /// Reads `controller.realtime.segment.validation.frequencyPeriod` as a period string (e.g. "1h"),
  /// falling back to `DEFAULT_REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD` if absent or invalid.
  ///
  /// @return the configured frequency in seconds
  public int getRealtimeSegmentValidationFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getRealtimeSegmentValidationCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_CRON_EXPRESSION);
  }

  public void setRealtimeSegmentValidationFrequencyInSeconds(int validationFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_FREQUENCY_PERIOD,
        Long.toString(validationFrequencyInSeconds) + "s");
  }

  public void setRealtimeSegmentValidationCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_CRON_EXPRESSION, cronExpression);
  }

  public boolean isRealtimeOffsetAutoResetBackfillEnabled() {
    return getProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_ENABLED, false);
  }

  public int getRealtimeOffsetAutoResetBackfillFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf
        .REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getRealtimeOffsetAutoResetBackfillCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_CRON_EXPRESSION);
  }

  public void setRealtimeOffsetAutoResetBackfillFrequencyInSeconds(int offsetAutoResetBackfillFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_FREQUENCY_PERIOD,
        Integer.toString(offsetAutoResetBackfillFrequencyInSeconds) + "s");
  }

  public void setRealtimeOffsetAutoResetBackfillCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_CRON_EXPRESSION, cronExpression);
  }

  /// Returns the broker resource validation frequency in seconds.
  /// Reads `controller.broker.resource.validation.frequencyPeriod` as a period string (e.g. "1h"),
  /// falling back to `DEFAULT_BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD` if absent or invalid.
  ///
  /// @return the configured frequency in seconds
  public int getBrokerResourceValidationFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getBrokerResourceValidationCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_CRON_EXPRESSION);
  }

  public void setBrokerResourceValidationFrequencyInSeconds(int validationFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_FREQUENCY_PERIOD,
        Long.toString(validationFrequencyInSeconds) + "s");
  }

  public void setBrokerResourceValidationCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_CRON_EXPRESSION, cronExpression);
  }

  public long getBrokerResourceValidationInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.BROKER_RESOURCE_VALIDATION_INITIAL_DELAY_IN_SECONDS,
        getPeriodicTaskInitialDelayInSeconds());
  }

  public int getStatusCheckerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_STATUS_CHECKER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.STATUS_CHECKER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_STATUS_CHECKER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getStatusCheckerCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_CRON_EXPRESSION);
  }

  public void setStatusCheckerFrequencyInSeconds(int statusCheckerFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_FREQUENCY_PERIOD,
        Long.toString(statusCheckerFrequencyInSeconds) + "s");
  }

  public void setStatusCheckerCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_CRON_EXPRESSION, cronExpression);
  }

  public int getRebalanceCheckerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.REBALANCE_CHECKER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_REBALANCE_CHECKER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.REBALANCE_CHECKER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_REBALANCE_CHECKER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getRebalanceCheckerCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.REBALANCE_CHECKER_CRON_EXPRESSION);
  }

  public long getRebalanceCheckerInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.REBALANCE_CHECKER_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public int getTenantRebalanceCheckerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_TENANT_REBALANCE_CHECKER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getTenantRebalanceCheckerCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.TENANT_REBALANCE_CHECKER_CRON_EXPRESSION);
  }

  public long getTenantRebalanceCheckerInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.TENANT_REBALANCE_CHECKER_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public int getRealtimeConsumerMonitorRunFrequency() {
    String period = getProperty(ControllerPeriodicTasksConf.RT_CONSUMER_MONITOR_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_RT_CONSUMER_MONITOR_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.RT_CONSUMER_MONITOR_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_RT_CONSUMER_MONITOR_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getRealtimeConsumerMonitorCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.RT_CONSUMER_MONITOR_CRON_EXPRESSION);
  }

  public long getRealtimeConsumerMonitorInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.RT_CONSUMER_MONITOR_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public int getTaskMetricsEmitterFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.TASK_METRICS_EMITTER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_TASK_METRICS_EMITTER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.TASK_METRICS_EMITTER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_TASK_METRICS_EMITTER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getTaskMetricsEmitterCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.TASK_METRICS_EMITTER_CRON_EXPRESSION);
  }

  public void setTaskMetricsEmitterFrequencyInSeconds(int taskMetricsEmitterFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.TASK_METRICS_EMITTER_FREQUENCY_PERIOD,
        Long.toString(taskMetricsEmitterFrequencyInSeconds) + "s");
  }

  public void setTaskMetricsEmitterCronExpression(String taskMetricsEmitterCronExpression) {
    setProperty(ControllerPeriodicTasksConf.TASK_METRICS_EMITTER_CRON_EXPRESSION, taskMetricsEmitterCronExpression);
  }

  public int getStatusCheckerWaitForPushTimeInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_WAIT_FOR_PUSH_TIME_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_STATUS_CONTROLLER_WAIT_FOR_PUSH_TIME_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.STATUS_CHECKER_WAIT_FOR_PUSH_TIME_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_STATUS_CONTROLLER_WAIT_FOR_PUSH_TIME_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public void setStatusCheckerWaitForPushTimeInSeconds(int statusCheckerWaitForPushTimeInSeconds) {
    setProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_WAIT_FOR_PUSH_TIME_PERIOD,
        Long.toString(statusCheckerWaitForPushTimeInSeconds) + "s");
  }

  /// Returns the segment relocator frequency in seconds.
  /// Reads `controller.segment.relocator.frequencyPeriod` as a period string (e.g. "1h"),
  /// falling back to `DEFAULT_SEGMENT_RELOCATOR_FREQUENCY_PERIOD` if absent or invalid.
  public int getSegmentRelocatorFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_SEGMENT_RELOCATOR_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_SEGMENT_RELOCATOR_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getSegmentRelocatorCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_CRON_EXPRESSION);
  }

  public void setSegmentRelocatorFrequencyInSeconds(int segmentRelocatorFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_FREQUENCY_PERIOD,
        Long.toString(segmentRelocatorFrequencyInSeconds) + "s");
  }

  public void setSegmentRelocatorCronExpression(String segmentRelocatorCronExpression) {
    setProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_CRON_EXPRESSION, segmentRelocatorCronExpression);
  }

  public boolean getSegmentRelocatorReassignInstances() {
    return Optional.ofNullable(getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_REASSIGN_INSTANCES))
        .map(Boolean::parseBoolean).orElse(false);
  }

  public boolean getSegmentRelocatorBootstrap() {
    return Optional.ofNullable(getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_BOOTSTRAP))
        .map(Boolean::parseBoolean).orElse(false);
  }

  public boolean getSegmentRelocatorDowntime() {
    return Optional.ofNullable(getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_DOWNTIME))
        .map(Boolean::parseBoolean).orElse(false);
  }

  public int getSegmentRelocatorMinAvailableReplicas() {
    return Optional.ofNullable(getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_MIN_AVAILABLE_REPLICAS))
        .map(Integer::parseInt).orElse(-1);
  }

  public boolean getSegmentRelocatorBestEfforts() {
    return Optional.ofNullable(getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_BEST_EFFORTS))
        .map(Boolean::parseBoolean).orElse(true);
  }

  public long getSegmentRelocatorExternalViewCheckIntervalInMs() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_EXTERNAL_VIEW_CHECK_INTERVAL_IN_MS,
        RebalanceConfig.DEFAULT_EXTERNAL_VIEW_CHECK_INTERVAL_IN_MS);
  }

  public long getSegmentRelocatorExternalViewStabilizationTimeoutInMs() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_EXTERNAL_VIEW_STABILIZATION_TIMEOUT_IN_MS,
        RebalanceConfig.DEFAULT_EXTERNAL_VIEW_STABILIZATION_TIMEOUT_IN_MS);
  }

  public boolean enableSegmentRelocatorLocalTierMigration() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_ENABLE_LOCAL_TIER_MIGRATION, false);
  }

  public boolean isSegmentRelocatorRebalanceTablesSequentially() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_REBALANCE_TABLES_SEQUENTIALLY, false);
  }

  public boolean isSegmentRelocatorIncludingConsuming() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_INCLUDE_CONSUMING, false);
  }

  public Enablement getSegmentRelocatorMinimizeDataMovement() {
    String value = getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_MINIMIZE_DATA_MOVEMENT,
        Enablement.ENABLE.name());
    try {
      return Enablement.valueOf(value.toUpperCase());
    } catch (IllegalArgumentException e) {
      return Enablement.ENABLE;
    }
  }

  public int getSegmentRelocatorBatchSizePerServer() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_BATCH_SIZE_PER_SERVER,
        RebalanceConfig.DISABLE_BATCH_SIZE_PER_SERVER);
  }

  public boolean tieredSegmentAssignmentEnabled() {
    return getProperty(CONTROLLER_ENABLE_TIERED_SEGMENT_ASSIGNMENT, false);
  }

  public void setTieredSegmentAssignmentEnabled(boolean enabled) {
    setProperty(CONTROLLER_ENABLE_TIERED_SEGMENT_ASSIGNMENT, enabled);
  }

  public boolean tenantIsolationEnabled() {
    return getProperty(CLUSTER_TENANT_ISOLATION_ENABLE, true);
  }

  public void setTenantIsolationEnabled(boolean isSingleTenant) {
    setProperty(CLUSTER_TENANT_ISOLATION_ENABLE, isSingleTenant);
  }

  public void setServerAdminRequestTimeoutSeconds(int timeoutSeconds) {
    setProperty(SERVER_ADMIN_REQUEST_TIMEOUT_SECONDS, timeoutSeconds);
  }

  public int getServerAdminRequestTimeoutSeconds() {
    return getProperty(SERVER_ADMIN_REQUEST_TIMEOUT_SECONDS, DEFAULT_SERVER_ADMIN_REQUEST_TIMEOUT_SECONDS);
  }

  public int getSegmentMetadataDefaultEntryLimit() {
    return getProperty(SEGMENT_METADATA_DEFAULT_ENTRY_LIMIT, DEFAULT_SEGMENT_METADATA_DEFAULT_ENTRY_LIMIT);
  }

  public int getSegmentMetadataMaxEntryLimit() {
    return getProperty(SEGMENT_METADATA_MAX_ENTRY_LIMIT, DEFAULT_SEGMENT_METADATA_MAX_ENTRY_LIMIT);
  }

  /// Checks `0 < default entry limit <= max entry limit` for the segments metadata API.
  public void validateSegmentMetadataEntryLimits() {
    int defaultLimit = getSegmentMetadataDefaultEntryLimit();
    int maxLimit = getSegmentMetadataMaxEntryLimit();
    Preconditions.checkState(defaultLimit > 0 && defaultLimit <= maxLimit,
        "Invalid segments metadata entry limits: %s (%s) must be positive and at most %s (%s)",
        SEGMENT_METADATA_DEFAULT_ENTRY_LIMIT, defaultLimit, SEGMENT_METADATA_MAX_ENTRY_LIMIT, maxLimit);
  }

  public void setMinionAdminRequestTimeoutSeconds(int timeoutSeconds) {
    setProperty(MINION_ADMIN_REQUEST_TIMEOUT_SECONDS, timeoutSeconds);
  }

  public int getMinionAdminRequestTimeoutSeconds() {
    return getProperty(MINION_ADMIN_REQUEST_TIMEOUT_SECONDS, DEFAULT_MINION_ADMIN_REQUEST_TIMEOUT_SECONDS);
  }

  public int getDeletedSegmentsRetentionInDays() {
    return getProperty(DELETED_SEGMENTS_RETENTION_IN_DAYS, DEFAULT_DELETED_SEGMENTS_RETENTION_IN_DAYS);
  }

  public void setDeletedSegmentsRetentionInDays(int retentionInDays) {
    setProperty(DELETED_SEGMENTS_RETENTION_IN_DAYS, retentionInDays);
  }

  public boolean isDeletedSegmentsPreserveMetadata() {
    return getProperty(DELETED_SEGMENTS_PRESERVE_METADATA, DEFAULT_DELETED_SEGMENTS_PRESERVE_METADATA);
  }

  public boolean isSkipLateCronSchedule() {
    return getProperty(ControllerPeriodicTasksConf.TASK_MANAGER_SKIP_LATE_CRON_SCHEDULE, false);
  }

  public int getMaxCronScheduleDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.TASK_MANAGER_MAX_CRON_SCHEDULE_DELAY_IN_SECONDS, 600);
  }

  public int getTaskManagerFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.TASK_MANAGER_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_TASK_MANAGER_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.TASK_MANAGER_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_TASK_MANAGER_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public void setTaskManagerFrequencyInSeconds(int frequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.TASK_MANAGER_FREQUENCY_PERIOD,
        Long.toString(frequencyInSeconds) + "s");
  }

  public int getStaleInstancesCleanupTaskFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getStaleInstancesCleanupTaskCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_CRON_EXPRESSION);
  }

  public void setStaleInstanceCleanupTaskFrequencyInSeconds(String frequencyPeriod) {
    setProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_FREQUENCY_PERIOD, frequencyPeriod);
  }

  public void setStaleInstancesCleanupTaskCronExpression(String cronExpression) {
    setProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_CRON_EXPRESSION, cronExpression);
  }

  public long getStaleInstanceCleanupTaskInitialDelaySeconds() {
    return getProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_INITIAL_DELAY_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public void setStaleInstanceCleanupTaskInitialDelaySeconds(long initialDelaySeconds) {
    setProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_INITIAL_DELAY_SECONDS, initialDelaySeconds);
  }

  public int getStaleInstancesCleanupTaskInstancesRetentionInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf
        .STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public void setStaleInstancesCleanupTaskInstancesRetentionPeriod(String retentionPeriod) {
    setProperty(ControllerPeriodicTasksConf.STALE_INSTANCES_CLEANUP_TASK_INSTANCES_RETENTION_PERIOD, retentionPeriod);
  }

  public int getConfigMigrationFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.CONFIG_MIGRATION_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_CONFIG_MIGRATION_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.CONFIG_MIGRATION_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_CONFIG_MIGRATION_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public long getConfigMigrationInitialDelaySeconds() {
    return getProperty(ControllerPeriodicTasksConf.CONFIG_MIGRATION_INITIAL_DELAY_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public String getConfigMigrationCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.CONFIG_MIGRATION_CRON_EXPRESSION);
  }

  public int getDefaultTableMinReplicas() {
    return getProperty(TABLE_MIN_REPLICAS, DEFAULT_TABLE_MIN_REPLICAS);
  }

  public void setTableMinReplicas(int minReplicas) {
    setProperty(TABLE_MIN_REPLICAS, minReplicas);
  }

  public String getJerseyAdminApiPort() {
    return getProperty(JERSEY_ADMIN_API_PORT, String.valueOf(DEFAULT_JERSEY_ADMIN_PORT));
  }

  public boolean isIngestFromUriLocalFileSystemAllowed() {
    return getProperty(INGEST_FROM_URI_ALLOW_LOCAL_FILE_SYSTEM, DEFAULT_INGEST_FROM_URI_ALLOW_LOCAL_FILE_SYSTEM);
  }

  public void setInitAccessControlUsername(String username) {
    setProperty(ACCESS_CONTROL_USERNAME, username);
  }

  public void setInitAccessControlPassword(String password) {
    setProperty(ACCESS_CONTROL_PASSWORD, password);
  }

  public String getInitAccessControlUsername() {
    return getProperty(ACCESS_CONTROL_USERNAME, DEFAULT_ACCESS_CONTROL_USERNAME);
  }

  public String getInitAccessControlPassword() {
    String password = getProperty(ACCESS_CONTROL_PASSWORD);
    Preconditions.checkState(StringUtils.isNotBlank(password),
        "Set %s to a nonblank password to initialize ZooKeeper access control", ACCESS_CONTROL_PASSWORD);
    return password;
  }

  public String getAccessControlFactoryClass() {
    return getProperty(ACCESS_CONTROL_FACTORY_CLASS, DEFAULT_ACCESS_CONTROL_FACTORY_CLASS);
  }

  public void setAccessControlFactoryClass(String accessControlFactoryClass) {
    setProperty(ACCESS_CONTROL_FACTORY_CLASS, accessControlFactoryClass);
  }

  public String getLineageManagerClass() {
    return getProperty(LINEAGE_MANAGER_CLASS, DEFAULT_LINEAGE_MANAGER);
  }

  public void setLineageManagerClass(String lineageModifierClass) {
    setProperty(LINEAGE_MANAGER_CLASS, lineageModifierClass);
  }

  public String getRebalancePreCheckerClass() {
    return getProperty(REBALANCE_PRE_CHECKER_CLASS, DEFAULT_REBALANCE_PRE_CHECKER);
  }

  public void setRebalancePreCheckerClass(String rebalancePreCheckerClass) {
    setProperty(REBALANCE_PRE_CHECKER_CLASS, rebalancePreCheckerClass);
  }

  public long getSegmentUploadTimeoutInMillis() {
    return getProperty(SEGMENT_UPLOAD_TIMEOUT_IN_MILLIS, DEFAULT_SEGMENT_UPLOAD_TIMEOUT_IN_MILLIS);
  }

  public long getBatchSegmentMetadataMaxExpandedBytes() {
    return getProperty(BATCH_SEGMENT_METADATA_MAX_EXPANDED_BYTES, DEFAULT_BATCH_SEGMENT_METADATA_MAX_EXPANDED_BYTES);
  }

  public int getBatchSegmentMetadataMaxEntries() {
    return getProperty(BATCH_SEGMENT_METADATA_MAX_ENTRIES, DEFAULT_BATCH_SEGMENT_METADATA_MAX_ENTRIES);
  }

  public long getSegmentUploadMetadataMaxExpandedBytes() {
    return getProperty(SEGMENT_UPLOAD_METADATA_MAX_EXPANDED_BYTES, DEFAULT_SEGMENT_UPLOAD_METADATA_MAX_EXPANDED_BYTES);
  }

  public int getSegmentUploadMetadataMaxEntries() {
    return getProperty(SEGMENT_UPLOAD_METADATA_MAX_ENTRIES, DEFAULT_SEGMENT_UPLOAD_METADATA_MAX_ENTRIES);
  }

  public long getSegmentUploadArchiveMaxExpandedBytes() {
    return getProperty(SEGMENT_UPLOAD_ARCHIVE_MAX_EXPANDED_BYTES, DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_EXPANDED_BYTES);
  }

  public int getSegmentUploadArchiveMaxEntries() {
    return getProperty(SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRIES, DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRIES);
  }

  public int getSegmentUploadArchiveMaxPathDepth() {
    return getProperty(SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_DEPTH, DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_DEPTH);
  }

  public int getSegmentUploadArchiveMaxEntryNameLength() {
    return getProperty(SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRY_NAME_LENGTH,
        DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRY_NAME_LENGTH);
  }

  public long getSegmentUploadArchiveMaxPathWork() {
    return getProperty(SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_WORK, DEFAULT_SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_WORK);
  }

  /// Validates all segment upload archive limits after applying controller configuration overrides.
  public void validateSegmentUploadArchiveLimits() {
    validateArchiveLimit(BATCH_SEGMENT_METADATA_MAX_EXPANDED_BYTES, this::getBatchSegmentMetadataMaxExpandedBytes);
    validateArchiveLimit(BATCH_SEGMENT_METADATA_MAX_ENTRIES, this::getBatchSegmentMetadataMaxEntries);
    validateArchiveLimit(SEGMENT_UPLOAD_METADATA_MAX_EXPANDED_BYTES, this::getSegmentUploadMetadataMaxExpandedBytes);
    validateArchiveLimit(SEGMENT_UPLOAD_METADATA_MAX_ENTRIES, this::getSegmentUploadMetadataMaxEntries);
    validateArchiveLimit(SEGMENT_UPLOAD_ARCHIVE_MAX_EXPANDED_BYTES, this::getSegmentUploadArchiveMaxExpandedBytes);
    validateArchiveLimit(SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRIES, this::getSegmentUploadArchiveMaxEntries);
    validateArchiveLimit(SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_DEPTH, this::getSegmentUploadArchiveMaxPathDepth);
    validateArchiveLimit(SEGMENT_UPLOAD_ARCHIVE_MAX_ENTRY_NAME_LENGTH, this::getSegmentUploadArchiveMaxEntryNameLength);
    validateArchiveLimit(SEGMENT_UPLOAD_ARCHIVE_MAX_PATH_WORK, this::getSegmentUploadArchiveMaxPathWork);
  }

  private static void validateArchiveLimit(String key, LongSupplier configuredLimit) {
    long limit;
    try {
      limit = configuredLimit.getAsLong();
    } catch (NumberFormatException | ConversionException e) {
      throw new IllegalStateException(key + " must be a positive integer", e);
    }
    Preconditions.checkState(limit > 0, "%s must be positive", key);
  }

  public int getMinNumCharsInISToTurnOnCompression() {
    return getProperty(MIN_NUM_CHARS_IN_IS_TO_TURN_ON_COMPRESSION, DEFAULT_MIN_NUM_CHARS_IN_IS_TO_TURN_ON_COMPRESSION);
  }

  public void setSegmentUploadTimeoutInMillis(long segmentUploadTimeoutInMillis) {
    setProperty(SEGMENT_UPLOAD_TIMEOUT_IN_MILLIS, segmentUploadTimeoutInMillis);
  }

  public List<String> getSegmentUploadAllowedSources(@Nullable String rawTableName) {
    return getSegmentUploadAllowedSources(rawTableName, false);
  }

  /// Returns every configured source prefix for startup validation, regardless of table scope.
  public List<String> getAllSegmentUploadAllowedSources() {
    return getSegmentUploadAllowedSources(null, true);
  }

  private List<String> getSegmentUploadAllowedSources(@Nullable String rawTableName, boolean includeAllTables) {
    List<String> allowed = new ArrayList<>();
    for (String entry : getCommaSeparatedList(SEGMENT_UPLOAD_ALLOWED_SOURCES, List.of())) {
      // An equals sign after the URI scheme is part of the URI, not a table selector.
      int selector = entry.indexOf('=');
      int scheme = entry.indexOf(':');
      if (selector < 0 || (scheme >= 0 && scheme < selector)) {
        allowed.add(entry);
      } else if (selector == 0) {
        throw new IllegalArgumentException("Empty table name in " + SEGMENT_UPLOAD_ALLOWED_SOURCES);
      } else if (includeAllTables || entry.substring(0, selector).equals(rawTableName)) {
        allowed.add(entry.substring(selector + 1));
      }
    }
    return allowed;
  }

  /// @return whether out-of-retention single-segment upload rejection is enabled
  public boolean isSegmentUploadRejectOutOfRetention() {
    return getProperty(SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION, DEFAULT_SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION);
  }

  /// @param rejectOutOfRetention value for {@link #SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION}
  public void setSegmentUploadRejectOutOfRetention(boolean rejectOutOfRetention) {
    setProperty(SEGMENT_UPLOAD_REJECT_OUT_OF_RETENTION, rejectOutOfRetention);
  }

  public int getRealtimeSegmentMetadataCommitNumLocks() {
    return getProperty(REALTIME_SEGMENT_METADATA_COMMIT_NUMLOCKS, DEFAULT_REALTIME_SEGMENT_METADATA_COMMIT_NUMLOCKS);
  }

  public void setRealtimeSegmentMetadataCommitNumLocks(int realtimeSegmentMetadataCommitNumLocks) {
    setProperty(REALTIME_SEGMENT_METADATA_COMMIT_NUMLOCKS, realtimeSegmentMetadataCommitNumLocks);
  }

  public boolean getEnableStorageQuotaCheck() {
    return getProperty(ENABLE_STORAGE_QUOTA_CHECK, DEFAULT_ENABLE_STORAGE_QUOTA_CHECK);
  }

  public String getDiskUtilizationPath() {
    return getProperty(DISK_UTILIZATION_PATH, DEFAULT_DISK_UTILIZATION_PATH);
  }

  public double getDiskUtilizationThreshold() {
    return getProperty(DISK_UTILIZATION_THRESHOLD, DEFAULT_DISK_UTILIZATION_THRESHOLD);
  }

  public double getRebalanceDiskUtilizationThreshold() {
    return getProperty(REBALANCE_DISK_UTILIZATION_THRESHOLD, DEFAULT_REBALANCE_DISK_UTILIZATION_THRESHOLD);
  }

  public int getDiskUtilizationCheckTimeoutMs() {
    return getProperty(DISK_UTILIZATION_CHECK_TIMEOUT_MS, DEFAULT_DISK_UTILIZATION_CHECK_TIMEOUT_MS);
  }

  public long getResourceUtilizationCheckerInitialDelay() {
    return isResourceUtilizationCheckerCollectUsageAtStartup() ? 0L
        : getProperty(RESOURCE_UTILIZATION_CHECKER_INITIAL_DELAY, DEFAULT_RESOURCE_UTILIZATION_CHECKER_INITIAL_DELAY);
  }

  public long getResourceUtilizationCheckerFrequency() {
    return getProperty(RESOURCE_UTILIZATION_CHECKER_FREQUENCY, DEFAULT_RESOURCE_UTILIZATION_CHECKER_FREQUENCY);
  }

  public boolean isResourceUtilizationCheckerCollectUsageAtStartup() {
    return getProperty(RESOURCE_UTILIZATION_CHECKER_COLLECT_USAGE_AT_STARTUP,
        DEFAULT_RESOURCE_UTILIZATION_CHECKER_COLLECT_USAGE_AT_STARTUP);
  }

  public boolean isResourceUtilizationCheckEnabled() {
    return getProperty(ENABLE_RESOURCE_UTILIZATION_CHECK, DEFAULT_ENABLE_RESOURCE_UTILIZATION_CHECK);
  }

  public boolean isAllResourceUtilizationCheckersEnabled() {
    return getProperty(ENABLE_ALL_RESOURCE_UTILIZATION_CHECKERS, DEFAULT_ENABLE_ALL_RESOURCE_UTILIZATION_CHECKERS);
  }

  public boolean isDiskUtilizationCheckerEnabled() {
    return getProperty(ENABLE_DISK_UTILIZATION_CHECKER, DEFAULT_ENABLE_DISK_UTILIZATION_CHECKER);
  }

  public boolean isHybridTableRetentionStrategyEnabled() {
    return getProperty(ENABLE_HYBRID_TABLE_RETENTION_STRATEGY, DEFAULT_ENABLE_HYBRID_TABLE_RETENTION_STRATEGY);
  }

  public boolean isLineageExclusiveDeleteEnabled() {
    return getProperty(LINEAGE_EXCLUSIVE_DELETE_ENABLED, DEFAULT_LINEAGE_EXCLUSIVE_DELETE_ENABLED);
  }

  public int getSegmentLevelValidationIntervalInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_SEGMENT_LEVEL_VALIDATION_INTERVAL_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public boolean isAutoResetErrorSegmentsOnValidationEnabled() {
    return getProperty(ControllerPeriodicTasksConf.AUTO_RESET_ERROR_SEGMENTS_VALIDATION, true);
  }

  public boolean isPartialOfflineReplicaRepairEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_PARTIAL_OFFLINE_REPLICA_REPAIR, false);
  }

  public DisasterRecoveryMode getDisasterRecoveryMode() {
    return getDisasterRecoveryMode(getProperty(ControllerPeriodicTasksConf.DISASTER_RECOVERY_MODE_CONFIG_KEY));
  }

  public static DisasterRecoveryMode getDisasterRecoveryMode(@Nullable String disasterRecoveryModeString) {
    if (disasterRecoveryModeString == null) {
      return DisasterRecoveryMode.DEFAULT;
    }
    return DisasterRecoveryMode.valueOf(disasterRecoveryModeString);
  }

  public long getStatusCheckerInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.STATUS_CHECKER_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public long getRetentionManagerInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.RETENTION_MANAGER_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public long getOfflineSegmentIntervalCheckerInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_INTERVAL_CHECKER_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public int getOfflineSegmentValidationFrequencyInSeconds() {
    String period = getProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD,
        ControllerPeriodicTasksConf.DEFAULT_OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD);
    if (!isValidPeriodWithLogging(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD, period)) {
      period = ControllerPeriodicTasksConf.DEFAULT_OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD;
    }
    return (int) convertPeriodToSeconds(period);
  }

  public String getOfflineSegmentValidationCronExpression() {
    return getProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_VALIDATION_CRON_EXPRESSION);
  }

  public void setOfflineSegmentValidationFrequencyInSeconds(int validationFrequencyInSeconds) {
    setProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_VALIDATION_FREQUENCY_PERIOD,
        TimeUtils.convertMillisToPeriod(validationFrequencyInSeconds * 1000L));
  }

  public void setOfflineSegmentValidationCronExpression(String validationCronExpression) {
    setProperty(ControllerPeriodicTasksConf.OFFLINE_SEGMENT_VALIDATION_CRON_EXPRESSION, validationCronExpression);
  }

  public long getRealtimeSegmentValidationManagerInitialDelaySeconds() {
    return getProperty(ControllerPeriodicTasksConf.REALTIME_SEGMENT_VALIDATION_INITIAL_DELAY_IN_SECONDS,
        getPeriodicTaskInitialDelayInSeconds());
  }

  public long getRealtimeOffsetAutoResetBackfillInitialDelaySeconds() {
    return getProperty(ControllerPeriodicTasksConf.REALTIME_OFFSET_AUTO_RESET_BACKFILL_INITIAL_DELAY_IN_SECONDS,
        getPeriodicTaskInitialDelayInSeconds());
  }

  public boolean isDeepStoreRetryUploadLLCSegmentEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_DEEP_STORE_RETRY_UPLOAD_LLC_SEGMENT, false);
  }

  public boolean isTmpSegmentAsyncDeletionEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_TMP_SEGMENT_ASYNC_DELETION, false);
  }

  public int getDeepStoreRetryUploadTimeoutMs() {
    return getProperty(ControllerPeriodicTasksConf.DEEP_STORE_RETRY_UPLOAD_TIMEOUT_MS, -1);
  }

  public int getDeepStoreRetryUploadParallelism() {
    return getProperty(ControllerPeriodicTasksConf.DEEP_STORE_RETRY_UPLOAD_PARALLELISM,
        ControllerPeriodicTasksConf.DEFAULT_DEEP_STORE_RETRY_UPLOAD_PARALLELISM);
  }

  public int getTmpSegmentRetentionInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.TMP_SEGMENT_RETENTION_IN_SECONDS,
        ControllerPeriodicTasksConf.DEFAULT_SPLIT_COMMIT_TMP_SEGMENT_LIFETIME_SECOND);
  }

  public boolean getUntrackedSegmentDeletionEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_UNTRACKED_SEGMENT_DELETION,
        ControllerPeriodicTasksConf.DEFAULT_ENABLE_UNTRACKED_SEGMENT_DELETION);
  }

  public int getUntrackedSegmentsRetentionTimeInDays() {
    return getProperty(ControllerPeriodicTasksConf.UNTRACKED_SEGMENTS_RETENTION_TIME_IN_DAYS,
        ControllerPeriodicTasksConf.DEFAULT_UNTRACKED_SEGMENTS_RETENTION_TIME_IN_DAYS);
  }

  public void setUntrackedSegmentDeletionEnabled(boolean untrackedSegmentDeletionEnabled) {
    setProperty(ControllerPeriodicTasksConf.ENABLE_UNTRACKED_SEGMENT_DELETION, untrackedSegmentDeletionEnabled);
  }

  public boolean isRetentionCreationTimeFallbackEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_RETENTION_CREATION_TIME_FALLBACK,
        ControllerPeriodicTasksConf.DEFAULT_ENABLE_RETENTION_CREATION_TIME_FALLBACK);
  }

  public int getAgedSegmentsDeletionBatchSize() {
    return getProperty(ControllerPeriodicTasksConf.AGED_SEGMENTS_DELETION_BATCH_SIZE,
        ControllerPeriodicTasksConf.DEFAULT_AGED_SEGMENTS_DELETION_BATCH_SIZE);
  }

  public void setAgedSegmentsDeletionBatchSize(int agedSegmentsDeletionBatchSize) {
    setProperty(ControllerPeriodicTasksConf.AGED_SEGMENTS_DELETION_BATCH_SIZE, agedSegmentsDeletionBatchSize);
  }

  public long getPinotTaskManagerInitialDelaySeconds() {
    return getPeriodicTaskInitialDelayInSeconds();
  }

  public boolean isPinotTaskManagerSchedulerEnabled() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_MANAGER_SCHEDULER_ENABLED, false);
  }

  public boolean isPinotTaskManagerDistributedLockingEnabled() {
    return getProperty(ControllerPeriodicTasksConf.ENABLE_DISTRIBUTED_LOCKING,
        ControllerPeriodicTasksConf.DEFAULT_ENABLE_DISTRIBUTED_LOCKING);
  }

  public boolean isPinotTaskManagerConcurrentSchedulingEnabled() {
    return getProperty(ControllerPeriodicTasksConf.CONCURRENT_SCHEDULING_ENABLED,
        ControllerPeriodicTasksConf.DEFAULT_CONCURRENT_SCHEDULING_ENABLED);
  }

  public long getPinotTaskExpireTimeInMs() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_EXPIRE_TIME_MS,
        ControllerPeriodicTasksConf.DEFAULT_TASK_EXPIRE_TIME_MS);
  }

  public long getPinotTaskTerminalStateExpireTimeInMs() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_TERMINAL_STATE_EXPIRE_TIME_MS,
        ControllerPeriodicTasksConf.DEFAULT_TERMINAL_STATE_EXPIRE_TIME_MS);
  }

  public int getPinotTaskQueueMaxSize() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_QUEUE_MAX_SIZE,
        ControllerPeriodicTasksConf.DEFAULT_TASK_QUEUE_MAX_SIZE);
  }

  public int getPinotTaskQueueMaxDeletesPerCycle() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_QUEUE_MAX_DELETES_PER_CYCLE,
        ControllerPeriodicTasksConf.DEFAULT_TASK_QUEUE_MAX_DELETES_PER_CYCLE);
  }

  public int getPinotTaskQueueCapacity() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_QUEUE_CAPACITY,
        ControllerPeriodicTasksConf.DEFAULT_TASK_QUEUE_CAPACITY);
  }

  public int getPinotTaskQueueWarningThreshold() {
    return getProperty(ControllerPeriodicTasksConf.PINOT_TASK_QUEUE_WARNING_THRESHOLD,
        ControllerPeriodicTasksConf.DEFAULT_TASK_QUEUE_WARNING_THRESHOLD);
  }

  /// Returns the segment relocator initial delay in seconds.
  /// Reads `controller.segmentRelocator.initialDelayInSeconds`, falling back to a random
  /// value between `MIN_INITIAL_DELAY_IN_SECONDS` and `MAX_INITIAL_DELAY_IN_SECONDS`.
  public long getSegmentRelocatorInitialDelayInSeconds() {
    return getProperty(ControllerPeriodicTasksConf.SEGMENT_RELOCATOR_INITIAL_DELAY_IN_SECONDS,
        ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds());
  }

  public long getPeriodicTaskInitialDelayInSeconds() {
    return ControllerPeriodicTasksConf.getRandomInitialDelayInSeconds();
  }

  public void setControllerMode(ControllerMode controllerMode) {
    setProperty(CONTROLLER_MODE, controllerMode.name());
  }

  public ControllerMode getControllerMode() {
    return ControllerMode.valueOf(getProperty(CONTROLLER_MODE, DEFAULT_CONTROLLER_MODE).toUpperCase());
  }

  public void setLeadControllerResourceRebalanceStrategy(String rebalanceStrategy) {
    setProperty(LEAD_CONTROLLER_RESOURCE_REBALANCE_STRATEGY, rebalanceStrategy);
  }

  public String getLeadControllerResourceRebalanceStrategy() {
    return getProperty(LEAD_CONTROLLER_RESOURCE_REBALANCE_STRATEGY,
        DEFAULT_LEAD_CONTROLLER_RESOURCE_REBALANCE_STRATEGY);
  }

  public void setLeadControllerResourceRebalanceDelayMs(long rebalanceDelayMs) {
    setProperty(LEAD_CONTROLLER_RESOURCE_REBALANCE_DELAY_MS, rebalanceDelayMs);
  }

  public int getLeadControllerResourceRebalanceDelayMs() {
    return getProperty(LEAD_CONTROLLER_RESOURCE_REBALANCE_DELAY_MS,
        DEFAULT_LEAD_CONTROLLER_RESOURCE_REBALANCE_DELAY_MS);
  }

  public String getMetricsPrefix() {
    return getProperty(CONFIG_OF_CONTROLLER_METRICS_PREFIX, DEFAULT_METRICS_PREFIX);
  }

  public int getControllerBrokerPortOverride() {
    return getProperty(CONTROLLER_BROKER_PORT_OVERRIDE, -1);
  }

  public List<String> getTableConfigTunerPackages() {
    return Arrays.asList(
        getProperty(TABLE_CONFIG_TUNER_PACKAGES, DEFAULT_TABLE_CONFIG_TUNER_PACKAGES).split("\\s*,\\s*"));
  }

  public String getControllerResourcePackages() {
    return getProperty(CONTROLLER_RESOURCE_PACKAGES, DEFAULT_CONTROLLER_RESOURCE_PACKAGES);
  }

  /// Updates the live cluster policy without mutating the instance configuration shared by request threads.
  public void setClusterIngestionGroovyDisabled(boolean disabled) {
    _clusterIngestionGroovyDisabled = disabled;
  }

  /// @return true if ingestion Groovy functions are disabled by the cluster policy or controller config.
  public boolean isDisableIngestionGroovy() {
    Boolean clusterDisabled = _clusterIngestionGroovyDisabled;
    return clusterDisabled != null ? clusterDisabled : getProperty(DISABLE_GROOVY, DEFAULT_DISABLE_GROOVY);
  }

  private long convertPeriodToUnit(String period, TimeUnit timeUnitToConvertTo) {
    return timeUnitToConvertTo.convert(TimeUtils.convertPeriodToMillis(period), TimeUnit.MILLISECONDS);
  }

  private long convertPeriodToSeconds(String period) {
    return convertPeriodToUnit(period, TimeUnit.SECONDS);
  }

  private boolean isValidPeriodWithLogging(String propertyKey, String periodStr) {
    if (TimeUtils.isPeriodValid(periodStr)) {
      return true;
    } else {
      addControllerInvalidConfigs(propertyKey,
          String.format("Invalid time spec '%s' for config '%s'. Falling back to default config.",
              periodStr, propertyKey));
      return false;
    }
  }

  private void addControllerInvalidConfigs(String propertyKey, String errorMessage) {
    _invalidConfigs.put(propertyKey, errorMessage);
  }

  public Map<String, String> getInvalidConfigs() {
    return _invalidConfigs;
  }

  private String getSupportedProtocol(String property) {
    String value = getProperty(property, CommonConstants.HTTP_PROTOCOL);
    Preconditions.checkArgument(SUPPORTED_PROTOCOLS.contains(value), "Unsupported %s protocol '%s'", property, value);
    return value;
  }

  public boolean isEnforcePoolBasedAssignmentEnabled() {
    return getProperty(ENFORCE_POOL_BASED_ASSIGNMENT_KEY, DEFAULT_ENFORCE_POOL_BASED_ASSIGNMENT);
  }

  public boolean isExitOnTableConfigCheckFailure() {
    return getProperty(EXIT_ON_TABLE_CONFIG_CHECK_FAILURE, DEFAULT_EXIT_ON_TABLE_CONFIG_CHECK_FAILURE);
  }

  public boolean isExitOnSchemaCheckFailure() {
    return getProperty(EXIT_ON_SCHEMA_CHECK_FAILURE, DEFAULT_EXIT_ON_SCHEMA_CHECK_FAILURE);
  }

  public void setEnableSwagger(boolean value) {
    setProperty(CONSOLE_SWAGGER_ENABLE, value);
  }

  public boolean isEnableSwagger() {
    String enableSwagger = getProperty(CONSOLE_SWAGGER_ENABLE);
    return enableSwagger == null || Boolean.parseBoolean(enableSwagger);
  }

  public int getMaxTableRebalanceZkJobs() {
    return getProperty(CONFIG_OF_MAX_TABLE_REBALANCE_JOBS_IN_ZK, ControllerJob.DEFAULT_MAXIMUM_CONTROLLER_JOBS_IN_ZK);
  }

  public int getMaxTenantRebalanceZkJobs() {
    return getProperty(CONFIG_OF_MAX_TENANT_REBALANCE_JOBS_IN_ZK, ControllerJob.DEFAULT_MAXIMUM_CONTROLLER_JOBS_IN_ZK);
  }

  public int getMaxReloadSegmentZkJobs() {
    return getProperty(CONFIG_OF_MAX_RELOAD_SEGMENT_JOBS_IN_ZK, ControllerJob.DEFAULT_MAXIMUM_CONTROLLER_JOBS_IN_ZK);
  }

  public int getMaxForceCommitZkJobs() {
    return getProperty(CONFIG_OF_MAX_FORCE_COMMIT_JOBS_IN_ZK, ControllerJob.DEFAULT_MAXIMUM_CONTROLLER_JOBS_IN_ZK);
  }

  public long getSegmentReplaceExternalViewMaxWaitMs() {
    return getProperty(CONFIG_OF_SEGMENT_REPLACE_EXTERNAL_VIEW_MAX_WAIT_MS,
        PinotHelixResourceManager.EXTERNAL_VIEW_ONLINE_SEGMENTS_MAX_WAIT_MS);
  }

  public long getSegmentReplaceExternalViewCheckIntervalMs() {
    return getProperty(CONFIG_OF_SEGMENT_REPLACE_EXTERNAL_VIEW_CHECK_INTERVAL_MS,
        PinotHelixResourceManager.EXTERNAL_VIEW_CHECK_INTERVAL_MS);
  }

  public int getSegmentReplaceMaxRetryAttempts() {
    return getProperty(CONFIG_OF_SEGMENT_REPLACE_MAX_RETRY_ATTEMPTS, DEFAULT_SEGMENT_REPLACE_MAX_RETRY_ATTEMPTS);
  }

  /// Get the configured timeseries languages from controller configuration.
  /// @return List of enabled timeseries languages
  public List<String> getTimeseriesLanguages() {
    String languagesConfig = getProperty(PinotTimeSeriesConfiguration.getEnabledLanguagesConfigKey());
    if (languagesConfig == null) {
      return new ArrayList<>();
    }
    return Arrays.stream(languagesConfig.split(","))
        .map(String::trim)
        .filter(lang -> !lang.isEmpty())
        .collect(Collectors.toList());
  }

  public boolean getSegmentCompletionGroupCommitEnabled() {
    return getProperty(CONTROLLER_SEGMENT_COMPLETION_GROUP_COMMIT_ENABLED, true);
  }

  public String getPageCacheWarmupQueriesDataDir() {
    return getProperty(CONFIG_OF_PAGE_CACHE_WARMUP_QUERIES_DATA_DIR, DEFAULT_PAGE_CACHE_WARMUP_QUERIES_DATA_DIR);
  }

  public long getPageCacheWarmupDurationMs() {
    return getProperty(CONFIG_OF_PAGE_CACHE_WARMUP_DURATION_MS, DEFAULT_PAGE_CACHE_WARMUP_DURATION_MS);
  }
}
