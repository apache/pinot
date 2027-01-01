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
package org.apache.pinot.spi.utils;

import java.io.File;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;


public class CommonConstants {
  private CommonConstants() {
  }

  public static final String ENVIRONMENT_IDENTIFIER = "environment";
  public static final String INSTANCE_FAILURE_DOMAIN = "failureDomain";
  public static final String DEFAULT_FAILURE_DOMAIN = "No such domain";

  public static final String PREFIX_OF_SSL_SUBSET = "ssl";
  public static final String CONFIG_OF_SSL_USE_RENEWABLE_CONTEXT = "ssl.use.renewable.context";
  public static final String HTTP_PROTOCOL = "http";
  public static final String HTTPS_PROTOCOL = "https";

  public static final String KEY_OF_AUTH = "auth";

  public static final String TABLE_NAME = "tableName";

  public static final String UNKNOWN = "unknown";
  public static final String CONFIG_OF_METRICS_FACTORY_CLASS_NAME = "factory.className";
  public static final String CONFIG_OF_BROKER_EVENT_LISTENER_CLASS_NAME = "factory.className";
  public static final String CONFIG_OF_REQUEST_CONTEXT_TRACKED_HEADER_KEYS = "request.context.tracked.header.keys";
  public static final String DEFAULT_METRICS_FACTORY_CLASS_NAME =
      //"org.apache.pinot.plugin.metrics.compound.CompoundPinotMetricsFactory";
      "org.apache.pinot.plugin.metrics.yammer.YammerMetricsFactory";
  //"org.apache.pinot.plugin.metrics.dropwizard.DropwizardMetricsFactory";
  public static final String DEFAULT_BROKER_EVENT_LISTENER_CLASS_NAME =
      "org.apache.pinot.spi.eventlistener.query.NoOpBrokerQueryEventListener";

  public static final String SWAGGER_AUTHORIZATION_KEY = "oauth";
  public static final String SWAGGER_POM_PROPERTIES_PATH = "META-INF/maven/org.webjars/swagger-ui/pom.properties";
  public static final String CONFIG_OF_SWAGGER_RESOURCES_PATH = "META-INF/resources/webjars/swagger-ui/";
  public static final String CONFIG_OF_TIMEZONE = "pinot.timezone";

  public static final String DATABASE = "database";
  public static final String DEFAULT_DATABASE = "default";
  public static final String CONFIG_OF_PINOT_INSECURE_MODE = "pinot.insecure.mode";
  public static final String CONFIG_OF_PINOT_MD5_DISABLED = "pinot.md5.disabled";

  public static final String CONFIG_OF_EXECUTORS_FIXED_NUM_THREADS = "pinot.executors.fixed.default.numThreads";
  public static final String DEFAULT_EXECUTORS_FIXED_NUM_THREADS = "-1";

  public static final String CONFIG_OF_PINOT_TAR_COMPRESSION_CODEC_NAME = "pinot.tar.compression.codec.name";
  public static final String QUERY_WORKLOAD = "queryWorkload";

  public static class Lucene {
    public static final String CONFIG_OF_LUCENE_MAX_CLAUSE_COUNT = "pinot.lucene.max.clause.count";
    public static final int DEFAULT_LUCENE_MAX_CLAUSE_COUNT = 1024;
  }
  public static final String JFR = "pinot.jfr";

  public static final String RLS_FILTERS = "rlsFilters";

  /// The state of the consumer for a given segment
  public enum ConsumerState {
    CONSUMING, NOT_CONSUMING // In error state
  }

  public enum TaskTriggers {
    CRON_TRIGGER, MANUAL_TRIGGER, ADHOC_TRIGGER, UNKNOWN
  }

  public static class Table {
    public static final String PUSH_FREQUENCY_HOURLY = "hourly";
    public static final String PUSH_FREQUENCY_DAILY = "daily";
    public static final String PUSH_FREQUENCY_WEEKLY = "weekly";
    public static final String PUSH_FREQUENCY_MONTHLY = "monthly";
  }

  public static class Helix {
    public static final String IS_SHUTDOWN_IN_PROGRESS = "shutdownInProgress";
    public static final String QUERIES_DISABLED = "queriesDisabled";
    public static final String QUERY_RATE_LIMIT_DISABLED = "queryRateLimitDisabled";
    public static final String DATABASE_MAX_QUERIES_PER_SECOND = "databaseMaxQueriesPerSecond";
    public static final String APPLICATION_MAX_QUERIES_PER_SECOND = "applicationMaxQueriesPerSecond";

    public static final String INSTANCE_CONNECTED_METRIC_NAME = "helix.connected";

    public static final String PREFIX_OF_CONTROLLER_INSTANCE = "Controller_";
    public static final String PREFIX_OF_BROKER_INSTANCE = "Broker_";
    public static final String PREFIX_OF_SERVER_INSTANCE = "Server_";
    public static final String PREFIX_OF_MINION_INSTANCE = "Minion_";

    public static final int CONTROLLER_INSTANCE_PREFIX_LENGTH = PREFIX_OF_CONTROLLER_INSTANCE.length();
    public static final int BROKER_INSTANCE_PREFIX_LENGTH = PREFIX_OF_BROKER_INSTANCE.length();
    public static final int SERVER_INSTANCE_PREFIX_LENGTH = PREFIX_OF_SERVER_INSTANCE.length();
    public static final int MINION_INSTANCE_PREFIX_LENGTH = PREFIX_OF_MINION_INSTANCE.length();

    public static final String BROKER_RESOURCE_INSTANCE = "brokerResource";
    public static final String LEAD_CONTROLLER_RESOURCE_NAME = "leadControllerResource";

    public static final String LEAD_CONTROLLER_RESOURCE_ENABLED_KEY = "RESOURCE_ENABLED";

    public static final String ENABLE_CASE_INSENSITIVE_KEY = "enable.case.insensitive";
    public static final boolean DEFAULT_ENABLE_CASE_INSENSITIVE = true;

    public static final String DEFAULT_HYPERLOGLOG_LOG2M_KEY = "default.hyperloglog.log2m";
    public static final int DEFAULT_HYPERLOGLOG_LOG2M = 8;
    public static final int DEFAULT_HYPERLOGLOG_PLUS_P = 14;
    public static final int DEFAULT_HYPERLOGLOG_PLUS_SP = 0;

    // 2 to the power of 14, for tradeoffs see datasketches library documentation:
    // https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html
    public static final int DEFAULT_THETA_SKETCH_NOMINAL_ENTRIES = 16384;

    // 2 to the power of 14, for tradeoffs see datasketches library documentation:
    // https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html
    public static final int DEFAULT_TUPLE_SKETCH_LGK = 14;

    public static final int DEFAULT_CPC_SKETCH_LGK = 12;
    public static final int DEFAULT_ULTRALOGLOG_P = 12;

    // K is set to 200, for tradeoffs see datasketches library documentation:
    // https://datasketches.apache.org/docs/KLL/KLLAccuracyAndSize.html#:~:
    public static final int DEFAULT_KLL_SKETCH_K = 200;

    // Whether to rewrite DistinctCount to DistinctCountBitmap
    public static final String ENABLE_DISTINCT_COUNT_BITMAP_OVERRIDE_KEY = "enable.distinct.count.bitmap.override";

    // More information on why these numbers are set can be found in the following doc:
    // https://cwiki.apache.org/confluence/display/PINOT/Controller+Separation+between+Helix+and+Pinot
    public static final int NUMBER_OF_PARTITIONS_IN_LEAD_CONTROLLER_RESOURCE = 24;
    public static final int LEAD_CONTROLLER_RESOURCE_REPLICA_COUNT = 1;
    public static final int MIN_ACTIVE_REPLICAS = 0;

    // Instance tags
    public static final String CONTROLLER_INSTANCE = "controller";
    public static final String UNTAGGED_BROKER_INSTANCE = "broker_untagged";
    public static final String UNTAGGED_SERVER_INSTANCE = "server_untagged";
    public static final String UNTAGGED_MINION_INSTANCE = "minion_untagged";
    public static final String DRAINED_MINION_INSTANCE = "minion_drained";

    public static final String PREVIOUS_TAGS = "previousTags";

    public static class StateModel {
      public static class SegmentStateModel {
        public static final String ONLINE = "ONLINE";
        public static final String OFFLINE = "OFFLINE";
        public static final String ERROR = "ERROR";
        public static final String CONSUMING = "CONSUMING";
      }

      public static class DisplaySegmentStatus {
        public static final String BAD = "BAD";
        public static final String GOOD = "GOOD";
        public static final String UPDATING = "UPDATING";
      }

      public static class BrokerResourceStateModel {
        public static final String ONLINE = "ONLINE";
        public static final String OFFLINE = "OFFLINE";
        public static final String ERROR = "ERROR";
      }
    }

    public static class ZkClient {
      public static final int DEFAULT_CONNECT_TIMEOUT_MS = 60_000;
      public static final int DEFAULT_SESSION_TIMEOUT_MS = 30_000;
      // Retry interval and count for ZK operations where we would rather fail than get an empty (wrong) result back
      public static final int RETRY_INTERVAL_MS = 50;
      public static final int RETRY_COUNT = 2;
      public static final String ZK_CLIENT_CONNECTION_TIMEOUT_MS_CONFIG = "zk.client.connection.timeout.ms";
      public static final String ZK_CLIENT_SESSION_TIMEOUT_MS_CONFIG = "zk.client.session.timeout.ms";
    }

    public static class DataSource {
      public enum SegmentAssignmentStrategyType {
        RandomAssignmentStrategy,
        BalanceNumSegmentAssignmentStrategy,
        BucketizedSegmentAssignmentStrategy,
        ReplicaGroupSegmentAssignmentStrategy
      }
    }

    public static class Instance {
      @Deprecated
      public static final String INSTANCE_ID_KEY = "instanceId";
      @Deprecated
      public static final String DATA_DIR_KEY = "dataDir";
      public static final String ADMIN_PORT_KEY = "adminPort";
      public static final String ADMIN_HTTPS_PORT_KEY = "adminHttpsPort";
      public static final String GRPC_PORT_KEY = "grpcPort";
      public static final String NETTY_TLS_PORT_KEY = "nettyTlsPort";

      public static final String MULTI_STAGE_QUERY_ENGINE_SERVICE_PORT_KEY = "queryServerPort";
      public static final String MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY = "queryMailboxPort";

      public static final String SYSTEM_RESOURCE_INFO_KEY = "SYSTEM_RESOURCE_INFO";
      public static final String PINOT_VERSION_KEY = "pinotVersion";
      /// The map field with the features that an instance supports: the key is the capability name and the value is
      /// its revision, an integer that only grows. Any instance type may write it at startup. Other components read
      /// it to decide whether they can use a feature that instances of an older version do not support. A missing
      /// map or key means revision 0: not supported. See `InstanceCapability` in pinot-common.
      public static final String CAPABILITIES_KEY = "capabilities";
      /// The reserved entry of the [#CAPABILITIES_KEY] map with the Pinot version that wrote the map. A reader uses the
      /// capabilities only when this entry is string-equal to the simple field [#PINOT_VERSION_KEY] of the same
      /// instance config. A version that predates the capabilities rewrites [#PINOT_VERSION_KEY] at startup but keeps
      /// the map, so after a rollback the two values differ and the stale map is ignored. Capability names are upper
      /// case, so they never clash with this key.
      public static final String CAPABILITIES_PINOT_VERSION_KEY = PINOT_VERSION_KEY;
    }

    public static final String SET_INSTANCE_ID_TO_HOSTNAME_KEY = "pinot.set.instance.id.to.hostname";

    public static final String KEY_OF_SERVER_NETTY_PORT = "pinot.server.netty.port";
    public static final int DEFAULT_SERVER_NETTY_PORT = 8098;
    public static final String KEY_OF_SERVER_NETTYTLS_PORT = Server.SERVER_NETTYTLS_PREFIX + ".port";
    public static final int DEFAULT_SERVER_NETTYTLS_PORT = 8091;
    public static final String KEY_OF_BROKER_QUERY_PORT = "pinot.broker.client.queryPort";
    public static final int DEFAULT_BROKER_QUERY_PORT = 8099;
    public static final String KEY_OF_SERVER_NETTY_HOST = "pinot.server.netty.host";
    public static final String KEY_OF_MINION_HOST = "pinot.minion.host";
    public static final String KEY_OF_MINION_PORT = "pinot.minion.port";

    // NOTE: Helix will disconnect the manager and disable the instance if it detects flapping (too frequent disconnect
    // from ZooKeeper). Setting flapping time window to a small value can avoid this from happening. Helix ignores the
    // non-positive value, so set the default value as 1.
    public static final String CONFIG_OF_CONTROLLER_FLAPPING_TIME_WINDOW_MS = "pinot.controller.flapping.timeWindowMs";
    public static final String CONFIG_OF_BROKER_FLAPPING_TIME_WINDOW_MS = "pinot.broker.flapping.timeWindowMs";
    public static final String CONFIG_OF_SERVER_FLAPPING_TIME_WINDOW_MS = "pinot.server.flapping.timeWindowMs";
    public static final String CONFIG_OF_MINION_FLAPPING_TIME_WINDOW_MS = "pinot.minion.flapping.timeWindowMs";
    public static final String DEFAULT_FLAPPING_TIME_WINDOW_MS = "1";
    // Max state transitions per-instance across all resources
    public static final String CONFIG_OF_HELIX_INSTANCE_MAX_STATE_TRANSITIONS =
        "pinot.helix.instance.state.maxStateTransitions";
    public static final String DEFAULT_HELIX_INSTANCE_MAX_STATE_TRANSITIONS = "100000";
    // Max state transitions per-resource per-instance. Used to provide more fairness in case a large number of state
    // transitions come in for a single resource
    public static final String CONFIG_OF_MAX_STATE_TRANSITIONS_PER_RESOURCE =
        "pinot.helix.instance.state.maxStateTransitionsPerResource";
    public static final String DEFAULT_HELIX_INSTANCE_MAX_STATE_TRANSITIONS_PER_RESOURCE = "100000";
    public static final String PINOT_SERVICE_ROLE = "pinot.service.role";
    public static final String CONFIG_OF_CLUSTER_NAME = "pinot.cluster.name";
    public static final String CONFIG_OF_ZOOKEEPER_SERVER = "pinot.zk.server";

    public static final String CONFIG_OF_REMOTE_CLUSTER_NAMES = "pinot.remote.cluster.names";
    public static final String CONFIG_OF_REMOTE_ZOOKEEPER_SERVERS = "pinot.remote.zk.server.%s";

    public static final String CONFIG_OF_PINOT_CONTROLLER_STARTABLE_CLASS = "pinot.controller.startable.class";
    public static final String CONFIG_OF_PINOT_BROKER_STARTABLE_CLASS = "pinot.broker.startable.class";
    public static final String CONFIG_OF_PINOT_SERVER_STARTABLE_CLASS = "pinot.server.startable.class";
    public static final String CONFIG_OF_PINOT_MINION_STARTABLE_CLASS = "pinot.minion.startable.class";

    public static final String CONFIG_OF_MULTI_STAGE_ENGINE_ENABLED = "pinot.multistage.engine.enabled";
    public static final boolean DEFAULT_MULTI_STAGE_ENGINE_ENABLED = true;

    public static final String CONFIG_OF_MULTI_STAGE_ENGINE_TLS_ENABLED = "pinot.multistage.engine.tls.enabled";
    public static final boolean DEFAULT_MULTI_STAGE_ENGINE_TLS_ENABLED = false;
    public static final String CONFIG_OF_MULTI_STAGE_CHANNEL_ACCESS_CONTROL_FACTORY_CLASS =
        "pinot.multistage.engine.channel.auth.factory.class";

    // This is a "beta" config and can be changed or even removed in future releases.
    public static final String CONFIG_OF_MULTI_STAGE_ENGINE_MAX_SERVER_QUERY_THREADS =
        "pinot.beta.multistage.engine.max.server.query.threads";
    public static final String DEFAULT_MULTI_STAGE_ENGINE_MAX_SERVER_QUERY_THREADS = "-1";
    public static final String CONFIG_OF_MULTI_STAGE_ENGINE_MAX_SERVER_QUERY_HARDLIMIT_FACTOR =
        "pinot.beta.multistage.engine.max.server.query.threads.hardlimit.factor";
    public static final String DEFAULT_MULTI_STAGE_ENGINE_MAX_SERVER_QUERY_HARDLIMIT_FACTOR = "4";

    /// Cluster-config knob that selects how the multi-stage engine emits metrics.
    /// Read at startup by server and broker; mode changes require a restart to take effect.
    /// Valid values: `SERVER` (default; forward to `pinot.server.*`), `MSE`
    /// (emit only `pinot.mse.*`), `DUAL` (emit both). See
    /// `org.apache.pinot.common.metrics.MseMetricsMode`.
    public static final String CONFIG_OF_MSE_METRICS_MODE = "pinot.metrics.mse.mode";
    public static final String DEFAULT_MSE_METRICS_MODE = "SERVER";

    // Preprocess throttle configs
    public static final String CONFIG_OF_MAX_SEGMENT_PREPROCESS_PARALLELISM =
        "pinot.server.max.segment.preprocess.parallelism";
    // Setting to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_PREPROCESS_PARALLELISM = String.valueOf(Integer.MAX_VALUE);
    // Before serving queries is enabled, we should use a higher preprocess parallelism to process segments faster
    public static final String CONFIG_OF_MAX_SEGMENT_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        "pinot.server.max.segment.preprocess.parallelism.before.serving.queries";
    // Setting the before serving queries to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        String.valueOf(Integer.MAX_VALUE);

    // Preprocess throttle config specifically for StarTree index rebuild
    public static final String CONFIG_OF_MAX_SEGMENT_STARTREE_PREPROCESS_PARALLELISM =
        "pinot.server.max.segment.startree.preprocess.parallelism";
    // Setting to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_STARTREE_PREPROCESS_PARALLELISM = String.valueOf(Integer.MAX_VALUE);
    public static final String CONFIG_OF_MAX_SEGMENT_STARTREE_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        "pinot.server.max.segment.startree.preprocess.parallelism.before.serving.queries";
    // Setting the before serving queries to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_STARTREE_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        String.valueOf(Integer.MAX_VALUE);

    // Preprocess throttle config specifically for StarTree index rebuild
    public static final String CONFIG_OF_MAX_SEGMENT_MULTICOL_TEXT_INDEX_PREPROCESS_PARALLELISM =
        "pinot.server.max.segment.multicol.text.index.preprocess.parallelism";
    // Setting to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_MULTICOL_TEXT_INDEX_PREPROCESS_PARALLELISM =
        String.valueOf(Integer.MAX_VALUE);
    public static final String CONFIG_OF_MAX_SEGMENT_MULTICOL_TEXT_INDEX_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        "pinot.server.max.segment.multicol.text.index.preprocess.parallelism.before.serving.queries";
    // Setting the before serving queries to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_MULTICOL_TEXT_INDEX_PREPROCESS_PARALLELISM_BEFORE_SERVING_QUERIES =
        String.valueOf(Integer.MAX_VALUE);

    // Download throttle config
    public static final String CONFIG_OF_MAX_SEGMENT_DOWNLOAD_PARALLELISM =
        "pinot.server.max.segment.download.parallelism";
    // Setting to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_DOWNLOAD_PARALLELISM = String.valueOf(Integer.MAX_VALUE);
    public static final String CONFIG_OF_MAX_SEGMENT_DOWNLOAD_PARALLELISM_BEFORE_SERVING_QUERIES =
        "pinot.server.max.segment.download.parallelism.before.serving.queries";
    // Setting the before serving queries to Integer.MAX_VALUE to effectively disable throttling by default
    public static final String DEFAULT_MAX_SEGMENT_DOWNLOAD_PARALLELISM_BEFORE_SERVING_QUERIES =
        String.valueOf(Integer.MAX_VALUE);

    // SQL parsing
    public static final String CONFIG_OF_SSE_LEGACY_LITERAL_UNESCAPING =
        "pinot.query.sse.parsing.legacy.literal.unescaping";
    // Usee legacy mode by default for backward compatibility. Will be changed in a future release.
    public static final boolean DEFAULT_SSE_LEGACY_LITERAL_UNESCAPING = true;
  }

  public static class Broker {
    /// Minimum candidate segments for preparing a partition-pruning predicate. A negative value disables preparation.
    public static final String CONFIG_OF_PARTITION_PRUNING_PREPARATION_THRESHOLD =
        "pinot.broker.partition.pruning.preparation.threshold";
    public static final int DEFAULT_PARTITION_PRUNING_PREPARATION_THRESHOLD = 32;
    public static final String ACCESS_CONTROL_CONFIG_PREFIX = "pinot.broker.access.control";
    /// Namespace for service credentials used by the broker when invoking Server admin APIs.
    public static final String SERVER_ADMIN_AUTH_PREFIX = "pinot.broker.server.admin.auth";
    /// Config prefix for the broker-side MaterializedViewHandler.  Implementation class is
    /// loaded from `pinot.broker.materialized.view.handler.class`; other settings sit
    /// under the same prefix and are passed through to the handler's `init`. Default
    /// implementation: `DefaultMaterializedViewHandler`.
    public static final String MATERIALIZED_VIEW_HANDLER_CONFIG_PREFIX = "pinot.broker.materialized.view.handler";
    public static final String METRICS_CONFIG_PREFIX = "pinot.broker.metrics";
    public static final String EVENT_LISTENER_CONFIG_PREFIX = "pinot.broker.event.listener";
    // Prefix for table sampler configs:
    // - pinot.broker.table.sampler.annotation.packages=<comma-separated packages>
    public static final String TABLE_SAMPLER_CONFIG_PREFIX = "pinot.broker.table.sampler";
    public static final String CONFIG_OF_METRICS_NAME_PREFIX = "pinot.broker.metrics.prefix";
    public static final String DEFAULT_METRICS_NAME_PREFIX = "pinot.broker.";

    public static final String CONFIG_OF_DELAY_SHUTDOWN_TIME_MS = "pinot.broker.delayShutdownTimeMs";
    public static final long DEFAULT_DELAY_SHUTDOWN_TIME_MS = 10_000L;
    public static final String CONFIG_OF_ENABLE_TABLE_LEVEL_METRICS = "pinot.broker.enableTableLevelMetrics";
    public static final boolean DEFAULT_ENABLE_TABLE_LEVEL_METRICS = true;
    public static final String CONFIG_OF_ALLOWED_TABLES_FOR_EMITTING_METRICS =
        "pinot.broker.allowedTablesForEmittingMetrics";

    public static final String CONFIG_OF_BROKER_QUERY_REWRITER_CLASS_NAMES = "pinot.broker.query.rewriter.class.names";
    public static final String CONFIG_OF_BROKER_QUERY_RESPONSE_LIMIT = "pinot.broker.query.response.limit";
    public static final String CONFIG_OF_BROKER_DEFAULT_QUERY_LIMIT = "pinot.broker.default.query.limit";

    public static final int DEFAULT_BROKER_QUERY_RESPONSE_LIMIT = Integer.MAX_VALUE;

    // -1 means no limit; value of 10 aligns limit with PinotQuery's defaults.
    public static final int DEFAULT_BROKER_QUERY_LIMIT = 10;

    public static final String CONFIG_OF_BROKER_QUERY_LOG_LENGTH = "pinot.broker.query.log.length";
    public static final int DEFAULT_BROKER_QUERY_LOG_LENGTH = Integer.MAX_VALUE;
    public static final String CONFIG_OF_BROKER_QUERY_LOG_MAX_RATE_PER_SECOND =
        "pinot.broker.query.log.maxRatePerSecond";
    public static final String CONFIG_OF_BROKER_QUERY_LOG_BEFORE_PROCESSING =
        "pinot.broker.query.log.logBeforeProcessing";
    public static final boolean DEFAULT_BROKER_QUERY_LOG_BEFORE_PROCESSING = true;
    public static final String CONFIG_OF_BROKER_QUERY_LOG_SQL_REDACTION =
        "pinot.broker.query.log.sqlRedaction";
    public static final String DEFAULT_BROKER_QUERY_LOG_SQL_REDACTION = "none";
    public static final String CONFIG_OF_BROKER_QUERY_ENABLE_NULL_HANDLING = "pinot.broker.query.enable.null.handling";
    /// Default of the query option [Request.QueryOptionKey#ORDER_BY_GROUP_KEYS_REWRITE_MODE] for the queries that do
    /// not set it: one of [OrderByGroupKeysRewriteMode], case-insensitive. Unset, [OrderByGroupKeysRewriteMode#AUTO].
    public static final String CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE =
        "pinot.broker.query.order.by.group.keys.rewrite.mode";
    public static final OrderByGroupKeysRewriteMode DEFAULT_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE =
        OrderByGroupKeysRewriteMode.AUTO;

    /// Which GROUP BY queries the single-stage broker orders on all their group-by expressions before it sends them to
    /// the servers (`OrderByGroupKeysRewriter`), so that every server and the broker keep the same groups. The broker
    /// appends each group-by expression the query does not order on, ascending and in the GROUP BY order, after the
    /// query's own ORDER BY terms. A GROUPING SETS, ROLLUP or CUBE query is never rewritten.
    public enum OrderByGroupKeysRewriteMode {
      /// Every GROUP BY query, including one without ORDER BY, with HAVING, ordered on an aggregate, or with a LIMIT at
      /// or above `sortAggregateLimitThreshold`. Only the ordering is forced: the servers pick the combine, and
      /// whether they may keep only `LIMIT` groups, from the rewritten query as from any other.
      ON,
      /// No query: the servers get every query as written.
      OFF,
      /// A query the servers then merge in the sorted combine: without HAVING, with an ORDER BY on group-by expressions
      /// alone or none, and with a `LIMIT` below `sortAggregateLimitThreshold`. `GROUP BY a, b ORDER BY a` qualifies,
      /// ordered on `a, b`. Other queries go as written.
      AUTO
    }

    /// How query option keys supplied through SQL `SET` / `OPTION(...)` on DQL queries are validated.
    /// Cluster config key: `pinot.broker.query.option.validationMode`, applied live and not read from the broker
    /// instance config. One of `QueryOptionsUtils.SqlQueryOptionValidationMode`: `NONE` (default, unknown keys are
    /// preserved silently, as they always have been), `WARN` (preserved, logged once per distinct unknown key) or
    /// `REJECT` (query fails). Plugins can allowlist their own keys for `REJECT` via
    /// `QueryOptionsUtils.registerSqlQueryOptionKey`.
    public static final String CONFIG_OF_BROKER_QUERY_OPTION_VALIDATION_MODE =
        "pinot.broker.query.option.validationMode";
    public static final String DEFAULT_BROKER_QUERY_OPTION_VALIDATION_MODE = "NONE";
    /// How the legacy PQL-style `OPTION(key=value)` query option suffix is handled.
    /// Cluster config key: `pinot.broker.query.option.legacySyntaxMode`, applied live and not read from the broker
    /// instance config. One of `QueryOptionsUtils.SqlOptionsMode`: `ALLOW` (default) applies the options as always,
    /// `IGNORE` strips the suffix and drops its options, except that a DELETE statement using the suffix fails since
    /// its options configure it. `REJECT` fails the statement with an error pointing at `SET`. Applies to every
    /// statement type, since `SET` covers them all.
    public static final String CONFIG_OF_BROKER_QUERY_OPTION_LEGACY_SYNTAX_MODE =
        "pinot.broker.query.option.legacySyntaxMode";
    public static final String DEFAULT_BROKER_QUERY_OPTION_LEGACY_SYNTAX_MODE = "ALLOW";
    /// When true, the broker initializes the materialized view metadata cache and query rewrite
    /// engine.  When false (default), MV rewrite is disabled regardless of per-MV
    /// `rewriteEnabled` setting.
    public static final String CONFIG_OF_BROKER_QUERY_ENABLE_MATERIALIZED_VIEW_REWRITE =
        "pinot.broker.query.enable.materialized.view.rewrite";
    public static final boolean DEFAULT_BROKER_QUERY_ENABLE_MATERIALIZED_VIEW_REWRITE = false;
    /// Provide broker level default for query option [Request.QueryOptionKey#REGEX_DICT_SIZE_THRESHOLD]
    public static final String CONFIG_OF_BROKER_QUERY_REGEX_DICT_SIZE_THRESHOLD =
        "pinot.broker.query.regex.dict.size.threshold";
    public static final String CONFIG_OF_BROKER_ENABLE_QUERY_CANCELLATION = "pinot.broker.enable.query.cancellation";
    public static final boolean DEFAULT_BROKER_ENABLE_QUERY_CANCELLATION = true;
    /// Enabled by default. A cluster-config value overrides the broker configuration without a restart; removing it
    /// restores the broker value. This key takes precedence over `pinot.all.enable.query.fingerprinting` in cluster
    /// config. Literal-value SQL redaction always requires fingerprinting, even if this is false.
    public static final String CONFIG_OF_BROKER_ENABLE_QUERY_FINGERPRINTING =
        "pinot.broker.enable.query.fingerprinting";
    public static final boolean DEFAULT_BROKER_ENABLE_QUERY_FINGERPRINTING = true;
    public static final String DEFAULT_QUERY_HASH = "";
    public static final double DEFAULT_BROKER_QUERY_LOG_MAX_RATE_PER_SECOND = 10_000d;
    public static final String CONFIG_OF_BROKER_TIMEOUT_MS = "pinot.broker.timeoutMs";
    public static final long DEFAULT_BROKER_TIMEOUT_MS = 10_000L;
    public static final String CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH =
        "pinot.broker.enable.row.column.level.auth";
    public static final boolean DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH = false;
    public static final String CONFIG_OF_EXTRA_PASSIVE_TIMEOUT_MS = "pinot.broker.extraPassiveTimeoutMs";
    public static final long DEFAULT_EXTRA_PASSIVE_TIMEOUT_MS = 100L;
    public static final String CONFIG_OF_BROKER_ID = "pinot.broker.instance.id";
    public static final String CONFIG_OF_BROKER_INSTANCE_TAGS = "pinot.broker.instance.tags";
    // When enabled, brokers must have pinot.broker.instance.tags configured to start.
    // Prevents misconfigured brokers from joining multi-tenant clusters without tenant tags.
    public static final String CONFIG_OF_BROKER_ENFORCE_INSTANCE_TAGS =
        "pinot.broker.enforce.instance.tags";
    public static final boolean DEFAULT_BROKER_ENFORCE_INSTANCE_TAGS = false;
    public static final String CONFIG_OF_BROKER_HOSTNAME = "pinot.broker.hostname";
    public static final String CONFIG_OF_SWAGGER_USE_HTTPS = "pinot.broker.swagger.use.https";
    // Comma separated list of packages that contains javax service resources.
    public static final String BROKER_RESOURCE_PACKAGES = "broker.restlet.api.resource.packages";
    public static final String DEFAULT_BROKER_RESOURCE_PACKAGES = "org.apache.pinot.broker.api.resources";

    // Configuration to consider the broker ServiceStatus as being STARTED if the percent of resources (tables) that
    // are ONLINE for this broker has crossed the threshold percentage of the total number of tables
    // that it is expected to serve.
    public static final String CONFIG_OF_BROKER_MIN_RESOURCE_PERCENT_FOR_START =
        "pinot.broker.startup.minResourcePercent";
    public static final double DEFAULT_BROKER_MIN_RESOURCE_PERCENT_FOR_START = 100.0;

    // Startup data-plane warmup: before readiness is granted, run probe queries so the JIT-compiled query
    // path and per-query caches are warm before the first real traffic. Off by default; opt-in per
    // deployment.
    public static final String CONFIG_OF_BROKER_STARTUP_WARMUP_ENABLED = "pinot.broker.startup.warmup.enabled";
    public static final boolean DEFAULT_BROKER_STARTUP_WARMUP_ENABLED = false;
    // Hard ceiling on the whole warmup (measured from Helix convergence): readiness opens when it expires
    // whatever the probe progress, so a slow or unreachable server cannot stall a rolling restart. Sized so
    // the minIterations floor is actually reachable on a constrained/TLS broker (~1000 serial probes take
    // ~20-25s there) -- the budget is the safety cap, not the normal exit. A healthy broker reaches the
    // floor and serves well before this; only a genuinely slow one runs to the cap.
    public static final String CONFIG_OF_BROKER_STARTUP_WARMUP_BUDGET_MS = "pinot.broker.startup.warmup.budgetMs";
    public static final long DEFAULT_BROKER_STARTUP_WARMUP_BUDGET_MS = 30_000L;
    // Minimum number of successful probe queries before warmup declares the broker warm. This is a depth
    // floor, not a latency guess: enough probe invocations to drive the query path's JIT to its top tier.
    // Warmup exits when this many probes have run OR the budget expires -- whichever comes first. The probe
    // is always the static `SELECT * FROM "<t>" LIMIT 1` over a set-cover of tables spanning every server.
    public static final String CONFIG_OF_BROKER_STARTUP_WARMUP_MIN_ITERATIONS =
        "pinot.broker.startup.warmup.minIterations";
    public static final int DEFAULT_BROKER_STARTUP_WARMUP_MIN_ITERATIONS = 1000;
    // Number of probe queries fired concurrently per round. Serial (1) warms the serve path; a higher value
    // additionally warms the concurrency step (channel-lock contention, concurrent scatter/gather/reduce)
    // that the first real traffic burst hits. Default 1 (serial); raise it to warm closer to the expected
    // burst.
    public static final String CONFIG_OF_BROKER_STARTUP_WARMUP_CONCURRENCY =
        "pinot.broker.startup.warmup.concurrency";
    public static final int DEFAULT_BROKER_STARTUP_WARMUP_CONCURRENCY = 1;
    // When enabled, once Helix converges at startup the broker opens a Netty channel to every (server,
    // table type) it routes to -- including the TLS handshake when broker->server TLS is on -- so the
    // first real query does not pay the blocking connect on its critical path. Runs on a background
    // thread and is bounded by CONFIG_OF_BROKER_STARTUP_PRECONNECT_TIMEOUT_MS; channels that do not make
    // it fall back to the lazy path. On by default; set to false to restore the pure lazy-connect path,
    // whose behaviour is then unchanged.
    public static final String CONFIG_OF_BROKER_STARTUP_PRECONNECT_ENABLED =
        "pinot.broker.startup.preconnect.enabled";
    public static final boolean DEFAULT_BROKER_STARTUP_PRECONNECT_ENABLED = true;
    // Upper bound on the whole pre-connect step so a slow or unreachable server cannot delay it
    // indefinitely; channels not connected within the budget fall back to the lazy path.
    public static final String CONFIG_OF_BROKER_STARTUP_PRECONNECT_TIMEOUT_MS =
        "pinot.broker.startup.preconnect.timeoutMs";
    public static final long DEFAULT_BROKER_STARTUP_PRECONNECT_TIMEOUT_MS = 30_000L;
    public static final String CONFIG_OF_ENABLE_QUERY_LIMIT_OVERRIDE = "pinot.broker.enable.query.limit.override";

    // Config for number of threads to use for Broker reduce-phase.
    public static final String CONFIG_OF_MAX_REDUCE_THREADS_PER_QUERY = "pinot.broker.max.reduce.threads.per.query";
    public static final int DEFAULT_MAX_REDUCE_THREADS_PER_QUERY =
        Math.max(1, Math.min(10, Runtime.getRuntime().availableProcessors() / 2));
    // Same logic as CombineOperatorUtils

    // Config for Jersey ThreadPoolExecutorProvider.
    // By default, Jersey uses the default unbounded thread pool to process queries.
    // By enabling it, BrokerManagedAsyncExecutorProvider will be used to create a bounded thread pool.
    public static final String CONFIG_OF_ENABLE_BOUNDED_JERSEY_THREADPOOL_EXECUTOR =
        "pinot.broker.enable.bounded.jersey.threadpool.executor";
    public static final boolean DEFAULT_ENABLE_BOUNDED_JERSEY_THREADPOOL_EXECUTOR = false;
    // Default capacities for the bounded thread pool
    public static final String CONFIG_OF_JERSEY_THREADPOOL_EXECUTOR_MAX_POOL_SIZE =
        "pinot.broker.jersey.threadpool.executor.max.pool.size";
    public static final int DEFAULT_JERSEY_THREADPOOL_EXECUTOR_MAX_POOL_SIZE =
        Runtime.getRuntime().availableProcessors() * 2;
    public static final String CONFIG_OF_JERSEY_THREADPOOL_EXECUTOR_CORE_POOL_SIZE =
        "pinot.broker.jersey.threadpool.executor.core.pool.size";
    public static final int DEFAULT_JERSEY_THREADPOOL_EXECUTOR_CORE_POOL_SIZE =
        Runtime.getRuntime().availableProcessors() * 2;
    public static final String CONFIG_OF_JERSEY_THREADPOOL_EXECUTOR_QUEUE_SIZE =
        "pinot.broker.jersey.threadpool.executor.queue.size";
    public static final int DEFAULT_JERSEY_THREADPOOL_EXECUTOR_QUEUE_SIZE = Integer.MAX_VALUE;

    // Configs for broker reduce on group-by queries (only apply to SSE)
    public static final String CONFIG_OF_BROKER_GROUPBY_TRIM_THRESHOLD = "pinot.broker.groupby.trim.threshold";
    public static final int DEFAULT_BROKER_GROUPBY_TRIM_THRESHOLD = 1_000_000;
    public static final String CONFIG_OF_BROKER_MIN_GROUP_TRIM_SIZE = "pinot.broker.min.group.trim.size";
    public static final int DEFAULT_BROKER_MIN_GROUP_TRIM_SIZE = 5000;
    public static final String CONFIG_OF_BROKER_MIN_INITIAL_INDEXED_TABLE_CAPACITY =
        "pinot.broker.min.init.indexed.table.capacity";
    public static final int DEFAULT_BROKER_MIN_INITIAL_INDEXED_TABLE_CAPACITY = 128;

    // Config for enabling group trim for MSE group-by queries. When group trim is enabled, there are 3 levels of
    // trimming: segment level (shared with SSE, disabled by default), leaf stage level (shared with SSE, enabled by
    // default), intermediate stage level (enabled by default). The group trim behavior for each level is configured on
    // the server side.
    public static final String CONFIG_OF_MSE_ENABLE_GROUP_TRIM = "pinot.broker.mse.enable.group.trim";
    public static final boolean DEFAULT_MSE_ENABLE_GROUP_TRIM = false;

    public static final String CONFIG_OF_MSE_MAX_SERVER_QUERY_THREADS = "pinot.broker.mse.max.server.query.threads";
    public static final int DEFAULT_MSE_MAX_SERVER_QUERY_THREADS = -1;
    public static final String CONFIG_OF_MSE_MAX_SERVER_QUERY_THREADS_EXCEED_STRATEGY =
        "pinot.broker.mse.max.server.query.threads.exceed.strategy";
    public static final String DEFAULT_MSE_MAX_SERVER_QUERY_THREADS_EXCEED_STRATEGY = "WAIT";

    // Configure the request handler type used by broker to handler inbound query request.
    // NOTE: the request handler type refers to the communication between Broker and Server.
    public static final String BROKER_REQUEST_HANDLER_TYPE = "pinot.broker.request.handler.type";
    public static final String NETTY_BROKER_REQUEST_HANDLER_TYPE = "netty";
    public static final String GRPC_BROKER_REQUEST_HANDLER_TYPE = "grpc";
    public static final String DEFAULT_BROKER_REQUEST_HANDLER_TYPE = NETTY_BROKER_REQUEST_HANDLER_TYPE;

    public static final String BROKER_TLS_PREFIX = "pinot.broker.tls";
    public static final String BROKER_NETTY_PREFIX = "pinot.broker.netty";
    public static final String BROKER_NETTYTLS_ENABLED = "pinot.broker.nettytls.enabled";
    //Set to true to load all services tagged and compiled with hk2-metadata-generator. Default to False
    public static final String BROKER_SERVICE_AUTO_DISCOVERY = "pinot.broker.service.auto.discovery";

    public static final String DISABLE_GROOVY = "pinot.broker.disable.query.groovy";
    public static final boolean DEFAULT_DISABLE_GROOVY = true;

    /// Rewrite potential expensive functions to their approximation counterparts, in both query engines:
    /// - DISTINCT_COUNT and COUNT(DISTINCT) -> DISTINCT_COUNT_SMART_HLL
    /// - PERCENTILE -> PERCENTILE_SMART_TDIGEST
    ///
    /// The rewritten functions stay exact until an accumulator exceeds their conversion threshold, so this bounds
    /// server memory without changing the answer for low-cardinality inputs.
    ///
    /// Settable in the broker conf, read once at startup, or in the Helix cluster config, which wins and which
    /// brokers pick up without a restart. Both are defaults: the `useApproximateFunction` query option overrides
    /// them, and so does `QueryConfig.useApproximateFunction`, though only in the single-stage engine, because a
    /// multi-stage query can span tables and so resolves the setting before it knows the table set.
    public static final String USE_APPROXIMATE_FUNCTION = "pinot.broker.use.approximate.function";
    public static final boolean DEFAULT_USE_APPROXIMATE_FUNCTION = false;

    /// Parameters passed verbatim as the trailing argument of the calls the rewrite produces, for example
    /// `threshold=10000;log2m=12;dictThreshold=10000` and `threshold=1000;compression=100`. Empty means no argument
    /// is added, so the aggregation function defaults apply. The two functions reject each other's parameter names,
    /// hence one key each.
    ///
    /// Before conversion a group holds up to `threshold` values; after it, a sketch whose registers are allocated
    /// eagerly, around 2.7 KB at `log2m=12`. A low threshold therefore trades raw values for sketches and can raise
    /// group-by memory rather than lower it, so size `threshold` together with `log2m` or `compression` and with
    /// `pinot.server.query.executor.num.groups.limit` rather than in isolation.
    public static final String APPROXIMATE_FUNCTION_DISTINCT_COUNT_PARAMS =
        "pinot.broker.approximate.function.distinct.count.params";
    public static final String APPROXIMATE_FUNCTION_PERCENTILE_PARAMS =
        "pinot.broker.approximate.function.percentile.params";
    public static final String DEFAULT_APPROXIMATE_FUNCTION_PARAMS = "";

    public static final String CONTROLLER_URL = "pinot.broker.controller.url";

    public static final String CONFIG_OF_BROKER_REQUEST_CLIENT_IP_LOGGING = "pinot.broker.request.client.ip.logging";

    // TODO: Support populating clientIp for GrpcRequestIdentity.
    public static final boolean DEFAULT_BROKER_REQUEST_CLIENT_IP_LOGGING = false;

    public static final String CONFIG_OF_LOGGER_ROOT_DIR = "pinot.broker.logger.root.dir";
    public static final String CONFIG_OF_SWAGGER_BROKER_ENABLED = "pinot.broker.swagger.enabled";
    public static final boolean DEFAULT_SWAGGER_BROKER_ENABLED = true;
    public static final String CONFIG_OF_ENABLE_THREAD_CPU_TIME_MEASUREMENT =
        "pinot.broker.instance.enableThreadCpuTimeMeasurement";
    public static final String CONFIG_OF_ENABLE_THREAD_ALLOCATED_BYTES_MEASUREMENT =
        "pinot.broker.instance.enableThreadAllocatedBytesMeasurement";
    public static final boolean DEFAULT_ENABLE_THREAD_CPU_TIME_MEASUREMENT = false;
    public static final boolean DEFAULT_THREAD_ALLOCATED_BYTES_MEASUREMENT = false;
    public static final String CONFIG_OF_BROKER_RESULT_REWRITER_CLASS_NAMES =
        "pinot.broker.result.rewriter.class.names";

    public static final String CONFIG_OF_ENABLE_PARTITION_METADATA_MANAGER =
        "pinot.broker.enable.partition.metadata.manager";
    public static final boolean DEFAULT_ENABLE_PARTITION_METADATA_MANAGER = true;

    public static final String CONFIG_OF_ROUTING_ASSIGNMENT_CHANGE_PROCESS_PARALLELISM =
        "pinot.broker.routing.assignment.change.process.parallelism";
    public static final int DEFAULT_ROUTING_ASSIGNMENT_CHANGE_PROCESS_PARALLELISM =
        Runtime.getRuntime().availableProcessors();

    /// When enabled, the broker's spectator Helix managers read table ideal states and external views with a
    /// compact streaming deserializer. It decompresses and parses the znode in one pass, interns instance and
    /// segment names, and shares identical instance-state maps. The broker resource keeps the default Helix
    /// deserializer. Takes effect on broker start.
    public static final String CONFIG_OF_ROUTING_COMPACT_ASSIGNMENT_READER_ENABLED =
        "pinot.broker.routing.compact.assignment.reader.enabled";
    public static final boolean DEFAULT_ROUTING_COMPACT_ASSIGNMENT_READER_ENABLED = false;

    // When enabled, the broker will set a query option to ignore SERVER_SEGMENT_MISSING errors from servers.
    // This is useful to tolerate short windows where routing has not yet reflected recently deleted segments.
    public static final String CONFIG_OF_IGNORE_MISSING_SEGMENTS =
        "pinot.broker.query.ignore.missing.segments";
    public static final boolean DEFAULT_IGNORE_MISSING_SEGMENTS = false;

    /// Default flush threshold for the streaming group-by leaf-stage operator on MSE. When positive, the broker
    /// injects this value as the `streamingGroupByFlushThreshold` query option for MSE queries that do not already
    /// specify it, opting the cluster into the streaming group-by behavior by default. Setting the query option
    /// explicitly (including to `0` to disable) always wins over the broker default.
    public static final String CONFIG_OF_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD =
        "pinot.broker.mse.streaming.group.by.flush.threshold";
    public static final int DEFAULT_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD = -1;

    /// Default flush threshold for the streaming distinct leaf-stage operator on MSE. When positive, the broker
    /// injects this value as the `streamingDistinctFlushThreshold` query option for MSE queries that do not already
    /// specify it, opting the cluster into the streaming distinct behavior by default. Setting the query option
    /// explicitly (including to `0` to disable) always wins over the broker default.
    ///
    /// See [Request.QueryOptionKey#STREAMING_DISTINCT_FLUSH_THRESHOLD] for the conditions a query must meet before
    /// the threshold takes effect; queries that do not meet them are unaffected by this default.
    public static final String CONFIG_OF_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD =
        "pinot.broker.mse.streaming.distinct.flush.threshold";
    public static final int DEFAULT_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD = -1;

    // Whether to infer partition hint by default or not.
    // This value can always be overridden by INFER_PARTITION_HINT query option
    public static final String CONFIG_OF_INFER_PARTITION_HINT = "pinot.broker.multistage.infer.partition.hint";
    public static final boolean DEFAULT_INFER_PARTITION_HINT = false;

    /// The default spool mode of the multistage query engine: `off`, `auto` or `on`. `false` and `no` are aliases of
    /// `off`, and `true` and `yes` are aliases of `on`.
    ///
    /// - `off` never shares a stage between consumers.
    /// - `auto` shares a stage only when the planner can prove that the sharing cannot block the query.
    /// - `on` shares every equivalent stage that the planner supports, without that safety check.
    ///
    /// Only the default planner applies spools. With [Request.QueryOptionKey#USE_PHYSICAL_OPTIMIZER] the mode is
    /// ignored.
    ///
    /// This value can always be overridden by [Request.QueryOptionKey#USE_SPOOLS] query option
    public static final String CONFIG_OF_SPOOLS = "pinot.broker.multistage.spools";
    public static final String DEFAULT_SPOOLS_MODE = "auto";

    /// Whether the multistage query engine prunes unused input (passthrough) columns - notably the unnested source
    /// array - from the UNNEST output by default. This value can always be overridden by the
    /// [Request.QueryOptionKey#UNNEST_COLUMN_PRUNING] query option. Keep it disabled until all servers support
    /// it (a broker emitting the smaller UNNEST schema cannot be honored by an un-upgraded server).
    public static final String CONFIG_OF_UNNEST_COLUMN_PRUNING = "pinot.broker.multistage.unnest.column.pruning";
    public static final boolean DEFAULT_UNNEST_COLUMN_PRUNING = false;

    /// Whether to only use servers for leaf stages as the workers for the intermediate stages.
    /// This value can always be overridden by [Request.QueryOptionKey#USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE].
    public static final String CONFIG_OF_USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE =
        "pinot.broker.mse.use.leaf.server.for.intermediate.stage";
    public static final boolean DEFAULT_USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE = false;

    /// Cluster-level default for stream-mode stats reporting. When `true` the broker opens a
    /// `SubmitWithStream` bidi RPC for every multi-stage query instead of the legacy unary Submit, enabling
    /// reliable per-operator stats delivery even on the error path. Individual queries may override this default
    /// via the [Request.QueryOptionKey#STREAM_STATS] query option. Requires all servers to
    /// implement the `SubmitWithStream` RPC; enabling it on a mixed-version cluster will cause query failures.
    public static final String CONFIG_OF_STREAM_STATS = "pinot.broker.mse.stream.stats";
    public static final boolean DEFAULT_STREAM_STATS = false;

    /// Best-effort wait window (ms) the broker spends draining out-of-band per-stage stats after the result mailbox
    /// has finished, in stream-stats mode. Bounded by the query's remaining deadline. A larger value yields more
    /// complete stats when some stage is slow to report, at the cost of up to this much added latency on a query
    /// whose results are already in hand. Applies only to the `SubmitWithStream` stats path.
    public static final String CONFIG_OF_STREAM_STATS_DRAIN_MS = "pinot.broker.mse.stream.stats.drain.ms";
    public static final long DEFAULT_STREAM_STATS_DRAIN_MS = 50L;

    /// Whether a multi-stage query ships its leaf-stage segment lists as native protobuf fields of the worker
    /// metadata, which skips a JSON encode per leaf-stage worker on the broker and a JSON parse per worker on the
    /// server, instead of the legacy JSON string custom property.
    ///
    /// Ships disabled, and must stay disabled until every server the broker dispatches to runs a version that
    /// understands the proto fields, including the servers of remote clusters when multi-cluster routing is used: an
    /// older server finds no segments under them, concludes the worker is not a leaf-stage worker and fails the leaf
    /// stage. Turn it on once the rolling upgrade has finished.
    ///
    /// Read from cluster config as well as from the static broker config, cluster config winning and taking effect on
    /// the next query, so it can be turned on, and off again, without restarting the brokers. Anything in cluster
    /// config other than `true` — the key cleared, or a value that is not a boolean — disables it.
    public static final String CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST = "pinot.broker.mse.enable.proto.segment.list";
    public static final boolean DEFAULT_MSE_ENABLE_PROTO_SEGMENT_LIST = false;

    // TODO: Remove this config after release 1.7.0, and always send these segments as optional segments. The servers
    //   understand optional segments since release 1.7.0.
    /// Whether a replicated leaf stage of a multi-stage query (the scan of a table hinted `is_replicated`, which every
    /// worker scans in full) sends the new segments that are not online on all of their servers yet as optional
    /// segments. A server queries the optional segments it has loaded and skips the others, while a regular segment
    /// it has not loaded fails the query.
    ///
    /// Ships disabled, and must stay disabled until every server the broker dispatches to runs release 1.7.0 or later:
    /// an older server ignores the optional segments, so it skips these segments even when it has loaded them. When
    /// disabled, these segments are sent as regular segments.
    public static final String CONFIG_OF_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS =
        "pinot.broker.mse.enable.replicated.leaf.optional.segments";
    public static final boolean DEFAULT_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS = false;

    public static final String CONFIG_OF_USE_FIXED_REPLICA = "pinot.broker.use.fixed.replica";
    public static final boolean DEFAULT_USE_FIXED_REPLICA = false;

    // Broker config indicating the maximum serialized response size across all servers for a query. This value is
    // equally divided across all servers processing the query.
    // The value can be in human readable format (e.g. '200K', '200KB', '0.2MB') or in raw bytes (e.g. '200000').
    public static final String CONFIG_OF_MAX_QUERY_RESPONSE_SIZE_BYTES = "pinot.broker.max.query.response.size.bytes";

    // Broker config indicating the maximum length of the serialized response per server for a query.
    // If both "server.response.size" and "query.response.size" are set, then the "server.response.size" takes
    // precedence over "query.response.size" (i.e., "query.response.size" will be ignored).
    public static final String CONFIG_OF_MAX_SERVER_RESPONSE_SIZE_BYTES = "pinot.broker.max.server.response.size.bytes";

    public static final String CONFIG_OF_NEW_SEGMENT_EXPIRATION_SECONDS = "pinot.broker.new.segment.expiration.seconds";
    public static final long DEFAULT_VALUE_OF_NEW_SEGMENT_EXPIRATION_SECONDS = TimeUnit.MINUTES.toSeconds(5);

    // If this config is set to true, the broker will check every query executed using the v1 query engine and attempt
    // to determine whether the query could have successfully been run on the v2 / multi-stage query engine. If not,
    // a counter metric will be incremented - if this counter remains 0 during regular query workload execution, it
    // signals that users can potentially migrate their query workload to the multistage query engine.
    public static final String CONFIG_OF_BROKER_ENABLE_MULTISTAGE_MIGRATION_METRIC =
        "pinot.broker.enable.multistage.migration.metric";
    public static final boolean DEFAULT_ENABLE_MULTISTAGE_MIGRATION_METRIC = false;
    public static final String CONFIG_OF_BROKER_ENABLE_DYNAMIC_FILTERING_SEMI_JOIN =
        "pinot.broker.enable.dynamic.filtering.semijoin";
    public static final boolean DEFAULT_ENABLE_DYNAMIC_FILTERING_SEMI_JOIN = true;

    /// Whether to use physical optimizer by default.
    /// This value can always be overridden by [Request.QueryOptionKey#USE_PHYSICAL_OPTIMIZER] query option
    public static final String CONFIG_OF_USE_PHYSICAL_OPTIMIZER = "pinot.broker.multistage.use.physical.optimizer";
    public static final boolean DEFAULT_USE_PHYSICAL_OPTIMIZER = false;

    /// Whether to use lite mode by default.
    /// This value can always be overridden by [Request.QueryOptionKey#USE_LITE_MODE] query option
    public static final String CONFIG_OF_USE_LITE_MODE = "pinot.broker.multistage.use.lite.mode";
    public static final boolean DEFAULT_USE_LITE_MODE = false;

    /// Whether to run in broker by default.
    /// This value can always be overridden by [Request.QueryOptionKey#RUN_IN_BROKER] query option
    public static final String CONFIG_OF_RUN_IN_BROKER = "pinot.broker.multistage.run.in.broker";
    public static final boolean DEFAULT_RUN_IN_BROKER = true;

    /// Whether to use broker pruning by default on the physical optimizer path.
    /// This value can always be overridden by [Request.QueryOptionKey#USE_BROKER_PRUNING] query option
    public static final String CONFIG_OF_USE_BROKER_PRUNING = "pinot.broker.multistage.use.broker.pruning";
    public static final boolean DEFAULT_USE_BROKER_PRUNING = true;

    /// Whether to use broker pruning by default on the logical planner (non-physical-optimizer) path.
    /// This value can always be overridden by [Request.QueryOptionKey#USE_BROKER_PRUNING] query option.
    /// Separated from [#CONFIG_OF_USE_BROKER_PRUNING] so the two paths can be rolled out independently; both
    /// default to enabled now that all logical-planner leaf paths (non-partitioned, partitioned, logical tables)
    /// support broker pruning. Actual pruning still requires segment pruners to be configured on the table.
    ///
    /// On a colocated join this governs more than which segments are dispatched: a partition class that every member
    /// of the colocated group prunes away is dropped from the group's shared class list, so the leaves and the stages
    /// derived from them run fewer workers and the query is dispatched to fewer servers. Turning it off restores one
    /// worker per populated class.
    public static final String CONFIG_OF_LOGICAL_PLANNER_USE_BROKER_PRUNING =
        "pinot.broker.multistage.logical.planner.use.broker.pruning";
    public static final boolean DEFAULT_LOGICAL_PLANNER_USE_BROKER_PRUNING = true;

    /// Default server stage limit for lite mode queries.
    /// This value can always be overridden by [Request.QueryOptionKey#LITE_MODE_LEAF_STAGE_LIMIT] query option
    public static final String CONFIG_OF_LITE_MODE_LEAF_STAGE_LIMIT =
        "pinot.broker.multistage.lite.mode.leaf.stage.limit";
    public static final int DEFAULT_LITE_MODE_LEAF_STAGE_LIMIT = 100_000;

    /// When fan-out adjusted limit is enabled for lite-mode, Pinot will divide the limit set in the leaf stage
    /// with the number of workers executing the leaf stage. This value can always be overridden by
    /// [Request.QueryOptionKey#LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT] query option.
    public static final String CONFIG_OF_LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT =
        "pinot.broker.multistage.lite.mode.leaf.stage.fanOutAdjustedLimit";
    public static final int DEFAULT_LITE_MODE_LEAF_STAGE_FAN_OUT_ADJUSTED_LIMIT = -1;

    /// Whether to enable JOIN queries when MSE Lite mode is enabled. By default joins are enabled
    /// in lite mode unless explicitly disabled. This value cannot be overridden by query option.
    public static final String CONFIG_OF_LITE_MODE_ENABLE_JOINS =
        "pinot.broker.multistage.lite.mode.enable.joins";
    public static final boolean DEFAULT_LITE_MODE_ENABLE_JOINS = true;


    // Config for default hash function used in KeySelector for data shuffling
    public static final String CONFIG_OF_BROKER_DEFAULT_HASH_FUNCTION = "pinot.broker.multistage.default.hash.function";
    public static final String DEFAULT_BROKER_DEFAULT_HASH_FUNCTION = "absHashCode";

    // Config for default single pool segments metric
    public static final String CONFIG_OF_BROKER_ENABLE_SINGLE_POOL_SEGMENTS_METRIC =
        "pinot.broker.enable.single.pool.segments.metric";
    public static final boolean DEFAULT_ENABLE_SINGLE_POOL_SEGMENTS_METRIC = false;

    // When the server instance's pool field is null or the pool contains multi distinguished group value, the broker
    // would set the pool to -1 in the routing table for that server.
    public static final int FALLBACK_POOL_ID = -1;
    // Admin API port for broker, to be used admin operations.
    public static final String CONFIG_OF_BROKER_ADMIN_API_PORT = "pinot.broker.adminapi.port";

    public static final String CONFIG_OF_BROKER_QUERY_ENABLE_AUTO_REWRITE_AGGREGATION_TYPE =
        "pinot.broker.query.enable.auto.rewrite.aggregation.type";
    /// Default of the [Request.QueryOptionKey#INFER_ANY_VALUE_TYPE] query option, read from the broker conf and, live,
    /// from the cluster config.
    public static final String CONFIG_OF_BROKER_QUERY_INFER_ANY_VALUE_TYPE = "pinot.broker.query.infer.any.value.type";
    public static final boolean DEFAULT_BROKER_QUERY_INFER_ANY_VALUE_TYPE = false;

    /// Config for sort exchange copy threshold in multi-stage engine.
    ///
    /// When there is an `order by X limit Y` clause in the query, during the distributed execution
    /// we have to perform a sort exchange to gather the top Y rows from all the workers.
    /// This can be optimized by having each upstream send only the top Y rows to the downstream.
    ///
    /// We only apply this optimization when Y is small smaller than the value of this property.
    /// The default value is a heuristic value which may change from Pinot version to version.
    public static final String CONFIG_OF_SORT_EXCHANGE_COPY_THRESHOLD =
        "pinot.broker.multistage.sort.exchange.copy.threshold";
    // TODO: Change this default to something very high, as this _optimnization_ is usually not beneficial.
    public static final int DEFAULT_SORT_EXCHANGE_COPY_THRESHOLD = 10_000;

    /// Config for the smallest IN list that the multi-stage planner hides from Calcite's optimizer.
    ///
    /// Calcite keeps an IN list as one `SEARCH` call over a sorted range set. Many planner rules and metadata
    /// handlers rebuild that range set every time they touch the predicate, so planning time grows with the list size
    /// times the number of touches. IN lists (and `OR` chains of equalities in a filter) with at least this many values
    /// are sealed into an opaque predicate during optimization and restored afterwards.
    ///
    /// Predicates in the same filter or join condition still fold into the list first, as without sealing. Sealed lists
    /// lose Calcite's value-level reasoning across plan nodes: a predicate that a rule moves next to a sealed list on
    /// the same column is not merged into it. Null checks keep their meaning: without null handling, Calcite cannot see
    /// into Pinot's `IS NULL` and `IS NOT NULL` operators, and with null handling the servers apply SQL null semantics.
    ///
    /// A value of 0 or less disables sealing. Planning outside the broker's multi-stage request handler (for example
    /// for the controller `/sql` endpoint) does not read this broker config and uses the default. The query option
    /// works everywhere.
    public static final String CONFIG_OF_SEALED_IN_LIST_THRESHOLD = "pinot.broker.multistage.sealed.in.list.threshold";
    /// Same as the default of Calcite's `SqlToRelConverter.Config#getInSubQueryThreshold()`: the size from which
    /// Calcite itself stops treating an IN list as a scalar predicate.
    public static final int DEFAULT_SEALED_IN_LIST_THRESHOLD = 20;

    /// Whether the multi-stage engine resolves a simple name in `GROUP BY` to a `SELECT` alias before a column of the
    /// same name. Calcite 1.42 (CALCITE-7052) resolves the column first, as MySQL and PostgreSQL do. Before that, Pinot
    /// resolved the alias first. Enable this to keep the old behavior for queries such as
    /// `SELECT CASE WHEN c = 'a' THEN 'x' ELSE c END AS c, COUNT(*) FROM t GROUP BY c`.
    ///
    /// This value can always be overridden by the [Request.QueryOptionKey#PREFER_SELECT_ALIAS_IN_GROUP_BY] query
    /// option. Planning outside the broker's multi-stage request handler does not read this broker config and uses
    /// the default. The query option works everywhere. The controller `/sql` endpoint compiles a query only to find
    /// its tables: when a `GROUP BY` name that matches an alias and a column makes that compile fail, it retries with
    /// the option set and lets the broker decide.
    public static final String CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY =
        "pinot.broker.multistage.prefer.select.alias.in.group.by";
    public static final boolean DEFAULT_PREFER_SELECT_ALIAS_IN_GROUP_BY = false;

    public static class Request {
      public static final String SQL = "sql";
      public static final String SQL_V1 = "sqlV1";
      public static final String SQL_V2 = "sqlV2";
      public static final String TRACE = "trace";
      public static final String QUERY_OPTIONS = "queryOptions";
      public static final String LANGUAGE = "language";
      public static final String QUERY = "query";

      public static class QueryOptionKey {
        public static final String TIMEOUT_MS = "timeoutMs";
        /// Per-query override of [CommonConstants.Broker#USE_APPROXIMATE_FUNCTION], outranking both the table config
        /// and the cluster or broker default. `false` forces exact results, `true` opts one expensive query in.
        public static final String USE_APPROXIMATE_FUNCTION = "useApproximateFunction";
        /// Broker-internal marker set on the rewritten server-side PinotQuery after a FULL_REWRITE
        /// materialized-view rewrite. Read by BrokerReduceService to distinguish MV-rewritten
        /// queries from gapfill / future federated paths without relying on a brittle structural
        /// heuristic (different table names on user vs. server BrokerRequest).
        /// Not a user-facing option.
        public static final String MATERIALIZED_VIEW_REWRITE = "materializedViewRewrite";
        /// User-facing per-query switch. Default `true`. When set to `false`, the broker
        /// skips all materialized-view rewrite for this query and routes to the base table. Safe to
        /// expose: disabling only forgoes an optimization and never changes results. Distinct from
        /// the broker-internal [#MATERIALIZED_VIEW_REWRITE] marker (which is stripped from
        /// user input); this option is honored from user input. The MV minion executor additionally
        /// forces it to `false` for its materialization query by passing it as gRPC request
        /// metadata, which the broker applies as an override after parsing (see BrokerGrpcServer) —
        /// so the materialization query is never rewritten back onto an MV even if its (user-authored)
        /// SQL sets this option.
        public static final String ENABLE_MATERIALIZED_VIEW_REWRITE = "enableMaterializedViewRewrite";
        public static final String EXTRA_PASSIVE_TIMEOUT_MS = "extraPassiveTimeoutMs";
        public static final String SKIP_UPSERT = "skipUpsert";
        public static final String SKIP_UPSERT_VIEW = "skipUpsertView";
        public static final String UPSERT_VIEW_FRESHNESS_MS = "upsertViewFreshnessMs";
        /// Default `false` (queryable docs, tombstones excluded). When `true`, skips the delete/tombstone
        /// exclusion so rows deleted via `deleteRecordColumn` are included.
        public static final String SKIP_UPSERT_DELETE = "skipUpsertDelete";
        public static final String USE_STAR_TREE = "useStarTree";
        /// When true, use index-based distinct operators when applicable. This enables both
        /// JsonIndexDistinctOperator (for JSON columns) and InvertedIndexDistinctOperator
        /// (for dictionary + inverted index columns with cost heuristic).
        public static final String USE_INDEX_BASED_DISTINCT_OPERATOR = "useIndexBasedDistinctOperator";
        /// Cost ratio for the inverted-index-based distinct heuristic. The inverted index path is chosen when
        /// dictionaryCardinality \* costRatio <= filteredDocCount. Default is cardinality-dependent:
        /// 30 for dictCard <= 1K, 10 for dictCard <= 10K, 6 for dictCard > 10K.
        public static final String INVERTED_INDEX_DISTINCT_COST_RATIO = "invertedIndexDistinctCostRatio";
        /// When true, `JsonIndexDistinctOperator` skips missing-path handling — it does not add a 4-arg default
        /// value, does not add null (even when `nullHandling` is enabled), and does not throw `Illegal Json Path`.
        /// The result is purely the distinct values produced by the JSON-index lookup (filtered by the optional
        /// 5-arg `jsonFilterExpression` and intersected with the `WHERE`-clause filter).
        public static final String JSON_INDEX_DISTINCT_SKIP_MISSING_PATH = "jsonIndexDistinctSkipMissingPath";
        public static final String SCAN_STAR_TREE_NODES = "scanStarTreeNodes";
        public static final String ROUTING_OPTIONS = "routingOptions";
        public static final String TABLE_SAMPLER = "sampler";
        public static final String USE_SCAN_REORDER_OPTIMIZATION = "useScanReorderOpt";
        public static final String MAX_EXECUTION_THREADS = "maxExecutionThreads";
        public static final String COLLECT_GC_STATS = "collectGCStats";
        public static final String QUERY_HASH = "queryHash";

        // For group-by queries with order-by clause, the tail groups are trimmed off to reduce the memory footprint. To
        // ensure the accuracy of the result, {@code max(limit * 5, minTrimSize)} groups are retained. When
        // {@code minTrimSize} is non-positive, trim is disabled.
        //
        // Caution:
        // Setting trim size to non-positive value (disable trim) or large value gives more accurate result, but can
        // potentially cause higher memory pressure.
        //
        // Trim can be applied in the following stages:
        // - Segment level: after getting the segment level results, before merging them into server level results.
        // - Server level: while merging the segment level results into server level results.
        // - Broker level: while merging the server level results into broker level results. (SSE only)
        // - MSE intermediate stage (MSE only)

        public static final String MIN_SEGMENT_GROUP_TRIM_SIZE = "minSegmentGroupTrimSize";
        public static final String MIN_SERVER_GROUP_TRIM_SIZE = "minServerGroupTrimSize";
        public static final String MIN_BROKER_GROUP_TRIM_SIZE = "minBrokerGroupTrimSize";
        public static final String MSE_MIN_GROUP_TRIM_SIZE = "mseMinGroupTrimSize";

        /// For GROUP BY GROUPING SETS / ROLLUP / CUBE using base aggregation (see
        /// [#GROUPING_SETS_BASE_AGGREGATION]) WITH an ORDER BY: after deriving the grouping sets on the server,
        /// keep `max(5 * LIMIT, this value)` groups WITHIN each grouping set (a per-set top-K bucketed by the
        /// $groupingId discriminator, so a global top-K can never starve a low-magnitude set such as the grand
        /// total). Like [#MIN_SERVER_GROUP_TRIM_SIZE], the value is a MINIMUM per-set keep, not an exact cap.
        /// This bounds each server's derived output for high-cardinality unions at the cost of an approximate
        /// top-K (a group ranked below the keep on one server may still be globally in the top-K once servers
        /// merge); when it drops groups, the response is flagged as trimmed. The broker still applies the final
        /// ORDER BY + LIMIT across all sets. Non-positive or unset (default) disables this per-set trim.
        /// Ignored without an ORDER BY.
        public static final String GROUPING_SETS_MIN_SERVER_TRIM_SIZE = "groupingSetsMinServerTrimSize";

        // When safeTrim (ORDER BY groupKeys without HAVING clause), do sort aggregate when LIMIT is below this value
        public static final String SORT_AGGREGATE_LIMIT_THRESHOLD = "sortAggregateLimitThreshold";

        /// When safeTrim (ORDER BY groupKeys without HAVING clause),
        /// do single-threaded sort aggregate when num of segments is below this value
        public static final String SORT_AGGREGATE_SINGLE_THREADED_NUM_SEGMENTS_THRESHOLD =
            "sortAggregateSingleThreadedNumSegmentsThreshold";

        /// This will help in getting accurate and correct result for queries
        /// with group by and limit but  without order by
        public static final String ACCURATE_GROUP_BY_WITHOUT_ORDER_BY = "accurateGroupByWithoutOrderBy";

        /// Which GROUP BY queries the single-stage broker orders on all their group-by expressions before it sends
        /// them to the servers: one of [Broker.OrderByGroupKeysRewriteMode], case-insensitive. Defaults to the broker
        /// config [Broker#CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE], and to
        /// [Broker.OrderByGroupKeysRewriteMode#AUTO] when that is unset.
        public static final String ORDER_BY_GROUP_KEYS_REWRITE_MODE = "orderByGroupKeysRewriteMode";

        /// For GROUP BY GROUPING SETS / ROLLUP / CUBE: when enabled (OPT-IN, default off), each segment
        /// aggregates only the base grouping (the union of all grouping-set columns) using the regular group-by
        /// path and emits the base groups; the combine phase merges them and derives the individual grouping
        /// sets in parallel. This replaces expanding every input row into one group per grouping set, moving the
        /// per-set fan-out from O(rows) to O(base groups) and onto the multi-threaded combine. It can help when
        /// many rows collapse into few base groups with cheap-to-merge aggregations, but can regress for
        /// expensive-to-merge intermediates (sketches), which is why it is off by default.
        ///
        /// Base aggregation is used only when the instance planner can prove that the base groups and the sum of
        /// all requested grouping-set groups fit `numGroupsLimit`, using either per-segment dictionary cardinality
        /// products or the union of dictionary values across segments. Each segment's base-group estimate must
        /// also not exceed [#GROUPING_SETS_BASE_AGGREGATION_MAX_GROUPS]. If the bounds cannot be proven, the
        /// per-row expansion path is used to preserve ordering and group-limit semantics.
        public static final String GROUPING_SETS_BASE_AGGREGATION = "groupingSetsBaseAggregation";

        /// Secondary per-segment bound on the estimated base-group count (product of the union columns'
        /// dictionary cardinalities) for [#GROUPING_SETS_BASE_AGGREGATION]. Defaults to `numGroupsLimit`.
        /// Raising this value cannot bypass the instance planner's hard `numGroupsLimit` bound on all local
        /// base and derived groups. Ignored when base aggregation is disabled.
        public static final String GROUPING_SETS_BASE_AGGREGATION_MAX_GROUPS = "groupingSetsBaseAggregationMaxGroups";

        /// Number of threads used in the final reduce.
        /// This is useful for expensive aggregation functions. E.g. Funnel queries are considered as expensive
        /// aggregation functions.
        public static final String NUM_THREADS_EXTRACT_FINAL_RESULT = "numThreadsExtractFinalResult";

        /// Number of threads used in the final reduce at broker level.
        public static final String CHUNK_SIZE_EXTRACT_FINAL_RESULT = "chunkSizeExtractFinalResult";

        /// Flush threshold for streaming group-by on MSE leaf stages.
        public static final String STREAMING_GROUP_BY_FLUSH_THRESHOLD = "streamingGroupByFlushThreshold";

        /// Flush threshold for streaming distinct on MSE leaf stages. When positive, the leaf flushes its
        /// accumulated distinct values downstream once they reach this count and starts a fresh table, bounding
        /// server memory and pushing the residual de-duplication into the partitioned intermediate stage.
        ///
        /// The value is also a feature gate, so it is a silent no-op unless ALL of the following hold. Setting it
        /// produces no error and no diagnostic when they do not:
        ///
        /// - the query is a DISTINCT query (an MSE aggregate with no aggregate calls; a group-by with real
        ///   aggregations uses [#STREAMING_GROUP_BY_FLUSH_THRESHOLD] instead)
        /// - it has no ORDER BY — an ordered distinct already keeps a bounded top-LIMIT heap
        /// - the leaf-stage LIMIT is strictly greater than this threshold — a smaller LIMIT already bounds the
        ///   table and gives the early-termination short-circuit, which streaming would throw away
        /// - the leaf is not returning final results (the `is_partitioned_by_group_by_keys` and
        ///   `is_leaf_return_final_result` hints), because then no stage above the leaf is guaranteed to
        ///   de-duplicate across flush windows
        ///
        /// NOTE: This relies on a downstream stage de-duplicating the partial flushes, which is what the MSE hash
        /// exchange over the distinct columns provides. Do not set it on the gRPC streaming query path, where
        /// there is no such stage and the client would observe duplicate rows across flush windows.
        public static final String STREAMING_DISTINCT_FLUSH_THRESHOLD = "streamingDistinctFlushThreshold";

        /// Selects the streaming k-way-merge selection ORDER BY combine over sorted segments. One of
        /// [Server.SortedSelectionMergeMode] (case-insensitive); defaults to
        /// [Server#DEFAULT_SORTED_SELECTION_MERGE_MODE]. [Server.SortedSelectionMergeMode#ON] and
        /// [Server.SortedSelectionMergeMode#AUTO] are experimental.
        public static final String SORTED_SELECTION_MERGE_MODE = "sortedSelectionMergeMode";
        /// Minimum fraction of segments that must be physically sorted on the leading ORDER BY column for
        /// [Server.SortedSelectionMergeMode#AUTO] to select the streaming merge. Overrides
        /// [Server#DEFAULT_SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO].
        public static final String SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO =
            "sortedSelectionMergeAutoMinSortedRatio";
        /// Output block size (rows) for the streaming selection ORDER BY combine.
        public static final String SORTED_SELECTION_MERGE_BLOCK_SIZE = "sortedSelectionMergeBlockSize";

        public static final String NUM_REPLICA_GROUPS_TO_QUERY = "numReplicaGroupsToQuery";
        public static final String ORDERED_PREFERRED_POOLS = "orderedPreferredPools";
        public static final String USE_FIXED_REPLICA = "useFixedReplica";
        public static final String EXPLAIN_PLAN_VERBOSE = "explainPlanVerbose";
        public static final String USE_MULTISTAGE_ENGINE = "useMultistageEngine";
        /// How query options embedded in the SQL text (`SET` statements and the legacy `OPTION(...)` suffix) are
        /// handled for this request, one of `QueryOptionsUtils.SqlOptionsMode`: `ALLOW` (default) merges them with
        /// precedence over the request options, as always; `IGNORE` drops them so that only the request options
        /// apply, except that a DELETE statement carrying any fails, since its options configure it; `REJECT` fails
        /// the query when it carries any. Only honored from the request payload
        /// (`queryOptions`, gRPC metadata), never from the SQL itself, so a gateway that sets request options on
        /// behalf of its users can guarantee the query text cannot override them.
        public static final String SQL_OPTIONS_MODE = "sqlOptionsMode";
        public static final String INFER_PARTITION_HINT = "inferPartitionHint";
        public static final String ENABLE_NULL_HANDLING = "enableNullHandling";
        public static final String APPLICATION_NAME = "applicationName";
        /// The spool mode for the query: `off`, `auto` or `on` (`false`/`no` and `true`/`yes` are aliases).
        /// See [Broker#CONFIG_OF_SPOOLS].
        public static final String USE_SPOOLS = "useSpools";
        /// When true, the broker response carries a `spools` entry in `responseMetadata` that lists each spool the
        /// planner considered and whether it applied it.
        public static final String SPOOLS_FEEDBACK = "spoolsFeedback";
        public static final String USE_PHYSICAL_OPTIMIZER = "usePhysicalOptimizer";
        // When true, the multi-stage planner prunes input (passthrough) columns - notably the unnested source array -
        // from the UNNEST output when they are not referenced downstream, avoiding copying them into every exploded
        // row. Defaults to false: enabling it makes the broker emit a smaller UNNEST output schema, which an
        // un-upgraded server cannot honor, so only enable it once all servers support it.
        // NOTE: This is a no-op under usePhysicalOptimizer (the v2 path does not go through RelToPlanNodeConverter).
        public static final String UNNEST_COLUMN_PRUNING = "unnestColumnPruning";
        /// When set to true, the broker uses the long-lived `SubmitWithStream` bidi RPC to dispatch the query,
        /// receiving stage stats out-of-band as `OpChainComplete` messages instead of via mailbox EOS. The
        /// broker awaits stats completion as soon as the receiving mailbox finishes (early completion), bounded by
        /// the query's remaining timeout.
        ///
        /// When unset / false, the legacy unary `Submit` path is used and stats travel via mailbox EOS.
        ///
        /// **Mixed-version note.** All servers in the cluster must support `SubmitWithStream` when this
        /// option is enabled. Operators are responsible for setting it only after the entire fleet has been upgraded
        /// — there is no automatic fallback to the unary path. If any server returns `UNIMPLEMENTED` (or any
        /// other transport error) during dispatch, the broker cancels the query and surfaces the error to the
        /// client.
        public static final String STREAM_STATS = "streamStats";
        /// If set, changes the explain behavior in multi-stage engine.
        ///
        /// `true` means to ask servers for the physical plan while false means to just use logical plan.
        ///
        /// Use false in order to mimic behavior of Pinot 1.2.0 and previous.
        public static final String EXPLAIN_ASKING_SERVERS = "explainAskingServers";

        // Can be applied to aggregation and group-by queries to ask servers to directly return final results instead of
        // intermediate results for aggregations.
        public static final String SERVER_RETURN_FINAL_RESULT = "serverReturnFinalResult";
        // Can be applied to group-by queries to ask servers to directly return final results instead of intermediate
        // results for aggregations. Different from SERVER_RETURN_FINAL_RESULT, this option should be used when the
        // group key is not server partitioned, but the aggregated values are server partitioned. When this option is
        // used, server will return final results, but won't directly trim the result to the query limit.
        public static final String SERVER_RETURN_FINAL_RESULT_KEY_UNPARTITIONED =
            "serverReturnFinalResultKeyUnpartitioned";

        // Reorder scan based predicates based on cardinality and number of selected values
        public static final String AND_SCAN_REORDERING = "AndScanReordering";

        // Per-query override of Server.AndRestrictionPushdownMode: ALWAYS, NEVER or AUTO
        public static final String AND_RESTRICTION_PUSHDOWN_MODE = "andRestrictionPushdownMode";
        public static final String SKIP_INDEXES = "skipIndexes";

        // Query option key used to trace rule productions
        public static final String TRACE_RULE_PRODUCTIONS = "traceRuleProductions";

        // Query option key used to skip a given set of rules
        public static final String SKIP_PLANNER_RULES = "skipPlannerRules";

        // Query option key used to enable a given set of defaultly disabled rules
        public static final String USE_PLANNER_RULES = "usePlannerRules";

        /// Keep adjacent inner equijoins with broadcast build sides in one multi-stage worker.
        /// Unguarded spooling (`useSpools=on` or `true`) takes precedence and keeps the joins in separate stages.
        public static final String FUSE_BROADCAST_JOINS = "fuseBroadcastJoins";

        public static final String ALLOW_REVERSE_ORDER = "allowReverseOrder";
        public static final boolean DEFAULT_ALLOW_REVERSE_ORDER = false;

        public static final String MULTI_STAGE_LEAF_LIMIT = "multiStageLeafLimit";

        // TODO: Apply this to SSE as well
        /// Throw an exception on reaching num_groups_limit instead of just setting a flag. In the multi-stage engine,
        /// it applies both to the leaf stage, which runs the group-by in the single-stage engine, and to the
        /// intermediate stage.
        public static final String ERROR_ON_NUM_GROUPS_LIMIT = "errorOnNumGroupsLimit";

        public static final String NUM_GROUPS_LIMIT = "numGroupsLimit";
        // Not actually accepted as Query Option but faked as one during MSE
        public static final String NUM_GROUPS_WARNING_LIMIT = "numGroupsWarningLimit";
        public static final String MAX_INITIAL_RESULT_HOLDER_CAPACITY = "maxInitialResultHolderCapacity";
        public static final String MIN_INITIAL_INDEXED_TABLE_CAPACITY = "minInitialIndexedTableCapacity";
        public static final String MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY = "mseMaxInitialResultHolderCapacity";
        public static final String GROUP_TRIM_THRESHOLD = "groupTrimThreshold";
        public static final String STAGE_PARALLELISM = "stageParallelism";

        /// Maximum local workers for a plain randomly distributed OFFLINE scan routed to one server (1–16, default 1).
        public static final String LEAF_STAGE_WORKERS_PER_SERVER = "leafStageWorkersPerServer";

        public static final String IN_PREDICATE_PRE_SORTED = "inPredicatePreSorted";
        public static final String IN_PREDICATE_LOOKUP_ALGORITHM = "inPredicateLookupAlgorithm";
        /// Query-level override for `inpredicate.threshold`. Negative means always prune.
        public static final String IN_PREDICATE_PRUNING_THRESHOLD = "inPredicatePruningThreshold";

        /// Query-level override for the minimum candidate segments needed to prepare the partition-pruning predicate.
        /// A negative value disables preparation, but does not disable partition pruning itself.
        public static final String PARTITION_PRUNING_PREPARATION_THRESHOLD = "partitionPruningPreparationThreshold";

        // When evaluating REGEXP_LIKE predicate on a dictionary encoded column:
        // - If dictionary size is smaller than this threshold, scan the dictionary to get the matching dictionary ids
        //   first, where inverted index can be applied if exists
        // - Otherwise, read dictionary while scanning the forward index, cache the matching/unmatching dictionary ids
        //   during the scan
        public static final String REGEX_DICT_SIZE_THRESHOLD = "regexDictSizeThreshold";
        /// When a filter predicate applies a function to a single dictionary-encoded column (for example
        /// `BITAND(col, 33) = 0`), the server can evaluate the function once per dictionary value instead of once per
        /// row, and then filter on the matching dictionary ids like a predicate on the column. It does so only when the
        /// dictionary of the segment has at most this many values. 0 turns the dictionary evaluation off. Overrides
        /// [Server#DEFAULT_EXPRESSION_DICT_SIZE_THRESHOLD] and the server config
        /// [Server#CONFIG_OF_QUERY_EXECUTOR_EXPRESSION_DICT_SIZE_THRESHOLD].
        public static final String EXPRESSION_DICT_SIZE_THRESHOLD = "expressionDictSizeThreshold";
        /// How the server evaluates a filter predicate on a function of a single dictionary-encoded column. See
        /// [Server.ExpressionDictFilterMode]. Overrides the server config
        /// [Server#CONFIG_OF_QUERY_EXECUTOR_EXPRESSION_DICT_FILTER_MODE]: `auto` turns the dictionary evaluation on for
        /// one query, and `off` turns it off. `inverted` and `scan` are for tests, benchmarks and on-call.
        public static final String EXPRESSION_DICT_FILTER_MODE = "expressionDictFilterMode";

        public static final String DROP_RESULTS = "dropResults";

        // Exclude virtual columns (columns starting with '$') from table schema
        // This is typically used for NATURAL JOIN operations where virtual columns
        // should not participate in join condition matching. Can only be used in MSE as of now
        public static final String EXCLUDE_VIRTUAL_COLUMNS = "excludeVirtualColumns";

        // Maximum number of pending results blocks allowed in the streaming operator
        public static final String MAX_STREAMING_PENDING_BLOCKS = "maxStreamingPendingBlocks";

        // Handle JOIN Overflow
        public static final String MAX_ROWS_IN_JOIN = "maxRowsInJoin";
        public static final String JOIN_OVERFLOW_MODE = "joinOverflowMode";

        // Early terminate DISTINCT queries based on wall-clock execution time on server
        public static final String MAX_EXECUTION_TIME_MS_IN_DISTINCT = "maxExecutionTimeMsInDistinct";

        // Handle DISTINCT early termination
        // Early terminate after scanning this many rows, regardless of whether the DISTINCT limit is satisfied.
        public static final String MAX_ROWS_IN_DISTINCT = "maxRowsInDistinct";
        // Early terminate after seeing no new distinct keys for this many scanned rows.
        public static final String MAX_ROWS_WITHOUT_CHANGE_IN_DISTINCT = "maxRowsWithoutChangeInDistinct";

        // Handle WINDOW Overflow
        public static final String MAX_ROWS_IN_WINDOW = "maxRowsInWindow";
        public static final String WINDOW_OVERFLOW_MODE = "windowOverflowMode";

        // Indicates the maximum length of the serialized response per server for a query.
        public static final String MAX_SERVER_RESPONSE_SIZE_BYTES = "maxServerResponseSizeBytes";

        // Indicates the maximum length of serialized response across all servers for a query. This value is equally
        // divided across all servers processing the query.
        public static final String MAX_QUERY_RESPONSE_SIZE_BYTES = "maxQueryResponseSizeBytes";

        // If a server is unavailable, still return results from the other servers instead of failing the query. This
        // covers both a send-time failure at request submission and a mid-query channel-inactive / write failure: the
        // unavailable server is skipped, its down status is recorded so the failure detector can quarantine it from
        // routing, and the query returns partial results
        public static final String SKIP_UNAVAILABLE_SERVERS = "skipUnavailableServers";

        // Ignore server-side segment missing errors and proceed without marking the query as failed.
        // When set to true, SERVER_SEGMENT_MISSING exceptions are filtered out on the broker.
        public static final String IGNORE_MISSING_SEGMENTS = "ignoreMissingSegments";

        // Indicates that a query belongs to a secondary workload when using the BinaryWorkloadScheduler. The
        // BinaryWorkloadScheduler divides queries into two workloads, primary and secondary. Primary workloads are
        // executed in an  Unbounded FCFS fashion. However, secondary workloads are executed in a constrainted FCFS
        // fashion with limited compute.des queries into two workloads, primary and secondary. Primary workloads are
        // executed in an  Unbounded FCFS fashion. However, secondary workloads are executed in a constrainted FCFS
        // fashion with limited compute.
        public static final String IS_SECONDARY_WORKLOAD = "isSecondaryWorkload";

        // For group by queries with only filtered aggregations (and no non-filtered aggregations), the default behavior
        // is to compute all groups over the rows matching the main query filter. This ensures SQL compliant results,
        // since empty groups are also expected to be returned in such queries. However, this could be quite inefficient
        // if the main query does not have a filter (since a scan would be required to compute all groups). In case
        // users are okay with skipping empty groups - i.e., only the groups matching at least one aggregation filter
        // will be returned - this query option can be set. This is useful for performance, since indexes can be used
        // for the aggregation filters and a full scan can be avoided.
        // NOTE: Aggregations are counted here no matter whether they are referenced in the SELECT list, the HAVING
        //       clause or the ORDER-BY clause, so a query that projects no aggregation but orders by (or filters on)
        //       a filtered one is also covered.
        public static final String FILTERED_AGGREGATIONS_SKIP_EMPTY_GROUPS = "filteredAggregationsSkipEmptyGroups";

        // When set to true, the max initial result holder capacity will be optimized based on the query. Rather than
        // using the default value. This is best-effort for now and returns the default value if the optimization is not
        // possible.
        public static final String OPTIMIZE_MAX_INITIAL_RESULT_HOLDER_CAPACITY =
            "optimizeMaxInitialResultHolderCapacity";

        // Set to true if a cursor should be returned instead of the complete result set
        public static final String GET_CURSOR = "getCursor";
        // Number of rows that the cursor should contain
        public static final String CURSOR_NUM_ROWS = "cursorNumRows";

        // Custom Query ID provided by the client
        public static final String CLIENT_QUERY_ID = "clientQueryId";

        // Use MSE compiler when trying to fill a response with no schema metadata
        // (overrides the "pinot.broker.use.mse.to.fill.empty.response.schema" broker conf)
        public static final String USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA = "useMSEToFillEmptyResponseSchema";

        // Used by the MSE Engine when auto-inferring data partitioning. Realtime streams can often incorrectly assign
        // records to stream partitions, which can make a segment have multiple partitions. The scale of this is
        // usually low, and this query option allows the MSE Optimizer to infer the partition of a segment based on its
        // name, when that segment has multiple partitions in its columnPartitionMap.
        @Deprecated
        public static final String INFER_INVALID_SEGMENT_PARTITION = "inferInvalidSegmentPartition";
        // For realtime tables, this infers the segment partition for all segments. The partition column, function,
        // and number of partitions still rely on the Table's segmentPartitionConfig. This is useful if you have
        // scenarios where the stream doesn't guarantee 100% accuracy for stream partition assignment. In such
        // scenarios, if you don't have upsert compaction enabled, inferInvalidSegmentPartition will suffice. But when
        // you have compaction enabled, it's possible that after compaction you are only left with invalid partition
        // records, which can change the partition of a segment from something like [1, 3, 5] to [5], for a segment
        // that was supposed to be in partition-1.
        public static final String INFER_REALTIME_SEGMENT_PARTITION = "inferRealtimeSegmentPartition";
        public static final String USE_LITE_MODE = "useLiteMode";
        // Server stage limit for lite mode queries.
        public static final String LITE_MODE_LEAF_STAGE_LIMIT = "liteModeLeafStageLimit";
        public static final String LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT = "liteModeLeafStageFanOutAdjustedLimit";
        // System-internal option injected by the broker when MSE Lite implicitly inserts a leaf-stage limit.
        // Not user-settable; used by servers to detect silent truncation at execution time.
        public static final String LITE_MODE_IMPLICIT_LEAF_STAGE_LIMIT = "liteModeImplicitLeafStageLimit";
        // Used by the MSE engine to enable broker-side segment pruning during routing. The physical optimizer
        // path defaults to DEFAULT_USE_BROKER_PRUNING and the logical planner path defaults to
        // DEFAULT_LOGICAL_PLANNER_USE_BROKER_PRUNING (both true). Both can be overridden per-query.
        public static final String USE_BROKER_PRUNING = "useBrokerPruning";
        // When lite mode is enabled, if this flag is set, we will run all the non-leaf stage operators within the
        // broker itself. That way, the MSE queries will model the scatter gather pattern used by the V1 Engine.
        public static final String RUN_IN_BROKER = "runInBroker";

        /// For MSE queries, when this option is set to true, only use servers for leaf stages as the workers for the
        /// intermediate stages. This is useful to control the fanout of the query and reduce data shuffling.
        public static final String USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE = "useLeafServerForIntermediateStage";

        // Option denoting the workloadName to which the query belongs. This is used to enforce resource budgets for
        // each workload if "Query Workload Isolation" feature enabled.
        public static final String WORKLOAD_NAME = "workloadName";

        // Option to enable auto rewrite of certain aggregations based on input operand type. This can be enabled to
        // improve performance and also avoid precision loss from default double based aggregations. This will be turned
        // on by default in a future release. Examples of rewrites:
        // MIN(longCol) -> MINLONG(longCol)
        // MAX(stringCol) -> MAXSTRING(stringCol)
        // SUM(intCol) -> SUMINT(intCol)
        public static final String AUTO_REWRITE_AGGREGATION_TYPE = "autoRewriteAggregationType";
        /// Whether ANY_VALUE(expr) is rewritten to ANY_VALUE(expr, 'dataType') to return the type of `expr`, instead of
        /// the legacy result type, which is STRING in the single-stage engine. Defaults to
        /// [Broker#CONFIG_OF_BROKER_QUERY_INFER_ANY_VALUE_TYPE].
        public static final String INFER_ANY_VALUE_TYPE = "inferAnyValueType";
        // When enabled, allows multi cluster/federated queries to be executed.
        public static final String ENABLE_MULTI_CLUSTER_ROUTING = "enableMultiClusterRouting";

        /// Option to customize the value of [Broker#CONFIG_OF_SORT_EXCHANGE_COPY_THRESHOLD]
        public static final String SORT_EXCHANGE_COPY_THRESHOLD = "sortExchangeCopyThreshold";

        /// Option to customize the value of [Broker#CONFIG_OF_SEALED_IN_LIST_THRESHOLD]
        public static final String SEALED_IN_LIST_THRESHOLD = "sealedInListThreshold";

        /// Option to customize the value of [Broker#CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY]
        public static final String PREFER_SELECT_ALIAS_IN_GROUP_BY = "preferSelectAliasInGroupBy";

        // Vector search query options

        /// Number of inverted-list probes for IVF-based vector indexes. Higher values improve recall
        /// at the cost of latency. Only relevant when the segment's vector index uses IVF_FLAT or IVF_PQ.
        public static final String VECTOR_NPROBE = "vectorNprobe";

        /// When true, ANN results are re-scored using exact distance from the forward index and
        /// re-sorted before returning top-K. Improves accuracy at the cost of latency.
        public static final String VECTOR_EXACT_RERANK = "vectorExactRerank";

        /// Maximum number of ANN candidates to retrieve before applying exact rerank or final
        /// top-K selection. Defaults to topK \* 10 if not set.
        public static final String VECTOR_MAX_CANDIDATES = "vectorMaxCandidates";

        /// Distance threshold for vector search. When set, only results within this distance are
        ///  returned. The threshold is compared against the raw distance value from the configured
        ///  distance function: EUCLIDEAN/L2 uses squared L2 (sum of squared diffs, no sqrt),
        /// COSINE uses 1 - cosine_similarity, INNER_PRODUCT/DOT_PRODUCT uses negated dot product.
        public static final String VECTOR_DISTANCE_THRESHOLD = "vectorDistanceThreshold";

        /// efSearch parameter for HNSW vector indexes. Higher values improve recall at the cost
        /// of latency by allowing the graph search to visit more candidates.
        public static final String VECTOR_EF_SEARCH = "vectorEfSearch";

        /// Controls whether HNSW uses relative-distance competitive checks during traversal.
        /// Defaults to true. Setting false disables score-threshold pruning.
        public static final String VECTOR_USE_RELATIVE_DISTANCE = "vectorUseRelativeDistance";

        /// Controls whether HNSW uses a bounded top-K collector queue. Defaults to true.
        /// Setting false uses an unbounded per-query collector and requires vectorEfSearch.
        public static final String VECTOR_USE_BOUNDED_QUEUE = "vectorUseBoundedQueue";

        /// Allows `cosineDistance` to use approximate scores from a paired COSINE vector index search.
        /// This can change projected values and their ordering. Defaults to false.
        public static final String VECTOR_APPROXIMATE_DISTANCE = "vectorApproximateDistance";
      }

      public static class QueryOptionValue {
        public static final int DEFAULT_MAX_STREAMING_PENDING_BLOCKS = 100;
        public static final int DEFAULT_REGEX_DICT_SIZE_THRESHOLD = 10000;
      }
    }

    /// Calcite and Pinot rule names / descriptions
    /// used for enable and disabling of rules, this will be iterated through in PlannerContext
    /// to check if rule is disabled.
    public static class PlannerRuleNames {
      public static final String FILTER_INTO_JOIN = "FilterIntoJoin";
      public static final String FILTER_AGGREGATE_TRANSPOSE = "FilterAggregateTranspose";
      public static final String FILTER_SET_OP_TRANSPOSE = "FilterSetOpTranspose";
      public static final String PROJECT_JOIN_TRANSPOSE = "ProjectJoinTranspose";
      public static final String PROJECT_SET_OP_TRANSPOSE = "ProjectSetOpTranspose";
      public static final String FILTER_PROJECT_TRANSPOSE = "FilterProjectTranspose";
      public static final String JOIN_CONDITION_PUSH = "JoinConditionPush";
      public static final String JOIN_PUSH_TRANSITIVE_PREDICATES = "JoinPushTransitivePredicates";
      public static final String PROJECT_REMOVE = "ProjectRemove";
      public static final String PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW = "ProjectToLogicalProjectAndWindow";
      public static final String PROJECT_WINDOW_TRANSPOSE = "ProjectWindowTranspose";
      public static final String EVALUATE_LITERAL_PROJECT = "EvaluateProjectLiteral";
      public static final String EVALUATE_LITERAL_FILTER = "EvaluateFilterLiteral";
      public static final String JOIN_PUSH_EXPRESSIONS = "JoinPushExpressions";
      public static final String PROJECT_TO_SEMI_JOIN = "ProjectToSemiJoin";
      public static final String SEMI_JOIN_DISTINCT_PROJECT = "SemiJoinDistinctProject";
      public static final String UNION_TO_DISTINCT = "UnionToDistinct";
      public static final String AGGREGATE_REMOVE = "AggregateRemove";
      public static final String AGGREGATE_JOIN_TRANSPOSE = "AggregateJoinTranspose";
      public static final String AGGREGATE_UNION_AGGREGATE = "AggregateUnionAggregate";
      public static final String AGGREGATE_UNION_TRANSPOSE = "AggregateUnionTranspose";
      public static final String AGGREGATE_REDUCE_FUNCTIONS = "AggregateReduceFunctions";
      public static final String AGGREGATE_FUNCTION_REWRITE = "AggregateFunctionRewrite";
      /// Inert unless [CommonConstants.Broker#USE_APPROXIMATE_FUNCTION] is on; name it here to switch it off entirely.
      public static final String APPROXIMATE_AGGREGATE_REWRITE = "ApproximateAggregateRewrite";
      public static final String AGGREGATE_CASE_TO_FILTER = "AggregateCaseToFilter";
      public static final String PROJECT_FILTER_TRANSPOSE = "ProjectFilterTranspose";
      public static final String PROJECT_MERGE = "ProjectMerge";
      public static final String AGGREGATE_PROJECT_MERGE = "AggregateProjectMerge";
      public static final String FILTER_MERGE = "FilterMerge";
      public static final String SORT_REMOVE = "SortRemove";
      public static final String SORT_JOIN_TRANSPOSE = "SortJoinTranspose";
      public static final String SORT_JOIN_COPY = "SortJoinCopy";
      public static final String AGGREGATE_JOIN_TRANSPOSE_EXTENDED = "AggregateJoinTransposeExtended";
      public static final String PRUNE_EMPTY_AGGREGATE = "PruneEmptyAggregate";
      public static final String PRUNE_EMPTY_FILTER = "PruneEmptyFilter";
      public static final String PRUNE_EMPTY_PROJECT = "PruneEmptyProject";
      public static final String PRUNE_EMPTY_SORT = "PruneEmptySort";
      public static final String PRUNE_EMPTY_UNION = "PruneEmptyUnion";
      public static final String PRUNE_EMPTY_CORRELATE_LEFT = "PruneEmptyCorrelateLeft";
      public static final String PRUNE_EMPTY_CORRELATE_RIGHT = "PruneEmptyCorrelateRight";
      public static final String PRUNE_EMPTY_JOIN_LEFT = "PruneEmptyJoinLeft";
      public static final String PRUNE_EMPTY_JOIN_RIGHT = "PruneEmptyJoinRight";
      /// @deprecated Enriched joins have been removed. This rule name is retained so that queries which still
      /// request it (via `usePlannerRules`) are silently ignored rather than failing. It stays in
      /// DEFAULT_DISABLED_RULES and is no longer wired to any rule.
      @Deprecated(forRemoval = true, since = "1.6.0")
      public static final String JOIN_TO_ENRICHED_JOIN = "JoinToEnrichedJoin";
      public static final String AGGREGATE_PROJECT_PULL_UP_CONSTANTS = "AggregateProjectPullUpConstants";
      public static final String LIMIT_MERGE = "LimitMerge";
      public static final String SORT_REMOVE_CONSTANT_KEYS = "SortRemoveConstantKeys";
      // Default-off — firing in BASIC_RULES disrupts ProjectToSemiJoinRule pattern matching on
      // partition-hinted IN (SELECT) queries. See PinotQueryRuleSets for full rationale.
      public static final String SORT_PROJECT_TRANSPOSE = "SortProjectTranspose";
      public static final String UNION_MERGE = "UnionMerge";
      public static final String PROJECT_AGGREGATE_MERGE = "ProjectAggregateMerge";
    }

    /// Set of planner rules that will be disabled by default
    /// and could be enabled by setting
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_PLANNER_RULES] in a query,
    /// or the config of the rule in the broker, see [#mseRuleEnabledKey(String)].
    ///
    /// If a rule is enabled and disabled at the same time,
    /// it will be disabled
    public static final Set<String> DEFAULT_DISABLED_RULES = Set.of(
        PlannerRuleNames.AGGREGATE_JOIN_TRANSPOSE_EXTENDED,
        PlannerRuleNames.SORT_JOIN_TRANSPOSE,
        PlannerRuleNames.SORT_JOIN_COPY,
        PlannerRuleNames.AGGREGATE_UNION_AGGREGATE,
        PlannerRuleNames.JOIN_TO_ENRICHED_JOIN,
        PlannerRuleNames.AGGREGATE_FUNCTION_REWRITE,
        // Stock Calcite rule kept opt-in via usePlannerRules — see SORT_PROJECT_TRANSPOSE javadoc
        // above for the rationale (firing in BASIC_RULES disrupts ProjectToSemiJoinRule on
        // partition-hinted IN(SELECT) queries, breaking colocated broadcast semi-joins).
        PlannerRuleNames.SORT_PROJECT_TRANSPOSE
    );

    /// Comma-separated list of the planner rules that are disabled by default. It replaces [#DEFAULT_DISABLED_RULES].
    /// To change single rules, use [#mseRuleEnabledKey(String)] instead.
    public static final String CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES = "pinot.broker.mse.planner.disabled.rules";

    /// Prefix of the configs of single planner rules. See [#mseRuleEnabledKey(String)].
    public static final String MSE_PLANNER_RULE_CONFIG_PREFIX = "pinot.broker.mse.planner.rule";
    /// Suffix of the config that enables or disables a single planner rule. See [#mseRuleEnabledKey(String)].
    public static final String MSE_PLANNER_RULE_ENABLED_CONFIG_SUFFIX = ".enabled";

    /// Returns the key of the boolean config that enables (`true`) or disables (`false`) one planner rule by default,
    /// for example `pinot.broker.mse.planner.rule.SortJoinCopy.enabled`. The broker reads it only at startup, and
    /// ignores any other value.
    ///
    /// It takes precedence over [#CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES] and [#DEFAULT_DISABLED_RULES], also
    /// when it comes from the cluster config and the list comes from the instance config. It does not change other
    /// rules. The query options that enable or disable rules (`usePlannerRules`, `skipPlannerRules` and
    /// `autoRewriteAggregationType`) take precedence over it.
    ///
    /// @param ruleName name of the rule, see [PlannerRuleNames]
    public static String mseRuleEnabledKey(String ruleName) {
      return MSE_PLANNER_RULE_CONFIG_PREFIX + "." + ruleName + MSE_PLANNER_RULE_ENABLED_CONFIG_SUFFIX;
    }

    public static class FailureDetector {
      public enum Type {
        // Do not detect any failure
        NO_OP,

        // Detect connection failures, and optionally servers that leave a query unanswered and then fail a ping (see
        // CONFIG_OF_ENABLE_PING_ON_TIMEOUT)
        CONNECTION,

        // Use the custom failure detector of the configured class name
        CUSTOM
      }

      public static final String CONFIG_OF_TYPE = "pinot.broker.failure.detector.type";
      public static final String DEFAULT_TYPE = Type.NO_OP.name();
      public static final String CONFIG_OF_CLASS_NAME = "pinot.broker.failure.detector.class";

      // Exponential backoff delay of retrying an unhealthy server when a failure is detected
      public static final String CONFIG_OF_RETRY_INITIAL_DELAY_MS =
          "pinot.broker.failure.detector.retry.initial.delay.ms";
      public static final long DEFAULT_RETRY_INITIAL_DELAY_MS = 5_000L;
      public static final String CONFIG_OF_RETRY_DELAY_FACTOR = "pinot.broker.failure.detector.retry.delay.factor";
      public static final double DEFAULT_RETRY_DELAY_FACTOR = 2.0;
      public static final String CONFIG_OF_MAX_RETRIES = "pinot.broker.failure.detector.max.retries";
      public static final int DEFAULT_MAX_RETRIES = 10;

      /// When a single-stage query times out on a server, ping the server and mark it unhealthy if the ping goes
      /// unanswered. Unhealthy servers are then retried with a ping too, instead of a TCP connect. This is how a server
      /// whose node is gone or whose JVM is frozen is detected, since such a server keeps its connection open and
      /// raises no connection failure. A server that is merely busy still answers the ping, so it is left alone.
      ///
      /// Enable only once every server runs a version that answers pings. An older server runs a ping like a query,
      /// behind the queries already queued on it, so a busy one can miss the ping timeout and be taken out of routing.
      public static final String CONFIG_OF_ENABLE_PING_ON_TIMEOUT =
          "pinot.broker.failure.detector.enable.ping.on.timeout";
      public static final boolean DEFAULT_ENABLE_PING_ON_TIMEOUT = false;

      /// With pings enabled, how long to wait for a server to answer one before treating it as unhealthy, both when
      /// checking a server after a query timeout and when retrying an unhealthy one. Keep it above the longest
      /// stop-the-world GC pause expected on a server, or a pause will briefly take that server out of routing.
      public static final String CONFIG_OF_PING_TIMEOUT_MS = "pinot.broker.failure.detector.ping.timeout.ms";
      public static final long DEFAULT_PING_TIMEOUT_MS = 5_000L;

      /// Single-stage queries a server leaves unanswered are also counted per channel, with or without pings. A query
      /// counts once its timeout has passed and, a further grace period later, the server has still sent nothing on
      /// the channel since the query was written to it. The grace lets the server's own late timeout response through,
      /// so a burst of slow queries or a broker pause does not look like a dead channel; a half-open channel answers
      /// nothing, ever. At the threshold the channel is marked suspect, so the next query to it (or the failure
      /// detector's retry) replaces it with a fresh connection. That never takes the server out of routing; see
      /// [#CONFIG_OF_REPORT_UNANSWERED_SERVERS] for that. Any response from the server, decodable or not, resets the
      /// count. A non-positive threshold disables the check.
      public static final String CONFIG_OF_UNANSWERED_QUERIES_THRESHOLD =
          "pinot.broker.failure.detector.unanswered.queries.threshold";
      public static final int DEFAULT_UNANSWERED_QUERIES_THRESHOLD = 5;
      public static final String CONFIG_OF_UNANSWERED_QUERY_GRACE_MS =
          "pinot.broker.failure.detector.unanswered.query.grace.ms";
      public static final long DEFAULT_UNANSWERED_QUERY_GRACE_MS = 2_000L;

      /// With pings disabled, whether a server that crosses [#CONFIG_OF_UNANSWERED_QUERIES_THRESHOLD] on a channel is
      /// also reported to the failure detector, which with the `CONNECTION` detector takes it out of routing until the
      /// retry probe re-establishes its channels. Off by default: a tenant whose heavy queries routinely overrun their
      /// timeout, or a long GC pause, can cross the threshold on a healthy server. Without pings the retry probe is a
      /// TCP connect, which a frozen JVM's kernel still completes, so such a server is readmitted at every retry and
      /// can leave up to the threshold of queries per channel unanswered again before it is reported once more;
      /// enabling pings, where every server supports them, is the better way to catch it. With pings enabled this
      /// setting has no effect: the ping that follows every timeout decides.
      public static final String CONFIG_OF_REPORT_UNANSWERED_SERVERS =
          "pinot.broker.failure.detector.report.unanswered.servers";
      public static final boolean DEFAULT_REPORT_UNANSWERED_SERVERS = false;
    }

    // Configs related to AdaptiveServerSelection.
    public static class AdaptiveServerSelector {
      /// Adaptive Server Selection feature has 2 parts:
      /// 1. Stats Collection
      /// 2. Routing Strategy
      ///
      /// Stats Collection is controlled by the config CONFIG_OF_ENABLE_STATS_COLLECTION.
      /// Routing Strategy is controlled by the config CONFIG_OF_TYPE.
      ///
      /// Stats Collection: Enabling/Disabling stats collection will dictate whether stats (like latency, # of inflight
      ///                   requests) will be collected when queries are routed to/received from servers. It does not
      ///                   have any impact on the Server Selection Strategy used.
      ///
      /// Routing Strategy: Decides what strategy should be used to pick a server. Note that this
      ///                   routing strategy complements the existing Balanced/ReplicaGroup/StrictReplicaGroup
      ///                   strategies and is not a replacement.The available strategies are as follows:
      ///                   1. NO_OP: Uses the default behavior offered by Balanced/ReplicaGroup/StrictReplicaGroup
      ///                   instance selectors. Does NOT require Stats Collection to be enabled.
      ///                   2. NUM_INFLIGHT_REQ: Picks the best server based on the number of inflight requests for
      ///                   each server. Requires Stats Collection to be enabled.
      ///                   3. LATENCY: Picks the best server based on the Exponential Weighted Moving Averge of Latency
      ///                   for each server. Requires Stats Collection to be enabled.
      ///                   4. HYBRID: Picks the best server by computing a custom hybrid score based on both latency
      ///                   and # inflight requests. This is based on the approach described in the paper
      ///                   https://www.usenix.org/system/files/conference/nsdi15/nsdi15-paper-suresh.pdf. Requires
      ///                   Stats Collection to be enabled.

      public enum Type {
        NO_OP,

        NUM_INFLIGHT_REQ,

        LATENCY,

        HYBRID
      }

      private static final String CONFIG_PREFIX = "pinot.broker.adaptive.server.selector";

      // Determines the type of AdaptiveServerSelector to use.
      public static final String CONFIG_OF_TYPE = CONFIG_PREFIX + ".type";
      public static final String DEFAULT_TYPE = Type.NO_OP.name();

      // Determines whether stats collection is enabled. This can be enabled independent of CONFIG_OF_TYPE. This is
      // so that users have an option to just enable stats collection and analyze them before deciding and enabling
      // adaptive server selection.
      public static final String CONFIG_OF_ENABLE_STATS_COLLECTION = CONFIG_PREFIX + ".enable.stats.collection";
      public static final boolean DEFAULT_ENABLE_STATS_COLLECTION = false;

      // Parameters to tune exponential moving average.

      // The weightage to be given for a new incoming value. For example, alpha=0.30 will give 30% weightage to the
      // new value and 70% weightage to the existing value in the Exponential Weighted Moving Average calculation.
      public static final String CONFIG_OF_EWMA_ALPHA = CONFIG_PREFIX + ".ewma.alpha";
      public static final double DEFAULT_EWMA_ALPHA = 0.666;

      // If the EMA average has not been updated during a specified time window (defined by this property), the
      // EMA average value is automatically decayed by an incoming value of zero. This is required to bring a server
      // back to healthy state gracefully after it has experienced some form of slowness.
      public static final String CONFIG_OF_AUTODECAY_WINDOW_MS = CONFIG_PREFIX + ".autodecay.window.ms";
      public static final long DEFAULT_AUTODECAY_WINDOW_MS = 10 * 1000;

      // Determines the initial duration during which incoming values are skipped in the Exponential Moving Average
      // calculation. Until this duration has elapsed, average returned will be equal to AVG_INITIALIZATION_VAL.
      public static final String CONFIG_OF_WARMUP_DURATION_MS = CONFIG_PREFIX + ".warmup.duration";
      public static final long DEFAULT_WARMUP_DURATION_MS = 0;

      // Determines the initialization value for Exponential Moving Average.
      public static final String CONFIG_OF_AVG_INITIALIZATION_VAL = CONFIG_PREFIX + ".avg.initialization.val";
      public static final double DEFAULT_AVG_INITIALIZATION_VAL = 1.0;

      // Parameters related to Hybrid score.
      public static final String CONFIG_OF_HYBRID_SCORE_EXPONENT = CONFIG_PREFIX + ".hybrid.score.exponent";
      public static final int DEFAULT_HYBRID_SCORE_EXPONENT = 3;
      public static final String CONFIG_OF_HYBRID_SCORE_QUEUE_FLOOR =
          CONFIG_PREFIX + ".hybrid.score.queue.size.floor";
      public static final int DEFAULT_HYBRID_SCORE_QUEUE_FLOOR = 0;

      // Threadpool size of ServerRoutingStatsManager. This controls the number of threads available to update routing
      // stats for servers upon query submission and response arrival.
      public static final String CONFIG_OF_STATS_MANAGER_THREADPOOL_SIZE =
          CONFIG_PREFIX + ".stats.manager.threadpool.size";
      public static final int DEFAULT_STATS_MANAGER_THREADPOOL_SIZE = 2;

      // Determines whether routing stats are exported as broker metrics (gauges) on a periodic basis.
      public static final String CONFIG_OF_ENABLE_STATS_METRIC_EXPORT =
          CONFIG_PREFIX + ".enable.stats.metric.export";
      public static final boolean DEFAULT_ENABLE_STATS_METRIC_EXPORT = false;

      // Interval in milliseconds at which routing stats are exported as broker metrics.
      public static final String CONFIG_OF_STATS_METRIC_EXPORT_INTERVAL_MS =
          CONFIG_PREFIX + ".stats.metric.export.interval.ms";
      public static final long DEFAULT_STATS_METRIC_EXPORT_INTERVAL_MS = 10 * 1000;

      // Controls whether replica-group-level adaptive routing is enabled for StrictReplicaGroupInstanceSelector.
      // When false, StrictReplicaGroupInstanceSelector falls back to round-robin even if adaptive server
      // selection is configured.
      public static final String CONFIG_OF_STRICT_REPLICA_GROUP_ENABLED =
          CONFIG_PREFIX + ".strict.replica.group.enabled";
      public static final boolean DEFAULT_STRICT_REPLICA_GROUP_ENABLED = true;
    }

    public static class Grpc {
      public static final String KEY_OF_GRPC_PORT = "pinot.broker.grpc.port";
      public static final String KEY_OF_GRPC_TLS_ENABLED = "pinot.broker.grpc.tls.enabled";
      public static final String KEY_OF_GRPC_TLS_PORT = "pinot.broker.grpc.tls.port";
      public static final String KEY_OF_GRPC_TLS_PREFIX = "pinot.broker.grpctls";

      public static final String BLOCK_ROW_SIZE = "blockRowSize";
      public static final int DEFAULT_BLOCK_ROW_SIZE = 10_000;
      public static final String COMPRESSION = "compression";
      public static final String DEFAULT_COMPRESSION = "ZSTD";
      public static final String ENCODING = "encoding";
      public static final String DEFAULT_ENCODING = "JSON";
      /// Request metadata that restricts the query to a supported materialized-view source.
      public static final String MATERIALIZED_VIEW_REFRESH = "materializedViewRefresh";
      /// Request metadata identifying the destination for refresh diagnostics.
      public static final String MATERIALIZED_VIEW_NAME = "materializedViewName";
      /// Response metadata confirming that refresh source restrictions were validated.
      public static final String MATERIALIZED_VIEW_REFRESH_POLICY_VERSION = "materializedViewRefreshPolicyVersion";
      public static final String MATERIALIZED_VIEW_REFRESH_POLICY_VERSION_1 = "1";
    }

    public static final String PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY = "pinot.broker.storage.factory";

    public static final String USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA =
        "pinot.broker.use.mse.to.fill.empty.response.schema";
    public static final boolean DEFAULT_USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA = false;

    public static final String USE_HTTP_STATUS_FOR_ERRORS_HEADER =
        "Pinot-Use-Http-Status-For-Errors";
  }

  public static class Server {
    public static final String INSTANCE_DATA_MANAGER_CONFIG_PREFIX = "pinot.server.instance";
    public static final String QUERY_EXECUTOR_CONFIG_PREFIX = "pinot.server.query.executor";
    public static final String METRICS_CONFIG_PREFIX = "pinot.server.metrics";

    public static final String CONFIG_OF_INSTANCE_DATA_MANAGER_CLASS = "pinot.server.instance.data.manager.class";
    public static final String DEFAULT_INSTANCE_DATA_MANAGER_CLASS =
        "org.apache.pinot.server.starter.helix.HelixInstanceDataManager";
    // Following configs are used in HelixInstanceDataManagerConfig, where the config prefix is trimmed. We keep the
    // full config for reference purpose.
    public static final String INSTANCE_ID = "id";
    public static final String CONFIG_OF_INSTANCE_ID = INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + INSTANCE_ID;
    public static final String INSTANCE_DATA_DIR = "dataDir";
    public static final String CONFIG_OF_INSTANCE_DATA_DIR =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + INSTANCE_DATA_DIR;
    public static final String DEFAULT_INSTANCE_BASE_DIR =
        FileUtils.getTempDirectoryPath() + File.separator + "PinotServer";
    public static final String DEFAULT_INSTANCE_DATA_DIR = DEFAULT_INSTANCE_BASE_DIR + File.separator + "index";
    // Require a pre-existing data directory at server startup when enabled.
    public static final String INSTANCE_DATA_DIR_FAIL_ON_MISSING = "dataDir.failOnMissing";
    public static final String CONFIG_OF_INSTANCE_DATA_DIR_FAIL_ON_MISSING =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + INSTANCE_DATA_DIR_FAIL_ON_MISSING;
    public static final boolean DEFAULT_INSTANCE_DATA_DIR_FAIL_ON_MISSING = false;
    public static final String CONSUMER_DIR = "consumerDir";
    public static final String CONFIG_OF_CONSUMER_DIR = INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + CONSUMER_DIR;
    public static final String INSTANCE_SEGMENT_TAR_DIR = "segmentTarDir";
    public static final String CONFIG_OF_INSTANCE_SEGMENT_TAR_DIR =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + INSTANCE_SEGMENT_TAR_DIR;
    public static final String DEFAULT_INSTANCE_SEGMENT_TAR_DIR =
        DEFAULT_INSTANCE_BASE_DIR + File.separator + "segmentTar";
    public static final String CONSUMER_CLIENT_ID_SUFFIX = "consumer.client.id.suffix";
    public static final String CONFIG_OF_CONSUMER_CLIENT_ID_SUFFIX =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + CONSUMER_CLIENT_ID_SUFFIX;
    public static final String SEGMENT_STORE_URI = "segment.store.uri";
    public static final String CONFIG_OF_SEGMENT_STORE_URI =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + SEGMENT_STORE_URI;
    public static final String SEGMENT_DOWNLOAD_ALLOWED_SOURCES = "segment.download.allowedSources";
    public static final String CONFIG_OF_SEGMENT_DOWNLOAD_ALLOWED_SOURCES =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + SEGMENT_DOWNLOAD_ALLOWED_SOURCES;
    public static final String TABLE_DATA_MANAGER_PROVIDER_CLASS = "table.data.manager.provider.class";
    public static final String CONFIG_OF_TABLE_DATA_MANAGER_PROVIDER_CLASS =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + TABLE_DATA_MANAGER_PROVIDER_CLASS;
    public static final String DEFAULT_TABLE_DATA_MANAGER_PROVIDER_CLASS =
        "org.apache.pinot.core.data.manager.provider.DefaultTableDataManagerProvider";
    public static final String READ_MODE = "readMode";
    public static final String CONFIG_OF_READ_MODE = INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + READ_MODE;
    public static final String DEFAULT_READ_MODE = "mmap";
    public static final String SEGMENT_FORMAT_VERSION = "segment.format.version";
    public static final String CONFIG_OF_SEGMENT_FORMAT_VERSION =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + SEGMENT_FORMAT_VERSION;
    public static final String REALTIME_OFFHEAP_ALLOCATION = "realtime.alloc.offheap";
    public static final String CONFIG_OF_REALTIME_OFFHEAP_ALLOCATION =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + REALTIME_OFFHEAP_ALLOCATION;
    public static final boolean DEFAULT_REALTIME_OFFHEAP_ALLOCATION = true;
    public static final String REALTIME_OFFHEAP_DIRECT_ALLOCATION = "realtime.alloc.offheap.direct";
    public static final String CONFIG_OF_REALTIME_OFFHEAP_DIRECT_ALLOCATION =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + REALTIME_OFFHEAP_DIRECT_ALLOCATION;
    public static final boolean DEFAULT_REALTIME_OFFHEAP_DIRECT_ALLOCATION = false;
    public static final String RELOAD_CONSUMING_SEGMENT = "reload.consumingSegment";
    public static final String CONFIG_OF_RELOAD_CONSUMING_SEGMENT =
        INSTANCE_DATA_MANAGER_CONFIG_PREFIX + "." + RELOAD_CONSUMING_SEGMENT;
    public static final boolean DEFAULT_RELOAD_CONSUMING_SEGMENT = true;

    // Query logger related configs
    public static final String CONFIG_OF_QUERY_LOG_MAX_RATE = "pinot.server.query.log.maxRatePerSecond";
    @Deprecated
    public static final String DEPRECATED_CONFIG_OF_QUERY_LOG_MAX_RATE =
        "pinot.query.scheduler.query.log.maxRatePerSecond";
    public static final double DEFAULT_QUERY_LOG_MAX_RATE = 10_000;
    public static final String CONFIG_OF_QUERY_LOG_DROPPED_REPORT_MAX_RATE =
        "pinot.server.query.log.droppedReportMaxRatePerSecond";
    public static final double DEFAULT_QUERY_LOG_DROPPED_REPORT_MAX_RATE = 1;

    /* Start of query executor related configs */

    public static final String CLASS = "class";
    public static final String CONFIG_OF_QUERY_EXECUTOR_CLASS = QUERY_EXECUTOR_CONFIG_PREFIX + "." + CLASS;
    public static final String DEFAULT_QUERY_EXECUTOR_CLASS =
        "org.apache.pinot.core.query.executor.ServerQueryExecutorV1Impl";
    public static final String PRUNER = "pruner";
    public static final String QUERY_EXECUTOR_PRUNER_CONFIG_PREFIX = QUERY_EXECUTOR_CONFIG_PREFIX + "." + PRUNER;
    public static final String CONFIG_OF_QUERY_EXECUTOR_PRUNER_CLASS =
        QUERY_EXECUTOR_PRUNER_CONFIG_PREFIX + "." + CLASS;
    // The order of the pruners matters. Pruning with segment metadata ahead of those using segment data like bloom
    // filters to reduce the required data access.
    public static final List<String> DEFAULT_QUERY_EXECUTOR_PRUNER_CLASS =
        List.of("ColumnValueSegmentPruner", "BloomFilterSegmentPruner", "SelectionQuerySegmentPruner");
    public static final String PLAN_MAKER_CLASS = "plan.maker.class";
    public static final String CONFIG_OF_QUERY_EXECUTOR_PLAN_MAKER_CLASS =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + PLAN_MAKER_CLASS;
    public static final String DEFAULT_QUERY_EXECUTOR_PLAN_MAKER_CLASS =
        "org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2";
    public static final String TIMEOUT = "timeout";
    public static final String CONFIG_OF_QUERY_EXECUTOR_TIMEOUT = QUERY_EXECUTOR_CONFIG_PREFIX + "." + TIMEOUT;
    public static final long DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS = 15_000L;
    public static final String MAX_EXECUTION_THREADS = "max.execution.threads";
    public static final String CONFIG_OF_QUERY_EXECUTOR_MAX_EXECUTION_THREADS =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MAX_EXECUTION_THREADS;
    public static final int DEFAULT_QUERY_EXECUTOR_MAX_EXECUTION_THREADS = -1;  // Use number of CPU cores
    public static final String DEFAULT_EXECUTION_THREADS = "default.execution.threads";
    public static final String CONFIG_OF_QUERY_EXECUTOR_DEFAULT_EXECUTION_THREADS =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + DEFAULT_EXECUTION_THREADS;
    public static final int DEFAULT_QUERY_EXECUTOR_DEFAULT_EXECUTION_THREADS = -1;  // Not set; fall back to max

    // OOM protection: heap usage throttle configuration
    public static final String CONFIG_OF_HEAP_USAGE_THROTTLE_QUEUE_MAX_SIZE =
        QUERY_EXECUTOR_CONFIG_PREFIX + ".heap.usage.throttle.queue.maxSize";
    public static final int DEFAULT_HEAP_USAGE_THROTTLE_QUEUE_MAX_SIZE = 1000;
    public static final String CONFIG_OF_HEAP_USAGE_THROTTLE_QUEUE_TIMEOUT_MS =
        QUERY_EXECUTOR_CONFIG_PREFIX + ".heap.usage.throttle.queue.timeoutMs";
    public static final long DEFAULT_HEAP_USAGE_THROTTLE_QUEUE_TIMEOUT_MS = 30_000L;
    public static final String CONFIG_OF_HEAP_USAGE_THROTTLE_MONITOR_INTERVAL_MS =
        QUERY_EXECUTOR_CONFIG_PREFIX + ".heap.usage.throttle.monitorIntervalMs";
    public static final long DEFAULT_HEAP_USAGE_THROTTLE_MONITOR_INTERVAL_MS = 1_000L;

    /// Controls whether an AND pushes the document ids matched by its index-based children into its composite
    /// (AND/OR/NOT) children, so that a scan-based predicate nested inside an OR is only evaluated on the documents
    /// that can still match the AND. See [issue 19339](https://github.com/apache/pinot/issues/19339).
    public static final String AND_RESTRICTION_PUSHDOWN_MODE = "and.restriction.pushdown.mode";
    public static final String CONFIG_OF_QUERY_EXECUTOR_AND_RESTRICTION_PUSHDOWN_MODE =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + AND_RESTRICTION_PUSHDOWN_MODE;
    /// Defaults to NEVER: the push-down is a new filter execution path and is opt-in until it has soaked.
    public static final AndRestrictionPushdownMode DEFAULT_QUERY_EXECUTOR_AND_RESTRICTION_PUSHDOWN_MODE =
        AndRestrictionPushdownMode.NEVER;

    /// How an AND pushes the document ids it has matched so far into its other children.
    ///
    /// A query with a row-level security filter always pushes the restriction down: for it, `NEVER` behaves as
    /// `AUTO`, and only a supported single WHERE predicate can stream.
    public enum AndRestrictionPushdownMode {
      /// Always push the restriction down eagerly: every step materializes its result. Fastest for a query that reads
      /// every matching document.
      ALWAYS,
      /// Never push the restriction down, keeping the behavior Pinot had before the push-down existed.
      NEVER,
      /// Push the restriction down eagerly for aggregation and group-by queries with a positive LIMIT. Other queries
      /// without row-level security run with push-down off.
      AUTO,
      /// Push the restriction down as a stream for eligible unordered finite LIMIT selections whose operators close
      /// their readers at LIMIT, and eagerly for other queries.
      /// A server that predates this value rejects a query that sets it.
      STREAMING
    }

    // Group-by query related configs
    public static final String NUM_GROUPS_LIMIT = "num.groups.limit";
    public static final String CONFIG_OF_QUERY_EXECUTOR_NUM_GROUPS_LIMIT =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + NUM_GROUPS_LIMIT;
    public static final int DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_LIMIT = 100_000;
    public static final String NUM_GROUPS_WARN_LIMIT = "num.groups.warn.limit";
    public static final String CONFIG_OF_QUERY_EXECUTOR_NUM_GROUPS_WARN_LIMIT =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + NUM_GROUPS_WARN_LIMIT;
    public static final int DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_WARN_LIMIT = 150_000;
    public static final String MAX_INITIAL_RESULT_HOLDER_CAPACITY = "max.init.group.holder.capacity";
    public static final String CONFIG_OF_QUERY_EXECUTOR_MAX_INITIAL_RESULT_HOLDER_CAPACITY =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MAX_INITIAL_RESULT_HOLDER_CAPACITY;
    public static final int DEFAULT_QUERY_EXECUTOR_MAX_INITIAL_RESULT_HOLDER_CAPACITY = 10_000;
    public static final String MIN_INITIAL_INDEXED_TABLE_CAPACITY = "min.init.indexed.table.capacity";
    public static final String CONFIG_OF_QUERY_EXECUTOR_MIN_INITIAL_INDEXED_TABLE_CAPACITY =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MIN_INITIAL_INDEXED_TABLE_CAPACITY;
    public static final int DEFAULT_QUERY_EXECUTOR_MIN_INITIAL_INDEXED_TABLE_CAPACITY = 128;
    public static final String MSE = "mse";
    public static final String MSE_CONFIG_PREFIX = QUERY_EXECUTOR_CONFIG_PREFIX + "." + MSE;
    public static final String CONFIG_OF_MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY =
        MSE_CONFIG_PREFIX + "." + MAX_INITIAL_RESULT_HOLDER_CAPACITY;
    public static final String CONFIG_OF_MSE_MAX_EXECUTION_THREADS =
        MSE_CONFIG_PREFIX + "." + MAX_EXECUTION_THREADS;
    public static final int DEFAULT_MSE_MAX_EXECUTION_THREADS = -1;
    public static final String CONFIG_OF_MSE_MAX_EXECUTION_THREADS_EXCEED_STRATEGY =
        MSE_CONFIG_PREFIX + "." + MAX_EXECUTION_THREADS + ".exceed.strategy";
    public static final String DEFAULT_MSE_MAX_EXECUTION_THREADS_EXCEED_STRATEGY = "ERROR";

    // For group-by queries with order-by clause, the tail groups are trimmed off to reduce the memory footprint. To
    // ensure the accuracy of the result, {@code max(limit * 5, minTrimSize)} groups are retained. When
    // {@code minTrimSize} is non-positive, trim is disabled.
    //
    // Caution:
    // Setting trim size to non-positive value (disable trim) or large value gives more accurate result, but can
    // potentially cause higher memory pressure.
    //
    // Trim can be applied in the following stages:
    // - Segment level: after getting the segment level results, before merging them into server level results.
    // - Server level: while merging the segment level results into server level results.
    // - Broker level: while merging the server level results into broker level results. (SSE only)
    // - MSE intermediate stage (MSE only)
    public static final String MIN_SEGMENT_GROUP_TRIM_SIZE = "min.segment.group.trim.size";
    public static final String CONFIG_OF_QUERY_EXECUTOR_MIN_SEGMENT_GROUP_TRIM_SIZE =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MIN_SEGMENT_GROUP_TRIM_SIZE;
    public static final int DEFAULT_QUERY_EXECUTOR_MIN_SEGMENT_GROUP_TRIM_SIZE = -1;
    public static final String MIN_SERVER_GROUP_TRIM_SIZE = "min.server.group.trim.size";
    public static final String CONFIG_OF_QUERY_EXECUTOR_MIN_SERVER_GROUP_TRIM_SIZE =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MIN_SERVER_GROUP_TRIM_SIZE;
    // Match the value of GroupByUtils.DEFAULT_MIN_NUM_GROUPS
    public static final int DEFAULT_QUERY_EXECUTOR_MIN_SERVER_GROUP_TRIM_SIZE = 5000;
    public static final String GROUPBY_TRIM_THRESHOLD = "groupby.trim.threshold";
    public static final String CONFIG_OF_QUERY_EXECUTOR_GROUPBY_TRIM_THRESHOLD =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + GROUPBY_TRIM_THRESHOLD;
    public static final int DEFAULT_QUERY_EXECUTOR_GROUPBY_TRIM_THRESHOLD = 1_000_000;
    /// Default for [Broker.Request.QueryOptionKey#EXPRESSION_DICT_SIZE_THRESHOLD].
    public static final int DEFAULT_EXPRESSION_DICT_SIZE_THRESHOLD = 10_000;
    /// Server-wide override of [#DEFAULT_EXPRESSION_DICT_SIZE_THRESHOLD], applied to queries that do not set the
    /// query option. 0 turns the dictionary evaluation of filter expressions off on the server.
    public static final String EXPRESSION_DICT_SIZE_THRESHOLD = "expression.dict.size.threshold";
    public static final String CONFIG_OF_QUERY_EXECUTOR_EXPRESSION_DICT_SIZE_THRESHOLD =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + EXPRESSION_DICT_SIZE_THRESHOLD;
    /// Default for [Broker.Request.QueryOptionKey#EXPRESSION_DICT_FILTER_MODE]. The dictionary evaluation is off by
    /// default: with a selective filter that has no cheap row count, such as a range index, it can be slower than the
    /// evaluation per row.
    public static final ExpressionDictFilterMode DEFAULT_EXPRESSION_DICT_FILTER_MODE = ExpressionDictFilterMode.OFF;
    /// Server-wide override of [#DEFAULT_EXPRESSION_DICT_FILTER_MODE], applied to queries that do not set the query
    /// option, for example `auto`.
    public static final String EXPRESSION_DICT_FILTER_MODE = "expression.dict.filter.mode";
    public static final String CONFIG_OF_QUERY_EXECUTOR_EXPRESSION_DICT_FILTER_MODE =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + EXPRESSION_DICT_FILTER_MODE;

    /// How the server evaluates a filter predicate on a function of a single dictionary-encoded column
    /// ([Broker.Request.QueryOptionKey#EXPRESSION_DICT_FILTER_MODE]).
    ///
    /// With the dictionary evaluation, the server runs the function once per dictionary value of the segment, keeps
    /// the matching dictionary ids, and filters on them like a predicate on the column: with the sorted index, the
    /// inverted index or a scan of the dictionary ids. It applies only when the function is deterministic and
    /// returns null for a null argument, and when the dictionary has at most
    /// [Broker.Request.QueryOptionKey#EXPRESSION_DICT_SIZE_THRESHOLD] values. In the other cases, the server
    /// evaluates the function once per row.
    public enum ExpressionDictFilterMode {
      /// Always evaluate the function once per row. This is the default.
      OFF,
      /// Use the dictionary evaluation when it applies, and choose the filter operator like for a predicate on the
      /// column. An index-based filter in the same AND that matches few rows keeps the evaluation per row.
      AUTO,
      /// Like [#AUTO], but use the inverted index whenever the column has one. A sorted column keeps its sorted index.
      INVERTED,
      /// Like [#AUTO], but always scan the dictionary ids of the forward index, also when the column has an index.
      SCAN
    }
    // Do sort-aggregation when LIMIT is below this threshold
    public static final int DEFAULT_SORT_AGGREGATE_LIMIT_THRESHOLD = 10_000;
    // Use sequential instead of pair-wise combine for sort-aggr when numSegments is below this threshold
    // Sequential combine utilizes N + 1 threads, N for processing and 1 for merge. Pair-wise only uses N.
    public static final int DEFAULT_SORT_AGGREGATE_SEQUENTIAL_COMBINE_NUM_SEGMENTS_THRESHOLD =
        Runtime.getRuntime().availableProcessors();

    /// Selects the streaming k-way-merge selection ORDER BY combine
    /// ([Broker.Request.QueryOptionKey#SORTED_SELECTION_MERGE_MODE]).
    ///
    /// The merge runs single-threaded on the consumer thread, so it trades `maxExecutionThreads` worth of parallel
    /// segment processing for the ability to emit sorted blocks incrementally. That trade only pays off when the
    /// segments are physically sorted on the leading ORDER BY column, since an unsorted child must do a full scan
    /// plus top-K synchronously before the merge can take its first row.
    public enum SortedSelectionMergeMode {
      /// Never use the streaming merge. Selection ORDER BY keeps its existing combine operators.
      OFF,
      /// Always use the streaming merge, including when the leading ORDER BY expression is not an identifier and no
      /// segment is sorted. Children then materialize their top-K eagerly and the merge is strictly slower than
      /// [#OFF]; intended for benchmarking and A/B, not for production traffic.
      ON,
      /// Use the streaming merge only when at least
      /// [Broker.Request.QueryOptionKey#SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO] of the queried segments are
      /// physically sorted on the leading ORDER BY column. Decided from segment metadata alone, without acquiring
      /// any segment.
      ///
      /// Experimental, like [#ON]: the default ratio is not measured yet, and the check ignores segment size and
      /// overlap, so it does not predict a speedup (#19924).
      AUTO
    }

    public static final SortedSelectionMergeMode DEFAULT_SORTED_SELECTION_MERGE_MODE =
        SortedSelectionMergeMode.OFF;

    /// Default for [Broker.Request.QueryOptionKey#SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO].
    ///
    /// Consuming segments are never reported as sorted ([org.apache.pinot.segment.spi.datasource.DataSourceMetadata]
    /// on a mutable segment hardcodes `isSorted()` to false), so a realtime table always has a few unsorted segments
    /// among many sorted ones. This default is chosen to tolerate that while still rejecting a mostly-unsorted table.
    /// It is a starting point rather than a measured optimum.
    public static final double DEFAULT_SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO = 0.8;
    /// Server-wide override of [#DEFAULT_SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO], applied to queries that do not
    /// set the query option.
    public static final String SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO =
        "sorted.selection.merge.auto.min.sorted.ratio";
    public static final String CONFIG_OF_QUERY_EXECUTOR_SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO;

    /// Default output block size (rows) for the streaming selection ORDER BY combine
    /// ([Broker.Request.QueryOptionKey#SORTED_SELECTION_MERGE_BLOCK_SIZE]).
    public static final int DEFAULT_SORTED_SELECTION_MERGE_BLOCK_SIZE = 10_000;
    /// Server-wide override of [#DEFAULT_SORTED_SELECTION_MERGE_BLOCK_SIZE], applied to queries that do not set the
    /// query option.
    public static final String SORTED_SELECTION_MERGE_BLOCK_SIZE = "sorted.selection.merge.block.size";
    public static final String CONFIG_OF_QUERY_EXECUTOR_SORTED_SELECTION_MERGE_BLOCK_SIZE =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + SORTED_SELECTION_MERGE_BLOCK_SIZE;
    public static final String CONFIG_OF_MSE_MIN_GROUP_TRIM_SIZE = MSE_CONFIG_PREFIX + ".min.group.trim.size";
    // Match the value of GroupByUtils.DEFAULT_MIN_NUM_GROUPS
    public static final int DEFAULT_MSE_MIN_GROUP_TRIM_SIZE = 5000;

    // TODO: Merge this with "mse"
    /// The ExecutorServiceProvider to use for execution threads, which are the ones that execute
    /// MultiStageOperators (and SSE operators in the leaf stages).
    ///
    /// It is recommended to use cached. In case fixed is used, it should use a large enough number of threads or
    /// parent operators may consume all threads.
    /// In Java 21 or newer, virtual threads are a good solution. Although Apache Pinot doesn't include this option yet,
    /// it is trivial to implement that plugin.
    ///
    /// See QueryRunner
    public static final String MULTISTAGE_EXECUTOR = "multistage.executor";
    public static final String MULTISTAGE_EXECUTOR_CONFIG_PREFIX =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + MULTISTAGE_EXECUTOR;
    public static final String DEFAULT_MULTISTAGE_EXECUTOR_TYPE = "cached";
    /// The ExecutorServiceProvider to be used for submission threads, which are the ones
    /// that receive requests in protobuf and transform them into MultiStageOperators.
    ///
    /// It is recommended to use a fixed thread pool, given submission code should not block.
    ///
    /// See QueryServer
    public static final String MULTISTAGE_SUBMISSION_EXEC_CONFIG_PREFIX =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + "multistage.submission";
    public static final String DEFAULT_MULTISTAGE_SUBMISSION_EXEC_TYPE = "fixed";

    // Enable SSE & MSE task throttling on critical heap usage.
    public static final String CONFIG_OF_ENABLE_QUERY_SCHEDULER_THROTTLING_ON_HEAP_USAGE =
        QUERY_EXECUTOR_CONFIG_PREFIX + ".enableThrottlingOnHeapUsage";
    public static final boolean DEFAULT_ENABLE_QUERY_SCHEDULER_THROTTLING_ON_HEAP_USAGE = false;

    /// The ExecutorServiceProvider to be used for timeseries threads.
    ///
    /// It is recommended to use a cached thread pool, given timeseries endpoints are blocking.
    ///
    /// See QueryServer
    public static final String MULTISTAGE_TIMESERIES_EXEC_CONFIG_PREFIX =
        QUERY_EXECUTOR_CONFIG_PREFIX + "." + "timeseries";
    public static final String DEFAULT_TIMESERIES_EXEC_CONFIG_PREFIX = "cached";
    /* End of query executor related configs */

    public static final String CONFIG_OF_TRANSFORM_FUNCTIONS = "pinot.server.transforms";
    public static final String CONFIG_OF_SERVER_QUERY_REWRITER_CLASS_NAMES = "pinot.server.query.rewriter.class.names";
    public static final String CONFIG_OF_SERVER_QUERY_REGEX_CLASS = "pinot.server.query.regex.class";
    public static final String DEFAULT_SERVER_QUERY_REGEX_CLASS = "JAVA_UTIL";
    public static final String CONFIG_OF_ENABLE_QUERY_CANCELLATION = "pinot.server.enable.query.cancellation";
    public static final boolean DEFAULT_ENABLE_QUERY_CANCELLATION = true;
    /// How long after the broker's deadline (`InstanceRequest.deadlineMs`) a request may arrive and still be executed,
    /// allowing for clock skew between broker and server. A negative value disables the check.
    public static final String CONFIG_OF_REQUEST_DEADLINE_CLOCK_SKEW_MS =
        "pinot.server.request.deadline.clock.skew.ms";
    public static final long DEFAULT_REQUEST_DEADLINE_CLOCK_SKEW_MS = 10_000L;
    public static final String CONFIG_OF_NETTY_SERVER_ENABLED = "pinot.server.netty.enabled";
    public static final boolean DEFAULT_NETTY_SERVER_ENABLED = true;
    public static final String CONFIG_OF_ENABLE_GRPC_SERVER = "pinot.server.grpc.enable";
    public static final boolean DEFAULT_ENABLE_GRPC_SERVER = true;
    public static final String CONFIG_OF_GRPC_PORT = "pinot.server.grpc.port";
    public static final int DEFAULT_GRPC_PORT = 8090;
    public static final String CONFIG_OF_GRPCTLS_SERVER_ENABLED = "pinot.server.grpctls.enabled";
    public static final boolean DEFAULT_GRPCTLS_SERVER_ENABLED = false;
    public static final String CONFIG_OF_NETTYTLS_SERVER_ENABLED = "pinot.server.nettytls.enabled";
    public static final boolean DEFAULT_NETTYTLS_SERVER_ENABLED = false;
    public static final String CONFIG_OF_SWAGGER_SERVER_ENABLED = "pinot.server.swagger.enabled";
    public static final boolean DEFAULT_SWAGGER_SERVER_ENABLED = true;
    public static final String CONFIG_OF_SWAGGER_USE_HTTPS = "pinot.server.swagger.use.https";
    public static final String CONFIG_OF_ADMIN_API_PORT = "pinot.server.adminapi.port";
    public static final int DEFAULT_ADMIN_API_PORT = 8097;
    public static final String CONFIG_OF_SERVER_RESOURCE_PACKAGES = "server.restlet.api.resource.packages";
    public static final String DEFAULT_SERVER_RESOURCE_PACKAGES = "org.apache.pinot.server.api.resources";

    public static final String PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY = "pinot.server.storage.factory";
    public static final String PREFIX_OF_CONFIG_OF_PINOT_CRYPTER = "pinot.server.crypter";
    public static final String CONFIG_OF_VALUE_PRUNER_IN_PREDICATE_THRESHOLD =
        "pinot.server.query.executor.pruner.columnvaluesegmentpruner.inpredicate.threshold";
    /// Default IN-pruning threshold. Negative means always prune.
    /// Can be overridden per query via [Request.QueryOptionKey#IN_PREDICATE_PRUNING_THRESHOLD].
    public static final int DEFAULT_VALUE_PRUNER_IN_PREDICATE_THRESHOLD = 10;

    /// Service token for accessing protected controller APIs.
    /// E.g. null (auth disabled), "Basic abcdef..." (basic auth), "Bearer 123def..." (oauth2)
    public static final String CONFIG_OF_AUTH = KEY_OF_AUTH;

    // Configuration to consider the server ServiceStatus as being STARTED if the percent of resources (tables) that
    // are ONLINE for this this server has crossed the threshold percentage of the total number of tables
    // that it is expected to serve.
    public static final String CONFIG_OF_SERVER_MIN_RESOURCE_PERCENT_FOR_START =
        "pinot.server.startup.minResourcePercent";
    public static final double DEFAULT_SERVER_MIN_RESOURCE_PERCENT_FOR_START = 100.0;
    public static final String CONFIG_OF_STARTUP_REALTIME_CONSUMPTION_CATCHUP_WAIT_MS =
        "pinot.server.starter.realtimeConsumptionCatchupWaitMs";
    public static final int DEFAULT_STARTUP_REALTIME_CONSUMPTION_CATCHUP_WAIT_MS = 0;
    public static final String CONFIG_OF_ENABLE_REALTIME_OFFSET_BASED_CONSUMPTION_STATUS_CHECKER =
        "pinot.server.starter.enableRealtimeOffsetBasedConsumptionStatusChecker";
    public static final boolean DEFAULT_ENABLE_REALTIME_OFFSET_BASED_CONSUMPTION_STATUS_CHECKER = false;

    public static final String CONFIG_OF_ENABLE_REALTIME_FRESHNESS_BASED_CONSUMPTION_STATUS_CHECKER =
        "pinot.server.starter.enableRealtimeFreshnessBasedConsumptionStatusChecker";
    public static final boolean DEFAULT_ENABLE_REALTIME_FRESHNESS_BASED_CONSUMPTION_STATUS_CHECKER = false;
    // This configuration is in place to avoid servers getting stuck checking for freshness in
    // cases where they will never be able to reach the freshness threshold or the latest offset.
    // The only current case where we have seen this is low volume streams using read_committed
    // because of transactional publishes where the last message in the stream is an
    // un-consumable kafka control message, and it is impossible to tell if the consumer is stuck
    // or some offsets will never be consumable. The offset catch-up checks now compare the consumer's
    // stream position, which moves past such control records once the consumer polls past them, so
    // that case no longer depends on this timeout.
    //
    // When in doubt, do not enable this configuration as it can cause a lagged server to start
    // serving queries.
    public static final String CONFIG_OF_REALTIME_FRESHNESS_IDLE_TIMEOUT_MS =
        "pinot.server.starter.realtimeFreshnessIdleTimeoutMs";
    public static final int DEFAULT_REALTIME_FRESHNESS_IDLE_TIMEOUT_MS = 0;
    public static final String CONFIG_OF_STARTUP_REALTIME_MIN_FRESHNESS_MS =
        "pinot.server.starter.realtimeMinFreshnessMs";
    // Use 10 seconds by default so high volume stream are able to catch up.
    // This is also the default in the case a user misconfigures this by setting to <= 0.
    public static final int DEFAULT_STARTUP_REALTIME_MIN_FRESHNESS_MS = 10000;

    // Config for realtime consumption message rate limit
    public static final String CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT = "pinot.server.consumption.rate.limit";
    public static final String CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT_BYTES =
        "pinot.server.consumption.rate.limit.bytes";
    // Default to 0.0 (no limit)
    public static final double DEFAULT_SERVER_CONSUMPTION_RATE_LIMIT = 0.0;

    // Configs for server-side realtime ingestion OOM protection. These are consumed from the instance data manager
    // config subset, so the user-facing property prefix is pinot.server.instance.
    public static final String CONFIG_OF_SERVER_INGESTION_OOM_PROTECTION_MODE =
        "ingestion.oom.protection.mode";
    public static final String DEFAULT_SERVER_INGESTION_OOM_PROTECTION_MODE = "DISABLE";
    public static final String CONFIG_OF_SERVER_INGESTION_OOM_PROTECTION_HEAP_USAGE_THROTTLE_THRESHOLD =
        "ingestion.oom.protection.heapUsageThrottleThreshold";
    public static final double DEFAULT_SERVER_INGESTION_OOM_PROTECTION_HEAP_USAGE_THROTTLE_THRESHOLD = 0.95;
    public static final String CONFIG_OF_SERVER_INGESTION_OOM_PROTECTION_HEAP_USAGE_RECOVERY_THRESHOLD =
        "ingestion.oom.protection.heapUsageRecoveryThreshold";
    public static final double DEFAULT_SERVER_INGESTION_OOM_PROTECTION_HEAP_USAGE_RECOVERY_THRESHOLD = 0.90;
    public static final String CONFIG_OF_SERVER_INGESTION_OOM_PROTECTION_CHECK_INTERVAL_MS =
        "ingestion.oom.protection.checkIntervalMs";
    public static final long DEFAULT_SERVER_INGESTION_OOM_PROTECTION_CHECK_INTERVAL_MS = 1_000L;
    public static final String CONFIG_OF_SERVER_INGESTION_OOM_PROTECTION_GC_INTERVAL_MS =
        "ingestion.oom.protection.gcIntervalMs";
    public static final long DEFAULT_SERVER_INGESTION_OOM_PROTECTION_GC_INTERVAL_MS = 30_000L;

    /// Max time a pauseless segment re-ingestion job (server API `POST /reingestSegment/{segmentName}`) waits for
    /// consumption to reach the segment end offset before failing. Read when each job starts consuming.
    ///
    /// Can also be set via cluster config, which is applied without a restart and takes precedence over the server
    /// config, so that operators can change the timeout of all servers at runtime. Notes on the cluster config:
    /// - Only this exact key is applied without a restart, e.g. not a `pinot.all.` prefixed or differently cased key.
    /// - When it is removed or invalid, the server config is used, which includes the cluster configs copied into it at
    ///   server startup. So to change the timeout, set a new valid value instead of removing it.
    public static final String CONFIG_OF_REINGESTION_CONSUMPTION_TIMEOUT_MS =
        "pinot.server.reingestion.consumption.timeoutMs";
    public static final long DEFAULT_REINGESTION_CONSUMPTION_TIMEOUT_MS = 1_800_000L; // 30 minutes

    public static final String CONFIG_OF_MMAP_DEFAULT_ADVICE = "pinot.server.mmap.advice.default";
    public static final String PREFIX_OF_CONFIG_OF_SEGMENT_FETCHER_FACTORY = "pinot.server.segment.fetcher";

    // Configs for server starter startup/shutdown checks
    // Startup: timeout for the startup checks
    public static final String CONFIG_OF_STARTUP_TIMEOUT_MS = "pinot.server.startup.timeoutMs";
    public static final long DEFAULT_STARTUP_TIMEOUT_MS = 600_000L;
    // Startup: enable service status check before claiming server up
    public static final String CONFIG_OF_STARTUP_ENABLE_SERVICE_STATUS_CHECK =
        "pinot.server.startup.enableServiceStatusCheck";
    public static final boolean DEFAULT_STARTUP_ENABLE_SERVICE_STATUS_CHECK = true;
    // The timeouts above determine how long servers will poll their status before giving up.
    // This configuration determines what we do when we give up. By default, we will mark the
    // server as healthy and start the query server. If this is set to true, we instead throw
    // an exception and exit the server. This is useful if you want to ensure that the server
    // is always fully ready before accepting queries. But note that this can cause the server
    // to never be healthy if there is some reason that it can never reach a GOOD status.
    public static final String CONFIG_OF_EXIT_ON_SERVICE_STATUS_CHECK_FAILURE =
        "pinot.server.startup.exitOnServiceStatusCheckFailure";
    public static final boolean DEFAULT_EXIT_ON_SERVICE_STATUS_CHECK_FAILURE = false;
    public static final String CONFIG_OF_STARTUP_SERVICE_STATUS_CHECK_INTERVAL_MS =
        "pinot.server.startup.serviceStatusCheckIntervalMs";
    public static final long DEFAULT_STARTUP_SERVICE_STATUS_CHECK_INTERVAL_MS = 10_000L;
    // Shutdown: timeout for the shutdown checks
    public static final String CONFIG_OF_SHUTDOWN_TIMEOUT_MS = "pinot.server.shutdown.timeoutMs";
    public static final long DEFAULT_SHUTDOWN_TIMEOUT_MS = 600_000L;
    // Shutdown: enable query check before shutting down the server
    //           Will drain queries (no incoming queries and all existing queries finished)
    public static final String CONFIG_OF_SHUTDOWN_ENABLE_QUERY_CHECK = "pinot.server.shutdown.enableQueryCheck";
    public static final boolean DEFAULT_SHUTDOWN_ENABLE_QUERY_CHECK = true;
    // Shutdown: threshold to mark that there is no incoming queries, use max query time as the default threshold
    public static final String CONFIG_OF_SHUTDOWN_NO_QUERY_THRESHOLD_MS = "pinot.server.shutdown.noQueryThresholdMs";
    // Shutdown: enable resource check before shutting down the server
    //           Will wait until all the resources in the external view are neither ONLINE nor CONSUMING
    //           No need to enable this check if startup service status check is enabled
    public static final String CONFIG_OF_SHUTDOWN_ENABLE_RESOURCE_CHECK = "pinot.server.shutdown.enableResourceCheck";
    public static final boolean DEFAULT_SHUTDOWN_ENABLE_RESOURCE_CHECK = false;
    public static final String CONFIG_OF_SHUTDOWN_RESOURCE_CHECK_INTERVAL_MS =
        "pinot.server.shutdown.resourceCheckIntervalMs";
    public static final long DEFAULT_SHUTDOWN_RESOURCE_CHECK_INTERVAL_MS = 10_000L;

    public static final String DEFAULT_COLUMN_MIN_MAX_VALUE_GENERATOR_MODE = "ALL";

    public static final String PINOT_SERVER_METRICS_PREFIX = "pinot.server.metrics.prefix";

    public static final String SERVER_TLS_PREFIX = "pinot.server.tls";
    public static final String SERVER_NETTYTLS_PREFIX = "pinot.server.nettytls";
    public static final String SERVER_GRPCTLS_PREFIX = "pinot.server.grpctls";
    public static final String SERVER_NETTY_PREFIX = "pinot.server.netty";

    public static final String CONFIG_OF_LOGGER_ROOT_DIR = "pinot.server.logger.root.dir";

    public static final String LUCENE_MAX_REFRESH_THREADS = "pinot.server.lucene.max.refresh.threads";
    public static final int DEFAULT_LUCENE_MAX_REFRESH_THREADS = 1;
    public static final String LUCENE_MIN_REFRESH_INTERVAL_MS = "pinot.server.lucene.min.refresh.interval.ms";
    public static final int DEFAULT_LUCENE_MIN_REFRESH_INTERVAL_MS = 10;

    public static final String CONFIG_OF_MESSAGES_COUNT_REFRESH_INTERVAL_SECONDS =
        "pinot.server.messagesCount.refreshIntervalSeconds";
    public static final int DEFAULT_MESSAGES_COUNT_REFRESH_INTERVAL_SECONDS = 30;
    // Max PageCache Warmup duration
    public static final String MAX_PAGECACHE_WARMUP_DURATION_MS = "pinot.server.max.pagecache.warmup.duration.ms";
    public static final int DEFAULT_MAX_PAGECACHE_WARMUP_DURATION_MS = 180_000;
    // Fraction of per‑replica QPS that page‑cache warm‑up runs at during a segment refresh.
    // Example: quota=100QPS, replicas=2 ⇒ per‑replica=50QPS; at rate=0.2, warm‑up runs at 10QPS.
    public static final String MAX_PAGECACHE_REFRESH_WARMUP_QPS_RATE =
        "pinot.server.max.pagecache.refresh.warmup.qps.rate";
    public static final double DEFAULT_MAX_PAGECACHE_REFRESH_WARMUP_QPS_RATE = 0.2;

    public static class SegmentCompletionProtocol {
      public static final String PREFIX_OF_CONFIG_OF_SEGMENT_UPLOADER = "pinot.server.segment.uploader";

      /// Deprecated. Enable legacy https configs for segment upload.
      /// Use server-wide TLS configs instead.
      @Deprecated
      public static final String CONFIG_OF_CONTROLLER_HTTPS_ENABLED = "enabled";

      /// Deprecated. Set the legacy https port for segment upload.
      /// Use server-wide TLS configs instead.
      @Deprecated
      public static final String CONFIG_OF_CONTROLLER_HTTPS_PORT = "controller.port";

      public static final String CONFIG_OF_SEGMENT_UPLOAD_REQUEST_TIMEOUT_MS = "upload.request.timeout.ms";

      /// Specify connection scheme to use for controller upload connections. Defaults to "http"
      public static final String CONFIG_OF_PROTOCOL = "protocol";

      /// Service token for accessing protected controller APIs.
      /// E.g. null (auth disabled), "Basic abcdef..." (basic auth), "Bearer 123def..." (oauth2)
      public static final String CONFIG_OF_SEGMENT_UPLOADER_AUTH = KEY_OF_AUTH;

      public static final int DEFAULT_SEGMENT_UPLOAD_REQUEST_TIMEOUT_MS = 300_000;
      public static final int DEFAULT_OTHER_REQUESTS_TIMEOUT = 10_000;
    }

    public static final String DEFAULT_METRICS_PREFIX = "pinot.server.";
    public static final String CONFIG_OF_ENABLE_TABLE_LEVEL_METRICS = "pinot.server.enableTableLevelMetrics";
    public static final boolean DEFAULT_ENABLE_TABLE_LEVEL_METRICS = true;
    public static final String CONFIG_OF_ALLOWED_TABLES_FOR_EMITTING_METRICS =
        "pinot.server.allowedTablesForEmittingMetrics";
    public static final String ACCESS_CONTROL_FACTORY_CLASS = "pinot.server.admin.access.control.factory.class";
    public static final String DEFAULT_ACCESS_CONTROL_FACTORY_CLASS =
        "org.apache.pinot.server.access.AllowAllAccessFactory";
    public static final String PREFIX_OF_CONFIG_OF_ACCESS_CONTROL = "pinot.server.admin.access.control";

    public static final String CONFIG_OF_ENABLE_THREAD_CPU_TIME_MEASUREMENT =
        "pinot.server.instance.enableThreadCpuTimeMeasurement";
    public static final String CONFIG_OF_ENABLE_THREAD_ALLOCATED_BYTES_MEASUREMENT =
        "pinot.server.instance.enableThreadAllocatedBytesMeasurement";
    public static final boolean DEFAULT_ENABLE_THREAD_CPU_TIME_MEASUREMENT = false;
    public static final boolean DEFAULT_THREAD_ALLOCATED_BYTES_MEASUREMENT = false;

    // Predownload related configs
    public static final String CONFIG_OF_PREDOWNLOAD_PARALLELISM = "pinot.server.predownload.parallelism";
    public static final int DEFAULT_PREDOWNLOAD_PARALLELISM = -1; // Use numProcessors * 3 as default
    public static final String CONFIG_OF_PEER_DOWNLOAD_ENABLED = "pinot.server.peer.download.enabled";
    public static final boolean DEFAULT_PEER_DOWNLOAD_ENABLED = false;

    public static final String CONFIG_OF_CURRENT_DATA_TABLE_VERSION = "pinot.server.instance.currentDataTableVersion";

    // Environment Provider Configs
    public static final String PREFIX_OF_CONFIG_OF_ENVIRONMENT_PROVIDER_FACTORY =
        "pinot.server.environmentProvider.factory";
    public static final String ENVIRONMENT_PROVIDER_CLASS_NAME = "pinot.server.environmentProvider.className";

    /// All the keys should be prefixed with [#INSTANCE_DATA_MANAGER_CONFIG_PREFIX]
    public static class Upsert {
      public static final String CONFIG_PREFIX = "upsert";
      public static final String DEFAULT_METADATA_MANAGER_CLASS = "default.metadata.manager.class";
      public static final String DEFAULT_ENABLE_SNAPSHOT = "default.enable.snapshot";
      public static final String DEFAULT_ENABLE_PRELOAD = "default.enable.preload";

      /// @deprecated use [org.apache.pinot.spi.config.table.ingestion.ParallelSegmentConsumptionPolicy)] instead.
      @Deprecated
      public static final String DEFAULT_ALLOW_PARTIAL_UPSERT_CONSUMPTION_DURING_COMMIT =
          "default.allow.partial.upsert.consumption.during.commit";
    }

    /// All the keys should be prefixed with [#INSTANCE_DATA_MANAGER_CONFIG_PREFIX]
    public static class Dedup {
      public static final String CONFIG_PREFIX = "dedup";
      public static final String DEFAULT_METADATA_MANAGER_CLASS = "default.metadata.manager.class";
      public static final String DEFAULT_ENABLE_PRELOAD = "default.enable.preload";
      public static final String DEFAULT_IGNORE_NON_DEFAULT_TIERS = "default.ignore.non.default.tiers";

      /// @deprecated use [org.apache.pinot.spi.config.table.ingestion.ParallelSegmentConsumptionPolicy)] instead.
      @Deprecated
      public static final String DEFAULT_ALLOW_DEDUP_CONSUMPTION_DURING_COMMIT =
          "default.allow.dedup.consumption.during.commit";
    }
  }

  public static class Controller {
    public static final String PREFIX_OF_CONFIG_OF_SEGMENT_FETCHER_FACTORY = "pinot.controller.segment.fetcher";
    public static final String PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY = "pinot.controller.storage.factory";
    public static final String HOST_HTTP_HEADER = "Pinot-Controller-Host";
    public static final String VERSION_HTTP_HEADER = "Pinot-Controller-Version";
    public static final String SEGMENT_NAME_HTTP_HEADER = "Pinot-Segment-Name";
    public static final String TABLE_NAME_HTTP_HEADER = "Pinot-Table-Name";
    public static final String PINOT_QUERY_ERROR_CODE_HEADER = "X-Pinot-Error-Code";
    public static final String INGESTION_DESCRIPTOR = "Pinot-Ingestion-Descriptor";
    public static final String PREFIX_OF_CONFIG_OF_PINOT_CRYPTER = "pinot.controller.crypter";

    public static final String CONFIG_OF_CONTROLLER_METRICS_PREFIX = "controller.metrics.prefix";
    // FYI this is incorrect as it generate metrics named without a dot after pinot.controller part,
    // but we keep this default for backward compatibility in case someone relies on this format
    // see Server or Broker class for correct prefix format you should use
    public static final String DEFAULT_METRICS_PREFIX = "pinot.controller.";

    public static final String CONFIG_OF_INSTANCE_ID = "pinot.controller.instance.id";
    public static final String CONFIG_OF_CONTROLLER_QUERY_REWRITER_CLASS_NAMES =
        "pinot.controller.query.rewriter.class.names";

    // Task Manager configuration
    public static final String CONFIG_OF_TASK_MANAGER_CLASS = "pinot.controller.task.manager.class";
    public static final String DEFAULT_TASK_MANAGER_CLASS =
        "org.apache.pinot.controller.helix.core.minion.PinotTaskManager";

    //Set to true to load all services tagged and compiled with hk2-metadata-generator. Default to False
    public static final String CONTROLLER_SERVICE_AUTO_DISCOVERY = "pinot.controller.service.auto.discovery";
    public static final String CONFIG_OF_LOGGER_ROOT_DIR = "pinot.controller.logger.root.dir";
    public static final String PREFIX_OF_PINOT_CONTROLLER_SEGMENT_COMPLETION = "pinot.controller.segment.completion";
  }

  public static class Minion {
    public static final String CONFIG_OF_METRICS_PREFIX = "pinot.minion.";
    public static final String CONFIG_OF_MINION_ID = "pinot.minion.instance.id";
    public static final String CONFIG_OF_MINION_DATA_DIR = "pinot.minion.instance.dataDir";
    public static final String METADATA_EVENT_OBSERVER_PREFIX = "metadata.event.notifier";

    // Config keys
    public static final String CONFIG_OF_SWAGGER_USE_HTTPS = "pinot.minion.swagger.use.https";
    public static final String CONFIG_OF_METRICS_PREFIX_KEY = "pinot.minion.metrics.prefix";
    public static final String CONFIG_OF_MAX_CONCURRENT_TASKS_PER_INSTANCE =
        "pinot.minion.max.concurrent.tasks.per.instance";
    @Deprecated
    public static final String DEPRECATED_CONFIG_OF_METRICS_PREFIX_KEY = "metricsPrefix";
    public static final String METRICS_REGISTRY_REGISTRATION_LISTENERS_KEY = "metricsRegistryRegistrationListeners";
    public static final String METRICS_CONFIG_PREFIX = "pinot.minion.metrics";

    // Default settings
    public static final int DEFAULT_HELIX_PORT = 9514;
    public static final String DEFAULT_INSTANCE_BASE_DIR =
        System.getProperty("java.io.tmpdir") + File.separator + "PinotMinion";
    public static final String DEFAULT_INSTANCE_DATA_DIR = DEFAULT_INSTANCE_BASE_DIR + File.separator + "data";
    // Use Helix side default if configured to be -1
    public static final int DEFAULT_MAX_CONCURRENT_TASKS_PER_INSTANCE = -1;

    // Add pinot.minion prefix on those configs to be consistent with configs of controller and server.
    public static final String PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY = "pinot.minion.storage.factory";
    public static final String PREFIX_OF_CONFIG_OF_SEGMENT_FETCHER_FACTORY = "pinot.minion.segment.fetcher";
    public static final String PREFIX_OF_CONFIG_OF_SEGMENT_UPLOADER = "pinot.minion.segment.uploader";
    public static final String PREFIX_OF_CONFIG_OF_PINOT_CRYPTER = "pinot.minion.crypter";
    @Deprecated
    public static final String DEPRECATED_PREFIX_OF_CONFIG_OF_PINOT_FS_FACTORY = "storage.factory";
    @Deprecated
    public static final String DEPRECATED_PREFIX_OF_CONFIG_OF_SEGMENT_FETCHER_FACTORY = "segment.fetcher";
    @Deprecated
    public static final String DEPRECATED_PREFIX_OF_CONFIG_OF_SEGMENT_UPLOADER = "segment.uploader";
    @Deprecated
    public static final String DEPRECATED_PREFIX_OF_CONFIG_OF_PINOT_CRYPTER = "crypter";

    /// Service token for accessing protected controller APIs.
    /// E.g. null (auth disabled), "Basic abcdef..." (basic auth), "Bearer 123def..." (oauth2)
    public static final String CONFIG_TASK_AUTH_NAMESPACE = "task.auth";
    public static final String MINION_TLS_PREFIX = "pinot.minion.tls";
    public static final String CONFIG_OF_MINION_QUERY_REWRITER_CLASS_NAMES = "pinot.minion.query.rewriter.class.names";
    public static final String CONFIG_OF_LOGGER_ROOT_DIR = "pinot.minion.logger.root.dir";
    public static final String CONFIG_OF_EVENT_OBSERVER_CLEANUP_DELAY_IN_SEC =
        "pinot.minion.event.observer.cleanupDelayInSec";
    public static final char TASK_LIST_SEPARATOR = ',';
    public static final String CONFIG_OF_ALLOW_DOWNLOAD_FROM_SERVER = "pinot.minion.task.allow.download.from.server";
    public static final String DEFAULT_ALLOW_DOWNLOAD_FROM_SERVER = "false";
  }

  /// Materializes pre-aggregated data into an OFFLINE table based on a user-defined SQL query.
  /// The generator computes a time window and appends it to the SQL; the executor queries the
  /// base table via the broker, builds segments from the results, and uploads them to the MV
  /// table.
  ///
  /// Supports three task modes: `APPEND` (new time windows), `OVERWRITE`
  /// (re-materialize stale partitions), and `DELETE` (remove expired partitions).
  ///
  /// User-facing config keys: `definedSQL`, `bucketTimePeriod`,
  /// `bufferTimePeriod` (optional), `maxNumRecordsPerSegment` (optional, default
  /// [#DEFAULT_MAX_NUM_RECORDS_PER_SEGMENT]).
  public static class MaterializedViewTask {
    public static final String TASK_TYPE = "MaterializedViewTask";

    /// Prefix for the gRPC client config the minion uses to query the broker when materializing
    /// the MV. Set keys under this prefix (e.g. `pinot.minion.materializedview.broker.grpc. usePlainText=false` ,
    /// `.tls.keystore.path=...` ) to enable TLS, raise the max inbound
    /// message size, or tune keepalive.  Without these, the gRPC client connects in plaintext with
    /// defaults — fine for local quickstarts but wrong for any TLS-enabled production cluster.
    ///
    /// Note: per-request auth metadata (Bearer tokens, etc.) is unaffected by this prefix; it
    /// is sourced per task from the task's `AuthProvider` and forwarded as gRPC metadata.
    public static final String MINION_BROKER_GRPC_CONFIG_PREFIX = "pinot.minion.materializedview.broker.grpc";

    public static final String DEFINED_SQL_KEY = "definedSQL";
    public static final String BUCKET_TIME_PERIOD_KEY = "bucketTimePeriod";
    public static final String BUFFER_TIME_PERIOD_KEY = "bufferTimePeriod";
    public static final String MAX_NUM_RECORDS_PER_SEGMENT_KEY = "maxNumRecordsPerSegment";

    public static final String WINDOW_START_MS_KEY = "windowStartMs";
    public static final String WINDOW_END_MS_KEY = "windowEndMs";
    public static final String SOURCE_TABLE_NAME_KEY = "sourceTableName";
    public static final String PARTITION_FINGERPRINTS_KEY = "partitionFingerprints";

    /// Generator-populated copy of the user's declared `LIMIT` value from `definedSQL`.
    /// Passed through to the executor so it can detect result-set truncation (when the query
    /// actually returned `LIMIT`-many rows, the window is almost certainly incomplete and
    /// must not be marked VALID / advance the runtime watermark).
    public static final String EFFECTIVE_LIMIT_KEY = "effectiveLimit";

    public static final String TASK_MODE_KEY = "taskMode";
    public static final String TASK_MODE_APPEND = "APPEND";
    public static final String TASK_MODE_OVERWRITE = "OVERWRITE";
    public static final String TASK_MODE_DELETE = "DELETE";

    public static final int DEFAULT_MAX_NUM_RECORDS_PER_SEGMENT = 5_000_000;

    /// Maximum number of APPEND task windows to schedule in a single generator cycle.
    /// Increase this to back-fill historical data faster. Default 4 lets a typical onboarding
    /// back-fill complete in roughly `N/4` scheduling cycles instead of `N` for a
    /// single-task-per-cycle setup, while keeping minion-pool contention bounded.
    public static final String MAX_TASKS_PER_BATCH_KEY = "maxTasksPerBatch";
    public static final int DEFAULT_MAX_TASKS_PER_BATCH = 4;

    /// Per-MV staleness SLO.  Broker excludes the MV from rewrite when
    /// `(now - watermarkMs) > stalenessThresholdMs`, falling back to the base table.
    /// Operators set this to bound the maximum age of MV-served data.  Default `0` means
    /// "no SLO check" (broker uses any MV with a non-zero watermark).
    public static final String STALENESS_THRESHOLD_MS_KEY = "stalenessThresholdMs";
    public static final long DEFAULT_STALENESS_THRESHOLD_MS = 0L;

    /// Hard upper bound on the user-facing `maxTasksPerBatch` config - values above this
    /// are rejected at table-create time. Distinct from the internal scheduler-loop iteration
    /// cap (which can be larger because it covers historical-VALID skip work, not just slot
    /// count).
    public static final int MAX_TASKS_PER_BATCH_USER_CAP = 1_000;

    /// Auto-injected `LIMIT` value used when `definedSQL` omits an explicit LIMIT.
    ///
    /// Without this, the broker would silently apply its cluster-wide default query limit
    /// (see `pinot.broker.default.query.limit`, default 10) to MV-generation queries and
    /// truncate every window to that many rows - the executor's saturation gate cannot detect
    /// such truncation because it never sees the broker's silent override.
    public static final int DEFAULT_MATERIALIZED_VIEW_QUERY_LIMIT = 1_000_000;

    /// Hard upper bound on any user-declared LIMIT in `definedSQL`. Capped at
    /// `100_000_000` so a single window cannot OOM the executor - the executor must
    /// accumulate all returned rows in memory before the saturation gate can detect truncation.
    /// Operators with legitimately larger windows must split via narrower `bucketTimePeriod`
    /// or filters in `definedSQL`.
    public static final int MAX_MATERIALIZED_VIEW_QUERY_LIMIT = 100_000_000;

    // -------------------------------------------------------------------------
    //  Cluster-config keys that override the compile-time defaults above.
    //
    //  All keys are read live from Helix CLUSTER scope on each consumer-site
    //  call — no controller / minion restart is required for a value change
    //  to take effect.  When a key is unset, malformed, or non-positive, the
    //  compile-time default applies.
    //
    //  Use `pinot-admin.sh ClusterConfig` or the controller REST endpoint
    //  /cluster/configs to set / update / unset these.
    // -------------------------------------------------------------------------

    /// Cluster-config key. Overrides [#DEFAULT_MATERIALIZED_VIEW_QUERY_LIMIT].
    public static final String CLUSTER_CONFIG_KEY_DEFAULT_QUERY_LIMIT =
        "pinot.materialized.view.query.default.limit";

    /// Cluster-config key. Overrides [#MAX_MATERIALIZED_VIEW_QUERY_LIMIT].
    public static final String CLUSTER_CONFIG_KEY_MAX_QUERY_LIMIT =
        "pinot.materialized.view.query.max.limit";

    /// Cluster-config key. Overrides [#MAX_TASKS_PER_BATCH_USER_CAP].
    public static final String CLUSTER_CONFIG_KEY_MAX_TASKS_PER_BATCH_CAP =
        "pinot.materialized.view.scheduler.max.tasks.per.batch.cap";

    /// Cluster-config key. Overrides the scheduler's internal batch-loop iteration cap.
    public static final String CLUSTER_CONFIG_KEY_MAX_BATCH_LOOP_ITERATIONS =
        "pinot.materialized.view.scheduler.max.batch.loop.iterations";

    /// Cluster-config key. Overrides the executor's runtime-znode CAS retry budget.
    public static final String CLUSTER_CONFIG_KEY_MAX_RUNTIME_UPDATE_ATTEMPTS =
        "pinot.materialized.view.executor.runtime.update.max.attempts";

    /// Cluster-config key. Overrides the consistency manager's debounce window (ms).
    public static final String CLUSTER_CONFIG_KEY_CONSISTENCY_DEBOUNCE_MS =
        "pinot.materialized.view.consistency.debounce.ms";

    /// Cluster-config key. Overrides the interval (ms) of the consistency manager's periodic
    /// VALID-empty re-evaluation sweep.  The sweep re-marks in-coverage `VALID-empty` buckets
    /// STALE when their source window has regained segments, so a DELETE-backfill that raced the
    /// commit guard self-heals without waiting for a fresh base-table change.  Non-positive values
    /// fall back to the compile-time default.
    public static final String CLUSTER_CONFIG_KEY_CONSISTENCY_EMPTY_SWEEP_INTERVAL_MS =
        "pinot.materialized.view.consistency.empty.sweep.interval.ms";
  }

  public static class ControllerJob {
    /// Controller job ZK props
    public static final String JOB_TYPE = "jobType";
    public static final String TABLE_NAME_WITH_TYPE = "tableName";
    public static final String TENANT_NAME = "tenantName";
    public static final String JOB_ID = "jobId";
    public static final String SUBMISSION_TIME_MS = "submissionTimeMs";
    public static final String MESSAGE_COUNT = "messageCount";

    public static final Integer DEFAULT_MAXIMUM_CONTROLLER_JOBS_IN_ZK = 100;

    /// Segment reload job ZK props
    public static final String SEGMENT_RELOAD_JOB_SEGMENT_NAME = "segmentName";
    public static final String SEGMENT_RELOAD_JOB_INSTANCE_NAME = "instanceName";
    public static final String SEGMENT_RELOAD_JOB_INSTANCE_TO_SEGMENTS_MAP = "instanceToSegmentsMap";
    // Force commit job ZK props
    public static final String CONSUMING_SEGMENTS_FORCE_COMMITTED_LIST = "segmentsForceCommitted";
    public static final String CONSUMING_SEGMENTS_YET_TO_BE_COMMITTED_LIST = "segmentsYetToBeCommitted";
    public static final String NUM_CONSUMING_SEGMENTS_YET_TO_BE_COMMITTED = "numberOfSegmentsYetToBeCommitted";
  }

  // Prefix for query scheduler related features
  public static final String PINOT_QUERY_SCHEDULER_PREFIX = "pinot.query.scheduler";

  public static class Accounting {
    /// Shared prefix for accounting configs. Values under this prefix applies to both brokers and servers.
    public static final String COMMON_PREFIX = "pinot.query.scheduler.accounting";
    /// Broker-specific accounting config prefix. Values under this prefix override values under [#COMMON_PREFIX] on the
    /// broker.
    public static final String BROKER_PREFIX = "pinot.broker.query.accounting";
    /// Server-specific accounting config prefix. Values under this prefix override values under [#COMMON_PREFIX] on the
    /// server.
    public static final String SERVER_PREFIX = "pinot.server.query.accounting";

    /// Config keys within the accounting scope (i.e. the suffix after one of [#COMMON_PREFIX], [#BROKER_PREFIX], or
    /// [#SERVER_PREFIX]). Use these when reading from a config subsetted to the accounting scope.
    public static class Keys {
      public static final String FACTORY_NAME = "factory.name";
      public static final String ENABLE_THREAD_CPU_SAMPLING = "enable.thread.cpu.sampling";
      public static final String ENABLE_THREAD_MEMORY_SAMPLING = "enable.thread.memory.sampling";
      public static final String OOM_PROTECTION_KILLING_QUERY = "oom.enable.killing.query";
      public static final String PUBLISHING_JVM_USAGE = "publishing.jvm.heap.usage";
      public static final String CPU_TIME_BASED_KILLING_ENABLED = "cpu.time.based.killing.enabled";
      public static final String CPU_TIME_BASED_KILLING_THRESHOLD_MS = "cpu.time.based.killing.threshold.ms";
      public static final String PANIC_LEVEL_HEAP_USAGE_RATIO = "oom.panic.heap.usage.ratio";
      public static final String CRITICAL_LEVEL_HEAP_USAGE_RATIO = "oom.critical.heap.usage.ratio";
      public static final String ALARMING_LEVEL_HEAP_USAGE_RATIO = "oom.alarming.usage.ratio";
      public static final String HEAP_USAGE_PUBLISHING_PERIOD_MS = "heap.usage.publishing.period.ms";
      public static final String SLEEP_TIME_MS = "sleep.ms";
      public static final String SLEEP_TIME_DENOMINATOR = "sleep.time.denominator";
      public static final String MIN_MEMORY_FOOTPRINT_TO_KILL_RATIO = "min.memory.footprint.to.kill.ratio";
      public static final String QUERY_KILLED_METRIC_ENABLED = "query.killed.metric.enabled";
      public static final String OOM_PRE_QUERY_KILL_PAUSE_DURATION_MS = "oom.pre.query.kill.pause.duration.ms";
      public static final String OOM_PANIC_ALLOW_PRE_QUERY_KILL_PAUSE = "oom.panic.allow.pre.query.kill.pause";

      /// QUERY WORKLOAD ISOLATION Configs
      ///
      /// This is a set of configs to enable query workload isolation. Queries are classified into workload based on the
      /// QueryOption - WORKLOAD_NAME. The CPU and Memory cost for a workload are set globally in ZK. The CPU and memory
      /// costs are for a certain time duration, called "enforcementWindow". The workload cost is split into smaller
      /// cost for each instance involved in executing queries of the workload.
      ///
      /// At each instance (broker,server), there are two parts to workload isolation:
      /// 1. Workload Cost Collection
      /// 2. Workload Cost Enforcement
      ///
      /// Workload Cost collection happens at various stages of query execution. On server, the resource costs
      /// associated with pruning, planning and execution are collected. On broker, the resource costs associated with
      /// compilation & reduce are collected. WorkloadBudgetManager maintains the budget and usage for each workload in
      /// the instance.
      ///
      /// Workload Enforcement enforces the budget for a workload if the resource usages are exceeded. The queries in
      /// the workload are killed until the enforcementWindow is refreshed.
      ///
      /// More details in the [Design Doc](https://tinyurl.com/2p9vuzbd)
      ///
      /// Pre-req configs for enabling Query Workload Isolation:
      ///  - CommonConstants.Accounting.Keys.FACTORY_NAME = ResourceUsageAccountantFactory
      ///  - CommonConstants.Accounting.Keys.ENABLE_THREAD_CPU_SAMPLING = true
      ///  - CommonConstants.Accounting.Keys.ENABLE_THREAD_MEMORY_SAMPLING = true
      ///  - CommonConstants.Accounting.Keys.ENABLE_THREAD_SAMPLING_MSE = true
      ///  - Instance Config: enableThreadCpuTimeMeasurement = true
      ///  - Instance Config: enableThreadAllocatedBytesMeasurement = true
      public static final String WORKLOAD_ENABLE_COST_COLLECTION = "workload.enable.cost.collection";
      public static final String WORKLOAD_ENABLE_COST_ENFORCEMENT = "workload.enable.cost.enforcement";
      public static final String WORKLOAD_ENFORCEMENT_WINDOW_MS = "workload.enforcement.window.ms";
      public static final String WORKLOAD_SLEEP_TIME_MS = "workload.sleep.time.ms";
      public static final String SECONDARY_WORKLOAD_NAME = "secondary.workload.name";
      public static final String SECONDARY_WORKLOAD_CPU_PERCENTAGE = "secondary.workload.cpu.percentage";
    }

    public static final boolean DEFAULT_ENABLE_THREAD_CPU_SAMPLING = false;
    public static final boolean DEFAULT_ENABLE_THREAD_MEMORY_SAMPLING = false;
    public static final boolean DEFAULT_ENABLE_OOM_PROTECTION_KILLING_QUERY = false;
    public static final boolean DEFAULT_PUBLISHING_JVM_USAGE = false;
    public static final boolean DEFAULT_CPU_TIME_BASED_KILLING_ENABLED = false;
    public static final int DEFAULT_CPU_TIME_BASED_KILLING_THRESHOLD_MS = 30_000;
    public static final float DEFAULT_PANIC_LEVEL_HEAP_USAGE_RATIO = 0.99f;
    public static final float DEFAULT_CRITICAL_LEVEL_HEAP_USAGE_RATIO = 0.96f;
    public static final float DEFAULT_ALARMING_LEVEL_HEAP_USAGE_RATIO = 0.75f;
    public static final int DEFAULT_HEAP_USAGE_PUBLISH_PERIOD = 5000;
    public static final int DEFAULT_SLEEP_TIME_MS = 30;
    public static final int DEFAULT_SLEEP_TIME_DENOMINATOR = 3;
    public static final double DEFAULT_MEMORY_FOOTPRINT_TO_KILL_RATIO = 0.025;
    public static final boolean DEFAULT_QUERY_KILLED_METRIC_ENABLED = false;
    public static final long DEFAULT_OOM_PRE_QUERY_KILL_PAUSE_DURATION_MS = -1;
    public static final boolean DEFAULT_OOM_PANIC_PRE_QUERY_KILL_PAUSE_ENABLED = false;
    public static final boolean DEFAULT_WORKLOAD_ENABLE_COST_COLLECTION = false;
    public static final boolean DEFAULT_WORKLOAD_ENABLE_COST_ENFORCEMENT = false;
    public static final long DEFAULT_WORKLOAD_ENFORCEMENT_WINDOW_MS = 60_000L;
    public static final int DEFAULT_WORKLOAD_SLEEP_TIME_MS = 100;
    public static final String DEFAULT_WORKLOAD_NAME = "default";
    public static final String DEFAULT_SECONDARY_WORKLOAD_NAME = "defaultSecondary";
    public static final double DEFAULT_SECONDARY_WORKLOAD_CPU_PERCENTAGE = 0.0;

    public static final String CONFIG_OF_WORKLOAD_ENABLE_COST_EMISSION =
        "accounting.workload.enable.cost.emission";
    public static final boolean DEFAULT_WORKLOAD_ENABLE_COST_EMISSION = false;

    public static final String CONFIG_OF_WORKLOAD_BUDGET_MANAGER_TYPE_NAME =
        "accounting.workload.budget.manager.factory.name";
    public static final String DEFAULT_WORKLOAD_BUDGET_MANAGER_TYPE_NAME = "default";

    // Scan-based query killing
    public enum ScanKillingMode {
      DISABLED("disabled"),
      LOG_ONLY("logOnly"),
      ENFORCE("enforce");

      private final String _configValue;

      ScanKillingMode(String configValue) {
        _configValue = configValue;
      }

      public String getConfigValue() {
        return _configValue;
      }

      /// Parses a config string into a [ScanKillingMode]. Case-insensitive.
      /// Returns `null` if the value is not recognized.
      public static ScanKillingMode fromConfigValue(String value) {
        if (value == null) {
          return null;
        }
        for (ScanKillingMode mode : values()) {
          if (mode._configValue.equalsIgnoreCase(value)) {
            return mode;
          }
        }
        return null;
      }
    }

    public static final String CONFIG_OF_SCAN_BASED_KILLING_MODE = "accounting.scan.based.killing.mode";
    public static final ScanKillingMode DEFAULT_SCAN_BASED_KILLING_MODE = ScanKillingMode.DISABLED;

    public static final String CONFIG_OF_SCAN_BASED_KILLING_STRATEGY_FACTORY_CLASS_NAME =
        "accounting.scan.based.killing.strategy.factory.class.name";

    public static final String CONFIG_OF_SCAN_BASED_KILLING_MAX_ENTRIES_SCANNED_IN_FILTER =
        "accounting.scan.based.killing.max.entries.scanned.in.filter";
    public static final long DEFAULT_SCAN_BASED_KILLING_MAX_ENTRIES_SCANNED_IN_FILTER = Long.MAX_VALUE;

    public static final String CONFIG_OF_SCAN_BASED_KILLING_MAX_DOCS_SCANNED =
        "accounting.scan.based.killing.max.docs.scanned";
    public static final long DEFAULT_SCAN_BASED_KILLING_MAX_DOCS_SCANNED = Long.MAX_VALUE;

    public static final String CONFIG_OF_SCAN_BASED_KILLING_MAX_ENTRIES_SCANNED_POST_FILTER =
        "accounting.scan.based.killing.max.entries.scanned.post.filter";
    public static final long DEFAULT_SCAN_BASED_KILLING_MAX_ENTRIES_SCANNED_POST_FILTER = Long.MAX_VALUE;
  }

  public static class ExecutorService {
    public static final String PINOT_QUERY_RUNNER_NAME_PREFIX = "pqr-";
    public static final String PINOT_QUERY_RUNNER_NAME_FORMAT = PINOT_QUERY_RUNNER_NAME_PREFIX + "%d";
    public static final String PINOT_QUERY_WORKER_NAME_PREFIX = "pqw-";
    public static final String PINOT_QUERY_WORKER_NAME_FORMAT = PINOT_QUERY_WORKER_NAME_PREFIX + "%d";
  }

  public static class Segment {
    public static class Realtime {
      public enum Status {
        IN_PROGRESS, // The segment is still consuming data
        COMMITTING, // This state will only be utilised by pauseless ingestion when the segment has been consumed but
                    // is yet to be build and uploaded by the server.
        DONE, // The segment has finished consumption and has been committed to the segment store
        UPLOADED; // The segment is uploaded by an external party

        /// Returns `true` if the segment is completed (DONE/UPLOADED), `false` otherwise.
        ///
        /// The segment is
        /// 1. still Consuming if the status is IN_PROGRESS
        /// 2. just done consuming but not yet committed if the status is COMMITTING (for pauseless tables)
        public boolean isCompleted() {
          return (this == DONE) || (this == UPLOADED);
        }
      }

      /// During realtime segment completion, the value of this enum decides how  non-winner servers should replace
      /// the completed segment.
      public enum CompletionMode {
        // default behavior - if the in memory segment in the non-winner server is equivalent to the committed
        // segment, then build and replace, else download
        DEFAULT, // non-winner servers always download the segment, never build it
        DOWNLOAD
      }

      public static final String STATUS = "segment.realtime.status";
      public static final String START_OFFSET = "segment.realtime.startOffset";
      public static final String END_OFFSET = "segment.realtime.endOffset";
      public static final String NUM_REPLICAS = "segment.realtime.numReplicas";
      public static final String FLUSH_THRESHOLD_SIZE = "segment.flush.threshold.size";
      @Deprecated
      public static final String FLUSH_THRESHOLD_TIME = "segment.flush.threshold.time";

      // Deprecated, but kept for backward-compatibility of reading old segments' ZK metadata
      @Deprecated
      public static final String DOWNLOAD_URL = "segment.realtime.download.url";
    }

    // Deprecated, but kept for backward-compatibility of reading old segments' ZK metadata
    @Deprecated
    public static class Offline {
      public static final String DOWNLOAD_URL = "segment.offline.download.url";
      public static final String PUSH_TIME = "segment.offline.push.time";
      public static final String REFRESH_TIME = "segment.offline.refresh.time";
    }

    public static final String START_TIME = "segment.start.time";
    public static final String END_TIME = "segment.end.time";
    public static final String RAW_START_TIME = "segment.start.time.raw";
    public static final String RAW_END_TIME = "segment.end.time.raw";
    public static final String TIME_UNIT = "segment.time.unit";
    public static final String INDEX_VERSION = "segment.index.version";
    public static final String TOTAL_DOCS = "segment.total.docs";
    public static final String CRC = "segment.crc";
    public static final String DATA_CRC = "segment.data.crc";
    public static final String USE_DATA_CRC = "segment.use.data.crc";
    public static final String TIER = "segment.tier";
    public static final String CREATION_TIME = "segment.creation.time";
    public static final String PUSH_TIME = "segment.push.time";
    public static final String REFRESH_TIME = "segment.refresh.time";
    public static final String DOWNLOAD_URL = "segment.download.url";
    public static final String CRYPTER_NAME = "segment.crypter";
    public static final String PARTITION_METADATA = "segment.partition.metadata";
    public static final String CUSTOM_MAP = "custom.map";
    public static final String SIZE_IN_BYTES = "segment.size.in.bytes";

    /// This field is used for parallel push protection to lock the segment globally.
    /// We put the segment upload start timestamp so that if the previous push failed without unlock the segment, the
    /// next upload won't be blocked forever.
    public static final String SEGMENT_UPLOAD_START_TIME = "segment.upload.start.time";

    public static final String SEGMENT_BACKUP_DIR_SUFFIX = ".segment.bak";
    public static final String SEGMENT_TEMP_DIR_SUFFIX = ".segment.tmp";

    public static final String LOCAL_SEGMENT_SCHEME = "file";
    public static final String PEER_SEGMENT_DOWNLOAD_SCHEME = "peer://";
    public static final String METADATA_URI_FOR_PEER_DOWNLOAD = "";

    public static class AssignmentStrategy {
      public static final String BALANCE_NUM_SEGMENT_ASSIGNMENT_STRATEGY = "balanced";
      public static final String ROUND_ROBIN_SEGMENT_ASSIGNMENT_STRATEGY = "roundrobin";
      public static final String REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY = "replicagroup";
      public static final String ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY = "roundrobinreplicagroup";
      public static final String DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY = "allservers";

      // Strategies that can be configured for a table other than a dimension table
      public static final Set<String> CONFIGURABLE_STRATEGIES = Set.of(
          BALANCE_NUM_SEGMENT_ASSIGNMENT_STRATEGY,
          ROUND_ROBIN_SEGMENT_ASSIGNMENT_STRATEGY,
          REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
          ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY
      );
      // Strategies that place a segment by its partition, the only ones the partition column applies to
      public static final Set<String> PARTITION_BASED_STRATEGIES = Set.of(
          REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
          ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY
      );
    }

    public static class BuiltInVirtualColumn {
      public static final String DOCID = "$docId";
      public static final String HOSTNAME = "$hostName";
      public static final String SEGMENTNAME = "$segmentName";
      public static final String PARTITIONID = "$partitionId";

      // Segment metadata virtual columns. Each of them is a constant single-value column within a segment, exposing a
      // piece of the segment metadata to queries. When the underlying metadata is not available (e.g. on a CONSUMING
      // segment, which has no time range and no CRC yet), the column reads as NULL.
      //
      // The three time columns are TIMESTAMP rather than LONG, so the unit is carried by the type instead of by the
      // column name, and query results render them as readable timestamps.

      /// Segment creation time (TIMESTAMP). This is the index creation time recorded in the segment's creation
      /// metadata; for a CONSUMING segment it is the time the consuming segment was created.
      public static final String CREATIONTIME = "$creationTime";
      /// Start of the segment time range (TIMESTAMP), normalized from the time column's own unit.
      /// NULL for segments without a time range, such as CONSUMING segments and tables without a time column.
      public static final String STARTTIME = "$startTime";
      /// End of the segment time range (TIMESTAMP), normalized from the time column's own unit.
      /// NULL for segments without a time range, such as CONSUMING segments and tables without a time column.
      public static final String ENDTIME = "$endTime";
      /// Number of documents in the segment (INT). On a CONSUMING segment this is the number of documents indexed so
      /// far. NOTE: This counts all the documents physically stored in the segment, so for an upsert table it also
      /// includes the documents that have been replaced and are no longer returned by queries.
      public static final String TOTALDOCS = "$totalDocs";
      /// Segment CRC (LONG). NULL on CONSUMING segments, which have no CRC until they are committed.
      /// NOTE: Do not confuse this constant with the enclosing [Segment#CRC], which is the `segment.crc` metadata key.
      public static final String CRC = "$crc";

      /// NOTE: Kept in sync with `BuiltInVirtualColumnDefinitions#DEFINITIONS`, which additionally carries the data
      /// type and single-value/multi-value shape of each column. `BuiltInVirtualColumnDefinitionsTest` asserts the two
      /// agree.
      public static final Set<String> BUILT_IN_VIRTUAL_COLUMNS =
          Set.of(DOCID, HOSTNAME, SEGMENTNAME, PARTITIONID, CREATIONTIME, STARTTIME, ENDTIME, TOTALDOCS, CRC);
    }
  }

  public static class Tier {
    public static final String BACKEND_PROP_DATA_DIR = "dataDir";
  }

  public static class Explain {
    public static class Response {
      public static class ServerResponseStatus {
        public static final String STATUS_ERROR = "ERROR";
        /// Id of the `QueryErrorCode` that goes with [#STATUS_ERROR]. Absent when the error has no code, or when the
        /// server runs a version that does not send it.
        public static final String STATUS_ERROR_CODE = "ERROR_CODE";
        public static final String STATUS_OK = "OK";
      }
    }
  }

  public static class Query {

    public static class Request {
      public static class MetadataKeys {
        /// This is the request id, which may change during the execution.
        public static final String REQUEST_ID = "requestId";
        /// Ths is the correlation id, which is set when the query starts and will not change during the execution.
        /// This value is either set by the client or generated by the broker, in which case it will be equal to the
        /// original request id.
        public static final String CORRELATION_ID = "correlationId";
        public static final String BROKER_ID = "brokerId";
        public static final String ENABLE_TRACE = "enableTrace";
        public static final String ENABLE_STREAMING = "enableStreaming";
        public static final String PAYLOAD_TYPE = "payloadType";

        public static class TimeSeries {
          public static final String LANGUAGE = "language";
          public static final String START_TIME_SECONDS = "startTimeSeconds";
          public static final String WINDOW_SECONDS = "windowSeconds";
          public static final String NUM_ELEMENTS = "numElements";
          public static final String DEADLINE_MS = "deadlineMs";

          public static final String SEGMENT_MAP_ENTRY_PREFIX = "$segmentMapEntry#";

          public static boolean isKeySegmentList(String key) {
            return key.startsWith(SEGMENT_MAP_ENTRY_PREFIX);
          }

          public static String encodeSegmentListKey(String planId) {
            return SEGMENT_MAP_ENTRY_PREFIX + planId;
          }

          /// Returns the plan-id corresponding to the encoded key.
          public static String decodeSegmentListKey(String key) {
            return key.substring(SEGMENT_MAP_ENTRY_PREFIX.length());
          }

          /// Optional segments of a plan: segments the routing manager lets a server skip if it does not have them
          /// yet, e.g. newly pushed segments not yet ONLINE in the external view. A server that does not know the key
          /// ignores it and queries only the required segments.
          public static final String OPTIONAL_SEGMENT_MAP_ENTRY_PREFIX = "$optionalSegmentMapEntry#";

          public static boolean isKeyOptionalSegmentList(String key) {
            return key.startsWith(OPTIONAL_SEGMENT_MAP_ENTRY_PREFIX);
          }

          public static String encodeOptionalSegmentListKey(String planId) {
            return OPTIONAL_SEGMENT_MAP_ENTRY_PREFIX + planId;
          }

          /// Returns the plan-id corresponding to the encoded optional segment list key.
          public static String decodeOptionalSegmentListKey(String key) {
            return key.substring(OPTIONAL_SEGMENT_MAP_ENTRY_PREFIX.length());
          }
        }
      }

      public static class PayloadType {
        public static final String SQL = "sql";
        public static final String BROKER_REQUEST = "brokerRequest";
      }
    }

    public static class Response {
      public static class MetadataKeys {
        public static final String RESPONSE_TYPE = "responseType";

        public static class TimeSeries {
          public static final String PLAN_ID = "planId";
          public static final String ERROR_TYPE = "errorType";
          public static final String ERROR_MESSAGE = "error";
        }
      }

      public static class ResponseType {
        // For streaming response, multiple (could be 0 if no data should be returned, or query encounters exception)
        // data responses will be returned, followed by one single metadata response
        public static final String DATA = "data";
        public static final String METADATA = "metadata";
        // For non-streaming response
        public static final String NON_STREAMING = "nonStreaming";
      }

      /// Configuration keys for `org.apache.pinot.common.proto.Worker.QueryResponse` extra metadata.
      public static class ServerResponseStatus {
        public static final String STATUS_ERROR = "ERROR";
        public static final String STATUS_OK = "OK";
      }
    }

    public static class OptimizationConstants {
      public static final int DEFAULT_AVG_MV_ENTRIES_DENOMINATOR = 2;
    }

    public static class Range {
      public static final char DELIMITER = '\0';
      public static final char LOWER_EXCLUSIVE = '(';
      public static final char LOWER_INCLUSIVE = '[';
      public static final char UPPER_EXCLUSIVE = ')';
      public static final char UPPER_INCLUSIVE = ']';
      public static final String UNBOUNDED = "*";
      public static final String LOWER_UNBOUNDED = LOWER_EXCLUSIVE + UNBOUNDED + DELIMITER;
      public static final String UPPER_UNBOUNDED = DELIMITER + UNBOUNDED + UPPER_EXCLUSIVE;
    }
  }

  public static class IdealState {
    public static final String HYBRID_TABLE_TIME_BOUNDARY = "HYBRID_TABLE_TIME_BOUNDARY";
  }

  public static class RewriterConstants {
    public static final String PARENT_AGGREGATION_NAME_PREFIX = "pinotparentagg";
    public static final String CHILD_AGGREGATION_NAME_PREFIX = "pinotchildagg";
    public static final String CHILD_AGGREGATION_SEPERATOR = "@";
    public static final String CHILD_KEY_SEPERATOR = "_";
  }

  /// Configuration for setting up multi-stage query runner, this service could be running on either broker or server.
  public static class MultiStageQueryRunner {
    /// Configuration for mailbox data block size.
    ///
    /// Ideally it should be in the order of a few MBs, to balance the serialization/deserialization overhead and the
    /// number of messages to transfer. Values lower than hundreds of KBs are not recommended and may lead to excessive
    /// number of messages, overhead and even errors.
    public static final String KEY_OF_MAX_INBOUND_QUERY_DATA_BLOCK_SIZE_BYTES = "pinot.query.runner.max.msg.size.bytes";
    public static final int DEFAULT_MAX_INBOUND_QUERY_DATA_BLOCK_SIZE_BYTES = 16 * 1024 * 1024;

    /// Whether the sender side of every `GrpcSendingMailbox` respects gRPC client-side flow control by waiting
    /// on [io.grpc.stub.ClientCallStreamObserver#isReady] before pushing each chunk.
    ///
    /// Default `false` — the gate is **opt-in**. When `false`, the sender pushes unconditionally and the
    /// behaviour is identical to the pre-PR-#18519 unbounded path. Set to `true` to engage the
    /// `isReady()`-gated wait that bounds the gRPC client allocator against the `OutOfDirectMemoryError`
    /// failure mode described in #18519. Operators who hit that OOM (slow consumer / large fan-out / skewed
    /// shuffle) should flip this on.
    ///
    /// Also used as an A/B knob for benchmarks (see `BenchmarkGrpcMailboxSend`).
    public static final String KEY_OF_GRPC_SENDER_BACKPRESSURE_ENABLED =
        "pinot.query.runner.grpc.sender.backpressure.enabled";
    public static final boolean DEFAULT_GRPC_SENDER_BACKPRESSURE_ENABLED = false;

    /// Per-stream HTTP/2 flow control window, in bytes. The receiver advertises this value to the sender as
    /// the number of bytes it will accept before requiring a `WINDOW_UPDATE` frame. Wider windows let the
    /// sender push a whole `MseBlock` without [io.grpc.stub.ClientCallStreamObserver#isReady] flipping
    /// mid-block. Applied via `NettyServerBuilder.flowControlWindow` in `GrpcMailboxServer`.
    ///
    /// This is per HTTP/2 stream, so total inbound buffering at the receiver scales as
    /// `value × #concurrent streams to this server`. Concretely:
    /// `Peak receiver direct memory ≈ flowControlWindow × #concurrent_incoming_streams.`
    ///
    /// This value is the **per-stalled-stream receiver-side direct-memory exposure**, not just a throughput
    /// knob: when an inbound stream's receiver application queue stalls (e.g. the downstream operator is slow
    /// to drain via [org.apache.pinot.query.mailbox.channel.MailboxContentObserver#onNext]), the wire can
    /// still buffer up to `flowControlWindow` bytes of data on that stream before the HTTP/2 peer stops
    /// sending.
    ///
    /// This is a direct-memory bound, not just a throughput knob: operators must size it against
    /// `-XX:MaxDirectMemorySize` given the expected concurrent inbound stream count.
    ///
    /// Receiver-side counterpart to [#KEY_OF_GRPC_WRITE_BUFFER_HIGH_WATER_MARK_BYTES] (the sender-side
    /// outbound queue cap). The two are aligned at the same default by design — they cap roughly the
    /// same conceptual thing (one peer's worth of in-flight bytes) from the two ends of the wire — but
    /// kept as separate keys so operators can tune them independently for asymmetric workloads.
    public static final String KEY_OF_GRPC_FLOW_CONTROL_WINDOW_BYTES =
        "pinot.query.runner.grpc.flow.control.window.bytes";
    public static final int DEFAULT_GRPC_FLOW_CONTROL_WINDOW_BYTES = 64 * 1024 * 1024;

    /// Netty per-channel WriteQueue high watermark, in bytes. Applied via
    /// `ChannelOption.WRITE_BUFFER_WATER_MARK` on the sender's `NettyChannelBuilder`. When the channel's
    /// outbound queue exceeds this value, `Channel.isWritable()` flips to `false` and gRPC's
    /// [io.grpc.stub.ClientCallStreamObserver#isReady] returns `false` until the queue drops below the low
    /// watermark.
    ///
    /// This is a per-channel (per `host:port`) setting, shared across all streams to that peer. The
    /// sender's direct-memory footprint is therefore bounded by `value × #peers`, not by
    /// `value × #streams`. Concretely:
    /// `Peak sender direct memory ≈ writeBufferHighWaterMark × #peers (one channel per peer, shared across
    /// streams to that peer).`
    ///
    /// This is a direct-memory bound, not just a throughput knob: operators must size it against
    /// `-XX:MaxDirectMemorySize` given the expected per-query peer fan-out and the number of concurrent
    /// queries. Pairs with [#KEY_OF_GRPC_WRITE_BUFFER_LOW_WATER_MARK_BYTES].
    ///
    /// Sender-side counterpart to [#KEY_OF_GRPC_FLOW_CONTROL_WINDOW_BYTES] (the receiver-side inbound
    /// window). The two are aligned at the same default by design, sized together to bound one peer's
    /// worth of in-flight bytes from each end of the wire.
    public static final String KEY_OF_GRPC_WRITE_BUFFER_HIGH_WATER_MARK_BYTES =
        "pinot.query.runner.grpc.write.buffer.high.water.mark.bytes";
    public static final int DEFAULT_GRPC_WRITE_BUFFER_HIGH_WATER_MARK_BYTES = 64 * 1024 * 1024;

    /// Netty per-channel WriteQueue low watermark, in bytes. Once the WriteQueue has exceeded the high
    /// watermark (see [#KEY_OF_GRPC_WRITE_BUFFER_HIGH_WATER_MARK_BYTES] and the
    /// `writeBufferHighWaterMark × #peers` direct-memory formula documented there), it must drop below this
    /// value before `Channel.isWritable()` flips back to `true`. Conventionally set to ~50% of the high
    /// watermark.
    ///
    /// The gap `(high − low)` is the drain hysteresis the channel must clear before becoming writable
    /// again: setting `low` too close to `high` makes the channel flap writable/unwritable on every
    /// small drain; setting it too low forces the sender to wait longer between writable windows. The
    /// low watermark itself does not change the peak direct-memory bound — that is set by the high
    /// watermark — but it controls how aggressively the channel reopens once back-pressure has engaged.
    public static final String KEY_OF_GRPC_WRITE_BUFFER_LOW_WATER_MARK_BYTES =
        "pinot.query.runner.grpc.write.buffer.low.water.mark.bytes";
    public static final int DEFAULT_GRPC_WRITE_BUFFER_LOW_WATER_MARK_BYTES = 32 * 1024 * 1024;

    /// Number of inbound gRPC messages the receiver will accept in flight per stream, before requiring the
    /// application to consume one (via [org.apache.pinot.query.mailbox.channel.MailboxContentObserver#onNext]
    /// returning). Implemented by disabling gRPC's default auto-inbound-flow-control on the server side and
    /// calling [io.grpc.stub.ServerCallStreamObserver#request] explicitly. Only takes effect when
    /// [#KEY_OF_GRPC_MANUAL_INBOUND_FLOW_CONTROL_ENABLED] is `true` (off by default).
    ///
    /// Default `1`, which mirrors gRPC's auto-inbound-flow-control behaviour (one message in flight). Even
    /// when [#KEY_OF_GRPC_MANUAL_INBOUND_FLOW_CONTROL_ENABLED] is flipped on, this conservative default
    /// keeps the in-flight window at one message until the operator explicitly widens it.
    ///
    /// Larger values let the sender pipeline more messages without waiting for per-message round trips,
    /// which is the primary throughput knob for small / medium MSE blocks. Memory exposure on the receiver
    /// is still bounded by the HTTP/2 stream window (see [#KEY_OF_GRPC_FLOW_CONTROL_WINDOW_BYTES]), so this
    /// credit count is effectively a per-stream message-count limit on top of the byte-count limit.
    /// Whichever fires first applies.
    ///
    /// ## Cancel-propagation tradeoff
    ///
    /// Higher credit values widen the in-flight window, which improves throughput for small/medium blocks
    /// but also **widens worst-case cancel-propagation latency** when the receiver's application queue
    /// (capacity 5 by default) is stuck. The sender's
    /// [org.apache.pinot.query.mailbox.GrpcSendingMailbox#cancel] pushes an error EOS **in-band** on the
    /// same gRPC stream as data; when the receiver's dispatch thread is parked in `_notFull.await`, that
    /// EOS sits behind every inbound message that already made it past flow control. Worst-case cancel
    /// latency is bounded by `min(credit messages, flowControlWindow bytes)` worth of buffered inbound that
    /// has to drain before the EOS reaches the application.
    ///
    /// Note that this hang surface is **pre-existing** — the in-band EOS path can stall even with gRPC's
    /// auto-inbound default of 1 in-flight message if the receiver's application queue is permanently
    /// stuck (e.g. the consumer is gone). The credit value just controls how much worse the latency gets
    /// before the hang surfaces. See https://github.com/apache/pinot/issues/18541 for the proper
    /// out-of-band cancel work.
    public static final String KEY_OF_GRPC_INBOUND_MESSAGE_CREDIT =
        "pinot.query.runner.grpc.inbound.message.credit";
    public static final int DEFAULT_GRPC_INBOUND_MESSAGE_CREDIT = 1;

    /// Whether the receiver overrides gRPC's auto-inbound-flow-control on the mailbox stream and prefetches
    /// [#KEY_OF_GRPC_INBOUND_MESSAGE_CREDIT] messages of credit up-front, then replenishes one credit
    /// before each `onNext` does the (possibly blocking) hand-off to the application queue.
    ///
    /// Default `false` — the manual-flow-control path is **opt-in**. When `false` (default), the receiver
    /// leaves gRPC's auto-inbound in place (only 1 message in flight at a time, post-`onNext`-return credit
    /// replenishment), which is the pre-PR-#18519 behaviour. Set to `true` to engage the manual prefetch +
    /// pre-`offerRaw` credit replenishment introduced in #18519, which is the primary throughput knob for
    /// small/medium MSE blocks.
    ///
    /// Cancel-propagation latency is bounded more tightly when this is `false`, but the worst case (a stuck
    /// receiver dispatch thread) is still possible because the sender's cancel travels in-band; see
    /// https://github.com/apache/pinot/issues/18541.
    ///
    /// This is an independent opt-in from [#KEY_OF_GRPC_SENDER_BACKPRESSURE_ENABLED]; the two control
    /// different sides of the mailbox path.
    public static final String KEY_OF_GRPC_MANUAL_INBOUND_FLOW_CONTROL_ENABLED =
        "pinot.query.runner.grpc.manual.inbound.flow.control.enabled";
    public static final boolean DEFAULT_GRPC_MANUAL_INBOUND_FLOW_CONTROL_ENABLED = false;

    /// Configuration for channel idle timeout in seconds.
    ///
    /// gRPC channels go idle after a period of inactivity. When a channel is idle, its resources are released. The next
    /// query using the channel will need to re-establish the connection. This includes the TLS negotiation and
    /// therefore can increase the latency of the query by some milliseconds.
    ///
    /// In normal Pinot clusters that are continuously serving queries, channels should never go idle.
    /// But it could affect clusters that are not continuously serving queries.
    /// This is why by default the channel idle timeout is set to -1, which means that the channel idle timeout is
    /// disabled.
    public static final String KEY_OF_CHANNEL_IDLE_TIMEOUT_SECONDS = "pinot.query.runner.channel.idle.timeout.seconds";
    public static final long DEFAULT_CHANNEL_IDLE_TIMEOUT_SECONDS = -1;

    /// gRPC keep-alive time for mailbox channels, in milliseconds. Values &gt; 0 enable keep-alive pings on the
    /// server-to-server (and server-to-broker) data channels, so that a peer that stopped answering *without*
    /// closing its socket transitions the channel out of `READY` instead of being sent to forever.
    ///
    /// The failure this addresses is a peer whose host is hung or unreachable one-way: no `RST` is ever received, so
    /// gRPC keeps the cached channel `READY`, every mailbox send parks until the query deadline, and — because gRPC
    /// only re-resolves DNS when a transport is dropped — a peer that has come back at a new address is never
    /// reached again. The symptom is every multi-stage query timing out while the leaf stages complete in
    /// milliseconds, for as long as the channel is cached, which is indefinitely by default (see
    /// [#KEY_OF_CHANNEL_IDLE_TIMEOUT_SECONDS]).
    ///
    /// Defaults are chosen to be safe against a peer running an older version, whose mailbox server enforces
    /// Netty's gRPC defaults (`permitKeepAliveTime` = 5 minutes, `permitKeepAliveWithoutCalls` = false) and answers
    /// a faster ping with `GOAWAY(ENHANCE_YOUR_CALM)`. Operators wanting faster detection must lower
    /// [#KEY_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_TIME_MS] on every peer first.
    public static final String KEY_OF_CHANNEL_KEEP_ALIVE_TIME_MS = "pinot.query.runner.channel.keep.alive.time.ms";
    public static final int DEFAULT_CHANNEL_KEEP_ALIVE_TIME_MS = 300_000;

    /// gRPC keep-alive timeout for mailbox channels, in milliseconds: how long a keep-alive ping may go unanswered
    /// before the transport is declared dead. Only applies when keep-alive is enabled.
    ///
    /// Sized to survive a long stop-the-world pause on a loaded peer. A ping unanswered for a few seconds is a GC
    /// pause, not a dead host, and dropping the transport there would fail healthy in-flight queries.
    public static final String KEY_OF_CHANNEL_KEEP_ALIVE_TIMEOUT_MS =
        "pinot.query.runner.channel.keep.alive.timeout.ms";
    public static final int DEFAULT_CHANNEL_KEEP_ALIVE_TIMEOUT_MS = 30_000;

    /// Whether to send gRPC keep-alive pings on mailbox channels even when there are no active calls. Default is
    /// `false` because Netty's default gRPC server rejects pings-without-calls with `GOAWAY(ENHANCE_YOUR_CALM)`;
    /// enabling it requires [#KEY_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS] on every peer.
    ///
    /// Leaving this off does not blind the ping to a dead peer. The ping deadline is anchored to the last data
    /// *received* on the transport, not to stream boundaries, so a channel whose streams keep dying at their query
    /// deadline still accumulates it; the ping is merely deferred until a stream is open again, and then fires at
    /// once. The difference the two settings make is who pays for the recovery: with pings-without-calls off, the
    /// transport is torn down by the next query to open a stream, and that query fails; with it on, the tear-down
    /// happens in the background between queries and no query sees the dead channel at all.
    public static final String KEY_OF_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS =
        "pinot.query.runner.channel.keep.alive.without.calls";
    public static final boolean DEFAULT_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS = false;

    /// Minimum interval, in milliseconds, between client gRPC keep-alive pings that the mailbox server
    /// ([org.apache.pinot.query.mailbox.channel.GrpcMailboxServer]) will accept. Pings arriving more frequently than
    /// this are counted as "bad pings"; once the server's internal threshold is exceeded it sends
    /// `GOAWAY(ENHANCE_YOUR_CALM)` with `too_many_pings` debug data and closes the connection.
    ///
    /// Defaults to 5 minutes to match Netty's gRPC server default. Lowering
    /// [#KEY_OF_CHANNEL_KEEP_ALIVE_TIME_MS] for faster detection of a silent peer requires this to be less than or
    /// equal to the configured client keep-alive time **on every instance the channel may reach**, otherwise those
    /// peers will tear the mailbox channel down. A non-positive value leaves Netty's gRPC server default in place.
    public static final String KEY_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_TIME_MS =
        "pinot.query.runner.mailbox.server.permit.keep.alive.time.ms";
    public static final int DEFAULT_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_TIME_MS = 300_000;

    /// Whether the mailbox server permits client gRPC keep-alive pings when there are no active RPCs on the
    /// connection. Defaults to `false` to match Netty's gRPC server default. Must be set to `true` on every peer if
    /// [#KEY_OF_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS] is enabled, otherwise those peers will close idle channels with
    /// `GOAWAY(ENHANCE_YOUR_CALM)`.
    public static final String KEY_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS =
        "pinot.query.runner.mailbox.server.permit.keep.alive.without.calls";
    public static final boolean DEFAULT_OF_MAILBOX_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS = false;

    /// Whether the mailbox server and the query server of an instance reject a request addressed to another instance.
    ///
    /// Senders identify the instance they mean in the request headers. A request reaches the wrong instance when the
    /// sender's connection is stale: for example after two server pods restart together and take each other's IP
    /// addresses, while every server listens on the same port. If the wrong instance accepts the request, the intended
    /// one waits for data until the query times out, and the wrong one runs the stage plan, or keeps the block in a
    /// mailbox that nothing reads. When the wrong instance rejects the request, the sender resets the connection and
    /// the query fails with a clear error, in most cases at once rather than at its deadline.
    ///
    /// An instance checks requests against its Helix instance id, which is the id that plans address it by. Requests
    /// without the headers, as sent by older versions, are always accepted. The value is read when the instance starts,
    /// on brokers and servers.
    public static final String KEY_OF_REJECT_MISROUTED_REQUESTS = "pinot.query.runner.reject.misrouted.requests";
    public static final boolean DEFAULT_REJECT_MISROUTED_REQUESTS = true;

    /// Configuration for server port used to receive query plans.
    public static final String KEY_OF_QUERY_SERVER_PORT = "pinot.query.server.port";
    public static final int DEFAULT_QUERY_SERVER_PORT = 0;

    /// Configuration for mailbox hostname and port used to receive data blocks.
    public static final String KEY_OF_QUERY_RUNNER_HOSTNAME = "pinot.query.runner.hostname";
    public static final String KEY_OF_QUERY_RUNNER_PORT = "pinot.query.runner.port";
    public static final int DEFAULT_QUERY_RUNNER_PORT = 0;

    /// Configuration for join overflow.
    public static final String KEY_OF_MAX_ROWS_IN_JOIN = "pinot.query.join.max.rows";
    public static final String KEY_OF_JOIN_OVERFLOW_MODE = "pinot.query.join.overflow.mode";

    /// Specifies the send stats mode used in MSE.
    ///
    /// Valid values are (in lower or upper case):
    /// - "SAFE": MSE will only send stats if all instances in the cluster are running 1.4.0 or later.
    /// - "ALWAYS": MSE will always send stats, regardless of the version of the instances in the cluster.
    /// - "NEVER": MSE will never send stats.
    public static final String KEY_OF_SEND_STATS_MODE = "pinot.query.mse.stats.mode";
    public static final String DEFAULT_SEND_STATS_MODE = "ALWAYS";

    /// Per-request metadata key that overrides the cluster-level send-stats decision for the duration of a single
    /// query. Set automatically by the `SubmitWithStream` bidi RPC handler on the server: when stats travel
    /// out-of-band on the bidi stream there is no point in also paying the cost of serializing them onto the mailbox
    /// path, so the mailbox-side `sendStats` flag is forced to `false` for that request.
    ///
    /// This is **not** a user-facing option — it exists purely as a server-internal channel from the
    /// `SubmitWithStream` handler down to `QueryRunner.processQueryBlocking`. Brokers do not set it.
    public static final String KEY_OF_STATS_REPORTING_MODE = "pinot.query.mse.statsReportingMode";
    /// Value indicating the new bidi-stream stats reporting path is in use; mailbox-side stats are suppressed.
    public static final String STATS_REPORTING_MODE_STREAM = "stream";
    /// Value indicating today's legacy mailbox-piggyback stats reporting path. Equivalent to leaving the key unset.
    public static final String STATS_REPORTING_MODE_LEGACY = "legacy";

    /// Used to indicate whether MSE pipeline breaker stats should be included in the stageStats field.
    /// This flag was introduced in 1.5.0. Before 1.5.0, MSE pipeline breaker stats were not kept. In 1.5.0 they were
    /// not included by default but could be included by setting this flag to false (upper or lower case). Starting
    /// from 1.6.0, they are included by default and can be excluded by setting this flag to true (upper or lower case).
    public static final String KEY_OF_SKIP_PIPELINE_BREAKER_STATS = "pinot.query.mse.skip.pipeline.breaker.stats";
    public static final boolean DEFAULT_SKIP_PIPELINE_BREAKER_STATS = false;

    /// Used to indicate that MSE stats should be logged at INFO level for successful queries.
    ///
    /// When an MSE query is executed, the stats are collected and logged.
    /// By default, successful queries are logged in the DEBUG level, while errors are logged in the INFO level.
    /// But if this property is set to true (upper or lower case), stats will be logged in the INFO level for both
    /// successful queries and errors.
    public static final String KEY_OF_LOG_STATS = "logStats";

    public enum JoinOverFlowMode {
      THROW, BREAK
    }

    /// Configuration for window overflow.
    public static final String KEY_OF_MAX_ROWS_IN_WINDOW = "pinot.query.window.max.rows";
    public static final String KEY_OF_WINDOW_OVERFLOW_MODE = "pinot.query.window.overflow.mode";

    public enum WindowOverFlowMode {
      THROW, BREAK
    }

    /// Constants related to plan versions.
    public static class PlanVersions {
      public static final int V1 = 1;
    }

    public static final String KEY_OF_MULTISTAGE_EXPLAIN_INCLUDE_SEGMENT_PLAN =
        "pinot.query.multistage.explain.include.segment.plan";
    public static final boolean DEFAULT_OF_MULTISTAGE_EXPLAIN_INCLUDE_SEGMENT_PLAN = false;

    /// Max number of cancelled queries to keep in the cache.
    public static final String KEY_OF_CANCELLED_QUERY_CACHE_SIZE = "pinot.server.query.cancelled.cache.size";
    public static final int DEFAULT_OF_CANCELLED_QUERY_CACHE_SIZE = 1000;

    /// Max time to keep the cancelled queries in the cache.
    public static final String KEY_OF_CANCELLED_QUERY_CACHE_EXPIRE_MS = "pinot.server.query.cancelled.cache.ms";
    public static final int DEFAULT_OF_CANCELLED_QUERY_CACHE_EXPIRE_MS = 600 * 1000;

    /// Timeout of the cancel request, in milliseconds.
    /// TODO: This is used by the broker. Consider renaming it.
    public static final String KEY_OF_CANCEL_TIMEOUT_MS = "pinot.server.query.cancel.timeout.ms";
    public static final long DEFAULT_OF_CANCEL_TIMEOUT_MS = 1000;

    /// gRPC keep-alive time for broker dispatch channels, in milliseconds. Values &gt; 0 enable keep-alive pings so
    /// that a silently unreachable server (e.g. kernel-dead node, one-way network partition) transitions the dispatch
    /// channel out of `READY`, which in turn lets the broker's FailureDetector exclude it from routing.
    ///
    /// Defaults are chosen to be safe against Netty's default gRPC server enforcement
    /// (`permitKeepAliveTime` = 5 minutes, `permitKeepAliveWithoutCalls` = false); operators may tune these down for
    /// faster silent-peer detection once the server side has been configured to permit a higher ping rate.
    public static final String KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIME_MS =
        "pinot.query.multistage.dispatch.channel.keep.alive.time.ms";
    public static final int DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIME_MS = 300_000;

    /// gRPC keep-alive timeout for broker dispatch channels, in milliseconds. Only applies when keep-alive is enabled.
    public static final String KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIMEOUT_MS =
        "pinot.query.multistage.dispatch.channel.keep.alive.timeout.ms";
    public static final int DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIMEOUT_MS = 30_000;

    /// Whether to send gRPC keep-alive pings on dispatch channels even when there are no active calls. Default is
    /// `false` because Netty's default gRPC server rejects pings-without-calls with `GOAWAY (ENHANCE_YOUR_CALM)`.
    public static final String KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS =
        "pinot.query.multistage.dispatch.channel.keep.alive.without.calls";
    public static final boolean DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS = false;

    /// Minimum interval, in milliseconds, between client gRPC keep-alive pings that the MSE
    /// [org.apache.pinot.query.service.server.QueryServer] will accept. Pings arriving more frequently than this are
    /// counted as "bad pings"; once the server's internal threshold is exceeded it sends `GOAWAY(ENHANCE_YOUR_CALM)`
    /// with `too_many_pings` debug data and closes the connection.
    ///
    /// Defaults to 5 minutes to match Netty's gRPC server default. Operators tuning down the broker dispatch
    /// `keepAliveTime` (see [#KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIME_MS]) for faster silent-peer detection MUST set
    /// this to a value less than or equal to the configured client keep-alive time, otherwise the server will tear
    /// down the dispatch channel. A non-positive value leaves Netty's gRPC server default (currently 5 minutes) in
    /// place.
    public static final String KEY_OF_QUERY_SERVER_PERMIT_KEEP_ALIVE_TIME_MS =
        "pinot.query.multistage.query.server.permit.keep.alive.time.ms";
    public static final int DEFAULT_OF_QUERY_SERVER_PERMIT_KEEP_ALIVE_TIME_MS = 300_000;

    /// Whether the MSE [org.apache.pinot.query.service.server.QueryServer] permits client gRPC keep-alive pings when
    /// there are no active RPCs on the connection. Defaults to `false` to match Netty's gRPC server default. Must be
    /// set to `true` if brokers configure
    /// [#KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS] to `true`, otherwise the server will close idle channels
    /// with `GOAWAY(ENHANCE_YOUR_CALM)`.
    public static final String KEY_OF_QUERY_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS =
        "pinot.query.multistage.query.server.permit.keep.alive.without.calls";
    public static final boolean DEFAULT_OF_QUERY_SERVER_PERMIT_KEEP_ALIVE_WITHOUT_CALLS = false;

    /// Maximum size, in bytes, of a gRPC message the MSE [org.apache.pinot.query.service.server.QueryServer] accepts.
    /// Must be positive. A message carries the stage plans a broker dispatches to the server, literals included, so
    /// queries with large literals (e.g. an `IN_ID_SET` IdSet of millions of ids) can need more than the default.
    public static final String KEY_OF_QUERY_SERVER_MAX_INBOUND_MESSAGE_SIZE_BYTES =
        "pinot.query.multistage.query.server.max.inbound.message.size.bytes";
    public static final int DEFAULT_OF_QUERY_SERVER_MAX_INBOUND_MESSAGE_SIZE_BYTES = 64 * 1024 * 1024;

    /// Maximum size, in bytes, of a gRPC message the broker dispatch channels accept from the MSE query servers, such
    /// as query stats, or the plans the servers return for `EXPLAIN`, which carry the query's literals. Must be
    /// positive. See [#KEY_OF_QUERY_SERVER_MAX_INBOUND_MESSAGE_SIZE_BYTES] for the messages the servers accept.
    public static final String KEY_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES =
        "pinot.query.multistage.dispatch.channel.max.inbound.message.size.bytes";
    public static final int DEFAULT_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES = 64 * 1024 * 1024;
  }

  public static class NullValuePlaceHolder {
    public static final int INT = 0;
    public static final long LONG = 0L;
    public static final float FLOAT = 0f;
    public static final double DOUBLE = 0d;
    public static final BigDecimal BIG_DECIMAL = BigDecimal.ZERO;
    public static final String STRING = "";
    public static final byte[] BYTES = new byte[0];
    public static final ByteArray INTERNAL_BYTES = new ByteArray(BYTES);
    public static final int[] INT_ARRAY = new int[0];
    public static final long[] LONG_ARRAY = new long[0];
    public static final float[] FLOAT_ARRAY = new float[0];
    public static final double[] DOUBLE_ARRAY = new double[0];
    public static final BigDecimal[] BIG_DECIMAL_ARRAY = new BigDecimal[0];
    public static final String[] STRING_ARRAY = new String[0];
    public static final byte[][] BYTES_ARRAY = new byte[0][];
    public static final ByteArray[] INTERNAL_BYTES_ARRAY = new ByteArray[0];
    public static final Object MAP = Map.of();
  }

  public static class CursorConfigs {
    public static final String PREFIX_OF_CONFIG_OF_CURSOR = "pinot.broker.cursor";
    public static final String PREFIX_OF_CONFIG_OF_RESPONSE_STORE = "pinot.broker.cursor.response.store";
    public static final String DEFAULT_RESPONSE_STORE_TYPE = "file";
    public static final String RESPONSE_STORE_TYPE = "type";
    public static final int DEFAULT_CURSOR_FETCH_ROWS = 10000;
    public static final String CURSOR_FETCH_ROWS = PREFIX_OF_CONFIG_OF_CURSOR + ".fetch.rows";
    public static final String DEFAULT_RESULTS_EXPIRATION_INTERVAL = "1h"; // 1 hour.
    public static final String RESULTS_EXPIRATION_INTERVAL = PREFIX_OF_CONFIG_OF_RESPONSE_STORE + ".expiration";

    // Read once at broker startup; changes require broker restart to take effect.
    public static final String RESPONSE_STORE_CLEANER_FREQUENCY_PERIOD =
        PREFIX_OF_CONFIG_OF_RESPONSE_STORE + ".cleaner.frequencyPeriod";
    public static final String DEFAULT_RESPONSE_STORE_CLEANER_FREQUENCY_PERIOD = "1h";
    public static final String RESPONSE_STORE_CLEANER_INITIAL_DELAY =
        PREFIX_OF_CONFIG_OF_RESPONSE_STORE + ".cleaner.initialDelay";
  }

  public static class ForwardIndexConfigs {
    public static final String CONFIG_OF_DEFAULT_RAW_INDEX_WRITER_VERSION =
        "pinot.forward.index.default.raw.index.writer.version";
    public static final String CONFIG_OF_DEFAULT_TARGET_MAX_CHUNK_SIZE =
        "pinot.forward.index.default.target.max.chunk.size";
    public static final String CONFIG_OF_DEFAULT_TARGET_DOCS_PER_CHUNK =
        "pinot.forward.index.default.target.docs.per.chunk";
    public static final String CONFIG_OF_DEFAULT_COMPRESSION_CODEC =
        "pinot.forward.index.default.compression.codec";
  }

  public static class FieldSpecConfigs {
    public static final String CONFIG_OF_DEFAULT_JSON_MAX_LENGTH_EXCEED_STRATEGY =
        "pinot.field.spec.default.json.max.length.exceed.strategy";
    public static final String CONFIG_OF_DEFAULT_JSON_MAX_LENGTH =
        "pinot.field.spec.default.json.max.length";
  }

  public static class IngestionConfigs {
    public static final int DEFAULT_INGESTION_EXCEPTION_LOG_RATE_LIMIT_PER_MIN = 5;
  }

  /// Configuration for ingestion Groovy and the Groovy static analyzer.
  /// User can config different configuration for query and ingestion (table creation and update) static analyzer.
  /// The all configuration is the default configuration for both query and ingestion static analyzer.
  public static class Groovy {
    /// Cluster-wide ingestion policy for controllers, servers and minions.
    public static final String INGESTION_GROOVY_DISABLED = "pinot.groovy.ingestion.disabled";
    /// Legacy cluster key used by controllers when the role-neutral key is absent.
    public static final String DISABLE_INGESTION_GROOVY = "controller.disable.ingestion.groovy";
    public static final boolean DEFAULT_DISABLE_INGESTION_GROOVY = true;
    public static final String GROOVY_ALL_STATIC_ANALYZER_CONFIG = "pinot.groovy.all.static.analyzer";
    public static final String GROOVY_QUERY_STATIC_ANALYZER_CONFIG = "pinot.groovy.query.static.analyzer";
    public static final String GROOVY_INGESTION_STATIC_ANALYZER_CONFIG = "pinot.groovy.ingestion.static.analyzer";

    public static boolean isControllerIngestionGroovyDisabled(Map<String, String> clusterConfigs) {
      String value = clusterConfigs.get(INGESTION_GROOVY_DISABLED);
      return isIngestionGroovyDisabled(value != null ? value : clusterConfigs.get(DISABLE_INGESTION_GROOVY));
    }

    /// Only an explicit false enables ingestion Groovy; absent or malformed values fail closed.
    public static boolean isIngestionGroovyDisabled(@Nullable String value) {
      return value == null || !value.trim().equalsIgnoreCase("false");
    }
  }

  /// ZK paths used by Pinot.
  public static class ZkPaths {
    public static final String LOGICAL_TABLE_PARENT_PATH = "/LOGICAL/TABLE";
    public static final String LOGICAL_TABLE_PATH_PREFIX = "/LOGICAL/TABLE/";
    public static final String TABLE_CONFIG_PATH_PREFIX = "/CONFIGS/TABLE/";
    public static final String SCHEMA_PATH_PREFIX = "/SCHEMAS/";
  }

  /// Constants for cluster config change listeners.
  public static class ConfigChangeListenerConstants {
    /// Cluster config key to control how to handle inconsistency during consuming segment commit
    /// for upsert/dedup tables (partial upsert or dropOutOfOrderRecord=true with consistency mode).
    ///
    /// Supported values:
    /// - RESTRICTED: Force commit is disabled for tables with inconsistent state table configurations
    /// - PROTECTED: Force commit is enabled with metadata reversion on inconsistencies
    /// - UNSAFE: Force commit is enabled without metadata reversion (Can lead to inconsistencies)
    public static final String CONSUMING_SEGMENT_CONSISTENCY_MODE = "pinot.server.consuming.segment.consistency.mode";

    /// Cluster config key to control whether the protobuf decoder falls back to the last successfully fetched
    /// (and resolved) descriptor when the remote descriptor fetch fails, so a transient DNS / object-store outage
    /// does not permanently fail the CONSUMING transition. Enabled by default; set to 'false' to fail fast
    /// instead. Dynamically updatable without a server restart; a table-level decoder prop
    /// ('descriptorFileFallbackEnabled') overrides this cluster-wide value.
    public static final String PROTOBUF_DESCRIPTOR_FALLBACK_ENABLED =
        "pinot.server.protobuf.descriptor.fallback.enabled";
  }
}
