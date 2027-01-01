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
package org.apache.pinot.broker.requesthandler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.broker.querylog.QueryLogger;
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.common.config.TlsConfig;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.metrics.BrokerGauge;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerQueryPhase;
import org.apache.pinot.common.metrics.BrokerTimer;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.common.utils.NamedThreadFactory;
import org.apache.pinot.common.utils.Timer;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.request.QueryFingerprintUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.common.utils.tls.TlsUtils;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.transport.server.routing.stats.ServerRoutingStatsManager;
import org.apache.pinot.query.ImmutableQueryEnvironment;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.explain.AskingServerStageExplainer;
import org.apache.pinot.query.planner.logical.SpoolMode;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.rules.PinotRuleSet;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.query.routing.WorkerMetadata;
import org.apache.pinot.query.runtime.MultiStageStatsTreeBuilder;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.runtime.plan.StageStatsTreeNode;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.metrics.PinotMeter;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.PinotSqlType;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.rewriter.RlsFiltersRewriter;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;


/// This class serves as the broker entry-point for handling incoming multi-stage query requests and dispatching them
/// to servers.
public class MultiStageBrokerRequestHandler extends BaseBrokerRequestHandler {
  private static final Logger LOGGER = LoggerFactory.getLogger(MultiStageBrokerRequestHandler.class);
  /// Disabled by default, but can be enabled with
  /// ```xml
  ///  <MarkerFilter marker="MSE_STATS_MARKER" onMatch="ACCEPT" onMismatch="NEUTRAL"/>
  ///  ...
  ///  <Loggers>
  ///    <Logger name="org.apache.pinot" level="debug" additivity="false">
  ///      <AppenderRef ref="console">
  ///        <MarkerFilter marker="MSE_STATS_MARKER"/>
  ///      </AppenderRef>
  ///    </Logger>
  ///  </Loggers>
  /// ```
  private static final Marker MSE_STATS_MARKER = MarkerFactory.getMarker("MSE_STATS_MARKER");

  private static final int NUM_UNAVAILABLE_SEGMENTS_TO_LOG = 10;
  private static final String REFRESH_NOT_AUTHORIZED = "Materialized-view refresh is not authorized";
  // Extra column of the EXPLAIN response with the IdSet subqueries as a JSON array. EXPLAIN does not run them: the plan
  // uses the empty IdSet in their place.
  private static final String EXPLAIN_ID_SET_SUBQUERIES_FIELD = "ID_SET_SUBQUERIES_NOT_RUN";

  private final WorkerManager _workerManager;
  private final WorkerManager _multiClusterWorkerManager;
  private final MailboxService _mailboxService;
  private final QueryDispatcher _queryDispatcher;
  @Nullable
  private final ServerRoutingStatsManager _serverRoutingStatsManager;
  private final boolean _explainAskingServerDefault;
  private final MultiStageQueryThrottler _queryThrottler;
  private final ExecutorService _queryCompileExecutor;
  private final Set<String> _defaultDisabledPlannerRules;
  protected final long _extraPassiveTimeoutMs;
  private final boolean _streamStatsDefault;
  @Nullable
  protected final String _defaultStreamingGroupByFlushThreshold;
  @Nullable
  protected final String _defaultStreamingDistinctFlushThreshold;
  /// Parsed once so that an invalid [CommonConstants.Broker#CONFIG_OF_SPOOLS] fails the broker start, not every query.
  private final SpoolMode _defaultSpoolMode;

  protected final PinotMeter _stagesStartedMeter = BrokerMeter.MSE_STAGES_STARTED.getGlobalMeter();
  protected final PinotMeter _stagesFinishedMeter = BrokerMeter.MSE_STAGES_COMPLETED.getGlobalMeter();
  protected final PinotMeter _opchainsStartedMeter = BrokerMeter.MSE_OPCHAINS_STARTED.getGlobalMeter();
  protected final PinotMeter _opchainsCompletedMeter = BrokerMeter.MSE_OPCHAINS_COMPLETED.getGlobalMeter();

  public MultiStageBrokerRequestHandler(PinotConfiguration config, String brokerId,
      BrokerRequestIdGenerator requestIdGenerator, RoutingManager routingManager,
      AccessControlFactory accessControlFactory, QueryQuotaManager queryQuotaManager, TableCache tableCache,
      MultiStageQueryThrottler queryThrottler, FailureDetector failureDetector, ThreadAccountant threadAccountant,
      MultiClusterRoutingContext multiClusterRoutingContext,
      WorkerManager workerManager, WorkerManager multiClusterWorkerManager) {
    this(config, brokerId, requestIdGenerator, routingManager, accessControlFactory, queryQuotaManager, tableCache,
        queryThrottler, failureDetector, threadAccountant, multiClusterRoutingContext, workerManager,
        multiClusterWorkerManager, null);
  }

  public MultiStageBrokerRequestHandler(PinotConfiguration config, String brokerId,
      BrokerRequestIdGenerator requestIdGenerator, RoutingManager routingManager,
      AccessControlFactory accessControlFactory, QueryQuotaManager queryQuotaManager, TableCache tableCache,
      MultiStageQueryThrottler queryThrottler, FailureDetector failureDetector, ThreadAccountant threadAccountant,
      MultiClusterRoutingContext multiClusterRoutingContext,
      WorkerManager workerManager, WorkerManager multiClusterWorkerManager,
      @Nullable ServerRoutingStatsManager statsManager) {
    super(config, brokerId, requestIdGenerator, routingManager, accessControlFactory, queryQuotaManager, tableCache,
        threadAccountant, multiClusterRoutingContext);
    _serverRoutingStatsManager = statsManager;
    String hostname = config.getProperty(CommonConstants.MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME);
    int port = Integer.parseInt(config.getProperty(CommonConstants.MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT));

    _workerManager = workerManager;
    _multiClusterWorkerManager = multiClusterWorkerManager;

    TlsConfig tlsConfig = config.getProperty(CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_ENGINE_TLS_ENABLED,
        CommonConstants.Helix.DEFAULT_MULTI_STAGE_ENGINE_TLS_ENABLED) ? TlsUtils.extractTlsConfig(config,
        CommonConstants.Broker.BROKER_TLS_PREFIX) : null;

    _extraPassiveTimeoutMs = config.getProperty(
        CommonConstants.Broker.CONFIG_OF_EXTRA_PASSIVE_TIMEOUT_MS,
        CommonConstants.Broker.DEFAULT_EXTRA_PASSIVE_TIMEOUT_MS);

    failureDetector.registerUnhealthyServerRetrier(this::retryUnhealthyServer);
    long cancelMillis = config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_CANCEL_TIMEOUT_MS,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_CANCEL_TIMEOUT_MS);
    Duration cancelTimeout = Duration.ofMillis(cancelMillis);
    int dispatchKeepAliveTimeMs = config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIME_MS,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIME_MS);
    int dispatchKeepAliveTimeoutMs = config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIMEOUT_MS,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_TIMEOUT_MS);
    boolean dispatchKeepAliveWithoutCalls = config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_DISPATCH_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_DISPATCH_CHANNEL_KEEP_ALIVE_WITHOUT_CALLS);
    _streamStatsDefault = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_STREAM_STATS,
        CommonConstants.Broker.DEFAULT_STREAM_STATS);
    long streamStatsDrainMs = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_STREAM_STATS_DRAIN_MS,
        CommonConstants.Broker.DEFAULT_STREAM_STATS_DRAIN_MS);
    boolean enableProtoSegmentList = _config.getProperty(CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST,
        CommonConstants.Broker.DEFAULT_MSE_ENABLE_PROTO_SEGMENT_LIST);
    int dispatchMaxInboundMessageSizeBytes = config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES);
    _mailboxService = new MailboxService(hostname, port, InstanceType.BROKER, config, tlsConfig, null, brokerId);
    _queryDispatcher =
        new QueryDispatcher(_mailboxService, failureDetector, tlsConfig, isQueryCancellationEnabled(), cancelTimeout,
            dispatchKeepAliveTimeMs, dispatchKeepAliveTimeoutMs, dispatchKeepAliveWithoutCalls, _streamStatsDefault,
            streamStatsDrainMs, enableProtoSegmentList, dispatchMaxInboundMessageSizeBytes);
    LOGGER.info("Initialized MultiStageBrokerRequestHandler on host: {}, port: {} with broker id: {}, timeout: {}ms, "
            + "query log max length: {}, query log max rate: {}, query cancellation enabled: {}", hostname, port,
        _brokerId, _brokerTimeoutMs, _queryLogger.getMaxQueryLengthToLog(), _queryLogger.getLogRateLimit(),
        this.isQueryCancellationEnabled());
    _explainAskingServerDefault = _config.getProperty(
        CommonConstants.MultiStageQueryRunner.KEY_OF_MULTISTAGE_EXPLAIN_INCLUDE_SEGMENT_PLAN,
        CommonConstants.MultiStageQueryRunner.DEFAULT_OF_MULTISTAGE_EXPLAIN_INCLUDE_SEGMENT_PLAN);
    _queryThrottler = queryThrottler;
    _queryCompileExecutor = QueryThreadContext.contextAwareExecutorService(
        Executors.newFixedThreadPool(
            Math.max(1, Runtime.getRuntime().availableProcessors() / 2),
            new NamedThreadFactory("multi-stage-query-compile-executor")));
    _defaultDisabledPlannerRules = getDefaultDisabledPlannerRules(_config);
    int streamingGroupByFlushThreshold = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD,
        CommonConstants.Broker.DEFAULT_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD);
    // Pre-format the threshold once so that we don't allocate a new String on every query when the feature is enabled.
    // null indicates "feature disabled", which matches the broker-config-unset case.
    _defaultStreamingGroupByFlushThreshold =
        streamingGroupByFlushThreshold > 0 ? Integer.toString(streamingGroupByFlushThreshold) : null;
    int streamingDistinctFlushThreshold = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD,
        CommonConstants.Broker.DEFAULT_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD);
    _defaultStreamingDistinctFlushThreshold =
        streamingDistinctFlushThreshold > 0 ? Integer.toString(streamingDistinctFlushThreshold) : null;
    _defaultSpoolMode = SpoolMode.fromString(_config.getProperty(CommonConstants.Broker.CONFIG_OF_SPOOLS,
        CommonConstants.Broker.DEFAULT_SPOOLS_MODE));
  }

  /// Returns the planner rules disabled by default. The base is the comma-separated list in
  /// [CommonConstants.Broker#CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES], or
  /// [CommonConstants.Broker#DEFAULT_DISABLED_RULES] when the config is not set. An empty value disables no rules.
  /// Then the configs of single rules, see [CommonConstants.Broker#mseRuleEnabledKey(String)], add rules to the base or
  /// remove them from it.
  @VisibleForTesting
  static Set<String> getDefaultDisabledPlannerRules(PinotConfiguration config) {
    Set<String> disabledRules = new HashSet<>(
        config.containsKey(CommonConstants.Broker.CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES)
            ? config.getCommaSeparatedList(CommonConstants.Broker.CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES,
            List.of()) : CommonConstants.Broker.DEFAULT_DISABLED_RULES);

    Map<String, String> ruleConfigs = getPlannerRuleConfigs(config);
    for (String ruleName : PinotRuleSet.defaultInstance().getConfigurableRuleNames()) {
      String key = CommonConstants.Broker.mseRuleEnabledKey(ruleName);
      String value = ruleConfigs.remove(normalizeConfigKey(key));
      if (value == null) {
        continue;
      }
      if (value.equalsIgnoreCase("true")) {
        disabledRules.remove(ruleName);
      } else if (value.equalsIgnoreCase("false")) {
        disabledRules.add(ruleName);
      } else {
        LOGGER.warn("Ignoring config '{}': expected 'true' or 'false' but got '{}'", key, value);
      }
    }
    if (!ruleConfigs.isEmpty()) {
      LOGGER.warn("Ignoring configs that do not match any configurable planner rule: {}", ruleConfigs.keySet());
    }
    LOGGER.info("Planner rules disabled by default: {}", disabledRules);
    return Set.copyOf(disabledRules);
  }

  /// Returns the configs of single planner rules, from normalized key to trimmed value.
  ///
  /// This does not use [PinotConfiguration#subset(String)] or a lookup by key. [PinotConfiguration] normalizes all keys
  /// except the ones of the files in `config.paths`. A lookup does not find those, and `subset` fails when the same key
  /// is also in the cluster config. In that case the file wins, like for any other instance config.
  private static Map<String, String> getPlannerRuleConfigs(PinotConfiguration config) {
    String prefix = CommonConstants.Broker.MSE_PLANNER_RULE_CONFIG_PREFIX + ".";
    Map<String, String> ruleConfigs = new HashMap<>();
    for (Map.Entry<String, Object> entry : config.toMap().entrySet()) {
      String key = entry.getKey();
      String normalizedKey = normalizeConfigKey(key);
      if (!normalizedKey.startsWith(prefix)) {
        continue;
      }
      String value = String.valueOf(entry.getValue()).trim();
      if (key.equals(normalizedKey)) {
        ruleConfigs.putIfAbsent(normalizedKey, value);
      } else {
        ruleConfigs.put(normalizedKey, value);
      }
    }
    return ruleConfigs;
  }

  /// Applies the relaxed binding of [PinotConfiguration] to a key.
  private static String normalizeConfigKey(String key) {
    return key.replace("-", "").replace("_", "").toLowerCase(Locale.ROOT);
  }

  @Override
  public void start() {
    _queryDispatcher.start();
    warmupCompile();
  }

  /// Best-effort warmup of the Calcite compile pipeline at broker startup. Running a trivial compile
  /// early ensures that JVM class-loading and Calcite initialization costs are paid before real
  /// queries arrive, so that the first MSE queries do not fail due to tight per-query timeout
  /// constraints.
  private void warmupCompile() {
    // TODO: extend warmup to exercise the full query execution path (planning + dispatch + execution),
    //       not just compilation, to amortize all cold-start costs before serving traffic.
    try {
      ImmutableQueryEnvironment.Config warmupConf = getQueryEnvConf(null, Map.of(), -1L);
      QueryEnvironment warmupEnv = new QueryEnvironment(warmupConf, _multiClusterRoutingContext);
      long startMs = System.currentTimeMillis();
      LOGGER.info("MSE startup warmup: compiling query");
      ExecutorService exec = Executors.newSingleThreadExecutor();
      try (var compiled = exec.submit(() -> warmupEnv.compile("SELECT 1")).get(5, TimeUnit.SECONDS)) {
        // result discarded; compile call is for JVM warmup only
      } finally {
        // Do not interrupt a warmup that takes longer than the wait. Planning stops on an interrupt, and then the first
        // queries pay the rest of the warmup cost.
        exec.shutdown();
      }
      LOGGER.info("MSE startup warmup completed in {}ms", System.currentTimeMillis() - startMs);
    } catch (Exception e) {
      LOGGER.warn("MSE broker startup warmup failed", e);
    }
  }

  @Override
  public void shutDown() {
    _queryCompileExecutor.shutdown();
    _queryDispatcher.shutdown();
  }

  /// Handles one multi-stage query. When row-level security applies to the query, its error messages are withheld,
  /// see [RlsResponseUtils#redactErrorMessages]. Every failure but a [WebApplicationException] comes back as an error
  /// in the response, so the response is all there is to redact. The query is compiled with the options of the
  /// request, so they hold its row filters even when it failed after they were attached.
  @Override
  protected BrokerResponse handleRequest(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      JsonNode request, @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext,
      HttpHeaders httpHeaders, AccessControl accessControl) {
    BrokerResponse brokerResponse =
        handleRequestWithoutRedaction(requestId, query, sqlNodeAndOptions, requesterIdentity, requestContext,
            httpHeaders);
    if (_enableRowColumnLevelAuth) {
      RlsResponseUtils.redactErrorMessages(requestId, sqlNodeAndOptions.getOptions(), brokerResponse);
    }
    return brokerResponse;
  }

  private BrokerResponse handleRequestWithoutRedaction(long requestId, String query,
      SqlNodeAndOptions sqlNodeAndOptions, @Nullable RequesterIdentity requesterIdentity,
      RequestContext requestContext, HttpHeaders httpHeaders) {
    try {
      BrokerResponse brokerResponse = handleRequestThrowing(requestId, query, sqlNodeAndOptions, requesterIdentity,
          requestContext, httpHeaders);
      if (!brokerResponse.getExceptions().isEmpty()) {
        // a _green_ error (see handleRequestThrowing javadoc)
        onFailedRequest(brokerResponse.getExceptions());
      }
      summarizeQuery(brokerResponse, explicitSummarizeLogRequested(sqlNodeAndOptions));
      return brokerResponse;
    } catch (WebApplicationException e) {
      // a _yellow_ error (see handleRequestThrowing javadoc)
      LOGGER.info("Request {} failed as HTTP request", requestId, e);
      throw e;
    } catch (QueryException e) {
      if (isYellowError(e)) {
        // a _yellow_ error (see handleRequestThrowing javadoc)
        LOGGER.warn("Request {} failed with exception", requestId, e);
      } else {
        // a _green_ error (see handleRequestThrowing javadoc)
        LOGGER.info("Request {} failed with messages {}", requestId, ExceptionUtils.consolidateExceptionMessages(e));
      }
      BrokerResponseNative brokerResponseNative = new BrokerResponseNative(
          e.getErrorCode(), ExceptionUtils.consolidateExceptionMessages(e));
      onFailedRequest(brokerResponseNative.getExceptions());
      return brokerResponseNative;
    } catch (RuntimeException e) {
      // a _red_ error (see handleRequestThrowing javadoc)
      LOGGER.warn("Request {} failed in an uncontrolled manner", requestId, e);
      BrokerResponseNative brokerResponseNative = new BrokerResponseNative(
          QueryErrorCode.UNKNOWN, ExceptionUtils.consolidateExceptionMessages(e));
      onFailedRequest(brokerResponseNative.getExceptions());
      return brokerResponseNative;
    }
  }

  private static boolean explicitSummarizeLogRequested(SqlNodeAndOptions sqlNodeAndOptions) {
    return Boolean.parseBoolean(
        sqlNodeAndOptions.getOptions()
            .getOrDefault(CommonConstants.MultiStageQueryRunner.KEY_OF_LOG_STATS, "false")
            .toLowerCase(Locale.US));
  }

  private void summarizeQuery(BrokerResponse brokerResponse, boolean explicitSummarizeLogRequested) {
    ObjectNode stats = brokerResponse instanceof BrokerResponseNativeV2
        ? ((BrokerResponseNativeV2) brokerResponse).getStageStats()
        : JsonNodeFactory.instance.objectNode();
    String completionStatus = brokerResponse.getExceptions().isEmpty()
        ? "successfully"
        : "with errors " + brokerResponse.getExceptions();
    String logTemplate = "Request finished {} in {}ms. Stats: {}";
    if (brokerResponse.getExceptions().isEmpty() && !explicitSummarizeLogRequested) {
      LOGGER.debug(MSE_STATS_MARKER, logTemplate, completionStatus, brokerResponse.getTimeUsedMs(), stats);
    } else {
      LOGGER.info(MSE_STATS_MARKER, logTemplate, completionStatus, brokerResponse.getTimeUsedMs(), stats);
    }
  }

  private void onFailedRequest(List<QueryProcessingException> exs) {
    _brokerMetrics.addMeteredGlobalValue(BrokerMeter.BROKER_RESPONSES_WITH_PROCESSING_EXCEPTIONS, 1);

    for (QueryProcessingException ex : exs) {
      try {
        switch (QueryErrorCode.fromErrorCode(ex.getErrorCode())) {
          case QUERY_VALIDATION:
            _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
            break;
          case UNKNOWN_COLUMN:
            _brokerMetrics.addMeteredGlobalValue(BrokerMeter.UNKNOWN_COLUMN_EXCEPTIONS, 1);
            break;
          default:
            break;
        }
      } catch (IllegalArgumentException e) {
        // If the error code is not recognized, does nothing
      }
    }
  }

  /// Handles the request that can fail in a controlled way.
  ///
  /// The query may be a select or an explain and it can finish in the following ways:
  /// 1. Successfully
  /// 2. With green error: The request failed in a controlled. Usually a user error.
  ///   - Examples:
  ///     - A table that doesn't exist is used,
  ///     - A table not authorized to read is used
  ///     - An exception during function execution due to errors in the data
  ///       (ie a division by zero or casting an illegal string as int)
  ///     - Query is too heavy and reaches the allowed timeout.
  ///   - The error message will be sent to the user and the error messages will be logged without stack trace.
  /// 3. With yellow error: The request failed in a way that is controlled but probably internal.
  ///   - The error message will be sent to the user and the error message will be logged with stack trace.
  /// 4. With red error: The request failed in an unexpected way.
  ///   - The error message and part of the stack trace will be sent to the user and the error message will be logged
  ///     with stack trace.
  ///   - Example: a NullPointerException that leaked from the code.
  ///
  /// How to classify responses:
  /// - If the method returns a [BrokerResponse] that contains no errors, it is considered successful.
  /// - If the method returns a [BrokerResponse] that contains error messages, it is considered a green error.
  /// - If the method throws [QueryException]
  ///   - If the exception is considered a [yellow error][#isYellowError(QueryException)], it is considered a yellow
  ///     error.
  ///   - Otherwise, it is considered a green error.
  /// - If the method throws a [WebApplicationException], it is considered a yellow error.
  /// - If the method throws any other exception, it is considered a red error.
  protected BrokerResponse handleRequestThrowing(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext, HttpHeaders httpHeaders)
      throws QueryException, WebApplicationException {
    MaterializedViewRefreshValidator refreshValidator = null;
    if (GrpcRequesterIdentity.isMaterializedViewRefresh(requesterIdentity)) {
      refreshValidator = validateMaterializedViewRefresh(requesterIdentity, query, sqlNodeAndOptions);
      // Refresh results need every segment and every dispatched worker's operator stats to detect truncation.
      sqlNodeAndOptions.getOptions().put(QueryOptionKey.IGNORE_MISSING_SEGMENTS, "false");
      sqlNodeAndOptions.getOptions().put(QueryOptionKey.STREAM_STATS, "true");
    }
    QueryFingerprint queryFingerprint = null;
    String queryHash = CommonConstants.Broker.DEFAULT_QUERY_HASH;
    if (_enableQueryFingerprinting) {
      try {
        queryFingerprint = QueryFingerprintUtils.generateFingerprint(sqlNodeAndOptions);
        if (queryFingerprint != null) {
          queryHash = queryFingerprint.getQueryHash();
          requestContext.setQueryFingerprint(queryFingerprint);
        }
      } catch (Exception e) {
        LOGGER.warn("Failed to generate query fingerprint for request {}: {}. {}", requestId,
            _queryLogger.redactQuery(query), e.getMessage());
      }
    }

    boolean queryWasLogged = _queryLogger.logQueryReceived(requestId, query, queryFingerprint);

    String cid = extractClientRequestId(sqlNodeAndOptions);
    if (cid == null) {
      cid = Long.toString(requestId);
    }
    Map<String, String> options = sqlNodeAndOptions.getOptions();
    String workloadName = QueryOptionsUtils.getWorkloadName(sqlNodeAndOptions.getOptions());
    long startTimeMs = requestContext.getRequestArrivalTimeMillis();
    long timeoutMs = getTimeoutMs(options);
    Timer queryTimer = new Timer(timeoutMs, TimeUnit.MILLISECONDS);
    long activeDeadlineMs = startTimeMs + timeoutMs;
    long passiveDeadlineMs = activeDeadlineMs + getExtraPassiveTimeoutMs(options);

    // Runs before the query context opens, because each subquery opens its own. As in the single-stage engine, they
    // run before the query is checked for access and quota, and each is checked like any other query.
    // Keep refresh subqueries in the same plan so every source is checked before any rows are read.
    List<String> idSetSubqueries = refreshValidator != null ? List.of()
        : rewriteIdSetSubqueries(requestId, query, sqlNodeAndOptions, requesterIdentity, requestContext, httpHeaders,
            activeDeadlineMs);
    if (!idSetSubqueries.isEmpty()) {
      // Keeps the time of the subqueries out of the compilation time of the query
      queryTimer = new Timer(queryTimer.getRemainingTimeMs(), TimeUnit.MILLISECONDS);
    }

    QueryExecutionContext executionContext =
        new QueryExecutionContext(QueryExecutionContext.QueryType.MSE, requestId, cid, workloadName, startTimeMs,
            activeDeadlineMs, passiveDeadlineMs, _brokerId, _brokerId, queryHash);
    // Stage 0 (broker reduce) always has stage 1 as its sole upstream — this is hard-coded
    // in PinotLogicalQueryPlanner.planNodeToPlanFragment. It has no downstream (terminal stage).
    QueryThreadContext.MseWorkerInfo mseWorkerInfo =
        new QueryThreadContext.MseWorkerInfo(0, 0, Set.of(1), Set.of());
    try (QueryThreadContext ignore = QueryThreadContext.open(executionContext, mseWorkerInfo, _threadAccountant);
        QueryEnvironment.CompiledQuery compiledQuery = compileQuery(requestId, query, sqlNodeAndOptions, requestContext,
            httpHeaders, queryTimer)) {
      validatePhysicalTablesWithMultiClusterRouting(compiledQuery.getTableNames(), compiledQuery.getOptions());
      boolean rlsFiltersApplied = checkAuthorization(requesterIdentity, requestContext, httpHeaders, compiledQuery);
      if (refreshValidator != null && rlsFiltersApplied) {
        throw QueryErrorCode.QUERY_VALIDATION.asException(REFRESH_NOT_AUTHORIZED);
      }
      Predicate<String> lookupRowFilterCheck = _enableRowColumnLevelAuth
          ? tableName -> _accessControlFactory.create().hasLookupTableRowFilters(requesterIdentity, tableName)
          : null;

      // Apply broker-default query options before branching to EXPLAIN/execute so both paths see the same options.
      applyBrokerDefaultQueryOptions(compiledQuery.getOptions());
      prepareCompiledQueryForPlanning(compiledQuery, requestId, requestContext, httpHeaders);

      if (sqlNodeAndOptions.getSqlNode().getKind() == SqlKind.EXPLAIN) {
        BrokerResponse response = explain(compiledQuery, requestId, requesterIdentity, requestContext, httpHeaders,
            queryTimer, idSetSubqueries, lookupRowFilterCheck);
        if (QueryOptionsUtils.isGetCursor(compiledQuery.getOptions())) {
          response.setRLSFiltersApplied(rlsFiltersApplied);
        }
        return response;
      } else {
        return query(compiledQuery, requestId, requesterIdentity, requestContext, httpHeaders, queryTimer,
            rlsFiltersApplied, queryWasLogged, workloadName, lookupRowFilterCheck, refreshValidator);
      }
    }
  }

  @VisibleForTesting
  MaterializedViewRefreshValidator validateMaterializedViewRefresh(RequesterIdentity identity, String query,
      SqlNodeAndOptions sqlNodeAndOptions) {
    String view = GrpcRequesterIdentity.getMaterializedViewRefreshTableName(identity);
    if (view == null || view.isBlank() || sqlNodeAndOptions.getSqlType() != PinotSqlType.DQL
        || !sqlNodeAndOptions.getSqlNode().getKind().belongsTo(SqlKind.QUERY)
        || QueryOptionsUtils.isGetCursor(sqlNodeAndOptions.getOptions())) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Materialized-view refresh requires a named view and query");
    }
    AccessControl accessControl = _accessControlFactory.create();
    requireRefreshAccess(accessControl, identity, view, Set.of(view));
    if (IdSetSubqueryRewriter.containsInSubquery(sqlNodeAndOptions.getSqlNode())) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Materialized-view refresh does not support IN_SUBQUERY. "
          + "Include the source table in a JOIN supported by the refresh handler.");
    }
    MaterializedViewRefreshValidator validator = prepareMaterializedViewRefresh(view, query, sqlNodeAndOptions,
        accessControl, identity);
    if (validator == null) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Multi-stage materialized-view refresh is unsupported");
    }
    return (compiledTables, plan) -> {
      validator.validatePlan(compiledTables, plan);
      Set<String> tables = new HashSet<>(compiledTables);
      tables.addAll(plan.getTableNames());
      tables.addAll(getPlannedLogicalTableSources(plan.getQueryStageMap().values()));
      tables.add(view);
      requireRefreshAccess(accessControl, identity, view, tables);
    };
  }

  private static void requireRefreshAccess(AccessControl accessControl, RequesterIdentity identity, String view,
      Set<String> tables) {
    if (!accessControl.canRefreshMaterializedView(identity, view, tables)) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(REFRESH_NOT_AUTHORIZED);
    }
  }

  /// A refresh implementation must also authorize sources of the stored definition that planning can eliminate.
  /// The default delegates to the original hook for implementations that require unrestricted table reads.
  protected MaterializedViewRefreshValidator prepareMaterializedViewRefresh(String viewTableName, String query,
      SqlNodeAndOptions sqlNodeAndOptions, AccessControl accessControl, RequesterIdentity identity) {
    return prepareMaterializedViewRefresh(viewTableName, query, sqlNodeAndOptions, accessControl);
  }

  /// Validates the named destination and source query before any refresh work runs. A downstream implementation
  /// supporting multi-stage materialization must verify unrestricted reads of the stored definition's sources
  /// and supply a validator for the sources the planner will dispatch.
  /// The built-in materialized-view task requires the single-stage engine.
  protected MaterializedViewRefreshValidator prepareMaterializedViewRefresh(String viewTableName, String query,
      SqlNodeAndOptions sqlNodeAndOptions, AccessControl accessControl) {
    throw QueryErrorCode.QUERY_VALIDATION.asException(
        "Materialized-view refresh requires the single-stage query engine");
  }

  /// Per-request validation against the materialized view's definition. Throw if a source is unsupported or the
  /// compiled or final plan cannot be verified. Invoked after ordinary query authorization, before execution.
  @FunctionalInterface
  protected interface MaterializedViewRefreshValidator {
    void validatePlan(Set<String> compiledTables, DispatchableSubPlan plan);
  }

  /// Compiles the query.
  ///
  /// In this phase the query can be either planned or explained
  private QueryEnvironment.CompiledQuery compileQuery(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      RequestContext requestContext, HttpHeaders httpHeaders, Timer queryTimer) {
    // Add queryHash to query options so it gets passed to multi-stage workers
    QueryFingerprint queryFingerprint = requestContext.getQueryFingerprint();
    if (queryFingerprint != null) {
      sqlNodeAndOptions.getOptions().put(CommonConstants.Broker.Request.QueryOptionKey.QUERY_HASH,
          queryFingerprint.getQueryHash());
    }

    Map<String, String> queryOptions = sqlNodeAndOptions.getOptions();

    try {
      ImmutableQueryEnvironment.Config queryEnvConf = getQueryEnvConf(httpHeaders, queryOptions, requestId);
      QueryEnvironment queryEnv = new QueryEnvironment(queryEnvConf, _multiClusterRoutingContext);
      return callAsync(requestId, query, () -> queryEnv.compile(query, sqlNodeAndOptions), queryTimer);
    } catch (WebApplicationException e) {
      throw e;
    } catch (QueryException e) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.REQUEST_COMPILATION_EXCEPTIONS, 1);
      throw e;
    } catch (RuntimeException e) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.REQUEST_COMPILATION_EXCEPTIONS, 1);
      throw QueryErrorCode.QUERY_PLANNING.asException(e);
    } catch (Throwable t) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.REQUEST_COMPILATION_EXCEPTIONS, 1);
      throw t;
    }
  }

  @VisibleForTesting
  boolean checkAuthorization(RequesterIdentity requesterIdentity, RequestContext requestContext,
      HttpHeaders httpHeaders, QueryEnvironment.CompiledQuery compiledQuery) {
    Set<String> tables = compiledQuery.getTableNames();
    if (tables != null && !tables.isEmpty()) {
      Set<String> canonicalTables = tables;
      Set<String> logicalTables = Set.of();
      Set<String> sources = new HashSet<>();
      for (String table : tables) {
        String logicalTableName = _tableCache.getActualLogicalTableName(table);
        if (logicalTableName != null) {
          if (logicalTables.isEmpty()) {
            logicalTables = new HashSet<>();
          }
          logicalTables.add(logicalTableName);
          if (!logicalTableName.equals(table)) {
            if (canonicalTables == tables) {
              canonicalTables = new HashSet<>(tables);
            }
            canonicalTables.remove(table);
            canonicalTables.add(logicalTableName);
          }
          LogicalTableConfig config = _tableCache.getLogicalTableConfig(logicalTableName);
          if (config != null) {
            sources.addAll(config.getPhysicalTableConfigMap().keySet());
          }
        }
      }
      TableAuthorizationResult authorization =
          hasTableAccess(requesterIdentity, canonicalTables, requestContext, httpHeaders);
      if (authorization.hasAccess()) {
        authorization = authorizeLogicalSources(requesterIdentity, requestContext, httpHeaders, sources,
            compiledQuery.getOptions());
      }
      if (!authorization.hasAccess()) {
        throwTableAccessError(authorization);
      }
      if (QueryOptionsUtils.isGetCursor(compiledQuery.getOptions())) {
        // EXPLAIN and optimized plans need not report every table that was checked during compilation.
        canonicalTables.forEach(requestContext::addAuthorizedQueryTable);
        logicalTables.forEach(requestContext::addAuthorizedLogicalTable);
      }
      return _enableRowColumnLevelAuth
          && applyRlsFilters(requesterIdentity, canonicalTables, logicalTables, compiledQuery.getOptions());
    }
    return false;
  }

  private static Set<String> getPlannedLogicalTableSources(Collection<DispatchablePlanFragment> fragments) {
    Set<String> tables = new HashSet<>();
    // The logical mapping may have changed since compilation. Check the physical names the plan will actually send.
    for (DispatchablePlanFragment fragment : fragments) {
      for (WorkerMetadata worker : fragment.getWorkerMetadataList()) {
        Map<String, SegmentsToQuery> sources = worker.getLogicalTableSegmentsMap();
        if (sources != null) {
          tables.addAll(sources.keySet());
        }
      }
    }
    return tables;
  }

  @VisibleForTesting
  TableAuthorizationResult authorizePlannedSources(RequesterIdentity requesterIdentity, RequestContext requestContext,
      HttpHeaders httpHeaders, Collection<DispatchablePlanFragment> fragments, Map<String, String> queryOptions) {
    return authorizeLogicalSources(requesterIdentity, requestContext, httpHeaders,
        getPlannedLogicalTableSources(fragments), queryOptions);
  }

  @VisibleForTesting
  TableAuthorizationResult authorizeServerExplainSources(RequesterIdentity requesterIdentity,
      RequestContext requestContext, HttpHeaders httpHeaders, DispatchablePlanFragment fragment,
      Map<String, String> queryOptions) {
    Set<String> sources = getPlannedLogicalTableSources(List.of(fragment));
    TableAuthorizationResult authorization =
        authorizeLogicalSources(requesterIdentity, requestContext, httpHeaders, sources, queryOptions);
    String tableName = fragment.getTableName();
    if (authorization.hasAccess() && !sources.isEmpty() && tableName != null
        && RlsUtils.isRlsAppliedForTable(queryOptions, tableName)) {
      // Restrict policy-bearing logical scans to broker-local EXPLAIN.
      return new TableAuthorizationResult(Set.of(tableName));
    }
    return authorization;
  }

  private TableAuthorizationResult authorizeLogicalSources(RequesterIdentity requesterIdentity,
      RequestContext requestContext, HttpHeaders httpHeaders, Set<String> sources, Map<String, String> queryOptions) {
    if (sources.isEmpty()) {
      return TableAuthorizationResult.success();
    }
    TableAuthorizationResult result =
        hasTableAccess(requesterIdentity, sources, requestContext, httpHeaders, TableAccessType.PHYSICAL);
    if (result.hasAccess() && _enableRowColumnLevelAuth) {
      // The plan scans the logical table. A predicate keyed by a backing table would never reach that scan.
      AccessControl accessControl = _accessControlFactory.create();
      for (String source : sources) {
        if (accessControl.hasPhysicalTableRowFilters(requesterIdentity, source)) {
          return new TableAuthorizationResult(Set.of(source));
        }
      }
    }
    if (result.hasAccess() && QueryOptionsUtils.isGetCursor(queryOptions)) {
      requestContext.addAuthorizedPhysicalTables(sources);
    }
    return result;
  }

  /// Returns `true` if an RLS filter was added for at least one table.
  @VisibleForTesting
  boolean applyRlsFilters(@Nullable RequesterIdentity requesterIdentity, Set<String> tables,
      Set<String> logicalTables, Map<String, String> queryOptions) {
    AccessControl accessControl = _accessControlFactory.create();
    boolean applied = false;
    for (String tableName : tables) {
      List<String> rowFilters = logicalTables.contains(tableName)
          ? accessControl.getRowFiltersForLogicalScan(requesterIdentity, tableName)
              .orElseThrow(() -> new WebApplicationException(
                  "Permission denied. Cannot apply the row-level security filter.", Response.Status.FORBIDDEN))
          : accessControl.getRowColFilters(requesterIdentity, tableName).getRLSFilters().orElse(List.of());
      if (rowFilters.isEmpty()) {
        continue;
      }
      String combinedFilters = RlsUtils.combineRowFilters(rowFilters.stream());
      try {
        RlsFiltersRewriter.compileRowFilter(combinedFilters);
      } catch (RuntimeException e) {
        // Do not expose the configured policy or its parse error.
        throw QueryErrorCode.QUERY_VALIDATION.asException("Cannot apply the row-level security filter");
      }
      queryOptions.put(RlsUtils.buildRlsFilterKey(tableName), combinedFilters);
      _brokerMetrics.addMeteredTableValue(tableName, BrokerMeter.RLS_FILTERS_APPLIED, 1);
      applied = true;
    }
    return applied;
  }

  @VisibleForTesting
  static void checkLookupJoinRowFilters(@Nullable DispatchableSubPlan plan,
      @Nullable Predicate<String> lookupRowFilterCheck) {
    // A broker-only empty plan has already replaced its table scans with empty values.
    if (plan == null || plan.isAllLeafStagesEmpty() || lookupRowFilterCheck == null) {
      return;
    }
    for (DispatchablePlanFragment fragment : plan.getQueryStageMap().values()) {
      if (hasRowFilteredLookupJoin(fragment, lookupRowFilterCheck)) {
        throw new WebApplicationException(
            "Permission denied. Lookup joins cannot read dimension tables with row filters.",
            Response.Status.FORBIDDEN);
      }
    }
  }

  /// Lookup joins probe the dimension table without executing the right-side scan. The stage metadata identifies the
  /// routed table used to construct that scan's server request, including the resolved table spelling.
  private static boolean hasRowFilteredLookupJoin(DispatchablePlanFragment fragment,
      Predicate<String> lookupRowFilterCheck) {
    if (!hasLookupJoin(fragment.getPlanFragment().getFragmentRoot())) {
      return false;
    }
    String tableName = fragment.getTableName();
    return tableName == null || lookupRowFilterCheck.test(
        TableNameBuilder.OFFLINE.tableNameWithType(TableNameBuilder.extractRawTableName(tableName)));
  }

  private static boolean hasLookupJoin(PlanNode node) {
    if (node instanceof JoinNode join && join.getJoinStrategy() == JoinNode.JoinStrategy.LOOKUP) {
      return true;
    }
    for (PlanNode input : node.getInputs()) {
      if (hasLookupJoin(input)) {
        return true;
      }
    }
    return false;
  }

  private ImmutableQueryEnvironment.Config getQueryEnvConf(HttpHeaders httpHeaders, Map<String, String> queryOptions,
      long requestId) {
    String database = DatabaseUtils.extractDatabaseFromQueryRequest(queryOptions, httpHeaders);
    boolean inferPartitionHint = _config.getProperty(CommonConstants.Broker.CONFIG_OF_INFER_PARTITION_HINT,
        CommonConstants.Broker.DEFAULT_INFER_PARTITION_HINT);
    boolean defaultUseLeafServerForIntermediateStage = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE,
        CommonConstants.Broker.DEFAULT_USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE);
    boolean enableReplicatedLeafOptionalSegments = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS,
        CommonConstants.Broker.DEFAULT_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS);
    boolean defaultEnableGroupTrim = _config.getProperty(CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_GROUP_TRIM,
        CommonConstants.Broker.DEFAULT_MSE_ENABLE_GROUP_TRIM);
    boolean defaultEnableDynamicFilteringSemiJoin = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_DYNAMIC_FILTERING_SEMI_JOIN,
        CommonConstants.Broker.DEFAULT_ENABLE_DYNAMIC_FILTERING_SEMI_JOIN);
    boolean defaultUsePhysicalOptimizer = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_USE_PHYSICAL_OPTIMIZER,
        CommonConstants.Broker.DEFAULT_USE_PHYSICAL_OPTIMIZER);
    boolean defaultUseLiteMode = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_USE_LITE_MODE,
        CommonConstants.Broker.DEFAULT_USE_LITE_MODE);
    boolean defaultRunInBroker = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_RUN_IN_BROKER,
        CommonConstants.Broker.DEFAULT_RUN_IN_BROKER);
    boolean defaultUseBrokerPruning = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_USE_BROKER_PRUNING,
        CommonConstants.Broker.DEFAULT_USE_BROKER_PRUNING);
    boolean defaultLogicalPlannerUseBrokerPruning = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_LOGICAL_PLANNER_USE_BROKER_PRUNING,
        CommonConstants.Broker.DEFAULT_LOGICAL_PLANNER_USE_BROKER_PRUNING);
    int defaultLiteModeLeafStageLimit = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_LITE_MODE_LEAF_STAGE_LIMIT,
        CommonConstants.Broker.DEFAULT_LITE_MODE_LEAF_STAGE_LIMIT);
    int defaultLiteModeFanoutAdjustedLimit = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT,
        CommonConstants.Broker.DEFAULT_LITE_MODE_LEAF_STAGE_FAN_OUT_ADJUSTED_LIMIT);
    boolean defaultLiteModeEnableJoins = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_LITE_MODE_ENABLE_JOINS,
        CommonConstants.Broker.DEFAULT_LITE_MODE_ENABLE_JOINS);
    String defaultHashFunction = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_BROKER_DEFAULT_HASH_FUNCTION,
        CommonConstants.Broker.DEFAULT_BROKER_DEFAULT_HASH_FUNCTION);
    boolean caseSensitive = !_config.getProperty(
        CommonConstants.Helix.ENABLE_CASE_INSENSITIVE_KEY,
        CommonConstants.Helix.DEFAULT_ENABLE_CASE_INSENSITIVE
    );
    int sortExchangeCopyThreshold = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_SORT_EXCHANGE_COPY_THRESHOLD,
        CommonConstants.Broker.DEFAULT_SORT_EXCHANGE_COPY_THRESHOLD);
    int sealedInListThreshold = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_SEALED_IN_LIST_THRESHOLD,
        CommonConstants.Broker.DEFAULT_SEALED_IN_LIST_THRESHOLD);
    boolean preferSelectAliasInGroupBy = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY,
        CommonConstants.Broker.DEFAULT_PREFER_SELECT_ALIAS_IN_GROUP_BY);
    boolean defaultUnnestColumnPruning = _config.getProperty(
        CommonConstants.Broker.CONFIG_OF_UNNEST_COLUMN_PRUNING,
        CommonConstants.Broker.DEFAULT_UNNEST_COLUMN_PRUNING);
    WorkerManager workerManager = QueryOptionsUtils.isMultiClusterRoutingEnabled(queryOptions, false)
        ? _multiClusterWorkerManager : _workerManager;
    // Unlike the single-stage engine there is no table-level layer here, because a multi-stage query can span tables.
    // Precedence is therefore query option > cluster config > broker conf.
    ApproximateFunctionOverrideProvider.Settings approximateFunctionSettings =
        _approximateFunctionOverrideProvider.getSettings();
    boolean useApproximateFunction =
        approximateFunctionSettings.isEnabled(QueryOptionsUtils.isUseApproximateFunction(queryOptions), null);
    return QueryEnvironment.configBuilder()
        .requestId(requestId)
        .database(database)
        .tableCache(_tableCache)
        .workerManager(workerManager)
        .isCaseSensitive(caseSensitive)
        .isNullHandlingEnabled(QueryOptionsUtils.isNullHandlingEnabled(queryOptions))
        .defaultInferPartitionHint(inferPartitionHint)
        .defaultSpoolMode(_defaultSpoolMode)
        .defaultUnnestColumnPruning(defaultUnnestColumnPruning)
        .defaultUseLeafServerForIntermediateStage(defaultUseLeafServerForIntermediateStage)
        .enableReplicatedLeafOptionalSegments(enableReplicatedLeafOptionalSegments)
        .defaultEnableGroupTrim(defaultEnableGroupTrim)
        .useApproximateFunction(useApproximateFunction)
        .approximateFunctionDistinctCountParams(approximateFunctionSettings._distinctCountParams)
        .approximateFunctionPercentileParams(approximateFunctionSettings._percentileParams)
        .defaultEnableDynamicFilteringSemiJoin(defaultEnableDynamicFilteringSemiJoin)
        .defaultUsePhysicalOptimizer(defaultUsePhysicalOptimizer)
        .defaultUseLiteMode(defaultUseLiteMode)
        .defaultRunInBroker(defaultRunInBroker)
        .defaultUseBrokerPruning(defaultUseBrokerPruning)
        .defaultLogicalPlannerUseBrokerPruning(defaultLogicalPlannerUseBrokerPruning)
        .defaultLiteModeLeafStageLimit(defaultLiteModeLeafStageLimit)
        .defaultLiteModeLeafStageFanOutAdjustedLimit(defaultLiteModeFanoutAdjustedLimit)
        .defaultLiteModeEnableJoins(defaultLiteModeEnableJoins)
        .defaultHashFunction(defaultHashFunction)
        .defaultDisabledPlannerRules(_defaultDisabledPlannerRules)
        .defaultSortExchangeCopyLimit(sortExchangeCopyThreshold)
        .defaultSealedInListThreshold(sealedInListThreshold)
        .defaultPreferSelectAliasInGroupBy(preferSelectAliasInGroupBy)
        .meterGroupByAliasShadowedByColumn(true)
        .build();
  }

  /// Applies broker-level defaults for MSE query options. Per-query overrides (i.e. `SET option = value` in the
  /// SQL text) always win because we use [Map#putIfAbsent] — a user can set the option to `0` to opt out of
  /// a streaming default that the cluster has enabled.
  @VisibleForTesting
  void applyBrokerDefaultQueryOptions(Map<String, String> queryOptions) {
    if (_defaultStreamingGroupByFlushThreshold != null) {
      queryOptions.putIfAbsent(CommonConstants.Broker.Request.QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD,
          _defaultStreamingGroupByFlushThreshold);
    }
    if (_defaultStreamingDistinctFlushThreshold != null) {
      queryOptions.putIfAbsent(CommonConstants.Broker.Request.QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD,
          _defaultStreamingDistinctFlushThreshold);
    }
  }

  /// Extension hook for preparing a compiled query's planner-visible options after compilation, authorization and
  /// broker defaults, but before planning/explain. Subclasses can use the validated table set from
  /// [QueryEnvironment.CompiledQuery#getTableNames()] without re-parsing SQL.
  protected void prepareCompiledQueryForPlanning(QueryEnvironment.CompiledQuery compiledQuery, long requestId,
      RequestContext requestContext, HttpHeaders httpHeaders) {
  }

  /// Extension hook for preparing a stage right before the broker sends it to its workers, to run the query or to
  /// explain it on the servers. To run the query, the broker calls it for every stage, including stage 0 (the broker
  /// reduce). To explain the query on the servers, it calls it only for the leaf stages that have segments.
  ///
  /// Subclasses can add entries to the custom properties of the stage
  /// ([DispatchablePlanFragment#getCustomProperties()]), which its workers get in their stage metadata. They must not
  /// replace the existing entries, such as the table name and the time boundary that servers use for leaf stages.
  protected void prepareStageForDispatch(DispatchablePlanFragment stage, Map<String, String> queryOptions) {
  }

  /// Estimates the total number of server query threads the given plan will consume; used to acquire permits from the
  /// multi-stage query throttler before dispatch. Subclasses can override to accurately
  /// estimate the real per-server work.
  protected int getEstimatedNumQueryThreads(DispatchableSubPlan dispatchableSubPlan) {
    return dispatchableSubPlan.getEstimatedNumQueryThreads();
  }

  private long getTimeoutMs(Map<String, String> queryOptions) {
    Long timeoutMsFromQueryOption = QueryOptionsUtils.getTimeoutMs(queryOptions);
    return timeoutMsFromQueryOption != null ? timeoutMsFromQueryOption : _brokerTimeoutMs;
  }

  private long getExtraPassiveTimeoutMs(Map<String, String> queryOptions) {
    Long extraPassiveTimeoutMsFromQueryOption = QueryOptionsUtils.getExtraPassiveTimeoutMs(queryOptions);
    return extraPassiveTimeoutMsFromQueryOption != null ? extraPassiveTimeoutMsFromQueryOption : _extraPassiveTimeoutMs;
  }

  /// Explains the query and returns the broker response.
  ///
  /// Throws using the same conventions as handleRequestThrowing.
  ///
  /// @param idSetSubqueries the IdSet subqueries that did not run, see [IdSetSubqueryRewriter]
  private BrokerResponse explain(QueryEnvironment.CompiledQuery query, long requestId,
      RequesterIdentity requesterIdentity, RequestContext requestContext, HttpHeaders httpHeaders, Timer timer,
      List<String> idSetSubqueries, @Nullable Predicate<String> lookupRowFilterCheck)
      throws WebApplicationException, QueryException {
    Map<String, String> queryOptions = query.getOptions();

    boolean askServers = QueryOptionsUtils.isExplainAskingServers(queryOptions)
        .orElse(_explainAskingServerDefault);
    AtomicReference<TableAuthorizationResult> deniedAccess = new AtomicReference<>();
    @Nullable
    AskingServerStageExplainer.OnServerExplainer fragmentToPlanNode = askServers
        ? fragment -> {
          // Skip server requests for a forbidden stage and report the permission error on the request thread.
          if (deniedAccess.get() != null
              || (lookupRowFilterCheck != null && hasRowFilteredLookupJoin(fragment, lookupRowFilterCheck))) {
            return List.of();
          }
          TableAuthorizationResult authorization =
              authorizeServerExplainSources(requesterIdentity, requestContext, httpHeaders, fragment, queryOptions);
          if (!authorization.hasAccess()) {
            deniedAccess.set(authorization);
            return List.of();
          }
          return requestPhysicalPlan(fragment, requestContext, timer.getRemainingTimeMs(), queryOptions);
        }
        : null;

    QueryEnvironment.QueryPlannerResult queryPlanResult = callAsync(requestId, query.getTextQuery(),
        () -> query.explain(requestId, fragmentToPlanNode), timer);
    TableAuthorizationResult denied = deniedAccess.get();
    if (denied != null) {
      throwTableAccessError(denied);
    }
    DispatchableSubPlan planToExplain = queryPlanResult.getQueryPlan();
    if (planToExplain != null) {
      TableAuthorizationResult authorization = authorizePlannedSources(requesterIdentity, requestContext, httpHeaders,
          planToExplain.getQueryStageMap().values(), queryOptions);
      if (!authorization.hasAccess()) {
        throwTableAccessError(authorization);
      }
    }
    checkLookupJoinRowFilters(planToExplain, lookupRowFilterCheck);
    String plan = queryPlanResult.getExplainPlan();
    Map<String, String> extraFields = queryPlanResult.getExtraFields();
    if (!idSetSubqueries.isEmpty()) {
      ArrayNode subqueries = JsonNodeFactory.instance.arrayNode();
      idSetSubqueries.forEach(subqueries::add);
      extraFields = new LinkedHashMap<>(extraFields);
      extraFields.put(EXPLAIN_ID_SET_SUBQUERIES_FIELD, subqueries.toString());
    }
    return constructMultistageExplainPlan(query.getTextQuery(), plan, extraFields);
  }

  /// Runs the IdSet subqueries of the query, or not to explain it, and replaces them with their IdSets. See
  /// [IdSetSubqueryRewriter]. Returns the subqueries that were replaced.
  private List<String> rewriteIdSetSubqueries(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext, @Nullable HttpHeaders httpHeaders,
      long deadlineMs) {
    SqlNode sqlNode = sqlNodeAndOptions.getSqlNode();
    boolean explain = sqlNode.getKind() == SqlKind.EXPLAIN;
    SqlNode queryNode = explain ? ((SqlExplain) sqlNode).getExplicandum() : sqlNode;
    Map<String, String> queryOptions = sqlNodeAndOptions.getOptions();
    return IdSetSubqueryRewriter.rewrite(query, queryNode, explain, new IdSetSubqueryRewriter.SubqueryRunner() {
      @Override
      public boolean validates(String subquery) {
        return validatesOnItsOwn(requestId, subquery, queryOptions, httpHeaders, deadlineMs);
      }

      @Nullable
      @Override
      public String run(String subquery) {
        return runIdSetSubquery(requestId, subquery, queryOptions, requesterIdentity, requestContext, httpHeaders,
            deadlineMs);
      }
    });
  }

  /// Returns whether the subquery validates on its own, i.e. whether it does not refer to the query it is in.
  /// Validation does not optimize the subquery, so it is quick enough to run without a timeout.
  ///
  /// Any failure, e.g. from an invalid option the subquery inherits, means no: the subquery then stays in the query,
  /// and compiling the query reports the problem.
  private boolean validatesOnItsOwn(long requestId, String subquery, Map<String, String> queryOptions,
      @Nullable HttpHeaders httpHeaders, long deadlineMs) {
    getTimeLeftMs(subquery, deadlineMs);
    try {
      SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions(subquery);
      RequestUtils.setOptions(sqlNodeAndOptions, queryOptions);
      // The subquery is compiled again later, either on its own or inside the query, so do not mark the meter here
      ImmutableQueryEnvironment.Config queryEnvConf = getQueryEnvConf(httpHeaders, sqlNodeAndOptions.getOptions(),
          requestId).withMeterGroupByAliasShadowedByColumn(false);
      QueryEnvironment queryEnv = new QueryEnvironment(queryEnvConf, _multiClusterRoutingContext);
      queryEnv.validate(sqlNodeAndOptions);
      return true;
    } catch (RuntimeException e) {
      return false;
    }
  }

  /// Runs an IdSet subquery as a query of its own, and returns the serialized IdSet it returns, or `null` if it returns
  /// no rows or NULL.
  ///
  /// The subquery inherits the options of the query, which the options set in the subquery override, and the time left
  /// until the deadline of the query. It runs like any other query: it is checked for access and quota, and it can be
  /// cancelled. As it inherits the client query id, cancelling the query by that id cancels the subquery, which fails
  /// the query.
  @Nullable
  private String runIdSetSubquery(long requestId, String subquery, Map<String, String> queryOptions,
      @Nullable RequesterIdentity requesterIdentity, RequestContext parentContext, @Nullable HttpHeaders httpHeaders,
      long deadlineMs) {
    SqlNodeAndOptions sqlNodeAndOptions;
    try {
      sqlNodeAndOptions = RequestUtils.parseQuery(subquery);
    } catch (Exception e) {
      throw new QueryException(QueryErrorCode.fromThrowable(e, QueryErrorCode.SQL_PARSING),
          "Failed to parse subquery: " + subquery + ": " + e.getMessage(), e);
    }
    if (sqlNodeAndOptions.getSqlType() != PinotSqlType.DQL
        || !sqlNodeAndOptions.getSqlNode().getKind().belongsTo(SqlKind.QUERY)) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Subquery is not a query: " + subquery);
    }
    RequestUtils.setOptions(sqlNodeAndOptions, queryOptions);
    Map<String, String> options = sqlNodeAndOptions.getOptions();
    boolean trackCursorDependencies = QueryOptionsUtils.isGetCursor(queryOptions);
    // Only the outer request determines whether cursor eligibility is checked at every level.
    if (trackCursorDependencies != QueryOptionsUtils.isGetCursor(options)) {
      options.put(QueryOptionKey.GET_CURSOR, Boolean.toString(trackCursorDependencies));
    }
    long timeLeftMs = getTimeLeftMs(subquery, deadlineMs);
    Long timeoutMs = QueryOptionsUtils.getTimeoutMs(options);
    options.put(QueryOptionKey.TIMEOUT_MS,
        Long.toString(timeoutMs != null ? Math.min(timeoutMs, timeLeftMs) : timeLeftMs));
    // The rows of the subquery are its result
    options.remove(QueryOptionKey.DROP_RESULTS);

    // Like BaseBrokerRequestHandler.handleRequest, except for the first access check and the application quota, which
    // the query passed
    long subqueryRequestId = _requestIdGenerator.get();
    DefaultRequestContext requestContext = new DefaultRequestContext();
    requestContext.setRequestArrivalTimeMillis(System.currentTimeMillis());
    requestContext.setBrokerId(_brokerId);
    requestContext.setRequestId(subqueryRequestId);
    requestContext.setQuery(subquery);
    setTrackedHeadersInRequestContext(requestContext, httpHeaders, _trackedHeaders);
    LOGGER.info("Request {} runs a subquery as request {}", requestId, subqueryRequestId);
    BrokerResponse response = handleRequest(subqueryRequestId, subquery, sqlNodeAndOptions,
        JsonNodeFactory.instance.objectNode().put(CommonConstants.Broker.Request.SQL, subquery), requesterIdentity,
        requestContext, httpHeaders, _accessControlFactory.create());
    response.setBrokerId(_brokerId);
    response.setRequestId(Long.toString(subqueryRequestId));
    onQueryCompletion(requestContext, response);

    if (!response.getExceptions().isEmpty()) {
      QueryProcessingException exception = response.getExceptions().get(0);
      QueryErrorCode errorCode = QueryErrorCode.fromErrorCode(exception.getErrorCode());
      if (trackCursorDependencies) {
        parentContext.setErrorCode(errorCode);
      }
      throw new QueryException(errorCode, "Subquery failed: " + subquery + ": " + exception.getMessage());
    }
    // An IdSet built from part of the rows would make the query miss rows without an error
    if (response.isPartialResult()) {
      List<String> reasons = getPartialResultReasons(response);
      throw QueryErrorCode.QUERY_EXECUTION.asException(
          "Subquery returned a partial result" + (reasons.isEmpty() ? "" : " " + reasons) + ": " + subquery);
    }
    ResultTable resultTable = response.getResultTable();
    DataSchema dataSchema = resultTable != null ? resultTable.getDataSchema() : null;
    if (dataSchema == null || dataSchema.size() != 1 || dataSchema.getColumnDataType(0) != ColumnDataType.STRING) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(
          "Subquery must return one STRING column, the serialized IdSet, got: " + dataSchema + " for: " + subquery);
    }
    List<Object[]> rows = resultTable.getRows();
    if (rows.size() > 1) {
      throw QueryErrorCode.QUERY_EXECUTION.asException(
          "Subquery must return at most one row, got: " + rows.size() + " for: " + subquery);
    }
    if (trackCursorDependencies) {
      recordCursorSubquery(parentContext, response);
      parentContext.addCursorSubqueryTables(requestContext.getCursorSubqueryTables());
      requestContext.getAuthorizedQueryTables().forEach(parentContext::addAuthorizedQueryTable);
      requestContext.getAuthorizedLogicalTables().forEach(parentContext::addAuthorizedLogicalTable);
      parentContext.addAuthorizedPhysicalTables(requestContext.getAuthorizedPhysicalTables());
      parentContext.addAuthorizedLookupTables(requestContext.getAuthorizedLookupTables());
    }
    return rows.isEmpty() ? null : (String) rows.get(0)[0];
  }

  /// Returns the known reasons why the response holds a partial result, for the error message.
  private static List<String> getPartialResultReasons(BrokerResponse response) {
    List<String> reasons = new ArrayList<>();
    if (response.isNumGroupsLimitReached()) {
      reasons.add("numGroupsLimitReached");
    }
    if (response.isMaxRowsInJoinReached()) {
      reasons.add("maxRowsInJoinReached");
    }
    if (response.isMaxRowsInWindowReached()) {
      reasons.add("maxRowsInWindowReached");
    }
    if (response.isMseLiteLeafStageLimitReached()) {
      reasons.add("mseLiteLeafStageLimitReached");
    }
    if (response instanceof BrokerResponseNativeV2) {
      reasons.addAll(((BrokerResponseNativeV2) response).getEarlyTerminationReasons());
    }
    return reasons;
  }

  private static long getTimeLeftMs(String subquery, long deadlineMs) {
    long timeLeftMs = deadlineMs - System.currentTimeMillis();
    if (timeLeftMs <= 0) {
      throw QueryErrorCode.BROKER_TIMEOUT.asException("Timed out before running subquery: " + subquery);
    }
    return timeLeftMs;
  }

  private BrokerResponse query(QueryEnvironment.CompiledQuery query, long requestId,
      RequesterIdentity requesterIdentity, RequestContext requestContext, HttpHeaders httpHeaders, Timer timer,
      boolean rlsFiltersApplied, boolean queryWasLogged, String workloadName,
      @Nullable Predicate<String> lookupRowFilterCheck, @Nullable MaterializedViewRefreshValidator refreshValidator)
      throws QueryException, WebApplicationException {
    QueryEnvironment.QueryPlannerResult queryPlanResult = callAsync(requestId, query.getTextQuery(),
        () -> query.planQuery(requestId), timer);

    DispatchableSubPlan dispatchableSubPlan = queryPlanResult.getQueryPlan();

    // Inject the implicit leaf-stage limit as a query option so servers can detect truncation
    if (queryPlanResult.isLiteModeImplicitSortApplied()) {
      query.getOptions().put(CommonConstants.Broker.Request.QueryOptionKey.LITE_MODE_IMPLICIT_LEAF_STAGE_LIMIT,
          String.valueOf(queryPlanResult.getLiteModeEffectiveSortLimit()));
    }

    // Optionally set ignoreMissingSegments query option based on broker config if not already set.
    if (_config.getProperty(CommonConstants.Broker.CONFIG_OF_IGNORE_MISSING_SEGMENTS,
        CommonConstants.Broker.DEFAULT_IGNORE_MISSING_SEGMENTS)) {
      query.getOptions().putIfAbsent(CommonConstants.Broker.Request.QueryOptionKey.IGNORE_MISSING_SEGMENTS, "true");
    }

    Set<QueryServerInstance> servers = new HashSet<>();
    for (DispatchablePlanFragment planFragment : dispatchableSubPlan.getQueryStageMap().values()) {
      servers.addAll(planFragment.getServerInstances());
    }

    Set<String> tableNames = queryPlanResult.getTableNames();
    _brokerMetrics.addMeteredGlobalValue(BrokerMeter.MULTI_STAGE_QUERIES_GLOBAL, 1);
    for (String tableName : tableNames) {
      _brokerMetrics.addMeteredTableValue(tableName, BrokerMeter.MULTI_STAGE_QUERIES, 1);
    }

    requestContext.setTableNames(List.copyOf(tableNames));

    // Compilation Time. This includes the time taken for parsing, compiling, create stage plans and assigning workers.
    long compilationTimeNs = timer.timeElapsed(TimeUnit.NANOSECONDS) + query.getSqlNodeAndOptions().getParseTimeNs();
    updatePhaseTimingForTables(tableNames, BrokerQueryPhase.REQUEST_COMPILATION, compilationTimeNs);

    // Validate table access.
    TableAuthorizationResult tableAuthorizationResult =
        hasTableAccess(requesterIdentity, tableNames, requestContext, httpHeaders);
    if (tableAuthorizationResult.hasAccess()) {
      tableAuthorizationResult = authorizePlannedSources(requesterIdentity, requestContext, httpHeaders,
          dispatchableSubPlan.getQueryStageMap().values(), query.getOptions());
    }
    if (!tableAuthorizationResult.hasAccess()) {
      throwTableAccessError(tableAuthorizationResult);
    }
    if (QueryOptionsUtils.isGetCursor(query.getOptions())) {
      tableNames.forEach(requestContext::addAuthorizedQueryTable);
    }

    checkLookupJoinRowFilters(dispatchableSubPlan, lookupRowFilterCheck);
    if (refreshValidator != null) {
      refreshValidator.validatePlan(query.getTableNames(), dispatchableSubPlan);
    }

    // Validate QPS quota
    if (hasExceededQPSQuota(query.getDatabase(), tableNames, requestContext)) {
      String errorMessage = String.format("Request %d: %s exceeds query quota.", requestId,
          _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()));
      return new BrokerResponseNative(QueryErrorCode.TOO_MANY_REQUESTS, errorMessage);
    }

    for (DispatchablePlanFragment stage : dispatchableSubPlan.getQueryStageMap().values()) {
      prepareStageForDispatch(stage, query.getOptions());
    }

    // Short-circuit: if all leaf stages are empty (all segments pruned or table has no data),
    // run only the broker reduce stage locally. No server dispatch is attempted.
    boolean allLeafStagesEmpty = dispatchableSubPlan.isAllLeafStagesEmpty();
    // A query estimated above the throttler limit takes the whole limit, so it runs alone instead of never
    int estimatedNumQueryThreads =
        Math.min(getEstimatedNumQueryThreads(dispatchableSubPlan), _queryThrottler.getMaxPermits());
    try {
      // It's fine to block in this thread because we use a separate thread pool from the main Jersey server to process
      // these requests.
      if (!_queryThrottler.tryAcquire(estimatedNumQueryThreads, timer.getRemainingTimeMs(),
          TimeUnit.MILLISECONDS)) {
        LOGGER.warn("Timed out waiting to execute request {}: {}", requestId,
            _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()));
        requestContext.setErrorCode(QueryErrorCode.EXECUTION_TIMEOUT);
        return new BrokerResponseNative(QueryErrorCode.EXECUTION_TIMEOUT);
      }
      _brokerMetrics.setValueOfGlobalGauge(BrokerGauge.ESTIMATED_MSE_SERVER_THREADS,
          _queryThrottler.currentQueryServerThreads());
    } catch (InterruptedException e) {
      LOGGER.warn("Interrupt received while waiting to execute request {}: {}", requestId,
          _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.EXECUTION_TIMEOUT);
      return new BrokerResponseNative(QueryErrorCode.EXECUTION_TIMEOUT);
    }

    try {
      String clientRequestId = extractClientRequestId(query.getSqlNodeAndOptions());
      onQueryStart(requestId, clientRequestId, query.getTextQuery());
      long executionStartTimeNs = System.nanoTime();

      // All leaf stages empty means every segment was pruned (or the table has no data) and no
      // server dispatch is needed. The paths differ because the normal path dispatches to servers,
      // tracks stage/opchain meters, and must re-throw QueryException from server responses.
      QueryDispatcher.QueryResult queryResults;
      if (allLeafStagesEmpty) {
        try {
          queryResults = QueryDispatcher.runReducer(dispatchableSubPlan, query.getOptions(), _mailboxService);
        } catch (QueryException e) {
          // Re-throw typed errors (auth, validation, etc.) so they propagate with their
          // original error codes, matching the dispatch branch behavior.
          throw e;
        } catch (Throwable t) {
          QueryErrorCode queryErrorCode = QueryErrorCode.QUERY_EXECUTION;
          String consolidatedMessage = ExceptionUtils.consolidateExceptionTraces(t);
          LOGGER.error("Caught exception reducing all-leaf-empty request {}: {}, {}", requestId,
              _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()),
              consolidatedMessage);
          requestContext.setErrorCode(queryErrorCode);
          return new BrokerResponseNative(queryErrorCode, consolidatedMessage);
        } finally {
          onQueryFinish(requestId);
        }
      } else {
        int stageCount = dispatchableSubPlan.getQueryStageMap().size();
        int opChainCount = dispatchableSubPlan.getQueryStageMap().values().stream()
            .mapToInt(stage -> stage.getWorkerMetadataList().size())
            .sum();
        _stagesStartedMeter.mark(stageCount);
        _opchainsStartedMeter.mark(opChainCount);
        try {
          queryResults = _queryDispatcher.submitAndReduce(requestContext, dispatchableSubPlan,
              timer.getRemainingTimeMs(), query.getOptions(), _serverRoutingStatsManager, refreshValidator != null);
        } catch (QueryException e) {
          throw e;
        } catch (Throwable t) {
          QueryErrorCode queryErrorCode = QueryErrorCode.QUERY_EXECUTION;
          String consolidatedMessage = ExceptionUtils.consolidateExceptionTraces(t);
          LOGGER.error("Caught exception executing request {}: {}, {}", requestId,
              _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()),
              consolidatedMessage);
          requestContext.setErrorCode(queryErrorCode);
          return new BrokerResponseNative(queryErrorCode, consolidatedMessage);
        } finally {
          _stagesFinishedMeter.mark(stageCount);
          _opchainsCompletedMeter.mark(opChainCount);
          onQueryFinish(requestId);
        }
      }

      BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();

      QueryProcessingException processingException = queryResults.getProcessingException();
      if (processingException != null) {
        brokerResponse.addException(processingException);
        QueryErrorCode errorCode = QueryErrorCode.fromErrorCode(processingException.getErrorCode());
        if (errorCode == QueryErrorCode.EXECUTION_TIMEOUT) {
          for (String table : tableNames) {
            _brokerMetrics.addMeteredTableValue(table, BrokerMeter.BROKER_RESPONSES_WITH_TIMEOUTS, 1);
          }
          LOGGER.warn("Timed out executing request {}: {}", requestId,
              _queryLogger.redactQuery(query.getTextQuery(), requestContext.getQueryFingerprint()));
        }
        requestContext.setErrorCode(errorCode);
      } else {
        brokerResponse.setResultTable(queryResults.getResultTable());
        long executionEndTimeNs = System.nanoTime();
        updatePhaseTimingForTables(tableNames, BrokerQueryPhase.QUERY_EXECUTION,
            executionEndTimeNs - executionStartTimeNs);
      }

      brokerResponse.setClientRequestId(clientRequestId);
      brokerResponse.setResultTable(queryResults.getResultTable());
      brokerResponse.setTablesQueried(tableNames);
      brokerResponse.setBrokerReduceTimeMs(queryResults.getBrokerReduceTimeMs());
      // MSE cannot finish if a single queried server did not respond, so we can use the same count for
      // both the queried and responded stats. Minus one prevents the broker to be included in the count
      // (it will always be included because of the root of the query plan)
      int numServersQueried = allLeafStagesEmpty ? 0 : servers.size() - 1;
      brokerResponse.setNumServersQueried(numServersQueried);
      brokerResponse.setNumServersResponded(numServersQueried);

      // Attach unavailable segments (unless configured to ignore missing segments)
      int numUnavailableSegments = 0;
      if (!QueryOptionsUtils.isIgnoreMissingSegments(query.getOptions())) {
        for (Map.Entry<String, Set<String>> entry : dispatchableSubPlan.getTableToUnavailableSegmentsMap().entrySet()) {
          String tableName = entry.getKey();
          Set<String> unavailableSegments = entry.getValue();
          int unavailableSegmentsInSubPlan = unavailableSegments.size();
          numUnavailableSegments += unavailableSegmentsInSubPlan;
          QueryProcessingException errMsg = new QueryProcessingException(QueryErrorCode.SERVER_SEGMENT_MISSING,
              "Found " + unavailableSegmentsInSubPlan + " unavailable segments for table " + tableName + ": "
                  + toSizeLimitedString(unavailableSegments, NUM_UNAVAILABLE_SEGMENTS_TO_LOG));
          brokerResponse.addException(errMsg);
        }
      }
      requestContext.setNumUnavailableSegments(numUnavailableSegments);

      // Add warnings for unavailable remote clusters in multi-cluster routing
      if (_multiClusterRoutingContext != null && QueryOptionsUtils.isMultiClusterRoutingEnabled(query.getOptions(),
          false)) {
        for (QueryProcessingException clusterException
            : _multiClusterRoutingContext.getUnavailableClusterExceptions()) {
          brokerResponse.addException(clusterException);
        }
      }

      fillOldBrokerResponseStats(brokerResponse, queryResults.getQueryStats(), dispatchableSubPlan,
          queryResults.getStageCoverage(), queryResults.getStageStatsTrees(),
          refreshValidator != null && brokerResponse.getExceptions().isEmpty());

      if (QueryOptionsUtils.isStreamStats(query.getOptions(), _streamStatsDefault)) {
        _brokerMetrics.addMeteredGlobalValue(BrokerMeter.MSE_STREAM_STATS_QUERIES, 1);
        // Only flag incomplete coverage on the SUCCESS path. A failed/timed-out query returns partial coverage by
        // definition (via tryRecoverWithStream), so emitting here would spike the meter on every failed stream query
        // and undercut its purpose as a "persistent stats gap" alert for otherwise-healthy queries.
        if (processingException == null && hasIncompleteStageCoverage(queryResults.getStageCoverage())) {
          _brokerMetrics.addMeteredGlobalValue(BrokerMeter.MSE_STREAM_STATS_INCOMPLETE_COVERAGE, 1);
        }
      }

      // Set MSE Lite planning-time warning fields
      if (queryPlanResult.isLiteModeImplicitSortApplied()) {
        int effectiveLimit = queryPlanResult.getLiteModeEffectiveSortLimit();
        brokerResponse.setMseLiteLeafStageEffectiveLimit(effectiveLimit);
        brokerResponse.setMseLiteFanOutAdjustedLimitApplied(
            effectiveLimit != QueryOptionsUtils.getLiteModeLeafStageLimit(query.getOptions(),
                CommonConstants.Broker.DEFAULT_LITE_MODE_LEAF_STAGE_LIMIT));
      }

      long totalTimeMs = System.currentTimeMillis() - requestContext.getRequestArrivalTimeMillis();
      _brokerMetrics.addTimedValue(BrokerTimer.MULTI_STAGE_QUERY_TOTAL_TIME_MS, totalTimeMs, TimeUnit.MILLISECONDS);

      for (String table : tableNames) {
        _brokerMetrics.addTimedTableValue(
            table, BrokerTimer.MULTI_STAGE_QUERY_TOTAL_TIME_MS, totalTimeMs, TimeUnit.MILLISECONDS);
        if (brokerResponse.isNumGroupsLimitReached()) {
          _brokerMetrics.addMeteredTableValue(table, BrokerMeter.BROKER_RESPONSES_WITH_NUM_GROUPS_LIMIT_REACHED, 1);
        }
        if (brokerResponse.isGroupsTrimmed()) {
          _brokerMetrics.addMeteredTableValue(table, BrokerMeter.BROKER_RESPONSES_WITH_GROUPS_TRIMMED, 1);
        }
        if (brokerResponse.isApproximatedResult()) {
          _brokerMetrics.addMeteredTableValue(table, BrokerMeter.BROKER_RESPONSES_WITH_APPROXIMATED_RESULT, 1);
        }
        if (brokerResponse.isMseLiteLeafStageLimitReached()) {
          _brokerMetrics.addMeteredTableValue(table,
              BrokerMeter.BROKER_RESPONSES_WITH_MSE_LITE_LEAF_STAGE_LIMIT_REACHED, 1);
        }
      }

      brokerResponse.setTimeUsedMs(totalTimeMs);
      // Surface any generic response metadata registered during query handling (e.g. a
      // degraded-engine note) into the response. Entries are registered via
      // QueryThreadContext#addResponseBrokerMetadata; the core engine attaches no semantics to them.
      // The sink is broker-local for now, so this only picks up entries registered on the broker.
      QueryThreadContext queryThreadContext = QueryThreadContext.getIfAvailable();
      if (queryThreadContext != null) {
        queryThreadContext.getExecutionContext().getResponseMetadata().forEach(brokerResponse::putResponseMetadata);
      }
      augmentStatistics(requestContext, brokerResponse);
      if (QueryOptionsUtils.shouldDropResults(query.getOptions())) {
        brokerResponse.setResultTable(null);
      }

      // set if rls (row level security) filters have been applied on the query
      brokerResponse.setRLSFiltersApplied(rlsFiltersApplied);

      // Log query and stats
      _queryLogger.logQueryCompleted(
          new QueryLogger.QueryLogParams(requestContext, tableNames.toString(), brokerResponse,
              QueryLogger.QueryLogParams.QueryEngine.MULTI_STAGE, requesterIdentity, null, workloadName),
          queryWasLogged);
      if (rlsFiltersApplied) {
        RlsResponseUtils.hideTableLayoutStats(brokerResponse);
      }

      if (refreshValidator != null && brokerResponse.getExceptions().isEmpty()) {
        validateCompleteRefreshResult(brokerResponse, queryResults.getStageCoverage(), allLeafStagesEmpty);
        GrpcRequesterIdentity.markMaterializedViewRefreshValidated(requesterIdentity);
      }
      return brokerResponse;
    } finally {
      _queryThrottler.release(estimatedNumQueryThreads);
      _brokerMetrics.setValueOfGlobalGauge(BrokerGauge.ESTIMATED_MSE_SERVER_THREADS,
          _queryThrottler.currentQueryServerThreads());
    }
  }

  private static void throwTableAccessError(TableAuthorizationResult tableAuthorizationResult) {
    String failureMessage = tableAuthorizationResult.getFailureMessage();
    if (StringUtils.isNotBlank(failureMessage)) {
      failureMessage = "Reason: " + failureMessage;
    }
    throw new WebApplicationException("Permission denied." + failureMessage, Response.Status.FORBIDDEN);
  }

  /// Calls the given callable in a separate thread and enforces a timeout on it.
  ///
  /// The only exception that can be thrown by this method is a QueryException. All other exceptions are caught and
  /// wrapped in a QueryException. Specifically, [TimeoutException] is caught and wrapped in a QueryException with
  /// the error code [QueryErrorCode#BROKER_TIMEOUT] and other exceptions are treated as internal errors.
  private <E> E callAsync(long requestId, String query, Callable<E> queryPlannerResultCallable, Timer timer)
      throws QueryException {
    Future<E> queryPlanResultFuture = _queryCompileExecutor.submit(queryPlannerResultCallable);
    try {
      return queryPlanResultFuture.get(timer.getRemainingTimeMs(), TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      String errorMsg = "Timed out while planning query";
      LOGGER.warn(errorMsg + " {}", _queryLogger.redactQuery(query), e);
      queryPlanResultFuture.cancel(true);
      throw QueryErrorCode.BROKER_TIMEOUT.asException(errorMsg);
    } catch (InterruptedException e) {
      LOGGER.warn("Interrupt received while planning query {}: {}", requestId, _queryLogger.redactQuery(query));
      throw QueryErrorCode.INTERNAL.asException("Interrupted while planning query");
    } catch (ExecutionException e) {
      if (e.getCause() instanceof QueryException) {
        throw (QueryException) e.getCause();
      } else {
        LOGGER.warn("Error while planning query {}: {}", _queryLogger.redactQuery(query), e.getCause());
        throw QueryErrorCode.INTERNAL.asException("Error while planning query", e.getCause());
      }
    }
  }

  private Collection<PlanNode> requestPhysicalPlan(DispatchablePlanFragment fragment,
      RequestContext requestContext, long queryTimeoutMs, Map<String, String> queryOptions) {
    List<PlanNode> stagePlans;
    prepareStageForDispatch(fragment, queryOptions);
    try {
      stagePlans = _queryDispatcher.explain(requestContext, fragment, queryTimeoutMs, queryOptions);
    } catch (QueryException e) {
      throw e;
    } catch (Exception e) {
      PlanNode fragmentRoot = fragment.getPlanFragment().getFragmentRoot();
      throw new RuntimeException("Cannot obtain physical plan for fragment " + fragmentRoot.explain(), e);
    }

    return stagePlans;
  }

  @VisibleForTesting
  static void mergeStageStats(BrokerResponseNativeV2 brokerResponse,
      List<MultiStageQueryStats.StageStats.Closed> queryStats) {
    for (MultiStageQueryStats.StageStats.Closed stageStats : queryStats) {
      if (stageStats != null) { // for example pipeline breaker may not have stats
        stageStats.forEach((type, stats) -> type.mergeInto(brokerResponse, stats));
        if (!stageStats.isEmpty()) {
          // The stage root's allocation covers all the operators of its op chain. It is read by name because stage
          // roots have different stat key types. Leaf threads and pipeline breakers are added in
          // MultiStageOperator.Type#mergeInto.
          brokerResponse.addTotalMemAllocatedBytes(
              stageStats.getLastOperatorStats().getUnsafe("ALLOCATED_MEMORY_BYTES", 0L));
        }
      }
    }
  }

  @VisibleForTesting
  static void validateCompleteRefreshResult(BrokerResponseNativeV2 response,
      @Nullable List<QueryDispatcher.QueryResult.StageCoverage> stageCoverage, boolean allLeafStagesEmpty) {
    if (response.getResultTable() == null || response.isPartialResult() || response.isGroupsTrimmed()
        || response.isApproximatedResult() || response.getNumSegmentsPrunedInvalid() > 0
        || response.getRLSFiltersApplied()) {
      throw QueryErrorCode.QUERY_EXECUTION.asException("Materialized-view refresh returned an incomplete result");
    }
    // An empty-leaf plan executes only on the broker and has no remote workers to report stats.
    if (!allLeafStagesEmpty && (stageCoverage == null
        || stageCoverage.stream().noneMatch(stage -> stage != null && stage.getResponded() > 0)
        || hasIncompleteStageCoverage(stageCoverage))) {
      throw QueryErrorCode.QUERY_EXECUTION.asException("Could not verify all materialized-view refresh stage results");
    }
  }

  private static boolean hasIncompleteStageCoverage(
      @Nullable List<QueryDispatcher.QueryResult.StageCoverage> coverage) {
    return coverage != null && coverage.stream()
        .anyMatch(stage -> stage != null && (stage.getMissing() > 0 || stage.getMergeFailed() > 0));
  }

  private void fillOldBrokerResponseStats(BrokerResponseNativeV2 brokerResponse,
      List<MultiStageQueryStats.StageStats.Closed> queryStats, DispatchableSubPlan dispatchableSubPlan,
      @Nullable List<QueryDispatcher.QueryResult.StageCoverage> stageCoverage,
      @Nullable Map<Integer, StageStatsTreeNode> stageStatsTrees, boolean requireCompleteStats) {
    try {
      Map<Integer, DispatchablePlanFragment> queryStageMap = dispatchableSubPlan.getQueryStageMap();

      MultiStageStatsTreeBuilder treeBuilder = new MultiStageStatsTreeBuilder(queryStageMap, queryStats,
          stageStatsTrees);
      brokerResponse.setStageStats(treeBuilder.jsonStatsByStage(0));
      mergeStageStats(brokerResponse, queryStats);
      // Broker-pruned segments are computed during routing in WorkerManager, not reported by servers.
      // Inject the count directly since it doesn't flow through the LeafOperator stat pipeline.
      long numSegmentsPrunedByBroker = dispatchableSubPlan.getNumSegmentsPrunedByBroker();
      if (numSegmentsPrunedByBroker > 0) {
        StatMap<BrokerResponseNativeV2.StatKey> brokerPruningStats =
            new StatMap<>(BrokerResponseNativeV2.StatKey.class);
        brokerPruningStats.merge(BrokerResponseNativeV2.StatKey.NUM_SEGMENTS_PRUNED_BY_BROKER,
            (int) numSegmentsPrunedByBroker);
        brokerResponse.addBrokerStats(brokerPruningStats);
      }
    } catch (Exception e) {
      if (requireCompleteStats) {
        // Aggregation trimming and approximation are reported through these stats.
        throw QueryErrorCode.QUERY_EXECUTION.asException("Could not verify materialized-view refresh stage results", e);
      }
      LOGGER.warn("Error encountered while collecting multi-stage stats", e);
      brokerResponse.setStageStats(JsonNodeFactory.instance.objectNode()
          .put("error", "Error encountered while collecting multi-stage stats - " + e));
    }
    if (stageCoverage != null) {
      ArrayNode coverageArray = JsonNodeFactory.instance.arrayNode();
      for (QueryDispatcher.QueryResult.StageCoverage sc : stageCoverage) {
        if (sc == null) {
          coverageArray.addNull();
        } else {
          coverageArray.addObject()
              .put("responded", sc.getResponded())
              .put("mergeFailed", sc.getMergeFailed())
              .put("missing", sc.getMissing());
        }
      }
      brokerResponse.setStreamStatsCoverage(coverageArray);
    }
  }

  private BrokerResponse constructMultistageExplainPlan(String sql, String plan, Map<String, String> extraFields) {
    BrokerResponseNative brokerResponse = BrokerResponseNative.empty();
    int totalFieldCount = extraFields.size() + 2;
    String[] fieldNames = new String[totalFieldCount];
    Object[] fieldValues = new Object[totalFieldCount];
    fieldNames[0] = "SQL";
    fieldValues[0] = sql;
    fieldNames[1] = "PLAN";
    fieldValues[1] = plan;
    int i = 2;
    for (Map.Entry<String, String> entry : extraFields.entrySet()) {
      fieldNames[i] = entry.getKey().toUpperCase();
      fieldValues[i] = entry.getValue();
      i++;
    }
    DataSchema.ColumnDataType[] columnDataTypes = new DataSchema.ColumnDataType[totalFieldCount];
    Arrays.fill(columnDataTypes, DataSchema.ColumnDataType.STRING);
    DataSchema multistageExplainResultSchema = new DataSchema(fieldNames, columnDataTypes);
    List<Object[]> rows = new ArrayList<>(1);
    rows.add(fieldValues);
    brokerResponse.setResultTable(new ResultTable(multistageExplainResultSchema, rows));
    return brokerResponse;
  }

  @Override
  protected boolean handleCancel(long queryId, int timeoutMs, Executor executor, HttpClientConnectionManager connMgr,
      Map<String, Integer> serverResponses) {
    return _queryDispatcher.cancel(queryId);
  }

  /// Returns the string representation of the Set of Strings with a limit on the number of elements.
  /// @param setOfStrings Set of strings
  /// @param limit Limit on the number of elements
  /// @return String representation of the set of the form \[a,b,c...\].
  private static String toSizeLimitedString(Set<String> setOfStrings, int limit) {
    return setOfStrings.stream().limit(limit)
        .collect(Collectors.joining(", ", "[", setOfStrings.size() > limit ? "...]" : "]"));
  }

  /// Check if a server that was previously detected as unhealthy is now healthy.
  public FailureDetector.ServerState retryUnhealthyServer(String instanceId) {
    LOGGER.info("Checking gRPC connection to unhealthy server: {}", instanceId);
    ServerInstance serverInstance = getEnabledServerInstance(instanceId);
    if (serverInstance != null) {
      return _queryDispatcher.checkConnectivityToInstance(serverInstance);
    }
    // Queries are also dispatched to workers that no routing manager knows, for example workers that a custom worker
    // manager picks. Check them at the address that a query was last dispatched to.
    return _queryDispatcher.checkConnectivityToInstance(instanceId);
  }

  /// Returns the enabled server with the given instance id: a server of this cluster, or with multi-cluster routing, a
  /// server of a remote cluster.
  @Nullable
  private ServerInstance getEnabledServerInstance(String instanceId) {
    ServerInstance serverInstance = _routingManager.getEnabledServerInstanceMap().get(instanceId);
    if (serverInstance == null && _multiClusterRoutingContext != null) {
      RoutingManager multiClusterRoutingManager = _multiClusterRoutingContext.getMultiClusterRoutingManager();
      if (multiClusterRoutingManager != null) {
        serverInstance = multiClusterRoutingManager.getEnabledServerInstanceMap().get(instanceId);
      }
    }
    return serverInstance;
  }

  public static boolean isYellowError(QueryException e) {
    switch (e.getErrorCode()) {
      case QUERY_SCHEDULING_TIMEOUT:
      case INTERNAL:
      case UNKNOWN:
      case MERGE_RESPONSE:
      case BROKER_TIMEOUT:
      case BROKER_REQUEST_SEND:
      case SERVER_NOT_RESPONDING:
        return true;
      default:
        return false;
    }
  }

  public QueryDispatcher getQueryDispatcher() {
    return _queryDispatcher;
  }
}
