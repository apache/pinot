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
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import javax.ws.rs.ForbiddenException;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hc.client5.http.classic.methods.HttpDelete;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.broker.querylog.QueryLogger;
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.common.http.MultiHttpRequest;
import org.apache.pinot.common.http.MultiHttpRequestResponse;
import org.apache.pinot.common.metrics.BrokerGauge;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.metrics.BrokerQueryPhase;
import org.apache.pinot.common.metrics.BrokerTimer;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.LiteralContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.helix.InstanceCapability;
import org.apache.pinot.common.utils.request.QueryFingerprintUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.common.utils.request.RequestUtils.CrossTableFunction;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionFactory;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.optimizer.QueryOptimizer;
import org.apache.pinot.core.query.reduce.BaseGapfillProcessor;
import org.apache.pinot.core.query.reduce.GapfillProcessorFactory;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.query.utils.rewriter.ParentAggregationResultRewriter;
import org.apache.pinot.core.query.utils.rewriter.ResultRewriterFactory;
import org.apache.pinot.core.routing.ImplicitHybridTableRouteInfo;
import org.apache.pinot.core.routing.ImplicitHybridTableRouteProvider;
import org.apache.pinot.core.routing.LogicalTableRouteInfo;
import org.apache.pinot.core.routing.LogicalTableRouteProvider;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.TableRouteInfo;
import org.apache.pinot.core.routing.TableRouteProvider;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryInfo;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.util.GapfillUtils;
import org.apache.pinot.materializedview.context.MaterializedViewContext;
import org.apache.pinot.materializedview.handler.MaterializedViewCompileContext;
import org.apache.pinot.materializedview.handler.MaterializedViewHandler;
import org.apache.pinot.materializedview.handler.MaterializedViewSplitDispatcher;
import org.apache.pinot.materializedview.handler.MaterializedViewSplitExecutionContext;
import org.apache.pinot.materializedview.rewrite.MaterializedViewRewritePlan;
import org.apache.pinot.query.parser.utils.ParserUtils;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResult;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.exception.DatabaseConflictException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.apache.pinot.spi.utils.CommonConstants.Broker.OrderByGroupKeysRewriteMode;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.DataSizeUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.rewriter.ExprMinMaxRewriter;
import org.apache.pinot.sql.parsers.rewriter.OrderByGroupKeysRewriter;
import org.apache.pinot.sql.parsers.rewriter.RlsFiltersRewriter;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.codehaus.groovy.control.CompilationFailedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@ThreadSafe
public abstract class BaseSingleStageBrokerRequestHandler extends BaseBrokerRequestHandler {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseSingleStageBrokerRequestHandler.class);
  // Listed in DeleteStatement.CROSS_TABLE_FUNCTIONS: a DELETE predicate must not call this function
  private static final String IN_SUBQUERY = "insubquery";
  private static final String IN_ID_SET = "inidset";
  private static final Expression FALSE = RequestUtils.getLiteralExpression(false);
  private static final Expression TRUE = RequestUtils.getLiteralExpression(true);
  private static final Expression STAR = RequestUtils.getIdentifierExpression("*");
  /// Canonical name (see [RequestUtils#canonicalizeFunctionName]) of the `lookup()` transform function, which reads a
  /// dimension table named by a string literal argument instead of by the FROM clause.
  private static final String LOOKUP_FUNCTION = "lookup";
  private static final String EXPR_MIN = "exprmin";
  private static final String EXPR_MAX = "exprmax";
  private static final Set<String> EXPR_MIN_MAX_FUNCTIONS = Set.of(EXPR_MIN, EXPR_MAX);
  private static final Set<String> CHILD_EXPR_MIN_MAX_FUNCTIONS =
      Set.of(CommonConstants.RewriterConstants.CHILD_AGGREGATION_NAME_PREFIX + EXPR_MIN,
          CommonConstants.RewriterConstants.CHILD_AGGREGATION_NAME_PREFIX + EXPR_MAX);
  private static final int MAX_UNAVAILABLE_SEGMENTS_TO_PRINT_IN_QUERY_EXCEPTION = 10;
  private static final OrderByGroupKeysRewriter ORDER_BY_GROUP_KEYS_REWRITER = new OrderByGroupKeysRewriter();

  protected final QueryOptimizer _queryOptimizer = new QueryOptimizer();
  @Nullable
  protected final MaterializedViewHandler _materializedViewHandler;
  protected final boolean _disableGroovy;
  protected final int _defaultHllLog2m;
  protected final boolean _enableQueryLimitOverride;
  protected final boolean _enableDistinctCountBitmapOverride;
  /// The mode of a query that does not set [QueryOptionKey#ORDER_BY_GROUP_KEYS_REWRITE_MODE].
  protected final OrderByGroupKeysRewriteMode _orderByGroupKeysRewriteMode;
  protected final int _queryResponseLimit;
  // maps broker-generated query id with the servers that are running the query
  protected final Map<Long, QueryServers> _serversById;
  // if >= 0, then overrides default limit of 10, otherwise setting is ignored
  protected final int _defaultQueryLimit;
  protected final boolean _enableMultistageMigrationMetric;
  protected final boolean _useMSEToFillEmptyResponseSchema;
  protected final AuthProvider _serverAdminAuthProvider;
  protected ExecutorService _multistageCompileExecutor;
  protected BlockingQueue<Pair<String, String>> _multistageCompileQueryQueue;
  protected ImplicitHybridTableRouteProvider _implicitHybridTableRouteProvider;
  protected LogicalTableRouteProvider _logicalTableRouteProvider;

  /// Legacy constructor without an MV handler — kept so out-of-tree subclasses compiled against
  /// the pre-MV signature continue to link.  Delegates to the new constructor with
  /// `materializedViewHandler = null`, which short-circuits every MV gate in this class and
  /// makes the request flow byte-for-byte equivalent to the pre-MV codebase.
  public BaseSingleStageBrokerRequestHandler(PinotConfiguration config, String brokerId,
      BrokerRequestIdGenerator requestIdGenerator, RoutingManager routingManager,
      AccessControlFactory accessControlFactory, QueryQuotaManager queryQuotaManager, TableCache tableCache,
      ThreadAccountant threadAccountant, MultiClusterRoutingContext multiClusterRoutingContext) {
    this(config, brokerId, requestIdGenerator, routingManager, accessControlFactory, queryQuotaManager, tableCache,
        threadAccountant, multiClusterRoutingContext, null);
  }

  public BaseSingleStageBrokerRequestHandler(PinotConfiguration config, String brokerId,
      BrokerRequestIdGenerator requestIdGenerator, RoutingManager routingManager,
      AccessControlFactory accessControlFactory, QueryQuotaManager queryQuotaManager, TableCache tableCache,
      ThreadAccountant threadAccountant, MultiClusterRoutingContext multiClusterRoutingContext,
      @Nullable MaterializedViewHandler materializedViewHandler) {
    super(config, brokerId, requestIdGenerator, routingManager, accessControlFactory, queryQuotaManager, tableCache,
        threadAccountant, multiClusterRoutingContext);
    _materializedViewHandler = materializedViewHandler;
    _serverAdminAuthProvider = AuthProviderUtils.extractAuthProvider(config, Broker.SERVER_ADMIN_AUTH_PREFIX);
    _disableGroovy = _config.getProperty(Broker.DISABLE_GROOVY, Broker.DEFAULT_DISABLE_GROOVY);
    _defaultHllLog2m = _config.getProperty(CommonConstants.Helix.DEFAULT_HYPERLOGLOG_LOG2M_KEY,
        CommonConstants.Helix.DEFAULT_HYPERLOGLOG_LOG2M);
    _enableQueryLimitOverride = _config.getProperty(Broker.CONFIG_OF_ENABLE_QUERY_LIMIT_OVERRIDE, false);
    _enableDistinctCountBitmapOverride =
        _config.getProperty(CommonConstants.Helix.ENABLE_DISTINCT_COUNT_BITMAP_OVERRIDE_KEY, false);
    _orderByGroupKeysRewriteMode = QueryOptionsUtils.parseOrderByGroupKeysRewriteMode(
        Broker.CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE,
        _config.getProperty(Broker.CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE,
            Broker.DEFAULT_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE.name()));
    _queryResponseLimit =
        config.getProperty(Broker.CONFIG_OF_BROKER_QUERY_RESPONSE_LIMIT, Broker.DEFAULT_BROKER_QUERY_RESPONSE_LIMIT);
    if (isQueryCancellationEnabled()) {
      _serversById = new ConcurrentHashMap<>();
    } else {
      _serversById = null;
    }
    _defaultQueryLimit = config.getProperty(Broker.CONFIG_OF_BROKER_DEFAULT_QUERY_LIMIT,
        Broker.DEFAULT_BROKER_QUERY_LIMIT);

    _enableMultistageMigrationMetric = _config.getProperty(Broker.CONFIG_OF_BROKER_ENABLE_MULTISTAGE_MIGRATION_METRIC,
        Broker.DEFAULT_ENABLE_MULTISTAGE_MIGRATION_METRIC);
    if (_enableMultistageMigrationMetric) {
      _multistageCompileExecutor = Executors.newSingleThreadExecutor();
      _multistageCompileQueryQueue = new LinkedBlockingQueue<>(1000);
    }

    _useMSEToFillEmptyResponseSchema = _config.getProperty(Broker.USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA,
        Broker.DEFAULT_USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA);

    _implicitHybridTableRouteProvider = new ImplicitHybridTableRouteProvider();
    _logicalTableRouteProvider = new LogicalTableRouteProvider(multiClusterRoutingContext);

    LOGGER.info("Initialized {} with broker id: {}, timeout: {}ms, query response limit: {}, "
            + "default query limit {}, query log max length: {}, query log max rate: {}, query cancellation "
            + "enabled: {}", getClass().getSimpleName(), _brokerId, _brokerTimeoutMs, _queryResponseLimit,
        _defaultQueryLimit, _queryLogger.getMaxQueryLengthToLog(), _queryLogger.getLogRateLimit(),
        _enableQueryCancellation);
  }

  @Override
  public void start() {
    if (_enableMultistageMigrationMetric) {
      _multistageCompileExecutor.submit(() -> {
        while (!Thread.currentThread().isInterrupted()) {
          Pair<String, String> query;
          try {
            query = _multistageCompileQueryQueue.take();
          } catch (InterruptedException e) {
            // Exit gracefully when the thread is interrupted, presumably when this single thread executor is shutdown.
            // Since this task is all that this single thread is doing, there's no need to preserve the thread's
            // interrupt status flag.
            return;
          }
          String queryString = query.getLeft();
          String database = query.getRight();

          // Check if the query is a v2 supported query
          if (!ParserUtils.canCompileWithMultiStageEngine(queryString, database, _tableCache)) {
            _brokerMetrics.addMeteredGlobalValue(BrokerMeter.SINGLE_STAGE_QUERIES_INVALID_MULTI_STAGE, 1);
          }
        }
      });
    }
  }

  @Override
  public void shutDown() {
    if (_enableMultistageMigrationMetric) {
      _multistageCompileExecutor.shutdownNow();
    }
    if (_materializedViewHandler != null) {
      _materializedViewHandler.close();
    }
  }

  @VisibleForTesting
  Set<ServerInstance> getRunningServers(long requestId) {
    Preconditions.checkState(isQueryCancellationEnabled(), "Query cancellation is not enabled on broker");
    QueryServers queryServers = _serversById.get(requestId);
    return queryServers != null ? queryServers._servers : Set.of();
  }

  @Override
  protected void onQueryFinish(long requestId) {
    super.onQueryFinish(requestId);
    if (isQueryCancellationEnabled()) {
      _serversById.remove(requestId);
    }
  }

  @Override
  protected boolean handleCancel(long queryId, int timeoutMs, Executor executor, HttpClientConnectionManager connMgr,
      Map<String, Integer> serverResponses)
      throws Exception {
    QueryServers queryServers = _serversById.get(queryId);
    if (queryServers == null) {
      return false;
    }

    // TODO: Use different global query id for OFFLINE and REALTIME table after releasing 0.12.0. See QueryIdUtils for
    //       details
    String globalQueryId = getGlobalQueryId(queryId);
    List<Pair<String, String>> serverUrls = new ArrayList<>();
    for (ServerInstance serverInstance : queryServers._servers) {
      // TODO: how should we add the cid here? Maybe as a query param?
      //  we can get the cid from QueryThreadContext
      serverUrls.add(Pair.of(String.format("%s/query/%s", serverInstance.getAdminEndpoint(), globalQueryId), null));
    }
    LOGGER.debug("Cancelling the query: {} via server urls: {}", _queryLogger.redactQuery(queryServers._query),
        serverUrls);
    CompletionService<MultiHttpRequestResponse> completionService =
        new MultiHttpRequest(executor, connMgr).execute(serverUrls, null, _serverAdminAuthProvider, timeoutMs,
            "DELETE", HttpDelete::new);
    List<String> errMsgs = new ArrayList<>(serverUrls.size());
    for (int i = 0; i < serverUrls.size(); i++) {
      MultiHttpRequestResponse httpRequestResponse = null;
      try {
        // Wait for all requests to respond before returning to be sure that the servers have handled the cancel
        // requests. The completion order is different from serverUrls, thus use uri in the response.
        httpRequestResponse = completionService.take().get();
        URI uri = httpRequestResponse.getURI();
        int status = httpRequestResponse.getResponse().getCode();
        // Unexpected server responses are collected and returned as exception.
        if (status != 200 && status != 404) {
          String responseString = EntityUtils.toString(httpRequestResponse.getResponse().getEntity());
          throw new Exception(
              String.format("Unexpected status=%d and response='%s' from uri='%s'", status, responseString, uri));
        }
        if (serverResponses != null) {
          serverResponses.put(uri.getHost() + ":" + uri.getPort(), status);
        }
      } catch (Exception e) {
        LOGGER.error("Failed to cancel query: {}", _queryLogger.redactQuery(queryServers._query), e);
        // Can't just throw exception from here as there is a need to release the other connections.
        // So just collect the error msg to throw them together after the for-loop.
        errMsgs.add(e.getMessage());
      } finally {
        if (httpRequestResponse != null) {
          httpRequestResponse.close();
        }
      }
    }
    if (errMsgs.size() > 0) {
      throw new Exception("Unexpected responses from servers: " + StringUtils.join(errMsgs, ","));
    }
    return true;
  }

  @Override
  protected BrokerResponse handleRequest(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      JsonNode request, @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext,
      @Nullable HttpHeaders httpHeaders, AccessControl accessControl)
      throws Exception {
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
    String workloadName = QueryOptionsUtils.getWorkloadName(sqlNodeAndOptions.getOptions());
    _brokerMetrics.addMeteredValue(workloadName, BrokerMeter.WORKLOAD_QUERIES, 1);

    // NOTE: Timeout hasn't been resolved at this point, so we don't set deadline in the execution context here.
    //       Timeout is currently handled by processBrokerRequest().
    // TODO: Revisit whether we should set deadline here
    QueryExecutionContext executionContext =
        new QueryExecutionContext(QueryExecutionContext.QueryType.SSE, requestId, cid, workloadName,
            requestContext.getRequestArrivalTimeMillis(), Long.MAX_VALUE, Long.MAX_VALUE, _brokerId, _brokerId,
            queryHash);
    try (QueryThreadContext ignore = QueryThreadContext.open(executionContext, _threadAccountant)) {
      return doHandleRequest(requestId, query, sqlNodeAndOptions, request, requesterIdentity, requestContext,
          httpHeaders, accessControl, queryWasLogged);
    }
  }

  /// CompileResult holds the result of the compilation phase. Compilation may or may not be successful. If compilation
  /// is successful then all member variables other than BrokerResponse will be available. If compilation is not
  /// successful, then only the BrokerResponse is set. This is done to keep the current behaviour as is.
  /// It became hard to keep the current behaviour if we were to throw an exception from the compileRequest method.
  /// The only exception is that a BrokerResponse is returned for a literal-only query.
  private static class CompileResult {
    final PinotQuery _pinotQuery;
    final PinotQuery _serverPinotQuery;
    final Schema _schema;
    final String _tableName;
    final String _rawTableName;
    /// Dimension tables read by `lookup()` calls, which are not part of the data source
    final Set<String> _lookupTableNames;
    /// Whether the query calls a cross-table function as written, collected before `handleSubquery()` replaced its
    /// `IN_SUBQUERY` calls with their results, for the row-filter rejection in `doHandleRequest()`
    final boolean _hasCrossTableFunction;
    final BrokerResponse _errorOrLiteralOnlyBrokerResponse;

    public CompileResult(PinotQuery pinotQuery, PinotQuery serverPinotQuery, Schema schema, String tableName,
        String rawTableName, Set<String> lookupTableNames, boolean hasCrossTableFunction) {
      _pinotQuery = pinotQuery;
      _serverPinotQuery = serverPinotQuery;
      _schema = schema;
      _tableName = tableName;
      _rawTableName = rawTableName;
      _lookupTableNames = lookupTableNames;
      _hasCrossTableFunction = hasCrossTableFunction;
      _errorOrLiteralOnlyBrokerResponse = null;
    }

    public CompileResult(BrokerResponse errorOrLiteralOnlyBrokerResponse) {
      _pinotQuery = null;
      _serverPinotQuery = null;
      _schema = null;
      _tableName = null;
      _rawTableName = null;
      _lookupTableNames = Set.of();
      _hasCrossTableFunction = false;
      _errorOrLiteralOnlyBrokerResponse = errorOrLiteralOnlyBrokerResponse;
    }
  }

  /// Handles one single-stage query. Every single-stage query runs through this method: [#handleRequest] calls it, and
  /// an `IN_SUBQUERY` subquery, which runs as a query of its own, calls it directly. The subquery runs while the outer
  /// query is compiled, before the outer query has row filters attached, so this is where its errors get redacted.
  ///
  /// When row-level security applies to the query, its error messages are withheld, see
  /// [RlsResponseUtils#redactErrorMessages]. That includes a query that fails with an exception: most failures come
  /// back as an error in the response, but some, such as a timeout, a termination or a failed scatter, leave as an
  /// exception, which the REST resource answers with its message. Such an exception is replaced by one without the
  /// details, see [RlsResponseUtils#getRedactedException]. The query still fails the same way: the REST resource
  /// answers with HTTP 500, and an `IN_SUBQUERY` subquery reports the same error code to the outer query. A
  /// [WebApplicationException] is always thrown as it is: it is an HTTP error the broker wrote on purpose, such as the
  /// 403 for a table the principal may not read, the client depends on its status, and its message describes the
  /// request, not a row.
  ///
  /// For an exception, only the options of the request can say whether row filters apply, as there is no response to
  /// carry the `rlsFiltersApplied` flag. The row filters go into the options of the server query, which are those of
  /// the request unless a rewrite gave the server query options of its own; an exception such a query throws keeps
  /// its message.
  protected BrokerResponse doHandleRequest(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      JsonNode request, @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext,
      @Nullable HttpHeaders httpHeaders, AccessControl accessControl, boolean queryWasLogged)
      throws Exception {
    BrokerResponse brokerResponse;
    try {
      brokerResponse = doHandleRequestWithoutRedaction(requestId, query, sqlNodeAndOptions, request, requesterIdentity,
          requestContext, httpHeaders, accessControl, queryWasLogged);
    } catch (Exception e) {
      if (!_enableRowColumnLevelAuth || e instanceof WebApplicationException
          || !RlsResponseUtils.hasRowFilters(sqlNodeAndOptions.getOptions())) {
        throw e;
      }
      throw RlsResponseUtils.getRedactedException(requestId, e);
    }
    if (_enableRowColumnLevelAuth) {
      // The options are read after the query ran, because the handler attaches the row filters while it runs.
      RlsResponseUtils.redactErrorMessages(requestId, sqlNodeAndOptions.getOptions(), brokerResponse);
    }
    return brokerResponse;
  }

  private BrokerResponse doHandleRequestWithoutRedaction(long requestId, String query,
      SqlNodeAndOptions sqlNodeAndOptions, JsonNode request, @Nullable RequesterIdentity requesterIdentity,
      RequestContext requestContext, @Nullable HttpHeaders httpHeaders, AccessControl accessControl,
      boolean queryWasLogged)
      throws Exception {
    boolean materializedViewRefresh = GrpcRequesterIdentity.isMaterializedViewRefresh(requesterIdentity);
    if (materializedViewRefresh && _enableRowColumnLevelAuth) {
      // A Minion's policy cannot establish which rows or columns the view creator may materialize.
      return rejectMaterializedViewRefresh(requesterIdentity, requestContext,
          "Materialized-view refresh is unavailable when row- or column-level authorization is enabled");
    }
    /// Strip any user-supplied `MATERIALIZED_VIEW_REWRITE` query option so the broker-internal
    /// marker stamped during a committed `FULL_REWRITE` swap is the only path that can produce
    /// it.  Without this guard a hostile client could spoof the marker and bypass
    /// `BrokerReduceService`'s "Nested query is not supported without gapfill" safety net on
    /// any `brokerRequest != serverBrokerRequest` path (current or future).  Runs unconditionally
    /// — the marker is defined globally and `BrokerReduceService` reads it regardless of whether
    /// this broker has an MV handler wired in.
    Map<String, String> requestOptions = sqlNodeAndOptions.getOptions();
    if (requestOptions != null) {
      requestOptions.remove(QueryOptionKey.MATERIALIZED_VIEW_REWRITE);
    }
    boolean getCursor = requestOptions != null && QueryOptionsUtils.isGetCursor(requestOptions);
    // Compile the request into PinotQuery
    long compilationStartTimeNs = System.nanoTime();
    PartitionedSubqueries subqueries = new PartitionedSubqueries();
    CompileResult compileResult =
        compileRequest(requestId, query, sqlNodeAndOptions, request, requesterIdentity, requestContext, httpHeaders,
            accessControl, materializedViewRefresh, getCursor, subqueries);

    if (compileResult._errorOrLiteralOnlyBrokerResponse != null) {
      /*
       * If the compileRequest method sets the BrokerResponse field, then it is either an error response or
       * a literal-only query. In either case, we can return the response directly.
       */
      return compileResult._errorOrLiteralOnlyBrokerResponse;
    }

    Schema schema = compileResult._schema;
    String tableName = compileResult._tableName;
    String rawTableName = compileResult._rawTableName;
    PinotQuery pinotQuery = compileResult._pinotQuery;
    PinotQuery serverPinotQuery = compileResult._serverPinotQuery;
    LogicalTableConfig logicalTableConfig = _tableCache.getLogicalTableConfig(rawTableName);
    String database = DatabaseUtils.extractDatabaseFromFullyQualifiedTableName(tableName);
    String workloadName = QueryOptionsUtils.getWorkloadName(sqlNodeAndOptions.getOptions());
    long compilationEndTimeNs = System.nanoTime();

    // Validate that physical tables are not queried with multi-cluster routing enabled.
    // Unlike the MSE, the SSE has no centralized exception handler that converts QueryException into
    // BrokerResponseNative, so we must catch and convert here to return a proper JSON error response.
    try {
      validatePhysicalTablesWithMultiClusterRouting(Set.of(tableName), sqlNodeAndOptions.getOptions());
    } catch (QueryException e) {
      LOGGER.warn("Request {}: {}", requestId, e.getMessage());
      requestContext.setErrorCode(e.getErrorCode());
      return new BrokerResponseNative(e.getErrorCode(), e.getMessage());
    }

    // full request compile time = compilationTimeNs + parserTimeNs
    _brokerMetrics.addPhaseTiming(rawTableName, BrokerQueryPhase.REQUEST_COMPILATION,
        (compilationEndTimeNs - compilationStartTimeNs) + sqlNodeAndOptions.getParseTimeNs());
    // Accounts for resource usage of the compilation phase, since compilation for some queries can be expensive.
    QueryThreadContext.checkTerminationAndSampleUsage("Broker request compilation");

    // Second-stage table-level access control
    // TODO: Modify AccessControl interface to directly take PinotQuery
    BrokerRequest brokerRequest = CalciteSqlCompiler.convertToBrokerRequest(pinotQuery);
    BrokerRequest serverBrokerRequest =
        serverPinotQuery == pinotQuery ? brokerRequest : CalciteSqlCompiler.convertToBrokerRequest(serverPinotQuery);

    // A `lookup()` dimension table is not part of the data source, so neither the logical-table check nor the
    // BrokerRequest based check below covers it. Authorize it here, for both branches.
    Set<String> lookupTableNames = compileResult._lookupTableNames;
    authorizeLookupTables(lookupTableNames, requestId, query, requestContext, tableName, requesterIdentity, httpHeaders,
        accessControl, getCursor);

    TableRouteProvider routeProvider;

    Set<String> physicalTableNames = logicalTableConfig != null
        ? Set.copyOf(logicalTableConfig.getPhysicalTableConfigMap().keySet()) : Set.of();
    boolean transportSupportsGroovy = isGroovySupportedByTransport();
    boolean rlsFiltersApplied = false;
    if (logicalTableConfig != null) {
      AuthorizationResult authorizationResult =
          hasTableAccess(requesterIdentity, physicalTableNames, requestContext, httpHeaders, TableAccessType.PHYSICAL);
      if (!authorizationResult.hasAccess()) {
        throwAccessDeniedError(requestId, query, requestContext, tableName, authorizationResult);
      }
      if (getCursor) {
        requestContext.addAuthorizedLogicalTable(rawTableName);
        requestContext.addAuthorizedPhysicalTables(physicalTableNames);
      }

      // Validate QPS
      if (!_queryQuotaManager.acquireDatabase(database)) {
        String errorMessage =
            String.format("Request %d: %s exceeds query quota for database: %s", requestId,
                _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), database);
        LOGGER.info(errorMessage);
        requestContext.setErrorCode(QueryErrorCode.TOO_MANY_REQUESTS);
        return new BrokerResponseNative(QueryErrorCode.TOO_MANY_REQUESTS, errorMessage);
      }
      if (isLogicalTableQpsQuotaBreachEnforced(tableName)) {
        String errorMessage =
            String.format("Request %d: %s exceeds query quota for table: %s.", requestId,
                _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), tableName);
        requestContext.setErrorCode(QueryErrorCode.TOO_MANY_REQUESTS);
        return new BrokerResponseNative(QueryErrorCode.TOO_MANY_REQUESTS, errorMessage);
      }

      if (_enableRowColumnLevelAuth) {
        QueryConfig queryConfig = logicalTableConfig.getQueryConfig();
        boolean disableGroovy =
            _disableGroovy || (queryConfig != null && Boolean.TRUE.equals(queryConfig.getDisableGroovy()));
        GroovyPolicy groovyPolicy =
            transportSupportsGroovy ? GroovyPolicy.fromDisableFlag(disableGroovy) : GroovyPolicy.DISABLED_FOR_GRPC;
        try {
          rlsFiltersApplied = applyLogicalTableRlsFilters(accessControl, requesterIdentity, rawTableName,
              physicalTableNames, serverPinotQuery, groovyPolicy, subqueries);
        } catch (ForbiddenException e) {
          throwAccessDeniedError(requestId, query, requestContext, tableName,
              new BasicAuthorizationResultImpl(false, e.getMessage()));
        } catch (RuntimeException e) {
          LOGGER.error("Unable to apply row-level security for request {} on logical table {}.", requestId,
              rawTableName, e);
          _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
          requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
          return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
              "Cannot apply row-level security for logical table: " + rawTableName);
        }
        if (rlsFiltersApplied) {
          if (compileResult._hasCrossTableFunction) {
            throwAccessDeniedError(requestId, query, requestContext, tableName,
                new BasicAuthorizationResultImpl(false, "Cross-table functions are not allowed on logical table "
                    + rawTableName + " when row-level security filters apply"));
          }
          _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.RLS_FILTERS_APPLIED, 1);
        }
      }

      routeProvider = _logicalTableRouteProvider;
    } else {
      AuthorizationResult authorizationResult = accessControl.authorize(requesterIdentity, serverBrokerRequest);

      _brokerMetrics.addPhaseTiming(rawTableName, BrokerQueryPhase.AUTHORIZATION,
          System.nanoTime() - compilationEndTimeNs);
      // Accounts for resource usage of the authorization phase.
      QueryThreadContext.checkTerminationAndSampleUsage("Broker request authorization");

      if (!authorizationResult.hasAccess()) {
        throwAccessDeniedError(requestId, query, requestContext, tableName, authorizationResult);
      }

      if (_enableRowColumnLevelAuth) {
        TableRowColAccessResult rlsFilters = accessControl.getRowColFilters(requesterIdentity, tableName);
        List<String> rowFilters = rlsFilters.getRLSFilters().orElse(null);
        if (rowFilters != null && !rowFilters.isEmpty()) {
          // The row filters cover the queried table only, while a cross-table function (lookup(), IN_SUBQUERY,
          // IN_PARTITIONED_SUBQUERY) reads rows from somewhere else: IN_PARTITIONED_SUBQUERY runs its subquery on the
          // server outside that WHERE clause and leaked the hidden rows. Reject them all rather than decide each one,
          // so a new one is covered the day it is added.
          if (compileResult._hasCrossTableFunction) {
            throwAccessDeniedError(requestId, query, requestContext, tableName,
                new BasicAuthorizationResultImpl(false, "Cross-table functions are not allowed on table "
                    + rawTableName + " when row-level security filters apply"));
          }
          /// Apply RLS to `serverPinotQuery` (the query the server actually executes), not to
          /// `pinotQuery` as the pre-MV codebase did — for gapfill queries `serverPinotQuery` is
          /// the inner stripped query and `pinotQuery` is the outer gapfill wrapper, so the pre-MV
          /// behavior left the server-side scan unfiltered.  Rewriting `serverPinotQuery` keeps
          /// the RLS predicate on the table the server sees in both gapfill and non-gapfill paths;
          /// for non-gapfill queries `serverPinotQuery == pinotQuery` and the behavior matches the
          /// pre-MV codebase byte-for-byte.
          Map<String, String> queryOptions =
              serverPinotQuery.getQueryOptions() == null ? new HashMap<>() : serverPinotQuery.getQueryOptions();
          String combinedFilters = RlsUtils.combineRowFilters(rowFilters.stream());
          queryOptions.put(RlsUtils.buildRlsFilterKey(rawTableName), combinedFilters);
          serverPinotQuery.setQueryOptions(queryOptions);
          try {
            CalciteSqlParser.queryRewrite(serverPinotQuery, RlsFiltersRewriter.class);
            // compileRequest() optimized the query before the RLS filter was in its WHERE clause. Optimize it again,
            // as the server optimizes its copy of the RLS filter, so that both copies match the same rows.
            _queryOptimizer.optimize(serverPinotQuery, schema);
            rlsFiltersApplied = true;
            _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.RLS_FILTERS_APPLIED, 1);
          } catch (Exception e) {
            // Fail closed: the query must not run without its row-level security filter. Do not put the filter or
            // the parse error in the response, because they can show the RLS policy to the user.
            LOGGER.error("Unable to apply the RLS filter for request {} on table {}. Failing the query.", requestId,
                rawTableName, e);
            _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
            requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
            return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
                "Cannot apply the row-level security filter for table: " + rawTableName);
          }
        }
      }

      // Validate QPS quota
      if (!_queryQuotaManager.acquireDatabase(database)) {
        String errorMessage =
            String.format("Request %d: %s exceeds query quota for database: %s", requestId,
                _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), database);
        LOGGER.info(errorMessage);
        requestContext.setErrorCode(QueryErrorCode.TOO_MANY_REQUESTS);
        return new BrokerResponseNative(QueryErrorCode.TOO_MANY_REQUESTS, errorMessage);
      }
      if (isTableQpsQuotaBreachEnforced(tableName)) {
        String errorMessage =
            String.format("Request %d: %s exceeds query quota for table: %s", requestId,
                _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), tableName);
        LOGGER.info(errorMessage);
        requestContext.setErrorCode(QueryErrorCode.TOO_MANY_REQUESTS);
        return new BrokerResponseNative(QueryErrorCode.TOO_MANY_REQUESTS, errorMessage);
      }

      routeProvider = _implicitHybridTableRouteProvider;
    }

    /// Materialized-view rewrite (gated on `_materializedViewHandler != null`).  Runs AFTER
    /// authorization / RLS / quota so the auth and quota checks naturally see the user-facing
    /// base table — there is no need to thread a pre-rewrite query/table through the auth and
    /// quota call sites.  On FULL_REWRITE the helper swaps `serverPinotQuery`, `tableName`,
    /// `rawTableName`, and `schema` to the MV's variants so the rest of this method (route
    /// build, scatter-gather) targets the MV.  `materializedViewContext` carries the swap
    /// outcome for downstream consumers: SPLIT path, response annotation, and the
    /// `tablesQueried` response field which must tag the user's base table, not the MV.
    MaterializedViewContext materializedViewContext = MaterializedViewContext.empty();
    String userTableName = tableName;
    /// Capture the user-facing raw table name BEFORE the FULL_REWRITE swap below so the
    /// response's `tablesQueried` field tags the user's base table — not the MV the broker
    /// routed through.  Equals `rawTableName` when no MV swap happens.
    String userRawTableName = rawTableName;
    /// Per-query opt-out (default true). A user — or the MV minion executor for its own
    /// materialization query — sets `enableMaterializedViewRewrite=false` to force the base-table
    /// path and avoid rewriting a materialization query back onto an MV.
    /// A query with a row-level security (RLS) filter is never rewritten. The server applies the RLS filter from the
    /// `rlsFilters-<rawTableName>` query option, so after a swap to the MV it would find no RLS filter for the MV
    /// table, and the user expressions would run on the rows that the RLS filter hides.
    // TODO: Support the MV rewrite under RLS (the MV can lack the columns of the RLS filter)
    if (!materializedViewRefresh && _materializedViewHandler != null && !rlsFiltersApplied
        && QueryOptionsUtils.isMaterializedViewRewriteEnabled(serverPinotQuery.getQueryOptions())) {
      MaterializedViewCompileOutcome outcome = applyMaterializedViewRewriteAtCompile(
          requestId, serverPinotQuery, tableName, rawTableName, schema, _tableCache.isIgnoreCase());
      materializedViewContext = outcome._materializedViewContext;
      if (outcome._serverPinotQuery != serverPinotQuery) {
        /// FULL_REWRITE — pick up the swapped state and recompute `serverBrokerRequest`.
        /// `userRawTableName` is already pinned to the pre-swap value above, so the response
        /// field continues to tag the base table.
        serverPinotQuery = outcome._serverPinotQuery;
        tableName = outcome._tableName;
        rawTableName = outcome._rawTableName;
        schema = outcome._schema;
        serverBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(serverPinotQuery);
      }
    }

    // Get the appropriate routing manager based on query options
    RoutingManager selectedRoutingManager = _multiClusterRoutingContext != null && logicalTableConfig != null
        ? _multiClusterRoutingContext.getRoutingManager(pinotQuery.getQueryOptions())
        : _routingManager;
    // Get the tables hit by the request
    TableRouteInfo routeInfo = routeProvider.getTableRouteInfo(tableName, _tableCache, selectedRoutingManager);

    if (!routeInfo.isExists()) {
      LOGGER.info("Table not found for request {}: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.TABLE_DOES_NOT_EXIST);
      return BrokerResponseNative.TABLE_DOES_NOT_EXIST;
    }

    if (materializedViewRefresh && (logicalTableConfig != null || !routeInfo.isOffline())) {
      return rejectMaterializedViewRefresh(requesterIdentity, requestContext,
          "Materialized-view refresh requires one physical OFFLINE source");
    }

    if (!routeInfo.isRouteExists()) {
      LOGGER.info("No table matches for request {}: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.BROKER_RESOURCE_MISSING);
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.RESOURCE_MISSING_EXCEPTIONS, 1);
      return BrokerResponseNative.NO_TABLE_RESULT;
    }

    // Routing reads the logical-table config again. Query only backing tables authorized above.
    if (logicalTableConfig != null
        && !hasAuthorizedLogicalTableRoutes((LogicalTableRouteInfo) routeInfo, physicalTableNames)) {
      requestContext.setErrorCode(QueryErrorCode.BROKER_RESOURCE_MISSING);
      return new BrokerResponseNative(QueryErrorCode.BROKER_RESOURCE_MISSING,
          "The logical table's backing tables changed while planning the query");
    }

    String offlineTableName = routeInfo.getOfflineTableName();
    String realtimeTableName = routeInfo.getRealtimeTableName();
    TableConfig offlineTableConfig = routeInfo.getOfflineTableConfig();
    TableConfig realtimeTableConfig = routeInfo.getRealtimeTableConfig();
    QueryConfig offlineTableQueryConfig = routeInfo.getOfflineTableQueryConfig();
    QueryConfig realtimeTableQueryConfig = routeInfo.getRealtimeTableQueryConfig();
    TimeBoundaryInfo timeBoundaryInfo = routeInfo.getTimeBoundaryInfo();

    HandlerContext handlerContext =
        getHandlerContext(offlineTableQueryConfig, realtimeTableQueryConfig, pinotQuery.getQueryOptions());
    if (transportSupportsGroovy) {
      try {
        validateGroovyScript(serverPinotQuery, GroovyPolicy.fromDisableFlag(handlerContext._disableGroovy), subqueries);
      } catch (BadQueryRequestException | CompilationFailedException e) {
        requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
        _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
        // Compiler diagnostics can include the script and a stack trace.
        return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
            e instanceof BadQueryRequestException ? e.getMessage() : "Invalid Groovy script");
      }
    }
    if (handlerContext._useApproximateFunction) {
      handleApproximateFunctionOverride(serverPinotQuery, handlerContext._distinctCountParams,
          handlerContext._percentileParams);
    }

    // Validate the request
    try {
      validateRequest(serverPinotQuery, _queryResponseLimit);
    } catch (Exception e) {
      LOGGER.info("Caught exception while validating request {}: {}, {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
      return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage());
    }

    _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERIES, 1);
    _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERIES_GLOBAL, 1);
    _brokerMetrics.addValueToTableGauge(rawTableName, BrokerGauge.REQUEST_SIZE, query.length());

    if (!pinotQuery.isExplain() && _enableMultistageMigrationMetric) {
      // Check if the query is a v2 supported query
      database = DatabaseUtils.extractDatabaseFromQueryRequest(sqlNodeAndOptions.getOptions(), httpHeaders);
      // Attempt to add the query to the compile queue; drop if queue is full
      if (!_multistageCompileQueryQueue.offer(Pair.of(query, database))) {
        LOGGER.trace("Not compiling query `{}` using the multi-stage query engine because the query queue is full",
            _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      }
    }

    // Prepare OFFLINE and REALTIME requests
    BrokerRequest offlineBrokerRequest = null;
    BrokerRequest realtimeBrokerRequest = null;
    Map<Expression, Expression> offlineOverrides =
        offlineTableName != null ? _tableCache.getExpressionOverrideMap(offlineTableName) : null;
    Map<Expression, Expression> realtimeOverrides =
        realtimeTableName != null ? _tableCache.getExpressionOverrideMap(realtimeTableName) : null;
    if (handlerContext._useXXH128ForDistinctCount && schema != null && !materializedViewContext.isSplitRewrite()) {
      handleXXH128DistinctCountOverride(pinotQuery, serverPinotQuery, schema, offlineOverrides, realtimeOverrides);
    }
    if (materializedViewRefresh) {
      if (hasCrossTableOverride(offlineOverrides)) {
        return rejectMaterializedViewRefresh(requesterIdentity, requestContext,
            "Materialized-view refresh does not support cross-table expression overrides");
      }
      GrpcRequesterIdentity.markMaterializedViewRefreshValidated(requesterIdentity);
    }
    // Servers can apply table overrides to the independent row filter even if the broker's WHERE tree differs.
    if (rlsFiltersApplied
        && (hasCrossTableOverride(offlineOverrides) || hasCrossTableOverride(realtimeOverrides))) {
      throwAccessDeniedError(requestId, query, requestContext, userTableName,
          new BasicAuthorizationResultImpl(false, "Cross-table expression overrides are not allowed with row filters"));
    }

    if (routeInfo.isHybrid()) {
      // Hybrid
      PinotQuery offlinePinotQuery = serverPinotQuery.deepCopy();
      offlinePinotQuery.getDataSource().setTableName(offlineTableName);
      assert timeBoundaryInfo != null;
      attachTimeBoundary(offlinePinotQuery, timeBoundaryInfo, true);
      handleExpressionOverride(offlinePinotQuery, offlineOverrides);
      handleTimestampIndexOverride(offlinePinotQuery, offlineTableConfig);
      // Re-optimize after attaching the time boundary filter so that filter optimizers (e.g. NumericalFilterOptimizer,
      // FlattenAndOrFilterOptimizer, MergeRangeFilterOptimizer) are applied to the time boundary predicate.
      _queryOptimizer.optimize(offlinePinotQuery, schema);
      offlineBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(offlinePinotQuery);

      PinotQuery realtimePinotQuery = serverPinotQuery.deepCopy();
      realtimePinotQuery.getDataSource().setTableName(realtimeTableName);
      attachTimeBoundary(realtimePinotQuery, timeBoundaryInfo, false);
      handleExpressionOverride(realtimePinotQuery, realtimeOverrides);
      handleTimestampIndexOverride(realtimePinotQuery, realtimeTableConfig);
      _queryOptimizer.optimize(realtimePinotQuery, schema);
      realtimeBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(realtimePinotQuery);

      requestContext.setFanoutType(RequestContext.FanoutType.HYBRID);
      requestContext.setOfflineServerTenant(getServerTenant(offlineTableConfig));
      requestContext.setRealtimeServerTenant(getServerTenant(realtimeTableConfig));
    } else if (routeInfo.isOffline()) {
      // OFFLINE only
      setTableName(serverBrokerRequest, offlineTableName);
      handleExpressionOverride(serverPinotQuery, offlineOverrides);
      handleTimestampIndexOverride(serverPinotQuery, offlineTableConfig);
      if (offlineOverrides != null) {
        _queryOptimizer.optimize(serverPinotQuery, schema);
      }
      offlineBrokerRequest = serverBrokerRequest;

      requestContext.setFanoutType(RequestContext.FanoutType.OFFLINE);
      requestContext.setOfflineServerTenant(getServerTenant(offlineTableConfig));
    } else {
      // REALTIME only
      setTableName(serverBrokerRequest, realtimeTableName);
      handleExpressionOverride(serverPinotQuery, realtimeOverrides);
      handleTimestampIndexOverride(serverPinotQuery, realtimeTableConfig);
      if (realtimeOverrides != null) {
        _queryOptimizer.optimize(serverPinotQuery, schema);
      }
      realtimeBrokerRequest = serverBrokerRequest;

      requestContext.setFanoutType(RequestContext.FanoutType.REALTIME);
      requestContext.setRealtimeServerTenant(getServerTenant(realtimeTableConfig));
    }

    // These rewrites can introduce expressions that were absent from the user's compiled query.
    if (offlineOverrides != null || realtimeOverrides != null || materializedViewContext.isFullRewrite()) {
      authorizeRewrittenLookups(new BrokerRequest[]{offlineBrokerRequest, realtimeBrokerRequest}, lookupTableNames,
          requestId, query, requestContext, userTableName, requesterIdentity, httpHeaders, accessControl, getCursor,
          subqueries);
    }

    // Validate the actual server requests, including expressions introduced by table rewrites.
    GroovyPolicy groovyPolicy = transportSupportsGroovy ? GroovyPolicy.fromDisableFlag(handlerContext._disableGroovy)
        : GroovyPolicy.DISABLED_FOR_GRPC;
    if (!transportSupportsGroovy || offlineOverrides != null || realtimeOverrides != null) {
      try {
        rejectDisabledGroovy(new BrokerRequest[]{offlineBrokerRequest, realtimeBrokerRequest}, groovyPolicy,
            subqueries);
      } catch (BadQueryRequestException e) {
        requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
        _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
        return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage());
      }
    }

    // Check if response can be sent without server query evaluation.
    if (offlineBrokerRequest != null && isFilterAlwaysFalse(offlineBrokerRequest.getPinotQuery())) {
      // We don't need to evaluate offline request
      offlineBrokerRequest = null;
    }
    if (realtimeBrokerRequest != null && isFilterAlwaysFalse(realtimeBrokerRequest.getPinotQuery())) {
      // We don't need to evaluate realtime request
      realtimeBrokerRequest = null;
    }

    if (offlineBrokerRequest == null && realtimeBrokerRequest == null) {
      return getEmptyBrokerOnlyResponse(pinotQuery, serverPinotQuery, requestContext, tableName, requesterIdentity,
          schema, query, database, workloadName, queryWasLogged, rlsFiltersApplied);
    }

    if (offlineBrokerRequest != null && isFilterAlwaysTrue(offlineBrokerRequest.getPinotQuery())) {
      // Drop offline request filter since it is always true
      offlineBrokerRequest.getPinotQuery().setFilterExpression(null);
    }
    if (realtimeBrokerRequest != null && isFilterAlwaysTrue(realtimeBrokerRequest.getPinotQuery())) {
      // Drop realtime request filter since it is always true
      realtimeBrokerRequest.getPinotQuery().setFilterExpression(null);
    }

    // Calculate routing table for the query
    // TODO: Modify RoutingManager interface to directly take PinotQuery
    long routingStartTimeNs = System.nanoTime();
    routeProvider.calculateRoutes(routeInfo, selectedRoutingManager, offlineBrokerRequest, realtimeBrokerRequest,
        requestId);

    Set<ServerInstance> offlineExecutionServers = routeInfo.getOfflineExecutionServers();
    Set<ServerInstance> realtimeExecutionServers = routeInfo.getRealtimeExecutionServers();
    List<String> unavailableSegments = getUnavailableSegments(serverBrokerRequest, routeInfo);
    int numPrunedSegmentsTotal = routeInfo.getNumPrunedSegmentsTotal();

    // Rewrite the broker requests as the rest of the code expects them to be null or not based on whether the routing
    // calculation was successful or not.
    offlineBrokerRequest = routeInfo.getOfflineBrokerRequest();
    realtimeBrokerRequest = routeInfo.getRealtimeBrokerRequest();

    if (offlineBrokerRequest != null && realtimeBrokerRequest != null) {
      try {
        validateHybridGroovyTextFilters(offlineBrokerRequest, offlineTableQueryConfig, realtimeBrokerRequest,
            realtimeTableQueryConfig, Objects.equals(offlineOverrides, realtimeOverrides));
      } catch (Exception e) {
        requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
        _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
        return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage());
      }
    }

    List<QueryProcessingException> errorMsgs = new ArrayList<>();

    // If all tables in a hybrid are disabled then return an error.
    // Note that if a query is for one of OFFLINE or REALTIME table and the other physical table is disabled,
    // we still want to run the query. So this condition is false.
    // Tested by the tables "hybrid_o_disabled_REALTIME" and "hybrid_r_disabled_OFFLINE" in ImplicitTableRouteTest
    if (routeInfo.isDisabled()) {
      requestContext.setErrorCode(QueryErrorCode.TABLE_IS_DISABLED);
      return BrokerResponseNative.TABLE_IS_DISABLED;
    }

    List<String> disabledTableNames = routeInfo.getDisabledTableNames();
    if (disabledTableNames != null) {
      for (String name : disabledTableNames) {
        String errorMessage = String.format("%s Table is disabled", name);
        LOGGER.info("{}: {}", errorMessage, _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
        errorMsgs.add(new QueryProcessingException(QueryErrorCode.TABLE_IS_DISABLED, errorMessage));
      }
    }

    int numUnavailableSegments = unavailableSegments.size();
    requestContext.setNumUnavailableSegments(numUnavailableSegments);

    if (numUnavailableSegments > 0) {
      String errorMessage;
      if (numUnavailableSegments > MAX_UNAVAILABLE_SEGMENTS_TO_PRINT_IN_QUERY_EXCEPTION) {
        errorMessage = String.format("%d segments unavailable, sampling %d: %s", numUnavailableSegments,
            MAX_UNAVAILABLE_SEGMENTS_TO_PRINT_IN_QUERY_EXCEPTION,
            unavailableSegments.subList(0, MAX_UNAVAILABLE_SEGMENTS_TO_PRINT_IN_QUERY_EXCEPTION));
      } else {
        errorMessage = String.format("%d segments unavailable: %s", numUnavailableSegments, unavailableSegments);
      }
      String realtimeRoutingPolicy = realtimeBrokerRequest != null ? getRoutingPolicy(realtimeTableConfig) : null;
      String offlineRoutingPolicy = offlineBrokerRequest != null ? getRoutingPolicy(offlineTableConfig) : null;
      errorMessage = addRoutingPolicyInErrMsg(errorMessage, realtimeRoutingPolicy, offlineRoutingPolicy);
      errorMsgs.add(new QueryProcessingException(QueryErrorCode.BROKER_SEGMENT_UNAVAILABLE, errorMessage));
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.BROKER_RESPONSES_WITH_UNAVAILABLE_SEGMENTS, 1);
    }

    if (offlineBrokerRequest == null && realtimeBrokerRequest == null) {
      if (!errorMsgs.isEmpty()) {
        QueryProcessingException firstErrorMsg = errorMsgs.get(0);
        String logTail = errorMsgs.size() > 1 ? (errorMsgs.size()) + " errorMsgs found. Logging only the first one"
            : "1 exception found";
        LOGGER.info("No server found for request {}: {}. {} {}", requestId,
            _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), logTail, firstErrorMsg);
        _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.NO_SERVER_FOUND_EXCEPTIONS, 1);
        return BrokerResponseNative.fromBrokerErrors(errorMsgs);
      } else {
        // If no route is found, send an empty response
        return getEmptyBrokerOnlyResponse(pinotQuery, serverPinotQuery, requestContext, tableName, requesterIdentity,
            schema, query, database, workloadName, queryWasLogged, rlsFiltersApplied);
      }
    }
    long routingEndTimeNs = System.nanoTime();
    _brokerMetrics.addPhaseTiming(rawTableName, BrokerQueryPhase.QUERY_ROUTING,
        routingEndTimeNs - routingStartTimeNs);
    // Account the resource used for routing phase, since for single stage queries with multiple segments, routing
    // can be expensive.
    QueryThreadContext.checkTerminationAndSampleUsage("Broker request routing");

    // Set timeout in the requests
    long timeSpentMs = TimeUnit.NANOSECONDS.toMillis(routingEndTimeNs - compilationStartTimeNs);
    // Remaining time in milliseconds for the server query execution
    // NOTE: For hybrid use case, in most cases offline table and real-time table should have the same query timeout
    //       configured, but if necessary, we also allow different timeout for them.
    //       If the timeout is not the same for offline table and real-time table, use the max of offline table
    //       remaining time and realtime table remaining time. Server side will have different remaining time set for
    //       each table type, and broker should wait for both types to return.
    long remainingTimeMs = 0;
    try {
      Long logicalTableQueryTimeout = logicalTableConfig != null && logicalTableConfig.getQueryConfig() != null
          && logicalTableConfig.getQueryConfig().getTimeoutMs() != null ? logicalTableConfig.getQueryConfig()
          .getTimeoutMs() : null;
      if (offlineBrokerRequest != null) {
        remainingTimeMs = setQueryTimeout(offlineTableName, logicalTableQueryTimeout,
            offlineBrokerRequest.getPinotQuery().getQueryOptions(), timeSpentMs);
      }
      if (realtimeBrokerRequest != null) {
        remainingTimeMs = Math.max(remainingTimeMs, setQueryTimeout(realtimeTableName, logicalTableQueryTimeout,
            realtimeBrokerRequest.getPinotQuery().getQueryOptions(), timeSpentMs));
      }
    } catch (TimeoutException e) {
      String errorMessage = e.getMessage();
      LOGGER.info("{} {}: {}", errorMessage, requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.REQUEST_TIMEOUT_BEFORE_SCATTERED_EXCEPTIONS, 1);
      errorMsgs.add(new QueryProcessingException(QueryErrorCode.BROKER_TIMEOUT, errorMessage));
      return BrokerResponseNative.fromBrokerErrors(errorMsgs);
    }

    // Set the maximum serialized response size per server, and ask server to directly return final response when only
    // one server is queried
    int numServers = 0;
    if (offlineExecutionServers != null) {
      numServers += offlineExecutionServers.size();
    }
    if (realtimeExecutionServers != null) {
      numServers += realtimeExecutionServers.size();
    }
    if (offlineBrokerRequest != null) {
      Map<String, String> queryOptions = offlineBrokerRequest.getPinotQuery().getQueryOptions();
      setMaxServerResponseSizeBytes(numServers, queryOptions, offlineTableQueryConfig);
      // Set the query option to directly return final result for single server query unless it is explicitly disabled
      if (numServers == 1) {
        // Set the same flag in the original server request to be used in the reduce phase for hybrid table
        if (queryOptions.putIfAbsent(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true") == null
            && offlineBrokerRequest != serverBrokerRequest) {
          serverBrokerRequest.getPinotQuery().getQueryOptions()
              .put(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true");
        }
        // Optionally set ignoreMissingSegments based on broker config
        setIgnoreMissingSegmentsIfConfigured(queryOptions);
      }
    }
    if (realtimeBrokerRequest != null) {
      Map<String, String> queryOptions = realtimeBrokerRequest.getPinotQuery().getQueryOptions();
      setMaxServerResponseSizeBytes(numServers, queryOptions, realtimeTableQueryConfig);
      // Set the query option to directly return final result for single server query unless it is explicitly disabled
      if (numServers == 1) {
        // Set the same flag in the original server request to be used in the reduce phase for hybrid table
        if (queryOptions.putIfAbsent(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true") == null
            && realtimeBrokerRequest != serverBrokerRequest) {
          serverBrokerRequest.getPinotQuery().getQueryOptions()
              .put(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true");
        }
        // Optionally set ignoreMissingSegments based on broker config
        setIgnoreMissingSegmentsIfConfigured(queryOptions);
      }
    }

    // Check after routing so a server added during planning cannot be missed by an earlier capability check.
    InstanceCapability capability = InstanceCapability.SSE_LOGICAL_TABLE_RLS;
    if (logicalTableConfig != null && rlsFiltersApplied
        && selectedRoutingManager.getMinServerCapabilityRevision(capability) < capability.revision()) {
      requestContext.setErrorCode(QueryErrorCode.BROKER_RESOURCE_MISSING);
      return new BrokerResponseNative(QueryErrorCode.BROKER_RESOURCE_MISSING,
          "Logical-table row-level security requires compatible servers");
    }

    // Execute the query
    // TODO: Replace ServerStats with ServerRoutingStatsEntry.
    ServerStats serverStats = new ServerStats();

    /// MV Split: attempt parallel base + materialized view queries; on success return early, on
    /// failure fall through to the standard non-split path with the route restored.
    ///
    /// Skip when `pinotQuery.isExplain()`.  Split execution dispatches actual scatter-gather to
    /// both base and MV servers and merges live `DataTable`s — semantics that violate the
    /// explain-only contract.  Falling through to the standard explain path below produces the
    /// planner-visible output (base-table route, no live data read).
    if (materializedViewContext.isSplitRewrite() && !pinotQuery.isExplain()) {
      BrokerResponseNative viewSplitResponse = tryExecuteMaterializedViewSplit(requestId, query, sqlNodeAndOptions,
          requesterIdentity, requestContext, brokerRequest, serverPinotQuery, schema, materializedViewContext,
          routeInfo, remainingTimeMs, errorMsgs, numPrunedSegmentsTotal, database, tableName, userRawTableName,
          rlsFiltersApplied, serverStats, selectedRoutingManager, routeProvider, queryWasLogged,
          requests -> {
            authorizeRewrittenLookups(requests, lookupTableNames, requestId, query, requestContext, userTableName,
                requesterIdentity, httpHeaders, accessControl, getCursor, subqueries);
            rejectDisabledGroovy(requests, groovyPolicy, subqueries);
          });
      if (viewSplitResponse != null) {
        return viewSplitResponse;
      }
      /// Fallback: the MV split dispatcher mutated `routeInfo` in place — it stored SPLIT-side
      /// broker requests (carrying `ts >= boundary` filters) via
      /// `setOfflineBrokerRequest`/`setRealtimeBrokerRequest` and overwrote its routing tables.
      /// To safely fall through to the standard non-split path below, we MUST restore the route
      /// to its pre-split state.  Easiest: re-acquire a fresh route and recompute its routing
      /// tables using the original (unmutated) base-table broker requests.  Without this,
      /// `processBrokerRequest` would dispatch the user's "base table" query with
      /// `ts >= boundary` baked in, silently dropping the historical half of the timeline.
      materializedViewContext = MaterializedViewContext.empty();
      routeInfo = routeProvider.getTableRouteInfo(tableName, _tableCache, selectedRoutingManager);
      if (routeInfo instanceof ImplicitHybridTableRouteInfo) {
        ((ImplicitHybridTableRouteInfo) routeInfo).setOfflineBrokerRequest(offlineBrokerRequest);
        ((ImplicitHybridTableRouteInfo) routeInfo).setRealtimeBrokerRequest(realtimeBrokerRequest);
      }
      routeProvider.calculateRoutes(routeInfo, selectedRoutingManager, offlineBrokerRequest,
          realtimeBrokerRequest, requestId);
      /// After the fallback recomputes the route, refresh the execution-server and
      /// pruned-segment locals captured pre-split.  Without this, the cancel hook (`QueryServers`
      /// built below) would track the pre-split server set — a cancel during fallback would
      /// target the wrong instances if rebalancing changed the route between compile and the
      /// post-split refresh.  Per-table pool tags and pruned-segment counts would also reflect
      /// the stale snapshot.  The unavailable-segments error message in `errorMsgs` is left
      /// as-is — its metric was already recorded at pre-split time.
      offlineExecutionServers = routeInfo.getOfflineExecutionServers();
      realtimeExecutionServers = routeInfo.getRealtimeExecutionServers();
      unavailableSegments = getUnavailableSegments(serverBrokerRequest, routeInfo);
      numPrunedSegmentsTotal = routeInfo.getNumPrunedSegmentsTotal();
    }

    // TODO: Handle broker specific operations for explain plan queries such as:
    //       - Alias handling
    //       - Compile time function invocation
    //       - Literal only queries
    //       - Any rewrites
    if (pinotQuery.isExplain()) {
      // Update routing tables to only send request to offline servers for OFFLINE and HYBRID tables.
      // TODO: Assess if the Explain Plan Query should also be routed to REALTIME servers for HYBRID tables
      if (offlineExecutionServers != null) {
        // For OFFLINE and HYBRID tables, don't send EXPLAIN query to realtime servers.
        realtimeBrokerRequest = null;
        realtimeExecutionServers = null;
      }
    }
    BrokerResponseNative brokerResponse;
    if (isQueryCancellationEnabled()) {
      // Start to track the running query for cancellation just before sending it out to servers to avoid any
      // potential failures that could happen before sending it out, like failures to calculate the routing table etc.
      // TODO: Even tracking the query as late as here, a potential race condition between calling cancel API and
      //       query being sent out to servers can still happen. If cancel request arrives earlier than query being
      //       sent out to servers, the servers miss the cancel request and continue to run the queries. The users
      //       can always list the running queries and cancel query again until it ends. Just that such race
      //       condition makes cancel API less reliable. This should be rare as it assumes sending queries out to
      //       servers takes time, but will address later if needed.
      String clientRequestId = extractClientRequestId(sqlNodeAndOptions);
      onQueryStart(requestId, clientRequestId, query,
          new QueryServers(query, offlineExecutionServers, realtimeExecutionServers));
      try {
        brokerResponse = processBrokerRequest(requestId, brokerRequest, serverBrokerRequest, routeInfo,
            remainingTimeMs, serverStats, requestContext);
        brokerResponse.setClientRequestId(clientRequestId);
      } finally {
        onQueryFinish(requestId);
        LOGGER.debug("Remove track of running query: {}", requestId);
      }
    } else {
      brokerResponse = processBrokerRequest(requestId, brokerRequest, serverBrokerRequest, routeInfo,
          remainingTimeMs, serverStats, requestContext);
    }
    brokerResponse.setTablesQueried(Set.of(userRawTableName));
    if (_materializedViewHandler != null) {
      _materializedViewHandler.annotateResponse(brokerResponse, materializedViewContext);
    }
    brokerResponse.setPools(Stream.concat(
            offlineExecutionServers != null ? offlineExecutionServers.stream() : Stream.empty(),
            realtimeExecutionServers != null ? realtimeExecutionServers.stream() : Stream.empty())
        .map(ServerInstance::getPool)
        .collect(Collectors.toSet()));

    for (QueryProcessingException errorMsg : errorMsgs) {
      brokerResponse.addException(errorMsg);
    }

    // Add warnings for unavailable remote clusters in multi-cluster routing.
    if (_multiClusterRoutingContext != null && QueryOptionsUtils.isMultiClusterRoutingEnabled(
        pinotQuery.getQueryOptions(), false)) {
      for (QueryProcessingException clusterException : _multiClusterRoutingContext.getUnavailableClusterExceptions()) {
        brokerResponse.addException(clusterException);
      }
    }

    brokerResponse.setNumSegmentsPrunedByBroker(numPrunedSegmentsTotal);
    long executionEndTimeNs = System.nanoTime();
    _brokerMetrics.addPhaseTiming(rawTableName, BrokerQueryPhase.QUERY_EXECUTION,
        executionEndTimeNs - routingEndTimeNs);

    // Track number of queries with number of groups limit reached
    if (brokerResponse.isNumGroupsLimitReached()) {
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.BROKER_RESPONSES_WITH_NUM_GROUPS_LIMIT_REACHED,
          1);
    }
    if (brokerResponse.isGroupsTrimmed()) {
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.BROKER_RESPONSES_WITH_GROUPS_TRIMMED, 1);
    }
    if (brokerResponse.isApproximatedResult()) {
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.BROKER_RESPONSES_WITH_APPROXIMATED_RESULT, 1);
    }

    // server returns STRING as default dataType for all columns in (some) scenarios where no rows are returned
    // this is an attempt to return more faithful information based on other sources
    fillEmptyResponseSchema(pinotQuery, brokerResponse, schema, database, query);

    // Set total query processing time
    long totalTimeMs = System.currentTimeMillis() - requestContext.getRequestArrivalTimeMillis();
    brokerResponse.setTimeUsedMs(totalTimeMs);
    augmentStatistics(requestContext, brokerResponse);
    // include both broker side errorMsgs and server side errorMsgs
    List<QueryProcessingException> brokerExceptions = brokerResponse.getExceptions();
    brokerExceptions.stream()
        .filter(exception -> exception.getErrorCode() == QueryErrorCode.QUERY_VALIDATION.getId())
        .findFirst()
        .ifPresent(exception -> _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1));
    if (!pinotQuery.isExplain() && QueryOptionsUtils.shouldDropResults(pinotQuery.getQueryOptions())) {
      brokerResponse.setResultTable(null);
    }
    if (QueryOptionsUtils.isSecondaryWorkload(pinotQuery.getQueryOptions())) {
      _brokerMetrics.addTimedTableValue(rawTableName, BrokerTimer.SECONDARY_WORKLOAD_QUERY_TOTAL_TIME_MS, totalTimeMs,
          TimeUnit.MILLISECONDS);
      _brokerMetrics.addTimedValue(BrokerTimer.SECONDARY_WORKLOAD_QUERY_TOTAL_TIME_MS, totalTimeMs,
          TimeUnit.MILLISECONDS);
    } else {
      _brokerMetrics.addTimedTableValue(rawTableName, BrokerTimer.QUERY_TOTAL_TIME_MS, totalTimeMs,
          TimeUnit.MILLISECONDS);
      _brokerMetrics.addTimedValue(BrokerTimer.QUERY_TOTAL_TIME_MS, totalTimeMs, TimeUnit.MILLISECONDS);
    }
    _brokerMetrics.addTimedValue(workloadName, BrokerTimer.WORKLOAD_TOTAL_QUERY_TIME_MS, totalTimeMs,
        TimeUnit.MILLISECONDS);

    for (int pool : brokerResponse.getPools()) {
      _brokerMetrics.addMeteredValue(BrokerMeter.POOL_QUERIES, 1,
          BrokerMetrics.getTagForPreferredPool(sqlNodeAndOptions.getOptions()), String.valueOf(pool));
    }

    brokerResponse.setRLSFiltersApplied(rlsFiltersApplied);

    // Record per-server stats on the SSE BrokerResponse so downstream consumers can read it.
    brokerResponse.setServerStats(serverStats.getServerStats());

    // Log query and stats
    _queryLogger.logQueryCompleted(
        new QueryLogger.QueryLogParams(requestContext, tableName, brokerResponse,
            QueryLogger.QueryLogParams.QueryEngine.SINGLE_STAGE, requesterIdentity, serverStats, workloadName),
        queryWasLogged);
    if (rlsFiltersApplied) {
      RlsResponseUtils.hideTableLayoutStats(brokerResponse);
    }

    return brokerResponse;
  }

  private CompileResult compileRequest(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
      JsonNode request, @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext,
      @Nullable HttpHeaders httpHeaders, AccessControl accessControl, boolean materializedViewRefresh,
      boolean getCursor, PartitionedSubqueries subqueries) {
    PinotQuery pinotQuery;
    try {
      pinotQuery = CalciteSqlParser.compileToPinotQuery(sqlNodeAndOptions);
    } catch (Exception e) {
      LOGGER.info("Caught exception while compiling SQL request {}: {}, {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.REQUEST_COMPILATION_EXCEPTIONS, 1);
      requestContext.setErrorCode(QueryErrorCode.SQL_PARSING);
      // Check if the query is a v2 supported query
      String database = DatabaseUtils.extractDatabaseFromQueryRequest(sqlNodeAndOptions.getOptions(), httpHeaders);
      if (ParserUtils.canCompileWithMultiStageEngine(query, database, _tableCache)) {
        return new CompileResult(new BrokerResponseNative(QueryErrorCode.SQL_PARSING,
            "It seems that the query is only supported by the multi-stage query engine, please retry the query "
                + "using "
                + "the multi-stage query engine "
                + "(https://docs.pinot.apache.org/developers/advanced/v2-multi-stage-query-engine)"));
      } else {
        return new CompileResult(
            new BrokerResponseNative(QueryErrorCode.SQL_PARSING, e.getMessage()));
      }
    }

    if (materializedViewRefresh) {
      DataSource source = pinotQuery.getDataSource();
      if (source == null || !source.isSetTableName() || source.isSetJoin() || source.isSetSubquery()
          || hasCrossTableFunction(pinotQuery)) {
        return new CompileResult(rejectMaterializedViewRefresh(requesterIdentity, requestContext,
            "Materialized-view refresh requires a single-table query"));
      }
    }

    // Add queryHash to pinotQuery so it gets passed to servers for observability
    QueryFingerprint queryFingerprint = requestContext.getQueryFingerprint();
    if (queryFingerprint != null) {
      pinotQuery.putToQueryOptions(CommonConstants.Broker.Request.QueryOptionKey.QUERY_HASH,
          queryFingerprint.getQueryHash());
    }

    if (isDefaultQueryResponseLimitEnabled() && !pinotQuery.isSetLimit()) {
      pinotQuery.setLimit(_defaultQueryLimit);
    }

    if (isLiteralOnlyQuery(pinotQuery)) {
      LOGGER.debug("Request {} contains only Literal, skipping server query: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      try {
        if (pinotQuery.isExplain()) {
          // EXPLAIN PLAN results to show that query is evaluated exclusively by Broker.
          return new CompileResult(BrokerResponseNative.BROKER_ONLY_EXPLAIN_PLAN_OUTPUT);
        }
        return new CompileResult(processLiteralOnlyQuery(requestId, pinotQuery, requestContext));
      } catch (Exception e) {
        // TODO: refine the exceptions here to early termination the queries won't requires to send to servers.
        LOGGER.warn("Unable to execute literal request {}: {} at broker, fallback to server query. {}", requestId,
            _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
      }
    }

    PinotQuery serverPinotQuery = GapfillUtils.stripGapfill(pinotQuery);
    DataSource dataSource = serverPinotQuery.getDataSource();
    if (dataSource == null) {
      LOGGER.info("Data source (FROM clause) not found in request {}: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(
          QueryErrorCode.QUERY_VALIDATION, "Data source (FROM clause) not found"));
    }
    if (dataSource.getJoin() != null) {
      LOGGER.info("JOIN is not supported in request {}: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, "JOIN is not supported"));
    }
    if (dataSource.getTableName() == null) {
      LOGGER.info("Table name not found in request {}: {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, "Table name not found"));
    }

    // Collected before handleSubquery() replaces each IN_SUBQUERY call with IN_ID_SET on its result, for
    // doHandleRequest to reject cross-table functions once it knows whether row filters apply, and only consumed
    // under that gate. For a gapfill query the two differ, and only the stripped one reaches a server.
    boolean hasCrossTableFunction = _enableRowColumnLevelAuth
        && (hasCrossTableFunction(serverPinotQuery)
            || (serverPinotQuery != pinotQuery && hasCrossTableFunction(pinotQuery)));

    try {
      handleSubquery(serverPinotQuery, requestId, request, requesterIdentity, requestContext, httpHeaders,
          accessControl, getCursor);
    } catch (Exception e) {
      LOGGER.info("Caught exception while handling the subquery in request {}: {}, {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
      QueryErrorCode errorCode = QueryErrorCode.fromThrowable(e, QueryErrorCode.QUERY_EXECUTION);
      requestContext.setErrorCode(errorCode);
      return new CompileResult(new BrokerResponseNative(errorCode, e.getMessage()));
    }

    boolean ignoreCase = _tableCache.isIgnoreCase();
    String tableName;
    try {
      tableName =
          getActualTableName(DatabaseUtils.translateTableName(dataSource.getTableName(), httpHeaders, ignoreCase),
              _tableCache);
    } catch (DatabaseConflictException e) {
      LOGGER.info("{}. Request {}: {}", e.getMessage(), requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()));
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(
          new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage()));
    }
    dataSource.setTableName(tableName);
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    requestContext.setTableName(rawTableName);

    AuthorizationResult authorizationResult =
        accessControl.authorize(httpHeaders, TargetType.TABLE, tableName, Actions.Table.QUERY);

    if (!authorizationResult.hasAccess()) {
      throwAccessDeniedError(requestId, query, requestContext, tableName, authorizationResult);
    }

    if (getCursor) {
      // Keep the resolved name before routing and rewrites. The public tablesQueried field uses raw names.
      requestContext.addAuthorizedQueryTable(tableName);
    }

    // A `lookup()` dimension table is named by a literal argument rather than by the FROM clause, so it is absent from
    // the data source. Collect it here so that `doHandleRequest` can authorize it alongside the queried table.
    Set<String> lookupTableNames;
    try {
      lookupTableNames = extractLookupTableNames(serverPinotQuery, subqueries);
      if (serverPinotQuery != pinotQuery) {
        // For a gapfill query the two differ, and only the stripped one was walked above
        lookupTableNames.addAll(extractLookupTableNames(pinotQuery, subqueries));
      }
    } catch (BadQueryRequestException e) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage()));
    }

    // The schema is read through the resolver, so that both come from one table cache read and cannot mix two versions
    // of the schema
    ColumnNameResolver columnNameResolver = _tableCache.getColumnNameResolver(rawTableName);
    // A mode this broker does not know resolves as NAME, which reads the other column when aliases swap two names
    if (columnNameResolver != null && columnNameResolver.getUnrecognizedColumnNameMode() != null) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
          "Unrecognized column name mode: " + columnNameResolver.getUnrecognizedColumnNameMode() + " of table: "
              + rawTableName + ", which needs a newer broker"));
    }
    // Checked whatever the mode of the queried table, since the dimension table has a schema of its own
    String lookupTableError = getLookupTableResolvingQueryNamesError(lookupTableNames);
    if (lookupTableError != null) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, lookupTableError));
    }
    boolean resolvesAliases = columnNameResolver != null && columnNameResolver.getColumnNameMode().usesAliases();
    String unsupportedFunction = resolvesAliases ? QueryNameRewriter.getUnsupportedFunction(serverPinotQuery) : null;
    if (unsupportedFunction != null) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
          unsupportedFunction + " is not supported on table: " + rawTableName + " with column name mode: "
              + columnNameResolver.getColumnNameMode()));
    }
    // Only a nested query, which is supported for gapfill only, is sent to servers as a different query than the
    // user's. The broker gapfills the server results with the user's query, which keeps query names while the server
    // results carry physical names, so it could match the wrong column.
    // TODO: support it by resolving the names of the user's query as well
    if (resolvesAliases && serverPinotQuery != pinotQuery) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
          "Nested queries (GAPFILL) are not supported on table: " + rawTableName + " with column name mode: "
              + columnNameResolver.getColumnNameMode()));
    }
    try {
      if (resolvesAliases) {
        QueryNameRewriter.rewrite(rawTableName, serverPinotQuery, columnNameResolver);
      } else {
        Map<String, String> columnNameMap = _tableCache.getColumnNameMap(rawTableName);
        if (columnNameMap != null) {
          updateColumnNames(rawTableName, serverPinotQuery, ignoreCase, columnNameMap);
        }
      }
    } catch (Exception e) {
      // Throw exceptions with column in-existence error.
      if (e instanceof BadQueryRequestException) {
        LOGGER.info("Caught exception while checking column names in request {}: {}, {}", requestId,
            _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
        requestContext.setErrorCode(QueryErrorCode.UNKNOWN_COLUMN);
        _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.UNKNOWN_COLUMN_EXCEPTIONS, 1);
        return new CompileResult(
            new BrokerResponseNative(QueryErrorCode.UNKNOWN_COLUMN, e.getMessage()));
      }
      if (resolvesAliases) {
        // A partly rewritten query could carry names that were never checked, such as the `name` of a column renamed
        // by its aliases, so it must not run
        LOGGER.warn("Caught exception while resolving query names in request {}: {}", requestId,
            _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e);
        requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
        return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
            "Failed to resolve the column names of the query: " + e.getMessage()));
      }
      LOGGER.warn("Caught exception while updating column names in request {}: {}, {}", requestId,
          _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), e.getMessage());
    }

    if (_defaultHllLog2m > 0) {
      handleHLLLog2mOverride(serverPinotQuery, _defaultHllLog2m);
    }
    if (_enableQueryLimitOverride) {
      handleQueryLimitOverride(serverPinotQuery, _queryResponseLimit);
    }
    handleSegmentPartitionedDistinctCountOverride(serverPinotQuery,
        getSegmentPartitionedColumns(_tableCache, tableName));
    if (_enableDistinctCountBitmapOverride) {
      handleDistinctCountBitmapOverride(serverPinotQuery);
    }
    // Order a GROUP BY on all its group keys as its mode allows, the query's or else the broker's, so that every
    // server and the reduce, which reads this query, keep the same groups. Only this rewrite reads the mode, and
    // both a query and its IN_SUBQUERY subqueries come through here. The materialized view rewrite runs later and
    // sees the ordering as if the user wrote it.
    OrderByGroupKeysRewriteMode orderByGroupKeysRewriteMode;
    try {
      orderByGroupKeysRewriteMode =
          QueryOptionsUtils.getOrderByGroupKeysRewriteMode(serverPinotQuery.getQueryOptions());
    } catch (IllegalArgumentException e) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new CompileResult(new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, e.getMessage()));
    }
    ORDER_BY_GROUP_KEYS_REWRITER.rewrite(serverPinotQuery,
        orderByGroupKeysRewriteMode != null ? orderByGroupKeysRewriteMode : _orderByGroupKeysRewriteMode);

    Schema schema = columnNameResolver != null ? columnNameResolver.getSchema() : _tableCache.getSchema(rawTableName);
    _queryOptimizer.optimize(serverPinotQuery, schema);

    return new CompileResult(pinotQuery, serverPinotQuery, schema, tableName, rawTableName, lookupTableNames,
        hasCrossTableFunction);
  }

  /// Mutable holder returned from [#applyMaterializedViewRewriteAtCompile] — Java has no out
  /// parameters, so the helper returns the (possibly swapped) compile state plus the resulting
  /// [MaterializedViewContext] in a small bundle.
  private static final class MaterializedViewCompileOutcome {
    final PinotQuery _serverPinotQuery;
    final String _tableName;
    final String _rawTableName;
    final Schema _schema;
    final MaterializedViewContext _materializedViewContext;

    MaterializedViewCompileOutcome(PinotQuery serverPinotQuery, String tableName, String rawTableName,
        Schema schema, MaterializedViewContext materializedViewContext) {
      _serverPinotQuery = serverPinotQuery;
      _tableName = tableName;
      _rawTableName = rawTableName;
      _schema = schema;
      _materializedViewContext = materializedViewContext;
    }
  }

  /// MV rewrite is per-MV-table opt-in (controlled by `rewriteEnabled` on the MV definition).
  /// The broker always runs the handler when configured; the handler/cache filters out MVs that
  /// are not eligible for rewrite (no watermark yet, rewrite disabled, staleness SLO exceeded).
  ///
  /// Returns the (possibly FULL_REWRITE-swapped) compile state and the resulting MV context.
  /// Any exception inside the rewrite engine is caught here so a broken strategy never kills the
  /// query — fall back to the base-table path and surface the failure via
  /// `QUERY_REWRITE_EXCEPTIONS`.
  private MaterializedViewCompileOutcome applyMaterializedViewRewriteAtCompile(long requestId,
      PinotQuery serverPinotQuery, String tableName, String rawTableName, Schema schema, boolean ignoreCase) {
    /// Skip rewrite when the user enabled multi-cluster routing — the broker's
    /// `validatePhysicalTablesWithMultiClusterRouting` check (in `doHandleRequest`) inspects the
    /// post-rewrite table name and hard-rejects MV tables that aren't registered in the
    /// multi-cluster routing map.  Without this early-exit, a FULL_REWRITE swap would turn a
    /// valid base-table query into a hard error with no fallback path.  MV+multi-cluster
    /// composition is out of scope for this PR.  Null-guard the option map — `PinotQuery` is
    /// Thrift-generated and a hand-constructed query (or future code path) may not pre-allocate
    /// query options; `isMultiClusterRoutingEnabled` would otherwise NPE on `.get`.
    Map<String, String> serverQueryOptionsForMcRouting = serverPinotQuery.getQueryOptions();
    if (serverQueryOptionsForMcRouting != null
        && QueryOptionsUtils.isMultiClusterRoutingEnabled(serverQueryOptionsForMcRouting, false)) {
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    /// Skip rewrite when the table's schema resolves aliases (see `ColumnNameMode`): the query already carries the
    /// physical column names and the aliases that keep its result headers, and the rewrite to the MV query does not
    /// resolve query names. The base-table query returns the same result. The mode is read from the schema the query
    /// was compiled with, not from the table cache again, which could have a newer version of the schema by now.
    // TODO: support the MV rewrite for those tables
    if (schema != null && schema.getColumnNameMode().usesAliases()) {
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    /// Skip rewrite when the user's query already targets an MV table directly
    /// ([TableConfig#isMaterializedView()] is the single source of truth for MV identity since
    /// upstream PR #18564 added the `isMaterializedView` flag on `TableConfig`).  Cascading
    /// MV-to-MV rewrites are not supported — the handler/cache only indexes the base-table →
    /// MV direction, so this would be a no-op anyway, but the explicit guard makes the intent
    /// visible and avoids a wasted cache lookup per query.  When `tableName` already carries a
    /// type suffix (the user typed `mv_t_OFFLINE` or `mv_t_REALTIME` explicitly), look up that
    /// exact variant; otherwise fall back to the OFFLINE variant since MVs are always OFFLINE
    /// per `validateMaterializedViewInvariants`.
    String mvLookupTableNameWithType = TableNameBuilder.getTableTypeFromTableName(tableName) != null
        ? tableName : TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    TableConfig userTableConfig = _tableCache.getTableConfig(mvLookupTableNameWithType);
    if (userTableConfig != null && userTableConfig.isMaterializedView()) {
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    MaterializedViewContext materializedViewContext;
    try {
      materializedViewContext = _materializedViewHandler.compile(new MaterializedViewCompileContext(
          serverPinotQuery, tableName, rawTableName, _tableCache));
    } catch (Exception e) {
      LOGGER.error("Materialized view rewrite failed for request {} on table {}; "
          + "falling back to base-table query path", requestId, rawTableName, e);
      _brokerMetrics.addMeteredTableValue(rawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    if (!materializedViewContext.isFullRewrite()) {
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, materializedViewContext);
    }

    /// `FULL_REWRITE` replaces the base-table query with the MV-OFFLINE query.  If the base
    /// table is hybrid (has both OFFLINE and REALTIME variants), the MV covers only the offline
    /// half and the swap would silently drop every row ingested through the realtime stream
    /// since the MV last refreshed.  Reject the rewrite at this broker-handler layer (the
    /// rewrite engine does not have access to the table cache) so the broker emits the matching
    /// observability signal and continues against the base table unchanged.
    String baseRawTableName = TableNameBuilder.extractRawTableName(tableName);
    if (_tableCache.getTableConfig(TableNameBuilder.REALTIME.tableNameWithType(baseRawTableName)) != null) {
      LOGGER.warn("FULL_REWRITE skipped for request {} on hybrid base table {}: MV would drop "
              + "realtime data; falling back to base-table query path", requestId, baseRawTableName);
      _brokerMetrics.addMeteredTableValue(baseRawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    /// Swap server-side query/table/schema to the MV.  The pre-rewrite query/table is preserved
    /// inside `materializedViewContext` so ACL/quota/RLS authorize against the base table.
    /// `pinotQuery` (user-facing) stays pointing at the original so `fillEmptyResponseSchema`
    /// and query logging use the base table schema/name rather than the materialized view's.
    MaterializedViewRewritePlan plan = Preconditions.checkNotNull(materializedViewContext.getPlan(),
        "FULL_REWRITE context must carry a plan");
    PinotQuery rewrittenServerQuery = plan.getMaterializedViewQuery();
    /// Mark the server query so `BrokerReduceService` can distinguish MV-rewritten queries from
    /// gapfill / future federated paths via an explicit signal instead of a structural heuristic.
    /// Stamped on the swap rather than at plan-construction time so the marker is present iff
    /// the rewrite was committed to.
    Map<String, String> serverQueryOptions = rewrittenServerQuery.getQueryOptions();
    if (serverQueryOptions == null) {
      serverQueryOptions = new HashMap<>();
      rewrittenServerQuery.setQueryOptions(serverQueryOptions);
    }
    serverQueryOptions.put(QueryOptionKey.MATERIALIZED_VIEW_REWRITE, "true");
    String rewrittenTableName = plan.getMaterializedViewTableNameWithType();
    String rewrittenRawTableName = TableNameBuilder.extractRawTableName(rewrittenTableName);
    Schema rewrittenSchema = _tableCache.getSchema(rewrittenRawTableName);
    /// The handler's `compile()` already null-checks the MV schema before returning a plan, but
    /// the broker re-reads the schema here on a fresh `TableCache` query — between those two
    /// reads a concurrent MV drop or zk listener-driven eviction can leave the second lookup
    /// null.  Fall back to the base-table path with the same observability signal used for the
    /// case-different-column failure below.  Without this null-guard, `outcome._schema` would
    /// flow as null into `_queryOptimizer.optimize` and `fillEmptyResponseSchema`, neither of
    /// which contractually accepts null.
    if (rewrittenSchema == null) {
      LOGGER.warn("FULL_REWRITE skipped for request {}: MV schema for {} not present in table cache "
          + "(likely dropped between handler compile and broker re-read); falling back to base-table query path",
          requestId, rewrittenRawTableName);
      _brokerMetrics.addMeteredTableValue(rewrittenRawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
      return new MaterializedViewCompileOutcome(
          serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
    }

    /// Re-canonicalize column identifiers against the MV table's own column name map.  The
    /// earlier `updateColumnNames` call (in `compileRequest`) ran against the base table; the
    /// rewritten MV query may reference columns whose case differs from the MV schema's
    /// canonical case.  Wrap in try/catch so a case-sensitive cluster with a case-different MV
    /// column name falls back to the base-table path instead of failing the query.
    Map<String, String> mvColumnNameMap = _tableCache.getColumnNameMap(rewrittenRawTableName);
    if (mvColumnNameMap != null) {
      try {
        updateColumnNames(rewrittenRawTableName, rewrittenServerQuery, ignoreCase, mvColumnNameMap);
      } catch (Exception e) {
        LOGGER.warn("FULL_REWRITE column re-canonicalization failed for request {} on MV {}; "
            + "reverting to base-table query path", requestId, rewrittenRawTableName, e);
        _brokerMetrics.addMeteredTableValue(rewrittenRawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
        return new MaterializedViewCompileOutcome(
            serverPinotQuery, tableName, rawTableName, schema, MaterializedViewContext.empty());
      }
    }

    return new MaterializedViewCompileOutcome(
        rewrittenServerQuery, rewrittenTableName, rewrittenRawTableName, rewrittenSchema, materializedViewContext);
  }

  private void throwAccessDeniedError(long requestId, String query, RequestContext requestContext, String tableName,
      AuthorizationResult authorizationResult) {
    _brokerMetrics.addMeteredTableValue(tableName, BrokerMeter.REQUEST_DROPPED_DUE_TO_ACCESS_ERROR, 1);
    LOGGER.info("Access denied for request {}: {}, table: {}, reason :{}", requestId,
        _queryLogger.redactQuery(query, requestContext.getQueryFingerprint()), tableName,
        authorizationResult.getFailureMessage());

    requestContext.setErrorCode(QueryErrorCode.ACCESS_DENIED);
    String failureMessage = authorizationResult.getFailureMessage();
    if (StringUtils.isNotBlank(failureMessage)) {
      failureMessage = "Reason: " + failureMessage;
    }
    throw new WebApplicationException("Permission denied." + failureMessage, Response.Status.FORBIDDEN);
  }

  /// Sends the logical policy separately so backing-table expression overrides only affect backing policies.
  private static boolean applyLogicalTableRlsFilters(AccessControl accessControl,
      @Nullable RequesterIdentity requesterIdentity, String logicalTableName, Set<String> physicalTableNames,
      PinotQuery serverPinotQuery, GroovyPolicy groovyPolicy, PartitionedSubqueries subqueries) {
    List<String> logicalFilters = getRowFiltersForLogicalScan(accessControl, requesterIdentity, logicalTableName);
    Map<String, String> policies = new HashMap<>();
    if (!logicalFilters.isEmpty()) {
      policies.put(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY,
          RlsUtils.combineRowFilters(logicalFilters.stream().distinct()));
    }
    for (String physicalTableName : physicalTableNames) {
      List<String> typedFilters = getRowFiltersForLogicalScan(accessControl, requesterIdentity, physicalTableName);
      String rawTableName = TableNameBuilder.extractRawTableName(physicalTableName);
      List<String> rawFilters = rawTableName.equals(physicalTableName)
          ? List.of() : getRowFiltersForLogicalScan(accessControl, requesterIdentity, rawTableName);
      if (!typedFilters.isEmpty() || !rawFilters.isEmpty()) {
        String policy =
            RlsUtils.combineRowFilters(Stream.concat(typedFilters.stream(), rawFilters.stream()).distinct());
        policies.put(RlsUtils.buildRlsFilterKey(physicalTableName), policy);
      }
    }
    if (policies.isEmpty()) {
      return false;
    }
    // Equivalent policy text uses the same Groovy setting throughout the request. Validate it once, but keep
    // the key of every table that requires it.
    for (String policy : new HashSet<>(policies.values())) {
      validateGroovyScript(RlsFiltersRewriter.compileRowFilter(policy), groovyPolicy, subqueries);
    }
    if (groovyPolicy != GroovyPolicy.ALLOWED) {
      policies.put(RlsUtils.LOGICAL_TABLE_RLS_DISABLE_GROOVY_KEY, "true");
    }
    Map<String, String> queryOptions = serverPinotQuery.getQueryOptions();
    if (queryOptions == null) {
      serverPinotQuery.setQueryOptions(policies);
    } else {
      queryOptions.putAll(policies);
    }
    return true;
  }

  private static List<String> getRowFiltersForLogicalScan(AccessControl accessControl,
      @Nullable RequesterIdentity requesterIdentity, String exactTableName) {
    return accessControl.getRowFiltersForLogicalScan(requesterIdentity, exactTableName)
        .orElseThrow(() -> new ForbiddenException("Cannot apply all row filters for the logical-table query"));
  }

  private static boolean hasAuthorizedLogicalTableRoutes(LogicalTableRouteInfo routeInfo,
      Set<String> physicalTableNames) {
    List<ImplicitHybridTableRouteInfo> offlineTables = routeInfo.getOfflineTables();
    List<ImplicitHybridTableRouteInfo> realtimeTables = routeInfo.getRealtimeTables();
    return (offlineTables == null || offlineTables.stream()
        .allMatch(table -> physicalTableNames.contains(table.getOfflineTableName())))
        && (realtimeTables == null || realtimeTables.stream()
        .allMatch(table -> physicalTableNames.contains(table.getRealtimeTableName())));
  }

  private void authorizeLookupTables(Set<String> lookupTableNames, long requestId, String query,
      RequestContext requestContext, String tableName, @Nullable RequesterIdentity requesterIdentity,
      @Nullable HttpHeaders httpHeaders, AccessControl accessControl, boolean getCursor) {
    if (lookupTableNames.isEmpty()) {
      return;
    }
    AuthorizationResult result = hasTableAccess(requesterIdentity, lookupTableNames, requestContext, httpHeaders, true);
    if (!result.hasAccess()) {
      throwAccessDeniedError(requestId, query, requestContext, tableName, result);
    }
    if (_enableRowColumnLevelAuth) {
      // A point lookup cannot apply a row filter on the dimension table.
      for (String lookupTableName : lookupTableNames) {
        if (accessControl.hasLookupTableRowFilters(requesterIdentity, lookupTableName)) {
          throwAccessDeniedError(requestId, query, requestContext, tableName,
              new TableAuthorizationResult(Set.of(lookupTableName)));
        }
      }
    }
    if (getCursor) {
      requestContext.addAuthorizedLookupTables(lookupTableNames);
    }
  }

  private void authorizeRewrittenLookups(BrokerRequest[] requests, Set<String> authorizedLookupTableNames,
      long requestId, String query, RequestContext requestContext, String tableName,
      @Nullable RequesterIdentity requesterIdentity, @Nullable HttpHeaders httpHeaders, AccessControl accessControl,
      boolean getCursor, PartitionedSubqueries subqueries) {
    Set<String> lookupTableNames = new HashSet<>();
    for (BrokerRequest request : requests) {
      if (request == null) {
        continue;
      }
      PinotQuery rewrittenQuery = request.getPinotQuery();
      lookupTableNames.addAll(extractLookupTableNames(rewrittenQuery, subqueries));
    }
    lookupTableNames.removeAll(authorizedLookupTableNames);
    authorizeLookupTables(lookupTableNames, requestId, query, requestContext, tableName, requesterIdentity, httpHeaders,
        accessControl, getCursor);
  }

  private boolean isDefaultQueryResponseLimitEnabled() {
    return _defaultQueryLimit > -1;
  }

  @VisibleForTesting
  static String addRoutingPolicyInErrMsg(String errorMessage, String realtimeRoutingPolicy,
      String offlineRoutingPolicy) {
    if (realtimeRoutingPolicy != null && offlineRoutingPolicy != null) {
      return errorMessage + ", with routing policy: " + realtimeRoutingPolicy + " [realtime], " + offlineRoutingPolicy
          + " [offline]";
    }
    if (realtimeRoutingPolicy != null) {
      return errorMessage + ", with routing policy: " + realtimeRoutingPolicy + " [realtime]";
    }
    if (offlineRoutingPolicy != null) {
      return errorMessage + ", with routing policy: " + offlineRoutingPolicy + " [offline]";
    }
    return errorMessage;
  }

  @Override
  protected void onQueryStart(long requestId, @Nullable String clientRequestId, String query, Object... extras) {
    super.onQueryStart(requestId, clientRequestId, query, extras);
    if (isQueryCancellationEnabled() && extras.length > 0 && extras[0] instanceof QueryServers) {
      _serversById.put(requestId, (QueryServers) extras[0]);
    }
  }

  private static String getRoutingPolicy(TableConfig tableConfig) {
    RoutingConfig routingConfig = tableConfig.getRoutingConfig();
    if (routingConfig == null) {
      return RoutingConfig.DEFAULT_INSTANCE_SELECTOR_TYPE;
    }
    String selectorType = routingConfig.getInstanceSelectorType();
    return selectorType != null ? selectorType : RoutingConfig.DEFAULT_INSTANCE_SELECTOR_TYPE;
  }

  private BrokerResponseNative getEmptyBrokerOnlyResponse(PinotQuery pinotQuery, PinotQuery serverPinotQuery,
      RequestContext requestContext, String tableName, @Nullable RequesterIdentity requesterIdentity, Schema schema,
      String query, String database, String workloadName, boolean queryWasLogged, boolean rlsFiltersApplied) {
    BrokerResponseNative brokerResponse = new BrokerResponseNative();
    brokerResponse.setRLSFiltersApplied(rlsFiltersApplied);
    if (pinotQuery.isExplain()) {
      // Share only the plan. The applied-filter flag belongs to this request.
      brokerResponse.setResultTable(BrokerResponseNative.BROKER_ONLY_EXPLAIN_PLAN_OUTPUT.getResultTable());
      return brokerResponse;
    }

    // Send empty response since we don't need to evaluate either offline or realtime request.
    try {
      QueryContext serverQueryContext = QueryContextConverterUtils.getQueryContext(serverPinotQuery);
      ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(serverQueryContext);
      brokerResponse.setResultTable(resultTable);
      /// `pinotQuery` and `serverPinotQuery` differ either when the user query is a gapfill
      /// (parser wrapped it) or when MV rewrite produced an MV-bound `serverPinotQuery`.  The
      /// gapfill case needs the nested-query post-processor.  Any OTHER cause of divergence is
      /// a malformed nested query: the pre-MV codebase rejected this with a
      /// `BadQueryRequestException("Nested query is not supported without gapfill")` and we keep
      /// the same safety net here — mirrors the symmetric check in `BrokerReduceService`.  The
      /// MV-rewrite case is recognized via the broker-internal marker stamped on the swap;
      /// see `BrokerReduceService#isMaterializedViewRewrite` for the matching predicate.
      if (pinotQuery != serverPinotQuery) {
        QueryContext queryContext = QueryContextConverterUtils.getQueryContext(pinotQuery);
        GapfillUtils.GapfillType gapfillType = GapfillUtils.getGapfillType(queryContext);
        if (gapfillType != null) {
          BaseGapfillProcessor gapfillProcessor =
              GapfillProcessorFactory.getGapfillProcessor(queryContext, gapfillType);
          gapfillProcessor.process(brokerResponse);
        } else {
          Map<String, String> serverQueryOptions = serverPinotQuery.getQueryOptions();
          boolean isMaterializedViewRewrite = serverQueryOptions != null
              && Boolean.parseBoolean(serverQueryOptions.get(QueryOptionKey.MATERIALIZED_VIEW_REWRITE));
          if (!isMaterializedViewRewrite) {
            throw new BadQueryRequestException("Nested query is not supported without gapfill");
          }
        }
      }
      fillEmptyResponseSchema(pinotQuery, brokerResponse, schema, database, query);
    } catch (Exception e) {
      LOGGER.warn("Caught exception while building empty response for request {}: {}, {}",
          requestContext.getRequestId(), query, e.getMessage());
    }
    brokerResponse.setTablesQueried(Set.of(TableNameBuilder.extractRawTableName(tableName)));
    brokerResponse.setTimeUsedMs(System.currentTimeMillis() - requestContext.getRequestArrivalTimeMillis());
    _queryLogger.logQueryCompleted(new QueryLogger.QueryLogParams(requestContext, tableName, brokerResponse,
        QueryLogger.QueryLogParams.QueryEngine.SINGLE_STAGE, requesterIdentity, null, workloadName), queryWasLogged);
    return brokerResponse;
  }

  private void fillEmptyResponseSchema(PinotQuery pinotQuery, BrokerResponse brokerResponse, Schema schema,
      String database, String query) {
    if (brokerResponse.getNumRowsResultSet() == 0) {
      boolean useMSE =
          QueryOptionsUtils.isUseMSEToFillEmptySchema(pinotQuery.getQueryOptions(), _useMSEToFillEmptyResponseSchema);
      // The select list has physical column names, resolved by the time the response is filled
      EmptyResponseUtils.fillEmptyResponseSchema(useMSE, brokerResponse, _tableCache, schema, database, query,
          pinotQuery.getSelectList());
    }
  }

  private void handleTimestampIndexOverride(PinotQuery pinotQuery, @Nullable TableConfig tableConfig) {
    if (tableConfig == null || tableConfig.getFieldConfigList() == null) {
      return;
    }

    Set<String> timestampIndexColumns = _tableCache.getTimestampIndexColumns(tableConfig.getTableName());
    if (CollectionUtils.isEmpty(timestampIndexColumns)) {
      return;
    }
    for (Expression expression : pinotQuery.getSelectList()) {
      setTimestampIndexExpressionOverrideHints(expression, timestampIndexColumns, pinotQuery);
    }
    setTimestampIndexExpressionOverrideHints(pinotQuery.getFilterExpression(), timestampIndexColumns, pinotQuery);
    setTimestampIndexExpressionOverrideHints(pinotQuery.getHavingExpression(), timestampIndexColumns, pinotQuery);
    List<Expression> groupByList = pinotQuery.getGroupByList();
    if (CollectionUtils.isNotEmpty(groupByList)) {
      groupByList.forEach(
          expression -> setTimestampIndexExpressionOverrideHints(expression, timestampIndexColumns, pinotQuery));
    }
    List<Expression> orderByList = pinotQuery.getOrderByList();
    if (CollectionUtils.isNotEmpty(orderByList)) {
      orderByList.forEach(
          expression -> setTimestampIndexExpressionOverrideHints(expression, timestampIndexColumns, pinotQuery));
    }
  }

  private void setTimestampIndexExpressionOverrideHints(@Nullable Expression expression,
      Set<String> timestampIndexColumns, PinotQuery pinotQuery) {
    if (expression == null || expression.getFunctionCall() == null) {
      return;
    }
    Function function = expression.getFunctionCall();
    RequestUtils.applyTimestampIndexOverrideHints(expression, pinotQuery, timestampIndexColumns::contains);
    function.getOperands()
        .forEach(operand -> setTimestampIndexExpressionOverrideHints(operand, timestampIndexColumns, pinotQuery));
  }

  /// Given a [PinotQuery], check if the WHERE clause will always evaluate to false.
  private boolean isFilterAlwaysFalse(PinotQuery pinotQuery) {
    return FALSE.equals(pinotQuery.getFilterExpression());
  }

  /// Given a [PinotQuery], check if the WHERE clause will always evaluate to true.
  private boolean isFilterAlwaysTrue(PinotQuery pinotQuery) {
    return TRUE.equals(pinotQuery.getFilterExpression());
  }

  private String getServerTenant(@Nullable TableConfig tableConfig) {
    if (tableConfig == null) {
      return "unknownTenant";
    }
    return tableConfig.getTenantConfig().getServer();
  }

  /// Handles the subquery in the given query.
  ///
  /// Currently only supports subquery within the filter.
  private void handleSubquery(PinotQuery pinotQuery, long requestId, JsonNode jsonRequest,
      @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext, @Nullable HttpHeaders httpHeaders,
      AccessControl accessControl, boolean getCursor)
      throws Exception {
    Expression filterExpression = pinotQuery.getFilterExpression();
    if (filterExpression != null) {
      handleSubquery(filterExpression, requestId, jsonRequest, requesterIdentity, requestContext, httpHeaders,
          accessControl, getCursor);
    }
  }

  /// Handles the subquery in the given expression.
  ///
  /// When subquery is detected, first executes the subquery and gets the response, then rewrites the expression with
  /// the subquery response.
  ///
  /// Currently only supports ID_SET subquery within the IN_SUBQUERY transform function, which will be rewritten to an
  /// IN_ID_SET transform function.
  private void handleSubquery(Expression expression, long requestId, JsonNode jsonRequest,
      @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext, @Nullable HttpHeaders httpHeaders,
      AccessControl accessControl, boolean getCursor)
      throws Exception {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    List<Expression> operands = function.getOperands();
    if (function.getOperator().equals(IN_SUBQUERY)) {
      Preconditions.checkState(operands.size() == 2, "IN_SUBQUERY requires 2 arguments: expression, subquery");
      Literal subqueryLiteral = operands.get(1).getLiteral();
      Preconditions.checkState(subqueryLiteral != null, "Second argument of IN_SUBQUERY must be a literal (subquery)");
      String subquery = subqueryLiteral.getStringValue();

      SqlNodeAndOptions sqlNodeAndOptions;
      try {
        sqlNodeAndOptions = RequestUtils.parseQuery(subquery, jsonRequest);
      } catch (Exception e) {
        // Do not log or emit metric here because it is pure user error
        QueryErrorCode errorCode = QueryErrorCode.fromThrowable(e, QueryErrorCode.SQL_PARSING);
        throw new QueryException(errorCode, "Failed to parse subquery: " + e.getMessage(), e);
      }

      // Only the outer request determines whether the subquery's dependencies are stored.
      if (getCursor != QueryOptionsUtils.isGetCursor(sqlNodeAndOptions.getOptions())) {
        sqlNodeAndOptions.getOptions().put(QueryOptionKey.GET_CURSOR, Boolean.toString(getCursor));
      }

      // Add null handling option from broker config only if there is no override in the query
      if (_enableNullHandling != null) {
        sqlNodeAndOptions.getOptions()
            .putIfAbsent(Broker.Request.QueryOptionKey.ENABLE_NULL_HANDLING, _enableNullHandling);
      }

      // Add auto rewrite aggregation type option from broker config only if there is no override in the query
      if (_enableAutoRewriteAggregationType != null) {
        sqlNodeAndOptions.getOptions()
            .putIfAbsent(QueryOptionKey.AUTO_REWRITE_AGGREGATION_TYPE, _enableAutoRewriteAggregationType);
      }

      if (_inferAnyValueTypeProvider.isEnabled()) {
        sqlNodeAndOptions.getOptions().putIfAbsent(QueryOptionKey.INFER_ANY_VALUE_TYPE, "true");
      }

      if (_regexDictSizeThreshold != null) {
        sqlNodeAndOptions.getOptions().putIfAbsent(QueryOptionKey.REGEX_DICT_SIZE_THRESHOLD, _regexDictSizeThreshold);
      }

      // Pass false for queryWasLogged to avoid logging subqueries separately
      BrokerResponse response =
          doHandleRequest(requestId, subquery, sqlNodeAndOptions, jsonRequest, requesterIdentity, requestContext,
              httpHeaders, accessControl, false);
      if (response.getExceptionsSize() != 0) {
        QueryProcessingException exception = response.getExceptions().get(0);
        throw new QueryException(QueryErrorCode.fromErrorCode(exception.getErrorCode()),
            "Caught exception while executing subquery: " + exception.getMessage());
      }
      if (getCursor) {
        // Recursive requests share the context, so nested scans and their lookups accumulate independently.
        recordCursorSubquery(requestContext, response);
      }
      String serializedIdSet = (String) response.getResultTable().getRows().get(0)[0];
      function.setOperator(IN_ID_SET);
      operands.set(1, RequestUtils.getLiteralExpression(serializedIdSet));
    } else {
      for (Expression operand : operands) {
        handleSubquery(operand, requestId, jsonRequest, requesterIdentity, requestContext, httpHeaders, accessControl,
            getCursor);
      }
    }
  }

  /// Resolves the actual table name for:
  /// - Case-insensitive cluster
  ///
  /// @param tableName the table name in the query
  /// @param tableCache the table case-sensitive cache
  /// @return table name if the table name is found in Pinot registry.
  @VisibleForTesting
  static String getActualTableName(String tableName, TableCache tableCache) {
    String actualTableName = tableCache.getActualTableName(tableName);
    // If actual table name is not found for physical table, check in the logical tables
    if (actualTableName == null) {
      actualTableName = tableCache.getActualLogicalTableName(tableName);
    }
    return actualTableName != null ? actualTableName : tableName;
  }

  /// Retrieve segment partitioned columns for a table.
  /// For a hybrid table, a segment partitioned column has to be the intersection of both offline and realtime tables.
  ///
  /// @param tableCache
  /// @param tableName
  /// @return segment partitioned columns belong to both offline and realtime tables.
  private static Set<String> getSegmentPartitionedColumns(TableCache tableCache, String tableName) {
    final TableConfig offlineTableConfig =
        tableCache.getTableConfig(TableNameBuilder.OFFLINE.tableNameWithType(tableName));
    final TableConfig realtimeTableConfig =
        tableCache.getTableConfig(TableNameBuilder.REALTIME.tableNameWithType(tableName));
    if (offlineTableConfig == null) {
      return getSegmentPartitionedColumns(realtimeTableConfig);
    }
    if (realtimeTableConfig == null) {
      return getSegmentPartitionedColumns(offlineTableConfig);
    }
    Set<String> segmentPartitionedColumns = getSegmentPartitionedColumns(offlineTableConfig);
    segmentPartitionedColumns.retainAll(getSegmentPartitionedColumns(realtimeTableConfig));
    return segmentPartitionedColumns;
  }

  private static Set<String> getSegmentPartitionedColumns(@Nullable TableConfig tableConfig) {
    Set<String> segmentPartitionedColumns = new HashSet<>();
    if (tableConfig == null) {
      return segmentPartitionedColumns;
    }
    List<FieldConfig> fieldConfigs = tableConfig.getFieldConfigList();
    if (fieldConfigs != null) {
      for (FieldConfig fieldConfig : fieldConfigs) {
        if (fieldConfig.getProperties() != null && Boolean.parseBoolean(
            fieldConfig.getProperties().get(FieldConfig.IS_SEGMENT_PARTITIONED_COLUMN_KEY))) {
          segmentPartitionedColumns.add(fieldConfig.getName());
        }
      }
    }
    return segmentPartitionedColumns;
  }

  /// Sets the table name in the given broker request.
  /// NOTE: Set table name in broker request because it is used for access control, query routing etc.
  private void setTableName(BrokerRequest brokerRequest, String tableName) {
    brokerRequest.getQuerySource().setTableName(tableName);
    brokerRequest.getPinotQuery().getDataSource().setTableName(tableName);
  }

  /// Sets HyperLogLog log2m for DistinctCountHLL functions if not explicitly set for the given query.
  private static void handleHLLLog2mOverride(PinotQuery pinotQuery, int hllLog2mOverride) {
    List<Expression> selectList = pinotQuery.getSelectList();
    for (Expression expression : selectList) {
      handleHLLLog2mOverride(expression, hllLog2mOverride);
    }
    List<Expression> orderByList = pinotQuery.getOrderByList();
    if (orderByList != null) {
      for (Expression expression : orderByList) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        handleHLLLog2mOverride(expression.getFunctionCall().getOperands().get(0), hllLog2mOverride);
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      handleHLLLog2mOverride(havingExpression, hllLog2mOverride);
    }
  }

  /// Sets HyperLogLog log2m for DistinctCountHLL functions if not explicitly set for the given expression.
  private static void handleHLLLog2mOverride(Expression expression, int hllLog2mOverride) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    switch (function.getOperator()) {
      case "distinctcounthll":
      case "distinctcounthllmv":
      case "distinctcountrawhll":
      case "distinctcountrawhllmv":
        if (function.getOperandsSize() == 1) {
          function.addToOperands(RequestUtils.getLiteralExpression(hllLog2mOverride));
        }
        return;
      default:
        break;
    }
    for (Expression operand : function.getOperands()) {
      handleHLLLog2mOverride(operand, hllLog2mOverride);
    }
  }

  /// Overrides the LIMIT of the given query if it exceeds the query limit.
  @VisibleForTesting
  static void handleQueryLimitOverride(PinotQuery pinotQuery, int queryLimit) {
    if (queryLimit > 0 && pinotQuery.getLimit() > queryLimit) {
      pinotQuery.setLimit(queryLimit);
    }
  }

  /// Rewrites 'DistinctCount' to 'SegmentPartitionDistinctCount' for the given query.
  @VisibleForTesting
  static void handleSegmentPartitionedDistinctCountOverride(PinotQuery pinotQuery,
      Set<String> segmentPartitionedColumns) {
    if (segmentPartitionedColumns.isEmpty()) {
      return;
    }
    for (Expression expression : pinotQuery.getSelectList()) {
      handleSegmentPartitionedDistinctCountOverride(expression, segmentPartitionedColumns);
    }
    List<Expression> orderByExpressions = pinotQuery.getOrderByList();
    if (orderByExpressions != null) {
      for (Expression expression : orderByExpressions) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        handleSegmentPartitionedDistinctCountOverride(expression.getFunctionCall().getOperands().get(0),
            segmentPartitionedColumns);
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      handleSegmentPartitionedDistinctCountOverride(havingExpression, segmentPartitionedColumns);
    }
  }

  /// Rewrites 'DistinctCount' to 'SegmentPartitionDistinctCount' for the given expression.
  private static void handleSegmentPartitionedDistinctCountOverride(Expression expression,
      Set<String> segmentPartitionedColumns) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    if (function.getOperator().equals("distinctcount")) {
      List<Expression> operands = function.getOperands();
      if (operands.size() == 1 && operands.get(0).isSetIdentifier() && segmentPartitionedColumns.contains(
          operands.get(0).getIdentifier().getName())) {
        function.setOperator("segmentpartitioneddistinctcount");
      }
    } else {
      for (Expression operand : function.getOperands()) {
        handleSegmentPartitionedDistinctCountOverride(operand, segmentPartitionedColumns);
      }
    }
  }

  /// Rewrites 'DistinctCount' to 'DistinctCountBitmap' for the given query.
  private static void handleDistinctCountBitmapOverride(PinotQuery pinotQuery) {
    for (Expression expression : pinotQuery.getSelectList()) {
      handleDistinctCountBitmapOverride(expression);
    }
    List<Expression> orderByExpressions = pinotQuery.getOrderByList();
    if (orderByExpressions != null) {
      for (Expression expression : orderByExpressions) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        handleDistinctCountBitmapOverride(expression.getFunctionCall().getOperands().get(0));
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      handleDistinctCountBitmapOverride(havingExpression);
    }
  }

  /// Rewrites 'DistinctCount' to 'DistinctCountBitmap' for the given expression.
  private static void handleDistinctCountBitmapOverride(Expression expression) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    if (function.getOperator().equals("distinctcount")) {
      function.setOperator("distinctcountbitmap");
    } else {
      for (Expression operand : function.getOperands()) {
        handleDistinctCountBitmapOverride(operand);
      }
    }
  }

  private HandlerContext getHandlerContext(@Nullable QueryConfig offlineTableQueryConfig,
      @Nullable QueryConfig realtimeTableQueryConfig, @Nullable Map<String, String> queryOptions) {
    Boolean disableGroovyOverride = null;
    Boolean useApproximateFunctionOverride = null;
    if (offlineTableQueryConfig != null) {
      Boolean disableGroovyOfflineTableOverride = offlineTableQueryConfig.getDisableGroovy();
      if (disableGroovyOfflineTableOverride != null) {
        disableGroovyOverride = disableGroovyOfflineTableOverride;
      }
      Boolean useApproximateFunctionOfflineTableOverride = offlineTableQueryConfig.getUseApproximateFunction();
      if (useApproximateFunctionOfflineTableOverride != null) {
        useApproximateFunctionOverride = useApproximateFunctionOfflineTableOverride;
      }
    }
    if (realtimeTableQueryConfig != null) {
      Boolean disableGroovyRealtimeTableOverride = realtimeTableQueryConfig.getDisableGroovy();
      if (disableGroovyRealtimeTableOverride != null) {
        if (disableGroovyOverride == null) {
          disableGroovyOverride = disableGroovyRealtimeTableOverride;
        } else {
          // Disable Groovy if either offline or realtime table config disables Groovy
          disableGroovyOverride |= disableGroovyRealtimeTableOverride;
        }
      }
      Boolean useApproximateFunctionRealtimeTableOverride = realtimeTableQueryConfig.getUseApproximateFunction();
      if (useApproximateFunctionRealtimeTableOverride != null) {
        if (useApproximateFunctionOverride == null) {
          useApproximateFunctionOverride = useApproximateFunctionRealtimeTableOverride;
        } else {
          // Use approximate function if both offline and realtime table config uses approximate function
          useApproximateFunctionOverride &= useApproximateFunctionRealtimeTableOverride;
        }
      }
    }

    boolean disableGroovy = disableGroovyOverride != null ? disableGroovyOverride : _disableGroovy;
    // Precedence: query option > table config > cluster config > broker conf. One snapshot, so that the flag and the
    // parameters this query uses come from the same version of the config.
    Boolean queryOptionOverride =
        queryOptions != null ? QueryOptionsUtils.isUseApproximateFunction(queryOptions) : null;
    ApproximateFunctionOverrideProvider.Settings approximateFunctionSettings =
        _approximateFunctionOverrideProvider.getSettings();
    boolean useApproximateFunction =
        approximateFunctionSettings.isEnabled(queryOptionOverride, useApproximateFunctionOverride);
    return new HandlerContext(disableGroovy, useApproximateFunction,
        approximateFunctionSettings.useXXH128ForDistinctCount(queryOptions, useApproximateFunctionOverride),
        approximateFunctionSettings._distinctCountParams, approximateFunctionSettings._percentileParams);
  }

  private static class HandlerContext {
    final boolean _disableGroovy;
    final boolean _useApproximateFunction;
    final boolean _useXXH128ForDistinctCount;
    /// Parameters for the rewritten calls, empty when the aggregation function defaults apply.
    final String _distinctCountParams;
    final String _percentileParams;

    HandlerContext(boolean disableGroovy, boolean useApproximateFunction, boolean useXXH128ForDistinctCount,
        String distinctCountParams, String percentileParams) {
      _disableGroovy = disableGroovy;
      _useApproximateFunction = useApproximateFunction;
      _useXXH128ForDistinctCount = useXXH128ForDistinctCount;
      _distinctCountParams = distinctCountParams;
      _percentileParams = percentileParams;
    }
  }

  /// Whether the server listener accepts Groovy transforms when broker and table policy allow them.
  protected boolean isGroovySupportedByTransport() {
    return true;
  }

  private enum GroovyPolicy {
    ALLOWED(null),
    DISABLED("Groovy transform functions are disabled for queries"),
    DISABLED_FOR_GRPC("Groovy transform functions are disabled for gRPC server queries");

    @Nullable
    final String _disabledReason;

    GroovyPolicy(@Nullable String disabledReason) {
      _disabledReason = disabledReason;
    }

    static GroovyPolicy fromDisableFlag(boolean disableGroovy) {
      return disableGroovy ? DISABLED : ALLOWED;
    }
  }

  /// Verifies that no Groovy is present in the PinotQuery when disabled.
  @VisibleForTesting
  static void validateGroovyScript(PinotQuery pinotQuery, boolean disableGroovy) {
    validateGroovyScript(pinotQuery, GroovyPolicy.fromDisableFlag(disableGroovy), new PartitionedSubqueries());
  }

  /// Rejects Groovy that a table rewrite, such as an expression override, added to the server requests.
  private static void rejectDisabledGroovy(BrokerRequest[] requests, GroovyPolicy policy,
      PartitionedSubqueries subqueries) {
    if (policy == GroovyPolicy.ALLOWED) {
      return;
    }
    for (BrokerRequest request : requests) {
      if (request != null) {
        validateGroovyScript(request.getPinotQuery(), policy, subqueries);
      }
    }
  }

  private static void validateGroovyScript(PinotQuery pinotQuery, GroovyPolicy policy,
      PartitionedSubqueries subqueries) {
    List<Expression> selectList = pinotQuery.getSelectList();
    for (Expression expression : selectList) {
      validateGroovyScript(expression, policy, subqueries);
    }
    List<Expression> orderByList = pinotQuery.getOrderByList();
    if (orderByList != null) {
      for (Expression expression : orderByList) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        validateGroovyScript(expression.getFunctionCall().getOperands().get(0), policy, subqueries);
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      validateGroovyScript(havingExpression, policy, subqueries);
    }
    Expression filterExpression = pinotQuery.getFilterExpression();
    if (filterExpression != null) {
      validateGroovyScript(filterExpression, policy, subqueries);
    }
    List<Expression> groupByList = pinotQuery.getGroupByList();
    if (groupByList != null) {
      for (Expression expression : groupByList) {
        validateGroovyScript(expression, policy, subqueries);
      }
    }
    DataSource dataSource = pinotQuery.getDataSource();
    if (dataSource != null && dataSource.isSetSubquery()) {
      validateGroovyScript(dataSource.getSubquery(), policy, subqueries);
    }
  }

  private static void validateGroovyScript(Expression expression, GroovyPolicy policy,
      PartitionedSubqueries subqueries) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    if (RequestUtils.isGroovyFunction(function.getOperator())) {
      if (policy._disabledReason != null) {
        throw new BadQueryRequestException(policy._disabledReason);
      }
      groovySecureAnalysis(function);
    } else if (RequestUtils.classifyCrossTableFunction(function.getOperator())
        == CrossTableFunction.IN_PARTITIONED_SUBQUERY) {
      validateGroovyScript(subqueries.compile(function.getOperands()), policy, subqueries);
    }
    for (Expression operandExpression : function.getOperands()) {
      validateGroovyScript(operandExpression, policy, subqueries);
    }
  }

  /// Rejects Groovy in aggregation text filters when only one side of a hybrid query could run: only one side allows
  /// it, or different expression overrides leave it on only one side. The servers of the other side would refuse the
  /// query, and the response would be partial. The servers apply the setting in all other cases.
  private static void validateHybridGroovyTextFilters(BrokerRequest offlineBrokerRequest,
      @Nullable QueryConfig offlineQueryConfig, BrokerRequest realtimeBrokerRequest,
      @Nullable QueryConfig realtimeQueryConfig, boolean sameExpressionOverrides) {
    boolean offlineAllowsGroovy = allowsGroovyInTextFilters(offlineQueryConfig);
    boolean realtimeAllowsGroovy = allowsGroovyInTextFilters(realtimeQueryConfig);
    if (offlineAllowsGroovy == realtimeAllowsGroovy && sameExpressionOverrides) {
      return;
    }
    if (!offlineAllowsGroovy) {
      rejectGroovyInTextFilters(offlineBrokerRequest);
    }
    if (!realtimeAllowsGroovy) {
      rejectGroovyInTextFilters(realtimeBrokerRequest);
    }
  }

  /// Rejects a materialized view split when a table in it does not allow the Groovy in its text filters, because the
  /// response would be partial. The query then runs on the base table alone.
  private void validateSplitGroovyTextFilters(BrokerRequest... brokerRequests) {
    for (BrokerRequest brokerRequest : brokerRequests) {
      if (brokerRequest != null) {
        String tableNameWithType = brokerRequest.getPinotQuery().getDataSource().getTableName();
        TableConfig tableConfig = _tableCache.getTableConfig(tableNameWithType);
        if (tableConfig == null || !allowsGroovyInTextFilters(tableConfig.getQueryConfig())) {
          rejectGroovyInTextFilters(brokerRequest);
        }
      }
    }
  }

  private static void rejectGroovyInTextFilters(BrokerRequest brokerRequest) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(brokerRequest.getPinotQuery());
    if (AggregationFunctionUtils.hasGroovyInTextFilters(queryContext.getAggregationFunctions())) {
      throw new BadQueryRequestException(
          "Groovy is not allowed in the text filters of aggregations on table: " + queryContext.getTableName()
              + " because its query config does not set 'disableGroovy' to false");
    }
  }

  private static boolean allowsGroovyInTextFilters(@Nullable QueryConfig queryConfig) {
    return queryConfig != null && Boolean.FALSE.equals(queryConfig.getDisableGroovy());
  }

  private static void groovySecureAnalysis(Function function) {
    List<Expression> operands = function.getOperands();
    if (operands == null || operands.size() < 2) {
      throw new BadQueryRequestException("Groovy transform function must have at least 2 argument");
    }
    Literal script = operands.get(1).getLiteral();
    if (script == null || !script.isSetStringValue()) {
      throw new BadQueryRequestException("Second argument of GROOVY must be a string literal");
    }
    try {
      GroovyFunctionEvaluator.parseGroovyScriptForQuery(String.format("groovy({%s})", script.getStringValue()));
    } catch (IllegalStateException e) {
      // The evaluator includes the script in its format error.
      throw new BadQueryRequestException("Invalid Groovy script format");
    }
  }

  /// Rewrites potential expensive functions to their approximation counterparts.
  /// - DISTINCT_COUNT -> DISTINCT_COUNT_SMART_HLL
  /// - PERCENTILE -> PERCENTILE_SMART_TDIGEST
  ///
  /// The rewritten functions stay exact until an accumulator crosses their conversion threshold, which the
  /// parameters carry. An empty parameter string appends nothing, so the aggregation function defaults apply.
  ///
  /// @return true if at least one function was rewritten
  @VisibleForTesting
  static boolean handleApproximateFunctionOverride(PinotQuery pinotQuery, String distinctCountParams,
      String percentileParams) {
    boolean applied = false;
    for (Expression expression : pinotQuery.getSelectList()) {
      applied |= handleApproximateFunctionOverride(expression, distinctCountParams, percentileParams);
    }
    List<Expression> orderByExpressions = pinotQuery.getOrderByList();
    if (orderByExpressions != null) {
      for (Expression expression : orderByExpressions) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        applied |= handleApproximateFunctionOverride(expression.getFunctionCall().getOperands().get(0),
            distinctCountParams, percentileParams);
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      applied |= handleApproximateFunctionOverride(havingExpression, distinctCountParams, percentileParams);
    }
    return applied;
  }

  private static boolean handleApproximateFunctionOverride(Expression expression, String distinctCountParams,
      String percentileParams) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return false;
    }
    String functionName = function.getOperator();
    if (functionName.equals("distinctcount") || functionName.equals("distinctcountmv")) {
      function.setOperator("distinctcountsmarthll");
      appendParams(function, distinctCountParams, 1);
      return true;
    } else if (functionName.startsWith("percentile")) {
      String suffix = functionName.substring(10);
      if (suffix.isEmpty() || suffix.equals("mv")) {
        function.setOperator("percentilesmarttdigest");
      } else if (suffix.matches("\\d+(mv)?")) {
        // The percentile is in the function name, so it becomes an explicit argument.
        String digits = suffix.endsWith("mv") ? suffix.substring(0, suffix.length() - 2) : suffix;
        int percentile;
        try {
          percentile = Integer.parseInt(digits);
        } catch (Exception e) {
          throw new BadQueryRequestException("Illegal function name: " + functionName);
        }
        function.setOperator("percentilesmarttdigest");
        function.addToOperands(RequestUtils.getLiteralExpression(percentile));
      } else {
        // An already approximate variant, e.g. PERCENTILE_TDIGEST. Nothing to rewrite.
        return false;
      }
      appendParams(function, percentileParams, 2);
      return true;
    } else {
      boolean applied = false;
      for (Expression operand : function.getOperands()) {
        applied |= handleApproximateFunctionOverride(operand, distinctCountParams, percentileParams);
      }
      return applied;
    }
  }

  /// Rewrites remaining ordinary distinct counts only for single-valued schema-bound STRING and BYTES columns.
  /// The SSE AST does not carry resolved return types for arbitrary transform expressions.
  @VisibleForTesting
  static void handleXXH128DistinctCountOverride(PinotQuery brokerQuery, PinotQuery query, Schema schema,
      @Nullable Map<Expression, Expression> offlineOverrides, @Nullable Map<Expression, Expression> realtimeOverrides) {
    // GAPFILL matches the original inner expressions before alias restoration. EXPR_MIN/MAX remove their hidden
    // parent column before aliases are applied, so a synthetic alias cannot preserve the result header either.
    if (brokerQuery != query || findFunction(query.getSelectList(), CHILD_EXPR_MIN_MAX_FUNCTIONS) != null) {
      return;
    }
    // Both halves of a hybrid query must receive the same aggregate before their table-specific overrides run.
    Set<Expression> overriddenExpressions = new HashSet<>();
    if (offlineOverrides != null) {
      overriddenExpressions.addAll(offlineOverrides.keySet());
    }
    if (realtimeOverrides != null) {
      overriddenExpressions.addAll(realtimeOverrides.keySet());
    }
    query.getSelectList().replaceAll(expression -> {
      Expression rewritten = rewriteXXH128DistinctCount(expression, schema, overriddenExpressions);
      if (rewritten == expression || expression.getFunctionCall().getOperator().equals("as")) {
        return rewritten;
      }
      // The implicit result column name must still describe the expression the user selected.
      FunctionContext original = RequestContextUtils.getFunction(expression.getFunctionCall());
      String name;
      if (original.getFunctionName().equals("filter")) {
        name = AggregationFunctionUtils.getResultColumnName(
            AggregationFunctionFactory.getAggregationFunction(original.getArguments().get(0).getFunction(), false),
            RequestContextUtils.getFilter(original.getArguments().get(1)));
      } else {
        name = original.toString();
      }
      Expression alias = RequestUtils.getIdentifierExpression(name);
      Expression select = RequestUtils.getFunctionExpression("as", rewritten, alias);
      return overriddenExpressions.contains(alias) || overriddenExpressions.contains(select) ? expression : select;
    });
    if (query.isSetOrderByList()) {
      query.getOrderByList()
          .replaceAll(expression -> rewriteXXH128DistinctCount(expression, schema, overriddenExpressions));
    }
    if (query.isSetHavingExpression()) {
      query.setHavingExpression(rewriteXXH128DistinctCount(query.getHavingExpression(), schema, overriddenExpressions));
    }
  }

  private static Expression rewriteXXH128DistinctCount(Expression expression, Schema schema,
      Set<Expression> overriddenExpressions) {
    Function function = expression.getFunctionCall();
    if (function == null || overriddenExpressions.contains(expression)) {
      return expression;
    }
    List<Expression> operands = function.getOperands();
    if (function.getOperator().equals("distinctcount") && function.getOperandsSize() == 1) {
      Expression column = operands.get(0);
      if (!column.isSetIdentifier() || overriddenExpressions.contains(column)) {
        return expression;
      }
      FieldSpec field = schema.getFieldSpecFor(column.getIdentifier().getName());
      if (field == null || !field.isSingleValueField()) {
        return expression;
      }
      Expression bytes = switch (field.getDataType()) {
        case STRING -> RequestUtils.getFunctionExpression("toutf8", column);
        case BYTES -> column;
        default -> null;
      };
      if (bytes == null || overriddenExpressions.contains(bytes)) {
        return expression;
      }
      Expression hash = RequestUtils.getFunctionExpression("xxh3128", bytes);
      Expression aggregate = RequestUtils.getFunctionExpression("distinctcount", hash);
      // A previously inapplicable table override could match any node introduced by the rewrite.
      return overriddenExpressions.contains(hash) || overriddenExpressions.contains(aggregate) ? expression : aggregate;
    }
    // The parser can share nodes between SELECT, HAVING and ORDER BY. Copy only the paths that change.
    List<Expression> updated = null;
    for (int i = 0; i < function.getOperandsSize(); i++) {
      Expression operand = operands.get(i);
      Expression rewritten = rewriteXXH128DistinctCount(operand, schema, overriddenExpressions);
      if (rewritten != operand) {
        if (updated == null) {
          updated = new ArrayList<>(operands);
        }
        updated.set(i, rewritten);
      }
    }
    if (updated == null) {
      return expression;
    }
    Expression rewritten = RequestUtils.getFunctionExpression(function.getOperator(), updated);
    return overriddenExpressions.contains(rewritten) ? expression : rewritten;
  }

  /// Appends the parameters as the trailing argument of a rewritten call, unless the call has an unexpected arity,
  /// in which case the function defaults apply rather than a call the server cannot construct.
  private static void appendParams(Function function, String params, int expectedNumOperands) {
    if (!params.isEmpty() && function.getOperandsSize() == expectedNumOperands) {
      function.addToOperands(RequestUtils.getLiteralExpression(params));
    }
  }

  private static void handleExpressionOverride(PinotQuery pinotQuery,
      @Nullable Map<Expression, Expression> expressionOverrideMap) {
    if (expressionOverrideMap == null) {
      return;
    }
    pinotQuery.getSelectList().replaceAll(o -> handleExpressionOverride(o, expressionOverrideMap));
    Expression filterExpression = pinotQuery.getFilterExpression();
    if (filterExpression != null) {
      pinotQuery.setFilterExpression(handleExpressionOverride(filterExpression, expressionOverrideMap));
    }
    List<Expression> groupByList = pinotQuery.getGroupByList();
    if (groupByList != null) {
      groupByList.replaceAll(o -> handleExpressionOverride(o, expressionOverrideMap));
    }
    List<Expression> orderByList = pinotQuery.getOrderByList();
    if (orderByList != null) {
      for (Expression expression : orderByList) {
        // NOTE: Order-by is always a Function with the ordering of the Expression
        expression.getFunctionCall().getOperands().replaceAll(o -> handleExpressionOverride(o, expressionOverrideMap));
      }
    }
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      pinotQuery.setHavingExpression(handleExpressionOverride(havingExpression, expressionOverrideMap));
    }
  }

  private static Expression handleExpressionOverride(Expression expression,
      Map<Expression, Expression> expressionOverrideMap) {
    return QueryOptimizer.applyExpressionOverride(expression, expressionOverrideMap);
  }

  /// Returns `true` if the given query only contains literals, `false` otherwise.
  @VisibleForTesting
  static boolean isLiteralOnlyQuery(PinotQuery pinotQuery) {
    for (Expression expression : pinotQuery.getSelectList()) {
      if (!CalciteSqlParser.isLiteralOnlyExpression(expression)) {
        return false;
      }
    }
    return true;
  }

  /// Processes the literal only query.
  private BrokerResponseNative processLiteralOnlyQuery(long requestId, PinotQuery pinotQuery,
      RequestContext requestContext) {
    BrokerResponseNative brokerResponse = new BrokerResponseNative();
    List<Expression> selectList = pinotQuery.getSelectList();
    int numColumns = selectList.size();
    String[] columnNames = new String[numColumns];
    ColumnDataType[] columnTypes = new ColumnDataType[numColumns];
    Object[] values = new Object[numColumns];
    for (int i = 0; i < numColumns; i++) {
      computeResultsForExpression(selectList.get(i), columnNames, columnTypes, values, i);
      values[i] = columnTypes[i].format(values[i]);
    }
    DataSchema dataSchema = new DataSchema(columnNames, columnTypes);
    List<Object[]> rows = new ArrayList<>(1);
    rows.add(values);
    ResultTable resultTable = new ResultTable(dataSchema, rows);
    brokerResponse.setResultTable(resultTable);
    brokerResponse.setTimeUsedMs(System.currentTimeMillis() - requestContext.getRequestArrivalTimeMillis());
    augmentStatistics(requestContext, brokerResponse);
    if (!pinotQuery.isExplain() && QueryOptionsUtils.shouldDropResults(pinotQuery.getQueryOptions())) {
      brokerResponse.setResultTable(null);
    }
    return brokerResponse;
  }

  // TODO(xiangfu): Move Literal function computation here from Calcite Parser.
  private void computeResultsForExpression(Expression expression, String[] columnNames, ColumnDataType[] columnTypes,
      Object[] values, int index) {
    ExpressionType type = expression.getType();
    if (type == ExpressionType.LITERAL) {
      computeResultsForLiteral(expression.getLiteral(), columnNames, columnTypes, values, index);
    } else if (type == ExpressionType.FUNCTION) {
      Function function = expression.getFunctionCall();
      String operator = function.getOperator();
      if (operator.equals("as")) {
        List<Expression> operands = function.getOperands();
        computeResultsForExpression(operands.get(0), columnNames, columnTypes, values, index);
        columnNames[index] = operands.get(1).getIdentifier().getName();
      } else {
        throw new IllegalStateException("No able to compute results for function - " + operator);
      }
    }
  }

  private void computeResultsForLiteral(Literal literal, String[] columnNames, ColumnDataType[] columnTypes,
      Object[] values, int index) {
    columnNames[index] = RequestUtils.prettyPrint(literal);
    Pair<ColumnDataType, Object> typeAndValue = RequestUtils.getLiteralTypeAndValue(literal);
    columnTypes[index] = typeAndValue.getLeft();
    values[index] = typeAndValue.getRight();
  }

  /// Fixes the column names to the actual column names in the given query.
  @VisibleForTesting
  static void updateColumnNames(String rawTableName, PinotQuery pinotQuery, boolean isCaseInsensitive,
      Map<String, String> columnNameMap) {
    if (pinotQuery != null) {
      boolean hasStar = false;
      for (Expression expression : pinotQuery.getSelectList()) {
        fixColumnName(rawTableName, expression, columnNameMap, isCaseInsensitive);
        //check if the select expression is '*'
        if (!hasStar && expression.equals(STAR)) {
          hasStar = true;
        }
      }
      //if query has a '*' selection along with other columns
      if (hasStar) {
        expandStarExpressionsToActualColumns(pinotQuery, columnNameMap);
      }
      Expression filterExpression = pinotQuery.getFilterExpression();
      if (filterExpression != null) {
        // We don't support alias in filter expression, so we don't need to pass aliasMap
        fixColumnName(rawTableName, filterExpression, columnNameMap, isCaseInsensitive);
      }
      List<Expression> groupByList = pinotQuery.getGroupByList();
      if (groupByList != null) {
        for (Expression expression : groupByList) {
          fixColumnName(rawTableName, expression, columnNameMap, isCaseInsensitive);
        }
      }
      List<Expression> orderByList = pinotQuery.getOrderByList();
      if (orderByList != null) {
        for (Expression expression : orderByList) {
          // NOTE: Order-by is always a Function with the ordering of the Expression
          fixColumnName(rawTableName, expression.getFunctionCall().getOperands().get(0), columnNameMap,
              isCaseInsensitive);
        }
      }
      Expression havingExpression = pinotQuery.getHavingExpression();
      if (havingExpression != null) {
        fixColumnName(rawTableName, havingExpression, columnNameMap, isCaseInsensitive);
      }
    }
  }

  private static void expandStarExpressionsToActualColumns(PinotQuery pinotQuery, Map<String, String> columnNameMap) {
    List<Expression> originalSelections = pinotQuery.getSelectList();
    //expand '*'
    List<Expression> expandedSelections = new ArrayList<>();
    for (String tableCol : columnNameMap.values()) {
      Expression newSelection = RequestUtils.getIdentifierExpression(tableCol);
      //we exclude default virtual columns
      if (tableCol.charAt(0) != '$') {
        expandedSelections.add(newSelection);
      }
    }
    //sort naturally
    expandedSelections.sort(null);
    List<Expression> newSelections = new ArrayList<>();
    for (Expression originalSelection : originalSelections) {
      if (originalSelection.equals(STAR)) {
        newSelections.addAll(expandedSelections);
      } else {
        newSelections.add(originalSelection);
      }
    }
    pinotQuery.setSelectList(newSelections);
  }

  /// Returns why the query cannot run if one of its `lookup()` dimension tables has a schema that resolves aliases
  /// (see [org.apache.pinot.spi.data.ColumnNameMode]), or sets a mode this broker does not recognize, or `null`.
  /// `lookup()` names the dimension table columns in string literals, which servers read as physical column names
  /// (see `LookupTransformFunction`), so it would fail on a renamed column's alias, and read the other column when
  /// aliases swap two names.
  // TODO: support those tables by resolving the dimension table column names as well
  @Nullable
  private String getLookupTableResolvingQueryNamesError(Set<String> lookupTableNames) {
    for (String lookupTableName : lookupTableNames) {
      String rawLookupTableName = TableNameBuilder.extractRawTableName(lookupTableName);
      ColumnNameResolver resolver = _tableCache.getColumnNameResolver(rawLookupTableName);
      if (resolver == null) {
        continue;
      }
      if (resolver.getUnrecognizedColumnNameMode() != null) {
        return "Unrecognized column name mode: " + resolver.getUnrecognizedColumnNameMode() + " of dimension table: "
            + rawLookupTableName + ", which needs a newer broker";
      }
      if (resolver.getColumnNameMode().usesAliases()) {
        return "LOOKUP is not supported on dimension table: " + rawLookupTableName + " with column name mode: "
            + resolver.getColumnNameMode();
      }
    }
    return null;
  }

  /// Returns the dimension tables read by the `lookup()` calls in the query and its partitioned subqueries.
  ///
  /// `lookup()` names its dimension table with a string literal argument instead of the FROM clause, so the table is
  /// absent from the query's data source and has to be collected explicitly for the table-level access checks to see
  /// it. Resolve the name the same way as the server, including the physical OFFLINE suffix.
  @VisibleForTesting
  static Set<String> extractLookupTableNames(PinotQuery pinotQuery) {
    return extractLookupTableNames(pinotQuery, new PartitionedSubqueries());
  }

  private static Set<String> extractLookupTableNames(PinotQuery pinotQuery, PartitionedSubqueries subqueries) {
    Set<String> lookupTableNames = new HashSet<>();
    Deque<PinotQuery> pendingQueries = new ArrayDeque<>();
    pendingQueries.addLast(pinotQuery);
    while (!pendingQueries.isEmpty()) {
      PinotQuery query = pendingQueries.removeLast();
      collectLookupTableNames(query.getSelectList(), lookupTableNames, pendingQueries, subqueries);
      collectLookupTableNames(query.getFilterExpression(), lookupTableNames, pendingQueries, subqueries);
      collectLookupTableNames(query.getHavingExpression(), lookupTableNames, pendingQueries, subqueries);
      collectLookupTableNames(query.getGroupByList(), lookupTableNames, pendingQueries, subqueries);
      collectLookupTableNames(query.getOrderByList(), lookupTableNames, pendingQueries, subqueries);
      DataSource dataSource = query.getDataSource();
      if (dataSource != null && dataSource.isSetSubquery()) {
        pendingQueries.addLast(dataSource.getSubquery());
      }
    }
    return lookupTableNames;
  }

  private static void collectLookupTableNames(@Nullable List<Expression> expressions, Set<String> lookupTableNames,
      Deque<PinotQuery> pendingQueries, PartitionedSubqueries subqueries) {
    if (expressions != null) {
      for (Expression expression : expressions) {
        collectLookupTableNames(expression, lookupTableNames, pendingQueries, subqueries);
      }
    }
  }

  private static void collectLookupTableNames(@Nullable Expression expression, Set<String> lookupTableNames,
      Deque<PinotQuery> pendingQueries, PartitionedSubqueries subqueries) {
    if (expression == null || expression.getType() != ExpressionType.FUNCTION) {
      return;
    }
    Function functionCall = expression.getFunctionCall();
    List<Expression> operands = functionCall.getOperands();
    switch (RequestUtils.classifyCrossTableFunction(functionCall.getOperator())) {
      case LOOKUP -> {
        Literal tableName = operands.isEmpty() ? null : operands.get(0).getLiteral();
        if (tableName == null) {
          throw new BadQueryRequestException("LOOKUP requires a literal dimension table name");
        }
        String name = new LiteralContext(tableName).getStringValue();
        lookupTableNames.add(TableNameBuilder.OFFLINE.tableNameWithType(name));
      }
      case IN_PARTITIONED_SUBQUERY -> pendingQueries.addLast(subqueries.compile(operands));
      case IN_SUBQUERY -> {
        // The separately executed broker request authorizes its own tables.
      }
      case null -> {
        // Ordinary functions contribute dependencies from their operands.
      }
    }
    // Recurse regardless, so that a lookup() nested inside another lookup()'s join value is collected too
    collectLookupTableNames(operands, lookupTableNames, pendingQueries, subqueries);
  }

  /// Compiles each SQL string once per request. Dependency collection and expression validation only read the
  /// resulting query trees. Confined to the request thread.
  private static final class PartitionedSubqueries {
    @Nullable
    private Map<String, PinotQuery> _queries;

    PinotQuery compile(List<Expression> operands) {
      Literal sql = operands.size() == 2 ? operands.get(1).getLiteral() : null;
      if (sql == null || !sql.isSetStringValue()) {
        throw new BadQueryRequestException("IN_PARTITIONED_SUBQUERY requires a literal SQL subquery");
      }
      if (_queries == null) {
        _queries = new HashMap<>();
      }
      QueryThreadContext.checkTerminationAndSampleUsage("Partitioned subquery compilation");
      return _queries.computeIfAbsent(sql.getStringValue(),
          BaseSingleStageBrokerRequestHandler::compilePartitionedSubquery);
    }
  }

  private static PinotQuery compilePartitionedSubquery(String sql) {
    PinotQuery subquery;
    try {
      subquery = CalciteSqlParser.compileToPinotQuery(sql);
    } catch (RuntimeException e) {
      throw new BadQueryRequestException("Cannot compile partitioned subquery", e);
    }
    // Row-filter options can add predicates during conversion on the server, outside the compiled expression tree.
    RequestUtils.validateClientQueryOptions(subquery.getQueryOptions());
    return subquery;
  }

  /// Returns whether the query calls a cross-table function anywhere: in the select list, the filter, the having
  /// clause and the group-by and order-by expressions, calls nested in other calls included. See
  /// [RequestUtils#isCrossTableFunction(String)] for the functions.
  @VisibleForTesting
  static boolean hasCrossTableFunction(PinotQuery pinotQuery) {
    return RequestUtils.containsCrossTableFunctions(pinotQuery);
  }

  private static boolean hasCrossTableOverride(@Nullable Map<Expression, Expression> expressionOverrides) {
    return expressionOverrides != null
        && expressionOverrides.values().stream().anyMatch(RequestUtils::containsCrossTableFunction);
  }

  private BrokerResponseNative rejectMaterializedViewRefresh(@Nullable RequesterIdentity requesterIdentity,
      RequestContext requestContext, String message) {
    requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
    String claimedView = GrpcRequesterIdentity.getMaterializedViewRefreshTableName(requesterIdentity);
    TableConfig viewConfig = claimedView != null ? _tableCache.getTableConfig(claimedView) : null;
    // Only use a known view as a metric label. Request metadata may contain an arbitrary name.
    String view = viewConfig != null && viewConfig.isMaterializedView()
        ? TableNameBuilder.extractRawTableName(viewConfig.getTableName()) : null;
    String source = requestContext.getTableName();
    String metricTable = view != null ? view : source;
    if (metricTable != null) {
      _brokerMetrics.addMeteredTableValue(metricTable, BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
    } else {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1);
    }
    LOGGER.warn("Rejected materialized-view refresh for request {}, view {}, source {}, reason {}",
        requestContext.getRequestId(), view, source, message);
    return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, message);
  }

  /// Fixes the column names to the actual column names in the given expression.
  private static void fixColumnName(String rawTableName, Expression expression, Map<String, String> columnNameMap,
      boolean ignoreCase) {
    ExpressionType expressionType = expression.getType();
    if (expressionType == ExpressionType.IDENTIFIER) {
      Identifier identifier = expression.getIdentifier();
      identifier.setName(getActualColumnName(rawTableName, identifier.getName(), columnNameMap, ignoreCase));
    } else if (expressionType == ExpressionType.FUNCTION) {
      final Function functionCall = expression.getFunctionCall();
      switch (functionCall.getOperator()) {
        case "as":
          fixColumnName(rawTableName, functionCall.getOperands().get(0), columnNameMap, ignoreCase);
          break;
        case LOOKUP_FUNCTION:
          // LOOKUP function looks up another table's schema, skip the check for now.
          break;
        default:
          for (Expression operand : functionCall.getOperands()) {
            fixColumnName(rawTableName, operand, columnNameMap, ignoreCase);
          }
          break;
      }
    }
  }

  /// Returns the actual column name for the given column name for:
  /// - Case-insensitive cluster
  /// - Column name in the format of [`rawTableName`].\[column_name\]
  /// - Column name in the format of \[logical_table_name\].\[column_name\] while `rawTableName` is a translated name
  @VisibleForTesting
  static String getActualColumnName(String rawTableName, String columnName, @Nullable Map<String, String> columnNameMap,
      boolean ignoreCase) {
    if ("*".equals(columnName)) {
      return columnName;
    }
    String columnNameToCheck = trimTableName(rawTableName, columnName, ignoreCase);
    if (ignoreCase) {
      columnNameToCheck = columnNameToCheck.toLowerCase();
    }
    if (columnNameMap != null) {
      String actualColumnName = columnNameMap.get(columnNameToCheck);
      if (actualColumnName != null) {
        return actualColumnName;
      }
    }
    if (columnName.charAt(0) == '$') {
      return columnName;
    }
    throw new BadQueryRequestException("Unknown columnName '" + columnName + "' found in the query");
  }

  static String trimTableName(String rawTableName, String columnName, boolean ignoreCase) {
    int columnNameLength = columnName.length();
    int rawTableNameLength = rawTableName.length();
    if (columnNameLength > rawTableNameLength && columnName.charAt(rawTableNameLength) == '.'
        && columnName.regionMatches(ignoreCase, 0, rawTableName, 0, rawTableNameLength)) {
      return columnName.substring(rawTableNameLength + 1);
    }
    // Check if raw table name is translated name ([database_name].[logical_table_name]])
    String[] split = StringUtils.split(rawTableName, '.');
    if (split.length == 2) {
      String logicalTableName = split[1];
      int logicalTableNameLength = logicalTableName.length();
      if (columnNameLength > logicalTableNameLength && columnName.charAt(logicalTableNameLength) == '.'
          && columnName.regionMatches(ignoreCase, 0, logicalTableName, 0, logicalTableNameLength)) {
        return columnName.substring(logicalTableNameLength + 1);
      }
    }
    return columnName;
  }

  /// Sets the query timeout (remaining time in milliseconds) into the query options, and returns the remaining time in
  /// milliseconds.
  ///
  /// For the overall query timeout, use query-level timeout (in the query options) if exists, or use table-level
  /// timeout (in the table config) if exists, or use instance-level timeout (in the broker config).
  private long setQueryTimeout(String tableNameWithType, Long logicalTableQueryTimeout,
      Map<String, String> queryOptions, long timeSpentMs)
      throws TimeoutException {
    long queryTimeoutMs;
    Long queryLevelTimeoutMs = QueryOptionsUtils.getTimeoutMs(queryOptions);
    if (queryLevelTimeoutMs != null) {
      // Use query-level timeout if exists
      queryTimeoutMs = queryLevelTimeoutMs;
    } else {
      TableConfig tableConfig = _tableCache.getTableConfig(tableNameWithType);
      if (tableConfig != null
          && tableConfig.getQueryConfig() != null
          && tableConfig.getQueryConfig().getTimeoutMs() != null) {
        // Use table-level timeout if exists
        queryTimeoutMs = tableConfig.getQueryConfig().getTimeoutMs();
      } else if (logicalTableQueryTimeout != null) {
        queryTimeoutMs = logicalTableQueryTimeout;
      } else {
        // Use instance-level timeout
        queryTimeoutMs = _brokerTimeoutMs;
      }
    }

    long remainingTimeMs = queryTimeoutMs - timeSpentMs;
    if (remainingTimeMs <= 0) {
      String errorMessage =
          String.format("Query timed out (time spent: %dms, timeout: %dms) for table: %s before scattering the request",
              timeSpentMs, queryTimeoutMs, tableNameWithType);
      throw new TimeoutException(errorMessage);
    }
    queryOptions.put(QueryOptionKey.TIMEOUT_MS, Long.toString(remainingTimeMs));
    return remainingTimeMs;
  }

  /// Sets a query option indicating the maximum response size that can be sent from a server to the broker. This size
  /// is measured for the serialized response.
  ///
  /// The overriding order of priority is:
  /// 1. QueryOption  -> maxServerResponseSizeBytes
  /// 2. QueryOption  -> maxQueryResponseSizeBytes
  /// 3. TableConfig  -> maxServerResponseSizeBytes
  /// 4. TableConfig  -> maxQueryResponseSizeBytes
  /// 5. BrokerConfig -> maxServerResponseSizeBytes
  /// 6. BrokerConfig -> maxServerResponseSizeBytes
  private void setMaxServerResponseSizeBytes(int numServers, Map<String, String> queryOptions,
      @Nullable QueryConfig queryConfig) {
    // QueryOption
    if (QueryOptionsUtils.getMaxServerResponseSizeBytes(queryOptions) != null) {
      return;
    }
    Long maxQueryResponseSizeQueryOption = QueryOptionsUtils.getMaxQueryResponseSizeBytes(queryOptions);
    if (maxQueryResponseSizeQueryOption != null) {
      queryOptions.put(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES,
          Long.toString(maxQueryResponseSizeQueryOption / numServers));
      return;
    }

    // TableConfig
    if (queryConfig != null) {
      if (queryConfig.getMaxServerResponseSizeBytes() != null) {
        queryOptions.put(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES,
            Long.toString(queryConfig.getMaxServerResponseSizeBytes()));
        return;
      }
      if (queryConfig.getMaxQueryResponseSizeBytes() != null) {
        queryOptions.put(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES,
            Long.toString(queryConfig.getMaxQueryResponseSizeBytes() / numServers));
        return;
      }
    }

    // BrokerConfig
    String maxServerResponseSizeBrokerConfig = _config.getProperty(Broker.CONFIG_OF_MAX_SERVER_RESPONSE_SIZE_BYTES);
    if (maxServerResponseSizeBrokerConfig != null) {
      queryOptions.put(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES,
          Long.toString(DataSizeUtils.toBytes(maxServerResponseSizeBrokerConfig)));
      return;
    }

    String maxQueryResponseSizeBrokerConfig = _config.getProperty(Broker.CONFIG_OF_MAX_QUERY_RESPONSE_SIZE_BYTES);
    if (maxQueryResponseSizeBrokerConfig != null) {
      queryOptions.put(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES,
          Long.toString(DataSizeUtils.toBytes(maxQueryResponseSizeBrokerConfig) / numServers));
    }
  }

  /// Broker side validation on the query.
  ///
  /// Throw exception if query does not pass validation.
  ///
  /// Current validations are:
  ///
  /// - Value for 'LIMIT' <= configured value
  /// - Query options must be set to SQL mode
  /// - Check if numReplicaGroupsToQuery option provided is valid
  /// - EXPR_MIN/EXPR_MAX can be executed with the configured rewriters, see [#validateExprMinMax(PinotQuery)]
  @VisibleForTesting
  static void validateRequest(PinotQuery pinotQuery, int queryResponseLimit) {
    // Verify LIMIT
    int limit = pinotQuery.getLimit();
    if (limit > queryResponseLimit) {
      throw new IllegalStateException(
          "Value for 'LIMIT' (" + limit + ") exceeds maximum allowed value of " + queryResponseLimit);
    }
    QueryOptionsUtils.getNumReplicaGroupsToQuery(pinotQuery.getQueryOptions());
    validateExprMinMax(pinotQuery);
    if (pinotQuery.getDataSource().getSubquery() != null) {
      validateRequest(pinotQuery.getDataSource().getSubquery(), queryResponseLimit);
    }
  }

  /// Servers cannot execute EXPR_MIN/EXPR_MAX directly. The broker must rewrite them into parent and child
  /// aggregations with [ExprMinMaxRewriter], and merge the parent result back into the child columns with
  /// [ParentAggregationResultRewriter]. Neither rewriter is enabled by default.
  ///
  /// Without this check, a query that still has EXPR_MIN/EXPR_MAX fails on the servers, and a query without the
  /// result rewriter returns the placeholder values of the child aggregations instead of the expected values.
  @VisibleForTesting
  static void validateExprMinMax(PinotQuery pinotQuery) {
    String exprMinMax = findFunction(pinotQuery, EXPR_MIN_MAX_FUNCTIONS);
    if (exprMinMax != null) {
      String functionName = exprMinMax.equals(EXPR_MIN) ? "EXPR_MIN" : "EXPR_MAX";
      boolean queryRewriterEnabled =
          CalciteSqlParser.QUERY_REWRITERS.stream().anyMatch(ExprMinMaxRewriter.class::isInstance);
      if (!queryRewriterEnabled) {
        throw new BadQueryRequestException(
            functionName + " is not enabled on this broker. To enable it, add '" + ExprMinMaxRewriter.class.getName()
                + "' to '" + Broker.CONFIG_OF_BROKER_QUERY_REWRITER_CLASS_NAMES + "' and '"
                + ParentAggregationResultRewriter.class.getName() + "' to '"
                + Broker.CONFIG_OF_BROKER_RESULT_REWRITER_CLASS_NAMES + "'");
      }
      // The rewriter only handles the top-level expressions of the select list, so the function has an alias, is nested
      // in another expression, or is in another clause.
      throw new BadQueryRequestException(functionName + " is only supported as a top-level expression in the select "
          + "list, without an alias. It is not supported in other expressions or in the WHERE, GROUP BY, HAVING or "
          + "ORDER BY clauses");
    }
    if (findFunction(pinotQuery, CHILD_EXPR_MIN_MAX_FUNCTIONS) != null) {
      boolean resultRewriterEnabled = ResultRewriterFactory.getResultRewriter().stream()
          .anyMatch(ParentAggregationResultRewriter.class::isInstance);
      if (!resultRewriterEnabled) {
        throw new BadQueryRequestException(
            "EXPR_MIN and EXPR_MAX require the result rewriter '" + ParentAggregationResultRewriter.class.getName()
                + "'. To enable it, add it to '" + Broker.CONFIG_OF_BROKER_RESULT_REWRITER_CLASS_NAMES + "'");
      }
    }
  }

  /// Returns the first function of the given names in the select, filter, group-by, having or order-by expressions, or
  /// `null` if there is none.
  @Nullable
  private static String findFunction(PinotQuery pinotQuery, Set<String> functionNames) {
    String functionName = findFunction(pinotQuery.getSelectList(), functionNames);
    if (functionName == null) {
      functionName = findFunction(pinotQuery.getFilterExpression(), functionNames);
    }
    if (functionName == null) {
      functionName = findFunction(pinotQuery.getGroupByList(), functionNames);
    }
    if (functionName == null) {
      functionName = findFunction(pinotQuery.getHavingExpression(), functionNames);
    }
    if (functionName == null) {
      functionName = findFunction(pinotQuery.getOrderByList(), functionNames);
    }
    return functionName;
  }

  @Nullable
  private static String findFunction(@Nullable List<Expression> expressions, Set<String> functionNames) {
    if (expressions == null) {
      return null;
    }
    for (Expression expression : expressions) {
      String functionName = findFunction(expression, functionNames);
      if (functionName != null) {
        return functionName;
      }
    }
    return null;
  }

  @Nullable
  private static String findFunction(@Nullable Expression expression, Set<String> functionNames) {
    if (expression == null) {
      return null;
    }
    Function function = expression.getFunctionCall();
    if (function == null) {
      return null;
    }
    if (functionNames.contains(function.getOperator())) {
      return function.getOperator();
    }
    return findFunction(function.getOperands(), functionNames);
  }

  /// Broker-side helper invoked by the MV handler's split-dispatcher callback. Owns the generic
  /// Execute a SPLIT_REWRITE plan via the configured MV handler.  Returns a finalized
  /// `BrokerResponseNative` on success, or `null` to signal the caller should fall through to
  /// the non-split base-table path.  Execute-time MV failures (route gone mid-query, malformed
  /// time-format from a pre-V2 rolling-upgrade znode, NPE inside a strategy plan) must never
  /// surface as HTTP 500 — they bump `QUERY_REWRITE_EXCEPTIONS` and return null.
  /// `BROKER_RESOURCE_MISSING` (MV dropped mid-query) is demoted to WARN so the operator's
  /// error-log signal isn't drowned in routine MV churn.
  @Nullable
  private BrokerResponseNative tryExecuteMaterializedViewSplit(long requestId, String query,
      SqlNodeAndOptions sqlNodeAndOptions, @Nullable RequesterIdentity requesterIdentity,
      RequestContext requestContext, BrokerRequest brokerRequest, PinotQuery serverPinotQuery, Schema schema,
      MaterializedViewContext materializedViewContext, TableRouteInfo routeInfo, long remainingTimeMs,
      List<QueryProcessingException> errorMsgs, int numPrunedSegmentsTotal, String database,
      String tableName, String userRawTableName, boolean rlsFiltersApplied, ServerStats serverStats,
      RoutingManager selectedRoutingManager, TableRouteProvider routeProvider, boolean queryWasLogged,
      Consumer<BrokerRequest[]> validateRewrittenRequests) {
    String clientRequestId = extractClientRequestId(sqlNodeAndOptions);
    MaterializedViewSplitDispatcher dispatcher =
        (originalReq, baseQ, baseRoute, baseSch, viewQ, viewTable, viewSch, timeoutMs) ->
            dispatchMaterializedViewSplit(requestId, originalReq, baseQ, baseRoute, baseSch, viewQ, viewTable,
                viewSch, timeoutMs, serverStats, requestContext, selectedRoutingManager, routeProvider,
                clientRequestId, query, validateRewrittenRequests);
    MaterializedViewSplitExecutionContext splitCtx = MaterializedViewSplitExecutionContext.builder()
        .originalBrokerRequest(brokerRequest)
        .baseServerPinotQuery(serverPinotQuery)
        .baseSchema(schema)
        .materializedViewContext(materializedViewContext)
        .baseRouteInfo(routeInfo)
        .remainingTimeMs(remainingTimeMs)
        .dispatcher(dispatcher)
        .build();
    BrokerResponseNative viewSplitResponse;
    try {
      viewSplitResponse = _materializedViewHandler.executeSplit(splitCtx);
    } catch (QueryException qe) {
      LOGGER.warn("Materialized view split execution skipped for request {} on table {}: {}; "
          + "falling back to base-table query path", requestId, userRawTableName, qe.getMessage());
      _brokerMetrics.addMeteredTableValue(userRawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
      return null;
    } catch (Exception e) {
      LOGGER.error("Materialized view split execution failed for request {} on table {}; "
          + "falling back to base-table query path", requestId, userRawTableName, e);
      _brokerMetrics.addMeteredTableValue(userRawTableName, BrokerMeter.QUERY_REWRITE_EXCEPTIONS, 1);
      return null;
    }
    viewSplitResponse.setTablesQueried(Set.of(userRawTableName));
    _materializedViewHandler.annotateResponse(viewSplitResponse, materializedViewContext);
    for (QueryProcessingException errorMsg : errorMsgs) {
      viewSplitResponse.addException(errorMsg);
    }
    viewSplitResponse.setNumSegmentsPrunedByBroker(numPrunedSegmentsTotal);
    fillEmptyResponseSchema(brokerRequest.getPinotQuery(), viewSplitResponse, schema, database, query);
    long totalTimeMs = System.currentTimeMillis() - requestContext.getRequestArrivalTimeMillis();
    viewSplitResponse.setTimeUsedMs(totalTimeMs);
    augmentStatistics(requestContext, viewSplitResponse);
    viewSplitResponse.setRLSFiltersApplied(rlsFiltersApplied);
    String workloadName = QueryOptionsUtils.getWorkloadName(sqlNodeAndOptions.getOptions());
    // Record per-server stats on the SSE BrokerResponse so downstream consumers can read it.
    viewSplitResponse.setServerStats(serverStats.getServerStats());
    _queryLogger.logQueryCompleted(
        new QueryLogger.QueryLogParams(requestContext, tableName, viewSplitResponse,
            QueryLogger.QueryLogParams.QueryEngine.SINGLE_STAGE, requesterIdentity, serverStats, workloadName),
        queryWasLogged);
    if (rlsFiltersApplied) {
      RlsResponseUtils.hideTableLayoutStats(viewSplitResponse);
    }
    return viewSplitResponse;
  }

  /// route-build + scatter-gather + reduce work (hybrid offline/realtime split, always-false-filter
  /// pruning, MV-side route, deep-copy of the reduce request to strip `SERVER_RETURN_FINAL_RESULT`).
  /// MV-specific concerns (time-boundary computation and per-branch filter attachment) live in the
  /// MV handler implementation, not here.
  private BrokerResponseNative dispatchMaterializedViewSplit(long requestId,
      BrokerRequest originalBrokerRequest, PinotQuery baseQueryWithTimeFilter, TableRouteInfo baseRouteInfo,
      Schema baseSchema, PinotQuery viewQueryWithTimeFilter, String viewTableNameWithType, Schema viewSchema,
      long timeoutMs, ServerStats serverStats, RequestContext requestContext, RoutingManager routingManager,
      TableRouteProvider routeProvider, @Nullable String clientRequestId, String query,
      Consumer<BrokerRequest[]> validateRewrittenRequests) throws Exception {
    /// 1. Optimize and route the base-table side (handles hybrid offline/realtime split).
    _queryOptimizer.optimize(baseQueryWithTimeFilter, baseSchema);
    BrokerRequest baseBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(baseQueryWithTimeFilter);
    ImplicitHybridTableRouteInfo hybridBaseRoute =
        prepareBaseTableHybridRoute(baseBrokerRequest, baseRouteInfo, baseSchema);

    BrokerRequest baseOfflineBrokerRequest = hybridBaseRoute.getOfflineBrokerRequest();
    BrokerRequest baseRealtimeBrokerRequest = hybridBaseRoute.getRealtimeBrokerRequest();
    if (baseOfflineBrokerRequest != null && isFilterAlwaysFalse(baseOfflineBrokerRequest.getPinotQuery())) {
      baseOfflineBrokerRequest = null;
    }
    if (baseRealtimeBrokerRequest != null && isFilterAlwaysFalse(baseRealtimeBrokerRequest.getPinotQuery())) {
      baseRealtimeBrokerRequest = null;
    }
    hybridBaseRoute.setOfflineBrokerRequest(baseOfflineBrokerRequest);
    hybridBaseRoute.setRealtimeBrokerRequest(baseRealtimeBrokerRequest);
    routeProvider.calculateRoutes(hybridBaseRoute, routingManager, baseOfflineBrokerRequest, baseRealtimeBrokerRequest,
        requestId);

    /// 2. Optimize and route the MV-table side (always offline).
    /// Apply MV-table expression overrides and `$ts$DAY` timestamp-index hints before
    /// optimization, mirroring the non-split path.  Without this, overrides configured on the
    /// MV table would be silently dropped on the SPLIT path.
    handleExpressionOverride(viewQueryWithTimeFilter, _tableCache.getExpressionOverrideMap(viewTableNameWithType));
    handleTimestampIndexOverride(viewQueryWithTimeFilter, _tableCache.getTableConfig(viewTableNameWithType));
    _queryOptimizer.optimize(viewQueryWithTimeFilter, viewSchema);
    BrokerRequest viewBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(viewQueryWithTimeFilter);
    validateRewrittenRequests.accept(
        new BrokerRequest[]{baseOfflineBrokerRequest, baseRealtimeBrokerRequest, viewBrokerRequest});
    validateSplitGroovyTextFilters(baseOfflineBrokerRequest, baseRealtimeBrokerRequest, viewBrokerRequest);
    TableRouteInfo viewRouteInfo = routeProvider.getTableRouteInfo(viewTableNameWithType, _tableCache, routingManager);
    /// The MV table can disappear between compile (broker MV cache) and execute (route lookup)
    /// — operator dropped it, controller mid-state-transition, etc.  Treat missing-route the
    /// same way the base path does (`BROKER_RESOURCE_MISSING` with a graceful message); the
    /// caller's try/catch wrapper then falls back to the base table.
    if (!viewRouteInfo.isExists()) {
      throw new QueryException(QueryErrorCode.BROKER_RESOURCE_MISSING,
          "Materialized view " + viewTableNameWithType
              + " is no longer routable (table may have been dropped after rewrite compile)");
    }
    /// `MaterializedViewTaskScheduler.generateTasks` only generates for OFFLINE tables, so the
    /// MV route MUST be OFFLINE-only.  Fail loud rather than silently misroute against a
    /// HYBRID/REALTIME table that operators may have created by mistake.
    if (!viewRouteInfo.isOffline()) {
      /// Throw a typed `QueryException` (caught at WARN by `tryExecuteMaterializedViewSplit`)
      /// rather than `IllegalStateException` (which would log at ERROR with stack), since a
      /// HYBRID/REALTIME MV route is an operator misconfiguration the broker can recover from
      /// by falling back to the base-table path — same recovery model as the missing-route
      /// case above.
      throw new QueryException(QueryErrorCode.BROKER_RESOURCE_MISSING,
          "MV split routing requires an OFFLINE materialized-view table, got route type for "
              + viewTableNameWithType + ": hybrid=" + viewRouteInfo.isHybrid()
              + ", offline=" + viewRouteInfo.isOffline());
    }
    routeProvider.calculateRoutes(viewRouteInfo, routingManager, viewBrokerRequest, null, requestId);

    /// 3. Build the reduce-time broker request (strip `SERVER_RETURN_FINAL_RESULT`).
    ///
    /// The `originalBrokerRequest` may carry `SERVER_RETURN_FINAL_RESULT=true` set by the outer
    /// `doHandleRequest` flow (when `numServers == 1`).  Since
    /// `processMaterializedViewSplitBrokerRequest` passes this request to `BrokerReduceService`
    /// as the `serverBrokerRequest`, the reducer would build a `QueryContext` with
    /// `isServerReturnFinalResult() == true` and attempt to cast intermediate objects (e.g.
    /// `HyperLogLog`) to `Comparable`, causing a `ClassCastException`.  Deep-copy so the
    /// mutation does not leak back to callers that hold the original reference.
    BrokerRequest reduceBrokerRequest = originalBrokerRequest.deepCopy();
    Map<String, String> reduceQueryOptions = reduceBrokerRequest.getPinotQuery().getQueryOptions();
    if (reduceQueryOptions != null) {
      reduceQueryOptions.remove(QueryOptionKey.SERVER_RETURN_FINAL_RESULT);
      reduceQueryOptions.remove(QueryOptionKey.SERVER_RETURN_FINAL_RESULT_KEY_UNPARTITIONED);
    }

    long materializedViewRequestId = _requestIdGenerator.get();
    if (isQueryCancellationEnabled()) {
      /// Track the union of base + MV server sets against the user's `requestId`.  Cancel will
      /// be sent under the user's global query id; the MV-side servers may already have
      /// finished by the time cancel fires, but they would not be reached by global-id cancel
      /// anyway (they ran under `materializedViewRequestId`).  Improving per-sub-request cancel
      /// is out of scope for this PR — see the TODO in `handleCancel` for the eventual fix.
      Set<ServerInstance> offlineUnion =
          unionServers(hybridBaseRoute.getOfflineExecutionServers(), viewRouteInfo.getOfflineExecutionServers());
      Set<ServerInstance> realtimeUnion =
          unionServers(hybridBaseRoute.getRealtimeExecutionServers(), viewRouteInfo.getRealtimeExecutionServers());
      onQueryStart(requestId, clientRequestId, query, new QueryServers(query, offlineUnion, realtimeUnion));
      try {
        return processMaterializedViewSplitBrokerRequest(requestId, materializedViewRequestId, reduceBrokerRequest,
            hybridBaseRoute, viewRouteInfo, timeoutMs, serverStats, requestContext);
      } finally {
        onQueryFinish(requestId);
        LOGGER.debug("Remove track of running MV split query: {}", requestId);
      }
    }

    return processMaterializedViewSplitBrokerRequest(requestId, materializedViewRequestId, reduceBrokerRequest,
        hybridBaseRoute, viewRouteInfo, timeoutMs, serverStats, requestContext);
  }

  @Nullable
  private static Set<ServerInstance> unionServers(@Nullable Set<ServerInstance> a, @Nullable Set<ServerInstance> b) {
    if (a == null) {
      return b;
    }
    if (b == null) {
      return a;
    }
    Set<ServerInstance> union = new HashSet<>(a.size() + b.size());
    union.addAll(a);
    union.addAll(b);
    return union;
  }

  /// Prepares the offline/realtime broker requests for the base table route based on
  /// whether the base table is hybrid, offline-only, or realtime-only.
  /// This mirrors the logic in the main doHandleRequest flow but operates on a pre-existing
  /// routeInfo for the base table.  Per-branch `handleExpressionOverride` /
  /// `handleTimestampIndexOverride` are applied so the SPLIT base-table branches receive the
  /// same expression-override and `$ts$DAY` timestamp-index hints as the non-split path —
  /// without these, table-level overrides configured on the base table would be silently
  /// dropped on the SPLIT path, producing divergent results vs. the base fallback path.
  private ImplicitHybridTableRouteInfo prepareBaseTableHybridRoute(BrokerRequest baseBrokerRequest,
      TableRouteInfo baseRouteInfo, Schema schema) {
    Preconditions.checkState(baseRouteInfo instanceof ImplicitHybridTableRouteInfo,
        "MV split execution requires ImplicitHybridTableRouteInfo but got: %s",
        baseRouteInfo.getClass().getSimpleName());
    ImplicitHybridTableRouteInfo hybridRoute = (ImplicitHybridTableRouteInfo) baseRouteInfo;

    String offlineTableName = baseRouteInfo.getOfflineTableName();
    String realtimeTableName = baseRouteInfo.getRealtimeTableName();
    TableConfig offlineTableConfig = baseRouteInfo.getOfflineTableConfig();
    TableConfig realtimeTableConfig = baseRouteInfo.getRealtimeTableConfig();
    TimeBoundaryInfo timeBoundaryInfo = baseRouteInfo.getTimeBoundaryInfo();

    if (baseRouteInfo.isHybrid()) {
      PinotQuery basePinotQuery = baseBrokerRequest.getPinotQuery();

      PinotQuery offlinePinotQuery = basePinotQuery.deepCopy();
      offlinePinotQuery.getDataSource().setTableName(offlineTableName);
      if (timeBoundaryInfo != null) {
        attachTimeBoundary(offlinePinotQuery, timeBoundaryInfo, true);
      }
      handleExpressionOverride(offlinePinotQuery, _tableCache.getExpressionOverrideMap(offlineTableName));
      handleTimestampIndexOverride(offlinePinotQuery, offlineTableConfig);
      _queryOptimizer.optimize(offlinePinotQuery, schema);
      BrokerRequest offlineBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(offlinePinotQuery);

      PinotQuery realtimePinotQuery = basePinotQuery.deepCopy();
      realtimePinotQuery.getDataSource().setTableName(realtimeTableName);
      if (timeBoundaryInfo != null) {
        attachTimeBoundary(realtimePinotQuery, timeBoundaryInfo, false);
      }
      handleExpressionOverride(realtimePinotQuery, _tableCache.getExpressionOverrideMap(realtimeTableName));
      handleTimestampIndexOverride(realtimePinotQuery, realtimeTableConfig);
      _queryOptimizer.optimize(realtimePinotQuery, schema);
      BrokerRequest realtimeBrokerRequest = CalciteSqlCompiler.convertToBrokerRequest(realtimePinotQuery);

      hybridRoute.setOfflineBrokerRequest(offlineBrokerRequest);
      hybridRoute.setRealtimeBrokerRequest(realtimeBrokerRequest);
    } else if (baseRouteInfo.isOffline()) {
      setTableName(baseBrokerRequest, offlineTableName);
      handleExpressionOverride(baseBrokerRequest.getPinotQuery(),
          _tableCache.getExpressionOverrideMap(offlineTableName));
      handleTimestampIndexOverride(baseBrokerRequest.getPinotQuery(), offlineTableConfig);
      hybridRoute.setOfflineBrokerRequest(baseBrokerRequest);
    } else {
      setTableName(baseBrokerRequest, realtimeTableName);
      handleExpressionOverride(baseBrokerRequest.getPinotQuery(),
          _tableCache.getExpressionOverrideMap(realtimeTableName));
      handleTimestampIndexOverride(baseBrokerRequest.getPinotQuery(), realtimeTableConfig);
      hybridRoute.setRealtimeBrokerRequest(baseBrokerRequest);
    }
    return hybridRoute;
  }

  /// Helper method to attach the time boundary to the given PinotQuery.
  /// Used for standard hybrid table offline/realtime split where offline has
  /// `ts <= boundary` and realtime has `ts > boundary`.
  private static void attachTimeBoundary(PinotQuery pinotQuery, TimeBoundaryInfo timeBoundaryInfo,
      boolean isOfflineRequest) {
    String functionName = isOfflineRequest ? FilterKind.LESS_THAN_OR_EQUAL.name() : FilterKind.GREATER_THAN.name();
    String timeColumn = timeBoundaryInfo.getTimeColumn();
    String timeValue = timeBoundaryInfo.getTimeValue();
    Expression timeFilterExpression =
        RequestUtils.getFunctionExpression(functionName, RequestUtils.getIdentifierExpression(timeColumn),
            RequestUtils.getLiteralExpression(timeValue));

    Expression filterExpression = pinotQuery.getFilterExpression();
    if (filterExpression != null) {
      pinotQuery.setFilterExpression(
          RequestUtils.getFunctionExpression(FilterKind.AND.name(), filterExpression, timeFilterExpression));
    } else {
      pinotQuery.setFilterExpression(timeFilterExpression);
    }
  }


  /// Processes the optimized broker requests for both OFFLINE and REALTIME table.
  /// TODO: Directly take PinotQuery
  protected abstract BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
      BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs,
      ServerStats serverStats, RequestContext requestContext)
      throws Exception;

  /// Returns the segments to report as unavailable for this query. The default returns the route's unavailable
  /// segments unchanged. A subclass may narrow the set, e.g. to the segments the query will actually read after
  /// routing-level pruning, so the "segments unavailable" warning does not include segments the query never touches.
  protected List<String> getUnavailableSegments(BrokerRequest serverBrokerRequest, TableRouteInfo routeInfo) {
    return routeInfo.getUnavailableSegments();
  }

  /// Processes an MV-split query by issuing two independent scatter-gather requests - one to the
  /// base table (for recent data beyond the MV boundary) and one to the materialized view table (for historical
  /// data up to the boundary) - then merging all returned `DataTable`s into a single
  /// `dataTableMap` and reducing with the original user query's `BrokerRequest`.
  ///
  /// Subclasses must implement this to perform the actual network I/O. The default
  /// [SingleConnectionBrokerRequestHandler] sends both requests via the `QueryRouter`.
  ///
  /// @param requestId        unique request identifier
  /// @param originalBrokerRequest the user's original query (used as the reduce key)
  /// @param baseRoute        routing info for the base table query (`ts > boundary`)
  /// @param materializedViewRoute          routing info for the materialized view table query
  /// @param timeoutMs        remaining timeout in milliseconds
  /// @param serverStats      collector for server-side stats
  /// @param requestContext   request-level context for metrics and tracing
  /// Default implementation throws — keeps the method concrete so out-of-tree subclasses of
  /// `BaseSingleStageBrokerRequestHandler` that don't opt into MV split execution continue to
  /// compile.  With `materializedViewHandler == null` (the legacy ctor path) the SPLIT branch
  /// in `doHandleRequest` is gated off entirely, so this method is unreachable; subclasses that
  /// DO enable MV split must override (see `SingleConnectionBrokerRequestHandler`).  The
  /// `UnsupportedOperationException` body matches the gRPC broker's behavior: a handler wired
  /// onto gRPC must report `supportsSplitRewrite() == false` so SPLIT_REWRITE is suppressed at
  /// compile time, and reaching this method indicates a misconfiguration.
  protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
      long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
      TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats, RequestContext requestContext)
      throws Exception {
    throw new UnsupportedOperationException(
        "processMaterializedViewSplitBrokerRequest must be overridden by subclasses that opt into MV split execution");
  }

  private String getGlobalQueryId(long requestId) {
    return _brokerId + "_" + requestId;
  }

  private void setIgnoreMissingSegmentsIfConfigured(Map<String, String> queryOptions) {
    if (_config.getProperty(CommonConstants.Broker.CONFIG_OF_IGNORE_MISSING_SEGMENTS,
        CommonConstants.Broker.DEFAULT_IGNORE_MISSING_SEGMENTS)) {
      queryOptions.putIfAbsent(QueryOptionKey.IGNORE_MISSING_SEGMENTS, "true");
    }
  }

  /// Helper class to pass the per server statistics.
  public static class ServerStats {
    private String _serverStats;

    public String getServerStats() {
      return _serverStats;
    }

    public void setServerStats(String serverStats) {
      _serverStats = serverStats;
    }
  }

  /// Helper class to track the query plaintext and the requested servers.
  private static class QueryServers {
    final String _query;
    final Set<ServerInstance> _servers = new HashSet<>();

    QueryServers(String query, @Nullable Set<ServerInstance> offlineExecutionServers,
        @Nullable Set<ServerInstance> realtimeExecutionServers) {
      _query = query;
      if (offlineExecutionServers != null) {
        _servers.addAll(offlineExecutionServers);
      }
      if (realtimeExecutionServers != null) {
        _servers.addAll(realtimeExecutionServers);
      }
    }
  }
}
