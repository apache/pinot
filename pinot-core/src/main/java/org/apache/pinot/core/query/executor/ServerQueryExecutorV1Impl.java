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
package org.apache.pinot.core.query.executor;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.datatable.DataTable.MetadataKey;
import org.apache.pinot.common.exception.TableNotFoundException;
import org.apache.pinot.common.function.TransformFunctionType;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerQueryPhase;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.common.ExplainPlanRowData;
import org.apache.pinot.core.common.ExplainPlanRows;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.data.manager.LogicalTableContext;
import org.apache.pinot.core.operator.InstanceResponseOperator;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.ExplainResultsBlock;
import org.apache.pinot.core.operator.blocks.results.ExplainV2ResultBlock;
import org.apache.pinot.core.operator.blocks.results.ResultsBlockUtils;
import org.apache.pinot.core.plan.ExplainInfo;
import org.apache.pinot.core.plan.Plan;
import org.apache.pinot.core.plan.maker.PlanMaker;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.DistinctCountThetaSketchAggregationFunction;
import org.apache.pinot.core.query.config.SegmentPrunerConfig;
import org.apache.pinot.core.query.killing.QueryKillingManager;
import org.apache.pinot.core.query.killing.QueryKillingStrategy;
import org.apache.pinot.core.query.pruner.SegmentPrunerService;
import org.apache.pinot.core.query.pruner.SegmentPrunerStatistics;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.ExplainMode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.TimerContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.query.utils.idset.IdSet;
import org.apache.pinot.core.util.trace.TraceContext;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryCancelledException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.query.RemoteAccessStats;
import org.apache.pinot.spi.trace.Tracer;
import org.apache.pinot.spi.trace.Tracing;
import org.apache.pinot.spi.utils.CommonConstants.Accounting.ScanKillingMode;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@ThreadSafe
public class ServerQueryExecutorV1Impl implements QueryExecutor {
  /// The response stats that a query with a row-level security filter does not return. See [#hideTableLayoutStats].
  private static final List<MetadataKey> TABLE_LAYOUT_STATS = List.of(MetadataKey.TOTAL_DOCS,
      MetadataKey.NUM_SEGMENTS_QUERIED, MetadataKey.NUM_SEGMENTS_PROCESSED, MetadataKey.NUM_SEGMENTS_MATCHED,
      MetadataKey.NUM_CONSUMING_SEGMENTS_QUERIED, MetadataKey.NUM_CONSUMING_SEGMENTS_PROCESSED,
      MetadataKey.NUM_CONSUMING_SEGMENTS_MATCHED, MetadataKey.NUM_SEGMENTS_PRUNED_BY_SERVER,
      MetadataKey.NUM_SEGMENTS_PRUNED_INVALID, MetadataKey.NUM_SEGMENTS_PRUNED_BY_LIMIT,
      MetadataKey.NUM_SEGMENTS_PRUNED_BY_VALUE);
  /// The table expression overrides for the RLS filter, parsed once per table config instead of once per query. An
  /// empty map means that the table config has no override. The weak keys compare table configs by identity, so a
  /// refreshed table config gets a new entry and the replaced one can be garbage collected. Queries share the cached
  /// maps, so they are unmodifiable.
  private static final LoadingCache<TableConfig, Map<Expression, Expression>> ROW_FILTER_EXPRESSION_OVERRIDE_MAPS =
      CacheBuilder.newBuilder().weakKeys().build(CacheLoader.from(tableConfig -> {
        Map<Expression, Expression> expressionOverrideMap =
            TableCache.createExpressionOverrideMap(tableConfig.getTableName(), tableConfig.getQueryConfig());
        return expressionOverrideMap != null ? Collections.unmodifiableMap(expressionOverrideMap) : Map.of();
      }));

  public static final String ENABLE_PREFETCH = "enable.prefetch";

  private static final Logger LOGGER = LoggerFactory.getLogger(ServerQueryExecutorV1Impl.class);
  // Listed in DeleteStatement.CROSS_TABLE_FUNCTIONS: a DELETE predicate must not call this function
  private static final String IN_PARTITIONED_SUBQUERY = "inPartitionedSubquery";

  private InstanceDataManager _instanceDataManager;
  private ServerMetrics _serverMetrics;
  private SegmentPrunerService _segmentPrunerService;
  private PlanMaker _planMaker;
  private PinotConfiguration _config;
  private long _defaultTimeoutMs;
  private boolean _enablePrefetch;

  @Override
  public synchronized void init(PinotConfiguration config, InstanceDataManager instanceDataManager,
      ServerMetrics serverMetrics)
      throws ConfigurationException {
    _config = config;
    _instanceDataManager = instanceDataManager;
    _serverMetrics = serverMetrics;
    LOGGER.info("Trying to build SegmentPrunerService");
    _segmentPrunerService = new SegmentPrunerService(new SegmentPrunerConfig(config.subset(Server.PRUNER)));
    String planMakerClass = config.getProperty(Server.PLAN_MAKER_CLASS, Server.DEFAULT_QUERY_EXECUTOR_PLAN_MAKER_CLASS);
    LOGGER.info("Trying to build PlanMaker with class: {}", planMakerClass);
    try {
      _planMaker = PluginManager.get().createInstance(planMakerClass);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while creating PlanMaker with class: " + planMakerClass);
    }
    _planMaker.init(config);
    _defaultTimeoutMs = config.getProperty(Server.TIMEOUT, Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    _enablePrefetch = Boolean.parseBoolean(config.getProperty(ENABLE_PREFETCH));
    LOGGER.info("Initialized query executor with defaultTimeoutMs: {}, enablePrefetch: {}", _defaultTimeoutMs,
        _enablePrefetch);
  }

  @Override
  public InstanceDataManager getInstanceDataManager() {
    return _instanceDataManager;
  }

  @Override
  public PinotConfiguration getQueryExecutorConfig() {
    return _config;
  }

  @Override
  public synchronized void start() {
    LOGGER.info("Query executor started");
  }

  @Override
  public synchronized void shutDown() {
    LOGGER.info("Query executor shut down");
  }

  @Override
  public InstanceResponseBlock execute(ServerQueryRequest queryRequest, ExecutorService executorService,
      @Nullable ResultsBlockStreamer streamer) {
    return execute(queryRequest, executorService, streamer, null);
  }

  @Override
  public InstanceResponseBlock execute(ServerQueryRequest queryRequest, ExecutorService executorService,
      @Nullable ResultsBlockStreamer streamer, @Nullable PlanMaker planMakerOverride) {
    QueryThreadContext threadContext = QueryThreadContext.getIfAvailable();
    // NOTE: In production code, threadContext should never be null. It might be null in tests when QueryThreadContext
    //       is not set up.
    if (threadContext == null) {
      return executeWithTrace(queryRequest, executorService, streamer, planMakerOverride);
    }
    // Collect the remote accesses of this execution from this thread and the ones it spawns, and report them in the
    // response metadata. The stats are replaced per execution because the ones of the thread context are shared by
    // every execution spawned from it, e.g. the two of a hybrid table.
    RemoteAccessStats remoteAccessStats = new RemoteAccessStats();
    threadContext.setRemoteAccessStats(remoteAccessStats);
    InstanceResponseBlock instanceResponse =
        executeWithTrace(queryRequest, executorService, streamer, planMakerOverride);
    addRemoteAccessStats(instanceResponse, remoteAccessStats);
    return instanceResponse;
  }

  /// Adds the remote access stats to the response metadata, each pair of keys only when its count is not zero.
  private static void addRemoteAccessStats(InstanceResponseBlock instanceResponse,
      RemoteAccessStats remoteAccessStats) {
    long numRemoteAccesses = remoteAccessStats.getNumRemoteAccesses();
    if (numRemoteAccesses == 0) {
      return;
    }
    instanceResponse.addMetadata(MetadataKey.NUM_REMOTE_ACCESSES.getName(), Long.toString(numRemoteAccesses));
    instanceResponse.addMetadata(MetadataKey.REMOTE_ACCESS_BYTES.getName(),
        Long.toString(remoteAccessStats.getRemoteAccessBytes()));
    long numDirectRemoteAccesses = remoteAccessStats.getNumDirectRemoteAccesses();
    if (numDirectRemoteAccesses > 0) {
      instanceResponse.addMetadata(MetadataKey.NUM_DIRECT_REMOTE_ACCESSES.getName(),
          Long.toString(numDirectRemoteAccesses));
      instanceResponse.addMetadata(MetadataKey.DIRECT_REMOTE_ACCESS_BYTES.getName(),
          Long.toString(remoteAccessStats.getDirectRemoteAccessBytes()));
    }
  }

  private InstanceResponseBlock executeWithTrace(ServerQueryRequest queryRequest, ExecutorService executorService,
      @Nullable ResultsBlockStreamer streamer, @Nullable PlanMaker planMakerOverride) {
    if (!queryRequest.isEnableTrace()) {
      return executeInternal(queryRequest, executorService, streamer, planMakerOverride);
    }
    Tracer tracer = Tracing.getTracer();
    tracer.register();
    try {
      return executeInternal(queryRequest, executorService, streamer, planMakerOverride);
    } finally {
      tracer.unregister();
    }
  }

  private InstanceResponseBlock executeInternal(ServerQueryRequest queryRequest, ExecutorService executorService,
      @Nullable ResultsBlockStreamer streamer, @Nullable PlanMaker planMakerOverride) {
    TimerContext timerContext = queryRequest.getTimerContext();
    TimerContext.Timer schedulerWaitTimer = timerContext.getPhaseTimer(ServerQueryPhase.SCHEDULER_WAIT);
    if (schedulerWaitTimer != null) {
      schedulerWaitTimer.stopAndRecord();
    }
    TimerContext.Timer queryProcessingTimer = timerContext.startNewPhaseTimer(ServerQueryPhase.QUERY_PROCESSING);

    long requestId = queryRequest.getRequestId();
    String tableNameWithType = queryRequest.getTableNameWithType();
    QueryContext queryContext = queryRequest.getQueryContext();
    LOGGER.debug("Incoming request Id: {}, query: {}", requestId, queryContext);

    // Use the timeout passed from the request if exists, or the instance-level timeout
    long queryTimeoutMs = _defaultTimeoutMs;
    Long timeoutFromQueryOptions = QueryOptionsUtils.getTimeoutMs(queryContext.getQueryOptions());
    if (timeoutFromQueryOptions != null) {
      queryTimeoutMs = timeoutFromQueryOptions;
    }
    long queryArrivalTimeMs = timerContext.getQueryArrivalTimeMs();
    long queryEndTimeMs = timerContext.getQueryArrivalTimeMs() + queryTimeoutMs;
    queryContext.setEndTimeMs(queryEndTimeMs);

    queryContext.setEnablePrefetch(_enablePrefetch);

    // Initialize scan-based query killing for this query
    initScanBasedKilling(queryRequest, tableNameWithType);

    // Query scheduler wait time already exceeds query timeout, directly return
    long querySchedulingTimeMs = System.currentTimeMillis() - queryArrivalTimeMs;
    if (querySchedulingTimeMs >= queryTimeoutMs) {
      _serverMetrics.addMeteredTableValue(tableNameWithType, ServerMeter.SCHEDULING_TIMEOUT_EXCEPTIONS, 1);
      String errorMessage =
          "Query scheduling took " + querySchedulingTimeMs + "ms (longer than query timeout of " + queryTimeoutMs
              + "ms) on server: " + _instanceDataManager.getInstanceId();
      InstanceResponseBlock instanceResponse = new InstanceResponseBlock();
      instanceResponse.addException(QueryErrorCode.QUERY_SCHEDULING_TIMEOUT, errorMessage);
      LOGGER.error("{} while processing requestId: {}", errorMessage, requestId);
      return instanceResponse;
    }

    TableExecutionInfo executionInfo;
    try {
      if (queryRequest.getTableSegmentsContexts() != null && !queryRequest.getTableSegmentsContexts().isEmpty()) {
        executionInfo = LogicalTableExecutionInfo.create(_instanceDataManager, queryRequest, queryContext);
      } else {
        executionInfo =
            SingleTableExecutionInfo.create(_instanceDataManager, tableNameWithType, queryRequest.getSegmentsToQuery(),
                queryRequest.getOptionalSegments(), queryContext);
      }
    } catch (TableNotFoundException exception) {
      String errorMessage =
          "Failed to find table: " + exception.getMessage() + " on server: " + _instanceDataManager.getInstanceId();
      InstanceResponseBlock instanceResponse = new InstanceResponseBlock();
      instanceResponse.addException(QueryErrorCode.SERVER_TABLE_MISSING, errorMessage);
      LOGGER.error("{} while processing requestId: {}", errorMessage, requestId);
      return instanceResponse;
    }
    if (executionInfo == null) {
      // The table is not set up on the server yet, and all the segments to query are optional
      executionInfo = EmptyTableExecutionInfo.INSTANCE;
    }

    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("Processing requestId: {} with segmentsToQuery: {}, optionalSegments: {} and acquiredSegments: {}",
          requestId, executionInfo.getSegmentsToQuery(), executionInfo.getOptionalSegments(),
          executionInfo.getSegmentDataManagers()
              .stream()
              .map(SegmentDataManager::getSegmentName)
              .collect(Collectors.toList()));
    }

    queryContext.setSchema(executionInfo.getSchema());

    // Gather stats for realtime consuming segments
    // TODO: the freshness time should not be collected at query time because there is no guarantee that the consuming
    //       segment is queried (consuming segment might be pruned, or the server only contains relocated committed
    //       segments)
    TableExecutionInfo.ConsumingSegmentsInfo consumingSegmentsInfo = executionInfo.getConsumingSegmentsInfo();

    InstanceResponseBlock instanceResponse = null;
    try {
      if (executionInfo != EmptyTableExecutionInfo.INSTANCE) {
        checkGroovyInTextFilters(queryRequest);
      }
      if (executionInfo instanceof LogicalTableExecutionInfo logicalTableExecutionInfo) {
        logicalTableExecutionInfo.applyRowFilters(queryContext);
      } else if (queryContext.getRowFilterExpression() != null && executionInfo instanceof SingleTableExecutionInfo
          && !QueryOptionsUtils.isUseMultistageEngine(queryContext.getQueryOptions())) {
        // SSE brokers apply physical table overrides to WHERE. Resolve the same map locally for the independent
        // RLS policy, including requests from an older broker. MSE does not apply these table overrides to WHERE.
        TableConfig tableConfig = ((SingleTableExecutionInfo) executionInfo).getTableDataManager()
            .getCachedTableConfigAndSchema().getLeft();
        queryContext.setRowFilterExpressionOverrideMap(getRowFilterExpressionOverrideMap(tableConfig));
      }
      instanceResponse = executeInternal(executionInfo, queryContext, timerContext, executorService, streamer,
          queryRequest.isEnableStreaming(), planMakerOverride);
    } catch (Exception e) {
      _serverMetrics.addMeteredTableValue(tableNameWithType, ServerMeter.QUERY_EXECUTION_EXCEPTIONS, 1);
      instanceResponse = new InstanceResponseBlock();
      // Do not log verbose error for BadQueryRequestException and QueryCancelledException.
      if (e instanceof QueryCancelledException) {
        if (LOGGER.isDebugEnabled()) {
          LOGGER.debug("Cancelled while processing requestId: {}", requestId, e);
        } else {
          LOGGER.info("Cancelled while processing requestId: {}, {}", requestId, e.getMessage());
        }
        // NOTE most likely the onFailure() callback registered on query future in InstanceRequestHandler would
        // return the error table to broker sooner than here. But in case of race condition, we construct the error
        // table here too.
        instanceResponse.addException(QueryErrorCode.QUERY_CANCELLATION,
            "Query cancelled on: " + _instanceDataManager.getInstanceId() + " " + e);
      } else if (e instanceof QueryException) {
        LOGGER.info("Caught QueryException while processing requestId: {}, {}", requestId, e.getMessage());
        instanceResponse.addException(((QueryException) e).getErrorCode(), e.getMessage());
      } else {
        LOGGER.error("Exception processing requestId {}", requestId, e);
        instanceResponse.addException(QueryErrorCode.QUERY_EXECUTION,
            "Query execution error on: " + _instanceDataManager.getInstanceId() + " " + e.getMessage());
      }
    } finally {
      executionInfo.releaseSegmentDataManagers();
      if (queryRequest.isEnableTrace()) {
        if (TraceContext.traceEnabled() && instanceResponse != null) {
          instanceResponse.addMetadata(MetadataKey.TRACE_INFO.getName(), TraceContext.getTraceInfo());
        }
      }
    }

    queryProcessingTimer.stopAndRecord();
    long queryProcessingTime = queryProcessingTimer.getDurationMs();
    instanceResponse.addMetadata(MetadataKey.NUM_SEGMENTS_QUERIED.getName(),
        Integer.toString(executionInfo.getNumSegmentsAcquired()));
    instanceResponse.addMetadata(MetadataKey.TIME_USED_MS.getName(), Long.toString(queryProcessingTime));

    // When segment is removed from the IdealState:
    // 1. Controller schedules a state transition to server to turn segment OFFLINE
    // 2. Server gets the state transition, removes the segment data manager and update its CurrentState
    // 3. Controller gathers the CurrentState and update the ExternalView
    // 4. Broker watches ExternalView change and updates the routing table to stop querying the segment
    //
    // After step 2 but before step 4, segment will be missing on server side
    // TODO: Change broker to watch both IdealState and ExternalView to not query the removed segments
    if (!executionInfo.getNotAcquiredSegments().isEmpty()) {
      List<String> missingSegments = executionInfo.getMissingSegments();

      int numMissingSegments = missingSegments.size();
      if ((numMissingSegments > 0) && (!QueryOptionsUtils.isIgnoreMissingSegments(queryContext.getQueryOptions()))) {
        instanceResponse.addException(QueryErrorCode.SERVER_SEGMENT_MISSING,
            numMissingSegments + " segments " + missingSegments + " missing on server: "
                + _instanceDataManager.getInstanceId());
        _serverMetrics.addMeteredTableValue(tableNameWithType, ServerMeter.NUM_MISSING_SEGMENTS, numMissingSegments);
      }
    }

    if (executionInfo.hasRealtime()) {
      if (consumingSegmentsInfo.getNumConsumingSegmentsQueried() > 0) {
        instanceResponse.addMetadata(MetadataKey.NUM_CONSUMING_SEGMENTS_QUERIED.getName(),
            Integer.toString(consumingSegmentsInfo.getNumConsumingSegmentsQueried()));
      }
      long minConsumingFreshnessTimeMs = consumingSegmentsInfo.getMinConsumingFreshnessTimeMs();
      if (minConsumingFreshnessTimeMs > 0) {
        instanceResponse.addMetadata(MetadataKey.MIN_CONSUMING_FRESHNESS_TIME_MS.getName(),
            Long.toString(minConsumingFreshnessTimeMs));
      }
      LOGGER.debug("Request {} queried {} consuming segments with minConsumingFreshnessTimeMs: {}", requestId,
          consumingSegmentsInfo.getNumConsumingSegmentsQueried(), minConsumingFreshnessTimeMs);
    }

    if (queryContext.hasRowFilter()) {
      hideTableLayoutStats(instanceResponse);
      addRowFilterEntriesScanned(instanceResponse, queryContext.getRowFilterNumEntriesScanned());
      _serverMetrics.addTimedTableValue(tableNameWithType, ServerTimer.RLS_FILTER_TIME_MS,
          queryContext.getRowFilterTimeNs(), TimeUnit.NANOSECONDS);
    }

    LOGGER.debug("Query processing time for request Id - {}: {}", requestId, queryProcessingTime);
    return instanceResponse;
  }

  /// Under row-level security, removes from the response the stats that show the layout of the whole table: the total
  /// number of documents, and the number of segments queried, processed, matched and pruned. A table that holds only
  /// the rows of the tenant has a different layout, so these values cannot be emulated. The server query log and
  /// metrics still read them, see [InstanceResponseBlock#getServerMetadata()].
  private static void hideTableLayoutStats(InstanceResponseBlock instanceResponse) {
    for (MetadataKey key : TABLE_LAYOUT_STATS) {
      instanceResponse.hideMetadata(key.getName());
    }
  }

  /// Under row-level security, the response does not count the entries scanned to build the RLS bitmap (see
  /// `RowLevelSecurityFilterOperator`). Adds them to the `numEntriesScannedInFilter` that the server query log and
  /// metrics read.
  private static void addRowFilterEntriesScanned(InstanceResponseBlock instanceResponse, long numEntriesScanned) {
    if (numEntriesScanned == 0) {
      return;
    }
    String key = MetadataKey.NUM_ENTRIES_SCANNED_IN_FILTER.getName();
    String responseValue = instanceResponse.getResponseMetadata().get(key);
    long numEntriesScannedInFilter = (responseValue != null ? Long.parseLong(responseValue) : 0) + numEntriesScanned;
    instanceResponse.putServerOnlyMetadata(key, Long.toString(numEntriesScannedInFilter));
  }

  // NOTE: This method might change indexSegments. Do not use it after calling this method.
  private InstanceResponseBlock executeInternal(TableExecutionInfo executionInfo, QueryContext queryContext,
      TimerContext timerContext, ExecutorService executorService, @Nullable ResultsBlockStreamer streamer,
      boolean enableStreaming, @Nullable PlanMaker planMakerOverride)
      throws Exception {
    handleSubquery(queryContext, executionInfo, timerContext, executorService);

    TableExecutionInfo.SelectedSegmentsInfo selectedSegmentsInfo =
        executionInfo.getSelectedSegmentsInfo(queryContext, timerContext, executorService, _segmentPrunerService);
    // Account for resource usage in pruning, given that it can be expensive for large segment lists.
    QueryThreadContext.checkTerminationAndSampleUsage("Server segment pruning");

    InstanceResponseBlock instanceResponse =
        execute(selectedSegmentsInfo.getIndexSegments(), queryContext, timerContext, executorService, streamer,
            enableStreaming, selectedSegmentsInfo.getSelectedSegmentContexts(), planMakerOverride);

    // Update the total docs in the metadata based on the un-pruned segments
    instanceResponse.addMetadata(MetadataKey.TOTAL_DOCS.getName(),
        Long.toString(selectedSegmentsInfo.getNumTotalDocs()));

    // Set the number of pruned segments. This count does not include the segments which returned empty filters
    int prunedSegments = selectedSegmentsInfo.getNumTotalSegments() - selectedSegmentsInfo.getNumSelectedSegments();
    instanceResponse.addMetadata(MetadataKey.NUM_SEGMENTS_PRUNED_BY_SERVER.getName(), String.valueOf(prunedSegments));
    addPrunerStats(instanceResponse, selectedSegmentsInfo.getPrunerStats());

    return instanceResponse;
  }

  /// Get a mapping of explain plan depth to a unique list of explain plans for each depth
  private static Map<Integer, List<ExplainPlanRows>> getAllSegmentsUniqueExplainPlanRowData(Operator root) {
    Map<Integer, List<ExplainPlanRows>> operatorDepthToRowDataMap = new HashMap<>();
    if (root == null) {
      return operatorDepthToRowDataMap;
    }

    Map<Integer, HashSet<Integer>> uniquePlanNodeHashCodes = new HashMap<>();

    // Obtain the list of all possible segment plans after the combine root node
    List<? extends Operator> children = root.getChildOperators();
    for (Operator child : children) {
      int[] operatorId = {3};
      ExplainPlanRows explainPlanRows = new ExplainPlanRows();
      // Get the segment explain plan for a single segment
      if (child != null) {
        child.explainPlan(explainPlanRows, operatorId, 2);
      }
      int numRows = explainPlanRows.getExplainPlanRowData().size();
      if (numRows > 0) {
        operatorDepthToRowDataMap.putIfAbsent(numRows, new ArrayList<>());
        uniquePlanNodeHashCodes.putIfAbsent(numRows, new HashSet<>());
        int explainPlanRowsHashCode = explainPlanRows.hashCode();
        if (!uniquePlanNodeHashCodes.get(numRows).contains(explainPlanRowsHashCode)) {
          // If the hashcode of the explain plan rows returned for this segment is unique, add it to the data structure
          // and update the set of hashCodes
          explainPlanRows.incrementNumSegmentsMatchingThisPlan();
          operatorDepthToRowDataMap.get(numRows).add(explainPlanRows);
          uniquePlanNodeHashCodes.get(numRows).add(explainPlanRowsHashCode);
        } else {
          // If the hashCode for this segment isn't unique, find the explain plan with the matching hashCode and
          // increment the number of segments that match it provided the plan is the same.
          boolean explainPlanMatchFound = false;
          int operatorDepthToRowMapSize = operatorDepthToRowDataMap.get(numRows).size();
          for (int i = 0; i < operatorDepthToRowMapSize; i++) {
            ExplainPlanRows explainPlanRowsPotentialMatch = operatorDepthToRowDataMap.get(numRows).get(i);
            if ((explainPlanRowsPotentialMatch.hashCode() == explainPlanRowsHashCode)
                && (explainPlanRowsPotentialMatch.equals(explainPlanRows))) {
              explainPlanRowsPotentialMatch.incrementNumSegmentsMatchingThisPlan();
              explainPlanMatchFound = true;
              break;
            }
          }

          // HashCode can lead to collisions, which is why an equality check is required to ensure that we don't miss
          // any potential plans with matching hashcodes. If a match isn't found, add a new entry.
          if (!explainPlanMatchFound) {
            explainPlanRows.incrementNumSegmentsMatchingThisPlan();
            operatorDepthToRowDataMap.get(numRows).add(explainPlanRows);
          }
        }
      }
    }

    return operatorDepthToRowDataMap;
  }

  /// Returns the table expression overrides to apply to the RLS filter, or `null` if the table config has none.
  @VisibleForTesting
  @Nullable
  static Map<Expression, Expression> getRowFilterExpressionOverrideMap(TableConfig tableConfig) {
    Map<Expression, Expression> expressionOverrideMap = ROW_FILTER_EXPRESSION_OVERRIDE_MAPS.getUnchecked(tableConfig);
    return expressionOverrideMap.isEmpty() ? null : expressionOverrideMap;
  }

  @VisibleForTesting
  public static InstanceResponseBlock executeDescribeExplain(Plan queryPlan, QueryContext queryContext) {
    ExplainResultsBlock explainResults = new ExplainResultsBlock(queryContext);
    InstanceResponseOperator responseOperator = (InstanceResponseOperator) queryPlan.getPlanNode().run();

    try {
      responseOperator.prefetchAll();

      List<? extends Operator> childOperators = queryPlan.getPlanNode().run().getChildOperators();
      assert childOperators.size() == 1;
      Operator root = childOperators.get(0);
      Map<Integer, List<ExplainPlanRows>> operatorDepthToRowDataMap;
      int numEmptyFilterSegments = 0;
      int numMatchAllFilterSegments = 0;

      // Get the list of unique explain plans
      operatorDepthToRowDataMap = getAllSegmentsUniqueExplainPlanRowData(root);
      List<ExplainPlanRows> listOfExplainPlans = new ArrayList<>();
      operatorDepthToRowDataMap.forEach((key, value) -> listOfExplainPlans.addAll(value));

      // Setup the combine root's explain string
      explainResults.addOperator(root.toExplainString(), 2, 1);

      // Walk through all the explain plans and create the entries in the explain plan output for each plan
      for (ExplainPlanRows explainPlanRows : listOfExplainPlans) {
        numEmptyFilterSegments +=
            explainPlanRows.isHasEmptyFilter() ? explainPlanRows.getNumSegmentsMatchingThisPlan() : 0;
        numMatchAllFilterSegments +=
            explainPlanRows.isHasMatchAllFilter() ? explainPlanRows.getNumSegmentsMatchingThisPlan() : 0;
        explainResults.addOperator(
            String.format(ExplainPlanRows.PLAN_START_FORMAT, explainPlanRows.getNumSegmentsMatchingThisPlan()),
            ExplainPlanRows.PLAN_START_IDS, ExplainPlanRows.PLAN_START_IDS);
        for (ExplainPlanRowData explainPlanRowData : explainPlanRows.getExplainPlanRowData()) {
          explainResults.addOperator(explainPlanRowData.getExplainPlanString(), explainPlanRowData.getOperatorId(),
              explainPlanRowData.getParentId());
        }
      }

      InstanceResponseBlock instanceResponse = new InstanceResponseBlock(explainResults);
      instanceResponse.addMetadata(MetadataKey.EXPLAIN_PLAN_NUM_EMPTY_FILTER_SEGMENTS.getName(),
          String.valueOf(numEmptyFilterSegments));
      instanceResponse.addMetadata(MetadataKey.EXPLAIN_PLAN_NUM_MATCH_ALL_FILTER_SEGMENTS.getName(),
          String.valueOf(numMatchAllFilterSegments));
      return instanceResponse;
    } finally {
      responseOperator.releaseAll();
    }
  }

  /// Handles the subquery in the given query.
  ///
  /// Currently only supports subquery within the filter.
  private void handleSubquery(QueryContext queryContext, TableExecutionInfo tableExecutionInfo,
      TimerContext timerContext, ExecutorService executorService)
      throws Exception {
    FilterContext filter = queryContext.getFilter();
    if (filter != null && !filter.isConstant()) {
      handleSubquery(filter, tableExecutionInfo, timerContext, executorService, queryContext);
    }
  }

  /// Handles the subquery in the given filter.
  ///
  /// Currently only supports subquery within the lhs of the predicate.
  private void handleSubquery(FilterContext filter, TableExecutionInfo executionInfo, TimerContext timerContext,
      ExecutorService executorService, QueryContext queryContext)
      throws Exception {
    List<FilterContext> children = filter.getChildren();
    if (children != null) {
      for (FilterContext child : children) {
        handleSubquery(child, executionInfo, timerContext, executorService, queryContext);
      }
    } else {
      handleSubquery(filter.getPredicate().getLhs(), executionInfo, timerContext, executorService, queryContext);
    }
  }

  /// Handles the subquery in the given expression.
  ///
  /// When subquery is detected, first executes the subquery on the given segments and gets the response, then
  /// rewrites the expression with the subquery response.
  ///
  /// Currently only supports ID_SET subquery within the IN_PARTITIONED_SUBQUERY transform function, which will be
  /// rewritten to an IN_ID_SET transform function. The function is not allowed under row-level security: the broker
  /// rejects it, and a server behind an older broker fails the query.
  private void handleSubquery(ExpressionContext expression, TableExecutionInfo executionInfo, TimerContext timerContext,
      ExecutorService executorService, QueryContext queryContext)
      throws Exception {
    FunctionContext function = expression.getFunction();
    if (function == null) {
      return;
    }
    List<ExpressionContext> arguments = function.getArguments();
    if (StringUtils.remove(function.getFunctionName(), '_').equalsIgnoreCase(IN_PARTITIONED_SUBQUERY)) {
      // Reject under RLS even when an older broker allows the function through: the subquery is an opaque string
      // literal the row filters stamped in the options do not reach, so it would build its ID_SET from every row
      Map<String, String> rowFilters = RlsUtils.extractRlsFilters(queryContext.getQueryOptions());
      Preconditions.checkState(rowFilters.isEmpty(),
          "IN_PARTITIONED_SUBQUERY is not allowed when row-level security filters apply, got filters for %s",
          rowFilters.keySet());
      Preconditions.checkArgument(arguments.size() == 2,
          "IN_PARTITIONED_SUBQUERY requires 2 arguments: expression, subquery");
      ExpressionContext subqueryExpression = arguments.get(1);
      Preconditions.checkState(subqueryExpression.getType() == ExpressionContext.Type.LITERAL,
          "Second argument of IN_PARTITIONED_SUBQUERY must be a literal (subquery)");
      QueryContext subquery =
          QueryContextConverterUtils.getSubqueryContext(subqueryExpression.getLiteral().getStringValue(), queryContext);
      // Subquery should be an ID_SET aggregation only query
      //noinspection rawtypes
      AggregationFunction[] aggregationFunctions = subquery.getAggregationFunctions();
      Preconditions.checkArgument(aggregationFunctions != null && aggregationFunctions.length == 1
              && aggregationFunctions[0].getType() == AggregationFunctionType.IDSET
              && subquery.getGroupByExpressions() == null,
          "Subquery in IN_PARTITIONED_SUBQUERY should be an ID_SET aggregation only query, found: %s",
          subqueryExpression.toString());
      // Execute the subquery
      // Make a clone of indexSegments because the method might modify the list
      InstanceResponseBlock instanceResponse =
          executeInternal(executionInfo, subquery, timerContext, executorService, null, false, null);
      BaseResultsBlock resultsBlock = instanceResponse.getResultsBlock();
      Preconditions.checkState(resultsBlock instanceof AggregationResultsBlock,
          "Got unexpected results block type: %s, expecting aggregation results",
          resultsBlock != null ? resultsBlock.getClass().getSimpleName() : null);
      Object result = ((AggregationResultsBlock) resultsBlock).getResults().get(0);
      Preconditions.checkState(result instanceof IdSet, "Got unexpected result type: %s, expecting IdSet",
          result != null ? result.getClass().getSimpleName() : null);
      // Rewrite the expression
      function.setFunctionName(TransformFunctionType.IN_ID_SET.name());
      arguments.set(1, ExpressionContext.forLiteral(RequestUtils.getLiteral(((IdSet) result).toBase64String())));
    } else {
      for (ExpressionContext argument : arguments) {
        handleSubquery(argument, executionInfo, timerContext, executorService, queryContext);
      }
    }
  }

  /// Applies `query.disableGroovy` of the queried table to theta sketch text filters: Groovy in them requires the
  /// setting to be `false`. Groovy elsewhere in the query is covered by the broker.
  private void checkGroovyInTextFilters(ServerQueryRequest queryRequest) {
    AggregationFunction[] aggregationFunctions = queryRequest.getQueryContext().getAggregationFunctions();
    if (aggregationFunctions == null) {
      return;
    }
    for (AggregationFunction aggregationFunction : aggregationFunctions) {
      if (aggregationFunction instanceof DistinctCountThetaSketchAggregationFunction thetaSketchFunction
          && thetaSketchFunction.hasGroovyInTextFilters()) {
        QueryConfig queryConfig = getQueryConfig(queryRequest);
        if (queryConfig == null || !Boolean.FALSE.equals(queryConfig.getDisableGroovy())) {
          throw QueryErrorCode.QUERY_VALIDATION.asException(
              "Groovy is not allowed in the text filters of " + aggregationFunction.getType().getName() + " on table: "
                  + queryRequest.getTableNameWithType()
                  + " because its query config does not set 'disableGroovy' to false");
        }
        return;
      }
    }
  }

  @Nullable
  private QueryConfig getQueryConfig(ServerQueryRequest queryRequest) {
    String tableName = queryRequest.getTableNameWithType();
    if (queryRequest.getTableSegmentsContexts() != null && !queryRequest.getTableSegmentsContexts().isEmpty()) {
      LogicalTableContext logicalTableContext =
          _instanceDataManager.getLogicalTableContext(TableNameBuilder.extractRawTableName(tableName));
      return logicalTableContext != null ? logicalTableContext.getLogicalTableConfig().getQueryConfig() : null;
    }
    TableDataManager tableDataManager = _instanceDataManager.getTableDataManager(tableName);
    return tableDataManager != null
        ? tableDataManager.getCachedTableConfigAndSchema().getLeft().getQueryConfig()
        : null;
  }

  /// Initializes scan-based query killing for this query. Sets up a [QueryScanCostContext]
  /// on the current thread's [QueryExecutionContext] so operators can push scan deltas, and
  /// caches the resolved per-query strategy so table-level overrides are applied only once.
  private void initScanBasedKilling(ServerQueryRequest queryRequest, String tableNameWithType) {
    QueryKillingManager killingManager = QueryKillingManager.getInstance();
    if (killingManager == null) {
      return;
    }
    QueryThreadContext ctx = QueryThreadContext.getIfAvailable();
    if (ctx == null) {
      return;
    }
    QueryExecutionContext execCtx = ctx.getExecutionContext();
    execCtx.setTableName(tableNameWithType);
    execCtx.setQueryId(queryRequest.getQueryId());
    execCtx.setQueryScanCostContext(new QueryScanCostContext());

    // Resolve and cache per-query strategy (applies table-level threshold overrides)
    QueryConfig queryConfig = null;
    TableDataManager tableDataManager = _instanceDataManager.getTableDataManager(tableNameWithType);
    if (tableDataManager != null) {
      TableConfig tableConfig = tableDataManager.getCachedTableConfigAndSchema().getLeft();
      if (tableConfig != null) {
        queryConfig = tableConfig.getQueryConfig();
      }
    }
    QueryKillingStrategy queryStrategy = killingManager.resolveQueryStrategy(queryConfig);
    if (queryStrategy != null) {
      execCtx.setCachedKillingStrategy(queryStrategy);
    }
    // Resolve and store per-table kill mode override (null = use cluster mode)
    if (queryConfig != null && queryConfig.getScanKillingMode() != null) {
      ScanKillingMode tableMode = ScanKillingMode.fromConfigValue(queryConfig.getScanKillingMode());
      if (tableMode != null) {
        execCtx.setEffectiveScanKillingMode(tableMode);
      } else {
        LOGGER.warn("Invalid scanKillingMode '{}' in QueryConfig for table {}, falling back to cluster mode",
            queryConfig.getScanKillingMode(), tableNameWithType);
      }
    }
  }

  private void addPrunerStats(InstanceResponseBlock instanceResponse, SegmentPrunerStatistics prunerStats) {
    instanceResponse.addMetadata(MetadataKey.NUM_SEGMENTS_PRUNED_INVALID.getName(),
        String.valueOf(prunerStats.getInvalidSegments()));
    instanceResponse.addMetadata(MetadataKey.NUM_SEGMENTS_PRUNED_BY_LIMIT.getName(),
        String.valueOf(prunerStats.getLimitPruned()));
    instanceResponse.addMetadata(MetadataKey.NUM_SEGMENTS_PRUNED_BY_VALUE.getName(),
        String.valueOf(prunerStats.getValuePruned()));
  }

  private Plan planCombineQuery(QueryContext queryContext, TimerContext timerContext, ExecutorService executorService,
      @Nullable ResultsBlockStreamer streamer, List<SegmentContext> selectedSegmentContexts,
      @Nullable PlanMaker planMakerOverride) {
    TimerContext.Timer planBuildTimer = timerContext.startNewPhaseTimer(ServerQueryPhase.BUILD_QUERY_PLAN);

    PlanMaker planMaker = planMakerOverride != null ? planMakerOverride : _planMaker;
    Plan queryPlan;
    if (streamer != null) {
      queryPlan = planMaker.makeStreamingInstancePlan(selectedSegmentContexts, queryContext, executorService, streamer);
    } else {
      queryPlan = planMaker.makeInstancePlan(selectedSegmentContexts, queryContext, executorService);
    }
    planBuildTimer.stopAndRecord();
    return queryPlan;
  }

  private InstanceResponseBlock execute(List<IndexSegment> indexSegments, QueryContext queryContext,
      TimerContext timerContext, ExecutorService executorService, ResultsBlockStreamer streamer,
      boolean enableStreaming, List<SegmentContext> selectedSegmentContexts, @Nullable PlanMaker planMakerOverride)
      throws TimeoutException {
    InstanceResponseBlock instanceResponse;
    @Nullable
    ResultsBlockStreamer actualStreamer = enableStreaming ? streamer : null;
    ExplainMode explainMode = queryContext.getExplain();
    switch (explainMode) {
      case DESCRIPTION:
        instanceResponse =
            executeDescribeExplain(indexSegments, queryContext, timerContext, executorService, actualStreamer,
                selectedSegmentContexts);
        break;
      case NODE:
        instanceResponse =
            executeNodeExplain(queryContext, timerContext, executorService, actualStreamer, selectedSegmentContexts);
        break;
      case NONE:
        instanceResponse =
            executeQuery(queryContext, timerContext, executorService, actualStreamer, selectedSegmentContexts,
                planMakerOverride);
        break;
      default:
        throw new IllegalStateException("Unsupported explain mode: " + explainMode);
    }
    return instanceResponse;
  }

  private InstanceResponseBlock executeQuery(QueryContext queryContext, TimerContext timerContext,
      ExecutorService executorService, @Nullable ResultsBlockStreamer streamer,
      List<SegmentContext> selectedSegmentContexts, @Nullable PlanMaker planMakerOverride)
      throws TimeoutException {
    if (selectedSegmentContexts.isEmpty()) {
      return new InstanceResponseBlock(ResultsBlockUtils.buildEmptyQueryResults(queryContext));
    }
    InstanceResponseBlock instanceResponse;
    Plan queryPlan = planCombineQuery(queryContext, timerContext, executorService, streamer, selectedSegmentContexts,
        planMakerOverride);
    // Sample to track usage of query planning, since it can be expensive for large segment lists.
    QueryThreadContext.checkTerminationAndSampleUsage("Server query planning");

    TimerContext.Timer planExecTimer = timerContext.startNewPhaseTimer(ServerQueryPhase.QUERY_PLAN_EXECUTION);
    instanceResponse = queryPlan.execute();
    planExecTimer.stopAndRecord();
    return instanceResponse;
  }

  private InstanceResponseBlock executeNodeExplain(QueryContext queryContext, TimerContext timerContext,
      ExecutorService executorService, @Nullable ResultsBlockStreamer streamer,
      List<SegmentContext> selectedSegmentContexts) {

    if (selectedSegmentContexts.isEmpty()) {
      ExplainInfo emptyNode = new ExplainInfo(ExplainPlanRows.ALL_SEGMENTS_PRUNED_ON_SERVER);
      ExplainV2ResultBlock explainResults = new ExplainV2ResultBlock(queryContext, emptyNode);

      return new InstanceResponseBlock(explainResults);
    }

    Plan queryPlan =
        planCombineQuery(queryContext, timerContext, executorService, streamer, selectedSegmentContexts, null);

    TimerContext.Timer planExecTimer = timerContext.startNewPhaseTimer(ServerQueryPhase.QUERY_PLAN_EXECUTION);

    InstanceResponseBlock instanceResponse;
    InstanceResponseOperator responseOperator = (InstanceResponseOperator) queryPlan.getPlanNode().run();
    try {
      responseOperator.prefetchAll();

      ExplainInfo explainInfo = responseOperator.getExplainInfo();
      ExplainV2ResultBlock block = new ExplainV2ResultBlock(queryContext, explainInfo);

      instanceResponse = new InstanceResponseBlock(block);
    } finally {
      responseOperator.releaseAll();
    }

    planExecTimer.stopAndRecord();
    return instanceResponse;
  }

  private InstanceResponseBlock executeDescribeExplain(List<IndexSegment> indexSegments, QueryContext queryContext,
      TimerContext timerContext, ExecutorService executorService, @Nullable ResultsBlockStreamer streamer,
      List<SegmentContext> selectedSegmentContexts) {
    if (selectedSegmentContexts.isEmpty()) {
      ExplainResultsBlock explainResults = new ExplainResultsBlock(queryContext);
      explainResults.addOperator(String.format(ExplainPlanRows.PLAN_START_FORMAT, indexSegments.size()),
          ExplainPlanRows.PLAN_START_IDS, ExplainPlanRows.PLAN_START_IDS);
      explainResults.addOperator(ExplainPlanRows.ALL_SEGMENTS_PRUNED_ON_SERVER, 3, 2);
      return new InstanceResponseBlock(explainResults);
    }

    Plan queryPlan =
        planCombineQuery(queryContext, timerContext, executorService, streamer, selectedSegmentContexts, null);

    TimerContext.Timer planExecTimer = timerContext.startNewPhaseTimer(ServerQueryPhase.QUERY_PLAN_EXECUTION);
    InstanceResponseBlock result = executeDescribeExplain(queryPlan, queryContext);
    planExecTimer.stopAndRecord();
    return result;
  }
}
