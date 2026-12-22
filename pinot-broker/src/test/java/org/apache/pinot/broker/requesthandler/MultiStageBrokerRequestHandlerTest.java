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
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.runtime.PairList;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.AllowAllAccessControlFactory;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.failuredetector.FailureDetectorFactory;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.proto.Broker;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.routing.MockRoutingManagerFactory;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.transport.server.routing.stats.ServerRoutingStatsManager;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.PlanFragment;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.physical.PinotDispatchPlanner;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.JoinNode.JoinStrategy;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.query.routing.WorkerMetadata;
import org.apache.pinot.query.runtime.operator.BaseMailboxReceiveOperator;
import org.apache.pinot.query.runtime.operator.LeafOperator;
import org.apache.pinot.query.runtime.operator.MailboxSendOperator;
import org.apache.pinot.query.runtime.operator.MultiStageOperator;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.runtime.plan.pipeline.PipelineBreakerOperator;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.query.service.dispatch.QueryDispatcher.QueryResult.StageCoverage;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResultImpl;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.eventlistener.query.BrokerQueryEventListenerFactory;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.trace.RequestScope;
import org.apache.pinot.spi.trace.Tracing;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.PlannerRuleNames;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.NetUtils;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.apache.pinot.util.TestUtils;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class MultiStageBrokerRequestHandlerTest extends QueryEnvironmentTestBase {

  @Test
  public void testDefaultHandlerRejectsNamedRefreshBeforePlanning()
      throws Exception {
    try (MockedConstruction<QueryDispatcher> ignored = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler = newHandler(new PinotConfiguration());
      try {
        BrokerResponse response = handleRefresh(handler, "SELECT col1 FROM a");
        assertEquals(response.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
        Assert.assertTrue(response.getExceptions().getFirst().getMessage().contains("single-stage query engine"));
      } finally {
        handler.shutDown();
      }
    }
  }

  @Test
  public void testRefreshRequiresUnrestrictedTableReadsWhenRowColumnAuthorizationIsDisabled()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, false);
    AccessControl accessControl = mock(AccessControl.class, Mockito.CALLS_REAL_METHODS);
    AccessControlFactory factory = mock(AccessControlFactory.class);
    when(factory.create()).thenReturn(accessControl);
    try (MockedConstruction<QueryDispatcher> ignored = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler =
          newHandler(config, mock(RoutingManager.class), mock(FailureDetector.class), null, factory);
      try {
        BrokerResponse response = handleRefresh(handler, "SELECT col1 FROM a");
        assertEquals(response.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
        assertTrue(response.getExceptions().getFirst().getMessage()
            .contains("Materialized-view refresh is not authorized"));
      } finally {
        handler.shutDown();
      }
    }
  }

  @Test
  public void testRefreshAuthorizesCompiledPlannedAndRoutedTables()
      throws Exception {
    RequesterIdentity publisher = newRefreshIdentity();
    AccessControl control = mock(AccessControl.class);
    when(control.canRefreshMaterializedView(publisher, "mv_OFFLINE", Set.of("mv_OFFLINE"))).thenReturn(true);
    AccessControlFactory factory = mock(AccessControlFactory.class);
    when(factory.create()).thenReturn(control);
    try (MockedConstruction<QueryDispatcher> ignored = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler = spy(newHandler(new PinotConfiguration(), mock(RoutingManager.class),
          mock(FailureDetector.class), null, factory));
      try {
        doReturn(mock(MultiStageBrokerRequestHandler.MaterializedViewRefreshValidator.class)).when(handler)
            .prepareMaterializedViewRefresh(anyString(), anyString(), any(), any(), any());
        String sql = "SELECT col1 FROM events";
        MultiStageBrokerRequestHandler.MaterializedViewRefreshValidator validator =
            handler.validateMaterializedViewRefresh(publisher, sql, CalciteSqlParser.compileToSqlNodeAndOptions(sql));

        WorkerMetadata worker = new WorkerMetadata(0, Map.of());
        worker.setLogicalTableSegmentsMap(Map.of("events_REALTIME", new SegmentsToQuery(List.of("segment"))));
        DispatchablePlanFragment fragment = mock(DispatchablePlanFragment.class);
        when(fragment.getWorkerMetadataList()).thenReturn(List.of(worker));
        DispatchableSubPlan plan = mock(DispatchableSubPlan.class);
        when(plan.getTableNames()).thenReturn(Set.of("analytics.events"));
        when(plan.getQueryStageMap()).thenReturn(Map.of(1, fragment));

        expectThrows(QueryException.class, () -> validator.validatePlan(Set.of("events"), plan));
        verify(control).canRefreshMaterializedView(publisher, "mv_OFFLINE",
            Set.of("mv_OFFLINE", "events", "analytics.events", "events_REALTIME"));
      } finally {
        handler.shutDown();
      }
    }
  }

  @Test
  public void testRefreshRejectsIncompleteAggregationAndStageStats() {
    BrokerResponseNativeV2 response = new BrokerResponseNativeV2();
    DataSchema schema = new DataSchema(new String[]{"col"}, new ColumnDataType[]{ColumnDataType.INT});
    response.setResultTable(new ResultTable(schema, List.<Object[]>of(new Object[]{42})));
    // With legacy stats suppressed the result has rows and no warning flags, even if upstream results were truncated.
    expectThrows(QueryException.class,
        () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, null, false));
    MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, null, true);
    expectThrows(QueryException.class,
        () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, List.of(), false));
    List<StageCoverage> complete = Arrays.asList(null, new StageCoverage(1, 0, 0));
    MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, complete, false);
    expectThrows(QueryException.class, () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response,
        List.of(new StageCoverage(1, 0, 1)), false));
    expectThrows(QueryException.class, () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response,
        List.of(new StageCoverage(1, 1, 0)), false));

    response.setRLSFiltersApplied(true);
    expectThrows(QueryException.class,
        () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, complete, false));
    response.setRLSFiltersApplied(false);
    response.mergeGroupsTrimmed(true);
    expectThrows(QueryException.class,
        () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(response, complete, false));
    BrokerResponseNativeV2 approximated = new BrokerResponseNativeV2();
    approximated.setResultTable(response.getResultTable());
    approximated.mergeApproximatedResult(true);
    expectThrows(QueryException.class,
        () -> MultiStageBrokerRequestHandler.validateCompleteRefreshResult(approximated, complete, false));
  }

  private static GrpcRequesterIdentity newRefreshIdentity() {
    return GrpcRequesterIdentity.fromRequest(Broker.BrokerRequest.newBuilder()
        .putMetadata(CommonConstants.Broker.Grpc.MATERIALIZED_VIEW_REFRESH, "true")
        .putMetadata(CommonConstants.Broker.Grpc.MATERIALIZED_VIEW_NAME, "mv_OFFLINE").build());
  }

  private static BrokerResponse handleRefresh(MultiStageBrokerRequestHandler handler, String query)
      throws Exception {
    return handleRefresh(handler, query, newRefreshIdentity());
  }

  private static BrokerResponse handleRefresh(MultiStageBrokerRequestHandler handler, String query,
      RequesterIdentity identity)
      throws Exception {
    return handler.handleRequest(JsonUtils.newObjectNode().put(CommonConstants.Broker.Request.SQL, query), null,
        identity, new DefaultRequestContext(), null);
  }

  @Test
  public void testOnQueryCompletionHookReceivesBrokerResponseForMse()
      throws Exception {
    // Verify that the overridable onQueryCompletion(RequestContext, BrokerResponse) hook is invoked
    // for the multi-stage engine path and receives the BrokerResponse that handleRequest() produced.
    // Mirrors the SSE-side test in BaseSingleStageBrokerRequestHandlerTest.
    AtomicReference<BrokerResponse> capturedResponse = new AtomicReference<>();

    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    BrokerQueryEventListenerFactory.init(config);
    BrokerMetrics.register(mock(BrokerMetrics.class));

    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);

    MultiStageBrokerRequestHandler handler =
        new MultiStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
            mock(RoutingManager.class), new AllowAllAccessControlFactory(), queryQuotaManager,
            mock(TableCache.class), mock(MultiStageQueryThrottler.class), mock(FailureDetector.class),
            ThreadAccountantUtils.getNoOpAccountant(), null, mock(WorkerManager.class), mock(WorkerManager.class)) {
          @Override
          public void start() {
            // Skip dispatcher.start() and Calcite warmupCompile — neither is needed for this hook test.
          }

          @Override
          public void shutDown() {
            // Match start() — no dispatcher was started, so there is nothing to shut down. Mirrors
            // the SSE-side BaseSingleStageBrokerRequestHandlerTest pattern.
          }

          @Override
          protected BrokerResponse handleRequest(long requestId, String query, SqlNodeAndOptions sqlNodeAndOptions,
              JsonNode request, @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext,
              @Nullable HttpHeaders httpHeaders, AccessControl accessControl) {
            // Bypass MSE planning/dispatch — all we need is a non-null response flowing back through
            // BaseBrokerRequestHandler.handleRequest, which is what fires the onQueryCompletion hook.
            return new BrokerResponseNativeV2();
          }

          @Override
          protected void onQueryCompletion(RequestContext requestContext, BrokerResponse brokerResponse) {
            capturedResponse.set(brokerResponse);
          }
        };

    try {
      handler.handleRequest("SELECT 1");
    } catch (Exception ignored) {
      // routing/auth may fail — we only care that the hook was called with a non-null response
    }
    Assert.assertNotNull(capturedResponse.get(),
        "onQueryCompletion hook must be called with the BrokerResponse from handleRequest for MSE");
  }

  /// The broker calls [MultiStageBrokerRequestHandler#prepareStageForDispatch] for each stage before it sends the stage
  /// to its workers, both to run the query and to explain it on the servers.
  @Test
  public void testPrepareStageForDispatchHook()
      throws Exception {
    int port1 = NetUtils.findOpenPort();
    int port2 = NetUtils.findOpenPort();
    MockRoutingManagerFactory factory = new MockRoutingManagerFactory(port1, port2);
    TABLE_SCHEMAS.forEach((tableName, schema) -> factory.registerTable(schema, tableName));
    SERVER1_SEGMENTS.forEach(
        (tableName, segments) -> segments.forEach(segment -> factory.registerSegment(port1, tableName, segment)));
    SERVER2_SEGMENTS.forEach(
        (tableName, segments) -> segments.forEach(segment -> factory.registerSegment(port2, tableName, segment)));
    RoutingManager routingManager = factory.buildRoutingManager(null);
    WorkerManager workerManager =
        new WorkerManager("Broker_localhost", "localhost", NetUtils.findOpenPort(), routingManager);
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    config.setProperty(CommonConstants.Broker.CONFIG_OF_IGNORE_MISSING_SEGMENTS, true);
    config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, true);
    BrokerQueryEventListenerFactory.init(config);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);
    AtomicReference<Map<String, String>> optionsAtPlanning = new AtomicReference<>();
    AtomicReference<DispatchableSubPlan> throttledPlan = new AtomicReference<>();
    RequesterIdentity publisher = newRefreshIdentity();
    AccessControl control = spy(new AllowAllAccessControlFactory().create());
    AccessControlFactory accessFactory = mock(AccessControlFactory.class);
    when(accessFactory.create()).thenReturn(control);
    try (MockedConstruction<QueryDispatcher> dispatchers = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler = new MultiStageBrokerRequestHandler(config, "testBrokerId",
          new BrokerRequestIdGenerator(), routingManager, accessFactory, queryQuotaManager,
          factory.buildTableCache(), mock(MultiStageQueryThrottler.class), mock(FailureDetector.class),
          ThreadAccountantUtils.getNoOpAccountant(), null, workerManager, workerManager) {
        @Override
        protected void prepareCompiledQueryForPlanning(QueryEnvironment.CompiledQuery compiledQuery, long requestId,
            RequestContext context, HttpHeaders headers) {
          optionsAtPlanning.set(Map.copyOf(compiledQuery.getOptions()));
        }

        @Override
        protected MaterializedViewRefreshValidator prepareMaterializedViewRefresh(String view, String query,
            SqlNodeAndOptions options, AccessControl accessControl, RequesterIdentity identity) {
          assertEquals(view, "mv_OFFLINE");
          assertSame(accessControl, control);
          return (compiledTables, plan) -> {
            assertEquals(options.getOptions().get(QueryOptionKey.IGNORE_MISSING_SEGMENTS), "false");
            assertEquals(compiledTables, Set.of("a"));
            assertEquals(plan.getTableNames(), Set.of("a"));
            if (identity != publisher) {
              throw QueryErrorCode.QUERY_VALIDATION.asException("Rejected refresh plan");
            }
          };
        }

        @Override
        protected void prepareStageForDispatch(DispatchablePlanFragment stage, Map<String, String> queryOptions) {
          stage.getCustomProperties().put("testKey", "stage" + stage.getPlanFragment().getFragmentId());
        }

        @Override
        protected int getEstimatedNumQueryThreads(DispatchableSubPlan dispatchableSubPlan) {
          throttledPlan.set(dispatchableSubPlan);
          return super.getEstimatedNumQueryThreads(dispatchableSubPlan);
        }
      };
      try {
        String query = "SELECT col1, COUNT(*) FROM a GROUP BY col1";

        BrokerResponse rejected =
            handleRefresh(handler, "SET ignoreMissingSegments=true; SET streamStats=false; " + query);
        assertEquals(rejected.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
        Assert.assertTrue(rejected.getExceptions().getFirst().getMessage().contains("Rejected refresh plan"));
        assertEquals(optionsAtPlanning.get().get(QueryOptionKey.IGNORE_MISSING_SEGMENTS), "false");
        assertEquals(optionsAtPlanning.get().get(QueryOptionKey.STREAM_STATS), "true");
        assertNull(throttledPlan.get());

        // A scoped refresh grant can admit this publisher without making the table readable by everyone.
        doReturn(false).when(control).allowsUnrestrictedTableReads(anySet());
        doReturn(true).when(control).canRefreshMaterializedView(same(publisher), eq("mv_OFFLINE"),
            eq(Set.of("mv_OFFLINE")));
        BrokerResponse denied = handleRefresh(handler, query, publisher);
        assertEquals(denied.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
        assertTrue(denied.getExceptions().getFirst().getMessage()
            .contains("Materialized-view refresh is not authorized"));
        verify(control).canRefreshMaterializedView(same(publisher), eq("mv_OFFLINE"), eq(Set.of("mv_OFFLINE", "a")));
        assertNull(throttledPlan.get());

        // Once the complete table set is authorized, the same request reaches the normal query throttler.
        doReturn(true).when(control).canRefreshMaterializedView(same(publisher), eq("mv_OFFLINE"),
            eq(Set.of("mv_OFFLINE", "a")));
        BrokerResponse authorized = handleRefresh(handler, query, publisher);
        assertEquals(authorized.getExceptions().getFirst().getErrorCode(), QueryErrorCode.EXECUTION_TIMEOUT.getId());
        assertNotNull(throttledPlan.getAndSet(null));

        // Even an authorized publisher cannot refresh from a row-filtered query.
        optionsAtPlanning.set(null);
        doReturn(new TableRowColAccessResultImpl(List.of("col1 > 0"))).when(control).getRowColFilters(publisher, "a");
        BrokerResponse filtered = handleRefresh(handler, query, publisher);
        QueryProcessingException error = filtered.getExceptions().getFirst();
        assertEquals(error.getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
        assertTrue(error.getMessage().contains("error details are withheld because row-level security applies"));
        assertNull(optionsAtPlanning.get());

        // The mocked throttler stops the query before it runs
        BrokerResponse response = handler.handleRequest(query);
        assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.EXECUTION_TIMEOUT.getId());
        assertNull(optionsAtPlanning.get().get(QueryOptionKey.STREAM_STATS));
        Map<Integer, DispatchablePlanFragment> stages = throttledPlan.get().getQueryStageMap();
        assertEquals(stages.size(), 3);
        stages.forEach(
            (stageId, stage) -> assertEquals(stage.getCustomProperties().get("testKey"), "stage" + stageId));

        handler.handleRequest("SET " + QueryOptionKey.EXPLAIN_ASKING_SERVERS + " = true; EXPLAIN PLAN FOR " + query);
        ArgumentCaptor<DispatchablePlanFragment> explainedStages =
            ArgumentCaptor.forClass(DispatchablePlanFragment.class);
        verify(dispatchers.constructed().get(0), atLeastOnce())
            .explain(any(), explainedStages.capture(), anyLong(), any());
        for (DispatchablePlanFragment stage : explainedStages.getAllValues()) {
          assertEquals(stage.getCustomProperties().get("testKey"), "stage" + stage.getPlanFragment().getFragmentId());
        }
      } finally {
        handler.shutDown();
      }
    }
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsInjectsStreamingGroupByFlushThreshold()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingGroupByFlushThreshold("5000");

    Map<String, String> queryOptions = new HashMap<>();
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD), "5000",
        "Broker default should be injected when query option is absent");
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsPerQueryOverrideWins()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingGroupByFlushThreshold("5000");

    Map<String, String> queryOptions = new HashMap<>();
    queryOptions.put(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD, "0");
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD), "0",
        "Per-query SET = 0 must override the broker default");

    queryOptions.clear();
    queryOptions.put(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD, "100");
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD), "100",
        "Per-query SET must take precedence over the broker default");
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsNoInjectionWhenConfigUnset()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingGroupByFlushThreshold(null);

    Map<String, String> queryOptions = new HashMap<>();
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertFalse(queryOptions.containsKey(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD),
        "No option should be injected when the broker default is unset");
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsInjectsStreamingDistinctFlushThreshold()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingDistinctFlushThreshold("5000");

    Map<String, String> queryOptions = new HashMap<>();
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD), "5000",
        "Broker default should be injected when query option is absent");
    Assert.assertFalse(queryOptions.containsKey(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD),
        "The distinct default must not also enable streaming group-by");
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsStreamingDistinctPerQueryOverrideWins()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingDistinctFlushThreshold("5000");

    Map<String, String> queryOptions = new HashMap<>();
    queryOptions.put(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD, "0");
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD), "0",
        "Per-query SET = 0 must override the broker default");

    queryOptions.clear();
    queryOptions.put(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD, "100");
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertEquals(queryOptions.get(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD), "100",
        "Per-query SET must take precedence over the broker default");
  }

  @Test
  public void testMergeStageStatsTotalMemAllocatedBytes() {
    StatMap<BaseMailboxReceiveOperator.StatKey> rootReceive = new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
        .merge(BaseMailboxReceiveOperator.StatKey.ALLOCATED_MEMORY_BYTES, 100_000L);
    StatMap<BaseMailboxReceiveOperator.StatKey> breakerReceive =
        new StatMap<>(BaseMailboxReceiveOperator.StatKey.class)
            .merge(BaseMailboxReceiveOperator.StatKey.ALLOCATED_MEMORY_BYTES, 1L);
    StatMap<PipelineBreakerOperator.StatKey> breaker = new StatMap<>(PipelineBreakerOperator.StatKey.class)
        .merge(PipelineBreakerOperator.StatKey.ALLOCATED_MEMORY_BYTES, 10L);
    StatMap<LeafOperator.StatKey> leaf = new StatMap<>(LeafOperator.StatKey.class)
        .merge(LeafOperator.StatKey.ALLOCATED_MEMORY_BYTES, 100L)
        .merge(LeafOperator.StatKey.THREAD_MEM_ALLOCATED_BYTES, 1_000L);
    StatMap<MailboxSendOperator.StatKey> send = new StatMap<>(MailboxSendOperator.StatKey.class)
        .merge(MailboxSendOperator.StatKey.ALLOCATED_MEMORY_BYTES, 10_000L);

    // Stage 1 is a leaf stage with a pipeline breaker, flattened the same way in legacy and stream stats modes
    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageBrokerRequestHandler.mergeStageStats(brokerResponse, List.of(
        new MultiStageQueryStats.StageStats.Closed(List.of(MultiStageOperator.Type.MAILBOX_RECEIVE),
            List.of(rootReceive)),
        new MultiStageQueryStats.StageStats.Closed(
            List.of(MultiStageOperator.Type.MAILBOX_RECEIVE, MultiStageOperator.Type.PIPELINE_BREAKER,
                MultiStageOperator.Type.LEAF, MultiStageOperator.Type.MAILBOX_SEND),
            List.of(breakerReceive, breaker, leaf, send))));

    // Op chain roots (stage roots and the breaker) plus the leaf threads, but not the breaker's receive or the leaf's
    // own op chain allocation, which their roots already include
    assertEquals(brokerResponse.getTotalMemAllocatedBytes(), 100_000L + 10_000L + 1_000L + 10L);
  }

  @Test
  public void testApplyBrokerDefaultQueryOptionsNoStreamingDistinctInjectionWhenConfigUnset()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingDistinctFlushThreshold(null);

    Map<String, String> queryOptions = new HashMap<>();
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertFalse(queryOptions.containsKey(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD),
        "No option should be injected when the broker default is unset");
  }

  @Test
  public void testDispatchMaxInboundMessageSizeFromConfig()
      throws Exception {
    assertEquals(newHandler(new PinotConfiguration()).getQueryDispatcher().getDispatchMaxInboundMessageSizeBytes(),
        MultiStageQueryRunner.DEFAULT_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES);
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(MultiStageQueryRunner.KEY_OF_DISPATCH_CHANNEL_MAX_INBOUND_MESSAGE_SIZE_BYTES, "12345678");
    assertEquals(newHandler(config).getQueryDispatcher().getDispatchMaxInboundMessageSizeBytes(), 12_345_678);
  }

  @Test
  public void testDefaultDisabledPlannerRulesFromClusterConfig() {
    // ServiceStartableUtils.applyClusterConfig applies cluster configs with setProperty, which doesn't split lists
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES,
        "SortJoinCopy, AggregateUnionAggregate,");
    assertEquals(MultiStageBrokerRequestHandler.getDefaultDisabledPlannerRules(config),
        Set.of(PlannerRuleNames.SORT_JOIN_COPY, PlannerRuleNames.AGGREGATE_UNION_AGGREGATE));
  }

  @Test
  public void testDefaultDisabledPlannerRulesUnsetOrEmpty() {
    assertEquals(MultiStageBrokerRequestHandler.getDefaultDisabledPlannerRules(new PinotConfiguration()),
        CommonConstants.Broker.DEFAULT_DISABLED_RULES);

    // An empty value disables no rules instead of falling back to the defaults
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_MSE_PLANNER_DISABLED_RULES, "");
    assertEquals(MultiStageBrokerRequestHandler.getDefaultDisabledPlannerRules(config), Set.of());
  }

  @Test
  public void testQueryFingerprintingReloadsWithoutRecreatingHandler()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandler(new PinotConfiguration());
    handler.getQueryDispatcher().start();
    String key = CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_QUERY_FINGERPRINTING;
    try {
      assertQueryFingerprint(handler, true);
      handler.onChange(Set.of(key), Map.of(key, "false"));
      assertQueryFingerprint(handler, false);
      handler.onChange(Set.of(key), Map.of(key, "true"));
      assertQueryFingerprint(handler, true);
      handler.onChange(Set.of(key), Map.of(key, "false"));
      assertQueryFingerprint(handler, false);
      handler.onChange(Set.of(key), Map.of());
      assertQueryFingerprint(handler, true);
    } finally {
      handler.shutDown();
    }
  }

  @Test
  public void testQueryHashStillPropagatesWhenFingerprintingDisabledDuringRequest()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandler(new PinotConfiguration());
    handler.getQueryDispatcher().start();
    String key = CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_QUERY_FINGERPRINTING;
    try (RequestScope requestContext = spy(Tracing.getTracer().createRequestScope())) {
      // Turn fingerprinting off immediately after this query generates its fingerprint, before compilation.
      doAnswer(invocation -> {
        invocation.callRealMethod();
        handler.onChange(Set.of(key), Map.of(key, "false"));
        return null;
      }).when(requestContext).setQueryFingerprint(any(QueryFingerprint.class));
      assertQueryFingerprint(handler, requestContext, true);
      assertQueryFingerprint(handler, false);
    } finally {
      handler.shutDown();
    }
  }

  private static void assertQueryFingerprint(MultiStageBrokerRequestHandler handler, boolean expected)
      throws Exception {
    try (RequestScope requestContext = Tracing.getTracer().createRequestScope()) {
      assertQueryFingerprint(handler, requestContext, expected);
    }
  }

  private static void assertQueryFingerprint(MultiStageBrokerRequestHandler handler, RequestScope requestContext,
      boolean expected)
      throws Exception {
    String sql = "SELECT col FROM missingTable WHERE col = 100";
    SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions(sql);
    requestContext.setRequestArrivalTimeMillis(System.currentTimeMillis());
    // The missing table stops planning before dispatch; fingerprint generation and propagation still run.
    handler.handleRequest(1L, sql, sqlNodeAndOptions, JsonUtils.newObjectNode(), null, requestContext, null,
        new AllowAllAccessControlFactory().create());
    QueryFingerprint fingerprint = requestContext.getQueryFingerprint();
    String workerQueryHash = sqlNodeAndOptions.getOptions().get(QueryOptionKey.QUERY_HASH);
    if (expected) {
      assertNotNull(fingerprint);
      assertEquals(workerQueryHash, fingerprint.getQueryHash());
    } else {
      assertNull(fingerprint);
      assertNull(workerQueryHash);
    }
  }

  @Test
  public void testPoolAffinityIsOffByDefault()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newPoolAffinityHandler(null, null);
    Map<String, String> queryOptions = new HashMap<>();
    handler.applyPoolAffinity(queryOptions, 0);
    assertNull(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS));
  }

  @Test
  public void testPoolAffinityPrefersTheQueryPoolThenTheBrokerPool()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newPoolAffinityHandler(true, "1");
    // The broker's own pool, whatever the request id
    for (long requestId = 0; requestId < 4; requestId++) {
      Map<String, String> queryOptions = new HashMap<>();
      handler.applyPoolAffinity(queryOptions, requestId);
      assertEquals(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS), "1");
    }
    // A pool set by the query wins
    Map<String, String> queryOptions = new HashMap<>(Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"));
    handler.applyPoolAffinity(queryOptions, 0);
    assertEquals(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS), "0");
  }

  @Test
  public void testPoolAffinityWithoutBrokerPoolRotatesOverTheServerPools()
      throws Exception {
    // Pools 0 and 1, plus a server without pool that must be ignored
    MultiStageBrokerRequestHandler handler = newPoolAffinityHandler(true, null);
    for (long requestId = 0; requestId < 6; requestId++) {
      Map<String, String> queryOptions = new HashMap<>();
      handler.applyPoolAffinity(queryOptions, requestId);
      assertEquals(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS), Long.toString(requestId % 2));
    }
  }

  @Test
  public void testPoolAffinityWithoutAnyPoolLeavesTheQueryUnchanged()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_POOL_AFFINITY_ENABLED, "true");
    // Created before the stubbing: Mockito rejects a mock created while another one is being stubbed
    Map<String, ServerInstance> servers = Map.of("server", serverInPool(CommonConstants.Broker.FALLBACK_POOL_ID));
    RoutingManager routingManager = mock(RoutingManager.class);
    when(routingManager.getEnabledServerInstanceMap()).thenReturn(servers);
    MultiStageBrokerRequestHandler handler =
        newHandler(config, routingManager, mock(FailureDetector.class), null);
    Map<String, String> queryOptions = new HashMap<>();
    handler.applyPoolAffinity(queryOptions, 0);
    assertNull(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS));
  }

  @Test
  public void testPoolAffinityClusterConfigAppliesLive()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newPoolAffinityHandler(null, "1");
    String key = CommonConstants.Broker.CONFIG_OF_MSE_POOL_AFFINITY_ENABLED;
    assertPoolAffinity(handler, null);
    handler.onChange(Set.of(key), Map.of(key, "true"));
    assertPoolAffinity(handler, "1");
    // An invalid value keeps the current state
    handler.onChange(Set.of(key), Map.of(key, "yes"));
    assertPoolAffinity(handler, "1");
    handler.onChange(Set.of(key), Map.of(key, "false"));
    assertPoolAffinity(handler, null);
    // Removing the cluster config restores the broker config (off)
    handler.onChange(Set.of(key), Map.of(key, "true"));
    handler.onChange(Set.of(key), Map.of());
    assertPoolAffinity(handler, null);
    // Other keys leave it unchanged
    handler.onChange(Set.of(key), Map.of(key, "true"));
    handler.onChange(Set.of("some.other.key"), Map.of());
    assertPoolAffinity(handler, "1");
  }

  private static void assertPoolAffinity(MultiStageBrokerRequestHandler handler, @Nullable String expectedPool) {
    Map<String, String> queryOptions = new HashMap<>();
    handler.applyPoolAffinity(queryOptions, 0);
    assertEquals(queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS), expectedPool);
  }

  /// Returns a handler with the given pool affinity broker config and broker pool (each unset when `null`), over
  /// enabled servers in pools 0 and 1, plus one server without pool.
  private static MultiStageBrokerRequestHandler newPoolAffinityHandler(@Nullable Boolean enabled,
      @Nullable String brokerPool)
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    if (enabled != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_POOL_AFFINITY_ENABLED, enabled.toString());
    }
    if (brokerPool != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_POOL, brokerPool);
    }
    // Created before the stubbing: Mockito rejects a mock created while another one is being stubbed
    Map<String, ServerInstance> servers =
        Map.of("s1_a", serverInPool(0), "s1_b", serverInPool(1), "s2_a", serverInPool(0), "s2_b", serverInPool(1),
            "noPool", serverInPool(CommonConstants.Broker.FALLBACK_POOL_ID));
    RoutingManager routingManager = mock(RoutingManager.class);
    when(routingManager.getEnabledServerInstanceMap()).thenReturn(servers);
    return newHandler(config, routingManager, mock(FailureDetector.class), null);
  }

  private static ServerInstance serverInPool(int pool) {
    ServerInstance serverInstance = mock(ServerInstance.class);
    when(serverInstance.getPool()).thenReturn(pool);
    return serverInstance;
  }

  private static MultiStageBrokerRequestHandler newHandlerWithStreamingGroupByFlushThreshold(
      @Nullable String streamingGroupByFlushThreshold)
      throws Exception {
    return newHandlerWithFlushThresholds(streamingGroupByFlushThreshold, null);
  }

  private static MultiStageBrokerRequestHandler newHandlerWithStreamingDistinctFlushThreshold(
      @Nullable String streamingDistinctFlushThreshold)
      throws Exception {
    return newHandlerWithFlushThresholds(null, streamingDistinctFlushThreshold);
  }

  private static MultiStageBrokerRequestHandler newHandlerWithFlushThresholds(
      @Nullable String streamingGroupByFlushThreshold, @Nullable String streamingDistinctFlushThreshold)
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    if (streamingGroupByFlushThreshold != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD,
          streamingGroupByFlushThreshold);
    }
    if (streamingDistinctFlushThreshold != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD,
          streamingDistinctFlushThreshold);
    }
    return newHandler(config);
  }

  private static MultiStageBrokerRequestHandler newHandler(PinotConfiguration config)
      throws Exception {
    return newHandler(config, mock(RoutingManager.class), mock(FailureDetector.class), null);
  }

  private static MultiStageBrokerRequestHandler newHandler(PinotConfiguration config, RoutingManager routingManager,
      FailureDetector failureDetector, @Nullable MultiClusterRoutingContext multiClusterRoutingContext)
      throws Exception {
    return newHandler(config, routingManager, failureDetector, multiClusterRoutingContext,
        new AllowAllAccessControlFactory());
  }

  private static MultiStageBrokerRequestHandler newHandler(PinotConfiguration config, RoutingManager routingManager,
      FailureDetector failureDetector, @Nullable MultiClusterRoutingContext multiClusterRoutingContext,
      AccessControlFactory accessControlFactory)
      throws Exception {
    return newHandler(config, routingManager, failureDetector, multiClusterRoutingContext, accessControlFactory,
        mock(TableCache.class));
  }

  private static MultiStageBrokerRequestHandler newHandler(PinotConfiguration config, RoutingManager routingManager,
      FailureDetector failureDetector, @Nullable MultiClusterRoutingContext multiClusterRoutingContext,
      AccessControlFactory accessControlFactory, TableCache tableCache)
      throws Exception {
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    BrokerQueryEventListenerFactory.init(config);
    BrokerMetrics.register(mock(BrokerMetrics.class));

    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);

    return new MultiStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
        routingManager, accessControlFactory, queryQuotaManager,
        tableCache, mock(MultiStageQueryThrottler.class), failureDetector,
        ThreadAccountantUtils.getNoOpAccountant(), multiClusterRoutingContext, mock(WorkerManager.class),
        mock(WorkerManager.class)) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
        super.shutDown();
      }
    };
  }

  @Test
  public void testThrottlerAcquiresAndReleasesCappedEstimate()
      throws Exception {
    MultiStageQueryThrottler throttler = mock(MultiStageQueryThrottler.class);
    when(throttler.getMaxPermits()).thenReturn(1);
    when(throttler.tryAcquire(anyInt(), anyLong(), any())).thenReturn(true);
    // The table has no segments, so the broker runs the query without dispatching it to the server
    MockRoutingManagerFactory factory = new MockRoutingManagerFactory(1);
    factory.registerTable(TABLE_SCHEMAS.get("c_OFFLINE"), "c_OFFLINE");
    factory.registerEmptyTable("c_OFFLINE");
    RoutingManager routingManager = factory.buildRoutingManager(null);
    WorkerManager workerManager =
        new WorkerManager("Broker_localhost", "localhost", NetUtils.findOpenPort(), routingManager);
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    BrokerQueryEventListenerFactory.init(config);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    MultiStageBrokerRequestHandler handler = new MultiStageBrokerRequestHandler(config, "testBrokerId",
        new BrokerRequestIdGenerator(), routingManager, new AllowAllAccessControlFactory(), queryQuotaManager,
        factory.buildTableCache(), throttler, mock(FailureDetector.class), ThreadAccountantUtils.getNoOpAccountant(),
        null, workerManager, workerManager) {
      @Override
      protected int getEstimatedNumQueryThreads(DispatchableSubPlan dispatchableSubPlan) {
        return 10;
      }
    };

    BrokerResponse response = handler.handleRequest("SELECT COUNT(*) FROM c");
    assertEquals(response.getExceptions().size(), 0, response.getExceptions().toString());
    // The estimate of 10 threads is capped to the throttler limit of 1
    verify(throttler).tryAcquire(eq(1), anyLong(), any());
    verify(throttler).release(1);

    // With limiting disabled, the estimate is not capped
    when(throttler.getMaxPermits()).thenReturn(Integer.MAX_VALUE);
    response = handler.handleRequest("SELECT COUNT(*) FROM c");
    assertEquals(response.getExceptions().size(), 0, response.getExceptions().toString());
    verify(throttler).tryAcquire(eq(10), anyLong(), any());
    verify(throttler).release(10);
  }

  /// An access control can return an empty RLS filter list for a table without row filters. No predicate is attached
  /// for it, so the response must not report that RLS filters were applied.
  @Test
  public void testApplyRlsFiltersIgnoresEmptyFilterList()
      throws Exception {
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.getRowColFilters(any(), eq("empty"))).thenReturn(new TableRowColAccessResultImpl(List.of()));
    when(accessControl.getRowColFilters(any(), eq("absent"))).thenReturn(TableRowColAccessResultImpl.unrestricted());
    when(accessControl.getRowColFilters(any(), eq("filtered"))).thenReturn(
        new TableRowColAccessResultImpl(List.of("col1 = 'a'", "col2 = 'b'")));
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    MultiStageBrokerRequestHandler handler = newHandler(new PinotConfiguration(), mock(RoutingManager.class),
        mock(FailureDetector.class), null, accessControlFactory);

    Map<String, String> queryOptions = new HashMap<>();
    Assert.assertFalse(handler.applyRlsFilters(null, Set.of("empty", "absent"), Set.of(), queryOptions));
    assertEquals(queryOptions, Map.of());

    Assert.assertTrue(handler.applyRlsFilters(null, Set.of("empty", "absent", "filtered"), Set.of(), queryOptions));
    assertEquals(queryOptions,
        Map.of(RlsUtils.buildRlsFilterKey("filtered"), "( col1 = 'a' ) AND ( col2 = 'b' )"));

    when(accessControl.getRowColFilters(any(), eq("filtered"))).thenReturn(
        new TableRowColAccessResultImpl(List.of("lookup('dimension', 'name', 'id', col1) = 'a'")));
    expectThrows(QueryException.class,
        () -> handler.applyRlsFilters(null, Set.of("filtered"), Set.of(), new HashMap<>()));
  }

  @Test
  public void testLogicalTableSourceAuthorization()
      throws Exception {
    String logicalName = "analytics.Events";
    String requestedName = "analytics.events";
    String configuredSource = "analytics.EventsArchive_OFFLINE";
    String routedSource = "analytics.EventsCurrent_REALTIME";
    LogicalTableConfig config = new LogicalTableConfig();
    config.setPhysicalTableConfigMap(Map.of(configuredSource, new PhysicalTableConfig()));
    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualLogicalTableName(requestedName)).thenReturn(logicalName);
    when(tableCache.getLogicalTableConfig(logicalName)).thenReturn(config);
    QueryEnvironment.CompiledQuery query = mock(QueryEnvironment.CompiledQuery.class);
    when(query.getTableNames()).thenReturn(Set.of(requestedName));
    Map<String, String> queryOptions = new HashMap<>();
    when(query.getOptions()).thenReturn(queryOptions);

    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(any(), eq(TargetType.TABLE), anyString(), eq(Actions.Table.QUERY))).thenReturn(true);
    when(accessControl.authorize(any(), eq(Set.of(logicalName)))).thenReturn(TableAuthorizationResult.success());
    when(accessControl.authorizePhysicalTables(any(), eq(Set.of(configuredSource))))
        .thenReturn(new TableAuthorizationResult(Set.of(configuredSource)), TableAuthorizationResult.success());
    when(accessControl.authorizePhysicalTables(any(), eq(Set.of(routedSource))))
        .thenReturn(new TableAuthorizationResult(Set.of(routedSource)), TableAuthorizationResult.success());
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    RequesterIdentity requester = mock(RequesterIdentity.class);
    HttpHeaders headers = mock(HttpHeaders.class);
    try (MockedConstruction<QueryDispatcher> ignored = mockConstruction(QueryDispatcher.class)) {
      PinotConfiguration settings = new PinotConfiguration(Map.of(
          CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, true));
      when(accessControl.getRowFiltersForLogicalScan(requester, logicalName))
          .thenReturn(Optional.of(List.of("id > 0")));
      MultiStageBrokerRequestHandler handler = newHandler(settings, mock(RoutingManager.class),
          mock(FailureDetector.class), null, accessControlFactory, tableCache);
      try {
        WebApplicationException denied = expectThrows(WebApplicationException.class,
            () -> handler.checkAuthorization(requester, new DefaultRequestContext(), headers, query));
        assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
        Assert.assertTrue(handler.checkAuthorization(requester, new DefaultRequestContext(), headers, query));
        Assert.assertTrue(RlsUtils.isRlsAppliedForTable(queryOptions, logicalName));
        Assert.assertFalse(RlsUtils.isRlsAppliedForTable(queryOptions, requestedName));

        // A plan can route a different source after a mapping refresh.
        WorkerMetadata worker = new WorkerMetadata(0, Map.of());
        worker.setLogicalTableSegmentsMap(Map.of(routedSource, new SegmentsToQuery(List.of("segment"))));
        DispatchablePlanFragment fragment = mock(DispatchablePlanFragment.class);
        when(fragment.getTableName()).thenReturn(logicalName);
        when(fragment.getWorkerMetadataList()).thenReturn(List.of(worker));
        assertEquals(handler.authorizePlannedSources(requester, new DefaultRequestContext(), headers,
            List.of(fragment)).getFailedTables(), Set.of(routedSource));
        Assert.assertTrue(handler.authorizePlannedSources(requester, new DefaultRequestContext(), headers,
            List.of(fragment)).hasAccess());
        Assert.assertTrue(handler.authorizeServerExplainSources(requester, new DefaultRequestContext(), headers,
            fragment, Map.of()).hasAccess());
        assertEquals(handler.authorizeServerExplainSources(requester, new DefaultRequestContext(), headers,
            fragment, queryOptions).getFailedTables(), Set.of(logicalName));

        when(accessControl.getRowFiltersForLogicalScan(requester, logicalName)).thenReturn(Optional.empty());
        assertEquals(expectThrows(WebApplicationException.class,
            () -> handler.checkAuthorization(requester, new DefaultRequestContext(), headers, query))
            .getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
        when(accessControl.hasPhysicalTableRowFilters(requester, routedSource)).thenReturn(true);
        assertEquals(handler.authorizePlannedSources(requester, new DefaultRequestContext(), headers, List.of(fragment))
            .getFailedTables(), Set.of(routedSource));
        when(accessControl.hasPhysicalTableRowFilters(requester, configuredSource)).thenReturn(true);
        assertEquals(expectThrows(WebApplicationException.class,
            () -> handler.checkAuthorization(requester, new DefaultRequestContext(), headers, query))
            .getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
      } finally {
        handler.shutDown();
      }
    }
  }

  @Test
  public void testLookupJoinRowFilters() {
    DataSchema schema = new DataSchema(new String[]{"id"}, new ColumnDataType[]{ColumnDataType.INT});
    TableScanNode fact = new TableScanNode(1, schema, null, List.of(), "fact", List.of("id"));
    TableScanNode dimension = new TableScanNode(1, schema, null, List.of(), "db.dimension", List.of("id"));
    ProjectNode projectedDimension = new ProjectNode(1, schema, null, List.of(dimension),
        List.of(new RexExpression.InputRef(0)));
    for (PlanNode rightInput : List.of(dimension, projectedDimension)) {
      DispatchableSubPlan lookupPlan = joinPlan(fact, rightInput, JoinStrategy.LOOKUP);
      MultiStageBrokerRequestHandler.checkLookupJoinRowFilters(lookupPlan, null);
      MultiStageBrokerRequestHandler.checkLookupJoinRowFilters(lookupPlan, Set.of("fact_OFFLINE")::contains);

      WebApplicationException denied = expectThrows(WebApplicationException.class,
          () -> MultiStageBrokerRequestHandler.checkLookupJoinRowFilters(lookupPlan,
              Set.of("db.Dimension_OFFLINE")::contains));
      assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    }
    MultiStageBrokerRequestHandler.checkLookupJoinRowFilters(joinPlan(fact, dimension, JoinStrategy.HASH),
        Set.of("db.Dimension_OFFLINE")::contains);
  }

  private static DispatchableSubPlan joinPlan(PlanNode fact, PlanNode dimension, JoinStrategy strategy) {
    JoinNode join = new JoinNode(1, fact.getDataSchema(), null, List.of(fact, dimension), JoinRelType.SEMI,
        List.of(0), List.of(0), List.of(), strategy);
    DispatchablePlanFragment fragment = new DispatchablePlanFragment(new PlanFragment(1, join, List.of()));
    fragment.setTableName("db.Dimension");
    return new DispatchableSubPlan(PairList.of(0, "id"), Map.of(1, fragment), Set.of("fact", "db.dimension"), Map.of(),
        0);
  }

  /// The failure detector keeps an instance unhealthy while any retrier returns UNHEALTHY for it. A multi-stage worker
  /// that is not an enabled server of the routing manager, for example a server of a remote cluster, must recover
  /// once the dispatch channel to it is READY, with the retriers of all request handlers registered.
  @Test
  public void testFailureDetectorRecoversWorkerOutsideRoutingManager()
      throws Exception {
    String workerId = "Server_remote_8098";
    PinotConfiguration failureDetectorConfig = new PinotConfiguration();
    failureDetectorConfig.setProperty(CommonConstants.Broker.FailureDetector.CONFIG_OF_TYPE,
        CommonConstants.Broker.FailureDetector.Type.CONNECTION.name());
    failureDetectorConfig.setProperty(CommonConstants.Broker.FailureDetector.CONFIG_OF_RETRY_INITIAL_DELAY_MS, 100);
    failureDetectorConfig.setProperty(CommonConstants.Broker.FailureDetector.CONFIG_OF_RETRY_DELAY_FACTOR, 1);
    // Recover only through the retriers, not because the retries ran out
    failureDetectorConfig.setProperty(CommonConstants.Broker.FailureDetector.CONFIG_OF_MAX_RETRIES, 1_000);
    FailureDetector failureDetector =
        FailureDetectorFactory.getFailureDetector(failureDetectorConfig, BrokerMetrics.noop());
    failureDetector.registerHealthyServerNotifier(instanceId -> {
    });
    failureDetector.registerUnhealthyServerNotifier(instanceId -> {
    });
    failureDetector.start();
    RoutingManager routingManager = mock(RoutingManager.class);
    when(routingManager.getEnabledServerInstanceMap()).thenReturn(Map.of());
    BrokerQueryEventListenerFactory.init(new PinotConfiguration());
    // Like the broker starter, register the retriers of the single-stage handlers first
    SingleConnectionBrokerRequestHandler singleConnectionHandler =
        new SingleConnectionBrokerRequestHandler(new PinotConfiguration(), "testBrokerId",
            new BrokerRequestIdGenerator(), routingManager, new AllowAllAccessControlFactory(), null, null, null, null,
            mock(ServerRoutingStatsManager.class), failureDetector, ThreadAccountantUtils.getNoOpAccountant(), null,
            null);
    GrpcBrokerRequestHandler grpcHandler =
        new GrpcBrokerRequestHandler(new PinotConfiguration(), "testBrokerId", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), null, null, failureDetector,
            ThreadAccountantUtils.getNoOpAccountant(), null);
    AtomicReference<FailureDetector.ServerState> workerState =
        new AtomicReference<>(FailureDetector.ServerState.UNHEALTHY);
    try (MockedConstruction<QueryDispatcher> dispatchers = mockConstruction(QueryDispatcher.class,
        (dispatcher, context) -> when(dispatcher.checkConnectivityToInstance(workerId)).thenAnswer(
            invocation -> workerState.get()))) {
      newHandler(new PinotConfiguration(), routingManager, failureDetector, null);
      QueryDispatcher dispatcher = dispatchers.constructed().get(0);
      failureDetector.markServerUnhealthy(workerId, "remote");

      // The dispatch channel to the worker is not READY
      verify(dispatcher, timeout(5_000L).atLeast(3)).checkConnectivityToInstance(workerId);
      assertEquals(failureDetector.getUnhealthyServers(), Set.of(workerId));

      workerState.set(FailureDetector.ServerState.HEALTHY);
      TestUtils.waitForCondition(aVoid -> failureDetector.getUnhealthyServers().isEmpty(), 5_000L,
          "The worker did not recover");
    } finally {
      failureDetector.stop();
      singleConnectionHandler.shutDown();
      grpcHandler.shutDown();
    }
  }

  /// The retrier checks a server at its current address, in this cluster or with multi-cluster routing in a remote
  /// cluster. It checks other instances at the address that a query was last dispatched to.
  @Test
  public void testRetryUnhealthyServerChecksCurrentAddress()
      throws Exception {
    ServerInstance localServer = mock(ServerInstance.class);
    ServerInstance remoteServer = mock(ServerInstance.class);
    RoutingManager routingManager = mock(RoutingManager.class);
    when(routingManager.getEnabledServerInstanceMap()).thenReturn(Map.of("Server_local_8098", localServer));
    RoutingManager multiClusterRoutingManager = mock(RoutingManager.class);
    when(multiClusterRoutingManager.getEnabledServerInstanceMap()).thenReturn(
        Map.of("Server_local_8098", localServer, "Server_remote_8098", remoteServer));
    MultiClusterRoutingContext multiClusterRoutingContext =
        new MultiClusterRoutingContext(Map.of(), routingManager, multiClusterRoutingManager, Set.of());
    try (MockedConstruction<QueryDispatcher> dispatchers = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler = newHandler(new PinotConfiguration(), routingManager,
          mock(FailureDetector.class), multiClusterRoutingContext);
      QueryDispatcher dispatcher = dispatchers.constructed().get(0);
      when(dispatcher.checkConnectivityToInstance(localServer)).thenReturn(FailureDetector.ServerState.HEALTHY);
      when(dispatcher.checkConnectivityToInstance(remoteServer)).thenReturn(FailureDetector.ServerState.UNHEALTHY);
      when(dispatcher.checkConnectivityToInstance("Server_worker_8098")).thenReturn(
          FailureDetector.ServerState.HEALTHY);

      assertEquals(handler.retryUnhealthyServer("Server_local_8098"), FailureDetector.ServerState.HEALTHY);
      assertEquals(handler.retryUnhealthyServer("Server_remote_8098"), FailureDetector.ServerState.UNHEALTHY);
      assertEquals(handler.retryUnhealthyServer("Server_worker_8098"), FailureDetector.ServerState.HEALTHY);
      verify(dispatcher, never()).checkConnectivityToInstance("Server_local_8098");
      verify(dispatcher, never()).checkConnectivityToInstance("Server_remote_8098");
    }
  }

  // Timeout guards against deadlock: if rewriteReduceStageForEmptyLeaves fails to inline
  // all MailboxReceiveNodes, the reducer will block forever polling a mailbox with no sender.
  @Test(timeOut = 10_000)
  public void testAllLeafStagesEmptyReducerDoesNotWaitForChildStageMailbox() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SELECT COUNT(*) FROM a WHERE ts < 0 LIMIT 1");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);

    QueryDispatcher.QueryResult queryResult = runReducer(fragmentMap, subPlan);
    assertNull(queryResult.getProcessingException());
    ResultTable resultTable = queryResult.getResultTable();
    assertNotNull(resultTable);
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0)[0], 0L);
  }

  @Test(timeOut = 10_000)
  public void testAllLeafStagesEmptyReducerRunsPushedDownAggregates() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery(
        "SELECT COUNT(*), DISTINCTCOUNT(col1), DISTINCTCOUNT(col2), SUM(col3) FROM a WHERE ts < 0 LIMIT 1");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);

    QueryDispatcher.QueryResult queryResult = runReducer(fragmentMap, subPlan);
    assertNull(queryResult.getProcessingException());
    ResultTable resultTable = queryResult.getResultTable();
    assertNotNull(resultTable);
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    assertEquals(((Number) rows.get(0)[0]).longValue(), 0L);
    assertEquals(((Number) rows.get(0)[1]).longValue(), 0L);
    assertEquals(((Number) rows.get(0)[2]).longValue(), 0L);
    assertNull(rows.get(0)[3]);
  }

  @Test(timeOut = 10_000)
  public void testAllLeafStagesEmptyReducerWithJoin() {
    DispatchableSubPlan subPlan =
        _queryEnvironment.planQuery("SELECT COUNT(*) FROM a JOIN b ON a.col1 = b.col1 WHERE a.ts < 0");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);

    QueryDispatcher.QueryResult queryResult = runReducer(fragmentMap, subPlan);
    assertNull(queryResult.getProcessingException());
    ResultTable resultTable = queryResult.getResultTable();
    assertNotNull(resultTable);
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0)[0], 0L);
  }

  /// What a leaf stage reports when a scalar function fails: the function and its arguments, which are the values of
  /// the row it failed on.
  private static final String LEAKING_ERROR = "Received error query execution result block: {200=Caught exception "
      + "while invoking method: fromDateTime with arguments: [California, yyyy]}";
  private static final long FAILING_REQUEST_ID = 4242L;

  @DataProvider
  public Object[][] failureModes() {
    return new Object[][]{
        {"errors returned in the response", false},
        {"exception thrown after the row filters were attached", true},
    };
  }

  /// The handler attaches the row filters to the query options before planning, so a query that fails afterwards has
  /// them in its options whether it returns its errors or throws them. A thrown error has no `rlsFiltersApplied` flag
  /// on the response built from it, so that case is the one the options have to carry.
  @Test(dataProvider = "failureModes")
  public void testRowFilteredQueryErrorsCarryNoRowValues(String name, boolean thrown)
      throws Exception {
    BrokerResponse response = runFailingQuery(true, true, thrown);

    assertEquals(response.getExceptions().size(), 1, name);
    QueryProcessingException error = response.getExceptions().get(0);
    assertEquals(error.getErrorCode(), QueryErrorCode.QUERY_EXECUTION.getId(), name);
    assertEquals(error.getMessage(), "QueryExecutionError: error details are withheld because row-level security "
        + "applies to this query. An administrator can find them in the broker log under request id 4242.", name);
  }

  /// Without row filters, or with row-column-level auth off, the error keeps its message, including the row values.
  @DataProvider
  public Object[][] unredactedQueries() {
    return new Object[][]{
        {"no row filters, errors returned", true, false, false},
        {"no row filters, exception thrown", true, false, true},
        {"row-column-level auth off, errors returned", false, true, false},
        {"row-column-level auth off, exception thrown", false, true, true},
    };
  }

  @Test(dataProvider = "unredactedQueries")
  public void testUnfilteredQueryErrorsKeepTheirMessage(String name, boolean rowColumnLevelAuth, boolean rowFiltered,
      boolean thrown)
      throws Exception {
    BrokerResponse response = runFailingQuery(rowColumnLevelAuth, rowFiltered, thrown);

    assertEquals(response.getExceptions().size(), 1, name);
    String message = response.getExceptions().get(0).getMessage();
    assertTrue(message.contains(LEAKING_ERROR), name + ": " + message);
  }

  /// Sends `SELECT 1` through `handleRequest` of a handler whose `handleRequestThrowing` stands in for a query that
  /// got its row filters attached (when `rowFiltered`) and then failed on a row, either returning the error or
  /// throwing it.
  private static BrokerResponse runFailingQuery(boolean rowColumnLevelAuth, boolean rowFiltered, boolean thrown)
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    config.setProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, rowColumnLevelAuth);
    BrokerQueryEventListenerFactory.init(config);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    // The handler never dispatches, so a mock dispatcher keeps it from opening a mailbox server.
    try (MockedConstruction<QueryDispatcher> ignored = mockConstruction(QueryDispatcher.class)) {
      MultiStageBrokerRequestHandler handler = new MultiStageBrokerRequestHandler(config, "testBrokerId",
          new BrokerRequestIdGenerator(), mock(RoutingManager.class), new AllowAllAccessControlFactory(),
          mock(QueryQuotaManager.class), mock(TableCache.class), mock(MultiStageQueryThrottler.class),
          mock(FailureDetector.class), ThreadAccountantUtils.getNoOpAccountant(), null, mock(WorkerManager.class),
          mock(WorkerManager.class)) {
        @Override
        protected BrokerResponse handleRequestThrowing(long requestId, String query,
            SqlNodeAndOptions sqlNodeAndOptions, @Nullable RequesterIdentity requesterIdentity,
            RequestContext requestContext, HttpHeaders httpHeaders) {
          if (rowFiltered) {
            sqlNodeAndOptions.getOptions().put(RlsUtils.buildRlsFilterKey("mytable"), "( tenant = 7 )");
          }
          if (thrown) {
            throw new QueryException(QueryErrorCode.QUERY_EXECUTION, LEAKING_ERROR);
          }
          BrokerResponseNativeV2 response = new BrokerResponseNativeV2();
          response.addException(new QueryProcessingException(QueryErrorCode.QUERY_EXECUTION, LEAKING_ERROR));
          response.setRLSFiltersApplied(rowFiltered);
          return response;
        }
      };
      try {
        SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions("SELECT 1");
        return handler.handleRequest(FAILING_REQUEST_ID, "SELECT 1", sqlNodeAndOptions,
            JsonUtils.newObjectNode().put("sql", "SELECT 1"), null, new DefaultRequestContext(), null,
            new AllowAllAccessControlFactory().create());
      } finally {
        handler.shutDown();
      }
    }
  }

  private static QueryDispatcher.QueryResult runReducer(Map<Integer, DispatchablePlanFragment> fragmentMap,
      DispatchableSubPlan originalSubPlan) {
    // Match production: drop orphan stages after rewrite inlines them into stage 0.
    fragmentMap.keySet().retainAll(Set.of(0));
    DispatchableSubPlan rewrittenPlan = new DispatchableSubPlan(
        originalSubPlan.getQueryResultFields(), fragmentMap, originalSubPlan.getTableNames(),
        originalSubPlan.getTableToUnavailableSegmentsMap(), originalSubPlan.getNumSegmentsPrunedByBroker(), true);
    try (QueryThreadContext ignored = QueryThreadContext.openForMseTest()) {
      return QueryDispatcher.runReducer(rewrittenPlan, Map.of(), Mockito.mock(MailboxService.class));
    }
  }
}
