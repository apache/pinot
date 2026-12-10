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
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.core.routing.RoutingManager;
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
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.eventlistener.query.BrokerQueryEventListenerFactory;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.NetUtils;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;


public class MultiStageBrokerRequestHandlerTest extends QueryEnvironmentTestBase {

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
  public void testApplyBrokerDefaultQueryOptionsNoStreamingDistinctInjectionWhenConfigUnset()
      throws Exception {
    MultiStageBrokerRequestHandler handler = newHandlerWithStreamingDistinctFlushThreshold(null);

    Map<String, String> queryOptions = new HashMap<>();
    handler.applyBrokerDefaultQueryOptions(queryOptions);
    Assert.assertFalse(queryOptions.containsKey(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD),
        "No option should be injected when the broker default is unset");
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
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, "localhost");
    config.setProperty(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, Integer.toString(NetUtils.findOpenPort()));
    if (streamingGroupByFlushThreshold != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_GROUP_BY_FLUSH_THRESHOLD,
          streamingGroupByFlushThreshold);
    }
    if (streamingDistinctFlushThreshold != null) {
      config.setProperty(CommonConstants.Broker.CONFIG_OF_MSE_STREAMING_DISTINCT_FLUSH_THRESHOLD,
          streamingDistinctFlushThreshold);
    }
    return newHandler(config, mock(RoutingManager.class), mock(FailureDetector.class), null,
        new AllowAllAccessControlFactory(), mock(TableCache.class));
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
      }
    };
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
        worker.setLogicalTableSegmentsMap(Map.of(routedSource, List.of("segment")));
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
