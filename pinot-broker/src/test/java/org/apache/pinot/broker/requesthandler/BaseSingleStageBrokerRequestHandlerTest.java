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

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMultimap;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Response;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.AllowAllAccessControlFactory;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.broker.routing.manager.BrokerRoutingManager;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.cursors.AbstractResponseStore;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.helix.InstanceCapability;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.query.utils.idset.IdSets;
import org.apache.pinot.core.query.utils.rewriter.ParentAggregationResultRewriter;
import org.apache.pinot.core.query.utils.rewriter.ResultRewriterFactory;
import org.apache.pinot.core.routing.RoutingTable;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.routing.TableRouteInfo;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryInfo;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.transport.ServerRoutingInstance;
import org.apache.pinot.materializedview.context.MaterializedViewContext;
import org.apache.pinot.materializedview.handler.DefaultMaterializedViewHandler;
import org.apache.pinot.materializedview.handler.MaterializedViewCompileContext;
import org.apache.pinot.materializedview.handler.MaterializedViewHandler;
import org.apache.pinot.materializedview.handler.MaterializedViewSplitExecutionContext;
import org.apache.pinot.materializedview.rewrite.ExecutionMode;
import org.apache.pinot.materializedview.rewrite.MatchType;
import org.apache.pinot.materializedview.rewrite.MaterializedViewQueryRewriteEngine;
import org.apache.pinot.materializedview.rewrite.MaterializedViewRewritePlan;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResult;
import org.apache.pinot.spi.auth.TableRowColAccessResultImpl;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeBoundaryConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.eventlistener.query.BrokerQueryEventListenerFactory;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.LoggerConstants;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.trace.RequestScope;
import org.apache.pinot.spi.trace.Tracing;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.apache.pinot.spi.utils.CommonConstants.Query.Range;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.LogicalTableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.rewriter.ExprMinMaxRewriter;
import org.apache.pinot.sql.parsers.rewriter.QueryRewriterFactory;
import org.apache.pinot.sql.parsers.rewriter.RlsFiltersRewriter;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.apache.pinot.util.TestUtils;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.MDC;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class BaseSingleStageBrokerRequestHandlerTest {
  private static final String REFRESH_VIEW_TABLE = "testView_OFFLINE";

  @AfterMethod
  public void cleanupMdc() {
    MDC.clear();
  }

  @Test
  public void testUpdateColumnNames() {
    String query = "SELECT database.my_table.column_name_1st, column_name_2nd from database.my_table";
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    Map<String, String> columnNameMap =
        Map.of("column_name_1st", "column_name_1st", "column_name_2nd", "column_name_2nd");
    BaseSingleStageBrokerRequestHandler.updateColumnNames("database.my_table", pinotQuery, false, columnNameMap);
    Assert.assertEquals(pinotQuery.getSelectList().size(), 2);
    for (Expression expression : pinotQuery.getSelectList()) {
      String columnName = expression.getIdentifier().getName();
      if (columnName.endsWith("column_name_1st")) {
        Assert.assertEquals(columnName, "column_name_1st");
      } else if (columnName.endsWith("column_name_2nd")) {
        Assert.assertEquals(columnName, "column_name_2nd");
      } else {
        Assert.fail("rewritten column name should be column_name_1st or column_name_1st, but is " + columnName);
      }
    }
  }

  @Test
  public void testOnQueryCompletionHookReceivesBrokerResponse() {
    // Verify that the overridable onQueryCompletion(RequestContext, BrokerResponse) hook is invoked
    // and receives the BrokerResponse that handleRequest() produced.
    AtomicReference<BrokerResponse> capturedResponse = new AtomicReference<>();

    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);
    TableCache tableCache = mock(TableCache.class);

    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
            mock(org.apache.pinot.core.routing.RoutingManager.class), new AllowAllAccessControlFactory(),
            queryQuotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(), null, null) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
              BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return new BrokerResponseNative();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return new BrokerResponseNative();
          }

          @Override
          protected void onQueryCompletion(RequestContext requestContext, BrokerResponse brokerResponse) {
            capturedResponse.set(brokerResponse);
          }
        };

    try {
      handler.handleRequest("SELECT 1");
    } catch (Exception ignored) {
      // routing may fail — we only care that the hook was called with a non-null response
    }
    Assert.assertNotNull(capturedResponse.get(),
        "onQueryCompletion hook must be called with the BrokerResponse from handleRequest");
  }

  /// Pins the legacy (pre-MV) constructor signature so out-of-tree subclasses compiled against
  /// it continue to link.  Invokes the 9-arg constructor (no trailing `MaterializedViewHandler`
  /// parameter) and asserts it instantiates cleanly — and that
  /// `processMaterializedViewSplitBrokerRequest` is a concrete method on the base class (would
  /// fail to compile this anonymous subclass if it were abstract).
  @Test
  public void testLegacyConstructorIsAvailableForCustomSubclasses() {
    PinotConfiguration config = new PinotConfiguration();
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    TableCache tableCache = mock(TableCache.class);

    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
            mock(org.apache.pinot.core.routing.RoutingManager.class), new AllowAllAccessControlFactory(),
            queryQuotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(), null) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
              BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return new BrokerResponseNative();
          }
        };

    Assert.assertNotNull(handler);
  }

  @Test
  public void testGetActualColumnNameCaseSensitive() {
    Map<String, String> columnNameMap = new HashMap<>();
    columnNameMap.put("student_name", "student_name");
    String actualColumnName =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "mytable.student_name", columnNameMap,
            false);
    Assert.assertEquals(actualColumnName, "student_name");
    Assert.assertEquals(
        BaseSingleStageBrokerRequestHandler.getActualColumnName("db1.mytable", "db1.mytable.student_name",
            columnNameMap, false), "student_name");
    Assert.assertEquals(
        BaseSingleStageBrokerRequestHandler.getActualColumnName("db1.mytable", "mytable.student_name", columnNameMap,
            false), "student_name");
    boolean exceptionThrown = false;
    try {
      BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "mytable2.student_name", columnNameMap, false);
      Assert.fail("should throw exception if column is not known");
    } catch (BadQueryRequestException ex) {
      exceptionThrown = true;
    }
    Assert.assertTrue(exceptionThrown, "should throw exception if column is not known");
    exceptionThrown = false;
    try {
      BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "MYTABLE.student_name", columnNameMap, false);
      Assert.fail("should throw exception if case sensitive and table name different");
    } catch (BadQueryRequestException ex) {
      exceptionThrown = true;
    }
    Assert.assertTrue(exceptionThrown, "should throw exception if column is not known");
    columnNameMap.put("mytable_student_name", "mytable_student_name");
    String wrongColumnName2 =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "mytable_student_name", columnNameMap,
            false);
    Assert.assertEquals(wrongColumnName2, "mytable_student_name");

    columnNameMap.put("mytable", "mytable");
    String wrongColumnName3 =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "mytable", columnNameMap, false);
    Assert.assertEquals(wrongColumnName3, "mytable");
  }

  @Test
  public void testGetActualColumnNameCaseInSensitive() {
    Map<String, String> columnNameMap = new HashMap<>();
    columnNameMap.put("student_name", "student_name");
    String actualColumnName =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "MYTABLE.student_name", columnNameMap, true);
    Assert.assertEquals(actualColumnName, "student_name");
    Assert.assertEquals(
        BaseSingleStageBrokerRequestHandler.getActualColumnName("db1.MYTABLE", "DB1.mytable.student_name",
            columnNameMap, true), "student_name");
    Assert.assertEquals(
        BaseSingleStageBrokerRequestHandler.getActualColumnName("db1.mytable", "MYTABLE.student_name", columnNameMap,
            true), "student_name");
    boolean exceptionThrown = false;
    try {
      BaseSingleStageBrokerRequestHandler.getActualColumnName("student", "MYTABLE2.student_name", columnNameMap, true);
      Assert.fail("should throw exception if column is not known");
    } catch (BadQueryRequestException ex) {
      exceptionThrown = true;
    }
    Assert.assertTrue(exceptionThrown, "should throw exception if column is not known");
    columnNameMap.put("mytable_student_name", "mytable_student_name");
    String wrongColumnName2 =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("mytable", "MYTABLE_student_name", columnNameMap, true);
    Assert.assertEquals(wrongColumnName2, "mytable_student_name");

    columnNameMap.put("mytable", "mytable");
    String wrongColumnName3 =
        BaseSingleStageBrokerRequestHandler.getActualColumnName("MYTABLE", "mytable", columnNameMap, true);
    Assert.assertEquals(wrongColumnName3, "mytable");
  }

  @Test
  public void testCancelQuery()
      throws Exception {
    String tableName = "myTable_OFFLINE";
    String serviceToken = "server-admin-token";
    AtomicReference<String> receivedAuthorization = new AtomicReference<>();
    HttpServer adminServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    adminServer.createContext("/", exchange -> {
      receivedAuthorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    adminServer.start();

    // Mock pretty much everything until the query can be submitted.
    TableCache tableCache = mock(TableCache.class);
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCache.getActualTableName(anyString())).thenReturn(tableName);
    TenantConfig tenant = new TenantConfig("tier_BROKER", "tier_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(tableName)).thenReturn(tableCfg);
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(tableName)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(tableName)).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    int adminPort = adminServer.getAddress().getPort();
    InstanceConfig serverConfig = new InstanceConfig("Server_localhost_9000");
    serverConfig.setHostName("localhost");
    serverConfig.setPort("9000");
    serverConfig.getRecord().setIntField(CommonConstants.Helix.Instance.ADMIN_PORT_KEY, adminPort);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(Map.of(new ServerInstance(serverConfig),
        new SegmentsToQuery(List.of("segment01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);
    CountDownLatch latch = new CountDownLatch(1);
    long[] testRequestId = {-1};
    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(Broker.SERVER_ADMIN_AUTH_PREFIX + ".token", serviceToken);
    config.setProperty(Broker.SERVER_ADMIN_AUTH_PREFIX + ".prefix", "Bearer");
    BrokerQueryEventListenerFactory.init(config);
    BaseSingleStageBrokerRequestHandler requestHandler =
        new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(), routingManager,
            new AllowAllAccessControlFactory(), queryQuotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, null) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
              BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext)
              throws Exception {
            testRequestId[0] = requestId;
            latch.await();
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext)
              throws Exception {
            throw new UnsupportedOperationException("Not implemented in test");
          }
        };
    CompletableFuture<Void> queryFuture = CompletableFuture.runAsync(() -> {
      try {
        requestHandler.handleRequest(String.format("select * from %s limit 10", tableName));
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    });
    ExecutorService cancellationExecutor = Executors.newSingleThreadExecutor();
    PoolingHttpClientConnectionManager connectionManager = new PoolingHttpClientConnectionManager();
    try {
      TestUtils.waitForCondition((aVoid) -> requestHandler.getRunningServers(testRequestId[0]).size() == 1, 500, 5000,
          "Failed to submit query");
      Map.Entry<Long, String> entry = requestHandler.getRunningQueries().entrySet().iterator().next();
      Assert.assertEquals(entry.getKey().longValue(), testRequestId[0]);
      Assert.assertTrue(entry.getValue().contains("select * from myTable_OFFLINE limit 10"));
      Set<ServerInstance> servers = requestHandler.getRunningServers(testRequestId[0]);
      Assert.assertEquals(servers.size(), 1);
      Assert.assertEquals(servers.iterator().next().getHostname(), "localhost");
      Assert.assertEquals(servers.iterator().next().getPort(), 9000);
      Assert.assertEquals(servers.iterator().next().getInstanceId(), "Server_localhost_9000");
      Assert.assertEquals(servers.iterator().next().getAdminEndpoint(), "http://localhost:" + adminPort);

      Map<String, Integer> serverResponses = new HashMap<>();
      Assert.assertTrue(requestHandler.cancelQuery(testRequestId[0], 3000, cancellationExecutor, connectionManager,
          serverResponses));
      Assert.assertEquals(receivedAuthorization.get(), "Bearer " + serviceToken);
      Assert.assertEquals(serverResponses, Map.of("localhost:" + adminPort, 200));
    } finally {
      latch.countDown();
      try {
        queryFuture.get(5, TimeUnit.SECONDS);
      } finally {
        cancellationExecutor.shutdownNow();
        try {
          connectionManager.close();
        } finally {
          adminServer.stop(0);
        }
      }
    }
  }

  @Test
  public void testAddRoutingPolicyInErrMsg() {
    Assert.assertEquals(BaseSingleStageBrokerRequestHandler.addRoutingPolicyInErrMsg("error1", null, null), "error1");
    Assert.assertEquals(BaseSingleStageBrokerRequestHandler.addRoutingPolicyInErrMsg("error1", "rt_rp", null),
        "error1, with routing policy: rt_rp [realtime]");
    Assert.assertEquals(BaseSingleStageBrokerRequestHandler.addRoutingPolicyInErrMsg("error1", null, "off_rp"),
        "error1, with routing policy: off_rp [offline]");
    Assert.assertEquals(BaseSingleStageBrokerRequestHandler.addRoutingPolicyInErrMsg("error1", "rt_rp", "off_rp"),
        "error1, with routing policy: rt_rp [realtime], off_rp [offline]");
  }

  @Test
  public void testQueryHashRegisteredInMdc() {
    String queryHash = "test_hash_abc123";
    LoggerConstants.QUERY_HASH_KEY.registerInMdc(queryHash);
    String mdcValue = MDC.get(LoggerConstants.QUERY_HASH_KEY.getKey());
    Assert.assertNotNull(mdcValue, "QueryHash should be registered in MDC");
    Assert.assertEquals(mdcValue, queryHash, "MDC should contain the correct queryHash");
  }

  @Test
  public void testQueryHashNotRegisteredWhenNull() {
    String mdcValue = MDC.get(LoggerConstants.QUERY_HASH_KEY.getKey());
    Assert.assertNull(mdcValue, "Null queryHash should not be registered in MDC");
  }

  @Test
  public void testQueryFingerprintingReloadsWithoutRecreatingHandler()
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo);
    String key = Broker.CONFIG_OF_BROKER_ENABLE_QUERY_FINGERPRINTING;

    assertQueryFingerprint(handler, capturedRouteInfo, true);
    handler.onChange(Set.of(key), Map.of(key, "false"));
    assertQueryFingerprint(handler, capturedRouteInfo, false);
    handler.onChange(Set.of(key), Map.of(key, "true"));
    assertQueryFingerprint(handler, capturedRouteInfo, true);
    handler.onChange(Set.of(key), Map.of(key, "false"));
    assertQueryFingerprint(handler, capturedRouteInfo, false);
    handler.onChange(Set.of(key), Map.of());
    assertQueryFingerprint(handler, capturedRouteInfo, true);

    String alias = "pinot.all.enable.query.fingerprinting";
    handler.onChange(Set.of(alias), Map.of(alias, "false"));
    assertQueryFingerprint(handler, capturedRouteInfo, false);
    handler.onChange(Set.of(key), Map.of(key, "true", alias, "false"));
    assertQueryFingerprint(handler, capturedRouteInfo, true);
    handler.onChange(Set.of(key), Map.of(alias, "false"));
    assertQueryFingerprint(handler, capturedRouteInfo, false);
    handler.onChange(Set.of(alias), Map.of());
    assertQueryFingerprint(handler, capturedRouteInfo, true);
  }

  @Test
  public void testQueryFingerprintingReloadPreservesBrokerFallbackAndRedaction()
      throws Exception {
    String key = Broker.CONFIG_OF_BROKER_ENABLE_QUERY_FINGERPRINTING;
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(key, false);
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo, config);
    assertQueryFingerprint(handler, capturedRouteInfo, false);
    handler.onChange(Set.of(key), Map.of(key, "true"));
    assertQueryFingerprint(handler, capturedRouteInfo, true);
    handler.onChange(Set.of(key), Map.of());
    assertQueryFingerprint(handler, capturedRouteInfo, false);

    config.setProperty(Broker.CONFIG_OF_BROKER_QUERY_LOG_SQL_REDACTION, "literal_values");
    BaseSingleStageBrokerRequestHandler redactingHandler =
        createHybridHandlerWithTimeBoundary(capturedRouteInfo, config);
    redactingHandler.onChange(Set.of(key), Map.of(key, "false"));
    assertQueryFingerprint(redactingHandler, capturedRouteInfo, true);
  }

  private static void assertQueryFingerprint(BaseSingleStageBrokerRequestHandler handler,
      AtomicReference<TableRouteInfo> capturedRouteInfo, boolean expected)
      throws Exception {
    ObjectNode request = JsonUtils.newObjectNode().put(Broker.Request.SQL,
        "SELECT created_15min FROM myTable WHERE created_15min > 1772106300000 LIMIT 10");
    capturedRouteInfo.set(null);
    try (RequestScope requestContext = Tracing.getTracer().createRequestScope()) {
      requestContext.setRequestArrivalTimeMillis(System.currentTimeMillis());
      BrokerResponse response = handler.handleRequest(request, null, null, requestContext, null);
      assertEquals(response.getExceptions().size(), 0);
      assertNotNull(capturedRouteInfo.get(), "The query must reach the server request path");
      String serverQueryHash = capturedRouteInfo.get().getOfflineBrokerRequest().getPinotQuery()
          .getQueryOptions().get(Broker.Request.QueryOptionKey.QUERY_HASH);
      QueryFingerprint fingerprint = requestContext.getQueryFingerprint();
      if (expected) {
        assertNotNull(fingerprint);
        assertEquals(serverQueryHash, fingerprint.getQueryHash());
      } else {
        assertNull(fingerprint);
        assertNull(serverQueryHash);
      }
    }
  }

  private BaseSingleStageBrokerRequestHandler createHybridHandlerWithTimeBoundary(
      AtomicReference<TableRouteInfo> capturedRouteInfo) {
    return createHybridHandlerWithTimeBoundary(capturedRouteInfo, new PinotConfiguration());
  }

  private BaseSingleStageBrokerRequestHandler createHybridHandlerWithTimeBoundary(
      AtomicReference<TableRouteInfo> capturedRouteInfo, PinotConfiguration config) {
    return createHybridHandlerWithTimeBoundary(capturedRouteInfo, config, null, null, null);
  }

  private BaseSingleStageBrokerRequestHandler createHybridHandlerWithTimeBoundary(
      AtomicReference<TableRouteInfo> capturedRouteInfo, PinotConfiguration config,
      @Nullable QueryConfig offlineQueryConfig, @Nullable QueryConfig realtimeQueryConfig,
      @Nullable Map<Expression, Expression> offlineOverrides) {
    String offlineTableName = "myTable_OFFLINE";
    String realtimeTableName = "myTable_REALTIME";

    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("myTable")
        .addDateTime("created_15min", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName("myTable")).thenReturn("myTable");
    when(tableCache.getSchema("myTable")).thenReturn(schema);
    when(tableCache.getColumnNameMap("myTable")).thenReturn(Map.of("created_15min", "created_15min"));

    TableConfig offlineTableCfg = mock(TableConfig.class);
    TableConfig realtimeTableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("tier_BROKER", "tier_SERVER", null);
    when(offlineTableCfg.getTenantConfig()).thenReturn(tenant);
    when(realtimeTableCfg.getTenantConfig()).thenReturn(tenant);
    when(offlineTableCfg.getQueryConfig()).thenReturn(offlineQueryConfig);
    when(realtimeTableCfg.getQueryConfig()).thenReturn(realtimeQueryConfig);
    when(tableCache.getTableConfig(offlineTableName)).thenReturn(offlineTableCfg);
    when(tableCache.getTableConfig(realtimeTableName)).thenReturn(realtimeTableCfg);
    when(tableCache.getExpressionOverrideMap(offlineTableName)).thenReturn(offlineOverrides);
    when(tableCache.getExpressionOverrideMap(realtimeTableName)).thenReturn(null);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(offlineTableName)).thenReturn(true);
    when(routingManager.routingExists(realtimeTableName)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    TimeBoundaryInfo timeBoundaryInfo = new TimeBoundaryInfo("created_15min", "1772109900000");
    when(routingManager.getTimeBoundaryInfo(offlineTableName)).thenReturn(timeBoundaryInfo);

    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("segment01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    BrokerQueryEventListenerFactory.init(config);

    return new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
        routingManager, new AllowAllAccessControlFactory(), queryQuotaManager, tableCache,
        ThreadAccountantUtils.getNoOpAccountant(), null, null) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
      }

      @Override
      protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
          BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        capturedRouteInfo.set(route);
        return BrokerResponseNative.empty();
      }

      @Override
      protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
          long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
          TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats, RequestContext requestContext)
          throws Exception {
        throw new UnsupportedOperationException("Not implemented in test");
      }
    };
  }

  private static void assertRangeFilter(BrokerRequest brokerRequest, String column, String expectedRange,
      String label) {
    Assert.assertNotNull(brokerRequest, label + ": broker request should exist");
    Expression filter = brokerRequest.getPinotQuery().getFilterExpression();
    // Walk past any AND nodes wrapping non-time-column predicates to find the RANGE on our column
    Function filterFunc = filter.getFunctionCall();
    if (FilterKind.AND.name().equals(filterFunc.getOperator())) {
      Expression rangeExpr = null;
      for (Expression operand : filterFunc.getOperands()) {
        Function fn = operand.getFunctionCall();
        if (FilterKind.RANGE.name().equals(fn.getOperator())
            && column.equals(fn.getOperands().get(0).getIdentifier().getName())) {
          rangeExpr = operand;
          break;
        }
      }
      Assert.assertNotNull(rangeExpr, label + ": expected a RANGE filter on " + column + " within AND");
      filterFunc = rangeExpr.getFunctionCall();
    }
    Assert.assertEquals(filterFunc.getOperator(), FilterKind.RANGE.name(),
        label + ": filter should be a RANGE");
    List<Expression> operands = filterFunc.getOperands();
    Assert.assertEquals(operands.get(0).getIdentifier().getName(), column);
    Assert.assertEquals(operands.get(1).getLiteral().getStringValue(), expectedRange);
  }

  @Test
  public void testRejectedSqlOptionsInSubqueryPreserveErrorCode()
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>());

    BrokerResponseNative response = handleRequest(handler, "SELECT * FROM myTable WHERE IN_SUBQUERY(created_15min, "
        + "'SET timeoutMs = ''1''; SELECT ID_SET(created_15min) FROM myTable') = 1", "sqlOptionsMode=reject");
    assertSingleException(response, QueryErrorCode.QUERY_VALIDATION, "Query options are not allowed in the SQL");
  }

  @Test
  public void testRejectedSqlOptionsInNestedSubqueryPreserveErrorCode()
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>());

    // The SET sits two IN_SUBQUERY levels down, so the rejection has to survive the inner subquery's response
    BrokerResponseNative response = handleRequest(handler,
        "SELECT * FROM myTable WHERE IN_SUBQUERY(created_15min, 'SELECT ID_SET(created_15min) FROM myTable WHERE "
            + "IN_SUBQUERY(created_15min, ''SET timeoutMs = 1; SELECT ID_SET(created_15min) FROM myTable'') "
            + "= 1') = 1", "sqlOptionsMode=reject");
    assertSingleException(response, QueryErrorCode.QUERY_VALIDATION, "Query options are not allowed in the SQL");
  }

  @Test
  public void testSubqueryParseFailurePreservesErrorCode()
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>());

    BrokerResponseNative response = handleRequest(handler,
        "SELECT * FROM myTable WHERE IN_SUBQUERY(created_15min, 'SELECT ID_SET(created_15min) FROM') = 1", null);
    assertSingleException(response, QueryErrorCode.SQL_PARSING, "Failed to parse subquery");
  }

  @Test
  public void testSubqueryValidationErrorOmitsInnerSql()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration(Map.of(Broker.DISABLE_GROOVY, true));
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>(), config);
    String innerSql = "SELECT ID_SET(created_15min) FROM myTable WHERE "
        + "groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', 'arg0 + 314159', created_15min) > 0";
    String sql = "SELECT COUNT(*) FROM myTable WHERE IN_SUBQUERY(created_15min, '"
        + innerSql.replace("'", "''") + "') = 1";
    BrokerResponseNative response = handleRequest(handler, sql, null);
    assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
        "Groovy transform functions are disabled for queries");
    assertFalse(response.getExceptions().get(0).getMessage().contains("314159"));
  }

  @Test
  public void testPartitionedSubqueryValidationReusesCompilationPerRequest()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(Broker.DISABLE_GROOVY, false);
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>(), config);
    String innerSql = "SELECT ID_SET(created_15min) FROM myTable WHERE "
        + "groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', created_15min) > 0";
    String sql = "SELECT COUNT(*) FROM myTable WHERE IN_PARTITIONED_SUBQUERY(created_15min, '"
        + innerSql.replace("'", "''") + "') = 1";
    try (MockedStatic<CalciteSqlParser> parser = mockStatic(CalciteSqlParser.class, Mockito.CALLS_REAL_METHODS)) {
      for (int request = 1; request <= 2; request++) {
        assertSingleException(handleRequest(handler, sql, null), QueryErrorCode.QUERY_VALIDATION,
            "Second argument of GROOVY must be a string literal");
        parser.verify(() -> CalciteSqlParser.compileToPinotQuery(innerSql), times(request));
      }
    }
  }

  @DataProvider
  public Object[][] invalidSubqueryScriptOperands() {
    return new Object[][]{
        {"42", "Second argument of GROOVY must be a string literal"},
        {"'arg0 +\n1'", "Invalid Groovy script format"},
        {"'arg0 +'", "Invalid Groovy script"},
    };
  }

  @Test(dataProvider = "invalidSubqueryScriptOperands")
  public void testPartitionedSubqueryWithInvalidScript(String scriptOperand, String expectedMessage)
      throws Exception {
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(Broker.DISABLE_GROOVY, false);
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(new AtomicReference<>(), config);
    String innerSql = "SELECT ID_SET(created_15min) FROM myTable WHERE "
        + "groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', " + scriptOperand + ", created_15min) > 0";
    String sql = "SELECT COUNT(*) FROM myTable WHERE IN_PARTITIONED_SUBQUERY(created_15min, '"
        + innerSql.replace("'", "''") + "') = 1";
    BrokerResponseNative response = handleRequest(handler, sql, null);
    assertEquals(response.getExceptions().size(), 1);
    QueryProcessingException error = response.getExceptions().get(0);
    assertEquals(error.getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertEquals(error.getMessage(), QueryErrorCode.QUERY_VALIDATION.getDefaultMessage() + ": " + expectedMessage);
  }

  @Test
  public void testGrpcBrokerRejectsGroovyBeforeRouting()
      throws Exception {
    String tableName = "myTable_OFFLINE";
    TableCache tableCache = mock(TableCache.class);
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableCache.getActualTableName("myTable")).thenReturn(tableName);
    when(tableCache.getTableConfig(tableName)).thenReturn(tableConfig);
    when(tableCache.getSchema("myTable")).thenReturn(
        new Schema.SchemaBuilder().setSchemaName("myTable").addSingleValueDimension("score", DataType.INT).build());
    when(tableCache.getColumnNameMap("myTable")).thenReturn(Map.of("score", "score"));
    when(tableConfig.getQueryConfig()).thenReturn(new QueryConfig(null, false, null, null, null, null));
    when(tableConfig.getTenantConfig()).thenReturn(new TenantConfig("tier_BROKER", "tier_SERVER", null));
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(tableName)).thenReturn(true);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);

    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(Broker.DISABLE_GROOVY, false);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    BrokerQueryEventListenerFactory.init(config);
    GrpcBrokerRequestHandler handler =
        new GrpcBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(), routingManager,
            new AllowAllAccessControlFactory(), queryQuotaManager, tableCache, mock(FailureDetector.class),
            ThreadAccountantUtils.getNoOpAccountant(), null);
    try {
      BrokerResponseNative response = handleRequest(handler,
          "SELECT groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', 'arg0 + 1', score) FROM myTable", null);
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
          "Groovy transform functions are disabled for gRPC server queries");
      verify(routingManager, never()).getRoutingTable(any(), anyLong());
    } finally {
      handler.shutDown();
    }
  }

  @DataProvider
  public Object[][] hybridGroovyTextFilterSettings() {
    String groovy = "GROOVY(''{\"returnType\":\"INT\",\"isSingleValue\":true}'', ''6 * 7'') = 42";
    String plain = "created_15min > 0";
    // Offline and realtime 'disableGroovy', text filter, and the table that refuses the query
    return new Object[][]{
        {false, null, groovy, "myTable_REALTIME"},
        {false, true, groovy, "myTable_REALTIME"},
        {null, false, groovy, "myTable_OFFLINE"},
        {false, false, groovy, null},
        {false, null, plain, null}
    };
  }

  @Test(dataProvider = "hybridGroovyTextFilterSettings")
  public void testHybridTableNeedsSameGroovyTextFilterSetting(@Nullable Boolean offlineDisableGroovy,
      @Nullable Boolean realtimeDisableGroovy, String textFilter, @Nullable String refusingTable)
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        createHybridHandlerWithTimeBoundary(capturedRouteInfo, new PinotConfiguration(),
            new QueryConfig(null, offlineDisableGroovy, null, null, null, null),
            new QueryConfig(null, realtimeDisableGroovy, null, null, null, null), null);
    assertHybridTextFilterQuery(handler, capturedRouteInfo, textFilter, refusingTable);
  }

  @DataProvider
  public Object[][] offlineTextFilterOverrides() {
    String groovy = "GROOVY(''{\"returnType\":\"INT\",\"isSingleValue\":true}'', ''6 * 7'') = 42";
    String plain = "created_15min > 0";
    // 'disableGroovy' of both tables, text filter, what the offline table replaces it with, and the table that refuses
    // the query
    return new Object[][]{
        {null, groovy, plain, "myTable_REALTIME"},
        {true, groovy, plain, "myTable_REALTIME"},
        {null, plain, groovy, "myTable_OFFLINE"},
        {null, plain, "created_15min > 1", null},
        {false, groovy, plain, null}
    };
  }

  @Test(dataProvider = "offlineTextFilterOverrides")
  public void testHybridTableWithTextFilterOverrideOnOneSide(@Nullable Boolean disableGroovy, String textFilter,
      String offlineTextFilter, @Nullable String refusingTable)
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    QueryConfig queryConfig = new QueryConfig(null, disableGroovy, null, null, null, null);
    BaseSingleStageBrokerRequestHandler handler =
        createHybridHandlerWithTimeBoundary(capturedRouteInfo, new PinotConfiguration(), queryConfig, queryConfig,
            Map.of(CalciteSqlParser.compileToExpression(thetaSketch(textFilter)),
                CalciteSqlParser.compileToExpression(thetaSketch(offlineTextFilter))));
    assertHybridTextFilterQuery(handler, capturedRouteInfo, textFilter, refusingTable);
  }

  private static String thetaSketch(String textFilter) {
    return "DISTINCT_COUNT_THETA_SKETCH(created_15min, '', '" + textFilter + "', '$1')";
  }

  private static void assertHybridTextFilterQuery(BaseSingleStageBrokerRequestHandler handler,
      AtomicReference<TableRouteInfo> capturedRouteInfo, String textFilter, @Nullable String refusingTable)
      throws Exception {
    BrokerResponseNative response =
        handleRequest(handler, "SELECT " + thetaSketch(textFilter) + " FROM myTable", null);
    if (refusingTable == null) {
      assertEquals(response.getExceptions(), List.of());
      assertNotNull(capturedRouteInfo.get());
    } else {
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION, refusingTable);
      assertNull(response.getResultTable());
      assertNull(capturedRouteInfo.get());
    }
  }

  private static BrokerResponseNative handleRequest(BaseSingleStageBrokerRequestHandler handler, String sql,
      @Nullable String queryOptions)
      throws Exception {
    ObjectNode request = JsonUtils.newObjectNode().put(Broker.Request.SQL, sql);
    if (queryOptions != null) {
      request.put(Broker.Request.QUERY_OPTIONS, queryOptions);
    }
    try (RequestScope requestContext = Tracing.getTracer().createRequestScope()) {
      requestContext.setRequestArrivalTimeMillis(System.currentTimeMillis());
      return (BrokerResponseNative) handler.handleRequest(request, null, null, requestContext, null);
    }
  }

  private static void assertSingleException(BrokerResponseNative response, QueryErrorCode errorCode,
      String messagePart) {
    Assert.assertEquals(response.getExceptions().size(), 1, response.toString());
    QueryProcessingException exception = response.getExceptions().get(0);
    Assert.assertEquals(exception.getErrorCode(), errorCode.getId());
    Assert.assertTrue(exception.getMessage().contains(messagePart), exception.getMessage());
  }

  @Test
  public void testTimeBoundaryMergesWithBetween()
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo);

    handler.handleRequest("SELECT * FROM myTable "
        + "WHERE created_15min BETWEEN 1772106300000 AND 1772113500000 LIMIT 10");

    TableRouteInfo routeInfo = capturedRouteInfo.get();
    Assert.assertNotNull(routeInfo, "processBrokerRequest should have been called");
    assertRangeFilter(routeInfo.getOfflineBrokerRequest(), "created_15min",
        "[1772106300000" + Range.DELIMITER + "1772109900000]", "Offline BETWEEN");
    assertRangeFilter(routeInfo.getRealtimeBrokerRequest(), "created_15min",
        "(1772109900000" + Range.DELIMITER + "1772113500000]", "Realtime BETWEEN");
  }

  @Test
  public void testTimeBoundaryMergesWithExplicitRange()
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo);

    handler.handleRequest("SELECT * FROM myTable "
        + "WHERE created_15min > 1772106300000 AND created_15min < 1772113500000 LIMIT 10");

    TableRouteInfo routeInfo = capturedRouteInfo.get();
    Assert.assertNotNull(routeInfo, "processBrokerRequest should have been called");
    assertRangeFilter(routeInfo.getOfflineBrokerRequest(), "created_15min",
        "(1772106300000" + Range.DELIMITER + "1772109900000]", "Offline explicit range");
    assertRangeFilter(routeInfo.getRealtimeBrokerRequest(), "created_15min",
        "(1772109900000" + Range.DELIMITER + "1772113500000)", "Realtime explicit range");
  }

  @Test
  public void testTimeBoundaryMergesWithOneSidedRange()
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo);

    // Query has only a lower bound — time boundary supplies the complementary bound for each side
    handler.handleRequest("SELECT * FROM myTable "
        + "WHERE created_15min > 1772106300000 LIMIT 10");

    TableRouteInfo routeInfo = capturedRouteInfo.get();
    Assert.assertNotNull(routeInfo, "processBrokerRequest should have been called");
    // Offline: query's > 1772106300000 merged with time boundary's <= 1772109900000
    assertRangeFilter(routeInfo.getOfflineBrokerRequest(), "created_15min",
        "(1772106300000" + Range.DELIMITER + "1772109900000]", "Offline one-sided");
    // Realtime: query's > 1772106300000 merged with time boundary's > 1772109900000
    // Tighter bound wins: > 1772109900000 with no upper bound
    assertRangeFilter(routeInfo.getRealtimeBrokerRequest(), "created_15min",
        "(1772109900000" + Range.DELIMITER + "*)", "Realtime one-sided");
  }

  @Test
  public void testTimeBoundaryMergesWithMixedFilters()
      throws Exception {
    AtomicReference<TableRouteInfo> capturedRouteInfo = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createHybridHandlerWithTimeBoundary(capturedRouteInfo);

    handler.handleRequest("SELECT * FROM myTable "
        + "WHERE created_15min BETWEEN 1772106300000 AND 1772113500000 "
        + "AND created_15min > 1772109900000 LIMIT 10");

    TableRouteInfo routeInfo = capturedRouteInfo.get();
    Assert.assertNotNull(routeInfo, "processBrokerRequest should have been called");
    // Offline merges to (1772109900000, 1772109900000] — an empty range (exclusive lower = inclusive upper),
    // but the handler doesn't prune it as always-false; the server handles that at execution time.
    assertRangeFilter(routeInfo.getOfflineBrokerRequest(), "created_15min",
        "(1772109900000" + Range.DELIMITER + "1772109900000]", "Offline mixed");
    // Realtime merges to (1772109900000, 1772113500000].
    assertRangeFilter(routeInfo.getRealtimeBrokerRequest(), "created_15min",
        "(1772109900000" + Range.DELIMITER + "1772113500000]", "Realtime mixed");
  }

  /// Bug: FULL_REWRITE overwrites tableName to the materialized view table name, so
  /// \_queryQuotaManager.acquire(tableName) charges quota against the MV
  /// instead of the base table. A throttled base table is effectively
  /// bypassed when its quota allows no traffic but the MV has no quota entry.
  ///
  /// Before fix: acquire("baseTable_OFFLINE") is never called; the MV
  /// table passes because the mock only denies the base table name.
  ///
  /// After fix: the base table name is used for quota accounting and the
  /// request is correctly rate-limited.
  @Test
  public void testMaterializedViewFullRewriteQuotaAccountedAgainstBaseTable()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    /// materialized view query: exact same columns but issued against the MV
    String userSql = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100 "
        + "";
    PinotQuery materializedViewQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts LIMIT 100");

    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.FULL_REWRITE, materializedViewQuery, 1.0);

    AtomicReference<PinotQuery> querySeenByMaterializedViewRewrite = new AtomicReference<>();
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenAnswer(invocation -> {
      querySeenByMaterializedViewRewrite.set(((PinotQuery) invocation.getArgument(0)).deepCopy());
      return plan;
    });
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.routingExists(materializedViewOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    /// Only deny the base table; the MV has no quota entry (returns true).
    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    /// Base table is over quota; MV is not throttled.
    when(quotaManager.acquire(baseOfflineTable)).thenReturn(false);
    when(quotaManager.acquire(materializedViewOfflineTable)).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            /// Should not reach here — quota must reject before routing
            Assert.fail("processBrokerRequest should not be called when base table is over quota");
            return null;
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Assert.fail("processMaterializedViewSplitBrokerRequest should not be called when base table is over quota");
            return null;
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);
    Assert.assertNotNull(response);
    /// The request must be rejected with TOO_MANY_REQUESTS because the base table is over quota
    Assert.assertEquals(response.getExceptionsSize(), 1,
        "Expected quota rejection exception but got: " + response.getExceptions());
    Assert.assertEquals(response.getExceptions().get(0).getErrorCode(),
        org.apache.pinot.spi.exception.QueryErrorCode.TOO_MANY_REQUESTS.getId(),
        "Expected TOO_MANY_REQUESTS error code");
  }

  @Test
  public void testHasCrossTableFunction() {
    String subquery = "SELECT ID_SET(col1) FROM myTable WHERE col2 = 2";
    // The operator of a compiled call is canonical (underscores removed, lower-cased), so every spelling counts, the
    // dotless ı (U+0131) look-alike that the server resolves too included
    String[] spellings = {
        "IN_PARTITIONED_SUBQUERY", "inpartitionedsubquery", "In_Partitioned_Sub_Query", "IN_PART\u0131TIONED_SUBQUERY"
    };
    for (String spelling : spellings) {
      assertTrue(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE " + spelling + "(col1, '" + subquery
          + "') = 1"), spelling);
    }
    // Nested in other predicates and expressions, and outside the WHERE clause
    assertTrue(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE col2 = 1 AND NOT (col3 > 2 OR "
        + "IN_PARTITIONED_SUBQUERY(col1, '" + subquery + "') = 1)"));
    assertTrue(hasCrossTableFunction("SELECT CASE WHEN IN_PARTITIONED_SUBQUERY(col1, '" + subquery
        + "') = 1 THEN 1 ELSE 0 END FROM myTable"));
    assertTrue(hasCrossTableFunction("SELECT col1, COUNT(*) FROM myTable GROUP BY col1 HAVING "
        + "IN_PARTITIONED_SUBQUERY(col1, '" + subquery + "') = 1"));
    // The other cross-table functions, alone and together, a lookup() nested in a lookup() included
    assertTrue(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE IN_SUBQUERY(col1, '" + subquery
        + "') = 1"));
    assertTrue(hasCrossTableFunction("SELECT lookup('dimTable', 'name', 'id', col1) FROM myTable"));
    assertTrue(hasCrossTableFunction("SELECT UPPER(lookup('dimTable', 'name', 'id', col1)) FROM myTable"));
    assertTrue(hasCrossTableFunction("SELECT lookup('dimTable', 'name', 'id', lookup('other', 'id', 'key', col1)) "
        + "FROM myTable WHERE In_Sub_Query(col2, '" + subquery + "') = 1 ORDER BY LOOK_UP('third', 'v', 'k', col3)"));
    assertTrue(hasCrossTableFunction("SELECT col1 FROM myTable ORDER BY LOOK_UP('dimTable', 'v', 'k', col1)"));
    // Other functions, IN_ID_SET on a literal included, are not cross-table functions
    assertFalse(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE IN_ID_SET(col1, 'AQ==') = 1"));
    assertFalse(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE col1 = 1"));
    // Under a Turkish default locale the parser lower-cases the I of the plain spelling to a dotless ı as well
    Locale defaultLocale = Locale.getDefault();
    Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    try {
      assertTrue(hasCrossTableFunction("SELECT COUNT(*) FROM myTable WHERE IN_PARTITIONED_SUBQUERY(col1, '" + subquery
          + "') = 1"));
    } finally {
      Locale.setDefault(defaultLocale);
    }
  }

  private static boolean hasCrossTableFunction(String sql) {
    return BaseSingleStageBrokerRequestHandler.hasCrossTableFunction(CalciteSqlParser.compileToPinotQuery(sql));
  }

  /// The row filters are added to the WHERE clause of the queried table, which no cross-table function reads through,
  /// so a principal with row filters is denied every one of them. `IN_SUBQUERY` runs a nested request that needs a
  /// server response, so RowLevelSecurityIntegrationTest covers it and `testHasCrossTableFunction` its detection.
  @Test
  public void testCrossTableFunctionsRejectedWhenRowFiltersApply()
      throws Exception {
    String tableName = "myTable_OFFLINE";
    TableCache tableCache = mock(TableCache.class);
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCache.getActualTableName(anyString())).thenReturn(tableName);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("col1", "col1"));
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("tier_BROKER", "tier_SERVER", null));
    when(tableCache.getTableConfig(tableName)).thenReturn(tableCfg);
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(tableName)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(tableName)).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("Server_localhost_9000")),
            new SegmentsToQuery(List.of("segment01"), List.of())));
    when(routingManager.getRoutingTable(any(), anyLong())).thenReturn(rt);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);

    AtomicReference<List<String>> rowFilters = new AtomicReference<>(List.of("tenant = 'allowed'"));
    AtomicReference<Set<String>> deniedTables = new AtomicReference<>(Set.of());
    AccessControl accessControl = new AccessControl() {
      @Override
      public AuthorizationResult authorize(RequesterIdentity identity, BrokerRequest request) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableAuthorizationResult authorize(RequesterIdentity identity, Set<String> tables) {
        Set<String> denied = new HashSet<>(tables);
        denied.retainAll(deniedTables.get());
        return denied.isEmpty() ? TableAuthorizationResult.success() : new TableAuthorizationResult(denied);
      }

      @Override
      public TableRowColAccessResult getRowColFilters(RequesterIdentity identity, String table) {
        // Row filters on the queried table only: a dimension table with row filters is rejected by the lookup check
        return new TableRowColAccessResultImpl(table.equals(tableName) ? rowFilters.get() : List.of());
      }
    };
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config =
        new PinotConfiguration(Map.of(Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, "true"));
    BrokerQueryEventListenerFactory.init(config);
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        newServerRequestCapturingHandler(config, routingManager, accessControlFactory, queryQuotaManager, tableCache,
            serverRequest::set);

    Map<String, String> queries = Map.of(
        "IN_PARTITIONED_SUBQUERY",
        "SELECT COUNT(*) FROM myTable WHERE IN_PARTITIONED_SUBQUERY(col1, 'SELECT ID_SET(col1) FROM myTable') = 1",
        "lookup", "SELECT lookup('dimTable', 'dimValue', 'dimKey', col1) FROM myTable");
    for (Map.Entry<String, String> entry : queries.entrySet()) {
      String function = entry.getKey();
      String query = entry.getValue();

      // Rejected before anything reaches a server
      rowFilters.set(List.of("tenant = 'allowed'"));
      serverRequest.set(null);
      WebApplicationException e = expectThrows(WebApplicationException.class, () -> handler.handleRequest(query));
      assertEquals(e.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode(), function);
      assertTrue(e.getMessage().contains("Cross-table functions are not allowed"), e.getMessage());
      assertNull(serverRequest.get(), function);

      // Allowed, and left for the server to resolve, when no row filter applies to the principal
      rowFilters.set(List.of());
      BrokerResponseNative response;
      try (RequestScope scope = Tracing.getTracer().createRequestScope()) {
        scope.setRequestArrivalTimeMillis(System.currentTimeMillis());
        response = (BrokerResponseNative) handler.handleRequest(
            JsonUtils.newObjectNode().put(Broker.Request.SQL, query), null, null, scope, null);
        assertEquals(scope.getAuthorizedLookupTables(), Set.of());
      }
      assertFalse(response.getRLSFiltersApplied(), function);
      assertNotNull(serverRequest.get(), function);
      assertTrue(BaseSingleStageBrokerRequestHandler.hasCrossTableFunction(serverRequest.get().getPinotQuery()),
          function);
    }

    String subqueryTable = "otherTable_OFFLINE";
    when(tableCache.getActualTableName("otherTable")).thenReturn(subqueryTable);
    when(tableCache.getTableConfig(subqueryTable)).thenReturn(tableCfg);
    when(routingManager.routingExists(subqueryTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(subqueryTable)).thenReturn(10000L);
    for (boolean getCursor : List.of(false, true)) {
      String subquery = "SET getCursor = " + !getCursor + "; SELECT ID_SET(col1) FROM otherTable "
          + "WHERE lookup('dimTable', 'dimValue', 'dimKey', col1) = 'synthetic'";
      String sql = "SET getCursor = " + getCursor + "; SELECT col1 FROM myTable WHERE IN_SUBQUERY(col1, '"
          + subquery.replace("'", "''") + "') = 1";
      try (RequestScope scope = Tracing.getTracer().createRequestScope()) {
        scope.setRequestArrivalTimeMillis(System.currentTimeMillis());
        BrokerResponse response = handler.handleRequest(JsonUtils.newObjectNode().put(Broker.Request.SQL, sql),
            null, null, scope, null);
        assertEquals(response.getExceptionsSize(), 0, response.toString());
        assertEquals(response.getTablesQueried(), Set.of("myTable"));
        assertEquals(scope.getAuthorizedQueryTables(), getCursor ? Set.of(tableName, subqueryTable) : Set.of());
        assertEquals(scope.getCursorSubqueryTables(), getCursor ? Set.of("otherTable") : Set.of());
        assertEquals(scope.getAuthorizedLookupTables(), getCursor ? Set.of("dimTable_OFFLINE") : Set.of());
      }
      if (getCursor) {
        deniedTables.set(Set.of(subqueryTable));
        BrokerResponse denied = handler.handleRequest(sql);
        assertEquals(denied.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
      }
    }

    // The broker must also check a dimension dependency introduced by a table's expression override.
    when(tableCache.getExpressionOverrideMap(tableName)).thenReturn(Map.of(RequestUtils.getIdentifierExpression("col1"),
        CalciteSqlParser.compileToExpression("lookup('dimTable', 'dimValue', 'dimKey', col1)")));
    deniedTables.set(Set.of("dimTable_OFFLINE"));
    serverRequest.set(null);
    WebApplicationException error = expectThrows(WebApplicationException.class,
        () -> handler.handleRequest("SELECT col1 FROM myTable"));
    assertEquals(error.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    assertNull(serverRequest.get());
  }

  /// A handler that passes each request it would send to the servers, a subquery's included, to `serverRequests`
  /// instead of sending it.
  private static BaseSingleStageBrokerRequestHandler newServerRequestCapturingHandler(PinotConfiguration config,
      BrokerRoutingManager routingManager, AccessControlFactory accessControlFactory,
      QueryQuotaManager queryQuotaManager, TableCache tableCache, Consumer<BrokerRequest> serverRequests)
      throws IOException {
    String emptyIdSet = IdSets.create(DataType.STRING).toBase64String();
    return new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(),
        routingManager, accessControlFactory, queryQuotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(),
        null, null) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
      }

      @Override
      protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
          BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        serverRequests.accept(serverBrokerRequest);
        BrokerResponseNative response = BrokerResponseNative.empty();
        Expression projection = serverBrokerRequest.getPinotQuery().getSelectList().get(0);
        if (projection.isSetFunctionCall() && projection.getFunctionCall().getOperator().equalsIgnoreCase("idset")) {
          ResultTable result = mock(ResultTable.class);
          when(result.getRows()).thenReturn(List.<Object[]>of(new Object[]{emptyIdSet}));
          response.setResultTable(result);
        }
        return response;
      }

      @Override
      protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
          long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
          TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        throw new UnsupportedOperationException("Not implemented in test");
      }
    };
  }

  /// A GROUP BY without ORDER BY is ordered on its group keys before the materialized view rewrite, which sees the
  /// ordering as if the user had written it, and goes to the servers that way; the reduce reads the same query. The
  /// rewrite reads the options of the query. By default (`AUTO`) a written ORDER BY on some of the group keys gets the
  /// others appended, and the servers then keep only `LIMIT` groups; one on an aggregate, or with HAVING, goes as
  /// written. `ON` completes those too, and the servers still keep more than `LIMIT` groups of them.
  @Test
  public void testGroupByIsOrderedOnItsGroupKeys()
      throws Exception {
    String tableName = "baseTable_OFFLINE";
    TableCache tableCache = mock(TableCache.class);
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCache.getActualTableName(anyString())).thenReturn(tableName);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("tier_BROKER", "tier_SERVER", null));
    when(tableCache.getTableConfig(tableName)).thenReturn(tableCfg);
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(tableName)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(tableName)).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("Server_localhost_9000")),
            new SegmentsToQuery(List.of("segment01"), List.of())));
    when(routingManager.getRoutingTable(any(), anyLong())).thenReturn(rt);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);
    AtomicReference<PinotQuery> querySeenByMaterializedViewRewrite = new AtomicReference<>();
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenAnswer(invocation -> {
      querySeenByMaterializedViewRewrite.set(((PinotQuery) invocation.getArgument(0)).deepCopy());
      return null;
    });
    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "testBrokerId", new BrokerRequestIdGenerator(), routingManager,
            new AllowAllAccessControlFactory(), queryQuotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null,
            new DefaultMaterializedViewHandler(materializedViewEngine)) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
              BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            serverRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            throw new UnsupportedOperationException("Not implemented in test");
          }
        };

    BrokerResponseNative response =
        (BrokerResponseNative) handler.handleRequest("SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100");
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    List<Expression> orderByKeys = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts ORDER BY ts LIMIT 100").getOrderByList();
    assertEquals(querySeenByMaterializedViewRewrite.get().getOrderByList(), orderByKeys);
    assertEquals(serverRequest.get().getPinotQuery().getOrderByList(), orderByKeys);

    // Ordered on an aggregate, the query goes as written by default
    String onAggregate = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts ORDER BY SUM(revenue) DESC LIMIT 100";
    response = (BrokerResponseNative) handler.handleRequest(onAggregate);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertEquals(serverRequest.get().getPinotQuery().getOrderByList(),
        CalciteSqlParser.compileToPinotQuery(onAggregate).getOrderByList());
    // ON keeps its terms, and the group key it does not order on follows them; ordered on an aggregate, the servers
    // still keep more than LIMIT groups
    response = (BrokerResponseNative) handler.handleRequest("SET orderByGroupKeysRewriteMode = 'ON'; " + onAggregate);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    List<Expression> completedOrderBy = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts ORDER BY SUM(revenue) DESC, ts LIMIT 100").getOrderByList();
    assertEquals(querySeenByMaterializedViewRewrite.get().getOrderByList(), completedOrderBy);
    assertEquals(serverRequest.get().getPinotQuery().getOrderByList(), completedOrderBy);
    assertTrue(QueryContextConverterUtils.getQueryContext(serverRequest.get().getPinotQuery()).isUnsafeTrim());

    // With HAVING, ordered on some of the group keys: as written by default; ON completes the order on the group keys
    // alone, and with HAVING the servers still keep more than LIMIT groups
    String withHaving = "SELECT ts, revenue, COUNT(*) FROM baseTable GROUP BY ts, revenue HAVING COUNT(*) > 1 "
        + "ORDER BY revenue DESC LIMIT 100";
    response = (BrokerResponseNative) handler.handleRequest(withHaving);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertEquals(serverRequest.get().getPinotQuery().getOrderByList(),
        CalciteSqlParser.compileToPinotQuery(withHaving).getOrderByList());
    response = (BrokerResponseNative) handler.handleRequest("SET orderByGroupKeysRewriteMode = 'ON'; " + withHaving);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertEquals(serverRequest.get().getPinotQuery().getOrderByList(), CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, revenue, COUNT(*) FROM baseTable GROUP BY ts, revenue ORDER BY revenue DESC, ts LIMIT 100")
        .getOrderByList());
    assertTrue(QueryContextConverterUtils.getQueryContext(serverRequest.get().getPinotQuery()).isUnsafeTrim());

    // Ordered on some of the group keys without HAVING, the completed order is on all of them: LIMIT groups suffice
    response = (BrokerResponseNative) handler.handleRequest(
        "SELECT ts, revenue, COUNT(*) FROM baseTable GROUP BY ts, revenue ORDER BY revenue DESC LIMIT 100");
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertFalse(QueryContextConverterUtils.getQueryContext(serverRequest.get().getPinotQuery()).isUnsafeTrim());

    // At this sortAggregateLimitThreshold the servers would not take the sorted combine, so the query goes as written
    response = (BrokerResponseNative) handler.handleRequest(
        "SET sortAggregateLimitThreshold = 100; SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100");
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertEquals(serverRequest.get().getPinotQuery().getOrderByListSize(), 0);
  }

  /// The query option picks the mode, in any case, and the broker config sets its default, for a subquery too; the
  /// query option overrides the broker config. A value that is not a mode is rejected: with the query in the query
  /// option, and when the broker starts in the broker config.
  @Test
  public void testOrderByGroupKeysRewriteMode()
      throws Exception {
    String tableName = "baseTable_OFFLINE";
    TableCache tableCache = mock(TableCache.class);
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCache.getActualTableName(anyString())).thenReturn(tableName);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("tier_BROKER", "tier_SERVER", null));
    when(tableCache.getTableConfig(tableName)).thenReturn(tableCfg);
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(tableName)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(tableName)).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("Server_localhost_9000")),
            new SegmentsToQuery(List.of("segment01"), List.of())));
    when(routingManager.getRoutingTable(any(), anyLong())).thenReturn(rt);
    QueryQuotaManager queryQuotaManager = mock(QueryQuotaManager.class);
    when(queryQuotaManager.acquire(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(queryQuotaManager.acquireApplication(anyString())).thenReturn(true);
    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);
    List<BrokerRequest> serverRequests = new ArrayList<>();
    BaseSingleStageBrokerRequestHandler handler =
        newServerRequestCapturingHandler(config, routingManager, new AllowAllAccessControlFactory(), queryQuotaManager,
            tableCache, serverRequests::add);
    String noOrderBy = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100";
    String someKeys =
        "SELECT ts, revenue, COUNT(*) FROM baseTable GROUP BY ts, revenue ORDER BY revenue DESC LIMIT 100";
    String withSubquery =
        "SELECT COUNT(*) FROM baseTable WHERE IN_SUBQUERY(ts, 'SELECT ID_SET(ts) FROM baseTable GROUP BY revenue') = 1";

    // OFF in the query: no ORDER BY is added, and a written one is not completed
    assertEquals(firstServerQuery(handler, serverRequests,
        "SET orderByGroupKeysRewriteMode = 'OFF'; " + noOrderBy).getOrderByListSize(), 0);
    PinotQuery asWritten =
        firstServerQuery(handler, serverRequests, "SET orderByGroupKeysRewriteMode = 'off'; " + someKeys);
    assertEquals(asWritten.getOrderByList(), CalciteSqlParser.compileToPinotQuery(someKeys).getOrderByList());
    assertTrue(QueryContextConverterUtils.getQueryContext(asWritten).isUnsafeTrim());
    // AUTO by default, for a subquery too
    assertEquals(firstServerQuery(handler, serverRequests, withSubquery).getOrderByList(),
        CalciteSqlParser.compileToPinotQuery("SELECT ID_SET(ts) FROM baseTable GROUP BY revenue ORDER BY revenue")
            .getOrderByList());
    // A value that is not a mode fails the query before it reaches a server
    serverRequests.clear();
    assertSingleException(
        (BrokerResponseNative) handler.handleRequest("SET orderByGroupKeysRewriteMode = 'true'; " + noOrderBy),
        QueryErrorCode.QUERY_VALIDATION, "Invalid value for orderByGroupKeysRewriteMode: 'true'");
    assertTrue(serverRequests.isEmpty());

    // OFF in the broker config, for a subquery too, and back to AUTO in the query
    config = new PinotConfiguration(Map.of(Broker.CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE, "off"));
    handler = newServerRequestCapturingHandler(config, routingManager, new AllowAllAccessControlFactory(),
        queryQuotaManager, tableCache, serverRequests::add);
    assertEquals(firstServerQuery(handler, serverRequests, noOrderBy).getOrderByListSize(), 0);
    assertEquals(firstServerQuery(handler, serverRequests, withSubquery).getOrderByListSize(), 0);
    List<Expression> orderedOnTs = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts ORDER BY ts LIMIT 100").getOrderByList();
    assertEquals(firstServerQuery(handler, serverRequests,
        "SET orderByGroupKeysRewriteMode = 'AUTO'; " + noOrderBy).getOrderByList(), orderedOnTs);

    // A broker config that is not a mode stops the broker from starting
    PinotConfiguration notAMode =
        new PinotConfiguration(Map.of(Broker.CONFIG_OF_BROKER_QUERY_ORDER_BY_GROUP_KEYS_REWRITE_MODE, "true"));
    IllegalArgumentException e = Assert.expectThrows(IllegalArgumentException.class,
        () -> newServerRequestCapturingHandler(notAMode, routingManager, new AllowAllAccessControlFactory(),
            queryQuotaManager, tableCache, serverRequests::add));
    assertEquals(e.getMessage(), "Invalid value for pinot.broker.query.order.by.group.keys.rewrite.mode: 'true'. "
        + "Expected one of: [ON, OFF, AUTO]");
  }

  /// Sends the query and returns the first query the broker sent to the servers for it, its subquery if it has one.
  private static PinotQuery firstServerQuery(BaseSingleStageBrokerRequestHandler handler,
      List<BrokerRequest> serverRequests, String query)
      throws Exception {
    serverRequests.clear();
    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(query);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    return serverRequests.get(0).getPinotQuery();
  }

  /// A query with an RLS filter skips the MV rewrite: the broker looks up the RLS filter of the base table
  /// "baseTable_OFFLINE", and the query runs on the base table with that filter in its options.
  @Test
  public void testMaterializedViewRewriteSkippedUnderRls()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    String userSql = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100 "
        + "";
    PinotQuery materializedViewQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts LIMIT 100");

    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.FULL_REWRITE, materializedViewQuery, 1.0);

    AtomicReference<PinotQuery> querySeenByMaterializedViewRewrite = new AtomicReference<>();
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenAnswer(invocation -> {
      querySeenByMaterializedViewRewrite.set(((PinotQuery) invocation.getArgument(0)).deepCopy());
      return plan;
    });
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.routingExists(materializedViewOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);

    /// Use a concrete AccessControl that allows everything but records the table passed to getRowColFilters.
    /// A Mockito mock of an interface cannot reliably stub default interface methods, so we use an
    /// anonymous implementation to avoid NPEs from un-stubbed default-method paths.
    List<String> capturedRlsTables = new java.util.ArrayList<>();
    AccessControl accessControl = new AccessControl() {
      @Override
      public org.apache.pinot.spi.auth.AuthorizationResult authorize(
          org.apache.pinot.spi.auth.broker.RequesterIdentity identity, BrokerRequest request) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableAuthorizationResult authorize(
          org.apache.pinot.spi.auth.broker.RequesterIdentity identity, Set<String> tables) {
        return TableAuthorizationResult.success();
      }

      @Override
      public org.apache.pinot.spi.auth.TableRowColAccessResult getRowColFilters(
          org.apache.pinot.spi.auth.broker.RequesterIdentity identity, String tableWithType) {
        capturedRlsTables.add(tableWithType);
        return new TableRowColAccessResultImpl(List.of("ts = 'allowed'"));
      }
    };

    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    /// Enable row/column-level auth so the RLS path is exercised
    PinotConfiguration config = new PinotConfiguration(
        Map.of(Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, "true"));
    BrokerQueryEventListenerFactory.init(config);

    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, accessControlFactory, quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return BrokerResponseNative.empty();
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);

    /// getRowColFilters must have been called with the base table name, not the materialized view table
    Assert.assertFalse(capturedRlsTables.isEmpty(),
        "getRowColFilters should have been called");
    String rlsTable = capturedRlsTables.get(0);
    Assert.assertNotEquals(rlsTable, materializedViewOfflineTable,
        "RLS filter lookup must NOT use materialized view table name but got: " + rlsTable);
    /// The RLS lookup must use the original base table identity, not the materialized view table.
    /// The table name stored in preRewriteTableName is the raw name from compileSingleStageBrokerRequest
    /// (before type resolution), so we assert on baseRawTable, not baseOfflineTable.
    Assert.assertEquals(rlsTable, baseRawTable,
        "RLS filter lookup must use base table '" + baseRawTable
            + "' not materialized view table, but got: " + rlsTable);
    Assert.assertTrue(response.getRLSFiltersApplied(), "response should report that RLS filters were applied");
    /// The server applies the RLS filter from the `rlsFilters-<rawTableName>` query option, so a query with an RLS
    /// filter must not be rewritten onto the MV: it runs on the base table, with the option of the base table.
    Assert.assertNull(querySeenByMaterializedViewRewrite.get(), "A query with an RLS filter must skip the MV rewrite");
    PinotQuery serverQuery = capturedServerRequest.get().getPinotQuery();
    Assert.assertEquals(serverQuery.getDataSource().getTableName(), baseOfflineTable);
    Assert.assertEquals(serverQuery.getQueryOptions().get(RlsUtils.buildRlsFilterKey(baseRawTable)),
        "( ts = 'allowed' )");
  }

  /// The split-mode time-boundary filter attach helpers moved to
  /// org.apache.pinot.materializedview.handler.DefaultMaterializedViewHandler#attachFilter; their
  /// regression coverage lives in DefaultMaterializedViewHandlerTest in pinot-materialized-view.

  /// Bug: `RlsFiltersRewriter` combines the RLS predicate with an existing WHERE clause via
  /// `RequestUtils.getFunctionExpression(AND, List.of(...))`. The `List<Expression>` overload used
  /// to store the list as-is, so the AND function's operand list was the immutable list returned by
  /// `List.of(...)`.
  ///
  /// When the table also carries an expression-override map, `handleExpressionOverride` recurses
  /// into the filter tree and calls `function.getOperands().replaceAll(...)` on that AND function,
  /// throwing `UnsupportedOperationException` on the immutable operand list.
  ///
  /// This test reproduces the crash by enabling RLS (which yields a combined AND filter) on a query
  /// that already has a WHERE clause, for a table whose expression-override map is non-null. Before
  /// the fix, `handleRequest` throws `UnsupportedOperationException`; after the fix it completes and
  /// reports that RLS filters were applied.
  @Test
  public void testRlsFilterCombinedWithExpressionOverrideDoesNotThrow()
      throws Exception {
    String rawTable = "faroEvents";
    String offlineTable = "faroEvents_OFFLINE";

    // Query with an existing WHERE clause so the RLS rewriter builds a combined AND filter.
    String userSql = "SELECT COUNT(*) FROM faroEvents WHERE ts = 'x'";

    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(rawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(rawTable)).thenReturn(rawTable);
    when(tableCache.getSchema(rawTable)).thenReturn(schema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(tableCache.getTableConfig(offlineTable)).thenReturn(tableCfg);

    // Non-null expression-override map for the table. A non-null map is enough to make
    // handleExpressionOverride recurse into the filter tree and call replaceAll on the AND operands.
    Expression overrideKey = CalciteSqlParser.compileToExpression("ts");
    Expression overrideValue = CalciteSqlParser.compileToExpression("ts");
    when(tableCache.getExpressionOverrideMap(offlineTable)).thenReturn(Map.of(overrideKey, overrideValue));

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(offlineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);

    // AccessControl that allows everything and returns a non-empty RLS filter for the table.
    AccessControl accessControl = new AccessControl() {
      @Override
      public AuthorizationResult authorize(RequesterIdentity identity, BrokerRequest request) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableAuthorizationResult authorize(RequesterIdentity identity, Set<String> tables) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableRowColAccessResult getRowColFilters(RequesterIdentity identity, String tableWithType) {
        return new TableRowColAccessResultImpl(List.of("ts = 'allowed'"));
      }
    };
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration(
        Map.of(Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, "true"));
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, accessControlFactory, quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }
        };

    // Before the fix this throws UnsupportedOperationException from replaceAll on the immutable
    // AND operand list produced by the RLS rewriter.
    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);

    Assert.assertNotNull(response, "handleRequest must return a response, not throw");
    Assert.assertTrue(response.getRLSFiltersApplied(), "response should report that RLS filters were applied");

    // The server query must carry BOTH the RLS predicate and the original WHERE clause, combined
    // under a single AND. This guards against a future regression that silently drops an operand.
    BrokerRequest serverRequest = capturedServerRequest.get();
    Assert.assertNotNull(serverRequest, "server query should have been captured");
    Expression filter = serverRequest.getPinotQuery().getFilterExpression();
    Assert.assertNotNull(filter, "server query must have a filter expression");
    Function filterFunction = filter.getFunctionCall();
    Assert.assertNotNull(filterFunction, "combined filter must be a function");
    Assert.assertEquals(filterFunction.getOperator(), FilterKind.AND.name(),
        "RLS predicate and existing WHERE clause must be combined under AND");
    Assert.assertEquals(filterFunction.getOperands().size(), 2, "combined AND must retain both operands");
    // Collect the RHS string literals of both EQUALS operands: one must be the RLS predicate value
    // ('allowed') and the other the original WHERE-clause value ('x').
    Set<String> literalValues = new HashSet<>();
    for (Expression operand : filterFunction.getOperands()) {
      Function eq = operand.getFunctionCall();
      Assert.assertNotNull(eq, "each AND operand must be a comparison function");
      for (Expression eqOperand : eq.getOperands()) {
        if (eqOperand.getLiteral() != null) {
          literalValues.add(eqOperand.getLiteral().getStringValue());
        }
      }
    }
    Assert.assertTrue(literalValues.contains("allowed"),
        "combined filter must include the RLS predicate, got literals: " + literalValues);
    Assert.assertTrue(literalValues.contains("x"),
        "combined filter must retain the original WHERE clause, got literals: " + literalValues);
  }

  /// The broker fails the query when it cannot apply the RLS filter, instead of running it without the filter.
  @Test
  public void testRlsRewriteFailureFailsTheQuery()
      throws Exception {
    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        newRlsHandler("ts = = 'allowed'", capturedServerRequest, BrokerResponseNative.empty());

    BrokerResponseNative response =
        (BrokerResponseNative) handler.handleRequest("SELECT COUNT(*) FROM faroEvents WHERE ts = 'x'");

    Assert.assertNull(capturedServerRequest.get(), "The query must not reach the servers without its RLS filter");
    Assert.assertEquals(response.getExceptions().size(), 1, response.getExceptions().toString());
    Assert.assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    Assert.assertFalse(response.getExceptions().get(0).getMessage().contains("allowed"),
        "The error must not show the RLS filter: " + response.getExceptions().get(0).getMessage());
    verify(BrokerMetrics.get()).addMeteredTableValue("faroEvents", BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1L);
  }

  @Test
  public void testMaterializedViewRefreshRejectedWithRowColumnAuthorization()
      throws Exception {
    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        newRlsHandler(true, Map.of(), capturedServerRequest, BrokerResponseNative.empty(),
            (tableCache, routingManager) -> when(tableCache.getTableConfig(REFRESH_VIEW_TABLE)).thenReturn(
                new TableConfigBuilder(TableType.OFFLINE).setTableName(REFRESH_VIEW_TABLE)
                    .setIsMaterializedView(true).build()));
    String sql = "SELECT COUNT(*) FROM faroEvents";

    BrokerResponse response = handleMaterializedViewRefresh(handler, sql);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertNull(capturedServerRequest.get());
    verify(BrokerMetrics.get()).addMeteredTableValue("testView", BrokerMeter.QUERY_VALIDATION_EXCEPTIONS, 1L);

    assertEquals(handler.handleRequest(sql).getExceptionsSize(), 0);
    assertNotNull(capturedServerRequest.get());
  }

  /// The broker optimizes the query again after it adds the RLS filter to the WHERE clause, as the server optimizes
  /// its copy of the RLS filter: `level = 2.0` on an INT column becomes `level = 2`.
  @Test
  public void testRlsFilterInWhereClauseIsOptimized()
      throws Exception {
    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        newRlsHandler("level = 2.0", capturedServerRequest, BrokerResponseNative.empty());

    BrokerResponseNative response =
        (BrokerResponseNative) handler.handleRequest("SELECT COUNT(*) FROM faroEvents WHERE ts = 'x'");

    Assert.assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    Expression filter = capturedServerRequest.get().getPinotQuery().getFilterExpression();
    Function policy = filter.getFunctionCall().getOperands().get(0).getFunctionCall();
    Assert.assertEquals(policy.getOperator(), FilterKind.EQUALS.name(), filter.toString());
    Assert.assertEquals(policy.getOperands().get(0).getIdentifier().getName(), "level", filter.toString());
    // The optimizer turns the decimal literal into a long literal
    Assert.assertEquals(policy.getOperands().get(1).getLiteral().getLongValue(), 2L, filter.toString());
  }

  /// Under RLS, the broker hides the stats that show the layout of the whole table, also when an old server sends
  /// them.
  @Test
  public void testRlsHidesTableLayoutStats()
      throws Exception {
    BrokerResponseNative serverResponse = BrokerResponseNative.empty();
    serverResponse.setTotalDocs(1000);
    serverResponse.setNumSegmentsQueried(10);
    serverResponse.setNumSegmentsProcessed(8);
    serverResponse.setNumSegmentsMatched(5);
    serverResponse.setNumConsumingSegmentsQueried(2);
    serverResponse.setNumSegmentsPrunedByServer(2);
    serverResponse.setNumSegmentsPrunedByValue(1);
    serverResponse.setNumDocsScanned(42);
    BaseSingleStageBrokerRequestHandler handler =
        newRlsHandler("ts = 'allowed'", new AtomicReference<>(), serverResponse);

    BrokerResponseNative response =
        (BrokerResponseNative) handler.handleRequest("SELECT COUNT(*) FROM faroEvents WHERE ts = 'x'");

    Assert.assertTrue(response.getRLSFiltersApplied());
    Assert.assertEquals(response.getTotalDocs(), 0L);
    Assert.assertEquals(response.getNumSegmentsQueried(), 0L);
    Assert.assertEquals(response.getNumSegmentsProcessed(), 0L);
    Assert.assertEquals(response.getNumSegmentsMatched(), 0L);
    Assert.assertEquals(response.getNumConsumingSegmentsQueried(), 0L);
    Assert.assertEquals(response.getNumSegmentsPrunedByServer(), 0L);
    Assert.assertEquals(response.getNumSegmentsPrunedByValue(), 0L);
    // numDocsScanned only counts the rows of the tenant, so it stays
    Assert.assertEquals(response.getNumDocsScanned(), 42L);
  }

  @Test
  public void testCursorChecksFiltersAppliedToBrokerOnlyAggregate()
      throws Exception {
    Map<String, List<String>> policies = spy(new HashMap<>());
    // Only the initial policy lookup returns a row filter.
    doReturn(List.of(ROW_FILTER), List.of()).when(policies).getOrDefault(eq("faroEvents"), any());
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true, policies, dispatched,
        BrokerResponseNative.empty(), (cache, routing) -> { });
    String sql = "SET getCursor = true; SET cursorNumRows = 1; SELECT COUNT(*) FROM faroEvents WHERE FALSE";
    assertSingleException((BrokerResponseNative) handler.handleRequest(sql), QueryErrorCode.QUERY_VALIDATION,
        "regular query");

    BrokerResponse unfiltered = handler.handleRequest(sql);
    assertTrue(unfiltered.getExceptions().isEmpty());
    assertEquals(unfiltered.getResultTable().getRows().getFirst()[0], 0L);
    assertNull(dispatched.get());
  }

  @Test
  public void testCursorRejectsFilteredNestedSubquery()
      throws Exception {
    Map<String, List<String>> policies = new HashMap<>();
    policies.put("faroEvents", List.of(ROW_FILTER));
    BrokerResponseNative child = BrokerResponseNative.empty();
    ResultTable result = mock(ResultTable.class);
    String idSet = IdSets.create(DataType.STRING).toBase64String();
    when(result.getRows()).thenReturn(List.<Object[]>of(new Object[]{idSet}));
    child.setResultTable(result);
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true, policies, new AtomicReference<>(), child,
        (cache, routing) -> { }, (request, route) -> policies.clear());
    AbstractResponseStore store = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(handler, null, null, store);
    String sql = "SET getCursor = true; SET cursorNumRows = 1; SELECT level FROM faroEvents "
        + "WHERE IN_SUBQUERY(level, 'SET getCursor = false; SELECT ID_SET(level) FROM faroEvents "
        + "WHERE IN_SUBQUERY(level, ''SELECT ID_SET(level) FROM faroEvents'') = 1') = 1";
    BrokerResponse response = delegate.handleRequest(JsonUtils.newObjectNode().put(Broker.Request.SQL, sql),
        null, null, new DefaultRequestContext(), null);
    assertTrue(child.getRLSFiltersApplied());
    assertTrue(policies.isEmpty());
    assertEquals(response.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertTrue(response.getExceptions().getFirst().getMessage().contains("regular query"));
    Mockito.verifyNoInteractions(store);
  }

  @Test
  public void testLogicalCursorValidationPrecedesCompletion()
      throws Exception {
    String backing = "faroEvents_OFFLINE";
    BaseSingleStageBrokerRequestHandler handler = Mockito.spy(newRlsHandler(true, Map.of(backing, List.of(ROW_FILTER)),
        new AtomicReference<>(), BrokerResponseNative.empty(),
        (tableCache, routingManager) -> configureOfflineLogicalTable(tableCache, routingManager, "events", backing)));
    AbstractResponseStore store = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(handler, null, null, store);
    DefaultRequestContext context = new DefaultRequestContext();
    AtomicReference<BrokerResponse> completed = new AtomicReference<>();
    Mockito.doAnswer(invocation -> {
      assertEquals(context.getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
      completed.set(invocation.getArgument(1));
      return null;
    }).when(handler).onQueryCompletion(eq(context), any());
    String query = "SET getCursor = true; SET cursorNumRows = 1; SELECT level FROM events";
    BrokerResponse response = delegate.handleRequest(JsonUtils.newObjectNode().put(Broker.Request.SQL, query),
        null, null, context, null);
    assertEquals(context.getAuthorizedLogicalTables(), Set.of("events"));
    assertEquals(context.getAuthorizedPhysicalTables(), Set.of(backing));
    Assert.assertSame(completed.get(), response);
    assertEquals(response.getBrokerId(), "broker1");
    assertEquals(response.getRequestId(), Long.toString(context.getRequestId()));
    assertEquals(response.getExceptions().getFirst().getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertTrue(response.getExceptions().getFirst().getMessage().contains("regular query"));
    assertNull(response.getResultTable());
    Mockito.verifyNoInteractions(store);
  }

  @Test
  public void testLogicalTableRlsRequiresServerSupport()
      throws Exception {
    String logical = "events";
    String raw = "faroEvents";
    String physical = "faroEvents_OFFLINE";
    Map<String, List<String>> policies = Map.of(
        logical, List.of("level > 0"), physical, List.of("level < 4"), raw, List.of("ts = 'morning'"));
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true, policies, dispatched,
        BrokerResponseNative.empty(), (tableCache, routingManager) -> {
          when(tableCache.getActualLogicalTableName(logical)).thenReturn(logical);
          Schema schema = tableCache.getSchema(raw);
          when(tableCache.getSchema(logical)).thenReturn(schema);
          when(tableCache.getLogicalTableConfig(logical)).thenReturn(offlineLogicalTable(logical, physical));
          InstanceCapability capability = InstanceCapability.SSE_LOGICAL_TABLE_RLS;
          when(routingManager.getMinServerCapabilityRevision(capability)).thenReturn(0, capability.revision());
        });

    String sql = "SELECT COUNT(*) FROM events";
    BrokerResponse rejected = handler.handleRequest(sql);
    assertEquals(rejected.getExceptions().get(0).getErrorCode(), QueryErrorCode.BROKER_RESOURCE_MISSING.getId());
    assertNull(dispatched.get());

    BrokerResponse accepted = handler.handleRequest(sql);
    assertTrue(accepted.getExceptions().isEmpty(), accepted.getExceptions().toString());
    Map<String, String> options = dispatched.get().getPinotQuery().getQueryOptions();
    assertEquals(options.get(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY), "( level > 0 )");
    assertEquals(options.get(RlsUtils.buildRlsFilterKey(physical)), "( level < 4 ) AND ( ts = 'morning' )");
    assertFalse(options.containsKey(RlsUtils.buildRlsFilterKey(logical)));
  }

  @Test
  public void testLogicalTableRlsHonorsGrpcGroovyPolicy()
      throws Exception {
    String logical = "events";
    String backing = "faroEvents_OFFLINE";
    Map<String, List<String>> policies = new HashMap<>();
    policies.put(logical, List.of("level > 0"));
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    PinotConfiguration config = new PinotConfiguration(Map.of(Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        true, Broker.DISABLE_GROOVY, false));
    BaseSingleStageBrokerRequestHandler handler = spy(newRlsHandler(config, policies, dispatched,
        BrokerResponseNative.empty(),
        (tableCache, routingManager) -> configureOfflineLogicalTable(tableCache, routingManager, logical, backing),
        (request, route) -> { }));
    doReturn(false).when(handler).isGroovySupportedByTransport();

    String sql = "SELECT COUNT(*) FROM events";
    BrokerResponse accepted = handler.handleRequest(sql);
    assertTrue(accepted.getExceptions().isEmpty(), accepted.getExceptions().toString());
    assertEquals(dispatched.get().getPinotQuery().getQueryOptions().get(RlsUtils.LOGICAL_TABLE_RLS_DISABLE_GROOVY_KEY),
        "true");

    dispatched.set(null);
    policies.put(backing, List.of("groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', 'arg0 + 1', level) > 0"));
    BrokerResponseNative rejected = (BrokerResponseNative) handler.handleRequest(sql);
    assertSingleException(rejected, QueryErrorCode.QUERY_VALIDATION, "Cannot apply row-level security");
    assertNull(dispatched.get());
  }

  @Test
  public void testLogicalTableRejectsChangedBackingTablesWithoutRls()
      throws Exception {
    String logical = "events";
    String physical = "faroEvents_OFFLINE";
    String replacement = "replacementEvents_OFFLINE";
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(false, Map.of(), dispatched,
        BrokerResponseNative.empty(), (tableCache, routingManager) -> {
          when(tableCache.getActualLogicalTableName(logical)).thenReturn(logical);
          Schema schema = tableCache.getSchema("faroEvents");
          when(tableCache.getSchema(logical)).thenReturn(schema);
          // Authorization sees the original backing table. Routing sees the refreshed configuration.
          when(tableCache.getLogicalTableConfig(logical)).thenReturn(offlineLogicalTable(logical, physical),
              offlineLogicalTable(logical, replacement));
          TableConfig tableConfig = tableCache.getTableConfig(physical);
          when(tableCache.getTableConfig(replacement)).thenReturn(tableConfig);
          when(routingManager.routingExists(replacement)).thenReturn(true);
          RoutingTable routingTable = routingManager.getRoutingTable(new BrokerRequest(), 0L);
          when(routingManager.getRoutingTable(any(), eq(replacement), anyLong())).thenReturn(routingTable);
        });

    BrokerResponse response = handler.handleRequest("SELECT COUNT(*) FROM events");
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.BROKER_RESOURCE_MISSING.getId());
    assertTrue(response.getExceptions().get(0).getMessage().contains("backing tables changed"));
    assertNull(dispatched.get());
  }

  @Test
  public void testLogicalTableRlsSurvivesHybridFanout()
      throws Exception {
    String logical = "events";
    String raw = "faroEvents";
    String offline = "faroEvents_OFFLINE";
    String realtime = "faroEvents_REALTIME";
    Map<String, List<String>> policies = Map.of(
        logical, List.of("level > 0"), offline, List.of("level > 0"), realtime, List.of("level < 6"));
    AtomicReference<Map<ServerRoutingInstance, InstanceRequest>> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true, policies, new AtomicReference<>(),
        BrokerResponseNative.empty(), (tableCache, routingManager) -> {
          Schema schema = new Schema.SchemaBuilder().setSchemaName(raw)
              .addSingleValueDimension("level", DataType.INT)
              .addDateTime("eventTime", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS").build();
          when(tableCache.getActualLogicalTableName(logical)).thenReturn(logical);
          when(tableCache.getSchema(logical)).thenReturn(schema);
          when(tableCache.getSchema(raw)).thenReturn(schema);
          when(tableCache.getLogicalTableConfig(logical)).thenReturn(new LogicalTableConfigBuilder()
              .setTableName(logical).setRefOfflineTableName(offline).setRefRealtimeTableName(realtime)
              .setPhysicalTableConfigMap(
                  Map.of(offline, new PhysicalTableConfig(), realtime, new PhysicalTableConfig()))
              .setTimeBoundaryConfig(new TimeBoundaryConfig("min", Map.of("includedTables", List.of(offline))))
              .build());
          when(tableCache.getTableConfig(offline)).thenReturn(
              new TableConfigBuilder(TableType.OFFLINE).setTableName(raw).setTimeColumnName("eventTime").build());
          when(tableCache.getTableConfig(realtime)).thenReturn(
              new TableConfigBuilder(TableType.REALTIME).setTableName(raw).setTimeColumnName("eventTime").build());
          when(routingManager.routingExists(realtime)).thenReturn(true);
          when(routingManager.getTimeBoundaryInfo(offline)).thenReturn(new TimeBoundaryInfo("eventTime", "100"));
          RoutingTable routingTable = routingManager.getRoutingTable(new BrokerRequest(), 0L);
          when(routingManager.getRoutingTable(any(), eq(realtime), anyLong())).thenReturn(routingTable);
          allowLogicalTableRls(routingManager);
        }, (original, route) -> dispatched.set(route.getRequestMap(1L, "broker1", false)));

    try (MockedStatic<RlsFiltersRewriter> rewriter =
        Mockito.mockStatic(RlsFiltersRewriter.class, Mockito.CALLS_REAL_METHODS)) {
      BrokerResponse response = handler.handleRequest("SELECT COUNT(*) FROM events");
      assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
      rewriter.verify(() -> RlsFiltersRewriter.compileRowFilter("( level > 0 )"));
      rewriter.verify(() -> RlsFiltersRewriter.compileRowFilter("( level < 6 )"));
    }
    Map<ServerRoutingInstance, InstanceRequest> requests = dispatched.get();
    assertNotNull(requests);
    assertEquals(requests.size(), 2);
    Set<TableType> tableTypes = new HashSet<>();
    for (Map.Entry<ServerRoutingInstance, InstanceRequest> entry : requests.entrySet()) {
      TableType type = entry.getKey().getTableType();
      tableTypes.add(type);
      InstanceRequest request = entry.getValue();
      assertEquals(request.getTableSegmentsInfoListSize(), 1);
      assertEquals(request.getTableSegmentsInfoList().getFirst().getTableName(),
          type == TableType.OFFLINE ? offline : realtime);
      PinotQuery query = request.getQuery().getPinotQuery();
      Map<String, String> options = query.getQueryOptions();
      assertEquals(options.get(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY), "( level > 0 )");
      assertEquals(options.get(RlsUtils.buildRlsFilterKey(offline)), "( level > 0 )");
      assertEquals(options.get(RlsUtils.buildRlsFilterKey(realtime)), "( level < 6 )");
      Function timeFilter = query.getFilterExpression().getFunctionCall();
      assertEquals(timeFilter.getOperands().getFirst().getIdentifier().getName(), "eventTime");
      assertEquals(timeFilter.getOperator(),
          (type == TableType.OFFLINE ? FilterKind.LESS_THAN_OR_EQUAL : FilterKind.GREATER_THAN).name());
    }
    assertEquals(tableTypes, Set.of(TableType.OFFLINE, TableType.REALTIME));
  }

  @Test
  public void testLogicalTableRlsIsSentWithGapfillInnerQuery()
      throws Exception {
    String logical = "events";
    String backing = "faroEvents_OFFLINE";
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    AtomicReference<BrokerRequest> original = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true,
        Map.of(logical, List.of("level > 0"), backing, List.of("level < 4")), dispatched, BrokerResponseNative.empty(),
        (tableCache, routingManager) -> configureOfflineLogicalTable(tableCache, routingManager, logical, backing),
        (request, route) -> original.set(request));

    BrokerResponse response = handler.handleRequest("SELECT timeBucket, level FROM (SELECT "
        + "GAPFILL(ts, '1:MILLISECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss.SSS', "
        + "'2026-01-01 00:00:00.000', '2026-01-01 02:00:00.000', '1:HOURS', TIMESERIESON(level)) AS timeBucket, "
        + "level FROM events) LIMIT 10");
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertNotNull(original.get().getPinotQuery().getDataSource().getSubquery());
    PinotQuery query = dispatched.get().getPinotQuery();
    assertNull(query.getDataSource().getSubquery());
    assertEquals(query.getSelectList(),
        CalciteSqlParser.compileToPinotQuery("SELECT ts AS timeBucket, level FROM events").getSelectList());
    Map<String, String> options = query.getQueryOptions();
    assertEquals(options.get(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY), "( level > 0 )");
    assertEquals(options.get(RlsUtils.buildRlsFilterKey(backing)), "( level < 4 )");
  }

  @Test
  public void testLogicalTableRlsRejectsLookupBeforeDispatch()
      throws Exception {
    String backing = "faroEvents_OFFLINE";
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(true, Map.of(backing, List.of("level < 4")),
        dispatched, BrokerResponseNative.empty(),
        (tableCache, routingManager) -> configureOfflineLogicalTable(tableCache, routingManager, "events", backing));
    WebApplicationException error = expectThrows(WebApplicationException.class,
        () -> handler.handleRequest("SELECT lookup('details', 'label', 'key', level) FROM events"));
    assertEquals(error.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    assertTrue(error.getMessage().contains("Cross-table functions are not allowed on logical table"),
        error.getMessage());
    assertNull(dispatched.get());
  }

  private static void configureOfflineLogicalTable(TableCache tableCache, BrokerRoutingManager routingManager,
      String logical, String backing) {
    when(tableCache.getActualLogicalTableName(logical)).thenReturn(logical);
    Schema schema = tableCache.getSchema("faroEvents");
    when(tableCache.getSchema(logical)).thenReturn(schema);
    when(tableCache.getLogicalTableConfig(logical)).thenReturn(offlineLogicalTable(logical, backing));
    allowLogicalTableRls(routingManager);
  }

  private static void allowLogicalTableRls(BrokerRoutingManager routingManager) {
    InstanceCapability capability = InstanceCapability.SSE_LOGICAL_TABLE_RLS;
    when(routingManager.getMinServerCapabilityRevision(capability)).thenReturn(capability.revision());
  }

  private static LogicalTableConfig offlineLogicalTable(String logical, String physical) {
    return new LogicalTableConfigBuilder().setTableName(logical)
        .setPhysicalTableConfigMap(Map.of(physical, new PhysicalTableConfig())).setRefOfflineTableName(physical)
        .build();
  }

  /// Builds a single-stage handler for the offline table `faroEvents`. The handler captures the server request
  /// and returns `serverResponse` instead of calling the servers.
  private static BaseSingleStageBrokerRequestHandler newRlsHandler(String rlsFilter,
      AtomicReference<BrokerRequest> capturedServerRequest, BrokerResponseNative serverResponse) {
    return newRlsHandler(true, Map.of("faroEvents", List.of(rlsFilter)), capturedServerRequest, serverResponse,
        (tableCache, routingManager) -> { });
  }

  private static BaseSingleStageBrokerRequestHandler newRlsHandler(boolean enableRls,
      Map<String, List<String>> policies, AtomicReference<BrokerRequest> capturedServerRequest,
      BrokerResponseNative serverResponse,
      BiConsumer<TableCache, BrokerRoutingManager> configureRouting) {
    return newRlsHandler(enableRls, policies, capturedServerRequest, serverResponse, configureRouting,
        (original, route) -> { });
  }

  private static BaseSingleStageBrokerRequestHandler newRlsHandler(boolean enableRls,
      Map<String, List<String>> policies, AtomicReference<BrokerRequest> capturedServerRequest,
      BrokerResponseNative serverResponse, BiConsumer<TableCache, BrokerRoutingManager> configureRouting,
      BiConsumer<BrokerRequest, TableRouteInfo> onDispatch) {
    PinotConfiguration config = new PinotConfiguration(
        Map.of(Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH, Boolean.toString(enableRls)));
    return newRlsHandler(config, policies, capturedServerRequest, serverResponse, configureRouting, onDispatch);
  }

  private static BaseSingleStageBrokerRequestHandler newRlsHandler(PinotConfiguration config,
      Map<String, List<String>> policies, AtomicReference<BrokerRequest> capturedServerRequest,
      BrokerResponseNative serverResponse, BiConsumer<TableCache, BrokerRoutingManager> configureRouting,
      BiConsumer<BrokerRequest, TableRouteInfo> onDispatch) {
    String rawTable = "faroEvents";
    String offlineTable = "faroEvents_OFFLINE";
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(rawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addSingleValueDimension("level", DataType.INT)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(rawTable)).thenReturn(rawTable);
    when(tableCache.getSchema(rawTable)).thenReturn(schema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "level", "level"));
    // As in production for a table without expression overrides. The broker then does not optimize the query again
    // for the overrides.
    when(tableCache.getExpressionOverrideMap(anyString())).thenReturn(null);
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(tableCache.getTableConfig(offlineTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(offlineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    when(routingManager.getRoutingTable(any(), eq(offlineTable), anyLong())).thenReturn(rt);
    configureRouting.accept(tableCache, routingManager);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireLogicalTable(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);

    AccessControl accessControl = new AccessControl() {
      @Override
      public AuthorizationResult authorize(RequesterIdentity identity, BrokerRequest request) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableAuthorizationResult authorize(RequesterIdentity identity, Set<String> tables) {
        return TableAuthorizationResult.success();
      }

      @Override
      public TableRowColAccessResult getRowColFilters(RequesterIdentity identity, String tableWithType) {
        return new TableRowColAccessResultImpl(policies.getOrDefault(tableWithType, List.of()));
      }
    };
    AccessControlFactory accessControlFactory = mock(AccessControlFactory.class);
    when(accessControlFactory.create()).thenReturn(accessControl);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    BrokerQueryEventListenerFactory.init(config);

    return new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
        routingManager, accessControlFactory, quotaManager, tableCache,
        ThreadAccountantUtils.getNoOpAccountant(), null) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
      }

      @Override
      protected BrokerResponseNative processBrokerRequest(long requestId,
          BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
          TableRouteInfo route, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        capturedServerRequest.set(serverBrokerRequest);
        onDispatch.accept(originalBrokerRequest, route);
        return serverResponse;
      }
    };
  }

  /// What a server reports when a scalar function fails: the function and its arguments, which are the values of the
  /// row it failed on.
  private static final String LEAKING_ERROR = "Query execution error on: Server_1 Caught exception while invoking "
      + "method: fromDateTime with arguments: [California, yyyy]";
  private static final String ROW_FILTER = "level > 0";
  /// The end of every message the broker writes in place of an error message, but for the request id and the period.
  private static final String WITHHELD = ": error details are withheld because row-level security applies to this "
      + "query. An administrator can find them in the broker log under request id ";

  /// Drives the single-stage pipeline (compile, authorize, attach the row filters, route) and fails the query the way
  /// a server does. The error must come back without the row values.
  @Test
  public void testRowFilteredQueryErrorsCarryNoRowValues()
      throws Exception {
    BrokerResponse response =
        newLeakingRlsHandler(true, List.of(ROW_FILTER)).handleRequest("SELECT ts FROM faroEvents LIMIT 10");

    assertTrue(response.getRLSFiltersApplied());
    assertEquals(response.getExceptions().size(), 1);
    QueryProcessingException error = response.getExceptions().get(0);
    assertEquals(error.getErrorCode(), QueryErrorCode.QUERY_EXECUTION.getId());
    assertEquals(error.getMessage(), "QueryExecutionError" + withheldFrom(response));
  }

  /// Without row filters, or with row-column-level auth off, errors and exceptions keep their message.
  @DataProvider
  public Object[][] unredactedQueries() {
    return new Object[][]{
        {"no row filters", true, List.of()},
        {"row-column-level auth off", false, List.of(ROW_FILTER)},
    };
  }

  @Test(dataProvider = "unredactedQueries")
  public void testUnfilteredQueryErrorsKeepTheirMessage(String name, boolean enableRls, List<String> rowFilters)
      throws Exception {
    BrokerResponse response =
        newLeakingRlsHandler(enableRls, rowFilters).handleRequest("SELECT ts FROM faroEvents LIMIT 10");

    assertFalse(response.getRLSFiltersApplied(), name);
    assertEquals(response.getExceptions().size(), 1, name);
    assertEquals(response.getExceptions().get(0).getMessage(), LEAKING_ERROR, name);
  }

  /// Fails the query with an exception that leaves `doHandleRequest` instead of an error in the response. The REST
  /// resource would answer it with HTTP 500 and its message, so the handler throws one without the details instead,
  /// which still fails the call. No such exception is known to quote a row today; the message here stands in for one
  /// that does.
  @Test
  public void testRowFilteredQueryExceptionsCarryNoRowValues() {
    BaseSingleStageBrokerRequestHandler handler = newThrowingRlsHandler(true, List.of(ROW_FILTER));

    RuntimeException thrown =
        expectThrows(RuntimeException.class, () -> handler.handleRequest("SELECT ts FROM faroEvents LIMIT 10"));

    // The original carries no error code, and neither does its replacement, so the caller falls back to its own.
    assertEquals(thrown.getClass(), RuntimeException.class);
    assertNull(thrown.getCause());
    String message = thrown.getMessage();
    assertTrue(message.matches(Pattern.quote("Query failed" + WITHHELD) + "\\d+\\."), message);
  }

  @Test(dataProvider = "unredactedQueries")
  public void testUnfilteredQueryExceptionsAreThrown(String name, boolean enableRls, List<String> rowFilters) {
    BaseSingleStageBrokerRequestHandler handler = newThrowingRlsHandler(enableRls, rowFilters);

    IllegalStateException thrown = expectThrows(IllegalStateException.class,
        () -> handler.handleRequest("SELECT ts FROM faroEvents LIMIT 10"));

    assertEquals(thrown.getMessage(), LEAKING_ERROR, name);
  }

  /// An `IN_SUBQUERY` subquery fails the outer query with its error in the message, whether the subquery returns
  /// the error or throws it.
  @DataProvider
  public Object[][] subqueryFailures() {
    return new Object[][]{
        {"returned", false, "Caught exception while executing subquery: ", "QueryExecutionError"},
        {"thrown", true, "QueryExecutionError: ", "Query failed"},
    };
  }

  /// An `IN_SUBQUERY` subquery runs while the outer query is compiled, before the outer query has its row filters.
  /// The subquery has row filters of its own, so its error is redacted before the outer query quotes it. The outer
  /// query fails with [QueryErrorCode#QUERY_EXECUTION] either way, as it does without row filters: a thrown exception
  /// that carries no code must not get one, or the query would count as a critical error.
  @Test(dataProvider = "subqueryFailures")
  public void testRowFilteredSubqueryErrorsCarryNoRowValues(String name, boolean thrown, String outerMessage,
      String subqueryErrorName)
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = thrown
        ? newThrowingRlsHandler(true, List.of(ROW_FILTER))
        : newLeakingRlsHandler(true, List.of(ROW_FILTER));

    BrokerResponse response = handler.handleRequest(
        "SELECT ts FROM faroEvents WHERE IN_SUBQUERY(level, 'SELECT ID_SET(level) FROM faroEvents') = 1");

    assertEquals(response.getExceptions().size(), 1, name);
    QueryProcessingException error = response.getExceptions().get(0);
    assertEquals(error.getErrorCode(), QueryErrorCode.QUERY_EXECUTION.getId(), name);
    String message = error.getMessage();
    assertFalse(message.contains("California"), message);
    assertTrue(message.contains(outerMessage), message);
    assertTrue(message.endsWith(subqueryErrorName + withheldFrom(response)), message);
  }

  /// A handler for `faroEvents` whose servers answer every query with [#LEAKING_ERROR], and whose access control
  /// returns `rowFilters` for the table.
  private static BaseSingleStageBrokerRequestHandler newLeakingRlsHandler(boolean enableRls, List<String> rowFilters) {
    BrokerResponseNative serverResponse = new BrokerResponseNative();
    serverResponse.addException(new QueryProcessingException(QueryErrorCode.QUERY_EXECUTION, LEAKING_ERROR));
    return newRlsHandler(enableRls, Map.of("faroEvents", rowFilters), new AtomicReference<>(), serverResponse,
        (tableCache, routingManager) -> { });
  }

  /// A handler like [#newLeakingRlsHandler] whose servers fail with an exception that carries [#LEAKING_ERROR], so
  /// the failure leaves `doHandleRequest` as an exception.
  private static BaseSingleStageBrokerRequestHandler newThrowingRlsHandler(boolean enableRls,
      List<String> rowFilters) {
    return newRlsHandler(enableRls, Map.of("faroEvents", rowFilters), new AtomicReference<>(),
        new BrokerResponseNative(), (tableCache, routingManager) -> { }, (original, route) -> {
          throw new IllegalStateException(LEAKING_ERROR);
        });
  }

  /// The end of every message the broker writes in place of an error message of `response`.
  private static String withheldFrom(BrokerResponse response) {
    return WITHHELD + response.getRequestId() + ".";
  }

  /// When an expression override rewrites a nested predicate to a literal (e.g. `REGEXP_LIKE(foo, '.*') -> TRUE`),
  /// the broker re-runs the query optimizer for offline-only and realtime-only tables so that the literal is removed
  /// before routing, as it already does for hybrid tables. The override is applied after the initial optimization, and
  /// a leftover `TRUE` operand would reach the broker segment pruners, which expect every filter node to be a function
  /// call (e.g. `TimeSegmentPruner.getFilterTimeIntervals` would throw a `NullPointerException`).
  @Test
  public void testExpressionOverrideToLiteralIsOptimizedAwayForNonHybridTables()
      throws Exception {
    for (String tableNameWithType : List.of("mytable_OFFLINE", "mytable_REALTIME")) {
      AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
      newExpressionOverrideHandler(List.of(tableNameWithType), "TRUE", capturedServerRequest)
          .handleRequest("SELECT COUNT(*) FROM mytable WHERE ts >= 1000 AND REGEXP_LIKE(foo, '.*')");
      BrokerRequest serverRequest = capturedServerRequest.get();
      Assert.assertNotNull(serverRequest, tableNameWithType + ": server query should have been captured");
      Expression filter = serverRequest.getPinotQuery().getFilterExpression();
      Assert.assertNotNull(filter, tableNameWithType + ": time predicate must be retained");
      Function filterFunction = filter.getFunctionCall();
      Assert.assertNotNull(filterFunction, tableNameWithType + ": filter must be a function");
      Assert.assertEquals(filterFunction.getOperator(), FilterKind.AND.name());
      for (Expression operand : filterFunction.getOperands()) {
        Assert.assertNotNull(operand.getFunctionCall(),
            tableNameWithType + ": overridden TRUE literal must be optimized away, got filter: " + filter);
      }
    }
  }

  /// When an expression override rewrites a predicate under an AND to `FALSE`, the re-optimized filter collapses to
  /// `FALSE` and the broker returns an empty response without querying any server.
  @Test
  public void testExpressionOverrideToFalseSkipsServersForNonHybridTables()
      throws Exception {
    for (String tableNameWithType : List.of("mytable_OFFLINE", "mytable_REALTIME")) {
      AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
      BrokerResponse response = newExpressionOverrideHandler(List.of(tableNameWithType), "FALSE", capturedServerRequest)
          .handleRequest("SELECT COUNT(*) FROM mytable WHERE ts >= 1000 AND REGEXP_LIKE(foo, '.*')");
      Assert.assertNull(capturedServerRequest.get(),
          tableNameWithType + ": always-false filter must not be sent to servers");
      Assert.assertTrue(response.getExceptions().isEmpty(),
          tableNameWithType + ": unexpected exceptions: " + response.getExceptions());
    }
  }

  /// When an expression override rewrites a predicate under an OR to `TRUE`, the re-optimized filter collapses to
  /// `TRUE` and the broker drops the filter entirely.
  @Test
  public void testExpressionOverrideToTrueUnderOrDropsFilterForNonHybridTables()
      throws Exception {
    for (String tableNameWithType : List.of("mytable_OFFLINE", "mytable_REALTIME")) {
      AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
      newExpressionOverrideHandler(List.of(tableNameWithType), "TRUE", capturedServerRequest)
          .handleRequest("SELECT COUNT(*) FROM mytable WHERE ts >= 1000 OR REGEXP_LIKE(foo, '.*')");
      BrokerRequest serverRequest = capturedServerRequest.get();
      Assert.assertNotNull(serverRequest, tableNameWithType + ": server query should have been captured");
      Assert.assertNull(serverRequest.getPinotQuery().getFilterExpression(),
          tableNameWithType + ": always-true filter must be dropped");
    }
  }

  @Test
  public void testMaterializedViewRefreshValidatesLiveSource()
      throws Exception {
    String offlineTable = "mytable_OFFLINE";
    AtomicReference<BrokerRequest> capturedServerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler hybridHandler = newExpressionOverrideHandler(
        List.of(offlineTable, "mytable_REALTIME"), "TRUE", capturedServerRequest);
    String sql = "SELECT COUNT(*) FROM mytable";

    // With a time boundary the untyped source is hybrid.
    BrokerResponse response = handleMaterializedViewRefresh(hybridHandler, sql);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertNull(capturedServerRequest.get());

    // Without a time boundary the same untyped source would fall back to REALTIME only.
    response = handleMaterializedViewRefresh(hybridHandler, sql);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertNull(capturedServerRequest.get());

    BaseSingleStageBrokerRequestHandler overrideHandler = newExpressionOverrideHandler(List.of(offlineTable),
        "lookup()", capturedServerRequest);
    response = handleMaterializedViewRefresh(overrideHandler, sql);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertNull(capturedServerRequest.get());

    assertEquals(handleMaterializedViewRefresh(hybridHandler, "SELECT COUNT(*) FROM " + offlineTable)
        .getExceptionsSize(), 0);
    assertEquals(capturedServerRequest.get().getPinotQuery().getDataSource().getTableName(), offlineTable);
  }

  @Test
  public void testMaterializedViewRefreshRejectsLogicalSource()
      throws Exception {
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(false, Map.of(), dispatched,
        BrokerResponseNative.empty(), (tableCache, routingManager) ->
            configureOfflineLogicalTable(tableCache, routingManager, "events", "faroEvents_OFFLINE"));

    BrokerResponse response = handleMaterializedViewRefresh(handler, "SELECT COUNT(*) FROM events");
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertTrue(response.getExceptions().get(0).getMessage().contains("requires one physical OFFLINE source"));
    assertNull(dispatched.get());
  }

  @Test
  public void testMaterializedViewRefreshRejectsUnsupportedQueryShapes()
      throws Exception {
    AtomicReference<BrokerRequest> dispatched = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = newRlsHandler(false, Map.of(), dispatched,
        BrokerResponseNative.empty(), (tableCache, routingManager) -> { });

    for (String sql : List.of("SELECT faroEvents.level FROM faroEvents JOIN events ON faroEvents.level = events.level",
        "SELECT level FROM (SELECT level FROM faroEvents)",
        "SELECT timeBucket, level FROM (SELECT "
            + "GAPFILL(ts, '1:MILLISECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss.SSS', "
            + "'2026-01-01 00:00:00.000', '2026-01-01 02:00:00.000', '1:HOURS', TIMESERIESON(level)) AS timeBucket, "
            + "level FROM faroEvents) LIMIT 10",
        "SELECT LOOKUP() FROM faroEvents")) {
      BrokerResponse response = handleMaterializedViewRefresh(handler, sql);
      assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId(), sql);
      assertTrue(response.getExceptions().get(0).getMessage().contains("requires a single-table query"), sql);
    }
    assertNull(dispatched.get());
  }

  private static BrokerResponse handleMaterializedViewRefresh(BaseSingleStageBrokerRequestHandler handler, String sql)
      throws Exception {
    GrpcRequesterIdentity identity = new GrpcRequesterIdentity();
    identity.setMetadata(ImmutableMultimap.of(Broker.Grpc.MATERIALIZED_VIEW_REFRESH, "true",
        Broker.Grpc.MATERIALIZED_VIEW_NAME, REFRESH_VIEW_TABLE));
    return handler.handleRequest(JsonUtils.newObjectNode().put(Broker.Request.SQL, sql), null, identity,
        new DefaultRequestContext(), null);
  }

  @Test
  public void testFingerprintRewriteHonorsGroovyPolicyAfterOverride()
      throws Exception {
    String table = "mytable_OFFLINE";
    String sql = "SET useXXH3_128ForDistinctCount = true; "
        + "SELECT COUNT(DISTINCT foo) FROM mytable WHERE ts >= 1000 AND REGEXP_LIKE(foo, '.*')";
    assertGroovyOverride(List.of(table), table, Map.of(), true, false, sql);
    BrokerRequest request = assertGroovyOverride(List.of(table), table, Map.of(), false, true, sql);
    assertNotNull(request);
    assertEquals(RequestUtils.unwrapAlias(request.getPinotQuery().getSelectList().get(0)),
        CalciteSqlParser.compileToExpression("distinctCount(xxh3_128(toUtf8(foo)))"));
  }

  @Test
  public void testExpressionOverrideHonorsGroovyPolicy()
      throws Exception {
    List<String> hybrid = List.of("mytable_OFFLINE", "mytable_REALTIME");
    for (String overriddenTable : hybrid) {
      for (List<String> tables : List.of(List.of(overriddenTable), hybrid)) {
        // The table setting wins over the broker setting. The broker disables Groovy by default.
        assertGroovyOverride(tables, overriddenTable, Map.of(), null, false);
        assertGroovyOverride(tables, overriddenTable, Map.of(), false, true);
        assertGroovyOverride(tables, overriddenTable, Map.of(Broker.DISABLE_GROOVY, false), null, true);
        assertGroovyOverride(tables, overriddenTable, Map.of(Broker.DISABLE_GROOVY, false), true, false);
      }
    }
  }

  private static void assertGroovyOverride(List<String> tables, String overriddenTable,
      Map<String, Object> brokerConfig, @Nullable Boolean tableDisableGroovy, boolean allowed)
      throws Exception {
    assertGroovyOverride(tables, overriddenTable, brokerConfig, tableDisableGroovy, allowed,
        "SELECT COUNT(*) FROM mytable WHERE ts >= 1000 AND REGEXP_LIKE(foo, '.*')");
  }

  @Nullable
  private static BrokerRequest assertGroovyOverride(List<String> tables, String overriddenTable,
      Map<String, Object> brokerConfig, @Nullable Boolean tableDisableGroovy, boolean allowed, String sql)
      throws Exception {
    String override = "groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', '6 * 7') = 42";
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BrokerResponseNative response = (BrokerResponseNative) newExpressionOverrideHandler(tables,
        List.of(overriddenTable), override, serverRequest, new PinotConfiguration(brokerConfig),
        new QueryConfig(null, tableDisableGroovy, null, null, null, null)).handleRequest(sql);
    if (allowed) {
      assertEquals(response.getExceptions(), List.of());
      assertNotNull(serverRequest.get());
    } else {
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
          "Groovy transform functions are disabled for queries");
      assertNull(serverRequest.get());
    }
    return serverRequest.get();
  }

  private static BaseSingleStageBrokerRequestHandler newExpressionOverrideHandler(List<String> tableNamesWithType,
      String overrideValue, AtomicReference<BrokerRequest> capturedServerRequest) {
    return newExpressionOverrideHandler(tableNamesWithType, tableNamesWithType, overrideValue, capturedServerRequest,
        new PinotConfiguration(), null);
  }

  private static BaseSingleStageBrokerRequestHandler newExpressionOverrideHandler(List<String> tableNamesWithType,
      List<String> overriddenTables, String overrideValue, AtomicReference<BrokerRequest> capturedServerRequest,
      PinotConfiguration config, @Nullable QueryConfig queryConfig) {
    String rawTable = "mytable";
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(rawTable)
        .addSingleValueDimension("foo", DataType.STRING)
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(rawTable)).thenReturn(rawTable);
    when(tableCache.getSchema(rawTable)).thenReturn(schema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("foo", "foo", "ts", "ts"));
    TableConfig tableCfg = mock(TableConfig.class);
    when(tableCfg.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(tableCfg.getQueryConfig()).thenReturn(queryConfig);
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    Map<Expression, Expression> overrides = Map.of(CalciteSqlParser.compileToExpression("REGEXP_LIKE(foo, '.*')"),
        CalciteSqlParser.compileToExpression(overrideValue));
    for (String tableNameWithType : tableNamesWithType) {
      when(tableCache.getTableConfig(tableNameWithType)).thenReturn(tableCfg);
      when(routingManager.routingExists(tableNameWithType)).thenReturn(true);
    }
    for (String overriddenTable : overriddenTables) {
      when(tableCache.getExpressionOverrideMap(overriddenTable)).thenReturn(overrides);
    }
    when(routingManager.getTimeBoundaryInfo("mytable_OFFLINE"))
        .thenReturn(new TimeBoundaryInfo("ts", "1000")).thenReturn(null);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    BrokerQueryEventListenerFactory.init(config);

    return new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(), routingManager,
        new AllowAllAccessControlFactory(), quotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(), null) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
      }

      @Override
      protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
          BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        capturedServerRequest.set(serverBrokerRequest);
        return BrokerResponseNative.empty();
      }
    };
  }

  /// Pins the security-style defense that a user-supplied `materializedViewRewrite=true` query
  /// option (e.g. via `SET materializedViewRewrite='true'`) is stripped at the broker entry
  /// before any compile work. Without the strip, a hostile client could stamp the
  /// broker-internal marker themselves and bypass `BrokerReduceService`'s "Nested query is not
  /// supported without gapfill" safety net on any path where `brokerRequest != serverBrokerRequest`.
  @Test
  public void testMaterializedViewMarkerStrippedFromUserSuppliedOptions()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String baseRawTable = "baseTable";

    /// User attempts to set the internal MV-rewrite marker via the SQL SET-options syntax.
    /// The strip in handleRequest must remove it before the marker can reach the server query.
    String userSql = "SET materializedViewRewrite='true';"
        + "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100";

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<Map<String, String>> capturedServerOptions = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, /*materializedViewHandler*/ null) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Map<String, String> options = serverBrokerRequest.getPinotQuery().getQueryOptions();
            capturedServerOptions.set(options == null ? Map.of() : Map.copyOf(options));
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return BrokerResponseNative.empty();
          }
        };

    handler.handleRequest(userSql);
    Map<String, String> serverOptions = capturedServerOptions.get();
    Assert.assertNotNull(serverOptions, "processBrokerRequest should have been reached and captured server options");
    Assert.assertFalse(serverOptions.containsKey(
        CommonConstants.Broker.Request.QueryOptionKey.MATERIALIZED_VIEW_REWRITE),
        "User-supplied materializedViewRewrite option must be stripped before compile but options were: "
            + serverOptions);
  }

  /// Pins the C1 fix: FULL_REWRITE is skipped at the broker layer when the base table has a
  /// REALTIME sibling, because a batch MV cannot cover newly-streamed rows. Without this guard
  /// the MV swap would silently drop all rows ingested via the realtime stream since the MV last
  /// refreshed — an invisible data-loss path.
  @Test
  public void testMaterializedViewFullRewriteSkippedForHybridBaseTable()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String baseRealtimeTable = "baseTable_REALTIME";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    String userSql = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100";
    PinotQuery materializedViewQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts LIMIT 100");

    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.FULL_REWRITE, materializedViewQuery, 1.0);

    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenReturn(plan);
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(tableCfg);
    /// Critical to this test: the base table is HYBRID. The realtime sibling must exist in the cache
    /// so the FULL_REWRITE hybrid-guard at BaseSingleStageBrokerRequestHandler trips.
    when(tableCache.getTableConfig(baseRealtimeTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.routingExists(baseRealtimeTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerBrokerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerBrokerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Assert.fail("Split path must not be entered when FULL_REWRITE is skipped");
            return null;
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);
    BrokerRequest serverBrokerRequest = capturedServerBrokerRequest.get();
    Assert.assertNotNull(serverBrokerRequest,
        "processBrokerRequest must have been reached after the FULL_REWRITE skip; exceptions: "
            + response.getExceptions());
    /// Server-side query MUST target a base-table variant (OFFLINE or REALTIME) — never the MV
    /// table — because the hybrid guard rejected the FULL_REWRITE swap. Hybrid tables dispatch
    /// to both offline + realtime broker requests, so the test accepts either base-side name.
    String serverTableName = serverBrokerRequest.getPinotQuery().getDataSource().getTableName();
    Assert.assertTrue(
        serverTableName.equals(baseOfflineTable) || serverTableName.equals(baseRealtimeTable),
        "FULL_REWRITE must be skipped on hybrid base tables to avoid silently dropping realtime data; "
            + "expected server query against a base-table variant but got: " + serverTableName);
    Assert.assertNotEquals(serverTableName, materializedViewOfflineTable,
        "Server query must not target the MV table when the FULL_REWRITE was skipped");
    /// And the MV-rewrite marker must NOT have been stamped on the server query.
    Map<String, String> serverOptions = serverBrokerRequest.getPinotQuery().getQueryOptions();
    Assert.assertTrue(serverOptions == null
            || !serverOptions.containsKey(CommonConstants.Broker.Request.QueryOptionKey.MATERIALIZED_VIEW_REWRITE),
        "FULL_REWRITE marker must not be stamped when rewrite is skipped; options: " + serverOptions);
  }

  /// Pins the F1 fix: when the rewrite engine returns a FULL_REWRITE plan and no skip condition
  /// trips (base table is OFFLINE-only, schema present, etc.), the server-side query MUST actually
  /// be swapped to target the MV — not the base table.  The earlier `watermarkMs <= 0` guard in
  /// `DefaultMaterializedViewHandler.compile` was over-broad and silently dropped every
  /// FULL_REWRITE attempt while `annotateResponse` continued to stamp `materializedViewQueried`,
  /// producing a false-positive on every operator-facing metric.  This test asserts the actual
  /// dataSource table name on the server query equals the MV name AND the response's
  /// `materializedViewQueried` matches.
  @Test
  public void testMaterializedViewFullRewriteActuallySwapsServerQuery()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    String userSql = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100";
    PinotQuery materializedViewQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts LIMIT 100");

    /// Engine returns FULL_REWRITE with watermarkMs=0 (the actual production code path for batch
    /// MVs).  Pre-F1, this was silently downgraded to "no rewrite" by the handler's `<= 0` guard
    /// while the response still claimed the MV was used.
    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.FULL_REWRITE, materializedViewQuery, 1.0);

    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenReturn(plan);
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(tableCfg);
    /// OFFLINE-only base table — no realtime sibling, so the hybrid-guard does NOT trip.
    when(tableCache.getTableConfig(TableNameBuilder.REALTIME.tableNameWithType(baseRawTable))).thenReturn(null);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.routingExists(materializedViewOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerBrokerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerBrokerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            return BrokerResponseNative.empty();
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);
    BrokerRequest serverBrokerRequest = capturedServerBrokerRequest.get();
    Assert.assertNotNull(serverBrokerRequest,
        "processBrokerRequest must have been reached after the FULL_REWRITE swap; exceptions: "
            + response.getExceptions());
    /// The actual swap MUST have happened — server-side query targets the MV, not the base table.
    String serverTableName = serverBrokerRequest.getPinotQuery().getDataSource().getTableName();
    Assert.assertEquals(serverTableName, materializedViewOfflineTable,
        "FULL_REWRITE must swap the server query to target the MV table but got: " + serverTableName);
    /// The MV-rewrite marker MUST be stamped on the server query.
    Map<String, String> serverOptions = serverBrokerRequest.getPinotQuery().getQueryOptions();
    Assert.assertNotNull(serverOptions, "Server query options must contain the MV-rewrite marker");
    Assert.assertEquals(
        serverOptions.get(CommonConstants.Broker.Request.QueryOptionKey.MATERIALIZED_VIEW_REWRITE), "true",
        "FULL_REWRITE marker must be stamped on the committed swap; options: " + serverOptions);
    /// And the response must report the MV name (no false positive — the swap really did happen).
    Assert.assertEquals(response.getMaterializedViewQueried(), materializedViewOfflineTable,
        "Response must report the MV name when the swap was committed");

    /// The view's Groovy setting decides about the view's expression overrides, so the base table says the opposite.
    TableConfig viewConfig = mock(TableConfig.class);
    when(viewConfig.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(viewConfig);
    Expression override = CalciteSqlParser.compileToExpression(
        "groovy('{\"returnType\":\"STRING\",\"isSingleValue\":true}', '6 * 7')");
    when(tableCache.getExpressionOverrideMap(materializedViewOfflineTable)).thenReturn(
        Map.of(CalciteSqlParser.compileToExpression("ts"), override));
    for (boolean viewDisablesGroovy : new boolean[]{true, false}) {
      when(tableCfg.getQueryConfig()).thenReturn(new QueryConfig(null, !viewDisablesGroovy, null, null, null, null));
      when(viewConfig.getQueryConfig()).thenReturn(new QueryConfig(null, viewDisablesGroovy, null, null, null, null));
      capturedServerBrokerRequest.set(null);
      response = (BrokerResponseNative) handler.handleRequest(userSql);
      if (viewDisablesGroovy) {
        assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
            "Groovy transform functions are disabled for queries");
        assertNull(capturedServerBrokerRequest.get());
      } else {
        assertEquals(response.getExceptions(), List.of());
        PinotQuery viewServerQuery = capturedServerBrokerRequest.get().getPinotQuery();
        assertEquals(viewServerQuery.getDataSource().getTableName(), materializedViewOfflineTable);
        assertTrue(viewServerQuery.getSelectList().contains(override), viewServerQuery.toString());
      }
    }
  }

  /// Per-query opt-out: a query carrying `enableMaterializedViewRewrite=false` (the option the
  /// MV minion executor injects onto its materialization query) MUST bypass the rewrite path
  /// entirely.  This is the regression guard for the circular-rewrite hazard: a materialization
  /// query reads the base table, and with broker-wide MV rewrite enabled it would otherwise be
  /// eligible to be rewritten back onto an MV over the same base table (its own MV, or a sibling).
  /// Using the identical setup to [#testMaterializedViewFullRewriteActuallySwapsServerQuery]
  /// (which DOES swap), this asserts the gate prevents the swap: the rewrite engine is never
  /// consulted, the server query targets the base table, no MV marker is stamped, and the response
  /// reports no MV.
  @Test
  public void testMaterializedViewRewriteSkippedWhenDisabledByQueryOption()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    String baseSql = "SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts LIMIT 100";
    String userSql = "SET enableMaterializedViewRewrite='false';" + baseSql;
    PinotQuery materializedViewQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts LIMIT 100");

    /// The engine WOULD return a committable FULL_REWRITE if consulted — but the gate must ensure
    /// it is never consulted at all.
    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.FULL_REWRITE, materializedViewQuery, 1.0);
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenReturn(plan);
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);
    when(tableCache.getTableConfig(TableNameBuilder.REALTIME.tableNameWithType(baseRawTable))).thenReturn(null);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerBrokerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerBrokerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Assert.fail("MV split path must not be reached when enableMaterializedViewRewrite=false");
            return BrokerResponseNative.empty();
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);
    BrokerRequest serverBrokerRequest = capturedServerBrokerRequest.get();
    Assert.assertNotNull(serverBrokerRequest,
        "processBrokerRequest must have been reached on the base-table path; exceptions: "
            + response.getExceptions());
    /// The rewrite engine must never be consulted when the per-query opt-out is set.
    verify(materializedViewEngine, never()).tryRewrite(any(PinotQuery.class), anyString());
    /// The server query MUST target the base table — no swap to the MV.
    String serverTableName = serverBrokerRequest.getPinotQuery().getDataSource().getTableName();
    Assert.assertEquals(serverTableName, baseOfflineTable,
        "Query with enableMaterializedViewRewrite=false must target the base table but got: " + serverTableName);
    /// No MV-rewrite marker may be stamped.
    Map<String, String> serverOptions = serverBrokerRequest.getPinotQuery().getQueryOptions();
    Assert.assertTrue(serverOptions == null
            || !serverOptions.containsKey(CommonConstants.Broker.Request.QueryOptionKey.MATERIALIZED_VIEW_REWRITE),
        "MV-rewrite marker must not be stamped when rewrite is disabled; options: " + serverOptions);
    /// And the response must NOT report a materializedViewQueried.
    Assert.assertNull(response.getMaterializedViewQueried(),
        "Response must not report a materializedViewQueried when rewrite is disabled by the query option");

    capturedServerBrokerRequest.set(null);
    BrokerResponse refreshResponse = handleMaterializedViewRefresh(handler,
        "SET enableMaterializedViewRewrite='true';" + baseSql);
    assertEquals(refreshResponse.getExceptionsSize(), 0);
    assertEquals(capturedServerBrokerRequest.get().getPinotQuery().getDataSource().getTableName(), baseOfflineTable);
    verify(materializedViewEngine, never()).tryRewrite(any(PinotQuery.class), anyString());
  }

  /// Pins the cascade-prevention guard: when the user's query already targets an MV table
  /// directly (`TableConfig.isMaterializedView()` is `true`), the broker must skip
  /// MV rewrite entirely.  Cascading MV-to-MV rewrites are not supported, and the explicit
  /// guard uses the new flag from PR #18564 as the single source of truth for MV identity.
  @Test
  public void testMaterializedViewRewriteSkippedWhenUserQueryTargetsMaterializedView()
      throws Exception {
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String materializedViewRawTable = "mv_baseTable";

    String userSql = "SELECT ts, SUM(revenue) FROM mv_baseTable GROUP BY ts LIMIT 100";

    /// The engine should NEVER be invoked — the broker's cascade guard fires first.  Use a strict
    /// mock that fails if `tryRewrite` is called.
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString()))
        .thenThrow(new AssertionError("MV engine must not be invoked when the user query already targets an MV"));
    MaterializedViewHandler materializedViewHandler = new DefaultMaterializedViewHandler(materializedViewEngine);

    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(materializedViewRawTable)).thenReturn(materializedViewRawTable);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig mvTableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(mvTableCfg.getTenantConfig()).thenReturn(tenant);
    /// The MV's TableConfig declares MV identity via the new isMaterializedView flag.
    when(mvTableCfg.isMaterializedView()).thenReturn(true);
    when(tableCache.getTableConfig(materializedViewOfflineTable)).thenReturn(mvTableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(materializedViewOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerBrokerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerBrokerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Assert.fail("Split path must not be entered when the cascade guard fires");
            return null;
          }
        };

    BrokerResponseNative response = (BrokerResponseNative) handler.handleRequest(userSql);
    BrokerRequest serverBrokerRequest = capturedServerBrokerRequest.get();
    Assert.assertNotNull(serverBrokerRequest,
        "processBrokerRequest must have been reached without invoking MV rewrite; exceptions: "
            + response.getExceptions());
    /// The server query MUST still target the MV table the user explicitly named — the rewrite is
    /// skipped, but the user's choice of table stands.
    String serverTableName = serverBrokerRequest.getPinotQuery().getDataSource().getTableName();
    Assert.assertEquals(serverTableName, materializedViewOfflineTable,
        "User-issued MV query must run as-is when the cascade guard fires; got: " + serverTableName);
    /// The MV-rewrite marker must NOT have been stamped (no rewrite happened).
    Map<String, String> serverOptions = serverBrokerRequest.getPinotQuery().getQueryOptions();
    Assert.assertTrue(serverOptions == null
            || !serverOptions.containsKey(CommonConstants.Broker.Request.QueryOptionKey.MATERIALIZED_VIEW_REWRITE),
        "MV-rewrite marker must not be stamped when the cascade guard skipped rewrite; options: " + serverOptions);
    /// And the response must NOT report a materializedViewQueried — no MV was selected.
    Assert.assertNull(response.getMaterializedViewQueried(),
        "Response must not report a materializedViewQueried when the cascade guard fired");
  }

  /// Pins the fix for the reviewer-flagged regression: `EXPLAIN PLAN FOR <query>` against a
  /// SPLIT-eligible MV must NOT enter `tryExecuteMaterializedViewSplit` (which would dispatch
  /// dual scatter-gather to base+MV and merge live `DataTable`s).  The broker must fall
  /// through to the standard explain handling instead.
  @Test
  public void testMaterializedViewSplitSkippedForExplainQuery()
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String materializedViewOfflineTable = "mv_baseTable_OFFLINE";
    String baseRawTable = "baseTable";
    String materializedViewRawTable = "mv_baseTable";

    String userSql = "EXPLAIN PLAN FOR SELECT ts, SUM(revenue) FROM baseTable GROUP BY ts";
    PinotQuery materializedViewServerQuery = CalciteSqlParser.compileToPinotQuery(
        "SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts");

    MaterializedViewRewritePlan plan = new MaterializedViewRewritePlan(
        materializedViewOfflineTable, MatchType.EXACT, ExecutionMode.SPLIT_REWRITE,
        materializedViewServerQuery, 1.0);

    Schema baseSchema = new Schema.SchemaBuilder()
        .setSchemaName(baseRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(materializedViewRawTable)
        .addSingleValueDimension("ts", DataType.STRING)
        .addMetric("revenue", DataType.DOUBLE)
        .build();

    /// Mock the handler directly so we can return a SPLIT context from `compile()` and assert
    /// `executeSplit()` is NEVER called.  Using the concrete `DefaultMaterializedViewHandler`
    /// would force us to thread a full split plan + dispatcher through the engine mock; the
    /// direct handler mock is the minimal scaffolding needed to pin the explain-skip behavior.
    MaterializedViewHandler materializedViewHandler = mock(MaterializedViewHandler.class);
    when(materializedViewHandler.compile(any(MaterializedViewCompileContext.class)))
        .thenReturn(MaterializedViewContext.forSplitRewrite(
            plan, materializedViewServerQuery, materializedViewOfflineTable, materializedViewSchema));
    when(materializedViewHandler.executeSplit(any(MaterializedViewSplitExecutionContext.class)))
        .thenThrow(new AssertionError("executeSplit must not run for EXPLAIN queries"));

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName(baseRawTable)).thenReturn(baseRawTable);
    when(tableCache.getSchema(baseRawTable)).thenReturn(baseSchema);
    when(tableCache.getSchema(materializedViewRawTable)).thenReturn(materializedViewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig tableCfg = mock(TableConfig.class);
    TenantConfig tenant = new TenantConfig("t_BROKER", "t_SERVER", null);
    when(tableCfg.getTenantConfig()).thenReturn(tenant);
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(tableCfg);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(baseOfflineTable)).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable rt = mock(RoutingTable.class);
    when(rt.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), Mockito.anyLong())).thenReturn(rt);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);

    AtomicReference<BrokerRequest> capturedServerBrokerRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(),
            routingManager, new AllowAllAccessControlFactory(), quotaManager, tableCache,
            ThreadAccountantUtils.getNoOpAccountant(), null, materializedViewHandler) {
          @Override
          public void start() {
          }

          @Override
          public void shutDown() {
          }

          @Override
          protected BrokerResponseNative processBrokerRequest(long requestId,
              BrokerRequest originalBrokerRequest, BrokerRequest serverBrokerRequest,
              TableRouteInfo route, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            capturedServerBrokerRequest.set(serverBrokerRequest);
            return BrokerResponseNative.empty();
          }

          @Override
          protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
              long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
              TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
              RequestContext requestContext) {
            Assert.fail("processMaterializedViewSplitBrokerRequest must not run for EXPLAIN queries");
            return null;
          }
        };

    handler.handleRequest(userSql);
    BrokerRequest serverBrokerRequest = capturedServerBrokerRequest.get();
    Assert.assertNotNull(serverBrokerRequest,
        "EXPLAIN must fall through to the standard explain handling — processBrokerRequest captures the request");
    /// The standard explain path uses the BASE table, not the MV.  The split branch was skipped.
    String serverTableName = serverBrokerRequest.getPinotQuery().getDataSource().getTableName();
    Assert.assertEquals(serverTableName, baseOfflineTable,
        "EXPLAIN must route to the base table, not the MV; SPLIT must not have swapped routing");
  }

  @DataProvider
  public Object[][] splitGroovyOverrides() {
    String groovy = "groovy('{\"returnType\":\"STRING\",\"isSingleValue\":true}', '6 * 7')";
    return new Object[][]{
        {"mv_baseTable_OFFLINE", "ts", groovy},
        // Matches only the time boundary that the split adds, so the original query stays valid.
        {"baseTable_OFFLINE", "ts >= '2026-06-01'", groovy + " = '42'"}
    };
  }

  /// A Groovy override of either side must not reach its servers; the query falls back to the base table and must not
  /// keep the time boundary of the split.
  @Test(dataProvider = "splitGroovyOverrides")
  public void testMaterializedViewSplitRejectsGroovyOverride(String overriddenTable, String overridden,
      String override)
      throws Exception {
    String baseOfflineTable = "baseTable_OFFLINE";
    String viewOfflineTable = "mv_baseTable_OFFLINE";
    PinotQuery viewQuery =
        CalciteSqlParser.compileToPinotQuery("SELECT ts, SUM(revenue) FROM mv_baseTable_OFFLINE GROUP BY ts");
    Schema baseSchema = new Schema.SchemaBuilder().setSchemaName("baseTable")
        .addSingleValueDimension("ts", DataType.STRING).addMetric("revenue", DataType.DOUBLE).build();
    Schema viewSchema = new Schema.SchemaBuilder().setSchemaName("mv_baseTable")
        .addSingleValueDimension("ts", DataType.STRING).addMetric("revenue", DataType.DOUBLE).build();

    MaterializedViewHandler viewHandler = mock(MaterializedViewHandler.class);
    when(viewHandler.compile(any(MaterializedViewCompileContext.class))).thenReturn(
        MaterializedViewContext.forSplitRewrite(
            new MaterializedViewRewritePlan(viewOfflineTable, MatchType.EXACT, ExecutionMode.SPLIT_REWRITE, viewQuery,
                1.0), viewQuery, viewOfflineTable, viewSchema));
    when(viewHandler.executeSplit(any(MaterializedViewSplitExecutionContext.class))).thenAnswer(invocation -> {
      MaterializedViewSplitExecutionContext context = invocation.getArgument(0);
      PinotQuery splitBaseQuery = context.getBaseServerPinotQuery().deepCopy();
      splitBaseQuery.setFilterExpression(RequestUtils.getFunctionExpression("AND", splitBaseQuery.getFilterExpression(),
          CalciteSqlParser.compileToExpression("ts >= '2026-06-01'")));
      return context.getDispatcher().dispatch(context.getOriginalBrokerRequest(), splitBaseQuery,
          context.getBaseRouteInfo(), baseSchema, viewQuery.deepCopy(), viewOfflineTable, viewSchema, 10000L);
    });

    TableCache tableCache = mock(TableCache.class);
    when(tableCache.getActualTableName("baseTable")).thenReturn("baseTable");
    when(tableCache.getSchema("baseTable")).thenReturn(baseSchema);
    when(tableCache.getSchema("mv_baseTable")).thenReturn(viewSchema);
    when(tableCache.getColumnNameMap(anyString())).thenReturn(Map.of("ts", "ts", "revenue", "revenue"));
    TableConfig baseConfig = mock(TableConfig.class);
    TableConfig viewConfig = mock(TableConfig.class);
    when(baseConfig.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(viewConfig.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(tableCache.getTableConfig(baseOfflineTable)).thenReturn(baseConfig);
    when(tableCache.getTableConfig(viewOfflineTable)).thenReturn(viewConfig);
    Expression overrideExpression = CalciteSqlParser.compileToExpression(override);
    when(tableCache.getExpressionOverrideMap(overriddenTable)).thenReturn(
        Map.of(CalciteSqlParser.compileToExpression(overridden), overrideExpression));

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists(anyString())).thenReturn(true);
    when(routingManager.routingExists("baseTable_REALTIME")).thenReturn(false);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable routingTable = mock(RoutingTable.class);
    when(routingTable.getServerInstanceToSegmentsMap()).thenReturn(
        Map.of(new ServerInstance(new InstanceConfig("server01_9000")),
            new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), anyLong())).thenReturn(routingTable);
    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    BrokerMetrics.register(mock(BrokerMetrics.class));

    PinotConfiguration config = new PinotConfiguration();
    for (boolean baseDisablesGroovy : new boolean[]{true, false}) {
      // The base table's policy decides, so the view says the opposite.
      when(baseConfig.getQueryConfig()).thenReturn(new QueryConfig(null, baseDisablesGroovy, null, null, null, null));
      when(viewConfig.getQueryConfig()).thenReturn(new QueryConfig(null, !baseDisablesGroovy, null, null, null, null));
      BrokerQueryEventListenerFactory.init(config);
      AtomicReference<TableRouteInfo> fallbackRoute = new AtomicReference<>();
      AtomicReference<TableRouteInfo> splitBaseRoute = new AtomicReference<>();
      new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(), routingManager,
          new AllowAllAccessControlFactory(), quotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(), null,
          viewHandler) {
        @Override
        public void start() {
        }

        @Override
        public void shutDown() {
        }

        @Override
        protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
            BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
            RequestContext requestContext) {
          fallbackRoute.set(route);
          return BrokerResponseNative.empty();
        }

        @Override
        protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
            long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
            TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
            RequestContext requestContext) {
          splitBaseRoute.set(baseRoute);
          return BrokerResponseNative.empty();
        }
      }.handleRequest("SELECT ts, SUM(revenue) FROM baseTable WHERE revenue > 5 GROUP BY ts");
      TableRouteInfo executedRoute = baseDisablesGroovy ? fallbackRoute.get() : splitBaseRoute.get();
      assertNull(baseDisablesGroovy ? splitBaseRoute.get() : fallbackRoute.get());
      PinotQuery offlineQuery = executedRoute.getOfflineBrokerRequest().getPinotQuery();
      assertEquals(offlineQuery.getDataSource().getTableName(), baseOfflineTable);
      Expression fullFilter = CalciteSqlParser.compileToExpression("revenue > 5");
      if (baseDisablesGroovy) {
        assertEquals(offlineQuery.getFilterExpression(), fullFilter);
      } else {
        List<Expression> filters = offlineQuery.getFilterExpression().getFunctionCall().getOperands();
        assertEquals(filters.size(), 2);
        assertTrue(filters.contains(fullFilter), filters.toString());
        assertEquals(filters.contains(overrideExpression), overriddenTable.equals(baseOfflineTable));
      }
    }
  }

  @Test
  public void testExtractLookupTableNames() {
    // No lookup at all
    Assert.assertEquals(extractLookupTableNames("SELECT col FROM tbl WHERE col > 1"), Set.of());

    // Select list, filter, group-by, order-by and having
    Assert.assertEquals(extractLookupTableNames("SELECT lookup('dimA', 'c', 'pk', col) FROM tbl"),
        Set.of("dimA_OFFLINE"));
    Assert.assertEquals(extractLookupTableNames("SELECT col FROM tbl WHERE lookup('dimA', 'c', 'pk', col) = 'x'"),
        Set.of("dimA_OFFLINE"));
    Assert.assertEquals(
        extractLookupTableNames("SELECT COUNT(*) FROM tbl GROUP BY lookup('dimA', 'c', 'pk', col)"),
        Set.of("dimA_OFFLINE"));
    Assert.assertEquals(extractLookupTableNames("SELECT col FROM tbl ORDER BY lookup('dimA', 'c', 'pk', col)"),
        Set.of("dimA_OFFLINE"));
    Assert.assertEquals(
        extractLookupTableNames("SELECT COUNT(*) FROM tbl GROUP BY col HAVING COUNT(*) > 1 AND MAX(col) > 0"),
        Set.of());

    // Wrapped in another function, aliased, and nested inside another lookup's join value
    Assert.assertEquals(extractLookupTableNames("SELECT UPPER(lookup('dimA', 'c', 'pk', col)) AS a FROM tbl"),
        Set.of("dimA_OFFLINE"));
    Assert.assertEquals(
        extractLookupTableNames("SELECT lookup('dimA', 'c', 'pk', lookup('dimB', 'c', 'pk', col)) FROM tbl"),
        Set.of("dimA_OFFLINE", "dimB_OFFLINE"));

    // The function name is canonicalized, so casing in the query must not hide the table
    Assert.assertEquals(extractLookupTableNames("SELECT LOOKUP('dimA', 'c', 'pk', col) FROM tbl"),
        Set.of("dimA_OFFLINE"));

    // Multiple distinct dimension tables
    Assert.assertEquals(extractLookupTableNames(
            "SELECT lookup('dimA', 'c', 'pk', col) FROM tbl WHERE lookup('dimB', 'c', 'pk', col) = 'x'"),
        Set.of("dimA_OFFLINE", "dimB_OFFLINE"));
  }

  @Test
  public void testExtractLookupTableNamesFromPartitionedSubquery() {
    // Use a synthetic expression tree to exercise dependency collection without executing a partitioned query.
    PinotQuery query = new PinotQuery();
    Expression column = RequestUtils.getIdentifierExpression("col");
    Expression subquery = RequestUtils.getFunctionExpression("In_Partitioned_Subquery", column,
        RequestUtils.getLiteralExpression("SELECT lookup('dimA_OFFLINE', 'c', 'pk', col) FROM tbl"));
    query.setSelectList(List.of(subquery));
    Assert.assertEquals(BaseSingleStageBrokerRequestHandler.extractLookupTableNames(query), Set.of("dimA_OFFLINE"));

    subquery.getFunctionCall().setOperands(List.of(column,
        RequestUtils.getLiteralExpression("SELECT ID_SET(col) FROM tbl")));
    Assert.assertTrue(BaseSingleStageBrokerRequestHandler.extractLookupTableNames(query).isEmpty());

    subquery.getFunctionCall().setOperands(List.of(column, column));
    expectThrows(BadQueryRequestException.class,
        () -> BaseSingleStageBrokerRequestHandler.extractLookupTableNames(query));
  }

  private static Set<String> extractLookupTableNames(String sql) {
    return BaseSingleStageBrokerRequestHandler.extractLookupTableNames(CalciteSqlParser.compileToPinotQuery(sql));
  }

  @Test
  public void testQueryNamesResolvedBeforeRouting()
      throws Exception {
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest, null);

    BrokerResponseNative response = handleRequest(handler,
        "SELECT col1 AS col2, amount FROM swapped WHERE col2 > 1 ORDER BY col2", null);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    // The user alias `col2` is applied to ORDER BY at parse time, so ORDER BY reads the selected column, not the column
    // queried as `col2`
    PinotQuery serverQuery = serverRequest.get().getPinotQuery();
    assertEquals(serverQuery.getSelectList(), List.of(
        RequestUtils.getFunctionExpression("as", RequestUtils.getIdentifierExpression("col2"),
            RequestUtils.getIdentifierExpression("col2")),
        RequestUtils.getFunctionExpression("as", RequestUtils.getIdentifierExpression("col3"),
            RequestUtils.getIdentifierExpression("amount"))));
    PinotQuery expected = CalciteSqlParser.compileToPinotQuery("SELECT col2 FROM swapped WHERE col1 > 1 ORDER BY col2");
    assertEquals(serverQuery.getFilterExpression(), expected.getFilterExpression());
    assertEquals(serverQuery.getOrderByList(), expected.getOrderByList());
  }

  @Test
  public void testGapfillRejectedOnTableResolvingQueryNames()
      throws Exception {
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest, null);

    BrokerResponseNative response = handleRequest(handler, "SELECT time_col, amount FROM ("
        + "SELECT GAPFILL(DATETIMECONVERT(ts, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '1:HOURS'), "
        + "'1:MILLISECONDS:EPOCH', '0', '86400000', '1:HOURS', FILL(amount, 'FILL_PREVIOUS_VALUE'), "
        + "TIMESERIESON(col1)) AS time_col, amount, col1 FROM swapped LIMIT 100) LIMIT 100", null);
    assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
        "Nested queries (GAPFILL) are not supported on table: swapped with column name mode: ALIASES_OVERRIDE");
    assertNull(serverRequest.get());
  }

  /// Servers parse the filter arguments of the theta sketch functions against physical column names, so with the swap
  /// `col1 = 1` would filter on the column queried as `col2`
  @Test
  public void testThetaSketchRejectedOnTableResolvingQueryNames()
      throws Exception {
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest, null);
    for (String function : List.of("DISTINCTCOUNTTHETASKETCH", "DISTINCTCOUNTRAWTHETASKETCH")) {
      BrokerResponseNative response = handleRequest(handler,
          "SELECT " + function + "(col2, '', 'col1 = 1', 'SET_UNION($1)') FROM swapped", null);
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
          function + " is not supported on table: swapped with column name mode: ALIASES_OVERRIDE");
      assertNull(serverRequest.get());
    }
    // Still allowed in the default mode
    handler = createQueryNameHandler(serverRequest, null, null, false);
    BrokerResponseNative response = handleRequest(handler,
        "SELECT DISTINCTCOUNTTHETASKETCH(col2, '', 'col1 = 1', 'SET_UNION($1)') FROM swapped", null);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
  }

  /// Servers read the dimension table columns of `lookup()` from its string literals as physical column names, so with
  /// the swap in `dim` the column `a` would read the column queried as `b`. The queried table's mode does not matter.
  @Test
  public void testLookupRejectedOnDimensionTableResolvingQueryNames()
      throws Exception {
    for (String columnNameMode : new String[]{"ALIASES_OVERRIDE", null}) {
      AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
      BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest, null, columnNameMode, false);
      BrokerResponseNative response =
          handleRequest(handler, "SELECT col1, LOOKUP('dim', 'a', 'id', col1) FROM swapped", null);
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
          "LOOKUP is not supported on dimension table: dim with column name mode: ALIASES_OVERRIDE");
      assertNull(serverRequest.get());
      response = handleRequest(handler, "SELECT col1 FROM swapped WHERE LOOKUP('dim', 'a', 'id', col1) > 1", null);
      assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
          "LOOKUP is not supported on dimension table: dim with column name mode: ALIASES_OVERRIDE");
      assertNull(serverRequest.get());

      // A dimension table in the default mode is still allowed
      response = handleRequest(handler, "SELECT col1, LOOKUP('otherDim', 'a', 'id', col1) FROM swapped", null);
      assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
      assertNotNull(serverRequest.get());
    }
  }

  /// The broker reduce drops the column of the parent aggregation that `EXPR_MIN` and `EXPR_MAX` are rewritten into,
  /// and then applies no alias, so every header of the query would come back in physical column names
  @Test
  public void testExprMinMaxRejectedOnTableResolvingQueryNames()
      throws Exception {
    QueryRewriterFactory.init(String.join(",", QueryRewriterFactory.DEFAULT_QUERY_REWRITERS_CLASS_NAMES) + ","
        + ExprMinMaxRewriter.class.getName());
    ResultRewriterFactory.init(ParentAggregationResultRewriter.class.getName());
    try {
      AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
      BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest, null);
      for (String function : List.of("EXPR_MIN", "EXPR_MAX")) {
        BrokerResponseNative response =
            handleRequest(handler, "SELECT " + function + "(col1, amount), SUM(amount) FROM swapped", null);
        assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
            function + " is not supported on table: swapped with column name mode: ALIASES_OVERRIDE");
        assertNull(serverRequest.get());
      }
      // Still allowed in the default mode
      handler = createQueryNameHandler(serverRequest, null, null, false);
      BrokerResponseNative response = handleRequest(handler, "SELECT EXPR_MIN(col1, col3) FROM swapped", null);
      assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    } finally {
      QueryRewriterFactory.init(null);
      ResultRewriterFactory.init(null);
    }
  }

  /// A mode this broker does not know would resolve as the default mode, which reads the other column when aliases
  /// swap two names
  @Test
  public void testUnrecognizedColumnNameModeRejected()
      throws Exception {
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        createQueryNameHandler(serverRequest, null, "SOME_FUTURE_MODE", false);
    BrokerResponseNative response = handleRequest(handler, "SELECT col1 FROM swapped", null);
    assertSingleException(response, QueryErrorCode.QUERY_VALIDATION,
        "Unrecognized column name mode: SOME_FUTURE_MODE of table: swapped, which needs a newer broker");
    assertNull(serverRequest.get());
  }

  @Test
  public void testMaterializedViewRewriteSkippedOnTableResolvingQueryNames()
      throws Exception {
    // The engine would rewrite the query to the MV if it were asked
    MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
    when(materializedViewEngine.tryRewrite(any(PinotQuery.class), anyString())).thenReturn(
        new MaterializedViewRewritePlan("mv_swapped_OFFLINE", MatchType.EXACT, ExecutionMode.FULL_REWRITE,
            CalciteSqlParser.compileToPinotQuery("SELECT col1, SUM(col3) FROM mv_swapped_OFFLINE GROUP BY col1"),
            1.0));
    AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
    BaseSingleStageBrokerRequestHandler handler =
        createQueryNameHandler(serverRequest, new DefaultMaterializedViewHandler(materializedViewEngine));

    BrokerResponseNative response =
        handleRequest(handler, "SELECT col2, SUM(amount) FROM swapped GROUP BY col2", null);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    verify(materializedViewEngine, never()).tryRewrite(any(PinotQuery.class), anyString());
    assertEquals(serverRequest.get().getPinotQuery().getDataSource().getTableName(), "swapped_OFFLINE");
    assertNull(response.getMaterializedViewQueried());
  }

  /// A schema that has aliases but no `columnNameMode` is in the default mode: the broker ignores the aliases and
  /// fixes column names exactly as before the mode existed, with either case setting.
  @Test
  public void testDefaultModeIgnoresAliases()
      throws Exception {
    for (boolean ignoreCase : new boolean[]{false, true}) {
      String sql = "SELECT col1 AS col2, col3, ts FROM swapped WHERE col2 > 1 ORDER BY col2, ts";
      String spelledSql = ignoreCase ? sql.toUpperCase().replace("SWAPPED", "swapped") : sql;
      AtomicReference<BrokerRequest> serverRequest = new AtomicReference<>();
      MaterializedViewQueryRewriteEngine materializedViewEngine = mock(MaterializedViewQueryRewriteEngine.class);
      BaseSingleStageBrokerRequestHandler handler = createQueryNameHandler(serverRequest,
          new DefaultMaterializedViewHandler(materializedViewEngine), null, ignoreCase);

      BrokerResponseNative response = handleRequest(handler, spelledSql, null);
      assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
      // Same as the legacy column name fix, with no alias added for headers
      PinotQuery expected = CalciteSqlParser.compileToPinotQuery(spelledSql);
      BaseSingleStageBrokerRequestHandler.updateColumnNames("swapped", expected, ignoreCase,
          Map.of("col1", "col1", "col2", "col2", "col3", "col3", "ts", "ts"));
      PinotQuery serverQuery = serverRequest.get().getPinotQuery();
      assertEquals(serverQuery.getSelectList(), expected.getSelectList());
      assertEquals(serverQuery.getFilterExpression(), expected.getFilterExpression());
      assertEquals(serverQuery.getGroupByList(), expected.getGroupByList());
      assertEquals(serverQuery.getOrderByList(), expected.getOrderByList());
      // The materialized view rewrite is still tried
      verify(materializedViewEngine).tryRewrite(any(PinotQuery.class), anyString());

      // An alias is not a column name
      serverRequest.set(null);
      assertSingleException(handleRequest(handler, "SELECT amount FROM swapped", null), QueryErrorCode.UNKNOWN_COLUMN,
          "Unknown columnName 'amount' found in the query");
      assertNull(serverRequest.get());
    }
  }

  /// Creates a handler for the OFFLINE table `swapped`, in column name mode `ALIASES_OVERRIDE`, whose columns `col1`
  /// and `col2` are queried by each other's names, `col3` is queried as `amount`, and `ts`, without aliases, as `ts`.
  /// The dimension table `dim`, also in `ALIASES_OVERRIDE`, has the primary key `id` and the columns `a` and `b`,
  /// queried by each other's names.
  private static BaseSingleStageBrokerRequestHandler createQueryNameHandler(
      AtomicReference<BrokerRequest> serverRequest, @Nullable MaterializedViewHandler materializedViewHandler)
      throws IOException {
    return createQueryNameHandler(serverRequest, materializedViewHandler, "ALIASES_OVERRIDE", false);
  }

  /// Same as above with the given column name mode, or none, and case setting
  private static BaseSingleStageBrokerRequestHandler createQueryNameHandler(
      AtomicReference<BrokerRequest> serverRequest, @Nullable MaterializedViewHandler materializedViewHandler,
      @Nullable String columnNameMode, boolean ignoreCase)
      throws IOException {
    Schema schema = Schema.fromString("{\"schemaName\":\"swapped\","
        + (columnNameMode != null ? "\"columnNameMode\":\"" + columnNameMode + "\"," : "")
        + "\"dimensionFieldSpecs\":[{\"name\":\"col1\",\"dataType\":\"INT\",\"aliases\":[\"col2\"]},"
        + "{\"name\":\"col2\",\"dataType\":\"INT\",\"aliases\":[\"col1\"]}],"
        + "\"metricFieldSpecs\":[{\"name\":\"col3\",\"dataType\":\"DOUBLE\",\"aliases\":[\"amount\"]}],"
        + "\"dateTimeFieldSpecs\":[{\"name\":\"ts\",\"dataType\":\"LONG\",\"format\":\"1:MILLISECONDS:EPOCH\","
        + "\"granularity\":\"1:MILLISECONDS\"}]}");
    ColumnNameResolver resolver = ColumnNameResolver.create(schema, ignoreCase);
    TableCache tableCache = mock(TableCache.class);
    when(tableCache.isIgnoreCase()).thenReturn(ignoreCase);
    when(tableCache.getActualTableName("swapped")).thenReturn("swapped");
    when(tableCache.getSchema("swapped")).thenReturn(schema);
    when(tableCache.getColumnNameResolver("swapped")).thenReturn(resolver);
    when(tableCache.getColumnNameMap("swapped")).thenReturn(resolver.getColumnNameMap());
    Schema dimensionSchema = Schema.fromString("{\"schemaName\":\"dim\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"primaryKeyColumns\":[\"id\"],\"dimensionFieldSpecs\":[{\"name\":\"id\",\"dataType\":\"INT\"},"
        + "{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"b\"]},"
        + "{\"name\":\"b\",\"dataType\":\"INT\",\"aliases\":[\"a\"]}]}");
    when(tableCache.getColumnNameResolver("dim")).thenReturn(ColumnNameResolver.create(dimensionSchema, ignoreCase));
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getTenantConfig()).thenReturn(new TenantConfig("t_BROKER", "t_SERVER", null));
    when(tableCache.getTableConfig("swapped_OFFLINE")).thenReturn(tableConfig);

    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.routingExists("swapped_OFFLINE")).thenReturn(true);
    when(routingManager.getQueryTimeoutMs(anyString())).thenReturn(10000L);
    RoutingTable routingTable = mock(RoutingTable.class);
    when(routingTable.getServerInstanceToSegmentsMap()).thenReturn(Map.of(
        new ServerInstance(new InstanceConfig("server01_9000")), new SegmentsToQuery(List.of("seg01"), List.of())));
    when(routingManager.getRoutingTable(any(), anyLong())).thenReturn(routingTable);

    QueryQuotaManager quotaManager = mock(QueryQuotaManager.class);
    when(quotaManager.acquire(anyString())).thenReturn(true);
    when(quotaManager.acquireDatabase(anyString())).thenReturn(true);
    when(quotaManager.acquireApplication(anyString())).thenReturn(true);

    BrokerMetrics.register(mock(BrokerMetrics.class));
    PinotConfiguration config = new PinotConfiguration();
    BrokerQueryEventListenerFactory.init(config);
    return new BaseSingleStageBrokerRequestHandler(config, "broker1", new BrokerRequestIdGenerator(), routingManager,
        new AllowAllAccessControlFactory(), quotaManager, tableCache, ThreadAccountantUtils.getNoOpAccountant(), null,
        materializedViewHandler) {
      @Override
      public void start() {
      }

      @Override
      public void shutDown() {
      }

      @Override
      protected BrokerResponseNative processBrokerRequest(long requestId, BrokerRequest originalBrokerRequest,
          BrokerRequest serverBrokerRequest, TableRouteInfo route, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        serverRequest.set(serverBrokerRequest);
        return BrokerResponseNative.empty();
      }

      @Override
      protected BrokerResponseNative processMaterializedViewSplitBrokerRequest(long requestId,
          long materializedViewRequestId, BrokerRequest originalBrokerRequest, TableRouteInfo baseRoute,
          TableRouteInfo materializedViewRoute, long timeoutMs, ServerStats serverStats,
          RequestContext requestContext) {
        throw new UnsupportedOperationException("Not reached for a table resolving query names");
      }
    };
  }
}
