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
package org.apache.pinot.server.warmup;

import com.google.common.util.concurrent.Futures;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpHandlers;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Deadline;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.auth.UrlAuthProvider;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.query.scheduler.QueryScheduler;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.spi.memory.PinotByteBuffer;
import org.apache.pinot.spi.config.table.PageCacheWarmupConfig;
import org.apache.pinot.spi.config.table.QuotaConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.mockito.Mockito.*;

/// Unit-tests the public entry points of {@link PageCacheWarmupServerQueryExecutor}
/// without executing real queries.  Heavy behaviour is stubbed by spying the
/// {@code warmupTable(..)} private method.
public class PageCacheWarmupServerQueryExecutorTest {

  private InstanceDataManager _instanceMgr;
  private TableDataManager _tableMgr;
  private QueryScheduler _queryScheduler;
  private PageCacheWarmupServerQueryExecutor _warmupServerQueryExecutor;

  private MockedStatic<ServerMetrics> _metricsStatic;

  @BeforeMethod
  public void setUp() {
    _instanceMgr = mock(InstanceDataManager.class);
    _tableMgr = mock(TableDataManager.class);
    _queryScheduler = mock(QueryScheduler.class);

    PinotConfiguration cfg = new PinotConfiguration();
    cfg.setProperty("pinot.server.max.pagecache.warmup.duration.ms", 60_000L);
    cfg.setProperty("pinot.server.max.pagecache.refresh.warmup.qps.rate", 1.0);

    // Stub the static accessor so metrics don’t NPE in unit scope
    _metricsStatic = mockStatic(ServerMetrics.class);
    _metricsStatic.when(ServerMetrics::get).thenReturn(mock(ServerMetrics.class));

    _warmupServerQueryExecutor = Mockito.spy(new PageCacheWarmupServerQueryExecutor(
        _instanceMgr, _queryScheduler, cfg, mock(HelixManager.class)));
  }

  @AfterMethod
  public void tearDown() {
    _metricsStatic.close();
  }

  /// Table enables warm‑up; verify computed per‑replica QPS for both restart and refresh.
  @Test
  public void testWarmupEnabling() throws Exception {
    String table = "testTable";

    Set<String> tables = new HashSet<>(Collections.singletonList(table));
    when(_instanceMgr.getAllTables()).thenReturn(tables);
    when(_instanceMgr.getTableDataManager(table)).thenReturn(_tableMgr);

    // --- build fake table config ---
    TableConfig cfg = mock(TableConfig.class);
    QuotaConfig quota = mock(QuotaConfig.class);
    when(quota.getMaxQPS()).thenReturn(500.0);      // cluster-wide QPS
    when(cfg.getQuotaConfig()).thenReturn(quota);
    when(cfg.getReplication()).thenReturn(5);       // 5 replicas → 100 QPS per replica

    // Restart and refresh enabled, no explicit qps limit (falls back to per-replica QPS)
    PageCacheWarmupConfig.Spec restartSpec = new PageCacheWarmupConfig.Spec(true, null, null, null);
    PageCacheWarmupConfig.Spec refreshSpec = new PageCacheWarmupConfig.Spec(true, null, null, null);
    PageCacheWarmupConfig warm = mock(PageCacheWarmupConfig.class);
    when(warm.getOnRestart()).thenReturn(restartSpec);
    when(warm.getOnRefresh()).thenReturn(refreshSpec);
    when(cfg.getPageCacheWarmupConfig()).thenReturn(warm);

    when(_tableMgr.getCachedTableConfigAndSchema()).thenReturn(Pair.of(cfg, null));

    // --- spy the heavy private method ---
    ArgumentCaptor<Double> qps = ArgumentCaptor.forClass(Double.class);
    doNothing().when(_warmupServerQueryExecutor)
        .warmupTable(eq(table), any(Deadline.class), isNull(), isNull(), qps.capture());

    _warmupServerQueryExecutor.startWarmupOnRestart();

    // --- verify refresh path uses the same per‑replica QPS (rateLimit=1.0) ---
    _warmupServerQueryExecutor.startWarmupOnRefresh(table, null, null);

    java.util.List<Double> captured = qps.getAllValues();
    // index 0: restart, index 1: refresh
    assertThat(captured).hasSize(2);
    assertThat(captured.get(0)).as("Restart QPS should be maxQPS / replication")
        .isCloseTo(100.0, within(0.0001));
    assertThat(captured.get(1)).as("Refresh QPS should be (maxQPS / replication) * rateLimit (1.0)")
        .isCloseTo(100.0, within(0.0001));
  }

  @Test
  public void testRestartFetchesQueriesWithServerAuth()
      throws Exception {
    String table = "analytics.events_OFFLINE";
    String token = UUID.randomUUID().toString();
    long instanceTimeoutMs = 10_000L;
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty("pinot.server.max.pagecache.warmup.duration.ms", instanceTimeoutMs);
    config.setProperty("pinot.server.instance.auth.token", token);
    configureRestartTable(table, 60);
    QueryScheduler scheduler = mock(QueryScheduler.class);
    when(scheduler.submitResponse(any())).thenReturn(Futures.immediateFuture(PinotByteBuffer.wrap(new byte[0])));

    HttpServer controller = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    try {
      controller.createContext("/pagecache/queries/analytics.events", exchange -> {
        try (exchange) {
          if (!("Basic " + token).equals(exchange.getRequestHeaders().getFirst(HttpHeaders.AUTHORIZATION))) {
            exchange.sendResponseHeaders(401, -1);
            return;
          }
          byte[] queries = "[\"SELECT COUNT(*) FROM analytics.events_OFFLINE\"]".getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(200, queries.length);
          exchange.getResponseBody().write(queries);
        }
      });
      controller.start();
      new PageCacheWarmupServerQueryExecutor(_instanceMgr, scheduler, config, mockController(controller))
          .startWarmupOnRestart();
      ArgumentCaptor<ServerQueryRequest> request = ArgumentCaptor.forClass(ServerQueryRequest.class);
      verify(scheduler).submitResponse(request.capture());
      assertThat(request.getValue().getTableNameWithType()).isEqualTo(table);
      QueryExecutionContext context = request.getValue().toExecutionContext("server");
      assertThat(context.getActiveDeadlineMs() - context.getStartTimeMs()).isLessThan(instanceTimeoutMs);
    } finally {
      controller.stop(0);
    }
  }

  @DataProvider
  public Object[][] restartTimeouts() {
    // Either the instance budget (ms) or the table budget (seconds) can expire first.
    return new Object[][]{{1000, 60}, {60_000, 1}};
  }

  @Test(dataProvider = "restartTimeouts")
  public void testRestartBoundsProviderLookup(int instanceTimeoutMs, int tableTimeoutSeconds)
      throws Exception {
    String table = "analytics.events_OFFLINE";
    configureRestartTable(table, tableTimeoutSeconds);
    HttpServer controller = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    CountDownLatch requested = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      controller.createContext("/pagecache/queries/", HttpHandlers.of(200, new Headers(), "[]"));
      controller.createContext("/token", exchange -> {
        try (exchange) {
          requested.countDown();
          release.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      controller.start();
      // Initialize controller discovery and the HTTP client before starting the short warmup deadline.
      HelixManager manager = mockController(controller);
      URI controllerUri = URI.create(HelixHelper.getControllerUrl(manager));
      assertThat(PageCacheWarmupQueryUtils.getWarmupQueries(table, controllerUri)).isEmpty();

      PinotConfiguration config = new PinotConfiguration();
      config.setProperty("pinot.server.max.pagecache.warmup.duration.ms", instanceTimeoutMs);
      config.setProperty("pinot.server.instance.auth.provider.class", UrlAuthProvider.class.getName());
      config.setProperty("pinot.server.instance.auth.url", "http://127.0.0.1:" + controller.getAddress().getPort()
          + "/token");
      PageCacheWarmupServerQueryExecutor executor =
          new PageCacheWarmupServerQueryExecutor(_instanceMgr, _queryScheduler, config, manager);
      FutureTask<Void> restart = new FutureTask<>(executor::startWarmupOnRestart, null);
      Thread.startVirtualThread(restart);
      assertThat(requested.await(5, TimeUnit.SECONDS)).isTrue();
      restart.get(5, TimeUnit.SECONDS);
      verifyNoInteractions(_queryScheduler);
      verify(ServerMetrics.get()).addMeteredGlobalValue(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS, 1L);
    } finally {
      release.countDown();
      controller.stop(0);
    }
  }

  private void configureRestartTable(String table, int tableTimeoutSeconds) {
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getPageCacheWarmupConfig()).thenReturn(
        new PageCacheWarmupConfig(new PageCacheWarmupConfig.Spec(true, tableTimeoutSeconds, 1, null), null));
    when(_instanceMgr.getAllTables()).thenReturn(Set.of(table));
    when(_instanceMgr.getTableDataManager(table)).thenReturn(_tableMgr);
    when(_tableMgr.getCachedTableConfigAndSchema()).thenReturn(Pair.of(tableConfig, null));
    SegmentDataManager segment = mock(SegmentDataManager.class, RETURNS_DEEP_STUBS);
    when(segment.getSegment().getSegmentName()).thenReturn("segA");
    when(_tableMgr.acquireAllSegments()).thenReturn(List.of(segment));
  }

  private static HelixManager mockController(HttpServer controller) {
    HelixManager manager = mock(HelixManager.class);
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    when(accessor.keyBuilder()).thenReturn(new PropertyKey.Builder("testCluster"));
    InstanceConfig instance = new InstanceConfig("Controller_test");
    instance.setHostName("127.0.0.1");
    instance.setPort(Integer.toString(controller.getAddress().getPort()));
    when(accessor.getChildNames(any(PropertyKey.class))).thenReturn(List.of(instance.getInstanceName()));
    when(accessor.getProperty(any(PropertyKey.class))).thenReturn(instance);
    return manager;
  }

  /// warmupTable() completes within the configured timeout.
  @Test
  public void testRateLimiterCompletesWithinTimeout() throws Exception {
    String table = "testTable_OFFLINE";

    // Mock QueryScheduler to return an already‑completed future
    when(_queryScheduler.submitResponse(any())).thenAnswer(inv ->
        Futures.immediateFuture(PinotByteBuffer.wrap(new byte[0])));

    PageCacheWarmupConfig.Spec warmSpec = new PageCacheWarmupConfig.Spec(true, 2, null, null);

    // Wire the table manager and a single segment so warmupTable() finds data
    when(_instanceMgr.getTableDataManager(table)).thenReturn(_tableMgr);

    SegmentDataManager segMgr = mock(SegmentDataManager.class, RETURNS_DEEP_STUBS);
    when(segMgr.getSegment().getSegmentMetadata().getName()).thenReturn("segA");
    when(segMgr.getSegment().getSegmentName()).thenReturn("segA");

    when(_tableMgr.acquireAllSegments()).thenReturn(java.util.Arrays.asList(segMgr));
    doNothing().when(_tableMgr).releaseSegment(any());

    // Build a short query list
    List<String> queries = List.of(
        "SET timeoutMs=60000; SELECT * FROM testTable_OFFLINE LIMIT 1",
        "SET timeoutMs=100; SELECT COUNT(*) FROM testTable_OFFLINE"
    );

    // Keep one-time SQL parser and compiler initialization outside the table-level warmup budget.
    for (String query : queries) {
      QueryContextConverterUtils.getQueryContext(CalciteSqlCompiler.compileToBrokerRequest(query).getPinotQuery());
    }

    double warmupQps = 20.0;  // plenty of headroom (2 queries << 20 QPS)

    // --- Invoke the method directly ---
    _warmupServerQueryExecutor.warmupTable(table, warmSpec, queries, null, warmupQps);

    // Cap the longer query timeout at the table budget and retain the shorter timeout.
    ArgumentCaptor<ServerQueryRequest> requests = ArgumentCaptor.forClass(ServerQueryRequest.class);
    verify(_queryScheduler, times(queries.size())).submitResponse(requests.capture());
    QueryExecutionContext first = requests.getAllValues().get(0).toExecutionContext("server");
    QueryExecutionContext second = requests.getAllValues().get(1).toExecutionContext("server");
    assertThat(first.getActiveDeadlineMs() - first.getStartTimeMs()).isLessThan(2000L);
    assertThat(second.getActiveDeadlineMs() - second.getStartTimeMs()).isEqualTo(100L);

    // No error metric should be recorded
    verify(ServerMetrics.get(), never())
        .addMeteredGlobalValue(eq(ServerMeter.PAGE_CACHE_WARMUP_SERVER_ERRORS), anyLong());
  }
}
