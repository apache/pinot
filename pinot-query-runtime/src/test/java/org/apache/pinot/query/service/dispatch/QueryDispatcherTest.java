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
package org.apache.pinot.query.service.dispatch;

import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.proto.Worker;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.core.transport.server.routing.stats.ServerRoutingStatsManager;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.QueryTestSet;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.runtime.QueryRunner;
import org.apache.pinot.query.service.dispatch.streaming.StreamingQuerySession;
import org.apache.pinot.query.service.dispatch.streaming.StreamingQuerySession.OpChainFailure;
import org.apache.pinot.query.service.server.QueryServer;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.metrics.PinotMetricUtils;
import org.apache.pinot.spi.metrics.PinotMetricsRegistry;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.util.TestUtils;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class QueryDispatcherTest extends QueryTestSet {
  private static final AtomicLong REQUEST_ID_GEN = new AtomicLong();
  private static final int QUERY_SERVER_COUNT = 2;

  private final Map<Integer, QueryServer> _queryServerMap = new HashMap<>();
  private final List<QueryRunner> _queryRunners = new ArrayList<>();

  private QueryEnvironment _queryEnvironment;
  private QueryDispatcher _queryDispatcher;

  @BeforeClass
  public void setUp()
      throws Exception {
    for (int i = 0; i < QUERY_SERVER_COUNT; i++) {
      int availablePort = QueryTestUtils.getAvailablePort();
      QueryRunner queryRunner = Mockito.mock(QueryRunner.class);
      _queryRunners.add(queryRunner);
      QueryServer queryServer = Mockito.spy(new QueryServer(availablePort, queryRunner));
      queryServer.start();
      _queryServerMap.put(availablePort, queryServer);
    }
    List<Integer> portList = new ArrayList<>(_queryServerMap.keySet());

    // reducer port doesn't matter, we are testing the worker instance not GRPC.
    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(1, portList.get(0), portList.get(1),
        QueryEnvironmentTestBase.TABLE_SCHEMAS, QueryEnvironmentTestBase.SERVER1_SEGMENTS,
        QueryEnvironmentTestBase.SERVER2_SEGMENTS, null);
    _queryDispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, true,
            Duration.ofSeconds(1));
  }

  @Test
  public void testMandatoryStatsUseRemainingQueryBudget() {
    assertEquals(QueryDispatcher.statsWaitMs(1000, 0, true), 1000L);
    assertEquals(QueryDispatcher.statsWaitMs(1000, 0, false), 0L);
    assertEquals(QueryDispatcher.statsWaitMs(10, 50, false), 10L);
    assertEquals(QueryDispatcher.statsWaitMs(-1, 50, true), 0L);
  }


  /// The proto segment list encoding ships disabled and is turned on by an operator through cluster config, which has
  /// to reach the broker without a restart, and off again the same way.
  @Test
  public void testProtoSegmentListFollowsClusterConfig() {
    String key = CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST;
    QueryDispatcher dispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, false,
            Duration.ofSeconds(1));
    try {
      Assert.assertFalse(dispatcher.isEnableProtoSegmentList(), "The encoding must ship disabled");

      dispatcher.onChange(Set.of(key), Map.of(key, "true"));
      Assert.assertTrue(dispatcher.isEnableProtoSegmentList(), "Cluster config must turn the encoding on");

      dispatcher.onChange(Set.of(key), Map.of(key, "false"));
      Assert.assertFalse(dispatcher.isEnableProtoSegmentList(), "Cluster config must turn the encoding off again");

      // A change that does not touch the key leaves it alone.
      dispatcher.onChange(Set.of(key), Map.of(key, "TRUE"));
      dispatcher.onChange(Set.of("some.other.key"), Map.of("some.other.key", "x"));
      Assert.assertTrue(dispatcher.isEnableProtoSegmentList());

      // Anything that is not a boolean reads as disabled, the safe direction.
      dispatcher.onChange(Set.of(key), Map.of(key, "SAFE"));
      Assert.assertFalse(dispatcher.isEnableProtoSegmentList());
    } finally {
      dispatcher.shutdown();
    }
  }

  /// Clearing the cluster-config key disables the encoding, whatever the static broker config said: the fallback is
  /// always the legacy encoding that every server understands.
  @Test
  public void testClearingClusterConfigDisablesTheEncoding() {
    String key = CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST;
    QueryDispatcher dispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, false,
            Duration.ofSeconds(1), 0, 0, false, false, CommonConstants.Broker.DEFAULT_STREAM_STATS_DRAIN_MS, true);
    try {
      Assert.assertTrue(dispatcher.isEnableProtoSegmentList(), "The static broker config seeds the value");

      dispatcher.onChange(Set.of(key), Map.of());
      Assert.assertFalse(dispatcher.isEnableProtoSegmentList(),
          "Clearing the key must fall back to the legacy encoding");
    } finally {
      dispatcher.shutdown();
    }
  }

  /// When a server becomes routable, the dispatch channel to it resolves the hostname again, and the channel to an
  /// address it left is shut down.
  @Test
  public void testServerEnabledRefreshesAndRetiresChannels() {
    QueryDispatcher dispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, false,
            Duration.ofSeconds(1));
    try {
      // Nothing listens there
      int port = QueryTestUtils.getAvailablePort();
      QueryServerInstance server = new QueryServerInstance("Server_localhost_8098", "localhost", port, 8101);
      DispatchClient client = dispatcher.getOrCreateDispatchClient(server);
      ManagedChannel channel = client.getChannel();
      // Connecting fails, but takes the channel out of IDLE
      channel.getState(true);
      dispatcher.onServerEnabled(serverInstance("Server_localhost_8098", port));
      Assert.assertSame(dispatcher.getOrCreateDispatchClient(server), client);
      TestUtils.waitForCondition(aVoid -> channel.getState(false) == ConnectivityState.IDLE, 10_000L,
          "The channel did not go back to IDLE");
      Assert.assertFalse(channel.isShutdown());

      // The server restarted on another port
      dispatcher.onServerEnabled(serverInstance("Server_localhost_8098", port + 1));
      Assert.assertTrue(channel.isShutdown());
      Assert.assertNotSame(dispatcher.getOrCreateDispatchClient(server), client);
    } finally {
      dispatcher.shutdown();
    }
  }

  /// The dispatch channel to an address stays when the server that had the address moves away, if another server has
  /// taken the address over.
  @Test
  public void testServerEnabledKeepsChannelToAddressTakenOver() {
    QueryDispatcher dispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, false,
            Duration.ofSeconds(1));
    try {
      int port = QueryTestUtils.getAvailablePort();
      dispatcher.onServerEnabled(serverInstance("Server_localhost_8098", port));
      DispatchClient client = dispatcher.getOrCreateDispatchClient(
          new QueryServerInstance("Server_localhost_8098", "localhost", port, 8101));

      // Another server takes over the address, then the server that had it comes back on another port
      dispatcher.onServerEnabled(serverInstance("Server_localhost_8099", port));
      dispatcher.onServerEnabled(serverInstance("Server_localhost_8098", port + 1));

      Assert.assertFalse(client.getChannel().isShutdown());
      Assert.assertSame(dispatcher.getOrCreateDispatchClient(
          new QueryServerInstance("Server_localhost_8099", "localhost", port, 8101)), client);
    } finally {
      dispatcher.shutdown();
    }
  }

  /// Each refresh drops the connection that the previous one opened, so a channel is refreshed at most once a second.
  @Test
  public void testDispatchChannelRefreshIsDebounced() {
    DispatchClient client = new DispatchClient("localhost", QueryTestUtils.getAvailablePort(), null);
    try {
      Assert.assertTrue(client.refreshChannel());
      Assert.assertFalse(client.refreshChannel());
      TestUtils.waitForCondition(aVoid -> client.refreshChannel(), 10_000L, "The channel was not refreshed again");
    } finally {
      client.getChannel().shutdownNow();
    }
  }

  /// The failure detector checks an instance that the routing manager does not know, for example a server of a remote
  /// cluster, at the address where a query was last dispatched to it.
  @Test
  public void testCheckConnectivityToInstanceAtLastDispatchAddress() {
    QueryDispatcher dispatcher =
        new QueryDispatcher(Mockito.mock(MailboxService.class), Mockito.mock(FailureDetector.class), null, false,
            Duration.ofSeconds(1));
    String instanceId = "Server_remote_8098";
    // Nothing listens there until the server starts
    int port = QueryTestUtils.getAvailablePort();
    QueryServerInstance instance = new QueryServerInstance(instanceId, "localhost", port, 8101);
    QueryServer queryServer = new QueryServer(port, Mockito.mock(QueryRunner.class));
    try {
      Assert.assertEquals(dispatcher.checkConnectivityToInstance(instanceId), FailureDetector.ServerState.UNKNOWN);

      // What a dispatch does
      dispatcher.recordDispatchAddress(instance);
      ManagedChannel channel = dispatcher.getOrCreateDispatchClient(instance).getChannel();
      Assert.assertEquals(dispatcher.checkConnectivityToInstance(instanceId), FailureDetector.ServerState.UNHEALTHY);
      TestUtils.waitForCondition(aVoid -> channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE, 10_000L,
          "Connecting did not fail");
      Assert.assertEquals(dispatcher.checkConnectivityToInstance(instanceId), FailureDetector.ServerState.UNHEALTHY);

      queryServer.start();
      TestUtils.waitForCondition(
          aVoid -> dispatcher.checkConnectivityToInstance(instanceId) == FailureDetector.ServerState.HEALTHY, 10_000L,
          "The instance did not become healthy after its server started");

      // A request other than a dispatch, for example a cancel, does not change the address to check
      QueryServerInstance movedInstance =
          new QueryServerInstance(instanceId, "localhost", QueryTestUtils.getAvailablePort(), 8101);
      dispatcher.getOrCreateDispatchClient(movedInstance);
      Assert.assertEquals(dispatcher.checkConnectivityToInstance(instanceId), FailureDetector.ServerState.HEALTHY);

      // A dispatch does: the instance moved to another port, where nothing listens
      dispatcher.recordDispatchAddress(movedInstance);
      Assert.assertEquals(dispatcher.checkConnectivityToInstance(instanceId), FailureDetector.ServerState.UNHEALTHY);
    } finally {
      dispatcher.shutdown();
      queryServer.shutdown();
    }
  }

  /// Each dispatch records the address of the instances it reaches, for the failure detector.
  @Test
  public void testDispatchRecordsInstanceAddress()
      throws Exception {
    Set<QueryServerInstance> servers = new HashSet<>();
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery("SELECT * FROM a");
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 10_000L, servers, Map.of());
    }
    Assert.assertFalse(servers.isEmpty());
    for (QueryServerInstance server : servers) {
      Assert.assertEquals(_queryDispatcher.checkConnectivityToInstance(server.getInstanceId()),
          FailureDetector.ServerState.HEALTHY);
    }
  }

  private static ServerInstance serverInstance(String instanceId, int queryServerPort) {
    InstanceConfig instanceConfig = new InstanceConfig(instanceId);
    instanceConfig.setHostName("localhost");
    instanceConfig.setPort(instanceId.substring(instanceId.lastIndexOf('_') + 1));
    instanceConfig.getRecord()
        .setIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_SERVICE_PORT_KEY, queryServerPort);
    instanceConfig.getRecord()
        .setIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY, 8101);
    return new ServerInstance(instanceConfig);
  }

  @AfterClass
  public void tearDown() {
    _queryDispatcher.shutdown();
    for (QueryServer worker : _queryServerMap.values()) {
      worker.shutdown();
    }
  }

  @Test(dataProvider = "testSql")
  public void testQueryDispatcherCanSendCorrectPayload(String sql)
      throws Exception {
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 10_000L, new HashSet<>(),
          Map.of());
    }
  }

  @Test
  public void testQueryDispatcherThrowsWhenQueryServerThrows() {
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    QueryServer failingQueryServer = _queryServerMap.values().iterator().next();
    Mockito.doThrow(new RuntimeException("foo")).when(failingQueryServer).submit(Mockito.any(), Mockito.any());
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 10_000L, new HashSet<>(),
          Map.of());
      Assert.fail("Method call above should have failed");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains("Error dispatching query"));
    }
    Mockito.reset(failingQueryServer);
  }

  @DataProvider
  public Object[][] explainErrors() {
    // The response to an error without a code is also what a server that does not send codes returns
    return new Object[][]{
        {QueryErrorCode.QUERY_VALIDATION.asException("foo"), QueryErrorCode.QUERY_VALIDATION},
        {new RuntimeException("foo"), null}
    };
  }

  @Test(dataProvider = "explainErrors")
  public void testExplainKeepsServerErrorCode(RuntimeException serverError, @Nullable QueryErrorCode expected) {
    for (QueryRunner queryRunner : _queryRunners) {
      Mockito.when(queryRunner.explainQuery(Mockito.any(), Mockito.any(), Mockito.any())).thenThrow(serverError);
    }
    DispatchablePlanFragment fragment =
        _queryEnvironment.planQuery("SELECT * FROM a").getQueryStagesWithoutRoot().iterator().next();
    RequestContext context = new DefaultRequestContext();
    context.setRequestId(REQUEST_ID_GEN.getAndIncrement());
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      RuntimeException e = expectThrows(RuntimeException.class,
          () -> _queryDispatcher.explain(context, fragment, 10_000L, Map.of()));
      assertTrue(e.getMessage().contains("foo"), e.getMessage());
      assertEquals(QueryErrorCode.fromThrowable(e, null), expected);
    } finally {
      _queryRunners.forEach(Mockito::reset);
    }
  }

  @Test
  public void testQueryDispatcherCancelWhenQueryServerCallsOnError()
      throws Exception {
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    QueryServer failingQueryServer = _queryServerMap.values().iterator().next();
    Mockito.doAnswer(invocationOnMock -> {
      StreamObserver<Worker.QueryResponse> observer = invocationOnMock.getArgument(1);
      observer.onError(new RuntimeException("foo"));
      return Set.of();
    }).when(failingQueryServer).submit(Mockito.any(), Mockito.any());
    long requestId = REQUEST_ID_GEN.getAndIncrement();
    RequestContext context = new DefaultRequestContext();
    context.setRequestId(requestId);
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submitAndReduce(context, dispatchableSubPlan, 10_000L, Map.of());
      Assert.fail("Method call above should have failed");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains("Error dispatching query"));
    }
    // wait just a little, until the cancel is being called.
    Thread.sleep(50);
    for (QueryServer queryServer : _queryServerMap.values()) {
      Mockito.verify(queryServer, Mockito.times(1))
          .cancel(Mockito.argThat(a -> a.getRequestId() == requestId), Mockito.any());
    }
    Mockito.reset(failingQueryServer);
  }

  @Test
  public void testQueryDispatcherCancelWhenQueryReducerReturnsError()
      throws Exception {
    String sql = "SELECT * FROM a";
    long requestId = REQUEST_ID_GEN.getAndIncrement();
    RequestContext context = new DefaultRequestContext();
    context.setRequestId(requestId);
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      // will throw b/c mailboxService is mocked
      QueryDispatcher.QueryResult queryResult =
          _queryDispatcher.submitAndReduce(context, dispatchableSubPlan, 10_000L, Map.of());
      if (queryResult.getProcessingException() == null) {
        Assert.fail("Method call above should have failed");
      }
    } catch (NullPointerException e) {
      // Expected
    }
    // wait just a little, until the cancel is being called.
    Thread.sleep(50);
    for (QueryServer queryServer : _queryServerMap.values()) {
      Mockito.verify(queryServer, Mockito.times(1))
          .cancel(Mockito.argThat(a -> a.getRequestId() == requestId), Mockito.any());
    }
  }

  @Test
  public void testQueryDispatcherThrowsWhenQueryServerCallsOnError() {
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    QueryServer failingQueryServer = _queryServerMap.values().iterator().next();
    Mockito.doAnswer(invocationOnMock -> {
      StreamObserver<Worker.QueryResponse> observer = invocationOnMock.getArgument(1);
      observer.onError(new RuntimeException("foo"));
      return null;
    }).when(failingQueryServer).submit(Mockito.any(), Mockito.any());
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 10_000L, new HashSet<>(),
          Map.of());
      Assert.fail("Method call above should have failed");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains("Error dispatching query"));
    }
    Mockito.reset(failingQueryServer);
  }

  @Test
  public void testQueryDispatcherThrowsWhenQueryServerTimesOut() {
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    QueryServer failingQueryServer = _queryServerMap.values().iterator().next();
    CountDownLatch neverClosingLatch = new CountDownLatch(1);
    Mockito.doAnswer(invocationOnMock -> {
      neverClosingLatch.await();
      StreamObserver<Worker.QueryResponse> observer = invocationOnMock.getArgument(1);
      observer.onCompleted();
      return null;
    }).when(failingQueryServer).submit(Mockito.any(), Mockito.any());
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 200L, new HashSet<>(), Map.of());
      Assert.fail("Method call above should have failed");
    } catch (Exception e) {
      String message = e.getMessage();
      Assert.assertTrue(
          message.contains("Timed out waiting for response") || message.contains("Error dispatching query"));
    }
    neverClosingLatch.countDown();
    Mockito.reset(failingQueryServer);
  }

  @Test(expectedExceptions = TimeoutException.class)
  public void testQueryDispatcherThrowsWhenDeadlinePreExpiredAndAsyncResponseNotPolled()
      throws Exception {
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submit(REQUEST_ID_GEN.getAndIncrement(), dispatchableSubPlan, 0L, new HashSet<>(), Map.of());
    }
  }

  @Test
  public void testStatsManagerNotCalledWhenSubmitFails()
      throws Exception {
    ServerRoutingStatsManager statsManager = Mockito.mock(ServerRoutingStatsManager.class);
    String sql = "SELECT * FROM a WHERE col1 = 'foo'";
    long requestId = REQUEST_ID_GEN.getAndIncrement();
    RequestContext context = new DefaultRequestContext();
    context.setRequestId(requestId);

    QueryServer failingQueryServer = _queryServerMap.values().iterator().next();
    Mockito.doThrow(new RuntimeException("partial dispatch failure"))
        .when(failingQueryServer).submit(Mockito.any(), Mockito.any());

    DispatchableSubPlan plan = _queryEnvironment.planQuery(sql);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submitAndReduce(context, plan, 10_000L, Map.of(), statsManager);
      Assert.fail("Should have thrown");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage().contains("Error dispatching query"));
    }

    Mockito.verifyNoInteractions(statsManager);
    Mockito.reset(failingQueryServer);
  }

  @Test
  public void testRealStatsManagerInflightReturnsToZero()
      throws Exception {
    Map<String, Object> properties = new HashMap<>();
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_ENABLE_STATS_COLLECTION, true);
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_EWMA_ALPHA, 1.0);
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_AUTODECAY_WINDOW_MS, -1);
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_WARMUP_DURATION_MS, 0);
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_AVG_INITIALIZATION_VAL, 0.0);
    properties.put(CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_HYBRID_SCORE_EXPONENT, 3);

    PinotConfiguration brokerConfig = new PinotConfiguration();
    PinotMetricsRegistry metricsRegistry = PinotMetricUtils.getPinotMetricsRegistry(
        brokerConfig.subset(CommonConstants.Broker.METRICS_CONFIG_PREFIX));
    BrokerMetrics brokerMetrics = new BrokerMetrics(
        CommonConstants.Broker.DEFAULT_METRICS_NAME_PREFIX,
        metricsRegistry,
        CommonConstants.Broker.DEFAULT_ENABLE_TABLE_LEVEL_METRICS,
        List.of());
    brokerMetrics.initializeGlobalMeters();
    BrokerMetrics.register(brokerMetrics);

    ServerRoutingStatsManager statsManager = new ServerRoutingStatsManager(
        new PinotConfiguration(properties), brokerMetrics);
    statsManager.init();

    String sql = "SELECT * FROM a";
    long requestId = REQUEST_ID_GEN.getAndIncrement();
    RequestContext context = new DefaultRequestContext();
    context.setRequestId(requestId);
    DispatchableSubPlan plan = _queryEnvironment.planQuery(sql);

    Set<String> expectedInstanceIds = new HashSet<>();
    for (DispatchablePlanFragment fragment : plan.getQueryStagesWithoutRoot()) {
      for (QueryServerInstance server : fragment.getServerInstanceToWorkerIdMap().keySet()) {
        expectedInstanceIds.add(server.getInstanceId());
      }
    }
    Assert.assertFalse(expectedInstanceIds.isEmpty());

    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submitAndReduce(context, plan, 10_000L, Map.of(), statsManager);
    } catch (NullPointerException e) {
      // expected: reduce phase fails with mocked MailboxService
    }

    // Wait for the async executor to process all stats tasks (1 submission + 1 arrival per server).
    int expectedTasks = expectedInstanceIds.size() * 2;
    TestUtils.waitForCondition(
        aVoid -> statsManager.getCompletedTaskCount() >= expectedTasks,
        10L, 5000,
        "Timed out waiting for stats manager to process all tasks");

    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      for (String instanceId : expectedInstanceIds) {
        Integer numInFlight = statsManager.fetchNumInFlightRequestsForServer(instanceId);
        Assert.assertNotNull(numInFlight, "Expected stats entry for " + instanceId);
        Assert.assertEquals(numInFlight.intValue(), 0,
            "Expected 0 in-flight requests for " + instanceId + " after submitAndReduce returns");
      }
    }

    statsManager.shutDown();
  }

  @DataProvider
  public Object[][] streamModeErrors() {
    QueryProcessingException cancelled = new QueryProcessingException(QueryErrorCode.QUERY_CANCELLATION,
        "Received 1 error from stage 1 on Server_2: Cancelled on: Server_2");
    QueryProcessingException timedOut =
        new QueryProcessingException(QueryErrorCode.EXECUTION_TIMEOUT, "Timed out on Server_2");
    int resourceLimit = QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED.getId();
    OpChainFailure failure = new OpChainFailure(resourceLimit,
        "Error block from stage 3 worker 1 on Server_1. Msg: {SERVER_RESOURCE_LIMIT_EXCEEDED=too many groups}");
    QueryProcessingException reported = new QueryProcessingException(resourceLimit, failure.errorMessage());
    return new Object[][]{
        // The cancellation hides the failure that caused it.
        {cancelled, failure, reported},
        // An error that is not a cancellation reached stage 0 first, so it is real.
        {timedOut, failure, timedOut},
        // Nothing to report: no failure caused the cancel, the cause is a cancellation itself, or a server older than
        // OpChainComplete.error_code sent it.
        {cancelled, null, cancelled},
        {cancelled, new OpChainFailure(QueryErrorCode.QUERY_CANCELLATION.getId(), "Cancelled on: Server_1"), cancelled},
        {cancelled, new OpChainFailure(0, "too many groups"), cancelled}
    };
  }

  /// In stream mode the broker's own fan-out cancel can hide the failure that triggered it. The broker reports that
  /// failure instead, when it is known.
  @Test(dataProvider = "streamModeErrors")
  public void testResolveStreamModeError(QueryProcessingException error, OpChainFailure fanOutCause,
      QueryProcessingException expected) {
    QueryProcessingException resolved = QueryDispatcher.resolveStreamModeError(error, fanOutCause);
    if (expected == error) {
      assertSame(resolved, error);
    } else {
      assertNotNull(resolved);
      assertEquals(resolved.getErrorCode(), expected.getErrorCode());
      assertEquals(resolved.getMessage(), expected.getMessage());
    }
  }

  @Test
  public void testResolveStreamModeErrorWithoutError() {
    assertNull(QueryDispatcher.resolveStreamModeError(null,
        new OpChainFailure(QueryErrorCode.QUERY_EXECUTION.getId(), "boom")));
  }

  /// A user cancel of a stream-mode query goes over the unary cancel RPC, outside the session. The dispatcher still
  /// marks the session, so that a failure the cancel causes does not replace the cancellation in the response.
  @Test
  public void testCancelMarksStreamSession()
      throws Exception {
    DispatchableSubPlan plan = _queryEnvironment.planQuery("SELECT * FROM a");
    long requestId = REQUEST_ID_GEN.getAndIncrement();
    StreamingQuerySession session = new StreamingQuerySession(requestId, 100);
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      _queryDispatcher.submitWithStream(requestId, plan, 10_000L, new HashSet<>(), Map.of(), session);
    }

    assertTrue(_queryDispatcher.cancel(requestId));
    // This failure also fans out a cancel, which closes the streams that the submit opened
    session.recordOpChainComplete(Worker.OpChainComplete.newBuilder()
        .setStageId(1)
        .setSuccess(false)
        .setErrorCode(QueryErrorCode.QUERY_EXECUTION.getId())
        .setErrorMsg("Mailbox closed")
        .build());
    assertNull(session.getFanOutCause());
  }
}
