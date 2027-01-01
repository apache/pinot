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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.ws.rs.GET;
import javax.ws.rs.Path;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.container.Suspended;
import org.apache.helix.HelixManager;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.config.DefaultClusterConfigChangeHandler;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.config.IngestionGroovyConfigListener;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.api.ControllerAdminApiApplication;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.ManualAuthorization;
import org.apache.pinot.core.periodictask.PeriodicTaskScheduler;
import org.apache.pinot.core.transport.ListenerConfig;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.FilterConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.metrics.PinotMetricsRegistry;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.util.TestUtils;
import org.glassfish.jersey.server.ManagedAsync;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.controller.ControllerConf.CONTROLLER_HOST;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_PORT;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_VIP_HOST;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_VIP_PORT;
import static org.apache.pinot.controller.ControllerConf.DISABLE_GROOVY;
import static org.apache.pinot.spi.utils.CommonConstants.Controller.CONFIG_OF_INSTANCE_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Groovy.GROOVY_INGESTION_STATIC_ANALYZER_CONFIG;
import static org.apache.pinot.spi.utils.CommonConstants.Groovy.INGESTION_GROOVY_DISABLED;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.CONTROLLER_INSTANCE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


@Test(groups = "stateless")
public class ControllerStarterStatelessTest extends ControllerTest {
  private final Map<String, Object> _configOverride = new HashMap<>();
  private final List<ControllerStarter> _groovyPolicyStarters = new ArrayList<>();

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    properties.putAll(_configOverride);
  }

  @Test
  public void testClusterIngestionGroovyPolicyAtStartup() {
    record Policy(Map<String, String> settings, boolean disabled) {
    }

    List<Policy> policies = List.of(
        new Policy(Map.of(), true),
        new Policy(Map.of(DISABLE_GROOVY, " FaLsE "), false),
        new Policy(Map.of(DISABLE_GROOVY, "true"), true),
        new Policy(Map.of(DISABLE_GROOVY, "invalid"), true),
        new Policy(Map.of(DISABLE_GROOVY, "${other.flag}"), true),
        new Policy(Map.of("CONTROLLER.DISABLE.INGESTION.GROOVY", "false"), true),
        new Policy(Map.of(INGESTION_GROOVY_DISABLED, "false"), false),
        new Policy(Map.of(INGESTION_GROOVY_DISABLED, "false", DISABLE_GROOVY, "true"), false),
        new Policy(Map.of(INGESTION_GROOVY_DISABLED, "true", DISABLE_GROOVY, "false"), true),
        new Policy(Map.of(INGESTION_GROOVY_DISABLED, "invalid", DISABLE_GROOVY, "false"), true),
        new Policy(Map.of(INGESTION_GROOVY_DISABLED, "", DISABLE_GROOVY, "false"), true));
    _configOverride.clear();
    startZk();
    try {
      for (int i = 0; i < policies.size(); i++) {
        Policy policy = policies.get(i);
        ControllerStarter starter = new ControllerStarter() {
          @Override
          protected Map<String, String> getDefaultClusterConfigs() {
            Map<String, String> configs = super.getDefaultClusterConfigs();
            configs.putAll(policy.settings());
            return configs;
          }

          @Override
          protected void applyCustomConfigs(ControllerConf config) {
            config.setProperty(DISABLE_GROOVY, !policy.disabled());
            config.setProperty(INGESTION_GROOVY_DISABLED, !policy.disabled());
          }
        };
        Map<String, Object> config = getDefaultControllerConfiguration();
        config.put(ControllerConf.HELIX_CLUSTER_NAME, getHelixClusterName() + "Groovy" + i);
        config.put(ControllerConf.CONTROLLER_MODE, ControllerConf.ControllerMode.HELIX_ONLY.name());
        config.put(DISABLE_GROOVY, !policy.disabled());
        config.put(INGESTION_GROOVY_DISABLED, !policy.disabled());
        config.put("other.flag", "false");
        runWithHelixMock(() -> starter.init(new PinotConfiguration(config)));
        assertEquals(starter.getConfig().isDisableIngestionGroovy(), policy.disabled(), policy.toString());
        assertFalse(isIngestionGroovyRejected(), policy.toString());
        _groovyPolicyStarters.add(starter);
        starter.setIngestionGroovyPolicyActive(true);
        assertEquals(isIngestionGroovyRejected(), policy.disabled(), policy.toString());

        // Replacing a previous snapshot may remove either or both keys.
        ClusterConfig snapshot = new ClusterConfig(getHelixClusterName());
        snapshot.getRecord().setSimpleField(INGESTION_GROOVY_DISABLED, Boolean.toString(!policy.disabled()));
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertEquals(starter.getConfig().isDisableIngestionGroovy(), !policy.disabled(), policy.toString());
        assertEquals(isIngestionGroovyRejected(), !policy.disabled(), policy.toString());
        snapshot.getRecord().setSimpleFields(new HashMap<>(policy.settings()));
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertEquals(starter.getConfig().isDisableIngestionGroovy(), policy.disabled(), policy.toString());
        assertEquals(isIngestionGroovyRejected(), policy.disabled(), policy.toString());

        // A server or minion in the same JVM reads only the role-neutral key. The last callback must not win.
        boolean disabledInSharedJvm = !"false".equals(policy.settings().get(INGESTION_GROOVY_DISABLED));
        IngestionGroovyConfigListener.applyClusterConfig(policy.settings());
        assertEquals(isIngestionGroovyRejected(), disabledInSharedJvm, policy + ", server last");
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertEquals(isIngestionGroovyRejected(), disabledInSharedJvm, policy + ", controller last");
        GroovyFunctionEvaluator.setIngestionGroovyDisabled(false);
        starter.setIngestionGroovyPolicyActive(false);
      }
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  private static boolean isIngestionGroovyRejected() {
    try {
      GroovyFunctionEvaluator.parseGroovyScript("Groovy({6 * 7})");
      return false;
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Groovy ingestion compilation is disabled");
      return true;
    }
  }

  @Test
  public void testStoppedControllerReleasesIngestionGroovySetting()
      throws Exception {
    _configOverride.clear();
    startZk();
    try {
      DefaultClusterConfigChangeHandler runtimeHandler = new DefaultClusterConfigChangeHandler();
      runtimeHandler.registerClusterConfigChangeListener(new IngestionGroovyConfigListener());
      ClusterConfig enabled = new ClusterConfig(getHelixClusterName());
      enabled.getRecord().setSimpleField(INGESTION_GROOVY_DISABLED, "false");
      ClusterConfig disabled = new ClusterConfig(getHelixClusterName());
      runtimeHandler.onClusterConfigChange(enabled, null);
      assertFalse(isIngestionGroovyRejected());

      ControllerStarter starter = startController(ControllerConf.ControllerMode.DUAL);
      assertTrue(isIngestionGroovyRejected());
      runtimeHandler.onClusterConfigChange(disabled, null);
      starter.stop();
      assertTrue(isIngestionGroovyRejected());
      runtimeHandler.onClusterConfigChange(enabled, null);
      assertFalse(isIngestionGroovyRejected());

      starter._clusterConfigChangeHandler.onClusterConfigChange(disabled, null);
      assertFalse(isIngestionGroovyRejected());
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  @Test
  public void testStoppedControllerKeepsIngestionGroovySettingOfOtherController()
      throws Exception {
    _configOverride.clear();
    startZk();
    try {
      ControllerStarter first = startController(ControllerConf.ControllerMode.DUAL);
      ControllerStarter second = startController(ControllerConf.ControllerMode.DUAL);
      first.stop();
      first.stop();
      assertTrue(isIngestionGroovyRejected());
      second.stop();
      assertFalse(isIngestionGroovyRejected());
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  @Test
  public void testIngestionGroovySettingWithoutRunningPinotController()
      throws Exception {
    _configOverride.clear();
    startZk();
    try {
      ControllerStarter withoutHelixController = initController(ControllerConf.ControllerMode.PINOT_ONLY);
      expectThrows(Exception.class, withoutHelixController::start);
      assertFalse(isIngestionGroovyRejected());

      TableConfigUtils.setDisableGroovy(false);
      ControllerStarter helixOnly = startController(ControllerConf.ControllerMode.HELIX_ONLY);
      assertFalse(isIngestionGroovyRejected());
      IngestionConfig ingestionConfig = new IngestionConfig();
      ingestionConfig.setFilterConfig(new FilterConfig("Groovy({x > 0}, x)"));
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
          .setIngestionConfig(ingestionConfig).build();
      Schema schema = new Schema.SchemaBuilder().setSchemaName("testTable")
          .addSingleValueDimension("x", DataType.INT).build();
      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, schema));
      assertTrue(e.getMessage().contains("Groovy filter functions are disabled"), e.getMessage());
      helixOnly.stop();
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  @Test
  public void testInterruptedShutdownKeepsIngestionGroovySetting()
      throws Exception {
    _configOverride.clear();
    startZk();
    try {
      ControllerStarter starter = startController(ControllerConf.ControllerMode.DUAL);
      PeriodicTaskScheduler scheduler = starter._periodicTaskScheduler;
      starter._periodicTaskScheduler = null;
      try {
        starter.stop();
        assertTrue(isIngestionGroovyRejected());
      } finally {
        starter._periodicTaskScheduler = scheduler;
        starter.stop();
      }
      assertFalse(isIngestionGroovyRejected());
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  private enum DrainResult {
    FINISHED, TIMED_OUT, INTERRUPTED
  }

  @DataProvider
  public Object[][] runningRequests() {
    return new Object[][]{
        {"request", DrainResult.FINISHED}, {"async", DrainResult.FINISHED},
        {"request", DrainResult.TIMED_OUT}, {"async", DrainResult.TIMED_OUT}, {"async", DrainResult.INTERRUPTED}
    };
  }

  @Test(dataProvider = "runningRequests")
  public void testStopKeepsIngestionGroovySettingUntilRequestFinishes(String path, DrainResult result)
      throws Exception {
    _configOverride.clear();
    startZk();
    CompilingResource resource = new CompilingResource();
    CountDownLatch releaseWorker = new CountDownLatch(1);
    CompletableFuture<Thread> drainStarted = new CompletableFuture<>();
    try {
      ControllerStarter starter = initController(new ControllerStarter() {
        @Override
        protected ControllerAdminApiApplication createControllerAdminApp() {
          ControllerAdminApiApplication adminApp = new ControllerAdminApiApplication(_config) {
            @Override
            public boolean awaitRequests(long timeout, TimeUnit unit)
                throws InterruptedException {
              drainStarted.complete(Thread.currentThread());
              return super.awaitRequests(result == DrainResult.TIMED_OUT ? 0 : timeout, unit);
            }
          };
          adminApp.register(resource);
          return adminApp;
        }
      }, Map.of(ControllerConf.CONTROLLER_EXECUTOR_NUM_THREADS, 1));
      starter.start();
      String url = "http://localhost:" + starter.getConfig().getControllerPort() + "/ingestionGroovyTest/";
      runInDaemonThread(() -> {
        // The shutdown closes the connection before the request finishes.
        try (InputStream response = URI.create(url + path).toURL().openStream()) {
          response.readAllBytes();
        }
        return null;
      });
      assertTrue(resource._started.await(30, TimeUnit.SECONDS));

      // A handler using MultiHttpRequest waits for one completion per submission. Keep one queued behind
      // the only worker until shutdown, so discarding the queue would strand that handler.
      ExecutorCompletionService<Boolean> completions = new ExecutorCompletionService<>(starter._executorService);
      if (result != DrainResult.FINISHED) {
        starter._executorService.submit(() -> releaseWorker.await(30, TimeUnit.SECONDS));
        completions.submit(() -> true);
      }

      CompletableFuture<Boolean> stop = runInDaemonThread(() -> {
        starter.stop();
        return Thread.currentThread().isInterrupted();
      });
      Thread stopThread = drainStarted.get(30, TimeUnit.SECONDS);
      assertTrue(isIngestionGroovyRejected());
      if (result == DrainResult.INTERRUPTED) {
        stopThread.interrupt();
      }
      if (result == DrainResult.FINISHED) {
        resource._resume.countDown();
      } else {
        TestUtils.waitForCondition(ignored -> starter._executorService.isShutdown(), 30_000L,
            "Controller executor did not start shutting down");
        releaseWorker.countDown();
      }
      assertEquals(stop.get(30, TimeUnit.SECONDS).booleanValue(), result == DrainResult.INTERRUPTED);
      assertFalse(starter._helixParticipantManager.isConnected());
      assertTrue(starter._executorService.isShutdown());
      assertEquals(isIngestionGroovyRejected(), result != DrainResult.FINISHED);
      if (result != DrainResult.FINISHED) {
        assertNotNull(completions.poll(), "Shutdown dropped the completion awaited by an in-flight request");
      }

      // The service manager drops the instance once stop returns. No second stop or cluster callback is needed.
      resource._resume.countDown();
      assertTrue(resource._rejected.get(30, TimeUnit.SECONDS));
      TestUtils.waitForCondition(ignored -> !isIngestionGroovyRejected(), 10_000L,
          "Stopped controller still disables ingestion Groovy after the request finished");
    } finally {
      releaseWorker.countDown();
      resource._resume.countDown();
      resetIngestionGroovyAndStopZk();
    }
  }

  @Path("/ingestionGroovyTest")
  public static class CompilingResource {
    private final CountDownLatch _started = new CountDownLatch(1);
    private final CountDownLatch _resume = new CountDownLatch(1);
    private final CompletableFuture<Boolean> _rejected = new CompletableFuture<>();

    @GET
    @Path("/request")
    @ManualAuthorization
    public String compileInRequestThread()
        throws InterruptedException {
      return compile();
    }

    @GET
    @ManagedAsync
    @Path("/async")
    @ManualAuthorization
    public void compileInAsyncThread(@Suspended AsyncResponse response)
        throws InterruptedException {
      response.resume(compile());
    }

    private String compile()
        throws InterruptedException {
      _started.countDown();
      _resume.await();
      _rejected.complete(isIngestionGroovyRejected());
      return "done";
    }
  }

  @Test
  public void testFailedStartPreservesOtherControllersTaskScheduler()
      throws Exception {
    _configOverride.clear();
    _configOverride.put(ControllerConf.ControllerPeriodicTasksConf.PINOT_TASK_MANAGER_SCHEDULER_ENABLED, true);
    startZk();
    try {
      ControllerStarter running = startController(ControllerConf.ControllerMode.DUAL);
      try {
        ControllerStarter failed = initController(new ControllerStarter(),
            Map.of(GROOVY_INGESTION_STATIC_ANALYZER_CONFIG, "not a config"));
        Exception failure = expectThrows(Exception.class, failed::start);
        assertEquals(failure.getMessage(), "Failed to configure Groovy Security");
        assertTrue(failed.getTaskManager().getScheduler().isShutdown());
        assertFalse(running.getTaskManager().getScheduler().isShutdown());
      } finally {
        running.stop();
      }
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  @DataProvider
  public Object[][] cleanupFailures() {
    return new Object[][]{{null}, {new IllegalStateException("Failed to stop resource manager")}};
  }

  @Test(dataProvider = "cleanupFailures")
  public void testFailedStartStopsApiAndDisconnectsFromHelix(IllegalStateException cleanupFailure)
      throws Exception {
    _configOverride.clear();
    startZk();
    AtomicBoolean apiStoppedBeforePeriodicTasks = new AtomicBoolean();
    AtomicInteger uploadStatus = new AtomicInteger();
    try {
      ControllerStarter starter = initController(new ControllerStarter() {
        @Override
        protected ControllerAdminApiApplication createControllerAdminApp() {
          return new ControllerAdminApiApplication(_config) {
            @Override
            public void start(List<ListenerConfig> listenerConfigs, ControllerMetrics metrics) {
              super.start(listenerConfigs, metrics);
              // The listener is bound, but the Groovy configuration below will fail validation.
              String url = "http://localhost:" + _config.getControllerPort() + "/segments";
              try {
                uploadStatus.set(postRequestWithStatusCode(url, "{}").getLeft());
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            }

            @Override
            public void stop() {
              super.stop();
              apiStoppedBeforePeriodicTasks.set(_retentionManager.isStarted());
            }
          };
        }

        @Override
        protected PinotHelixResourceManager createHelixResourceManager() {
          return new PinotHelixResourceManager(_config) {
            @Override
            public synchronized void stop() {
              super.stop();
              if (cleanupFailure != null && _helixParticipantManager.isConnected()) {
                throw cleanupFailure;
              }
            }
          };
        }
      }, Map.of(GROOVY_INGESTION_STATIC_ANALYZER_CONFIG, "not a config"));
      try {
        Exception failure = expectThrows(Exception.class, starter::start);
        assertEquals(failure.getMessage(), "Failed to configure Groovy Security");
        assertEquals(List.of(failure.getSuppressed()), cleanupFailure == null ? List.of() : List.of(cleanupFailure));
        assertEquals(uploadStatus.get(), HttpURLConnection.HTTP_UNAVAILABLE);
        assertFalse(starter._adminApp.getHttpServer().isStarted());
        assertTrue(apiStoppedBeforePeriodicTasks.get(), "Failed controller must stop accepting requests first");
        assertFalse(starter._helixParticipantManager.isConnected());
        assertFalse(starter._helixControllerManager.isConnected());
        assertTrue(starter._executorService.isShutdown());
        assertTrue(starter._rebalancerExecutorService.isShutdown());
        assertFalse(isIngestionGroovyRejected());
      } finally {
        starter.stop();
      }
    } finally {
      resetIngestionGroovyAndStopZk();
    }
  }

  private static <T> CompletableFuture<T> runInDaemonThread(Callable<T> task) {
    CompletableFuture<T> future = new CompletableFuture<>();
    Thread thread = new Thread(() -> {
      try {
        future.complete(task.call());
      } catch (Throwable t) {
        future.completeExceptionally(t);
      }
    });
    thread.setDaemon(true);
    thread.start();
    return future;
  }

  private ControllerStarter startController(ControllerConf.ControllerMode mode)
      throws Exception {
    ControllerStarter starter = initController(mode);
    starter.start();
    return starter;
  }

  private ControllerStarter initController(ControllerConf.ControllerMode mode)
      throws Exception {
    return initController(new ControllerStarter(), Map.of(ControllerConf.CONTROLLER_MODE, mode.name()));
  }

  private ControllerStarter initController(ControllerStarter starter, Map<String, Object> configOverrides)
      throws Exception {
    Map<String, Object> config = getDefaultControllerConfiguration();
    config.putAll(configOverrides);
    starter.init(new PinotConfiguration(config));
    _groovyPolicyStarters.add(starter);
    return starter;
  }

  private void resetIngestionGroovyAndStopZk() {
    _groovyPolicyStarters.forEach(starter -> starter.setIngestionGroovyPolicyActive(false));
    _groovyPolicyStarters.clear();
    TableConfigUtils.setDisableGroovy(false);
    GroovyFunctionEvaluator.setIngestionGroovyDisabled(false);
    _controllerPort = 0;
    stopZk();
  }

  @Test
  public void testMissingClusterConfigCallbackCleansUpController() {
    ControllerStarter starter = new ControllerStarter();
    starter._config = new ControllerConf();
    starter._config.setClusterIngestionGroovyDisabled(false);
    starter._clusterConfigChangeHandler = new DefaultClusterConfigChangeHandler();
    starter._helixParticipantManager = mock(HelixManager.class);
    starter._helixControllerManager = mock(HelixManager.class);
    starter._executorService = mock(ExecutorService.class);
    starter._metricsRegistry = mock(PinotMetricsRegistry.class);
    try {
      starter.setIngestionGroovyPolicyActive(true);
      assertFalse(isIngestionGroovyRejected());
      expectThrows(IllegalStateException.class, starter::subscribeToClusterConfig);
      assertTrue(starter.getConfig().isDisableIngestionGroovy());
      assertTrue(isIngestionGroovyRejected());
      verify(starter._helixParticipantManager).disconnect();
      verify(starter._helixControllerManager).disconnect();
      verify(starter._executorService).shutdownNow();
      verifyNoInteractions(starter._metricsRegistry);
    } finally {
      TableConfigUtils.setDisableGroovy(false);
      starter.setIngestionGroovyPolicyActive(false);
    }
  }

  @Test
  public void testHostnamePortOverride()
      throws Exception {
    int controllerPort = _controllerPortRange.findOpenPort(_nextControllerPort);
    _configOverride.clear();
    _configOverride.put(CONFIG_OF_INSTANCE_ID, "Controller_myInstance");
    _configOverride.put(CONTROLLER_HOST, "myHost");
    _configOverride.put(CONTROLLER_PORT, controllerPort);
    _configOverride.put(CONTROLLER_VIP_HOST, "vip.example.test");
    _configOverride.put(CONTROLLER_VIP_PORT, "8080");

    startZk();
    startController();

    String instanceId = _controllerStarter.getInstanceId();
    assertEquals(instanceId, "Controller_myInstance");
    InstanceConfig instanceConfig = HelixHelper.getInstanceConfig(_helixManager, instanceId);
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost");
    assertEquals(instanceConfig.getPort(), Integer.toString(controllerPort));
    assertEquals(new ExtraInstanceConfig(instanceConfig).getControllerVipUrl(), "http://vip.example.test:8080");
    assertEquals(instanceConfig.getTags(), Set.of(CONTROLLER_INSTANCE));

    stopController();
    stopZk();
  }

  @Test
  public void testInvalidInstanceId()
      throws Exception {
    int controllerPort = _controllerPortRange.findOpenPort(_nextControllerPort);
    _configOverride.clear();
    _configOverride.put(CONFIG_OF_INSTANCE_ID, "myInstance");
    _configOverride.put(CONTROLLER_HOST, "myHost");
    _configOverride.put(CONTROLLER_PORT, controllerPort);

    startZk();
    try {
      startController();
      fail();
    } catch (IllegalStateException e) {
      // Expected
    } finally {
      stopZk();
    }
  }

  @Test
  public void testDefaultInstanceId()
      throws Exception {
    int controllerPort = _controllerPortRange.findOpenPort(_nextControllerPort);
    _configOverride.clear();
    _configOverride.put(CONTROLLER_HOST, "myHost");
    _configOverride.put(CONTROLLER_PORT, controllerPort);

    startZk();
    startController();

    String instanceId = _controllerStarter.getInstanceId();
    assertEquals(instanceId, "Controller_myHost_" + controllerPort);
    InstanceConfig instanceConfig = HelixHelper.getInstanceConfig(_helixManager, instanceId);
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost");
    assertEquals(instanceConfig.getPort(), Integer.toString(controllerPort));
    assertEquals(instanceConfig.getTags(), Set.of(CONTROLLER_INSTANCE));

    stopController();
    stopZk();
  }
}
