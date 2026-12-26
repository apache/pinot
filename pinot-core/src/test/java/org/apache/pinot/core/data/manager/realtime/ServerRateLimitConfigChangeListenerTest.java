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
package org.apache.pinot.core.data.manager.realtime;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.helix.model.ClusterConfig;
import org.apache.pinot.common.config.DefaultClusterConfigChangeHandler;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.MessageBatch;
import org.apache.pinot.spi.utils.CommonConstants;
import org.mockito.Mockito;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;


public class ServerRateLimitConfigChangeListenerTest {

  private static final PinotConfiguration SERVER_CONFIG = mock(PinotConfiguration.class);
  private static final double DELTA = 0.0001;
  private static final ServerMetrics MOCK_SERVER_METRICS = mock(ServerMetrics.class);

  @Test
  public void testStartupRegistrationRetainsLimiterWithSplitInstanceAndClusterSettings() {
    String messageLimit = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT;
    String byteLimit = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT_BYTES;
    PinotConfiguration serverConfig = new PinotConfiguration(Map.of(messageLimit, "0"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(serverConfig);
    serverConfig.setProperty(byteLimit, "1000");
    handler.initializeEffectiveConfigs(serverConfig);

    RealtimeConsumptionRateManager manager = RealtimeConsumptionRateManager.getInstance();
    try {
      RealtimeConsumptionRateManager.ConsumptionRateLimiter initialLimiter =
          manager.createServerRateLimiter(serverConfig, MOCK_SERVER_METRICS);
      handler.registerClusterConfigChangeListener(new ServerRateLimitConfigChangeListener(MOCK_SERVER_METRICS));
      assertSame(manager.getServerRateLimiter(), initialLimiter);

      ClusterConfig clusterConfig = new ClusterConfig("testCluster");
      clusterConfig.getRecord().setSimpleFields(Map.of(byteLimit, "1000"));
      handler.onClusterConfigChange(clusterConfig, null);
      assertSame(manager.getServerRateLimiter(), initialLimiter);
    } finally {
      manager.createServerRateLimiter(new PinotConfiguration(Map.of(messageLimit, "0")), MOCK_SERVER_METRICS);
    }
  }

  @Test
  public void testExternalExpressionIsNotExpandedForInvalidRateLimit() {
    String messageLimit = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT;
    String byteLimit = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT_BYTES;
    String property = "pinot.test.dummy.secret";
    String expression = "${sys:" + property + "}";
    System.setProperty(property, "dummy-not-a-number");
    RealtimeConsumptionRateManager manager = RealtimeConsumptionRateManager.getInstance();
    try {
      PinotConfiguration serverConfig = new PinotConfiguration(Map.of(messageLimit, "0", byteLimit, "1000"));
      RealtimeConsumptionRateManager.ConsumptionRateLimiter initialLimiter =
          manager.createServerRateLimiter(serverConfig, MOCK_SERVER_METRICS);
      DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(new PinotConfiguration());
      handler.registerClusterConfigChangeListener(new ServerRateLimitConfigChangeListener(MOCK_SERVER_METRICS));
      ClusterConfig clusterConfig = new ClusterConfig("testCluster");
      clusterConfig.getRecord().setSimpleFields(Map.of(messageLimit, "0", byteLimit, expression));

      handler.onClusterConfigChange(clusterConfig, null);

      assertEquals(handler.getClusterConfigs().get(byteLimit), expression);
      assertSame(manager.getServerRateLimiter(), initialLimiter);
    } finally {
      System.clearProperty(property);
      manager.createServerRateLimiter(new PinotConfiguration(Map.of(messageLimit, "0")), MOCK_SERVER_METRICS);
    }
  }

  @Test
  public void testRateLimitUpdate()
      throws InterruptedException {
    String rateLimiterConfigKey = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT;
    if (Math.random() < 0.5) {
      rateLimiterConfigKey = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT_BYTES;
    }

    when(SERVER_CONFIG.getProperty(rateLimiterConfigKey,
        CommonConstants.Server.DEFAULT_SERVER_CONSUMPTION_RATE_LIMIT)).thenReturn(5.0);

    AtomicReference<Throwable> errorRef = new AtomicReference<>();
    simulateThrottling(errorRef);
    // Initial state
    RealtimeConsumptionRateManager.getInstance().createServerRateLimiter(SERVER_CONFIG, null);
    RealtimeConsumptionRateManager.ServerRateLimiter serverRateLimiter = getServerRateLimiter();
    double initialRate = serverRateLimiter.getRate();
    assertEquals(initialRate, 5.0, DELTA);

    // Simulate config change
    Map<String, String> newConfig = new HashMap<>();
    newConfig.put(rateLimiterConfigKey, "300.0");
    ServerRateLimitConfigChangeListener listener = new ServerRateLimitConfigChangeListener(MOCK_SERVER_METRICS);
    Set<String> changedConfigSet = new HashSet<>(List.of(rateLimiterConfigKey));
    simulateThrottling(errorRef);
    listener.onChange(changedConfigSet, newConfig);
    simulateThrottling(errorRef);

    // Verify that rate changed
    double rate = serverRateLimiter.getRate();
    assertEquals(rate, 300.0, DELTA);
    double updatedRate = getServerRateLimiter().getRate();
    assertEquals(updatedRate, 300.0, DELTA);

    // Test removal of serverRateLimit
    newConfig = new HashMap<>();
    newConfig.put(rateLimiterConfigKey, "0");
    changedConfigSet = new HashSet<>(List.of(rateLimiterConfigKey));
    simulateThrottling(errorRef);
    listener.onChange(changedConfigSet, newConfig);
    simulateThrottling(errorRef);

    // Verify that old rate remains same and the new rate is applied
    rate = serverRateLimiter.getRate();
    assertEquals(rate, 300.0, DELTA);

    assertEquals(RealtimeConsumptionRateManager.NOOP_RATE_LIMITER,
        RealtimeConsumptionRateManager.getInstance().getServerRateLimiter());

    // Test update of serverRateLimit after it was removed
    newConfig = new HashMap<>();
    newConfig.put(rateLimiterConfigKey, "10000");
    changedConfigSet = new HashSet<>(List.of(rateLimiterConfigKey));
    simulateThrottling(errorRef);
    listener.onChange(changedConfigSet, newConfig);
    simulateThrottling(errorRef);

    // Verify that old rate (one before the config change was deleted and again added) remains same.
    rate = serverRateLimiter.getRate();
    assertEquals(rate, 300.0, DELTA);

    updatedRate = getServerRateLimiter().getRate();
    assertEquals(updatedRate, 10000, DELTA);

    Thread.sleep(1000);
    if (errorRef.get() != null) {
      throw new RuntimeException("Throttle call failed: " + errorRef.get().getMessage());
    }
  }

  @Test
  public void testRateLimitConfigChangeUpdatesGauge() {
    ServerMetrics metrics = mock(ServerMetrics.class);
    ServerRateLimitConfigChangeListener listener = new ServerRateLimitConfigChangeListener(metrics);
    String byteKey = CommonConstants.Server.CONFIG_OF_SERVER_CONSUMPTION_RATE_LIMIT_BYTES;

    // Enabling/updating the limit via cluster config re-emits the configured-cap gauge with the new value.
    listener.onChange(new HashSet<>(List.of(byteKey)), Map.of(byteKey, "150000000"));
    verify(metrics).setValueOfGlobalGauge(ServerGauge.SERVER_CONSUMPTION_RATE_LIMIT, 150_000_000L);

    // Disabling via cluster config resets the gauge to -1.
    listener.onChange(new HashSet<>(List.of(byteKey)), Map.of(byteKey, "0"));
    verify(metrics).setValueOfGlobalGauge(ServerGauge.SERVER_CONSUMPTION_RATE_LIMIT, -1L);
  }

  private void simulateThrottling(AtomicReference<Throwable> errorRef) {
    // A helper method to test side effects of throttling during serverRateLimit config change.
    MessageBatch messageBatch = Mockito.mock(MessageBatch.class);
    when(messageBatch.getMessageCount()).thenReturn(100);
    for (int i = 0; i < 10; i++) {
      CompletableFuture.runAsync(() -> {
        try {
          RealtimeConsumptionRateManager.getInstance().getServerRateLimiter().throttle(messageBatch);
        } catch (Throwable throwable) {
          errorRef.set(throwable);
        }
      });
    }
  }

  private RealtimeConsumptionRateManager.ServerRateLimiter getServerRateLimiter() {
    return (RealtimeConsumptionRateManager.ServerRateLimiter) (RealtimeConsumptionRateManager.getInstance()
        .getServerRateLimiter());
  }
}
