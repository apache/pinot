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
package org.apache.pinot.common.config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.helix.model.ClusterConfig;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.provider.PinotClusterConfigChangeListener;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.services.ServiceRole;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


public class DefaultClusterConfigChangeHandlerTest {
  private static final String PINNED_KEY = "pinot.test.pinned";
  private static final String INSTANCE_ONLY_KEY = "pinot.test.instanceOnly";
  private static final String CLUSTER_ONLY_KEY = "pinot.test.clusterOnly";

  @Test
  public void testDefaultConstructorStartsWithEmptyConfigs() {
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler();
    RecordingListener listener = new RecordingListener();

    handler.registerClusterConfigChangeListener(listener);

    assertEquals(listener.getLastChangedConfigs(), Set.of());
    assertEquals(listener.getLastConfigs(), Map.of());
  }

  @Test
  public void testNullInstanceValuesAreIgnored() {
    PinotConfiguration instanceConfig = mock(PinotConfiguration.class);
    when(instanceConfig.getKeys()).thenReturn(List.of(PINNED_KEY, INSTANCE_ONLY_KEY));
    when(instanceConfig.getProperty(PINNED_KEY)).thenReturn("instance-value");
    when(instanceConfig.getProperty(INSTANCE_ONLY_KEY)).thenReturn(null);

    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(instanceConfig);

    assertConfigs(handler.getClusterConfigs(), Map.of(PINNED_KEY, "instance-value"));

    Map<String, String> configsWithNull = new HashMap<>();
    configsWithNull.put(PINNED_KEY, "instance-value");
    configsWithNull.put(INSTANCE_ONLY_KEY, null);
    handler = new DefaultClusterConfigChangeHandler(configsWithNull);

    assertConfigs(handler.getClusterConfigs(), Map.of(PINNED_KEY, "instance-value"));
  }

  @Test
  public void testInstanceConfigsTakePrecedenceOverClusterConfigs() {
    Map<String, String> instanceConfigs = new HashMap<>();
    instanceConfigs.put(PINNED_KEY.toLowerCase(), "instance-value");
    instanceConfigs.put(INSTANCE_ONLY_KEY.toLowerCase(), "instance-only-value");
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(instanceConfigs);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);

    assertEquals(listener.getLastChangedConfigs(), Set.of(PINNED_KEY, INSTANCE_ONLY_KEY));
    assertConfigs(listener.getLastConfigs(), Map.of(
        PINNED_KEY, "instance-value",
        INSTANCE_ONLY_KEY, "instance-only-value"));

    // Mutating the source map after construction must not change the captured instance configuration.
    instanceConfigs.put(PINNED_KEY.toLowerCase(), "mutated-value");

    listener.clear();
    handler.onClusterConfigChange(clusterConfig(Map.of(
        PINNED_KEY, "cluster-value",
        CLUSTER_ONLY_KEY, "cluster-value-1")), null);

    assertEquals(listener.getLastChangedConfigs(), Set.of(CLUSTER_ONLY_KEY));
    assertConfigs(listener.getLastConfigs(), Map.of(
        PINNED_KEY, "instance-value",
        INSTANCE_ONLY_KEY, "instance-only-value",
        CLUSTER_ONLY_KEY, "cluster-value-1"));
    assertEquals(handler.getClusterConfigs(), listener.getLastConfigs());

    listener.clear();
    handler.onClusterConfigChange(clusterConfig(Map.of(
        PINNED_KEY, "updated-cluster-value",
        CLUSTER_ONLY_KEY, "cluster-value-2")), null);

    assertEquals(listener.getLastChangedConfigs(), Set.of(CLUSTER_ONLY_KEY));
    assertEquals(listener.getLastConfigs().get(PINNED_KEY), "instance-value");
    assertEquals(listener.getLastConfigs().get(CLUSTER_ONLY_KEY), "cluster-value-2");

    listener.clear();
    handler.onClusterConfigChange(clusterConfig(Map.of()), null);

    assertEquals(listener.getLastChangedConfigs(), Set.of(CLUSTER_ONLY_KEY));
    assertEquals(listener.getLastConfigs().get(PINNED_KEY), "instance-value");
    assertConfigs(listener.getLastConfigs(), Map.of(
        PINNED_KEY, "instance-value",
        INSTANCE_ONLY_KEY, "instance-only-value"));
  }

  @Test
  public void testLateRegistrationReceivesEffectiveConfigs() {
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(Map.of(PINNED_KEY, "instance-value"));
    handler.onClusterConfigChange(clusterConfig(Map.of(
        PINNED_KEY, "cluster-value",
        CLUSTER_ONLY_KEY, "cluster-only-value")), null);

    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);

    assertEquals(listener.getLastChangedConfigs(), Set.of(PINNED_KEY, CLUSTER_ONLY_KEY));
    assertConfigs(listener.getLastConfigs(), Map.of(
        PINNED_KEY, "instance-value",
        CLUSTER_ONLY_KEY, "cluster-only-value"));
  }

  @Test
  public void testRegistrationAfterStartupClusterMergeSeesCompleteRateLimit() {
    String messageLimit = "pinot.server.consumption.rate.limit";
    String byteLimit = "pinot.server.consumption.rate.limit.bytes";
    PinotConfiguration serverConfig = new PinotConfiguration(Map.of(messageLimit, "0"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(serverConfig);

    // Startup folds the ZK value into this config before a consuming segment can be created.
    serverConfig.setProperty(byteLimit, "1000");
    handler.initializeEffectiveConfigs(serverConfig);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);

    assertEquals(listener.getLastConfigs().get(messageLimit), "0");
    assertEquals(listener.getLastConfigs().get(byteLimit), "1000");
    handler.onClusterConfigChange(clusterConfig(Map.of(byteLimit, "1000")), null);
    assertEquals(listener.getLastChangedConfigs(), Set.of());
    assertEquals(listener.getLastConfigs().get(byteLimit), "1000");
  }

  @Test
  public void testTopLevelValueDoesNotShadowAccountingReference() {
    String prefix = "pinot.server.query.accounting.";
    PinotConfiguration config = new PinotConfiguration(Map.of(
        "sleeptime", "3000", prefix + "sleep.ms", "${sleeptime}", prefix + "sleeptime", "1000"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(config, ServiceRole.SERVER);
    handler.initializeEffectiveConfigs(config);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);

    String startup = ThreadAccountantUtils.extractAccountingConfig(config, InstanceType.SERVER).getProperty("sleep.ms");
    assertEquals(startup, "1000");
    assertEquals(ThreadAccountantUtils.filterAccountingConfigChange(listener.getLastChangedConfigs(),
        listener.getLastConfigs(), InstanceType.SERVER).getClusterConfigs().get("sleep.ms"), startup);
    handler.onClusterConfigChange(clusterConfig(Map.of()), null);
    assertEquals(listener.getLastChangedConfigs(), Set.of());
  }

  @Test
  public void testInitialClusterReferenceStaysResolvedOnFirstCallback() {
    String valueKey = "pinot.server.test.value";
    String referenceKey = "pinot.server.test.reference";
    PinotConfiguration serverConfig = new PinotConfiguration(Map.of(referenceKey, "${" + valueKey + "}"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(serverConfig);
    serverConfig.setProperty(valueKey, "1000");
    handler.initializeEffectiveConfigs(serverConfig);

    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    assertEquals(listener.getLastConfigs().get(referenceKey), "1000");
    handler.onClusterConfigChange(clusterConfig(Map.of(valueKey, "1000")), null);
    assertEquals(listener.getLastChangedConfigs(), Set.of());
    assertEquals(listener.getLastConfigs().get(referenceKey), "1000");
  }

  @Test
  public void testClusterReferenceTracksSourceChange() {
    String source = "pinot.server.test.limit";
    String rate = "pinot.server.consumption.rate.limit.bytes";
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(new PinotConfiguration(), ServiceRole.SERVER);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    handler.onClusterConfigChange(clusterConfig(Map.of(source, "1000", rate, "${" + source + "}")), null);
    assertEquals(listener.getLastConfigs().get(rate), "1000");
    handler.onClusterConfigChange(clusterConfig(Map.of(source, "2000", rate, "${" + source + "}")), null);
    assertEquals(listener.getLastConfigs().get(rate), "2000");
    assertEquals(listener.getLastChangedConfigs(), Set.of(source, rate));
  }

  @Test
  public void testCustomOverrideSurvivesFirstClusterCallback() {
    String key = "pinot.broker.query.option.validationMode";
    PinotConfiguration startupConfig = new PinotConfiguration();
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(startupConfig, ServiceRole.BROKER);
    PinotConfiguration beforeCustomConfigs = startupConfig.clone();
    startupConfig.setProperty(key, "WARN");
    handler.initializeEffectiveConfigs(beforeCustomConfigs, startupConfig);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    handler.onClusterConfigChange(clusterConfig(Map.of(key, "NONE")), null);
    assertEquals(listener.getLastConfigs().get(key), "WARN");
  }

  @Test
  public void testCustomChangedAndRemovedValuesSurviveClusterCallback() {
    String changedKey = "pinot.broker.query.option.validationMode";
    String removedKey = "pinot.broker.test.removed";
    PinotConfiguration startupConfig = new PinotConfiguration(Map.of(changedKey, "WARN", removedKey, "present"));
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(startupConfig, ServiceRole.BROKER);
    PinotConfiguration beforeCustomConfigs = startupConfig.clone();
    startupConfig.setProperty(changedKey, "REJECT");
    startupConfig.clearProperty(removedKey);
    handler.initializeEffectiveConfigs(beforeCustomConfigs, startupConfig);
    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    handler.onClusterConfigChange(clusterConfig(Map.of(changedKey, "WARN", removedKey, "present")), null);
    assertEquals(listener.getLastConfigs().get(changedKey), "REJECT");
    assertEquals(listener.getLastConfigs().containsKey(removedKey), false);
    assertEquals(listener.getLastChangedConfigs(), Set.of());
  }

  @Test
  public void testPinotAllConfigDoesNotRevertOnFirstCallback() {
    String roleKey = "pinot.server.test.value";
    PinotConfiguration serverConfig = new PinotConfiguration();
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(serverConfig, ServiceRole.SERVER);
    serverConfig.setProperty(roleKey, "1000");
    handler.initializeEffectiveConfigs(serverConfig);

    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    handler.onClusterConfigChange(clusterConfig(Map.of("pinot.all.test.value", "1000")), null);

    assertEquals(listener.getLastChangedConfigs(), Set.of());
    assertEquals(listener.getLastConfigs().get(roleKey), "1000");
  }

  @Test
  public void testRoleSpecificClusterConfigWinsOverPinotAllOnFirstCallback() {
    String roleKey = "pinot.server.test.value";
    PinotConfiguration serverConfig = new PinotConfiguration();
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(serverConfig, ServiceRole.SERVER);
    serverConfig.setProperty(roleKey, "2000");
    handler.initializeEffectiveConfigs(serverConfig);

    RecordingListener listener = new RecordingListener();
    handler.registerClusterConfigChangeListener(listener);
    handler.onClusterConfigChange(clusterConfig(Map.of(
        "pinot.all.test.value", "1000", roleKey, "2000")), null);

    assertEquals(listener.getLastChangedConfigs(), Set.of());
    assertEquals(listener.getLastConfigs().get(roleKey), "2000");
  }

  @Test
  public void testExternalExpressionsInClusterConfigRemainOpaque() {
    String property = "pinot.test.dummy.secret";
    System.setProperty(property, "dummy-not-a-secret");
    try {
      String envName = System.getenv("PINOT_TEST_SECRET") != null ? "PINOT_TEST_SECRET" : "PATH";
      for (ServiceRole role : List.of(ServiceRole.SERVER, ServiceRole.BROKER)) {
        String prefix = "pinot." + role.name().toLowerCase(Locale.ROOT) + ".";
        String systemKey = prefix + "consumption.rate.limit.bytes";
        String envKey = prefix + "test.env.value";
        String aliasKey = prefix + "test.env.alias";
        String systemExpression = "${sys:" + property + "}";
        String envExpression = "${env:" + envName + "}";
        PinotConfiguration startupConfig = new PinotConfiguration(Map.of(aliasKey, "${" + envKey + "}"));
        DefaultClusterConfigChangeHandler handler =
            new DefaultClusterConfigChangeHandler(startupConfig, role);
        startupConfig.setProperty(systemKey, systemExpression);
        startupConfig.setProperty(envKey, envExpression);
        handler.initializeEffectiveConfigs(startupConfig);
        assertEquals(handler.getClusterConfigs().get(systemKey), systemExpression);
        assertEquals(handler.getClusterConfigs().get(envKey), envExpression);
        assertEquals(handler.getClusterConfigs().get(aliasKey), envExpression);
        handler.onClusterConfigChange(clusterConfig(Map.of(
            systemKey, systemExpression, envKey, envExpression)), null);

        assertEquals(handler.getClusterConfigs().get(systemKey), systemExpression);
        assertEquals(handler.getClusterConfigs().get(envKey), envExpression);
        assertEquals(handler.getClusterConfigs().get(aliasKey), envExpression);
      }
    } finally {
      System.clearProperty(property);
    }
  }

  @Test
  public void testNonStringInstanceValuesKeepPinotConfigurationRendering() {
    PinotConfiguration instanceConfig = new PinotConfiguration(Map.of(
        "pinot.server.test.number", 42,
        "pinot.server.test.list", List.of("first", "second")));

    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(instanceConfig);

    assertEquals(handler.getClusterConfigs().get("pinot.server.test.number"),
        instanceConfig.getProperty("pinot.server.test.number"));
    assertEquals(handler.getClusterConfigs().get("pinot.server.test.list"),
        instanceConfig.getProperty("pinot.server.test.list"));
  }

  @Test
  public void testListValuedInstanceExpressionRemainsOpaque() {
    String property = "pinot.test.dummy.secret";
    String expression = "${sys:" + property + "}";
    String key = "pinot.server.consumption.rate.limit.bytes";
    System.setProperty(property, "dummy-not-a-secret");
    try {
      PinotConfiguration instanceConfig = new PinotConfiguration(Map.of(key, List.of(expression, "1000")));
      DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(instanceConfig);

      assertEquals(handler.getClusterConfigs().get(key), expression + ",1000");
      handler.initializeEffectiveConfigs(instanceConfig);
      assertEquals(handler.getClusterConfigs().get(key), expression + ",1000");
    } finally {
      System.clearProperty(property);
    }
  }


  @Test
  public void testIngestionPolicyIgnoresInstanceOverrideAndHonorsRemoval() {
    String key = "pinot.groovy.ingestion.disabled";
    PinotConfiguration instance = new PinotConfiguration(Map.of(key, "false"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(instance);
    RecordingListener policy = new RecordingListener();
    handler.registerClusterPolicyListener(policy);
    handler.initializeEffectiveConfigs(instance);
    assertEquals(policy.getLastConfigs(), Map.of());
    handler.onClusterConfigChange(clusterConfig(Map.of(key, "true")), null);
    assertEquals(policy.getLastConfigs(), Map.of(key, "true"));
    handler.onClusterConfigChange(clusterConfig(Map.of()), null);
    assertEquals(policy.getLastConfigs(), Map.of());
  }

  private static void assertConfigs(Map<String, String> actual, Map<String, String> expected) {
    assertEquals(actual.size(), expected.size());
    for (Map.Entry<String, String> entry : expected.entrySet()) {
      assertEquals(actual.get(entry.getKey()), entry.getValue());
    }
  }

  private static ClusterConfig clusterConfig(Map<String, String> configs) {
    ClusterConfig clusterConfig = new ClusterConfig("testCluster");
    clusterConfig.getRecord().setSimpleFields(configs);
    return clusterConfig;
  }

  private static class RecordingListener implements PinotClusterConfigChangeListener {
    private final List<Set<String>> _changedConfigs = new ArrayList<>();
    private final List<Map<String, String>> _configs = new ArrayList<>();

    @Override
    public void onChange(Set<String> changedConfigs, Map<String, String> clusterConfigs) {
      _changedConfigs.add(changedConfigs);
      _configs.add(clusterConfigs);
    }

    private Set<String> getLastChangedConfigs() {
      return _changedConfigs.get(_changedConfigs.size() - 1);
    }

    private Map<String, String> getLastConfigs() {
      return _configs.get(_configs.size() - 1);
    }

    private void clear() {
      _changedConfigs.clear();
      _configs.clear();
    }
  }
}
