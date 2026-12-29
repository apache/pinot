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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import org.apache.helix.HelixManager;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.config.DefaultClusterConfigChangeHandler;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.utils.config.IngestionGroovyConfigListener;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.metrics.PinotMetricsRegistry;
import org.testng.annotations.Test;

import static org.apache.pinot.controller.ControllerConf.CONTROLLER_HOST;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_PORT;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_VIP_HOST;
import static org.apache.pinot.controller.ControllerConf.CONTROLLER_VIP_PORT;
import static org.apache.pinot.controller.ControllerConf.DISABLE_GROOVY;
import static org.apache.pinot.spi.utils.CommonConstants.Controller.CONFIG_OF_INSTANCE_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Groovy.INGESTION_GROOVY_DISABLED;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.CONTROLLER_INSTANCE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


@Test(groups = "stateless")
public class ControllerStarterStatelessTest extends ControllerTest {
  private final Map<String, Object> _configOverride = new HashMap<>();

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
        assertThat(isIngestionGroovyRejected()).as(policy.toString()).isEqualTo(policy.disabled());

        // Replacing a previous snapshot may remove either or both keys.
        ClusterConfig snapshot = new ClusterConfig(getHelixClusterName());
        snapshot.getRecord().setSimpleField(INGESTION_GROOVY_DISABLED, Boolean.toString(!policy.disabled()));
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertEquals(starter.getConfig().isDisableIngestionGroovy(), !policy.disabled(), policy.toString());
        assertThat(isIngestionGroovyRejected()).as(policy.toString()).isEqualTo(!policy.disabled());
        snapshot.getRecord().setSimpleFields(new HashMap<>(policy.settings()));
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertEquals(starter.getConfig().isDisableIngestionGroovy(), policy.disabled(), policy.toString());
        assertThat(isIngestionGroovyRejected()).as(policy.toString()).isEqualTo(policy.disabled());

        // A server or minion in the same JVM reads only the role-neutral key. The last callback must not win.
        boolean disabledInSharedJvm = !"false".equals(policy.settings().get(INGESTION_GROOVY_DISABLED));
        IngestionGroovyConfigListener.applyClusterConfig(policy.settings());
        assertThat(isIngestionGroovyRejected()).as("%s, server last", policy).isEqualTo(disabledInSharedJvm);
        starter._clusterConfigChangeHandler.onClusterConfigChange(snapshot, null);
        assertThat(isIngestionGroovyRejected()).as("%s, controller last", policy).isEqualTo(disabledInSharedJvm);
        GroovyFunctionEvaluator.setIngestionGroovyDisabled(false);
      }
    } finally {
      TableConfigUtils.setDisableGroovy(false);
      GroovyFunctionEvaluator.setIngestionGroovyDisabled(false);
      GroovyFunctionEvaluator.setControllerIngestionGroovyDisabled(false);
      _controllerPort = 0;
      stopZk();
    }
  }

  private static boolean isIngestionGroovyRejected() {
    try {
      GroovyFunctionEvaluator.parseGroovyScript("Groovy({6 * 7})");
      return false;
    } catch (IllegalStateException e) {
      assertThat(e).hasMessage("Groovy ingestion compilation is disabled");
      return true;
    }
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
      expectThrows(IllegalStateException.class, starter::subscribeToClusterConfig);
      assertTrue(starter.getConfig().isDisableIngestionGroovy());
      assertThat(isIngestionGroovyRejected()).isTrue();
      verify(starter._helixParticipantManager).disconnect();
      verify(starter._helixControllerManager).disconnect();
      verify(starter._executorService).shutdownNow();
      verifyNoInteractions(starter._metricsRegistry);
    } finally {
      TableConfigUtils.setDisableGroovy(false);
      GroovyFunctionEvaluator.setControllerIngestionGroovyDisabled(false);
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
