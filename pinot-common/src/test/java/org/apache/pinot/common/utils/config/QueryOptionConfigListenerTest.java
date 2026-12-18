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
package org.apache.pinot.common.utils.config;

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.helix.model.ClusterConfig;
import org.apache.pinot.common.config.DefaultClusterConfigChangeHandler;
import org.apache.pinot.common.utils.config.QueryOptionsUtils.SqlOptionsMode;
import org.apache.pinot.common.utils.config.QueryOptionsUtils.SqlQueryOptionValidationMode;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class QueryOptionConfigListenerTest {
  private static final String VALIDATION_MODE_KEY = Broker.CONFIG_OF_BROKER_QUERY_OPTION_VALIDATION_MODE;
  private static final String LEGACY_SYNTAX_MODE_KEY = Broker.CONFIG_OF_BROKER_QUERY_OPTION_LEGACY_SYNTAX_MODE;

  @BeforeMethod
  @AfterMethod
  public void resetModes() {
    QueryOptionsUtils.setSqlQueryOptionValidationMode(SqlQueryOptionValidationMode.NONE);
    QueryOptionsUtils.setLegacyOptionSyntaxMode(SqlOptionsMode.ALLOW);
  }

  @Test
  public void testAppliesClusterConfigChanges() {
    QueryOptionConfigListener listener = new QueryOptionConfigListener();

    listener.onChange(Set.of(VALIDATION_MODE_KEY, LEGACY_SYNTAX_MODE_KEY),
        Map.of(VALIDATION_MODE_KEY, "warn", LEGACY_SYNTAX_MODE_KEY, " reject "));
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.WARN);
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.REJECT);

    // Unrelated changes are ignored
    listener.onChange(Set.of("otherKey"), Map.of("otherKey", "value"));
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.WARN);
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.REJECT);

    // Removing the keys restores the defaults
    listener.onChange(Set.of(VALIDATION_MODE_KEY, LEGACY_SYNTAX_MODE_KEY), Map.of());
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.NONE);
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.ALLOW);
  }

  @Test
  public void testLegacySyntaxModeOnlyIgnoresTheValidationMode() {
    // The controller's listener: the REJECT validation mode checks the option keys against a per-JVM allowlist that
    // broker plugins only fill in the broker, which validates every query the controller forwards
    QueryOptionConfigListener listener = QueryOptionConfigListener.legacySyntaxModeOnly();

    listener.onChange(Set.of(VALIDATION_MODE_KEY, LEGACY_SYNTAX_MODE_KEY),
        Map.of(VALIDATION_MODE_KEY, "reject", LEGACY_SYNTAX_MODE_KEY, "ignore"));
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.NONE);
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.IGNORE);

    // Removing the legacy syntax mode key restores its default, the validation mode is still untouched
    QueryOptionsUtils.setSqlQueryOptionValidationMode(SqlQueryOptionValidationMode.WARN);
    listener.onChange(Set.of(VALIDATION_MODE_KEY, LEGACY_SYNTAX_MODE_KEY), Map.of());
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.WARN);
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.ALLOW);
  }

  @Test
  public void testInvalidValueKeepsCurrentMode() {
    QueryOptionConfigListener listener = new QueryOptionConfigListener();
    listener.onChange(Set.of(LEGACY_SYNTAX_MODE_KEY), Map.of(LEGACY_SYNTAX_MODE_KEY, "reject"));
    listener.onChange(Set.of(LEGACY_SYNTAX_MODE_KEY), Map.of(LEGACY_SYNTAX_MODE_KEY, "bogus"));
    assertEquals(QueryOptionsUtils.getLegacyOptionSyntaxMode(), SqlOptionsMode.REJECT);
  }

  @Test
  public void testInstanceConfigOverridesClusterConfig() {
    PinotConfiguration brokerConfig = new PinotConfiguration(Map.of(VALIDATION_MODE_KEY, "reject"));
    DefaultClusterConfigChangeHandler handler = new DefaultClusterConfigChangeHandler(brokerConfig);
    handler.registerClusterConfigChangeListener(new QueryOptionConfigListener());

    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.REJECT);

    ClusterConfig clusterConfig = new ClusterConfig("testCluster");
    clusterConfig.getRecord().setSimpleField(VALIDATION_MODE_KEY, "warn");
    handler.onClusterConfigChange(clusterConfig, null);

    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.REJECT);
  }

  @Test
  public void testNormalizedClusterKeyUpdatesAfterRegistration() {
    String normalizedKey = VALIDATION_MODE_KEY.toLowerCase(Locale.ROOT);
    DefaultClusterConfigChangeHandler handler =
        new DefaultClusterConfigChangeHandler(new PinotConfiguration(Map.of("pinot.broker.unrelated", "value")));

    ClusterConfig clusterConfig = new ClusterConfig("testCluster");
    clusterConfig.getRecord().setSimpleField(normalizedKey, "reject");
    handler.onClusterConfigChange(clusterConfig, null);
    handler.registerClusterConfigChangeListener(new QueryOptionConfigListener());
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.REJECT);

    clusterConfig.getRecord().setSimpleField(normalizedKey, "warn");
    handler.onClusterConfigChange(clusterConfig, null);
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.WARN);

    handler.onClusterConfigChange(new ClusterConfig("testCluster"), null);
    assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.NONE);
  }

  @Test
  public void testInstanceSystemExpressionAppliesWithoutExposingResolvedValue() {
    String property = "pinot.test.query.mode";
    System.setProperty(property, "REJECT");
    try {
      String expression = "${sys:" + property + "}";
      DefaultClusterConfigChangeHandler handler =
          new DefaultClusterConfigChangeHandler(new PinotConfiguration(Map.of(VALIDATION_MODE_KEY, expression)));
      handler.registerClusterConfigChangeListener(new QueryOptionConfigListener());
      assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.REJECT);
      assertEquals(handler.getClusterConfigs().get(VALIDATION_MODE_KEY), expression);
    } finally {
      System.clearProperty(property);
    }
  }

  @Test
  public void testInvalidExternalExpressionKeepsCurrentMode() {
    String property = "pinot.test.query.mode";
    System.setProperty(property, "dummy-not-a-valid-mode");
    try {
      QueryOptionConfigListener listener = new QueryOptionConfigListener();
      listener.onChange(Set.of(VALIDATION_MODE_KEY), Map.of(VALIDATION_MODE_KEY, "WARN"));
      listener.onChange(Set.of(VALIDATION_MODE_KEY),
          Map.of(VALIDATION_MODE_KEY, "${sys:" + property + "}"));
      assertEquals(QueryOptionsUtils.getSqlQueryOptionValidationMode(), SqlQueryOptionValidationMode.WARN);
    } finally {
      System.clearProperty(property);
    }
  }
}
