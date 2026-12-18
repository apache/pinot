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
package org.apache.pinot.spi.accounting;

import java.util.Map;
import java.util.Set;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


/// Covers accounting config replay after merging legacy and role-specific namespaces.
public class ThreadAccountantUtilsTest {
  @Test
  public void testRelativeInterpolationInEffectiveAccountingConfig() {
    String prefix = "pinot.server.query.accounting.";
    Map<String, String> configs = Map.of(
        prefix + "sleep.ms", "${sleeptime}",
        prefix + "sleeptime", "1000",
        prefix + "oom.enable.killing.query", "${enableoom}",
        prefix + "enableoom", "true");

    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        configs.keySet(), configs, InstanceType.SERVER);

    assertEquals(change.getChangedConfigs(), Set.of("sleep.ms", "sleeptime", "oom.enable.killing.query", "enableoom"));
    assertEquals(change.getClusterConfigs().get("sleep.ms"), "1000");
    assertEquals(change.getClusterConfigs().get("oom.enable.killing.query"), "true");
  }

  @Test
  public void testReferenceUpdatesRefreshDependentAccountingValues() {
    String prefix = "pinot.server.query.accounting.";
    Map<String, String> configs = Map.of(
        prefix + "sleep.ms", "${sleeptime}",
        prefix + "sleeptime", "2000",
        prefix + "oom.enable.killing.query", "${enableoom}",
        prefix + "enableoom", "false");

    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        Set.of(prefix + "sleeptime", prefix + "enableoom"), configs, InstanceType.SERVER);

    assertEquals(change.getChangedConfigs(), Set.of("sleep.ms", "sleeptime", "oom.enable.killing.query", "enableoom"));
    assertEquals(change.getClusterConfigs().get("sleep.ms"), "2000");
    assertEquals(change.getClusterConfigs().get("oom.enable.killing.query"), "false");
  }

  @Test
  public void testOneSourceUpdateDoesNotMarkUnrelatedAccountingSettingsChanged() {
    String prefix = "pinot.server.query.accounting.";
    Map<String, String> configs = Map.of(
        prefix + "sleep.ms", "${sleeptime}",
        prefix + "sleeptime", "2000",
        prefix + "oom.enable.killing.query", "true");

    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        Set.of(prefix + "sleeptime"), configs, InstanceType.SERVER);

    assertEquals(change.getChangedConfigs(), Set.of("sleep.ms", "sleeptime"));
    assertEquals(change.getClusterConfigs().get("sleep.ms"), "2000");
  }

  @Test
  public void testBrokerAccountingResolvesLegacyReferenceAgainstRoleOverride() {
    String common = "pinot.query.scheduler.accounting.";
    String broker = "pinot.broker.query.accounting.";
    Map<String, String> configs = Map.of(
        common + "sleep.ms", "${sleeptime}",
        common + "sleeptime", "1000",
        broker + "sleeptime", "2000");

    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        configs.keySet(), configs, InstanceType.BROKER);

    assertEquals(ThreadAccountantUtils.extractAccountingConfig(
        new PinotConfiguration(configs), InstanceType.BROKER).getProperty("sleep.ms"), "1000");
    assertEquals(change.getClusterConfigs().get("sleep.ms"), "1000");
    assertEquals(change.getClusterConfigs().get("sleeptime"), "2000");
  }

  @Test
  public void testRemovedReferenceRestoresDefaultRatherThanPassingUnresolvedValue() {
    String prefix = "pinot.server.query.accounting.";
    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        Set.of(prefix + "sleeptime"), Map.of(prefix + "sleep.ms", "${sleeptime}"), InstanceType.SERVER);

    assertEquals(change.getChangedConfigs(), Set.of("sleeptime", "sleep.ms"));
    assertEquals(change.getClusterConfigs(), Map.of());
  }

  @Test
  public void testExternalReferencesAreNotMaterializedInAccountingCallback() {
    String prefix = "pinot.server.query.accounting.";
    String systemExpression = "${sys:pinot.test.dummy.secret}";
    String envExpression = "${env:PATH}";
    Map<String, String> configs = Map.of(
        prefix + "sleep.ms", systemExpression,
        prefix + "oom.enable.killing.query", envExpression);

    ThreadAccountantUtils.AccountingConfigChange change = ThreadAccountantUtils.filterAccountingConfigChange(
        configs.keySet(), configs, InstanceType.SERVER);

    assertEquals(change.getChangedConfigs(), Set.of());
    assertEquals(change.getClusterConfigs(), Map.of());
  }

  @Test
  public void testOpaqueExternalReferenceDoesNotResetExistingAccountingValue() {
    String prefix = "pinot.server.query.accounting.";
    Map<String, String> configs = Map.of(
        prefix + "sleep.ms", "${sys:pinot.test.sleep.ms}",
        prefix + "oom.enable.killing.query", "true");

    ThreadAccountantUtils.AccountingConfigChange replay = ThreadAccountantUtils.filterAccountingConfigChange(
        configs.keySet(), configs, InstanceType.SERVER);
    ThreadAccountantUtils.AccountingConfigChange later = ThreadAccountantUtils.filterAccountingConfigChange(
        Set.of(prefix + "oom.enable.killing.query"), configs, InstanceType.SERVER);

    assertEquals(replay.getChangedConfigs(), Set.of("oom.enable.killing.query"));
    assertEquals(later.getChangedConfigs(), Set.of("oom.enable.killing.query"));

    ThreadAccountantUtils.AccountingConfigChange changedToExternal = ThreadAccountantUtils.filterAccountingConfigChange(
        Set.of(prefix + "sleep.ms"), configs, InstanceType.SERVER);
    assertEquals(changedToExternal.getChangedConfigs(), Set.of());
  }
}
