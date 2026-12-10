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
package org.apache.pinot.common.utils.helix;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.version.PinotVersion;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.utils.CommonConstants;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class HelixHelperTest {

  @Test
  public void testUpdateHostName() {
    String instanceId = "Server_myInstance";
    InstanceConfig instanceConfig = new InstanceConfig(instanceId);
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertNull(instanceConfig.getHostName());
    assertNull(instanceConfig.getPort());

    assertTrue(HelixHelper.updateHostnamePort(instanceConfig, "myHost", 1234));
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost");
    assertEquals(instanceConfig.getPort(), "1234");

    assertTrue(HelixHelper.updateHostnamePort(instanceConfig, "myHost2", 1234));
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost2");
    assertEquals(instanceConfig.getPort(), "1234");

    assertTrue(HelixHelper.updateHostnamePort(instanceConfig, "myHost2", 2345));
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost2");
    assertEquals(instanceConfig.getPort(), "2345");

    assertFalse(HelixHelper.updateHostnamePort(instanceConfig, "myHost2", 2345));
    assertEquals(instanceConfig.getInstanceName(), instanceId);
    assertEquals(instanceConfig.getHostName(), "myHost2");
    assertEquals(instanceConfig.getPort(), "2345");
  }

  @Test
  public void testAddDefaultTags() {
    String instanceId = "Server_myInstance";
    InstanceConfig instanceConfig = new InstanceConfig(instanceId);
    List<String> defaultTags = Arrays.asList("tag1", "tag2");
    assertTrue(HelixHelper.addDefaultTags(instanceConfig, () -> defaultTags));
    assertEquals(instanceConfig.getTags(), defaultTags);

    assertFalse(HelixHelper.addDefaultTags(instanceConfig, () -> defaultTags));
    assertEquals(instanceConfig.getTags(), defaultTags);

    List<String> otherTags = Arrays.asList("tag3", "tag4");
    assertFalse(HelixHelper.addDefaultTags(instanceConfig, () -> otherTags));
    assertEquals(instanceConfig.getTags(), defaultTags);
  }

  @Test
  public void testRemoveDisabledPartitions() {
    String instanceId = "Server_myInstance";
    InstanceConfig instanceConfig = new InstanceConfig(instanceId);
    assertTrue(instanceConfig.getDisabledPartitionsMap().isEmpty());
    assertFalse(HelixHelper.removeDisabledPartitions(instanceConfig));

    instanceConfig.setInstanceEnabledForPartition("myResource", "myPartition", false);
    assertFalse(instanceConfig.getDisabledPartitionsMap().isEmpty());
    assertTrue(HelixHelper.removeDisabledPartitions(instanceConfig));
    assertTrue(instanceConfig.getDisabledPartitionsMap().isEmpty());
  }

  @Test
  public void testUpdateCapabilities() {
    InstanceCapability serverCapability = new InstanceCapability("TEST_SERVER_CAPABILITY", InstanceType.SERVER, 2);
    InstanceCapability brokerCapability = new InstanceCapability("TEST_BROKER_CAPABILITY", InstanceType.BROKER, 1);
    List<InstanceCapability> capabilities = List.of(serverCapability, brokerCapability);
    InstanceConfig instanceConfig = new InstanceConfig("Server_localhost_1234");
    // One call also writes the simple field pinotVersion.
    assertTrue(HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, capabilities));
    // Only the capabilities of the instance type, and the version stamp.
    Map<String, String> expected = Map.of("TEST_SERVER_CAPABILITY", "2",
        CommonConstants.Helix.Instance.CAPABILITIES_PINOT_VERSION_KEY, PinotVersion.VERSION);
    Map<String, String> mapField =
        instanceConfig.getRecord().getMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY);
    assertEquals(mapField, expected);
    // The stamp is the version in the simple field pinotVersion, so a reader uses the capabilities.
    assertEquals(mapField.get(CommonConstants.Helix.Instance.CAPABILITIES_PINOT_VERSION_KEY),
        instanceConfig.getRecord().getSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY));
    assertEquals(InstanceCapabilityTracker.readRevisions(instanceConfig.getRecord()),
        Map.of("TEST_SERVER_CAPABILITY", 2));
    // Writing the same capabilities again does not change the instance config.
    assertFalse(HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, capabilities));

    // An older revision is replaced by the current one.
    instanceConfig.getRecord().setMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY,
        Map.of("TEST_SERVER_CAPABILITY", "1", CommonConstants.Helix.Instance.CAPABILITIES_PINOT_VERSION_KEY,
            PinotVersion.VERSION));
    assertTrue(HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, capabilities));
    assertEquals(instanceConfig.getRecord().getMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY), expected);

    // Capabilities written by another version get the stamp of this version.
    instanceConfig.getRecord().setMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY,
        Map.of("TEST_SERVER_CAPABILITY", "2", CommonConstants.Helix.Instance.CAPABILITIES_PINOT_VERSION_KEY, "0.0.1"));
    assertTrue(HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, capabilities));
    assertEquals(instanceConfig.getRecord().getMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY), expected);

    // Without capabilities for the instance type, the map holds only the version stamp.
    InstanceConfig minionConfig = new InstanceConfig("Minion_localhost_1234");
    assertTrue(HelixHelper.updateCapabilities(minionConfig, InstanceType.MINION, capabilities));
    assertEquals(minionConfig.getRecord().getMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY),
        Map.of(CommonConstants.Helix.Instance.CAPABILITIES_PINOT_VERSION_KEY, PinotVersion.VERSION));

    // Two capabilities with the same name are a definition error.
    List<InstanceCapability> duplicates =
        List.of(serverCapability, new InstanceCapability("TEST_SERVER_CAPABILITY", InstanceType.SERVER, 3));
    assertThrows(IllegalStateException.class,
        () -> HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, duplicates));
    // Also across instance types, and before the instance config changes.
    InstanceConfig newConfig = new InstanceConfig("Server_localhost_5678");
    List<InstanceCapability> crossTypeDuplicates =
        List.of(serverCapability, new InstanceCapability("TEST_SERVER_CAPABILITY", InstanceType.BROKER, 1));
    assertThrows(IllegalStateException.class,
        () -> HelixHelper.updateCapabilities(newConfig, InstanceType.SERVER, crossTypeDuplicates));
    assertNull(newConfig.getRecord().getSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY));
    assertNull(newConfig.getRecord().getMapField(CommonConstants.Helix.Instance.CAPABILITIES_KEY));

    // The simple field pinotVersion of another version is replaced, so the stamp matches it.
    instanceConfig.getRecord().setSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY, "0.0.1");
    assertTrue(HelixHelper.updateCapabilities(instanceConfig, InstanceType.SERVER, capabilities));
    assertEquals(instanceConfig.getRecord().getSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY),
        PinotVersion.VERSION);
  }
}
