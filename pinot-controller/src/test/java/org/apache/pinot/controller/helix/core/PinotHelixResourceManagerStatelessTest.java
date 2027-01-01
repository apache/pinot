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
package org.apache.pinot.controller.helix.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.BiMap;
import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixAdmin;
import org.apache.helix.PropertyPathBuilder;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.strategy.CrushEdRebalanceStrategy;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.MasterSlaveSMD;
import org.apache.helix.store.zk.AutoFallbackPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordSerializer;
import org.apache.helix.zookeeper.impl.client.ZkClient;
import org.apache.helix.zookeeper.zkclient.exception.ZkBadVersionException;
import org.apache.pinot.common.assignment.PartitionAssignmentUtils;
import org.apache.pinot.common.exception.InvalidConfigException;
import org.apache.pinot.common.exception.SchemaBackwardIncompatibleException;
import org.apache.pinot.common.exception.TableConfigVersionMismatchException;
import org.apache.pinot.common.exception.TableNotFoundException;
import org.apache.pinot.common.lineage.LineageEntryState;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.lineage.SegmentLineageAccessHelper;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.restlet.resources.EndReplaceSegmentsRequest;
import org.apache.pinot.common.tier.TierFactory;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.config.InstanceUtils;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.common.utils.config.TagNameUtils;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.common.utils.helix.LeadControllerUtils;
import org.apache.pinot.common.utils.helix.ZkMultiWriteBuilder;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.InvalidTableConfigException;
import org.apache.pinot.controller.api.resources.InstanceInfo;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.controller.utils.SegmentMetadataMockUtils;
import org.apache.pinot.core.common.MinionConstants;
import org.apache.pinot.core.realtime.impl.fakestream.FakeStreamConfigUtils;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.spi.config.instance.Instance;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TagOverrideConfig;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.config.table.TierConfig;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.config.tenant.Tenant;
import org.apache.pinot.spi.config.tenant.TenantRole;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.PartitionGroupMetadata;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamMetadata;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.CommonConstants.Segment;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.apache.zookeeper.data.Stat;
import org.joda.time.DateTimeZone;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.DateTimeFormatterBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


@Test(groups = "stateless")
public class PinotHelixResourceManagerStatelessTest extends ControllerTest {
  private static final int NUM_BROKER_INSTANCES = 3;
  private static final int NUM_OFFLINE_SERVER_INSTANCES = 2;
  private static final int NUM_REALTIME_SERVER_INSTANCES = 2;
  private static final int NUM_SERVER_INSTANCES = NUM_OFFLINE_SERVER_INSTANCES + NUM_REALTIME_SERVER_INSTANCES;
  private static final String BROKER_TENANT_NAME = "brokerTenant";
  private static final String SERVER_TENANT_NAME = "serverTenant";
  private static final String SERVER_NAME_TAGGED = "Server_localhost_0";

  private static final String RAW_TABLE_NAME = "testTable";
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(RAW_TABLE_NAME);
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    properties.put(ControllerConf.CLUSTER_TENANT_ISOLATION_ENABLE, false);
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    startZk();
    startController();

    addFakeBrokerInstancesToAutoJoinHelixCluster(NUM_BROKER_INSTANCES, false);
    addFakeServerInstancesToAutoJoinHelixCluster(NUM_SERVER_INSTANCES, false);

    resetBrokerTags();
    resetServerTags();
    addDummySchema(RAW_TABLE_NAME);
  }

  private void untagBrokers() {
    for (String brokerInstance : _helixResourceManager.getAllInstancesForBrokerTenant(BROKER_TENANT_NAME)) {
      _helixResourceManager.updateInstanceTags(brokerInstance, Helix.UNTAGGED_BROKER_INSTANCE, false);
    }
  }

  private void resetBrokerTags() {
    untagBrokers();
    assertEquals(_helixResourceManager.getOnlineUnTaggedBrokerInstanceList().size(), NUM_BROKER_INSTANCES);
    Tenant brokerTenant = new Tenant(TenantRole.BROKER, BROKER_TENANT_NAME, NUM_BROKER_INSTANCES, 0, 0);
    _helixResourceManager.createBrokerTenant(brokerTenant);
    assertEquals(_helixResourceManager.getOnlineUnTaggedBrokerInstanceList().size(), 0);
  }

  private void untagServers() {
    for (String serverInstance : _helixResourceManager.getAllInstancesForServerTenant(SERVER_TENANT_NAME)) {
      _helixResourceManager.updateInstanceTags(serverInstance, Helix.UNTAGGED_SERVER_INSTANCE, false);
    }
  }

  private void resetServerTags() {
    untagServers();
    assertEquals(_helixResourceManager.getOnlineUnTaggedServerInstanceList().size(), NUM_SERVER_INSTANCES);
    Tenant serverTenant =
        new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_SERVER_INSTANCES, NUM_OFFLINE_SERVER_INSTANCES,
            NUM_REALTIME_SERVER_INSTANCES);
    _helixResourceManager.createServerTenant(serverTenant);
    assertEquals(_helixResourceManager.getOnlineUnTaggedServerInstanceList().size(), 0);
  }

  @Test
  public void testGetInstancesByTag() {
    List<String> controllersByTag = _helixResourceManager.getAllInstancesWithTag("controller");
    List<InstanceConfig> controllerConfigs = _helixResourceManager.getAllControllerInstanceConfigs();

    assertEquals(controllersByTag.size(), controllerConfigs.size());
    for (InstanceConfig c : controllerConfigs) {
      assertTrue(controllersByTag.contains(c.getInstanceName()));
    }
  }

  @Test
  public void testGetDataInstanceAdminEndpoints()
      throws Exception {
    Set<String> servers = _helixResourceManager.getAllInstancesForServerTenant(SERVER_TENANT_NAME);

    BiMap<String, String> adminEndpoints = _helixResourceManager.getDataInstanceAdminEndpoints(servers);
    assertEquals(adminEndpoints.size(), NUM_SERVER_INSTANCES);
    for (Map.Entry<String, String> entry : adminEndpoints.entrySet()) {
      String key = entry.getKey();
      int port = Server.DEFAULT_ADMIN_API_PORT + Integer.parseInt(key.substring("Server_localhost_".length()));
      // ports are random generated
      assertTrue(port > 0);
    }

    // Add a new server
    String serverName = "Server_localhost_" + NUM_SERVER_INSTANCES;
    Instance instance = new Instance("localhost", NUM_SERVER_INSTANCES, InstanceType.SERVER,
        List.of(Helix.UNTAGGED_SERVER_INSTANCE), null, 0, 12345, 0, 0, false);
    _helixResourceManager.addInstance(instance, false);
    adminEndpoints = _helixResourceManager.getDataInstanceAdminEndpoints(Set.of(serverName));
    assertEquals(adminEndpoints.size(), 1);
    assertEquals(adminEndpoints.get(serverName), "http://localhost:12345");

    // Modify the admin port for the new added server
    instance = new Instance("localhost", NUM_SERVER_INSTANCES, InstanceType.SERVER,
        List.of(Helix.UNTAGGED_SERVER_INSTANCE), null, 0, 23456, 0, 0, false);
    _helixResourceManager.updateInstance(serverName, instance, false);
    // Admin endpoint is updated through the instance config change callback, which happens asynchronously
    TestUtils.waitForCondition(aVoid -> {
      try {
        BiMap<String, String> endpoints =
            _helixResourceManager.getDataInstanceAdminEndpoints(Set.of(serverName));
        assertEquals(endpoints.size(), 1);
        return endpoints.get(serverName).equals("http://localhost:23456");
      } catch (InvalidConfigException e) {
        throw new RuntimeException(e);
      }
    }, 60_000L, "Failed to update the admin port");

    // Remove the new added server
    assertTrue(_helixResourceManager.dropInstance(serverName).isSuccessful());
    TestUtils.waitForCondition(aVoid -> {
      try {
        _helixResourceManager.getDataInstanceAdminEndpoints(Set.of(serverName));
        return false;
      } catch (InvalidConfigException e) {
        return true;
      }
    }, 60_000L, "Failed to remove the admin endpoint");
  }

  @Test
  public void testAddRemoveInstance() {
    Set<String> serverInstances = _helixResourceManager.getAllInstancesForServerTenant(SERVER_TENANT_NAME);
    for (String instanceName : serverInstances) {
      InstanceConfig instanceConfig = _helixResourceManager.getHelixInstanceConfig(instanceName);
      assertNotNull(instanceConfig);
      assertEquals(instanceConfig.getHostName(), "Server_localhost");
      assertEquals(instanceConfig.getPort(), instanceName.substring("Server_localhost_".length()));
    }

    // Add a new instance
    String instanceName = "Server_localhost_" + NUM_SERVER_INSTANCES;
    List<String> allInstances = _helixResourceManager.getAllInstances();
    assertFalse(allInstances.contains(instanceName));
    List<String> allLiveInstances = _helixResourceManager.getAllLiveInstances();
    assertFalse(allLiveInstances.contains(instanceName));

    Instance instance = new Instance("localhost", NUM_SERVER_INSTANCES, InstanceType.SERVER,
        List.of(Helix.UNTAGGED_SERVER_INSTANCE), null, 0, 0, 0, 0, false);
    _helixResourceManager.addInstance(instance, false);
    allInstances = _helixResourceManager.getAllInstances();
    assertTrue(allInstances.contains(instanceName));

    // An instance in the partition assignment of a table cannot be dropped, although it hosts no segment
    String tableNameWithType = "partitionPinnedTable_OFFLINE";
    IdealState idealState = new IdealState(tableNameWithType);
    idealState.setStateModelDefRef("OnlineOffline");
    idealState.setRebalanceMode(IdealState.RebalanceMode.CUSTOMIZED);
    idealState.setReplicas("1");
    idealState.setNumPartitions(0);
    PartitionAssignmentUtils.setInstances(idealState, 0, List.of(instanceName));
    _helixAdmin.addResource(getHelixClusterName(), tableNameWithType, idealState);
    try {
      assertFalse(_helixResourceManager.instanceDropSafetyCheck(instanceName).isSafe());
      assertFalse(_helixResourceManager.dropInstance(instanceName).isSuccessful());
    } finally {
      _helixAdmin.dropResource(getHelixClusterName(), tableNameWithType);
    }

    // Remove the added instance
    assertTrue(_helixResourceManager.dropInstance(instanceName).isSuccessful());
    allInstances = _helixResourceManager.getAllInstances();
    assertFalse(allInstances.contains(instanceName));
    allLiveInstances = _helixResourceManager.getAllLiveInstances();
    assertFalse(allLiveInstances.contains(instanceName));
  }

  @Test
  public void testUpdateBrokerResource()
      throws Exception {
    // Create broker tenant on 2 brokers
    untagBrokers();
    Tenant brokerTenant = new Tenant(TenantRole.BROKER, BROKER_TENANT_NAME, 2, 0, 0);
    _helixResourceManager.createBrokerTenant(brokerTenant);

    String brokerTag = TagNameUtils.getBrokerTagForTenant(BROKER_TENANT_NAME);
    List<InstanceConfig> instanceConfigs = HelixHelper.getInstanceConfigs(_helixManager);
    List<String> taggedBrokers = HelixHelper.getInstancesWithTag(instanceConfigs, brokerTag);
    assertEquals(taggedBrokers.size(), 2);
    List<String> untaggedBrokers = HelixHelper.getInstancesWithTag(instanceConfigs, Helix.UNTAGGED_BROKER_INSTANCE);
    assertEquals(untaggedBrokers.size(), 1);

    // Add a table
    addDummySchema(RAW_TABLE_NAME);
    TableConfig offlineTableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(offlineTableConfig.getTableName());
    _helixResourceManager.addTable(offlineTableConfig);
    checkBrokerResource(taggedBrokers);

    // Untag a tagged broker with instance update
    String brokerToUntag = taggedBrokers.remove(ThreadLocalRandom.current().nextInt(taggedBrokers.size()));
    Instance instance =
        new Instance("localhost", brokerToUntag.charAt(brokerToUntag.length() - 1) - '0', InstanceType.BROKER,
            List.of(Helix.UNTAGGED_BROKER_INSTANCE), null, 0, 0, 0, 0, false);
    assertTrue(_helixResourceManager.updateInstance(brokerToUntag, instance, true).isSuccessful());
    untaggedBrokers.add(brokerToUntag);
    checkBrokerResource(taggedBrokers);

    // Tag an untagged broker with tags update
    String brokerToTag = untaggedBrokers.remove(ThreadLocalRandom.current().nextInt(untaggedBrokers.size()));
    assertTrue(_helixResourceManager.updateInstanceTags(brokerToTag, brokerTag, true).isSuccessful());
    taggedBrokers.add(brokerToTag);
    checkBrokerResource(taggedBrokers);

    // Add a new broker instance
    Instance newBrokerInstance =
        new Instance("localhost", 3, InstanceType.BROKER, List.of(brokerTag), null, 0, 0, 0, 0,
            false);
    assertTrue(_helixResourceManager.addInstance(newBrokerInstance, true).isSuccessful());
    String newBrokerId = InstanceUtils.getHelixInstanceId(newBrokerInstance);
    taggedBrokers.add(newBrokerId);
    checkBrokerResource(taggedBrokers);

    // Untag the new broker and update the broker resource
    assertTrue(
        _helixResourceManager.updateInstanceTags(newBrokerId, Helix.UNTAGGED_BROKER_INSTANCE, false).isSuccessful());
    assertTrue(_helixResourceManager.updateBrokerResource(newBrokerId).isSuccessful());
    taggedBrokers.remove(taggedBrokers.size() - 1);
    checkBrokerResource(taggedBrokers);

    // Drop the new broker and delete the table
    assertTrue(_helixResourceManager.dropInstance(newBrokerId).isSuccessful());
    _helixResourceManager.deleteOfflineTable(OFFLINE_TABLE_NAME);
    IdealState brokerResource = HelixHelper.getBrokerIdealStates(_helixAdmin, _clusterName);
    assertTrue(brokerResource.getPartitionSet().isEmpty());

    resetBrokerTags();
  }

  /// Verifies that when a new broker is added with the same tenant as a logical table,
  /// the broker resource ideal state is updated for the logical table partition (Issue #15751).
  @Test
  public void testUpdateBrokerResourceWithLogicalTable()
      throws Exception {
    untagBrokers();
    Tenant brokerTenant = new Tenant(TenantRole.BROKER, BROKER_TENANT_NAME, 2, 0, 0);
    _helixResourceManager.createBrokerTenant(brokerTenant);

    String brokerTag = TagNameUtils.getBrokerTagForTenant(BROKER_TENANT_NAME);
    List<InstanceConfig> instanceConfigs = HelixHelper.getInstanceConfigs(_helixManager);
    List<String> taggedBrokers = HelixHelper.getInstancesWithTag(instanceConfigs, brokerTag);
    assertEquals(taggedBrokers.size(), 2);

    // Add physical tables (offline + realtime) via manager with test tenants, then logical table
    addDummySchema(RAW_TABLE_NAME);
    TableConfig offlineTableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(offlineTableConfig.getTableName());
    _helixResourceManager.addTable(offlineTableConfig);
    waitForEVToDisappear(REALTIME_TABLE_NAME);
    TableConfig realtimeTableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME)
            .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap()).build();
    _helixResourceManager.addTable(realtimeTableConfig);
    List<String> physicalTableNamesWithType = List.of(OFFLINE_TABLE_NAME, REALTIME_TABLE_NAME);
    String logicalTableName = "test_logical_table";
    addDummySchema(logicalTableName);
    LogicalTableConfig logicalTableConfig =
        ControllerTest.getDummyLogicalTableConfig(logicalTableName, physicalTableNamesWithType, BROKER_TENANT_NAME);
    _helixResourceManager.addLogicalTableConfig(logicalTableConfig);

    IdealState brokerResource = HelixHelper.getBrokerIdealStates(_helixAdmin, _clusterName);
    assertTrue(brokerResource.getPartitionSet().contains(logicalTableName));
    checkBrokerResourceForPartition(logicalTableName, taggedBrokers);

    // Add a new broker instance with same tenant; verify add-broker path updates logical table partition
    Instance newBrokerInstance =
        new Instance("localhost", 3, InstanceType.BROKER, List.of(brokerTag), null, 0, 0, 0, 0,
            false);
    assertTrue(_helixResourceManager.addInstance(newBrokerInstance, true).isSuccessful());
    String newBrokerId = InstanceUtils.getHelixInstanceId(newBrokerInstance);
    List<String> taggedBrokersAfterAdd = new ArrayList<>(taggedBrokers);
    taggedBrokersAfterAdd.add(newBrokerId);

    checkBrokerResourceForPartition(logicalTableName, taggedBrokersAfterAdd);

    // Cleanup
    _helixResourceManager.deleteLogicalTableConfig(logicalTableName);
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
    _helixResourceManager.deleteRealtimeTable(RAW_TABLE_NAME);
    assertTrue(_helixResourceManager.dropInstance(newBrokerId).isSuccessful());
    resetBrokerTags();
  }

  private void checkBrokerResource(List<String> expectedBrokers) {
    IdealState brokerResource = HelixHelper.getBrokerIdealStates(_helixAdmin, _clusterName);
    assertEquals(brokerResource.getPartitionSet().size(), 1);
    Map<String, String> instanceStateMap = brokerResource.getInstanceStateMap(OFFLINE_TABLE_NAME);
    assertEquals(instanceStateMap.keySet(), new HashSet<>(expectedBrokers));
  }

  private void checkBrokerResourceForPartition(String partitionName, List<String> expectedBrokers) {
    IdealState brokerResource = HelixHelper.getBrokerIdealStates(_helixAdmin, _clusterName);
    assertTrue(brokerResource.getPartitionSet().contains(partitionName),
        "Broker resource should contain partition: " + partitionName);
    Map<String, String> instanceStateMap = brokerResource.getInstanceStateMap(partitionName);
    assertEquals(instanceStateMap.keySet(), new HashSet<>(expectedBrokers),
        "Broker set for partition " + partitionName + " should match expected");
  }

  @Test
  public void testRebuildBrokerResourceFromHelixTags()
      throws Exception {
    // Create the table
    addDummySchema(RAW_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    // Untag all Brokers assigned to broker tenant
    untagBrokers();
    assertEquals(_helixResourceManager.getOnlineUnTaggedBrokerInstanceList().size(), NUM_BROKER_INSTANCES);

    // Rebuilding the broker tenant should update the ideal state size
    PinotResourceManagerResponse response =
        _helixResourceManager.rebuildBrokerResourceFromHelixTags(OFFLINE_TABLE_NAME);
    assertTrue(response.isSuccessful());
    IdealState idealState = _helixAdmin.getResourceIdealState(_clusterName, Helix.BROKER_RESOURCE_INSTANCE);
    assertTrue(idealState.getInstanceStateMap(OFFLINE_TABLE_NAME).isEmpty());

    // Create broker tenant on Brokers
    Tenant brokerTenant = new Tenant(TenantRole.BROKER, BROKER_TENANT_NAME, NUM_BROKER_INSTANCES, 0, 0);
    response = _helixResourceManager.createBrokerTenant(brokerTenant);
    assertTrue(response.isSuccessful());

    // Rebuilding the broker tenant should update the ideal state size
    response = _helixResourceManager.rebuildBrokerResourceFromHelixTags(OFFLINE_TABLE_NAME);
    assertTrue(response.isSuccessful());
    idealState = _helixAdmin.getResourceIdealState(_clusterName, Helix.BROKER_RESOURCE_INSTANCE);
    assertEquals(idealState.getInstanceStateMap(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Delete the table
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);

    // Reset the brokers
    resetBrokerTags();
  }

  @Test
  public void testGetLiveBrokers()
      throws Exception {
    // Create the OFFLINE table
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);
    waitForTableOnlineInBrokerResourceEV(OFFLINE_TABLE_NAME);

    // Test retrieving the live brokers for table
    List<String> liveBrokersForTable = _helixResourceManager.getLiveBrokersForTable(OFFLINE_TABLE_NAME);
    assertEquals(liveBrokersForTable.size(), 3);
    for (String broker : liveBrokersForTable) {
      assertTrue(broker.startsWith("Broker_localhost"));
    }

    // Test retrieving the live brokers for table without table-type suffix
    liveBrokersForTable = _helixResourceManager.getLiveBrokersForTable(RAW_TABLE_NAME);
    assertEquals(liveBrokersForTable.size(), 3);

    // Test retrieving the live brokers for table with non-existent table-type
    assertThrows(TableNotFoundException.class, () -> _helixResourceManager.getLiveBrokersForTable(REALTIME_TABLE_NAME));

    // Test retrieving table to live brokers mapping
    Map<String, List<InstanceInfo>> tableToLiveBrokersMapping = _helixResourceManager.getTableToLiveBrokersMapping();
    assertEquals(tableToLiveBrokersMapping.size(), 1);
    assertEquals(tableToLiveBrokersMapping.get(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Create the REALTIME table
    addDummySchema(RAW_TABLE_NAME);
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME)
            .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap()).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);
    waitForTableOnlineInBrokerResourceEV(REALTIME_TABLE_NAME);

    // Test retrieving the live brokers for table without table-type suffix
    liveBrokersForTable = _helixResourceManager.getLiveBrokersForTable(RAW_TABLE_NAME);
    assertEquals(liveBrokersForTable.size(), 3);

    // Test retrieving the live brokers for table with table-type suffix
    liveBrokersForTable = _helixResourceManager.getLiveBrokersForTable(REALTIME_TABLE_NAME);
    assertEquals(liveBrokersForTable.size(), 3);

    // Test retrieving table to live brokers mapping
    tableToLiveBrokersMapping = _helixResourceManager.getTableToLiveBrokersMapping();
    assertEquals(tableToLiveBrokersMapping.size(), 2);
    assertEquals(tableToLiveBrokersMapping.get(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);
    assertEquals(tableToLiveBrokersMapping.get(REALTIME_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Test retrieving the live brokers with non-existent table
    assertThrows(TableNotFoundException.class, () -> _helixResourceManager.getLiveBrokersForTable("fake"));
    assertThrows(TableNotFoundException.class, () -> _helixResourceManager.getLiveBrokersForTable("fake_OFFLINE"));
    assertThrows(TableNotFoundException.class, () -> _helixResourceManager.getLiveBrokersForTable("fake_REALTIME"));

    // Test retrieving table name to live broker mapping for table without type suffix
    Map<String, List<InstanceInfo>> rawTableToLiveBrokersMapping =
        _helixResourceManager.getTableToLiveBrokersMapping(null, List.of(RAW_TABLE_NAME));
    assertEquals(rawTableToLiveBrokersMapping.size(), 2);
    assertEquals(rawTableToLiveBrokersMapping.get(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);
    assertEquals(rawTableToLiveBrokersMapping.get(REALTIME_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Test retrieving table names list to live broker mapping for each table without type suffix
    Map<String, List<InstanceInfo>> tablesListToLiveBrokersMapping =
        _helixResourceManager.getTableToLiveBrokersMapping(List.of(OFFLINE_TABLE_NAME, REALTIME_TABLE_NAME));
    assertEquals(tablesListToLiveBrokersMapping.size(), 2);
    assertEquals(tablesListToLiveBrokersMapping.get(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);
    assertEquals(tablesListToLiveBrokersMapping.get(REALTIME_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Test retrieving table name to live broker mapping for table with type suffix
    Map<String, List<InstanceInfo>> offlineTableToLiveBrokersMapping =
        _helixResourceManager.getTableToLiveBrokersMapping(List.of(OFFLINE_TABLE_NAME));
    assertEquals(offlineTableToLiveBrokersMapping.size(), 1);
    assertEquals(offlineTableToLiveBrokersMapping.get(OFFLINE_TABLE_NAME).size(), NUM_BROKER_INSTANCES);

    // Test that default value behaves the same as empty for optional argument
    tableToLiveBrokersMapping = _helixResourceManager.getTableToLiveBrokersMapping();
    assertEquals(tableToLiveBrokersMapping.size(), 2);

    // Delete the tables
    _helixResourceManager.deleteRealtimeTable(RAW_TABLE_NAME);
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
    deleteSchema(RAW_TABLE_NAME);

    // Wait for tables being dropped from the broker resource external view
    TestUtils.waitForCondition(aVoid -> {
      ExternalView externalView = _helixAdmin.getResourceExternalView(_clusterName, Helix.BROKER_RESOURCE_INSTANCE);
      return externalView.getStateMap(OFFLINE_TABLE_NAME) == null
          && externalView.getStateMap(REALTIME_TABLE_NAME) == null;
    }, 60_000L, "Failed to get all brokers DROPPED");
  }

  private void waitForTableOnlineInBrokerResourceEV(String tableNameWithType) {
    TestUtils.waitForCondition(aVoid -> {
      ExternalView externalView = _helixAdmin.getResourceExternalView(_clusterName, Helix.BROKER_RESOURCE_INSTANCE);
      Map<String, String> stateMap = externalView.getStateMap(tableNameWithType);
      if (stateMap == null) {
        return false;
      }
      int numOnlineBrokers = 0;
      for (String state : stateMap.values()) {
        if (state.equals(Helix.StateModel.BrokerResourceStateModel.ONLINE)) {
          numOnlineBrokers++;
        }
      }
      return numOnlineBrokers == NUM_BROKER_INSTANCES;
    }, 60_000L, "Failed to get all brokers ONLINE");
  }

  @Test
  public void testRetrieveSegmentZKMetadata() {
    // Test retrieving OFFLINE segment ZK metadata
    {
      String segmentName = "testSegment";
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentZKMetadata);
      List<SegmentZKMetadata> retrievedSegmentsZKMetadata =
          _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
      SegmentZKMetadata retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
      assertEquals(retrievedSegmentZKMetadata.getSegmentName(), segmentName);
      assertEquals(retrievedSegmentsZKMetadata.size(), 1);
      assertTrue(ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentName));
      assertTrue(_helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME).isEmpty());
    }

    // Test retrieving REALTIME segment ZK metadata
    {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, System.currentTimeMillis()).getSegmentName();
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      segmentZKMetadata.setStatus(Segment.Realtime.Status.DONE);
      ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REALTIME_TABLE_NAME, segmentZKMetadata);
      List<SegmentZKMetadata> retrievedSegmentsZKMetadata =
          _helixResourceManager.getSegmentsZKMetadata(REALTIME_TABLE_NAME);
      SegmentZKMetadata retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
      assertEquals(retrievedSegmentZKMetadata.getSegmentName(), segmentName);
      assertEquals(segmentZKMetadata.getStatus(), Segment.Realtime.Status.DONE);
      assertEquals(retrievedSegmentsZKMetadata.size(), 1);
      assertTrue(ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, REALTIME_TABLE_NAME, segmentName));
      assertTrue(_helixResourceManager.getSegmentsZKMetadata(REALTIME_TABLE_NAME).isEmpty());
    }
  }

  /// Pins the contract [org.apache.pinot.controller.helix.SegmentStatusChecker] depends on: the batched read returns
  /// the metadata and the znode [Stat] index-aligned with the requested segment names, with `null` in both for a
  /// segment that has no ZK metadata.
  @Test
  public void testRetrieveSegmentsZKMetadataBatched() {
    long beforeMs = System.currentTimeMillis();
    List<String> segmentNames = List.of("testSegment0", "testSegment1", "testSegment2");
    // Write ZK metadata for the first and last segment only, leaving a gap in the middle
    for (String segmentName : List.of("testSegment0", "testSegment2")) {
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      segmentZKMetadata.setSizeInBytes(segmentName.hashCode());
      ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentZKMetadata);
    }

    try {
      List<Stat> stats = new ArrayList<>();
      List<SegmentZKMetadata> segmentsZKMetadata =
          _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME, segmentNames, stats);

      // Both lists must line up with the requested names, so that the gap does not shift the entries after it
      assertEquals(segmentsZKMetadata.size(), 3);
      assertEquals(stats.size(), 3);
      for (int i : new int[]{0, 2}) {
        String segmentName = segmentNames.get(i);
        assertNotNull(segmentsZKMetadata.get(i), segmentName);
        assertEquals(segmentsZKMetadata.get(i).getSegmentName(), segmentName);
        assertEquals(segmentsZKMetadata.get(i).getSizeInBytes(), segmentName.hashCode());
        // A real znode mtime, not a default or the metadata's own creation time
        assertNotNull(stats.get(i), segmentName);
        assertTrue(stats.get(i).getMtime() >= beforeMs,
            segmentName + " mtime: " + stats.get(i).getMtime() + " < " + beforeMs);
      }
      assertNull(segmentsZKMetadata.get(1));
      assertNull(stats.get(1));

      // The stats are optional
      assertEquals(
          _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME, segmentNames, null).size(), 3);
    } finally {
      for (String segmentName : List.of("testSegment0", "testSegment2")) {
        ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentName);
      }
    }
  }

  @Test
  public void testUpdateSchemaDateTime() {
    String segmentName = "testSegment";
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);

    long currentTimeMs = System.currentTimeMillis();
    DateTimeFormatter dateTimeFormatter =
        new DateTimeFormatterBuilder().appendPattern("yyyy-MM-dd'T'HH:mm:ss.SSS").toFormatter();
    segmentZKMetadata.setRawStartTime(dateTimeFormatter.withZone(DateTimeZone.UTC).print(currentTimeMs));
    segmentZKMetadata.setRawEndTime(dateTimeFormatter.withZone(DateTimeZone.UTC).print(currentTimeMs));
    segmentZKMetadata.setTimeUnit(TimeUnit.MILLISECONDS);
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentZKMetadata);
    List<SegmentZKMetadata> retrievedSegmentsZKMetadata =
        _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    assertEquals(retrievedSegmentsZKMetadata.size(), 1);
    SegmentZKMetadata retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertEquals(retrievedSegmentZKMetadata.getSegmentName(), segmentName);
    assertEquals(retrievedSegmentZKMetadata.getStartTimeMs(), -1);
    assertEquals(retrievedSegmentZKMetadata.getEndTimeMs(), -1);

    DateTimeFieldSpec timeColumnFieldSpec =
        new DateTimeFieldSpec("timestamp", FieldSpec.DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd'T'HH:mm:ss.SSS",
            "1:MILLISECONDS");
    _helixResourceManager.updateSegmentsZKTimeInterval(OFFLINE_TABLE_NAME, timeColumnFieldSpec);
    retrievedSegmentsZKMetadata = _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    assertEquals(retrievedSegmentsZKMetadata.size(), 1);
    retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertEquals(retrievedSegmentZKMetadata.getSegmentName(), segmentName);
    assertEquals(retrievedSegmentZKMetadata.getStartTimeMs(), currentTimeMs);
    assertEquals(retrievedSegmentZKMetadata.getEndTimeMs(), currentTimeMs);

    assertTrue(ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segmentName));
    assertTrue(_helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME).isEmpty());
  }

  @Test
  void testRetrieveTenantNames() {
    // Create broker tenant on 1 Broker
    untagBrokers();
    Tenant brokerTenant = new Tenant(TenantRole.BROKER, BROKER_TENANT_NAME, 1, 0, 0);
    PinotResourceManagerResponse response = _helixResourceManager.createBrokerTenant(brokerTenant);
    assertTrue(response.isSuccessful());

    // One broker tenant expected
    assertEquals(_helixResourceManager.getAllBrokerTenantNames(), Set.of(BROKER_TENANT_NAME));

    // Add an invalid tag
    String brokerInstanceName =
        _helixResourceManager.getAllInstancesForBrokerTenant(BROKER_TENANT_NAME).iterator().next();
    _helixAdmin.addInstanceTag(_clusterName, brokerInstanceName, "invalid");
    assertEquals(_helixResourceManager.getAllBrokerTenantNames(), Set.of(BROKER_TENANT_NAME));

    resetBrokerTags();
  }

  @Test
  public void testValidateTenantConfig() {
    TableConfig offlineTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();

    // Missing broker tenant
    offlineTableConfig.setTenantConfig(new TenantConfig(null, SERVER_TENANT_NAME, null));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));

    // Missing server tenant
    offlineTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, null, null));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));

    // Empty broker tag (brokerTenant_BROKER)
    untagBrokers();
    offlineTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, null));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));
    resetBrokerTags();

    // Empty server tag (serverTenant_OFFLINE)
    untagServers();
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));
    // Re-create server tenant with only OFFLINE servers
    Tenant serverTenant =
        new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_OFFLINE_SERVER_INSTANCES, NUM_OFFLINE_SERVER_INSTANCES,
            0);
    _helixResourceManager.createServerTenant(serverTenant);

    // Valid tenant config without tagOverrideConfig
    _helixResourceManager.validateTableTenantConfig(offlineTableConfig);

    // Invalid serverTag in tierConfigs
    TierConfig tierConfig = new TierConfig("myTier", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "10d", null,
        TierFactory.PINOT_SERVER_STORAGE_TYPE, "Unknown_OFFLINE", null, null);
    offlineTableConfig.setTierConfigsList(List.of(tierConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));

    // A null serverTag has no instances associated with it, so it's invalid.
    tierConfig = new TierConfig("myTier", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "10d", null,
        TierFactory.PINOT_SERVER_STORAGE_TYPE, null, null, null);
    offlineTableConfig.setTierConfigsList(List.of(tierConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(offlineTableConfig));

    // Valid serverTag in tierConfigs
    tierConfig = new TierConfig("myTier", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "10d", null,
        TierFactory.PINOT_SERVER_STORAGE_TYPE, SERVER_TENANT_NAME + "_OFFLINE", null, null);
    offlineTableConfig.setTierConfigsList(List.of(tierConfig));
    _helixResourceManager.validateTableTenantConfig(offlineTableConfig);

    TableConfig realtimeTableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();

    // Empty server tag (serverTenant_REALTIME)
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(realtimeTableConfig));

    // Incorrect CONSUMING server tag (serverTenant_BROKER)
    TagOverrideConfig tagOverrideConfig = new TagOverrideConfig(TagNameUtils.getBrokerTagForTenant(SERVER_TENANT_NAME),
        TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME));
    realtimeTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, tagOverrideConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(realtimeTableConfig));

    // Empty CONSUMING server tag (serverTenant_REALTIME)
    tagOverrideConfig = new TagOverrideConfig(TagNameUtils.getRealtimeTagForTenant(SERVER_TENANT_NAME), null);
    realtimeTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, tagOverrideConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(realtimeTableConfig));

    // Incorrect COMPLETED server tag (serverTenant_BROKER)
    tagOverrideConfig = new TagOverrideConfig(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME),
        TagNameUtils.getBrokerTagForTenant(SERVER_TENANT_NAME));
    realtimeTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, tagOverrideConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(realtimeTableConfig));

    // Empty COMPLETED server tag (serverTenant_REALTIME)
    tagOverrideConfig = new TagOverrideConfig(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME),
        TagNameUtils.getRealtimeTagForTenant(SERVER_TENANT_NAME));
    realtimeTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, tagOverrideConfig));
    assertThrows(InvalidTableConfigException.class,
        () -> _helixResourceManager.validateTableTenantConfig(realtimeTableConfig));

    // Valid tenant config with tagOverrideConfig
    tagOverrideConfig = new TagOverrideConfig(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME),
        TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME));
    realtimeTableConfig.setTenantConfig(new TenantConfig(BROKER_TENANT_NAME, SERVER_TENANT_NAME, tagOverrideConfig));
    _helixResourceManager.validateTableTenantConfig(realtimeTableConfig);

    TableConfig dimTableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).setIsDimTable(true).build();

    // Dimension table can be created when only REALTIME tenant exists
    untagServers();
    serverTenant = new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_REALTIME_SERVER_INSTANCES, 0,
        NUM_REALTIME_SERVER_INSTANCES);
    _helixResourceManager.createServerTenant(serverTenant);
    _helixResourceManager.validateTableTenantConfig(dimTableConfig);

    resetServerTags();
  }

  @Test
  public void testValidateTableTaskMinionInstanceTagConfig() {
    TableConfig realtimeTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).build();

    Map<String, String> segmentGenerationAndPushTaskConfig =
        Map.of("invalidRecordsThresholdCount", "1", "schedule", "0 */30 * ? * *", "tableMaxNumTasks", "1",
            "validDocIdsType", "SNAPSHOT");

    Map<String, String> upsertCompactionTask =
        Map.of("invalidRecordsThresholdCount", "1", "schedule", "0 */30 * ? * *", "tableMaxNumTasks", "1",
            "validDocIdsType", "SNAPSHOT", "minionInstanceTag", "minionTenant");

    Map<String, String> segmentGenerationAndPushTaskConfig2 =
        Map.of("schedule", "0 */30 * ? * *", "tableMaxNumTasks", "1", "validDocIdsType", "SNAPSHOT",
            "minionInstanceTag", "anotherMinionTenant");

    // Minion instance tag set but no minion present
    realtimeTableConfig.setTaskConfig(new TableTaskConfig(
        Map.of(MinionConstants.RealtimeToOfflineSegmentsTask.TASK_TYPE, upsertCompactionTask)));

    assertThrows(InvalidTableConfigException.class, () -> {
      try {
        _helixResourceManager.validateTableTaskMinionInstanceTagConfig(realtimeTableConfig);
      } catch (InvalidTableConfigException e) {
        assertTrue(e.getMessage().contains(
            "Failed to find minion instances with tag: minionTenant for table: testTable_REALTIME"));
        throw e;
      }
    });

    // Valid minion instance tag with instances
    addMinionInstance();
    _helixResourceManager.validateTableTaskMinionInstanceTagConfig(realtimeTableConfig);

    //Untag minion instance
    untagMinions();
    realtimeTableConfig.setTaskConfig(new TableTaskConfig(
        Map.of(MinionConstants.RealtimeToOfflineSegmentsTask.TASK_TYPE, segmentGenerationAndPushTaskConfig)));
    _helixResourceManager.validateTableTaskMinionInstanceTagConfig(realtimeTableConfig);

    realtimeTableConfig.setTaskConfig(new TableTaskConfig(
        Map.of(MinionConstants.RealtimeToOfflineSegmentsTask.TASK_TYPE, segmentGenerationAndPushTaskConfig2)));
    assertThrows(InvalidTableConfigException.class, () -> {
      try {
        _helixResourceManager.validateTableTaskMinionInstanceTagConfig(realtimeTableConfig);
      } catch (InvalidTableConfigException e) {
        assertTrue(e.getMessage().contains(
            "Failed to find minion instances with tag: anotherMinionTenant for table: testTable_REALTIME"));
        throw e;
      }
    });

    Map<String, String> taskWithWrongTenantButNotScheduled =
        Map.of("tableMaxNumTasks", "1", "validDocIdsType", "SNAPSHOT",
            "minionInstanceTag", "anotherMinionTenant");
    realtimeTableConfig.setTaskConfig(new TableTaskConfig(
        Map.of(MinionConstants.RealtimeToOfflineSegmentsTask.TASK_TYPE, taskWithWrongTenantButNotScheduled)));
    _helixResourceManager.validateTableTaskMinionInstanceTagConfig(realtimeTableConfig);
  }

  private void untagMinions() {
    for (InstanceConfig minionInstance : _helixResourceManager.getAllMinionInstanceConfigs()) {
      _helixResourceManager.updateInstanceTags(minionInstance.getId(), Helix.UNTAGGED_MINION_INSTANCE, false);
    }
  }

  private void addMinionInstance() {
    untagMinions();
    Instance minionTenant =
        new Instance("2.3.4.5", 2345, InstanceType.MINION, List.of("minionTenant"), null, 0, 0, 0, 0,
            false);
    _helixResourceManager.addInstance(minionTenant, false);
  }

  @Test
  public void testCreateColocatedTenant() {
    untagServers();
    Tenant serverTenant = new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_SERVER_INSTANCES, NUM_SERVER_INSTANCES,
        NUM_SERVER_INSTANCES);
    assertTrue(_helixResourceManager.createServerTenant(serverTenant).isSuccessful());
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES);
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getRealtimeTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES);
    assertTrue(_helixResourceManager.getOnlineUnTaggedServerInstanceList().isEmpty());

    untagServers();
    serverTenant = new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_SERVER_INSTANCES, NUM_SERVER_INSTANCES - 1,
        NUM_SERVER_INSTANCES - 1);
    assertTrue(_helixResourceManager.createServerTenant(serverTenant).isSuccessful());
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES - 1);
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getRealtimeTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES - 1);
    assertTrue(_helixResourceManager.getOnlineUnTaggedServerInstanceList().isEmpty());

    untagServers();
    serverTenant = new Tenant(TenantRole.SERVER, SERVER_TENANT_NAME, NUM_SERVER_INSTANCES - 1, NUM_SERVER_INSTANCES - 1,
        NUM_SERVER_INSTANCES - 1);
    assertTrue(_helixResourceManager.createServerTenant(serverTenant).isSuccessful());
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getOfflineTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES - 1);
    assertEquals(
        _helixResourceManager.getInstancesWithTag(TagNameUtils.getRealtimeTagForTenant(SERVER_TENANT_NAME)).size(),
        NUM_SERVER_INSTANCES - 1);
    assertEquals(_helixResourceManager.getOnlineUnTaggedServerInstanceList().size(), 1);

    resetServerTags();
  }

  @Test
  public void testHandleEmptyServerTags()
      throws Exception {
    // Create an instance with no tags
    String serverName = "Server_localhost_" + NUM_SERVER_INSTANCES;
    Instance instance =
        new Instance("localhost", NUM_SERVER_INSTANCES, InstanceType.SERVER, List.of(), null, 0, 12345, 0,
            0, false);
    _helixResourceManager.addInstance(instance, false);
    addFakeServerInstanceToAutoJoinHelixClusterWithEmptyTag(serverName, false);

    List<String> allInstances = _helixResourceManager.getAllInstances();
    assertTrue(allInstances.contains(serverName));
    List<String> allLiveInstances = _helixResourceManager.getAllLiveInstances();
    assertTrue(allLiveInstances.contains(serverName));

    // Verify that the server is considered untagged
    List<String> untaggedServers = _helixResourceManager.getOnlineUnTaggedServerInstanceList();
    assertTrue(untaggedServers.contains(serverName), "Server with empty tags should be considered untagged");

    // Takes care of the negative case
    assertFalse(untaggedServers.contains(SERVER_NAME_TAGGED), "Server with tags should not be considered untagged");

    stopAndDropFakeInstance(serverName);

    allInstances = _helixResourceManager.getAllInstances();
    assertFalse(allInstances.contains(serverName));
    allLiveInstances = _helixResourceManager.getAllLiveInstances();
    assertFalse(allLiveInstances.contains(serverName));
  }

  @Test
  public void testLeadControllerResource() {
    IdealState leadControllerResourceIdealState =
        _helixAdmin.getResourceIdealState(_clusterName, Helix.LEAD_CONTROLLER_RESOURCE_NAME);
    assertTrue(leadControllerResourceIdealState.isValid());
    assertTrue(leadControllerResourceIdealState.isEnabled());
    assertEquals(leadControllerResourceIdealState.getInstanceGroupTag(), Helix.CONTROLLER_INSTANCE);
    assertEquals(leadControllerResourceIdealState.getNumPartitions(),
        Helix.NUMBER_OF_PARTITIONS_IN_LEAD_CONTROLLER_RESOURCE);
    assertEquals(leadControllerResourceIdealState.getReplicas(),
        Integer.toString(Helix.LEAD_CONTROLLER_RESOURCE_REPLICA_COUNT));
    assertEquals(leadControllerResourceIdealState.getRebalanceMode(), IdealState.RebalanceMode.FULL_AUTO);
    assertTrue(leadControllerResourceIdealState.getInstanceSet(
        leadControllerResourceIdealState.getPartitionSet().iterator().next()).isEmpty());

    TestUtils.waitForCondition(aVoid -> {
      ExternalView leadControllerResourceExternalView =
          _helixAdmin.getResourceExternalView(_clusterName, Helix.LEAD_CONTROLLER_RESOURCE_NAME);
      for (String partition : leadControllerResourceExternalView.getPartitionSet()) {
        Map<String, String> stateMap = leadControllerResourceExternalView.getStateMap(partition);
        if (stateMap.size() != 1) {
          return false;
        }
        String instanceId = LeadControllerUtils.generateParticipantInstanceId(LOCAL_HOST, getControllerPort());
        return MasterSlaveSMD.States.MASTER.name().equals(stateMap.get(instanceId));
      }
      return true;
    }, 60_000L, "Failed to assign master controller");
  }

  @Test
  public void testLeadControllerAssignment() {
    // Given a number of instances (from 1 to 10), make sure all the instances got assigned to lead controller resource
    for (int numControllers = 1; numControllers <= 10; numControllers++) {
      List<String> instanceNames = new ArrayList<>(numControllers);
      List<Integer> ports = new ArrayList<>(numControllers);
      for (int i = 0; i < numControllers; i++) {
        instanceNames.add(LeadControllerUtils.generateParticipantInstanceId(LOCAL_HOST, i));
        ports.add(i);
      }

      List<String> partitions = new ArrayList<>(Helix.NUMBER_OF_PARTITIONS_IN_LEAD_CONTROLLER_RESOURCE);
      for (int i = 0; i < Helix.NUMBER_OF_PARTITIONS_IN_LEAD_CONTROLLER_RESOURCE; i++) {
        partitions.add(LeadControllerUtils.generatePartitionName(i));
      }

      LinkedHashMap<String, Integer> states = new LinkedHashMap<>(2);
      states.put(MasterSlaveSMD.States.OFFLINE.name(), 0);
      states.put(MasterSlaveSMD.States.SLAVE.name(), Helix.LEAD_CONTROLLER_RESOURCE_REPLICA_COUNT - 1);
      states.put(MasterSlaveSMD.States.MASTER.name(), 1);

      CrushEdRebalanceStrategy crushEdRebalanceStrategy = new CrushEdRebalanceStrategy();
      crushEdRebalanceStrategy.init(Helix.LEAD_CONTROLLER_RESOURCE_NAME, partitions, states, Integer.MAX_VALUE);

      ResourceControllerDataProvider dataProvider = new ResourceControllerDataProvider();
      ClusterConfig clusterConfig = _helixDataAccessor.getProperty(_helixDataAccessor.keyBuilder().clusterConfig());
      dataProvider.setClusterConfig(clusterConfig);

      Map<String, InstanceConfig> instanceConfigMap = new HashMap<>(numControllers);
      for (int i = 0; i < numControllers; i++) {
        String instanceName = instanceNames.get(i);
        int port = ports.get(i);
        instanceConfigMap.put(instanceName, new InstanceConfig(instanceName
            + ", {HELIX_ENABLED=true, HELIX_ENABLED_TIMESTAMP=1559546216610, HELIX_HOST=Controller_localhost, "
            + "HELIX_PORT=" + port + "}{}{TAG_LIST=[controller]}"));
      }
      dataProvider.setInstanceConfigMap(instanceConfigMap);
      ZNRecord znRecord =
          crushEdRebalanceStrategy.computePartitionAssignment(instanceNames, instanceNames, new HashMap<>(0),
              dataProvider);

      assertNotNull(znRecord);
      Map<String, List<String>> listFields = znRecord.getListFields();
      assertEquals(listFields.size(), Helix.NUMBER_OF_PARTITIONS_IN_LEAD_CONTROLLER_RESOURCE);

      Map<String, Integer> instanceToMasterAssignmentCountMap = new HashMap<>();
      int maxCount = 0;
      for (List<String> assignments : listFields.values()) {
        assertEquals(assignments.size(), Helix.LEAD_CONTROLLER_RESOURCE_REPLICA_COUNT);
        if (!instanceToMasterAssignmentCountMap.containsKey(assignments.get(0))) {
          instanceToMasterAssignmentCountMap.put(assignments.get(0), 1);
        } else {
          instanceToMasterAssignmentCountMap.put(assignments.get(0),
              instanceToMasterAssignmentCountMap.get(assignments.get(0)) + 1);
        }
        maxCount = Math.max(instanceToMasterAssignmentCountMap.get(assignments.get(0)), maxCount);
      }
      assertEquals(instanceToMasterAssignmentCountMap.size(), numControllers,
          "Not all the instances got assigned to the resource");
      for (Integer count : instanceToMasterAssignmentCountMap.values()) {
        assertTrue((maxCount - count == 0 || maxCount - count == 1), "Instance assignment isn't distributed");
      }
    }
  }

  @Test
  public void testUpdateTargetTier()
      throws Exception {
    TierConfig tierConfig =
        new TierConfig("tier1", TierFactory.FIXED_SEGMENT_SELECTOR_TYPE, null, List.of("testSegment"),
            TierFactory.PINOT_SERVER_STORAGE_TYPE, SERVER_TENANT_NAME + "_OFFLINE", null, null);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setBrokerTenant(BROKER_TENANT_NAME)
        .setServerTenant(SERVER_TENANT_NAME)
        .setTierConfigList(List.of(tierConfig))
        .build();
    waitForEVToDisappear(tableConfig.getTableName());
    addDummySchema(RAW_TABLE_NAME);
    _helixResourceManager.addTable(tableConfig);

    String segmentName = "testSegment";
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, segmentName), "downloadUrl");

    // Move on to new tier
    Map<String, Set<String>> tierToSegmentsMap =
        _helixResourceManager.updateTargetTier("j1", tableConfig.getTableName(), tableConfig);
    List<SegmentZKMetadata> retrievedSegmentsZKMetadata =
        _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    SegmentZKMetadata retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertEquals(retrievedSegmentZKMetadata.getTier(), "tier1");
    assertEquals(tierToSegmentsMap.size(), 1);
    assertEquals(tierToSegmentsMap.get("tier1"), Set.of(segmentName));

    // No tier move
    tierToSegmentsMap =
        _helixResourceManager.updateTargetTier("j11", tableConfig.getTableName(), tableConfig);
    retrievedSegmentsZKMetadata = _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertEquals(retrievedSegmentZKMetadata.getTier(), "tier1");
    assertEquals(tierToSegmentsMap.size(), 1);
    assertEquals(tierToSegmentsMap.get("tier1"), Set.of(segmentName));

    // Move back to default tier
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    _helixResourceManager.updateTableConfig(tableConfig);
    tierToSegmentsMap = _helixResourceManager.updateTargetTier("j2", tableConfig.getTableName(), tableConfig);
    retrievedSegmentsZKMetadata = _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertNull(retrievedSegmentZKMetadata.getTier());
    assertTrue(tierToSegmentsMap.isEmpty());

    // No tier move
    tierToSegmentsMap =
        _helixResourceManager.updateTargetTier("j22", tableConfig.getTableName(), tableConfig);
    retrievedSegmentsZKMetadata = _helixResourceManager.getSegmentsZKMetadata(OFFLINE_TABLE_NAME);
    retrievedSegmentZKMetadata = retrievedSegmentsZKMetadata.get(0);
    assertNull(retrievedSegmentZKMetadata.getTier());
    assertTrue(tierToSegmentsMap.isEmpty());
  }

  @Test
  public void testUpdateTableConfigRefreshesBrokerAndServerCaches()
      throws Exception {
    String rawTableName = "tableConfigRefreshTest";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
        .setBrokerTenant(BROKER_TENANT_NAME)
        .setServerTenant(SERVER_TENANT_NAME)
        .build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
    doNothing().when(resourceManager).sendTableConfigRefreshMessage(offlineTableName);
    doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);

    try {
      TableConfig updatedTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME)
          .setServerTenant(SERVER_TENANT_NAME)
          .setQueryConfig(new QueryConfig(10000L, null, null, null, null, null))
          .build();

      resourceManager.updateTableConfig(updatedTableConfig);

      verify(resourceManager).sendTableConfigRefreshMessage(offlineTableName);
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);
    } finally {
      _helixResourceManager.deleteOfflineTable(rawTableName);
      deleteSchema(rawTableName);
    }
  }

  @Test
  public void testAddSchemaWithOverrideRefreshesServerCaches()
      throws Exception {
    String rawTableName = "schemaOverrideRefreshTest";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(rawTableName)
        .setBrokerTenant(BROKER_TENANT_NAME)
        .setServerTenant(SERVER_TENANT_NAME)
        .build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
    doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);

    try {
      Schema schema = createDummySchema(rawTableName);
      schema.addField(new DimensionFieldSpec("dimC", FieldSpec.DataType.STRING, true));
      resourceManager.addSchema(schema, true, false);

      assertEquals(resourceManager.getSchema(rawTableName), schema);
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);
    } finally {
      _helixResourceManager.deleteOfflineTable(rawTableName);
      deleteSchema(rawTableName);
    }
  }

  @Test
  public void testUpdateTableConfigRejectsStaleVersionAndPreservesInterveningConfig()
      throws Exception {
    String rawTableName = "tableConfigCompareAndSetTest";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);

    IngestionConfig initialIngestionConfig = new IngestionConfig();
    initialIngestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(
        List.of(Map.of("input.fs.prop.secretKey", "initial-value")), "REFRESH", "DAILY"));
    TableConfig initialTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
        .setBrokerTenant(BROKER_TENANT_NAME)
        .setServerTenant(SERVER_TENANT_NAME)
        .setIngestionConfig(initialIngestionConfig)
        .build();
    waitForEVToDisappear(initialTableConfig.getTableName());
    _helixResourceManager.addTable(initialTableConfig);

    try {
      Pair<TableConfig, Integer> staleRead =
          _helixResourceManager.getTableConfigWithVersion(offlineTableName, false, false);
      assertNotNull(staleRead);

      IngestionConfig interveningIngestionConfig = new IngestionConfig();
      interveningIngestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(
          List.of(Map.of("input.fs.prop.secretKey", "intervening-value")), "REFRESH", "DAILY"));
      TableConfig interveningTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME)
          .setServerTenant(SERVER_TENANT_NAME)
          .setIngestionConfig(interveningIngestionConfig)
          .build();
      _helixResourceManager.updateTableConfig(interveningTableConfig);

      IngestionConfig staleIngestionConfig = new IngestionConfig();
      staleIngestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(
          List.of(Map.of("input.fs.prop.secretKey", "stale-value")), "REFRESH", "DAILY"));
      TableConfig staleTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME)
          .setServerTenant(SERVER_TENANT_NAME)
          .setIngestionConfig(staleIngestionConfig)
          .build();
      assertThrows(TableConfigVersionMismatchException.class,
          () -> _helixResourceManager.updateTableConfig(staleTableConfig, staleRead.getRight(), false));

      TableConfig storedTableConfig =
          _helixResourceManager.getTableConfigWithVersion(offlineTableName, false, false).getLeft();
      assertEquals(storedTableConfig.getIngestionConfig().getBatchIngestionConfig().getBatchConfigMaps().get(0)
          .get("input.fs.prop.secretKey"), "intervening-value");
    } finally {
      _helixResourceManager.deleteOfflineTable(rawTableName);
      deleteSchema(rawTableName);
    }
  }

  @Test
  public void testVersionedSchemaUpdatePreservesConcurrentEditsAndDeletes()
      throws Exception {
    String schemaName = "versionedSchemaUpdate";
    addDummySchema(schemaName);
    try {
      var propertyStore = _helixResourceManager.getPropertyStore();
      var original = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      assertNotNull(original);
      Schema migrated = createDummySchema(schemaName);
      migrated.addField(new DimensionFieldSpec("migrated", DataType.STRING, true));
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      String tableNameWithType = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
      doReturn(List.of(tableNameWithType)).when(resourceManager).getExistingTableNamesWithType(schemaName, null);
      doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(tableNameWithType);
      int generation = resourceManager.getConfigMigrationGeneration(schemaName);
      assertTrue(resourceManager.updateSchema(migrated, original.getRight(), generation));
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(tableNameWithType);
      var updated = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      assertNotNull(updated);
      assertEquals(updated.getLeft(), migrated);
      assertEquals(updated.getRight().intValue(), original.getRight() + 1);

      Schema stale = createDummySchema(schemaName);
      stale.addField(new DimensionFieldSpec("stale", DataType.STRING, true));
      assertFalse(resourceManager.updateSchema(stale, original.getRight(), generation));
      assertEquals(_helixResourceManager.getSchema(schemaName), migrated);

      assertTrue(_helixResourceManager.deleteSchema(schemaName));
      // A replacement schema starts at the same version as the first snapshot.
      ZKMetadataProvider.setSchema(propertyStore, original.getLeft());
      assertEquals(ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName).getRight(), original.getRight());
      assertFalse(resourceManager.updateSchema(stale, original.getRight(), generation));
      assertEquals(_helixResourceManager.getSchema(schemaName), original.getLeft());
      assertTrue(_helixResourceManager.deleteSchema(schemaName));
      assertFalse(resourceManager.updateSchema(migrated, updated.getRight(), generation));
      assertNull(ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName));
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(tableNameWithType);
    } finally {
      if (ZKMetadataProvider.isSchemaExists(_helixResourceManager.getPropertyStore(), schemaName)) {
        deleteSchema(schemaName);
      }
    }
  }

  @Test
  public void testFailedVersionedSchemaWriteDoesNotRefresh()
      throws Exception {
    String schemaName = "failedSchemaMigration";
    addDummySchema(schemaName);
    try {
      var original = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
      Schema migrated = createDummySchema(schemaName);
      migrated.addField(new DimensionFieldSpec("migrated", DataType.STRING, true));
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      int staleGeneration = resourceManager.getConfigMigrationGeneration(schemaName) + 1;
      assertFalse(resourceManager.updateSchema(migrated, original.getRight(), staleGeneration));
      assertEquals(ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName), original);
      verify(resourceManager, never()).sendTableConfigSchemaRefreshMessage(anyString());
    } finally {
      deleteSchema(schemaName);
    }
  }

  @Test
  @SuppressWarnings("deprecation") // Reproduce a stored schema transform before moving it into the table config.
  public void testCoordinatedSchemaMigrationChecksTableVersionsAtomically()
      throws Exception {
    String schemaName = "coordinatedSchemaMigration";
    String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
    addDummySchema(schemaName);
    TableConfig originalTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
        .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableName);
    _helixResourceManager.addTable(originalTable);
    int generation = _helixResourceManager.getConfigMigrationGeneration(schemaName);
    var propertyStore = _helixResourceManager.getPropertyStore();
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName);
    try {
      Schema original = createDummySchema(schemaName);
      original.getFieldSpecFor("dimA").setTransformFunction("lower(sourceDimA)");
      ZKMetadataProvider.setSchema(propertyStore, original);
      var schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      assertNotNull(schemaAndVersion);
      Schema migrated = createDummySchema(schemaName);
      TableConfig migratedTable = new TableConfig(originalTable);
      IngestionConfig ingestion = new IngestionConfig();
      ingestion.setTransformConfigs(List.of(new TransformConfig("dimA", "lower(sourceDimA)")));
      migratedTable.setIngestionConfig(ingestion);
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      doNothing().when(resourceManager).sendTableConfigRefreshMessage(tableName);
      doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(tableName);

      String unreadableTableName = TableNameBuilder.REALTIME.tableNameWithType(schemaName);
      String unreadableTablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(unreadableTableName);
      ZNRecord unreadableTable = new ZNRecord(unreadableTableName);
      assertTrue(propertyStore.set(unreadableTablePath, unreadableTable, AccessOption.PERSISTENT));
      try {
        var tableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
        assertNotNull(tableAndVersion);
        assertFalse(resourceManager.updateSchemaAndTableConfigs(migrated, schemaAndVersion.getRight(),
            Map.of(tableName, Pair.of(migratedTable, tableAndVersion.getRight())), generation));
        assertEquals(ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName), schemaAndVersion);
        assertEquals(ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false),
            tableAndVersion);
        assertEquals(propertyStore.get(unreadableTablePath, null, AccessOption.PERSISTENT), unreadableTable);
      } finally {
        assertTrue(propertyStore.remove(unreadableTablePath, AccessOption.PERSISTENT));
      }

      for (boolean delete : List.of(false, true)) {
        assertTrue(ZKMetadataProvider.setTableConfig(propertyStore, originalTable, -1));
        var tableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
        assertNotNull(tableAndVersion);
        doAnswer(invocation -> {
          ZkMultiWriteBuilder transaction = spy(_helixResourceManager.multiWriteZK());
          doAnswer(execute -> {
            if (delete) {
              assertTrue(propertyStore.remove(tablePath, AccessOption.PERSISTENT));
            } else {
              assertTrue(ZKMetadataProvider.setTableConfig(propertyStore, originalTable, -1));
            }
            return execute.callRealMethod();
          }).when(transaction).execute();
          return transaction;
        }).when(resourceManager).multiWriteZK();

        assertFalse(resourceManager.updateSchemaAndTableConfigs(migrated, schemaAndVersion.getRight(),
            Map.of(tableName, Pair.of(migratedTable, tableAndVersion.getRight())), generation));
        assertEquals(ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName), schemaAndVersion);
        assertEquals(ZKMetadataProvider.getTableConfig(propertyStore, tableName, false, false),
            delete ? null : originalTable);
      }
      assertTrue(ZKMetadataProvider.setTableConfig(propertyStore, originalTable, -1));
      var tableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
      assertNotNull(tableAndVersion);
      TableConfig counterpart = new TableConfigBuilder(TableType.REALTIME).setTableName(schemaName).build();
      String counterpartPath =
          ZKMetadataProvider.constructPropertyStorePathForResourceConfig(counterpart.getTableName());
      doAnswer(invocation -> {
        ZkMultiWriteBuilder transaction = spy(_helixResourceManager.multiWriteZK());
        doAnswer(execute -> {
          _helixResourceManager.createTableConfigWithSchemaVersion(counterpart);
          return execute.callRealMethod();
        }).when(transaction).execute();
        return transaction;
      }).when(resourceManager).multiWriteZK();
      try {
        assertFalse(resourceManager.updateSchemaAndTableConfigs(migrated, schemaAndVersion.getRight(),
            Map.of(tableName, Pair.of(migratedTable, tableAndVersion.getRight())), generation));
        assertEquals(ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName).getLeft(), original);
        assertEquals(ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false),
            tableAndVersion);
      } finally {
        assertTrue(propertyStore.remove(counterpartPath, AccessOption.PERSISTENT));
      }
      verify(resourceManager, never()).sendTableConfigRefreshMessage(anyString());
      verify(resourceManager, never()).sendTableConfigSchemaRefreshMessage(anyString());
      generation = resourceManager.getConfigMigrationGeneration(schemaName);
      schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      assertNotNull(schemaAndVersion);
      doAnswer(invocation -> _helixResourceManager.multiWriteZK()).when(resourceManager).multiWriteZK();
      assertTrue(resourceManager.updateSchemaAndTableConfigs(migrated, schemaAndVersion.getRight(),
          Map.of(tableName, Pair.of(migratedTable, tableAndVersion.getRight())), generation));
      var updatedTable = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
      assertNotNull(updatedTable);
      assertEquals(updatedTable.getRight().intValue(), tableAndVersion.getRight() + 1);
      assertEquals(updatedTable.getLeft().getIngestionConfig().getTransformConfigs(), ingestion.getTransformConfigs());
      assertNull(_helixResourceManager.getSchema(schemaName).getFieldSpecFor("dimA").getTransformFunction());

      Schema extended = createDummySchema(schemaName);
      extended.addField(new DimensionFieldSpec("extra", DataType.STRING, true));
      assertTrue(resourceManager.updateSchemaAndTableConfigs(extended, schemaAndVersion.getRight() + 1,
          Map.of(tableName, updatedTable), generation));
      assertEquals(ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false).getRight(),
          updatedTable.getRight());
      verify(resourceManager).sendTableConfigRefreshMessage(tableName);
      verify(resourceManager, times(2)).sendTableConfigSchemaRefreshMessage(tableName);
    } finally {
      _helixResourceManager.deleteOfflineTable(schemaName);
      deleteSchema(schemaName);
    }
  }

  @Test
  @SuppressWarnings("deprecation") // Reproduce schema transforms persisted before table ingestion configs.
  public void testTableUpdateRejectsConcurrentSchemaMigration()
      throws Exception {
    for (boolean hasOverride : List.of(false, true)) {
      String schemaName = "tableUpdateSchemaMigration" + hasOverride;
      String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
      addDummySchema(schemaName);
      TableConfig originalTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
          .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
      IngestionConfig ingestion = new IngestionConfig();
      ingestion.setTransformConfigs(List.of(new TransformConfig("dimA", "lower(sourceDimA)")));
      if (hasOverride) {
        originalTable.setIngestionConfig(ingestion);
      }
      waitForEVToDisappear(tableName);
      _helixResourceManager.addTable(originalTable);
      int generation = _helixResourceManager.getConfigMigrationGeneration(schemaName);
      var propertyStore = _helixResourceManager.getPropertyStore();
      try {
        Schema original = createDummySchema(schemaName);
        original.getFieldSpecFor("dimA").setTransformFunction("lower(sourceDimA)");
        ZKMetadataProvider.setSchema(propertyStore, original);
        var schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
        var tableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
        assertNotNull(schemaAndVersion);
        assertNotNull(tableAndVersion);
        TableConfig candidate = JsonUtils.stringToObject(tableAndVersion.getLeft().toJsonString(), TableConfig.class);
        candidate.getValidationConfig().setRetentionTimeUnit("DAYS");
        candidate.getValidationConfig().setRetentionTimeValue("10");
        TableConfigUtils.validate(candidate, schemaAndVersion.getLeft(), null, tableAndVersion.getLeft());
        var schemaSnapshot = _helixResourceManager.getSchemaForUpdate(schemaName);
        Schema edit = createDummySchema(schemaName);
        edit.getFieldSpecFor("dimA").setTransformFunction("upper(sourceDimA)");
        Schema migratedSchema = createDummySchema(schemaName);
        TableConfig migratedTable = new TableConfig(tableAndVersion.getLeft());
        if (!hasOverride) {
          migratedTable.setIngestionConfig(ingestion);
        }
        PinotHelixResourceManager migrationManager = spy(_helixResourceManager);
        doNothing().when(migrationManager).sendTableConfigRefreshMessage(tableName);
        doNothing().when(migrationManager).sendTableConfigSchemaRefreshMessage(tableName);
        PinotHelixResourceManager updateManager = spy(_helixResourceManager);
        doNothing().when(updateManager).sendTableConfigRefreshMessage(tableName);
        doNothing().when(updateManager).sendTableConfigSchemaRefreshMessage(tableName);
        doAnswer(invocation -> {
          ZkMultiWriteBuilder transaction = spy(_helixResourceManager.multiWriteZK());
          doAnswer(execute -> {
            assertTrue(migrationManager.updateSchemaAndTableConfigs(migratedSchema, schemaAndVersion.getRight(),
                Map.of(tableName, Pair.of(migratedTable, tableAndVersion.getRight())), generation));
            return execute.callRealMethod();
          }).when(transaction).execute();
          return transaction;
        }).when(updateManager).multiWriteZK();

        assertThrows(ConcurrentModificationException.class,
            () -> updateManager.updateTableConfig(candidate, false, tableAndVersion.getRight(),
                schemaAndVersion.getRight(), generation));
        // Both REST write paths must reject edits validated before the transform moved into the table.
        assertThrows(ConcurrentModificationException.class,
            () -> _helixResourceManager.updateSchema(edit, false, true, schemaSnapshot));
        assertThrows(ConcurrentModificationException.class,
            () -> _helixResourceManager.addSchema(edit, true, true, schemaSnapshot));
        var updatedSchema = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
        var updatedTable = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
        assertNotNull(updatedSchema);
        assertNotNull(updatedTable);
        assertNull(updatedSchema.getLeft().getFieldSpecFor("dimA").getTransformFunction());
        assertEquals(updatedTable.getLeft().getIngestionConfig().getTransformConfigs(),
            ingestion.getTransformConfigs());
        assertEquals(updatedTable.getRight().intValue(), tableAndVersion.getRight() + (hasOverride ? 0 : 1));
        assertNotEquals(updatedTable.getLeft().getValidationConfig().getRetentionTimeValue(), "10");
        verify(updateManager, never()).sendTableConfigRefreshMessage(anyString());
        verify(updateManager, never()).sendTableConfigSchemaRefreshMessage(anyString());

        TableConfig staleCounterpart = new TableConfigBuilder(TableType.REALTIME).setTableName(schemaName)
            .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
        assertThrows(ConcurrentModificationException.class,
            () -> _helixResourceManager.addTable(staleCounterpart, List.of(), schemaAndVersion.getRight(), generation));
        assertFalse(ZKMetadataProvider.isTableConfigExists(propertyStore, staleCounterpart.getTableName()));

        TableConfig freshCandidate = new TableConfig(updatedTable.getLeft());
        freshCandidate.getValidationConfig().setRetentionTimeUnit("DAYS");
        freshCandidate.getValidationConfig().setRetentionTimeValue("10");
        TableConfigUtils.validate(freshCandidate, updatedSchema.getLeft(), null, updatedTable.getLeft());
        doAnswer(invocation -> _helixResourceManager.multiWriteZK()).when(updateManager).multiWriteZK();
        updateManager.updateTableConfig(freshCandidate, false, updatedTable.getRight(), updatedSchema.getRight(),
            generation);
        TableConfig stored = ZKMetadataProvider.getTableConfig(propertyStore, tableName, false, false);
        assertNotNull(stored);
        assertEquals(stored.getValidationConfig().getRetentionTimeValue(), "10");
        assertEquals(stored.getIngestionConfig().getTransformConfigs(), ingestion.getTransformConfigs());
        verify(updateManager).sendTableConfigRefreshMessage(tableName);
        verify(updateManager).sendTableConfigSchemaRefreshMessage(tableName);
      } finally {
        _helixResourceManager.deleteOfflineTable(schemaName);
        deleteSchema(schemaName);
      }
    }
  }

  @Test
  public void testTableCreationRejectsUnreadableSchema()
      throws Exception {
    String schemaName = "unreadableSchemaCreation";
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName).build();
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(table.getTableName());
    var propertyStore = _helixResourceManager.getPropertyStore();
    ZNRecord stored = new ZNRecord(schemaName);
    try {
      for (String schemaJson : List.of("{", "null")) {
        stored.setSimpleField("schemaJSON", schemaJson);
        assertTrue(propertyStore.set(schemaPath, stored, AccessOption.PERSISTENT));
        Stat before = new Stat();
        propertyStore.get(schemaPath, before, AccessOption.PERSISTENT);
        assertThrows(InvalidTableConfigException.class,
            () -> _helixResourceManager.createTableConfigWithSchemaVersion(table));
        Stat after = new Stat();
        assertEquals(propertyStore.get(schemaPath, after, AccessOption.PERSISTENT), stored);
        assertEquals(after.getVersion(), before.getVersion());
        assertFalse(propertyStore.exists(tablePath, AccessOption.PERSISTENT));

        var snapshot = _helixResourceManager.getSchemaForUpdate(schemaName);
        assertNull(snapshot.schema());
        assertEquals(snapshot.version(), before.getVersion());
        Schema replacement = createDummySchema(schemaName);
        assertThrows(SchemaBackwardIncompatibleException.class,
            () -> _helixResourceManager.addSchema(replacement, true, false, snapshot));
        _helixResourceManager.addSchema(replacement, true, true, snapshot);
        var repaired = _helixResourceManager.getSchemaWithVersion(schemaName);
        assertEquals(repaired.getLeft(), replacement);
        assertEquals(repaired.getRight().intValue(), before.getVersion() + 1);
        assertThrows(ConcurrentModificationException.class,
            () -> _helixResourceManager.addSchema(replacement, true, true, snapshot));
        assertEquals(_helixResourceManager.getSchemaWithVersion(schemaName), repaired);
      }
    } finally {
      propertyStore.remove(tablePath, AccessOption.PERSISTENT);
      propertyStore.remove(schemaPath, AccessOption.PERSISTENT);
    }
  }

  @Test
  public void testCreateAndUpdateRejectRecreatedSchemaAtSameVersion()
      throws Exception {
    String schemaName = "resetSchemaVersion";
    String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
    Schema schema = createDummySchema(schemaName);
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    TableConfig candidate = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
        .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME)
        .setRetentionTimeUnit("DAYS").setRetentionTimeValue("7").build();
    int firstGeneration = _helixResourceManager.getConfigMigrationGeneration(schemaName);
    var firstSchema = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    var schemaSnapshot = _helixResourceManager.getSchemaForUpdate(schemaName);
    TableConfigUtils.validate(candidate, firstSchema.getLeft(), null, null);

    try {
      assertTrue(_helixResourceManager.deleteSchema(schemaName));
      schema.addField(new DimensionFieldSpec("newDimension", DataType.STRING, true));
      ZKMetadataProvider.setSchema(_propertyStore, schema);
      var secondSchema = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
      assertEquals(secondSchema.getRight(), firstSchema.getRight());
      assertThrows(ConcurrentModificationException.class,
          () -> _helixResourceManager.updateSchema(firstSchema.getLeft(), false, false, schemaSnapshot));
      assertThrows(ConcurrentModificationException.class,
          () -> _helixResourceManager.addTable(candidate, List.of(), firstSchema.getRight(), firstGeneration));
      assertFalse(ZKMetadataProvider.isTableConfigExists(_propertyStore, tableName));

      _helixResourceManager.addTable(candidate);
      int secondGeneration = _helixResourceManager.getConfigMigrationGeneration(schemaName);
      var firstTable = ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName);
      TableConfigUtils.validate(candidate, secondSchema.getLeft(), null, firstTable.getLeft());
      _helixResourceManager.deleteOfflineTable(schemaName);
      waitForEVToDisappear(tableName);
      assertTrue(_helixResourceManager.deleteSchema(schemaName));
      ZKMetadataProvider.setSchema(_propertyStore, createDummySchema(schemaName));
      TableConfig replacement = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
          .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME)
          .setRetentionTimeUnit("DAYS").setRetentionTimeValue("365").build();
      _helixResourceManager.addTable(replacement);
      assertEquals(ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName).getRight(),
          secondSchema.getRight());
      var replacementSnapshot = ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName);
      assertEquals(replacementSnapshot.getRight(), firstTable.getRight());
      assertThrows(ConcurrentModificationException.class,
          () -> _helixResourceManager.updateTableConfig(candidate, false, firstTable.getRight(),
              secondSchema.getRight(), secondGeneration));
      assertThrows(ConcurrentModificationException.class,
          () -> _helixResourceManager.updateTableConfigAtVersion(candidate, false, firstTable.getRight(),
              secondGeneration));
      var currentSchema = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
      assertThrows(TableConfigVersionMismatchException.class,
          () -> _helixResourceManager.updateTableConfigsAtomicallyWithSchemaCheck(currentSchema.getLeft(),
              currentSchema.getRight(),
              Map.of(TableType.OFFLINE, candidate), Map.of(TableType.OFFLINE, firstTable.getRight()), false,
              secondGeneration));
      assertEquals(ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName), replacementSnapshot);
    } finally {
      if (ZKMetadataProvider.isTableConfigExists(_propertyStore, tableName)) {
        _helixResourceManager.deleteOfflineTable(schemaName);
      }
      deleteSchema(schemaName);
    }
  }

  @Test
  public void testTableCreationWithLargeSchemaAndTable()
      throws Exception {
    String schemaName = "largeSchemaTableCreation";
    // Two incompressible records each fit in a ZooKeeper request but exceed the default packet limit together.
    byte[] data = new byte[570_000];
    ThreadLocalRandom.current().nextBytes(data);
    String description = Base64.getEncoder().encodeToString(data);
    Schema schema = createDummySchema(schemaName);
    schema.setDescription(description);
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    var original = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
        .setDescription(description).build();
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(table.getTableName());
    try {
      _helixResourceManager.createTableConfigWithSchemaVersion(table);
      assertEquals(ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName), original);
      assertEquals(ZKMetadataProvider.getTableConfig(_propertyStore, table.getTableName()).getDescription(),
          description);
    } finally {
      _propertyStore.remove(tablePath, AccessOption.PERSISTENT);
      deleteSchema(schemaName);
    }
  }

  @Test
  public void testTableCreationPromotesFallbackSchemaWithoutLosingStoredFields()
      throws Exception {
    String schemaName = "fallbackSchemaCreation";
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    String clusterRoot = "/" + _helixResourceManager.getHelixClusterName();
    String currentSchemaPath =
        PropertyPathBuilder.propertyStore(_helixResourceManager.getHelixClusterName()) + schemaPath;
    String legacySchemaPath = clusterRoot + "/HELIX_PROPERTYSTORE" + schemaPath;
    var accessor = _helixResourceManager.getHelixZkManager().getHelixDataAccessor().getBaseDataAccessor();
    ZNRecord stored = SchemaSerDeUtils.toZNRecord(createDummySchema(schemaName));
    ObjectNode schemaJson = (ObjectNode) JsonUtils.stringToJsonNode(stored.getSimpleField("schemaJSON"));
    schemaJson.put("futureSchemaSetting", "preserve");
    stored.setSimpleField("schemaJSON", schemaJson.toString());
    stored.setMapField("futureRecordSetting", Map.of("key", "preserve"));
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName).build();
    String tablePath = PropertyPathBuilder.propertyStore(_helixResourceManager.getHelixClusterName())
        + ZKMetadataProvider.constructPropertyStorePathForResourceConfig(table.getTableName());
    assertFalse(accessor.exists(currentSchemaPath, AccessOption.PERSISTENT));
    assertTrue(accessor.create(legacySchemaPath, stored, AccessOption.PERSISTENT));
    try {
      AutoFallbackPropertyStore<ZNRecord> propertyStore = new AutoFallbackPropertyStore<>(
          (ZkBaseDataAccessor<ZNRecord>) accessor,
          PropertyPathBuilder.propertyStore(_helixResourceManager.getHelixClusterName()),
          clusterRoot + "/HELIX_PROPERTYSTORE");
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      Field propertyStoreField = PinotHelixResourceManager.class.getDeclaredField("_propertyStore");
      propertyStoreField.setAccessible(true);
      propertyStoreField.set(resourceManager, propertyStore);
      doAnswer(invocation -> _helixResourceManager.multiWriteZK()).when(resourceManager).multiWriteZK();
      assertNotNull(resourceManager.getSchema(schemaName));
      resourceManager.createTableConfigWithSchemaVersion(table);
      ZNRecord promoted = accessor.get(currentSchemaPath, null, AccessOption.PERSISTENT);
      assertNotNull(promoted);
      assertEquals(promoted.getSimpleFields(), stored.getSimpleFields());
      assertEquals(promoted.getMapFields(), stored.getMapFields());
      assertNotNull(accessor.get(tablePath, null, AccessOption.PERSISTENT));
    } finally {
      accessor.remove(tablePath, AccessOption.PERSISTENT);
      accessor.remove(currentSchemaPath, AccessOption.PERSISTENT);
      accessor.remove(legacySchemaPath, AccessOption.PERSISTENT);
    }
  }

  @Test
  public void testTableCreationWithFallbackOnlyTableParent()
      throws Exception {
    String schemaName = "fallbackTableParentCreation";
    String testRoot = "/" + _helixResourceManager.getHelixClusterName() + "/" + schemaName;
    String currentRoot = testRoot + "/PROPERTYSTORE";
    String fallbackRoot = testRoot + "/HELIX_PROPERTYSTORE";
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName).build();
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(table.getTableName());
    String tableParent = tablePath.substring(0, tablePath.lastIndexOf('/'));
    var accessor = _helixResourceManager.getHelixZkManager().getHelixDataAccessor().getBaseDataAccessor();
    ZNRecord stored = SchemaSerDeUtils.toZNRecord(createDummySchema(schemaName));
    assertTrue(accessor.create(fallbackRoot + schemaPath, stored, AccessOption.PERSISTENT));
    assertTrue(accessor.create(fallbackRoot + tableParent, new ZNRecord("TABLE"), AccessOption.PERSISTENT));
    ZkClient zkClient = new ZkClient.Builder()
        .setZkServer(_helixResourceManager.getHelixZkManager().getMetadataStoreConnectionString())
        .setZkSerializer(new ZNRecordSerializer()).build();
    try {
      AutoFallbackPropertyStore<ZNRecord> propertyStore = new AutoFallbackPropertyStore<>(
          (ZkBaseDataAccessor<ZNRecord>) accessor, currentRoot, fallbackRoot);
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      Field propertyStoreField = PinotHelixResourceManager.class.getDeclaredField("_propertyStore");
      propertyStoreField.setAccessible(true);
      propertyStoreField.set(resourceManager, propertyStore);
      doAnswer(invocation -> new ZkMultiWriteBuilder(zkClient, currentRoot)).when(resourceManager).multiWriteZK();
      assertTrue(propertyStore.exists(tableParent, AccessOption.PERSISTENT));
      assertFalse(accessor.exists(currentRoot + tableParent, AccessOption.PERSISTENT));

      resourceManager.createTableConfigWithSchemaVersion(table);

      assertNotNull(accessor.get(currentRoot + tablePath, null, AccessOption.PERSISTENT));
      assertEquals(accessor.get(currentRoot + schemaPath, null, AccessOption.PERSISTENT).getSimpleFields(),
          stored.getSimpleFields());
      assertNotNull(accessor.get(fallbackRoot + tableParent, null, AccessOption.PERSISTENT));
    } finally {
      zkClient.close();
      accessor.remove(testRoot, AccessOption.PERSISTENT);
    }
  }

  @Test
  @SuppressWarnings("deprecation") // Reproduce legacy schema transforms before current-root promotion and migration.
  public void testTableUpdatePromotesFallbackDefinitions()
      throws Exception {
    String schemaName = "fallbackTableUpdate";
    String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
    addDummySchema(schemaName);
    TableConfig originalTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
        .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
    IngestionConfig ingestion = new IngestionConfig();
    ingestion.setTransformConfigs(List.of(new TransformConfig("dimA", "lower(sourceDimA)")));
    waitForEVToDisappear(tableName);
    _helixResourceManager.addTable(originalTable);
    String testRoot = "/" + _helixResourceManager.getHelixClusterName() + "/" + schemaName;
    String currentRoot = testRoot + "/PROPERTYSTORE";
    String fallbackRoot = testRoot + "/HELIX_PROPERTYSTORE";
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(schemaName);
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableName);
    var accessor = _helixResourceManager.getHelixZkManager().getHelixDataAccessor().getBaseDataAccessor();
    Schema legacySchema = createDummySchema(schemaName);
    legacySchema.getFieldSpecFor("dimA").setTransformFunction("lower(sourceDimA)");
    ZNRecord storedSchema = SchemaSerDeUtils.toZNRecord(legacySchema);
    storedSchema.setSimpleField("futureSchemaSetting", "preserve");
    ZNRecord storedTable = _helixResourceManager.getPropertyStore().get(tablePath, null, AccessOption.PERSISTENT);
    ZkClient zkClient = new ZkClient.Builder()
        .setZkServer(_helixResourceManager.getHelixZkManager().getMetadataStoreConnectionString())
        .setZkSerializer(new ZNRecordSerializer()).build();
    try {
      assertTrue(accessor.create(fallbackRoot + schemaPath, storedSchema, AccessOption.PERSISTENT));
      assertTrue(accessor.create(fallbackRoot + tablePath, storedTable, AccessOption.PERSISTENT));
      assertTrue(accessor.set(fallbackRoot + schemaPath, storedSchema, AccessOption.PERSISTENT));
      assertTrue(accessor.set(fallbackRoot + tablePath, storedTable, AccessOption.PERSISTENT));
      AutoFallbackPropertyStore<ZNRecord> propertyStore = spy(new AutoFallbackPropertyStore<>(
          (ZkBaseDataAccessor<ZNRecord>) accessor, currentRoot, fallbackRoot));
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      doReturn(testRoot.substring(1)).when(resourceManager).getHelixClusterName();
      Field propertyStoreField = PinotHelixResourceManager.class.getDeclaredField("_propertyStore");
      propertyStoreField.setAccessible(true);
      propertyStoreField.set(resourceManager, propertyStore);
      doAnswer(invocation -> new ZkMultiWriteBuilder(zkClient, currentRoot)).when(resourceManager).multiWriteZK();
      doNothing().when(resourceManager).sendTableConfigRefreshMessage(tableName);
      doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(tableName);
      String schemaParent = schemaPath.substring(0, schemaPath.lastIndexOf('/'));
      doAnswer(invocation -> {
        // Remove the legacy definition after the helper reads it and before its promotion transaction executes.
        assertTrue(accessor.remove(fallbackRoot + schemaPath, AccessOption.PERSISTENT));
        return invocation.callRealMethod();
      }).when(propertyStore).create(eq(schemaParent), any(ZNRecord.class), eq(AccessOption.PERSISTENT));
      assertThrows(ConcurrentModificationException.class, () -> resourceManager.prepareTableConfigUpdate(tableName));
      assertFalse(accessor.exists(currentRoot + schemaPath, AccessOption.PERSISTENT));
      assertFalse(accessor.exists(currentRoot + tablePath, AccessOption.PERSISTENT));
      assertFalse(accessor.exists(fallbackRoot + schemaPath, AccessOption.PERSISTENT));
      doAnswer(invocation -> invocation.callRealMethod()).when(propertyStore)
          .create(eq(schemaParent), any(ZNRecord.class), eq(AccessOption.PERSISTENT));
      assertTrue(accessor.create(fallbackRoot + schemaPath, storedSchema, AccessOption.PERSISTENT));
      assertTrue(accessor.set(fallbackRoot + schemaPath, storedSchema, AccessOption.PERSISTENT));
      var legacySchemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      var legacyTableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
      assertNotNull(legacySchemaAndVersion);
      assertNotNull(legacyTableAndVersion);
      assertTrue(legacySchemaAndVersion.getRight() > 0);
      assertTrue(legacyTableAndVersion.getRight() > 0);
      resourceManager.prepareTableConfigUpdate(tableName);
      int generation = resourceManager.getConfigMigrationGeneration(schemaName);
      var schemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      var tableAndVersion = ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
      assertNotNull(schemaAndVersion);
      assertNotNull(tableAndVersion);
      assertEquals(schemaAndVersion.getRight().intValue(), 0);
      assertEquals(tableAndVersion.getRight().intValue(), 0);
      ZNRecord promotedSchema = accessor.get(currentRoot + schemaPath, null, AccessOption.PERSISTENT);
      assertNotNull(promotedSchema);
      assertEquals(promotedSchema.getSimpleFields(), storedSchema.getSimpleFields());
      TableConfig candidate = new TableConfig(tableAndVersion.getLeft());
      candidate.getValidationConfig().setRetentionTimeUnit("DAYS");
      candidate.getValidationConfig().setRetentionTimeValue("10");
      TableConfigUtils.validate(candidate, schemaAndVersion.getLeft(), null, tableAndVersion.getLeft());
      TableConfig migratedTable = new TableConfig(tableAndVersion.getLeft());
      migratedTable.setIngestionConfig(ingestion);
      ZNRecord migratedSchema = SchemaSerDeUtils.toZNRecord(createDummySchema(schemaName));
      migratedSchema.setSimpleField("futureSchemaSetting", "preserve");
      // The migrated current-root versions now equal the old fallback versions. Captured versions must use the
      // promoted root so that this equality cannot make the stale candidate appear current.
      new ZkMultiWriteBuilder(zkClient, currentRoot)
          .set(schemaPath, migratedSchema, 0)
          .set(tablePath, TableConfigSerDeUtils.toZNRecord(migratedTable), 0).execute();
      var migratedSchemaAndVersion = ZKMetadataProvider.getSchemaWithVersion(propertyStore, schemaName);
      var migratedTableAndVersion =
          ZKMetadataProvider.getTableConfigWithVersion(propertyStore, tableName, false, false);
      assertNotNull(migratedSchemaAndVersion);
      assertNotNull(migratedTableAndVersion);
      assertEquals(migratedSchemaAndVersion.getRight(), legacySchemaAndVersion.getRight());
      assertEquals(migratedTableAndVersion.getRight(), legacyTableAndVersion.getRight());
      assertThrows(ConcurrentModificationException.class,
          () -> resourceManager.updateTableConfig(candidate, false, tableAndVersion.getRight(),
              schemaAndVersion.getRight(), generation));
      assertEquals(ZKMetadataProvider.getTableConfig(propertyStore, tableName, false, false), migratedTable);
      verify(resourceManager, never()).sendTableConfigRefreshMessage(anyString());
      verify(resourceManager, never()).sendTableConfigSchemaRefreshMessage(anyString());

      TableConfig freshCandidate = new TableConfig(migratedTableAndVersion.getLeft());
      freshCandidate.getValidationConfig().setRetentionTimeUnit("DAYS");
      freshCandidate.getValidationConfig().setRetentionTimeValue("10");
      resourceManager.updateTableConfig(freshCandidate, false, migratedTableAndVersion.getRight(),
          migratedSchemaAndVersion.getRight(), generation);

      ZNRecord updatedTable = accessor.get(currentRoot + tablePath, null, AccessOption.PERSISTENT);
      assertNotNull(updatedTable);
      TableConfig updated = TableConfigSerDeUtils.fromZNRecord(updatedTable);
      assertEquals(updated.getValidationConfig().getRetentionTimeValue(), "10");
      assertEquals(updated.getIngestionConfig().getTransformConfigs(), ingestion.getTransformConfigs());
      assertEquals(accessor.get(fallbackRoot + tablePath, null, AccessOption.PERSISTENT).getSimpleFields(),
          storedTable.getSimpleFields());
      verify(resourceManager).sendTableConfigRefreshMessage(tableName);
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(tableName);
    } finally {
      zkClient.close();
      accessor.remove(testRoot, AccessOption.PERSISTENT);
      _helixResourceManager.deleteOfflineTable(schemaName);
      deleteSchema(schemaName);
    }
  }

  @Test
  public void testTableConfigMigrationPreservesRawTemplates()
      throws Exception {
    String rawTableName = "rawTableConfigMigration";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
        .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(offlineTableName);
    _helixResourceManager.addTable(tableConfig);
    String previousTenant = System.getProperty("MIGRATION_SERVER_TENANT");
    System.setProperty("MIGRATION_SERVER_TENANT", SERVER_TENANT_NAME);
    try {
      var configAndVersion = ZKMetadataProvider.getTableConfigWithVersion(
          _helixResourceManager.getPropertyStore(), offlineTableName, false, false);
      assertNotNull(configAndVersion);
      TableConfig rawConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant("${MIGRATION_SERVER_TENANT}").build();
      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      doNothing().when(resourceManager).sendTableConfigRefreshMessage(offlineTableName);
      doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);
      resourceManager.updateTableConfigForMigration(rawConfig, tableConfig, configAndVersion.getRight(),
          resourceManager.getConfigMigrationGeneration(rawTableName));

      TableConfig stored = ZKMetadataProvider.getTableConfig(
          _helixResourceManager.getPropertyStore(), offlineTableName, false, false);
      assertNotNull(stored);
      assertEquals(stored.getTenantConfig().getServer(), "${MIGRATION_SERVER_TENANT}");
      verify(resourceManager).sendTableConfigRefreshMessage(offlineTableName);
      verify(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);
    } finally {
      _helixResourceManager.deleteOfflineTable(rawTableName);
      deleteSchema(rawTableName);
      if (previousTenant == null) {
        System.clearProperty("MIGRATION_SERVER_TENANT");
      } else {
        System.setProperty("MIGRATION_SERVER_TENANT", previousTenant);
      }
    }
  }

  @Test
  public void testAutomaticMigrationRejectsUnknownStoredFields()
      throws Exception {
    String rawTableName = "unknownMigrationFields";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
        .setBrokerTenant(BROKER_TENANT_NAME).setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(offlineTableName);
    _helixResourceManager.addTable(tableConfig);
    int generation = _helixResourceManager.getConfigMigrationGeneration(rawTableName);
    var propertyStore = _helixResourceManager.getPropertyStore();
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(rawTableName);
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(offlineTableName);
    PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
    doNothing().when(resourceManager).sendTableConfigRefreshMessage(offlineTableName);
    doNothing().when(resourceManager).sendTableConfigSchemaRefreshMessage(offlineTableName);
    try {
      Schema original = createDummySchema(rawTableName);
      Schema migrated = createDummySchema(rawTableName);
      migrated.addField(new DimensionFieldSpec("migrated", DataType.STRING, true));
      for (int i = 0; i < 3; i++) {
        ZNRecord storedSchema = SchemaSerDeUtils.toZNRecord(original);
        ObjectNode schemaJson = (ObjectNode) JsonUtils.stringToJsonNode(storedSchema.getSimpleField("schemaJSON"));
        ObjectNode field = (ObjectNode) schemaJson.get("dimensionFieldSpecs").get(0);
        if (i == 0) {
          field.putObject("futureOptions");
        } else if (i == 1) {
          field.putArray("futureOptions");
        } else {
          storedSchema.setSimpleField("futureSetting", "retained");
          storedSchema.setMapField("futureMap", Map.of());
          storedSchema.setListField("futureList", List.of());
        }
        storedSchema.setSimpleField("schemaJSON", schemaJson.toString());
        assertTrue(propertyStore.set(schemaPath, storedSchema, AccessOption.PERSISTENT));
        Stat stat = new Stat();
        propertyStore.get(schemaPath, stat, AccessOption.PERSISTENT);
        assertFalse(resourceManager.updateSchema(migrated, stat.getVersion(), generation));
        assertEquals(propertyStore.get(schemaPath, null, AccessOption.PERSISTENT), storedSchema);

        ZNRecord storedTable = TableConfigSerDeUtils.toZNRecord(tableConfig);
        ObjectNode indexing =
            (ObjectNode) JsonUtils.stringToJsonNode(storedTable.getSimpleField(TableConfig.INDEXING_CONFIG_KEY));
        if (i == 0) {
          indexing.putObject("futureOptions");
        } else if (i == 1) {
          indexing.putArray("futureOptions");
        } else {
          storedTable.setListField("futureList", List.of());
        }
        storedTable.setSimpleField(TableConfig.INDEXING_CONFIG_KEY, indexing.toString());
        assertTrue(propertyStore.set(tablePath, storedTable, AccessOption.PERSISTENT));
        propertyStore.get(tablePath, stat, AccessOption.PERSISTENT);
        assertThrows(IllegalStateException.class,
            () -> resourceManager.updateTableConfigForMigration(tableConfig, tableConfig, stat.getVersion(),
                generation));
        assertEquals(propertyStore.get(tablePath, null, AccessOption.PERSISTENT), storedTable);
      }
      verify(resourceManager, never()).sendTableConfigRefreshMessage(offlineTableName);
      verify(resourceManager, never()).sendTableConfigSchemaRefreshMessage(offlineTableName);
    } finally {
      _helixResourceManager.deleteOfflineTable(rawTableName);
      deleteSchema(rawTableName);
    }
  }

  @Test
  public void testAtomicSchemaAndHybridConfigUpdateRollsBackOnSecondConfigRace()
      throws Exception {
    String rawTableName = "atomicHybridConfigRaceTest";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);
    addDummySchema(rawTableName);

    try {
      TableConfig initialOfflineConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME)
          .setServerTenant(SERVER_TENANT_NAME)
          .build();
      waitForEVToDisappear(offlineTableName);
      _helixResourceManager.addTable(initialOfflineConfig);
      TableConfig initialRealtimeConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(rawTableName)
          .setBrokerTenant(BROKER_TENANT_NAME)
          .setServerTenant(SERVER_TENANT_NAME)
          .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap())
          .build();
      waitForEVToDisappear(realtimeTableName);
      _helixResourceManager.addTable(initialRealtimeConfig);

      int generation = _helixResourceManager.getConfigMigrationGeneration(rawTableName);
      Pair<Schema, Integer> schemaSnapshot = _helixResourceManager.getSchemaWithVersion(rawTableName);
      Pair<TableConfig, Integer> offlineSnapshot =
          _helixResourceManager.getTableConfigWithVersion(offlineTableName, false, false);
      Pair<TableConfig, Integer> realtimeSnapshot =
          _helixResourceManager.getTableConfigWithVersion(realtimeTableName, false, false);
      assertNotNull(schemaSnapshot);
      assertNotNull(offlineSnapshot);
      assertNotNull(realtimeSnapshot);

      String originalSchemaDescription = schemaSnapshot.getLeft().getDescription();
      Schema updatedSchema = schemaSnapshot.getLeft();
      updatedSchema.setDescription("atomic update should roll back");
      TableConfig updatedOfflineConfig = new TableConfig(offlineSnapshot.getLeft());
      updatedOfflineConfig.setQueryConfig(new QueryConfig(11_000L, null, null, null, null, null));
      TableConfig updatedRealtimeConfig = new TableConfig(realtimeSnapshot.getLeft());
      updatedRealtimeConfig.setQueryConfig(new QueryConfig(22_000L, null, null, null, null, null));
      TableConfig interveningRealtimeConfig = new TableConfig(realtimeSnapshot.getLeft());
      interveningRealtimeConfig.setQueryConfig(new QueryConfig(33_000L, null, null, null, null, null));

      PinotHelixResourceManager resourceManager = spy(_helixResourceManager);
      doAnswer(invocation -> {
        assertTrue(ZKMetadataProvider.setTableConfig(
            _propertyStore, interveningRealtimeConfig, realtimeSnapshot.getRight()));
        return _helixResourceManager.multiWriteZK();
      }).when(resourceManager).multiWriteZK();

      Map<TableType, TableConfig> updates = new LinkedHashMap<>();
      updates.put(TableType.OFFLINE, updatedOfflineConfig);
      updates.put(TableType.REALTIME, updatedRealtimeConfig);
      Map<TableType, Integer> expectedVersions = new LinkedHashMap<>();
      expectedVersions.put(TableType.OFFLINE, offlineSnapshot.getRight());
      expectedVersions.put(TableType.REALTIME, realtimeSnapshot.getRight());

      assertThrows(TableConfigVersionMismatchException.class,
          () -> resourceManager.updateTableConfigsAtomically(
              updatedSchema, schemaSnapshot.getRight(), updates, expectedVersions, false, false, generation));
      verify(resourceManager).multiWriteZK();

      Pair<Schema, Integer> storedSchema = _helixResourceManager.getSchemaWithVersion(rawTableName);
      Pair<TableConfig, Integer> storedOfflineConfig =
          _helixResourceManager.getTableConfigWithVersion(offlineTableName, false, false);
      Pair<TableConfig, Integer> storedRealtimeConfig =
          _helixResourceManager.getTableConfigWithVersion(realtimeTableName, false, false);
      assertEquals(storedSchema.getRight(), schemaSnapshot.getRight());
      assertEquals(storedSchema.getLeft().getDescription(), originalSchemaDescription);
      assertEquals(storedOfflineConfig.getRight(), offlineSnapshot.getRight());
      assertNull(storedOfflineConfig.getLeft().getQueryConfig());
      assertEquals(storedRealtimeConfig.getRight().intValue(), realtimeSnapshot.getRight() + 1);
      assertEquals(storedRealtimeConfig.getLeft().getQueryConfig().getTimeoutMs(), Long.valueOf(33_000L));
    } finally {
      if (_helixResourceManager.hasOfflineTable(rawTableName)) {
        _helixResourceManager.deleteOfflineTable(rawTableName);
      }
      if (_helixResourceManager.hasRealtimeTable(rawTableName)) {
        _helixResourceManager.deleteRealtimeTable(rawTableName);
      }
      deleteSchema(rawTableName);
    }
  }

  /// Tests the code path where a subset of merged segments (from the original segmentsTo list)
  /// is passed to the endReplace API.
  /// @throws Exception
  @Test
  public void testSegmentReplacementWithCustomToSegments()
      throws Exception {
    // Create the table
    addDummySchema(RAW_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    List<String> segmentsFrom = List.of();
    List<String> segmentsTo = Arrays.asList("s20", "s21");
    String lineageEntryId =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom, segmentsTo, false, null);
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId,
            new EndReplaceSegmentsRequest(Arrays.asList("s9", "s6"), null)));
    // Try after new segments added to the table
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s20"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s20"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s21"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s21"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId,
        new EndReplaceSegmentsRequest(Arrays.asList("s21"), null));
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryId));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId).getSegmentsFrom(), segmentsFrom);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId).getState(), LineageEntryState.COMPLETED);
    // Delete the table
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertNull(segmentLineage);
  }

  @Test
  public void testSegmentReplacementRegular()
      throws Exception {
    // Create the table
    addDummySchema(RAW_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    // Add 5 segments
    for (int i = 0; i < 5; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 5);

    // Add 2 segments in batch
    List<String> segmentsFrom1 = List.of();
    List<String> segmentsTo1 = Arrays.asList("s5", "s6");
    String lineageEntryId1 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom1, segmentsTo1, false, null);
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryId1));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsFrom(), segmentsFrom1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsTo(), segmentsTo1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getState(), LineageEntryState.IN_PROGRESS);

    // Check invalid segmentsTo
    assertThrows(IllegalStateException.class,
        () -> _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, Arrays.asList("s1", "s2"),
            Arrays.asList("s3", "s4"), false, null));
    assertThrows(IllegalStateException.class,
        () -> _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, Arrays.asList("s1", "s2"),
            List.of("s2"), false, null));

    // Check invalid segmentsFrom
    assertThrows(IllegalStateException.class,
        () -> _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, Arrays.asList("s1", "s6"),
            List.of("s7"), false, null));

    // Invalid table
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(REALTIME_TABLE_NAME, lineageEntryId1, null));

    // Invalid table
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(REALTIME_TABLE_NAME, lineageEntryId1, null));
    // Invalid lineage entry id
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, "invalid", null));

    // New segments not available in the table
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId1, null));

    // Try after new segments added to the table
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s5"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s5"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s6"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s6"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId1, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryId1));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsFrom(), segmentsFrom1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsTo(), segmentsTo1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getState(), LineageEntryState.COMPLETED);

    // Replace 2 segments
    List<String> segmentsFrom2 = Arrays.asList("s1", "s2");
    List<String> segmentsTo2 = Arrays.asList("merged_t1_0", "merged_t1_1");
    String lineageEntryId2 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom2, segmentsTo2, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getSegmentsFrom(), segmentsFrom2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getSegmentsTo(), segmentsTo2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "merged_t1_0"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "merged_t1_0"));
    IdealState idealState = _helixResourceManager.getTableIdealState(OFFLINE_TABLE_NAME);
    assertNotNull(idealState);
    assertTrue(idealState.getPartitionSet().contains("merged_t1_0"));

    // Revert the entry with partial data uploaded without forceRevert
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.revertReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId2, false, null));

    // Revert the entry with partial data uploaded with forceRevert
    _helixResourceManager.revertReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId2, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getState(), LineageEntryState.REVERTED);

    // 'merged_t1_0' segment should be cleaned up
    idealState = _helixResourceManager.getTableIdealState(OFFLINE_TABLE_NAME);
    assertNotNull(idealState);
    assertFalse(idealState.getPartitionSet().contains("merged_t1_0"));

    // Start a new segment replacement since the above entry is reverted
    List<String> segmentsFrom3 = Arrays.asList("s1", "s2");
    List<String> segmentsTo3 = Arrays.asList("merged_t2_0", "merged_t2_1");
    String lineageEntryId3 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom3, segmentsTo3, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2, lineageEntryId3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsFrom(), segmentsFrom3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsTo(), segmentsTo3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "merged_t2_0"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "merged_t2_0"));

    // Without force cleanup, 'startReplaceSegments' again should fail because of duplicate segments on 'segmentFrom'
    List<String> segmentsFrom4 = Arrays.asList("s1", "s2");
    List<String> segmentsTo4 = Arrays.asList("merged_t3_0", "merged_t3_1");
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom4, segmentsTo4, false, null));

    // Test force clean up case
    String lineageEntryId4 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom4, segmentsTo4, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2, lineageEntryId3,
        lineageEntryId4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsFrom(), segmentsFrom3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsTo(), segmentsTo3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getState(), LineageEntryState.REVERTED);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getSegmentsFrom(), segmentsFrom4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getSegmentsTo(), segmentsTo4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getState(), LineageEntryState.IN_PROGRESS);

    // 'merged_t2_0' segment should be cleaned up
    idealState = _helixResourceManager.getTableIdealState(OFFLINE_TABLE_NAME);
    assertNotNull(idealState);
    assertFalse(idealState.getPartitionSet().contains("merged_t2_0"));

    // Upload segments again
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "merged_t3_0"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "merged_t3_0"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "merged_t3_1"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "merged_t3_1"));

    // Finish the replacement
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId4, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2, lineageEntryId3,
        lineageEntryId4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getSegmentsFrom(), segmentsFrom4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getSegmentsTo(), segmentsTo4);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId4).getState(), LineageEntryState.COMPLETED);

    // Check empty segmentsFrom won't revert previous lineage with empty segmentsFrom
    // Start a new segment replacement with empty segmentsFrom
    List<String> segmentsFrom5 = List.of();
    List<String> segmentsTo5 = Arrays.asList("s7", "s8");
    String lineageEntryId5 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom5, segmentsTo5, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2, lineageEntryId3,
        lineageEntryId4, lineageEntryId5);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getSegmentsFrom(), segmentsFrom5);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getSegmentsTo(), segmentsTo5);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getState(), LineageEntryState.IN_PROGRESS);

    // Assuming the replacement fails in the middle, rerunning the protocol with the same segmentsTo will go through,
    // and remove the previous lineage entry
    List<String> segmentsFrom6 = List.of();
    List<String> segmentsTo6 = Arrays.asList("s7", "s8");
    String lineageEntryId6 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom6, segmentsTo6, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryId1, lineageEntryId2, lineageEntryId3,
        lineageEntryId4, lineageEntryId6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getSegmentsFrom(), segmentsFrom6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getSegmentsTo(), segmentsTo6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s7"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s7"));

    // Start another new segment replacement with empty segmentsFrom, and check that previous lineages with empty
    // segmentsFrom are not reverted
    List<String> segmentsFrom7 = List.of();
    List<String> segmentsTo7 = Arrays.asList("s9", "s10");
    String lineageEntryId7 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom7, segmentsTo7, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getState(), LineageEntryState.IN_PROGRESS);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getState(), LineageEntryState.IN_PROGRESS);

    // Finish the replacement
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s9"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s9"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s10"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s10"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId7, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getState(), LineageEntryState.IN_PROGRESS);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getSegmentsFrom(), segmentsFrom7);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getSegmentsTo(), segmentsTo7);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getState(), LineageEntryState.COMPLETED);

    // Check partial overlap reverts previous lineage
    // Start a new segment replacement with non-empty segmentsFrom
    List<String> segmentsFrom8 = Arrays.asList("s9", "s10");
    List<String> segmentsTo8 = Arrays.asList("s11", "s12");
    String lineageEntryId8 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom8, segmentsTo8, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 7);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getSegmentsFrom(), segmentsFrom8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getSegmentsTo(), segmentsTo8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s11"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s11"));

    // Start another new segment replacement with segmentsFrom overlapping with previous lineage, and check that
    // previous lineages with overlapped segmentsFrom are reverted
    List<String> segmentsFrom9 = Arrays.asList("s0", "s9");
    List<String> segmentsTo9 = Arrays.asList("s13", "s14");
    String lineageEntryId9 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom9, segmentsTo9, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getState(), LineageEntryState.REVERTED);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getState(), LineageEntryState.IN_PROGRESS);

    // Finish the replacement
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s13"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s13"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s14"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s14"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId9, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsFrom(), segmentsFrom9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsTo(), segmentsTo9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getState(), LineageEntryState.COMPLETED);

    // Check endReplaceSegments is idempotent
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId9, null);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getState(), LineageEntryState.COMPLETED);

    // Test empty segmentsTo. This is a special case where we are atomically removing segments.
    List<String> segmentsFrom10 = Arrays.asList("s13", "s14");
    List<String> segmentsTo10 = List.of();
    String lineageEntryId10 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom10, segmentsTo10, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getState(), LineageEntryState.IN_PROGRESS);
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId10, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsFrom(), segmentsFrom10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsTo(), segmentsTo10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getState(), LineageEntryState.COMPLETED);

    // Delete the table
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertNull(segmentLineage);
  }

  /// Run A completes its replacement after run B's `startReplaceSegments` passed the existence check before the lineage
  /// lock but before B takes the lock. B must be rejected instead of adding a second 'COMPLETED' entry for the same
  /// 'segmentsFrom', even with 'forceCleanup = true'.
  @Test
  public void testStartReplaceSegmentsForceCleanupRejectsConcurrentlyCompletedEntry()
      throws Exception {
    addDummySchema(RAW_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);
    for (int i = 0; i < 3; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }

    // Run A starts replacing (s0, s1) -> (a0) and uploads its data, but has not ended yet
    List<String> segmentsFrom = Arrays.asList("s0", "s1");
    String lineageEntryIdA =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom, List.of("a0"), true, null);
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "a0"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "a0"));

    Throwable failure = startReplaceSegmentsWhileEndingOtherEntry(segmentsFrom, List.of("b0"), lineageEntryIdA);
    assertTrue(failure instanceof IllegalStateException, String.valueOf(failure));
    assertTrue(failure.getMessage().contains("Segment: s0 from 'segmentsFrom' does not exist"), failure.getMessage());

    // Only A's entry exists, and nothing from run B is left behind
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryIdA));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryIdA).getState(), LineageEntryState.COMPLETED);

    // Partial overlap is rejected by the check before the lineage lock because s1 is already replaced
    try {
      _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, Arrays.asList("s1", "s2"), List.of("b1"), true,
          null);
      fail("Expected startReplaceSegments to reject partially overlapping segmentsFrom");
    } catch (RuntimeException e) {
      Throwable rootCause = e;
      while (rootCause.getCause() != null) {
        rootCause = rootCause.getCause();
      }
      assertTrue(rootCause instanceof IllegalStateException);
      assertTrue(rootCause.getMessage().contains("does not exist"), rootCause.getMessage());
    }
    // A disjoint start is still accepted
    String lineageEntryIdC =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, List.of("s2"), List.of("c0"), true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertSetEquals(segmentLineage.getLineageEntryIds(), lineageEntryIdA, lineageEntryIdC);

    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
  }

  /// Initial push variant with empty 'segmentsFrom': run A completes after run B passed the check before the lineage
  /// lock. B reuses A's 'segmentsTo', which A has now committed, so B must be rejected. Otherwise reverting B would
  /// delete A's data.
  @Test
  public void testStartReplaceSegmentsForceCleanupRejectsConcurrentlyCommittedSegmentsTo()
      throws Exception {
    addDummySchema(RAW_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    // Run A starts pushing (a0) and uploads its data, but has not ended yet
    String lineageEntryIdA =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, List.of(), List.of("a0"), true, null);
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "a0"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "a0"));

    Throwable failure = startReplaceSegmentsWhileEndingOtherEntry(List.of(), Arrays.asList("a0", "b1"),
        lineageEntryIdA);
    assertTrue(failure instanceof IllegalStateException, String.valueOf(failure));
    assertTrue(failure.getMessage().contains("Segment: a0 from 'segmentsTo' exists"), failure.getMessage());

    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryIdA));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryIdA).getState(), LineageEntryState.COMPLETED);
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), List.of("a0"));

    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
  }

  /// Runs `startReplaceSegments` with 'forceCleanup = true' on another thread, waits until it has passed the checks
  /// before the lineage lock and is blocked on that lock, then ends 'lineageEntryIdToEnd'. Returns the root cause of
  /// the start's failure.
  private Throwable startReplaceSegmentsWhileEndingOtherEntry(List<String> segmentsFrom, List<String> segmentsTo,
      String lineageEntryIdToEnd)
      throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<String> start;
      // 'synchronized' is reentrant, so this thread can still end the other entry while holding the lineage lock
      Object lineageLock = _helixResourceManager.getLineageUpdaterLock(OFFLINE_TABLE_NAME);
      int lineageLockIdentity = System.identityHashCode(lineageLock);
      synchronized (lineageLock) {
        AtomicReference<Thread> startThread = new AtomicReference<>();
        start = executor.submit(() -> {
          startThread.set(Thread.currentThread());
          return _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom, segmentsTo, true, null);
        });
        // Thread.State.BLOCKED alone can mean another monitor
        TestUtils.waitForCondition(aVoid -> {
          Thread thread = startThread.get();
          if (thread == null) {
            return false;
          }
          ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
          if (threadInfo == null || threadInfo.getThreadState() != Thread.State.BLOCKED) {
            return false;
          }
          LockInfo lockInfo = threadInfo.getLockInfo();
          return lockInfo != null && lockInfo.getIdentityHashCode() == lineageLockIdentity;
        }, 10_000L, "startReplaceSegments did not reach the lineage lock");
        _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryIdToEnd, null);
      }

      String lineageEntryId;
      try {
        lineageEntryId = start.get(30, TimeUnit.SECONDS);
      } catch (ExecutionException e) {
        Throwable failure = e.getCause();
        while (failure.getCause() != null) {
          failure = failure.getCause();
        }
        return failure;
      }
      throw new AssertionError("startReplaceSegments should be rejected, but created lineage entry: " + lineageEntryId);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testSegmentReplacementForRefresh()
      throws Exception {
    // Create the table
    addDummySchema(RAW_TABLE_NAME);
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(null, "REFRESH", "DAILY"));
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME).setIngestionConfig(ingestionConfig).build();
    waitForEVToDisappear(tableConfig.getTableName());
    _helixResourceManager.addTable(tableConfig);

    // Add 3 segments
    for (int i = 0; i < 3; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }
    List<String> segmentsForTable = _helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false);
    assertEquals(segmentsForTable.size(), 3);

    // Start segment replacement protocol with (s0, s1, s2) -> (s3, s4, s5)
    List<String> segmentsFrom1 = Arrays.asList("s0", "s1", "s2");
    List<String> segmentsTo1 = Arrays.asList("s3", "s4", "s5");
    String lineageEntryId1 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom1, segmentsTo1, false, null);
    SegmentLineage segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryId1));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsFrom(), segmentsFrom1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsTo(), segmentsTo1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getState(), LineageEntryState.IN_PROGRESS);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s0", "s1", "s2");

    // Add new segments
    for (int i = 3; i < 6; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s0", "s1", "s2", "s3", "s4",
        "s5");
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s0", "s1", "s2");

    // Call end segment replacements
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId1, null);
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 6);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s3", "s4", "s5");
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds(), Set.of(lineageEntryId1));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsFrom(), segmentsFrom1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getSegmentsTo(), segmentsTo1);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId1).getState(), LineageEntryState.COMPLETED);

    // Start the new protocol with "forceCleanup = false" so there will be no proactive clean-up happening
    // (s3, s4, s5) -> (s6, s7, s8)
    List<String> segmentsFrom2 = Arrays.asList("s3", "s4", "s5");
    List<String> segmentsTo2 = Arrays.asList("s6", "s7", "s8");
    String lineageEntryId2 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom2, segmentsTo2, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getSegmentsFrom(), segmentsFrom2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getSegmentsTo(), segmentsTo2);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getState(), LineageEntryState.IN_PROGRESS);
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 6);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s3", "s4", "s5");

    // Reverting the first entry should fail
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.revertReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId1, false, null));

    // Add partial segments to indicate incomplete protocol
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s6"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s6"));
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 7);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s3", "s4", "s5");

    // Start the new protocol (s3, s4, s5) -> (s9, s10, s11) with "forceCleanup = true" to check if 2 different
    // proactive clean-up mechanism works:
    //
    // 1. the previous lineage entry (s3, s4, s5) -> (s6, s7, s8) should be "REVERTED"
    // 2. the older segments (s0, s1, s2) need to be cleaned up because we are about to upload the 3rd data snapshot
    List<String> segmentsFrom3 = Arrays.asList("s3", "s4", "s5");
    List<String> segmentsTo3 = Arrays.asList("s9", "s10", "s11");
    String lineageEntryId3 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom3, segmentsTo3, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntryIds().size(), 3);

    // Check that the previous entry gets reverted
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId2).getState(), LineageEntryState.REVERTED);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsFrom(), segmentsFrom3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getSegmentsTo(), segmentsTo3);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId3).getState(), LineageEntryState.IN_PROGRESS);

    // Check that the segments from the older lineage gets deleted
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s3", "s4", "s5");
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s3", "s4", "s5");

    // Invoking end segment replacement for the reverted entry should fail
    assertThrows(RuntimeException.class,
        () -> _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId2, null));

    // Add new segments
    for (int i = 9; i < 12; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }

    // Call end segment replacements
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId3, null);
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 6);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s9", "s10", "s11");

    // We clean up "segmentsTo" for the lineage entry with "REVERTED" state in 2 places:
    // 1. revertReplaceSegments API will delete segmentsTo
    // 2. startReplaceSegments API will also try to clean up segmentsTo for REVERTED lineage

    // Call revert segment replacements (s3, s4, s5) <- (s9, s10, s11) to check if the revertReplaceSegments correctly
    // deleted (s9, s10, s11).
    _helixResourceManager.revertReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId3, false, null);
    assertEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false).size(), 3);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s3", "s4", "s5");

    // Re-upload (s9, s10, s11) to test the segment clean up from startReplaceSegments
    // Wait for the segment ZK metadata to be deleted
    TestUtils.waitForCondition(aVoid -> {
      for (int i = 9; i < 12; i++) {
        if (ZKMetadataProvider.isSegmentExisted(_propertyStore, OFFLINE_TABLE_NAME, "s" + i)) {
          return false;
        }
      }
      return true;
    }, 10000L, "Failed to clean up ZK metadata for segments");
    for (int i = 9; i < 12; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s3", "s4", "s5", "s9", "s10",
        "s11");

    // Call startReplaceSegments with (s3, s4, s5) -> (s12, s13, s14), which should clean up (s9, s10, s11)
    List<String> segmentsFrom4 = Arrays.asList("s3", "s4", "s5");
    List<String> segmentsTo4 = Arrays.asList("s12", "s13", "s14");
    String lineageEntryId4 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom4, segmentsTo4, true, null);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s3", "s4", "s5");

    // Upload the new segments (s12, s13, s14)
    for (int i = 12; i < 15; i++) {
      _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
          SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s" + i),
          getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s" + i));
    }

    // Call endReplaceSegments to start to use (s12, s13, s14)
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId4, null);
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, false), "s3", "s4", "s5", "s12", "s13",
        "s14");
    assertSetEquals(_helixResourceManager.getSegmentsFor(OFFLINE_TABLE_NAME, true), "s12", "s13", "s14");

    // Check empty segmentsFrom won't revert previous lineage with empty segmentsFrom
    // Start a new segment replacement with empty segmentsFrom
    List<String> segmentsFrom5 = List.of();
    List<String> segmentsTo5 = Arrays.asList("s15", "s16");
    String lineageEntryId5 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom5, segmentsTo5, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getSegmentsFrom(), segmentsFrom5);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getSegmentsTo(), segmentsTo5);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s15"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s15"));

    // Start another new segment replacement with empty segmentsFrom, and check that previous lineages with empty
    // segmentsFrom are not reverted
    List<String> segmentsFrom6 = List.of();
    List<String> segmentsTo6 = Arrays.asList("s17", "s18");
    String lineageEntryId6 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom6, segmentsTo6, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId5).getState(), LineageEntryState.IN_PROGRESS);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getState(), LineageEntryState.IN_PROGRESS);

    // Finish the replacement
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s17"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s17"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s18"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s18"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId6, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getSegmentsFrom(), segmentsFrom6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getSegmentsTo(), segmentsTo6);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId6).getState(), LineageEntryState.COMPLETED);

    // Check partial overlap of segmentsFrom reverts previous lineage
    // Start a new segment replacement with non-empty segmentsFrom
    List<String> segmentsFrom7 = Arrays.asList("s17", "s18");
    List<String> segmentsTo7 = Arrays.asList("s19", "s20");
    String lineageEntryId7 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom7, segmentsTo7, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getSegmentsFrom(), segmentsFrom7);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getSegmentsTo(), segmentsTo7);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getState(), LineageEntryState.IN_PROGRESS);

    // Upload partial data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s19"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s19"));

    // Start another new segment replacement with segmentsFrom overlapping with previous lineage, and check that
    // previous lineages with overlapped segmentsFrom are reverted
    List<String> segmentsFrom8 = Arrays.asList("s14", "s17");
    List<String> segmentsTo8 = Arrays.asList("s21", "s22");
    String lineageEntryId8 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom8, segmentsTo8, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId7).getState(), LineageEntryState.REVERTED);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getState(), LineageEntryState.IN_PROGRESS);

    // Finish the replacement
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s21"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s21"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s22"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s22"));

    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId8, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getSegmentsFrom(), segmentsFrom8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getSegmentsTo(), segmentsTo8);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId8).getState(), LineageEntryState.COMPLETED);

    // Check partial overlap of segmentsTo reverts previous lineage
    // Start a new segment replacement with non-empty segmentsFrom
    List<String> segmentsFrom9 = Arrays.asList("s21", "s22");
    List<String> segmentsTo9 = Arrays.asList("s23", "s24");
    String lineageEntryId9 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom9, segmentsTo9, false, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsFrom(), segmentsFrom9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsTo(), segmentsTo9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getState(), LineageEntryState.IN_PROGRESS);

    // Upload data
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s23"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s23"));
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s24"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s24"));

    // Start another new segment replacement with segmentsTo overlapping with previous lineage, and check that previous
    // lineages with overlapped segmentsTo are reverted
    List<String> segmentsFrom10 = Arrays.asList("s21", "s22");
    List<String> segmentsTo10 = Arrays.asList("s24", "s25");
    String lineageEntryId10 =
        _helixResourceManager.startReplaceSegments(OFFLINE_TABLE_NAME, segmentsFrom10, segmentsTo10, true, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsFrom(), segmentsFrom9);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getSegmentsTo(), List.of("s23"));
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId9).getState(), LineageEntryState.REVERTED);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsFrom(), segmentsFrom10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsTo(), segmentsTo10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getState(), LineageEntryState.IN_PROGRESS);

    // Finish the replacement
    _helixResourceManager.addNewSegment(OFFLINE_TABLE_NAME,
        SegmentMetadataMockUtils.mockSegmentMetadata(OFFLINE_TABLE_NAME, "s25"),
        getDownloadURL(_controllerDataDir, RAW_TABLE_NAME, "s25"));
    _helixResourceManager.endReplaceSegments(OFFLINE_TABLE_NAME, lineageEntryId10, null);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsFrom(), segmentsFrom10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getSegmentsTo(), segmentsTo10);
    assertEquals(segmentLineage.getLineageEntry(lineageEntryId10).getState(), LineageEntryState.COMPLETED);

    // Delete the table
    _helixResourceManager.deleteOfflineTable(RAW_TABLE_NAME);
    segmentLineage = SegmentLineageAccessHelper.getSegmentLineage(_propertyStore, OFFLINE_TABLE_NAME);
    assertNull(segmentLineage);
  }

  private String getDownloadURL(String controllerDataDir, String rawTableName, String segmentId) {
    return URIUtils.getUri(controllerDataDir, rawTableName, URIUtils.encode(segmentId)).toString();
  }

  private static void assertSetEquals(Collection<String> actual, String... expected) {
    Set<String> actualSet = actual instanceof Set ? (Set<String>) actual : new HashSet<>(actual);
    assertEquals(actualSet, new HashSet<>(Arrays.asList(expected)));
  }

  @Test
  public void testGetConsumerWatermarks()
      throws Exception {
    String rawTableName = "watermarksTable";
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);

    // Test table not found
    assertThrows(TableNotFoundException.class, () -> _helixResourceManager.getConsumerWatermarks(rawTableName));

    // Setup table
    addDummySchema(rawTableName);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(rawTableName).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME)
            .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap()).build();
    _helixResourceManager.addTable(tableConfig);

    // Setup mocks
    PinotLLCRealtimeSegmentManager mockSegmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    Field llcManagerField = PinotHelixResourceManager.class.getDeclaredField("_pinotLLCRealtimeSegmentManager");
    llcManagerField.setAccessible(true);
    PinotLLCRealtimeSegmentManager originalLlcManager =
        (PinotLLCRealtimeSegmentManager) llcManagerField.get(_helixResourceManager);
    llcManagerField.set(_helixResourceManager, mockSegmentManager);

    Field helixAdminField = PinotHelixResourceManager.class.getDeclaredField("_helixAdmin");
    helixAdminField.setAccessible(true);
    HelixAdmin originalHelixAdmin = (HelixAdmin) helixAdminField.get(_helixResourceManager);
    HelixAdmin spyHelixAdmin = spy(originalHelixAdmin);
    helixAdminField.set(_helixResourceManager, spyHelixAdmin);

    IdealState idealState = new IdealState(realtimeTableName);
    doReturn(idealState).when(spyHelixAdmin).getResourceIdealState(any(), eq(realtimeTableName));

    // Test happy path
    PartitionGroupConsumptionStatus doneStatus = new PartitionGroupConsumptionStatus(0, 100,
        new LongMsgOffset(123), new LongMsgOffset(456), "done");
    PartitionGroupConsumptionStatus inProgressStatus =
        new PartitionGroupConsumptionStatus(1, 200, new LongMsgOffset(789), null, "IN_PROGRESS");
    when(mockSegmentManager.getPartitionGroupConsumptionStatusList(any(), any()))
        .thenReturn(Arrays.asList(doneStatus, inProgressStatus));

    WatermarkInductionResult waterMarkInductionResult = _helixResourceManager.getConsumerWatermarks(rawTableName);
    assertEquals(waterMarkInductionResult.getWatermarks().size(), 2);
    WatermarkInductionResult.Watermark doneWatermark = waterMarkInductionResult.getWatermarks().get(0);
    assertEquals(doneWatermark.getPartitionGroupId(), 0);
    assertEquals(doneWatermark.getSequenceNumber(), 101L);
    assertEquals(doneWatermark.getOffset(), 456L);
    WatermarkInductionResult.Watermark inProgressWatermark = waterMarkInductionResult.getWatermarks().get(1);
    assertEquals(inProgressWatermark.getPartitionGroupId(), 1);
    assertEquals(inProgressWatermark.getSequenceNumber(), 200L);
    assertEquals(inProgressWatermark.getOffset(), 789L);

    // recover the original values
    helixAdminField.set(_helixResourceManager, originalHelixAdmin);
    llcManagerField.set(_helixResourceManager, originalLlcManager);
    // Cleanup
    _helixResourceManager.deleteRealtimeTable(rawTableName);
    deleteSchema(rawTableName);
  }

  /// Happy-path coverage for [PinotHelixResourceManager#multiWriteZK()]: pre-creates two
  /// segment ZK metadata znodes, atomically updates both via a single multi() transaction, then
  /// reads back through the property store and asserts the mutated fields round-tripped. Verifies
  /// the dedicated multi-write ZkClient is built correctly and the ZNRecord serialization /
  /// deserialization path matches what the rest of the controller uses.
  @Test
  public void testMultiWriteZkSegmentMetadataUpdates()
      throws Exception {
    String segName1 = "multiWriteZk_seg_1";
    String segName2 = "multiWriteZk_seg_2";
    SegmentZKMetadata seg1 = new SegmentZKMetadata(segName1);
    seg1.setCrc(1L);
    seg1.setTotalDocs(10L);
    SegmentZKMetadata seg2 = new SegmentZKMetadata(segName2);
    seg2.setCrc(2L);
    seg2.setTotalDocs(20L);
    assertTrue(ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, seg1));
    assertTrue(ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, seg2));

    // Mutate both and submit as a single atomic transaction.
    seg1.setCrc(11L);
    seg1.setTotalDocs(110L);
    seg2.setCrc(22L);
    seg2.setTotalDocs(220L);
    String path1 = ZKMetadataProvider.constructPropertyStorePathForSegment(OFFLINE_TABLE_NAME, segName1);
    String path2 = ZKMetadataProvider.constructPropertyStorePathForSegment(OFFLINE_TABLE_NAME, segName2);
    _helixResourceManager.multiWriteZK()
        .set(path1, seg1.toZNRecord())
        .set(path2, seg2.toZNRecord())
        .execute();

    SegmentZKMetadata read1 = ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segName1);
    SegmentZKMetadata read2 = ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segName2);
    assertNotNull(read1);
    assertNotNull(read2);
    assertEquals(read1.getCrc(), 11L);
    assertEquals(read1.getTotalDocs(), 110L);
    assertEquals(read2.getCrc(), 22L);
    assertEquals(read2.getTotalDocs(), 220L);

    // Cleanup
    assertTrue(ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segName1));
    assertTrue(ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME, segName2));
  }

  private static final String REMOVAL_TEST_TABLE = "removeSegmentsZKMetadataTest_REALTIME";

  /// Creates the IdealState of the removal test table with the given segment, and IN_PROGRESS segment ZK metadata for
  /// the given segments.
  private void setUpRemovalTestTable(String segmentInIdealState, List<String> segmentsWithZKMetadata) {
    IdealState idealState = new IdealState(REMOVAL_TEST_TABLE);
    idealState.setStateModelDefRef(
        PinotHelixSegmentOnlineOfflineStateModelGenerator.PINOT_SEGMENT_ONLINE_OFFLINE_STATE_MODEL);
    idealState.setRebalanceMode(IdealState.RebalanceMode.CUSTOMIZED);
    idealState.setReplicas("1");
    idealState.setNumPartitions(1);
    idealState.setPartitionState(segmentInIdealState, "Server_unknown_0", Helix.StateModel.SegmentStateModel.ONLINE);
    _helixResourceManager.getHelixAdmin().addResource(getHelixClusterName(), REMOVAL_TEST_TABLE, idealState);
    for (String segmentName : segmentsWithZKMetadata) {
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      segmentZKMetadata.setStatus(Segment.Realtime.Status.IN_PROGRESS);
      assertTrue(ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentZKMetadata));
    }
  }

  private void tearDownRemovalTestTable(List<String> segmentNames) {
    _helixResourceManager.getHelixAdmin().dropResource(getHelixClusterName(), REMOVAL_TEST_TABLE);
    for (String segmentName : segmentNames) {
      ZKMetadataProvider.removeSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentName);
    }
  }

  /// Covers [PinotHelixResourceManager#removeInProgressSegmentsZKMetadataNotInIdealState]: removes the ZK metadata of
  /// the IN_PROGRESS segments that are not in the IdealState, and keeps the others. The removal writes the unchanged
  /// IdealState, so an IdealState update that read the IdealState before fails.
  @Test
  public void testRemoveInProgressSegmentsZKMetadataNotInIdealState() {
    String segmentInIdealState = "segmentInIdealState";
    String segmentNotInIdealState = "segmentNotInIdealState";
    String doneSegmentNotInIdealState = "doneSegmentNotInIdealState";
    List<String> segments = List.of(segmentInIdealState, segmentNotInIdealState, doneSegmentNotInIdealState);
    setUpRemovalTestTable(segmentInIdealState, segments);
    try {
      SegmentZKMetadata doneSegmentZKMetadata = new SegmentZKMetadata(doneSegmentNotInIdealState);
      doneSegmentZKMetadata.setStatus(Segment.Realtime.Status.DONE);
      assertTrue(ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, doneSegmentZKMetadata));
      IdealState idealStateBefore = _helixResourceManager.getTableIdealState(REMOVAL_TEST_TABLE);

      List<String> segmentsToRemove = new ArrayList<>(segments);
      segmentsToRemove.add("segmentWithoutZKMetadata");
      assertEquals(_helixResourceManager.removeInProgressSegmentsZKMetadataNotInIdealState(REMOVAL_TEST_TABLE,
          segmentsToRemove), Set.of(segmentNotInIdealState));
      assertNotNull(ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentInIdealState));
      assertNull(ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentNotInIdealState));
      assertNotNull(
          ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, doneSegmentNotInIdealState));
      IdealState idealStateAfter = _helixResourceManager.getTableIdealState(REMOVAL_TEST_TABLE);
      assertEquals(idealStateAfter.getRecord().getMapFields(), idealStateBefore.getRecord().getMapFields());
      String idealStatePath = PropertyPathBuilder.idealState(getHelixClusterName(), REMOVAL_TEST_TABLE);
      // An IdealState update based on the IdealState read before the removal fails
      assertThrows(ZkBadVersionException.class,
          () -> _helixResourceManager.getHelixZkManager().getHelixDataAccessor().getBaseDataAccessor()
              .set(idealStatePath, idealStateBefore.getRecord(), idealStateBefore.getRecord().getVersion(),
                  AccessOption.PERSISTENT));

      // The table was deleted
      assertEquals(_helixResourceManager.removeInProgressSegmentsZKMetadataNotInIdealState("deletedTable_REALTIME",
          segments), Set.of());

      // Nothing to remove: the IdealState is not written
      assertEquals(_helixResourceManager.removeInProgressSegmentsZKMetadataNotInIdealState(REMOVAL_TEST_TABLE,
          segmentsToRemove), Set.of());
      assertEquals(_helixResourceManager.getTableIdealState(REMOVAL_TEST_TABLE).getRecord().getVersion(),
          idealStateAfter.getRecord().getVersion());
    } finally {
      tearDownRemovalTestTable(segments);
    }
  }

  /// Another controller adds the segment to the IdealState after the removal read the IdealState, e.g.
  /// RealtimeSegmentValidationManager repairing the partition with it. The removal must keep its ZK metadata.
  @Test
  public void testRemoveInProgressSegmentsZKMetadataKeepsSegmentAddedToIdealStateConcurrently() {
    String segmentInIdealState = "segmentInIdealState";
    String segmentToRemove = "segmentToRemove";
    setUpRemovalTestTable(segmentInIdealState, List.of(segmentToRemove));
    try {
      AtomicBoolean added = new AtomicBoolean();
      Runnable addToIdealState = () -> {
        if (added.compareAndSet(false, true)) {
          IdealState idealState = _helixResourceManager.getTableIdealState(REMOVAL_TEST_TABLE);
          idealState.setPartitionState(segmentToRemove, "Server_unknown_0",
              Helix.StateModel.SegmentStateModel.CONSUMING);
          _helixResourceManager.getHelixAdmin()
              .setResourceIdealState(getHelixClusterName(), REMOVAL_TEST_TABLE, idealState);
        }
      };

      assertEquals(_helixResourceManager.removeInProgressSegmentsZKMetadataNotInIdealState(REMOVAL_TEST_TABLE,
          List.of(segmentToRemove), addToIdealState), Set.of());
      assertTrue(added.get());
      assertNotNull(ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentToRemove));
      assertNotNull(_helixResourceManager.getTableIdealState(REMOVAL_TEST_TABLE).getInstanceStateMap(segmentToRemove));
    } finally {
      tearDownRemovalTestTable(List.of(segmentToRemove));
    }
  }

  /// The segment ZK metadata is overwritten after the removal read it, e.g. by an upload of a segment with the same
  /// name. The removal must keep the new ZK metadata.
  @Test
  public void testRemoveInProgressSegmentsZKMetadataKeepsSegmentZKMetadataReplacedConcurrently() {
    String segmentInIdealState = "segmentInIdealState";
    String segmentToRemove = "segmentToRemove";
    setUpRemovalTestTable(segmentInIdealState, List.of(segmentToRemove));
    try {
      AtomicBoolean replaced = new AtomicBoolean();
      Runnable replaceSegmentZKMetadata = () -> {
        if (replaced.compareAndSet(false, true)) {
          SegmentZKMetadata uploadedSegmentZKMetadata = new SegmentZKMetadata(segmentToRemove);
          uploadedSegmentZKMetadata.setStatus(Segment.Realtime.Status.UPLOADED);
          assertTrue(
              ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, uploadedSegmentZKMetadata));
        }
      };

      assertEquals(_helixResourceManager.removeInProgressSegmentsZKMetadataNotInIdealState(REMOVAL_TEST_TABLE,
          List.of(segmentToRemove), replaceSegmentZKMetadata), Set.of());
      assertTrue(replaced.get());
      assertEquals(ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, REMOVAL_TEST_TABLE, segmentToRemove)
          .getStatus(), Segment.Realtime.Status.UPLOADED);
    } finally {
      tearDownRemovalTestTable(List.of(segmentToRemove));
    }
  }

  @AfterClass
  public void tearDown() {
    stopFakeInstances();
    stopController();
    stopZk();
  }

  @Test
  public void testAddRealtimeTableWithConsumingMetadata()
      throws Exception {
    final String rawTableName = "testTable2";
    final String realtimeTableName = rawTableName + "_REALTIME";
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(rawTableName).setBrokerTenant(BROKER_TENANT_NAME)
            .setServerTenant(SERVER_TENANT_NAME)
            .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap()).build();
    waitForEVToDisappear(tableConfig.getTableName());
    addDummySchema(rawTableName);

    StreamConfig streamConfig = new StreamConfig(rawTableName + "_REALTIME",
        FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap());
    PartitionGroupMetadata metadata0 =
        new PartitionGroupMetadata(0, mock(StreamPartitionMsgOffset.class), 5);
    PartitionGroupMetadata metadata1 =
        new PartitionGroupMetadata(1, mock(StreamPartitionMsgOffset.class), 10);
    List<StreamMetadata> streamMetadataList = List.of(
        new StreamMetadata(streamConfig, 2, Arrays.asList(metadata0, metadata1)));

    _helixResourceManager.addTable(tableConfig, streamMetadataList);

    IdealState idealState = _helixResourceManager.getTableIdealState(realtimeTableName);
    assertNotNull(idealState);
    assertEquals(idealState.getPartitionSet().size(), 2);

    for (String segmentName : idealState.getPartitionSet()) {
      LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
      int partitionGroupId = llcSegmentName.getPartitionGroupId();
      if (partitionGroupId == 0) {
        assertEquals(llcSegmentName.getSequenceNumber(), 5);
      } else if (partitionGroupId == 1) {
        assertEquals(llcSegmentName.getSequenceNumber(), 10);
      } else {
        fail("Unexpected partition group id: " + partitionGroupId);
      }
    }

    _helixResourceManager.deleteRealtimeTable(rawTableName);
    deleteSchema(rawTableName);
  }
}
