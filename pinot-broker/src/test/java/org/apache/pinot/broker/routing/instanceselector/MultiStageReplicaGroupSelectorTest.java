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
package org.apache.pinot.broker.routing.instanceselector;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.assignment.InstancePartitions;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.UploadedRealtimeSegmentName;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.TableConfig;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.apache.pinot.broker.routing.instanceselector.SelectionResultTestUtils.getSegmentToInstanceMap;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class MultiStageReplicaGroupSelectorTest {
  private static final String TABLE_NAME = "testTable_REALTIME";
  private final static List<String> SEGMENTS =
      Arrays.asList("segment0", "segment1", "segment2", "segment3", "segment4", "segment5", "segment6", "segment7",
          "segment8", "segment9", "segment10", "segment11");

  private static final Map<String, ServerInstance> EMPTY_SERVER_MAP = Map.of();

  private static final InstanceSelectorConfig INSTANCE_SELECTOR_CONFIG = new InstanceSelectorConfig(false, 300, false);
  private AutoCloseable _mocks;
  @Mock
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;
  @Mock
  private BrokerMetrics _brokerMetrics;
  @Mock
  private BrokerRequest _brokerRequest;
  @Mock
  private PinotQuery _pinotQuery;
  @Mock
  private TableConfig _tableConfig;

  private static List<String> getSegments() {
    return SEGMENTS;
  }

  private static LLCSegmentName getLLCSegmentName(long epochMillis) {
    return new LLCSegmentName(TABLE_NAME, 1 /* partitionGroup */, 2 /* seqNum */, epochMillis);
  }

  @BeforeMethod
  public void setUp() {
    _mocks = MockitoAnnotations.openMocks(this);
    when(_brokerRequest.getPinotQuery()).thenReturn(_pinotQuery);
    when(_pinotQuery.getQueryOptions()).thenReturn(null);
    when(_tableConfig.getTableName()).thenReturn(TABLE_NAME);
  }

  @AfterMethod
  public void tearDown() throws Exception {
    _mocks.close();
  }

  @Test
  public void testBasicReplicaGroupSelection() {
    // Create instance-partitions with two replica-groups and 1 partition. Each replica-group has 2 instances.
    List<String> replicaGroup0 = List.of("instance-0", "instance-1");
    List<String> replicaGroup1 = List.of("instance-2", "instance-3");
    InstancePartitions instancePartitions = createInstancePartitions(replicaGroup0, replicaGroup1);
    MultiStageReplicaGroupSelector multiStageSelector = createMultiStageSelector(instancePartitions);

    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();

    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);

    // Using requestId=0 should select replica-group 0. Even segments get assigned to instance-0 and odd segments get
    // assigned to instance-1.
    Map<String, String> expectedSelectorResult = createExpectedAssignment(replicaGroup0, getSegments());
    InstanceSelector.SelectionResult selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // Using same requestId again should return the same selection
    selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // Using requestId=1 should select replica-group 1
    expectedSelectorResult = createExpectedAssignment(replicaGroup1, getSegments());
    selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 1);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // Add a new LLC segment to the list of segments but don't update segment states. The selection result should
    // remain the same.
    List<String> segments = new ArrayList<>(getSegments());
    LLCSegmentName newSegmentName = getLLCSegmentName(System.currentTimeMillis());
    segments.add(newSegmentName.getSegmentName());
    selectionResult = multiStageSelector.select(_brokerRequest, segments, 1);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // Test with an LLC segment that is older than the new segment expiration time.
    long delta = multiStageSelector._newSegmentExpirationTimeInSeconds * 1000 + 10_000;
    long expiredSegmentEpochMs = System.currentTimeMillis() - delta;
    segments.set(segments.size() - 1, getLLCSegmentName(expiredSegmentEpochMs).getSegmentName());
    try {
      multiStageSelector.select(_brokerRequest, segments, 1);
      fail("call should have failed");
    } catch (Exception e) {
      assertTrue(e.getMessage().contains(segments.get(segments.size() - 1)));
    }

    // Test with a non LLC segment, like UploadedRealtimeSegment, that has just been created. Since it is not present
    // in segmentState, it should throw.
    segments.set(segments.size() - 1, new UploadedRealtimeSegmentName(TABLE_NAME, 1 /* partition */,
        System.currentTimeMillis(), "someprefix", "somesuffix").getSegmentName());
    try {
      multiStageSelector.select(_brokerRequest, segments, 1);
      fail("call should have failed");
    } catch (Exception e) {
      assertTrue(e.getMessage().contains(segments.get(segments.size() - 1)));
    }
  }

  @Test
  public void testInstanceFailureHandling() {
    // Create instance-partitions with two replica-groups and 1 partition. Each replica-group has 2 instances.
    List<String> replicaGroup0 = List.of("instance-0", "instance-1");
    List<String> replicaGroup1 = List.of("instance-2", "instance-3");
    InstancePartitions instancePartitions = createInstancePartitions(replicaGroup0, replicaGroup1);
    MultiStageReplicaGroupSelector multiStageSelector = createMultiStageSelector(instancePartitions);

    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();

    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);

    // If instance-0 is down, replica-group 1 should be picked even with requestId=0
    enabledInstances.remove("instance-0");
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);
    Map<String, String> expectedSelectorResult = createExpectedAssignment(replicaGroup1, getSegments());
    InstanceSelector.SelectionResult selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // If instance-2 also goes down, no replica-group is eligible
    enabledInstances.remove("instance-2");
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);
    try {
      multiStageSelector.select(_brokerRequest, getSegments(), 0);
      fail("Method call above should have failed");
    } catch (Exception ignored) {
    }
  }

  @Test
  public void testFailOpenEligibleRequestCountedWhenSelectionThrows() {
    List<String> replicaGroup0 = List.of("instance-0", "instance-1");
    List<String> replicaGroup1 = List.of("instance-2", "instance-3");
    MultiStageReplicaGroupSelector multiStageSelector =
        createMultiStageSelector(createInstancePartitions(replicaGroup0, replicaGroup1));

    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();
    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);

    // All the instances are administratively enabled, so they stay eligible for fail-open routing
    Map<String, ServerInstance> enabledServerMap = new HashMap<>();
    for (String instance : enabledInstances) {
      enabledServerMap.put(instance, mock(ServerInstance.class));
    }
    // Disable both hosts of the even segments, so they are unavailable but still have (disabled) candidates
    enabledInstances.remove("instance-0");
    enabledInstances.remove("instance-2");
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), enabledServerMap, idealState, externalView,
        onlineSegments);

    // Requests touching only available segments are not fail-open eligible
    multiStageSelector.select(_brokerRequest, List.of("segment1", "segment3"), 0);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.FAIL_OPEN_ELIGIBLE_REQUESTS, 1);

    // Selection still throws for the unavailable segment, but the request is counted before it does
    expectThrows(IllegalStateException.class,
        () -> multiStageSelector.select(_brokerRequest, List.of("segment0", "segment1"), 0));
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.FAIL_OPEN_ELIGIBLE_REQUESTS, 1);
  }

  @Test
  public void testErrorSegmentHandling() {
    // Create instance-partitions with two replica-groups and 2 partitions. Each replica-group has 2 instances.
    Map<String, List<String>> partitionToInstances = Map.of(
        "0_0", List.of("instance-0"),
        "0_1", List.of("instance-2"),
        "1_0", List.of("instance-1"),
        "1_1", List.of("instance-3"));
    InstancePartitions instancePartitions = new InstancePartitions(TABLE_NAME);
    instancePartitions.setInstances(0, 0, partitionToInstances.get("0_0"));
    instancePartitions.setInstances(0, 1, partitionToInstances.get("0_1"));
    instancePartitions.setInstances(1, 0, partitionToInstances.get("1_0"));
    instancePartitions.setInstances(1, 1, partitionToInstances.get("1_1"));

    MultiStageReplicaGroupSelector multiStageSelector = createMultiStageSelector(instancePartitions);

    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();

    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);

    // Set one segment in each replica group to ERROR state.
    externalView.getRecord().getMapFields().get("segment1").put("instance-1", "ERROR");
    externalView.getRecord().getMapFields().get("segment2").put("instance-2", "ERROR");

    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);

    // Even though instance-0 and instance-3 belong to different replica groups, they handle exclusive sets of segments
    // and hence they can together serve all segments.
    Map<String, String> expectedSelectorResult = new HashMap<>();
    for (int segmentNum = 0; segmentNum < getSegments().size(); segmentNum++) {
      if (segmentNum % 2 == 0) {
        expectedSelectorResult.put(getSegments().get(segmentNum), "instance-0");
      } else {
        expectedSelectorResult.put(getSegments().get(segmentNum), "instance-3");
      }
    }
    InstanceSelector.SelectionResult selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedSelectorResult);

    // If instance-3 has an error segment as well, there is no replica group available to serve complete set of
    // segments.
    externalView.getRecord().getMapFields().get("segment3").put("instance-3", "ERROR");
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);
    try {
      multiStageSelector.select(_brokerRequest, getSegments(), 0);
      fail("Method call above should have failed");
    } catch (Exception ignored) {
    }
  }

  @Test
  public void testInstancePartitionsIdealStateMismatchSegmentsDropped() {
    // TODO: Fix this issue (described in https://github.com/apache/pinot/issues/17179) and update or remove this test.

    // InstancePartitions updated to a new set of instances, while IdealState/ExternalView still reference old ones.
    // This scenario can occur during a rebalance with instance reassignment, where the InstancePartitions in ZK are
    // updated first, and then the IdealState is updated in batches.

    // IP contains instances [instance-100..103], but IS/EV map segments to [instance-0..3].
    List<String> newReplicaGroup0 = List.of("instance-100", "instance-101");
    List<String> newReplicaGroup1 = List.of("instance-102", "instance-103");
    InstancePartitions instancePartitions = createInstancePartitions(newReplicaGroup0, newReplicaGroup1);
    MultiStageReplicaGroupSelector multiStageSelector = createMultiStageSelector(instancePartitions);

    // Enabled instances and segment assignments still reference the old instances [instance-0..3]
    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();

    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);
    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);

    InstanceSelector.SelectionResult selectionResult = multiStageSelector.select(_brokerRequest, getSegments(), 0);

    // Because the instances in IS/EV are not in the instance partitions, the segments are not queried in any instance
    // partition, resulting in dropped segments.
    assertTrue(selectionResult.getInstanceToSegmentsMap().isEmpty());
    // Old segments are available in IS/EV, so they should not be marked as unavailable; they are effectively dropped.
    assertTrue(selectionResult.getUnavailableSegments().isEmpty());
  }

  @Test
  public void testInstancesChangeRefreshesInstancePartitionsForBothOverloads() {
    List<String> replicaGroup0 = List.of("instance-0", "instance-1");
    List<String> replicaGroup1 = List.of("instance-2", "instance-3");
    InstancePartitions instancePartitions = createInstancePartitions(replicaGroup0, replicaGroup1);
    MultiStageReplicaGroupSelector multiStageSelector = createMultiStageSelector(instancePartitions);

    List<String> enabledInstances = createEnabledInstances(4);
    IdealState idealState = new IdealState(TABLE_NAME);
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Set<String> onlineSegments = new HashSet<>();
    setupBasicTestEnvironment(enabledInstances, idealState, externalView, onlineSegments);

    multiStageSelector.init(_tableConfig, _propertyStore, _brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, new HashSet<>(enabledInstances), EMPTY_SERVER_MAP, idealState, externalView,
        onlineSegments);
    verify(multiStageSelector, times(1)).getInstancePartitions();

    // Direct callers of the legacy two-argument overload must still refresh _instancePartitions.
    multiStageSelector.onInstancesChange(new HashSet<>(enabledInstances), enabledInstances);
    verify(multiStageSelector, times(2)).getInstancePartitions();

    // The three-argument overload (used by the routing manager) dispatches through the two-argument override, so it
    // must also refresh _instancePartitions.
    multiStageSelector.onInstancesChange(new HashSet<>(enabledInstances), new HashSet<>(enabledInstances),
        enabledInstances);
    verify(multiStageSelector, times(3)).getInstancePartitions();
  }

  private MultiStageReplicaGroupSelector createMultiStageSelector(InstancePartitions instancePartitions) {
    MultiStageReplicaGroupSelector multiStageSelector = new MultiStageReplicaGroupSelector();
    multiStageSelector = spy(multiStageSelector);
    doReturn(instancePartitions).when(multiStageSelector).getInstancePartitions();
    return multiStageSelector;
  }

  private InstancePartitions createInstancePartitions(List<String> replicaGroup0, List<String> replicaGroup1) {
    Map<String, List<String>> partitionToInstances = Map.of("0_0", replicaGroup0, "0_1", replicaGroup1);
    InstancePartitions instancePartitions = new InstancePartitions(TABLE_NAME);
    instancePartitions.setInstances(0, 0, partitionToInstances.get("0_0"));
    instancePartitions.setInstances(0, 1, partitionToInstances.get("0_1"));
    return instancePartitions;
  }

  private void setupInstanceStates(List<String> enabledInstances, Map<String, String> idealStateInstanceStateMap0,
      Map<String, String> externalViewInstanceStateMap0, Map<String, String> idealStateInstanceStateMap1,
      Map<String, String> externalViewInstanceStateMap1) {
    for (int i = 0; i < enabledInstances.size(); i++) {
      String instance = enabledInstances.get(i);
      if (i % 2 == 0) {
        idealStateInstanceStateMap0.put(instance, ONLINE);
        externalViewInstanceStateMap0.put(instance, ONLINE);
      } else {
        idealStateInstanceStateMap1.put(instance, ONLINE);
        externalViewInstanceStateMap1.put(instance, ONLINE);
      }
    }
  }

  private void setupSegmentAssignments(List<String> segments,
      Map<String, Map<String, String>> idealStateSegmentAssignment,
      Map<String, Map<String, String>> externalViewSegmentAssignment, Map<String, String> idealStateInstanceStateMap0,
      Map<String, String> externalViewInstanceStateMap0, Map<String, String> idealStateInstanceStateMap1,
      Map<String, String> externalViewInstanceStateMap1, Set<String> onlineSegments) {
    for (int segmentNum = 0; segmentNum < segments.size(); segmentNum++) {
      String segment = segments.get(segmentNum);
      if (segmentNum % 2 == 0) {
        idealStateSegmentAssignment.put(segment, idealStateInstanceStateMap0);
        externalViewSegmentAssignment.put(segment, externalViewInstanceStateMap0);
      } else {
        idealStateSegmentAssignment.put(segment, idealStateInstanceStateMap1);
        externalViewSegmentAssignment.put(segment, externalViewInstanceStateMap1);
      }
      onlineSegments.add(segment);
    }
  }

  private Map<String, String> createExpectedAssignment(List<String> replicaGroup, List<String> segments) {
    Map<String, String> expectedReplicaGroupInstanceSelectorResult = new HashMap<>();
    for (int segmentNum = 0; segmentNum < segments.size(); segmentNum++) {
      expectedReplicaGroupInstanceSelectorResult.put(segments.get(segmentNum), replicaGroup.get(segmentNum % 2));
    }
    return expectedReplicaGroupInstanceSelectorResult;
  }

  private void setupBasicTestEnvironment(List<String> enabledInstances, IdealState idealState,
      ExternalView externalView, Set<String> onlineSegments) {
    Map<String, Map<String, String>> idealStateSegmentAssignment = idealState.getRecord().getMapFields();
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();

    Map<String, String> idealStateInstanceStateMap0 = new TreeMap<>();
    Map<String, String> externalViewInstanceStateMap0 = new TreeMap<>();
    Map<String, String> idealStateInstanceStateMap1 = new TreeMap<>();
    Map<String, String> externalViewInstanceStateMap1 = new TreeMap<>();

    setupInstanceStates(enabledInstances, idealStateInstanceStateMap0, externalViewInstanceStateMap0,
        idealStateInstanceStateMap1, externalViewInstanceStateMap1);
    setupSegmentAssignments(getSegments(), idealStateSegmentAssignment, externalViewSegmentAssignment,
        idealStateInstanceStateMap0, externalViewInstanceStateMap0, idealStateInstanceStateMap1,
        externalViewInstanceStateMap1, onlineSegments);
  }

  private List<String> createEnabledInstances(int count) {
    List<String> enabledInstances = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      enabledInstances.add(String.format("instance-%d", i));
    }
    return enabledInstances;
  }
}
