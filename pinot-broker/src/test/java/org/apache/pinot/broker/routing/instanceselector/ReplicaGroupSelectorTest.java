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
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.routing.FailOpenPolicy;
import org.apache.pinot.broker.routing.adaptiveserverselector.HybridSelector;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.failuredetector.NoOpFailureDetector;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.apache.pinot.broker.routing.instanceselector.SegmentStatesTestUtils.createSegmentStates;
import static org.apache.pinot.broker.routing.instanceselector.SelectionResultTestUtils.getOptionalSegmentToInstanceMap;
import static org.apache.pinot.broker.routing.instanceselector.SelectionResultTestUtils.getSegmentToInstanceMap;
import static org.apache.pinot.spi.config.table.RoutingConfig.REPLICA_GROUP_INSTANCE_SELECTOR_TYPE;
import static org.apache.pinot.spi.config.table.RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE;
import static org.apache.pinot.spi.utils.CommonConstants.Broker.FALLBACK_POOL_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.OFFLINE;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


/// Tests for [ReplicaGroupInstanceSelector] and [StrictReplicaGroupInstanceSelector], including adaptive server
/// selection for strict replica groups.
@SuppressWarnings("unchecked")
public class ReplicaGroupSelectorTest {
  private AutoCloseable _mocks;

  @Mock
  private TableConfig _tableConfig;

  private static final String TABLE_NAME = "testTable_OFFLINE";
  private static final Map<String, ServerInstance> EMPTY_SERVER_MAP = Map.of();
  private static final InstanceSelectorConfig INSTANCE_SELECTOR_CONFIG = new InstanceSelectorConfig(false, 300, false);
  private static final List<String> SEGMENTS =
      Arrays.asList("segment0", "segment1", "segment2", "segment3", "segment4", "segment5", "segment6", "segment7",
          "segment8", "segment9", "segment10", "segment11");

  @BeforeMethod
  public void setUp() {
    _mocks = MockitoAnnotations.openMocks(this);
    when(_tableConfig.getTableName()).thenReturn(TABLE_NAME);
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  // --- Shared helpers ---

  static IdealState createIdealState(Map<String, List<Pair<String, String>>> segmentState) {
    IdealState idealState = new IdealState(TABLE_NAME);
    Map<String, Map<String, String>> idealStateSegmentAssignment = idealState.getRecord().getMapFields();
    for (Map.Entry<String, List<Pair<String, String>>> entry : segmentState.entrySet()) {
      Map<String, String> instanceStateMap = new TreeMap<>();
      for (Pair<String, String> instanceState : entry.getValue()) {
        instanceStateMap.put(instanceState.getLeft(), instanceState.getRight());
      }
      idealStateSegmentAssignment.put(entry.getKey(), instanceStateMap);
    }
    return idealState;
  }

  static ExternalView createExternalView(Map<String, List<Pair<String, String>>> segmentState) {
    ExternalView externalView = new ExternalView(TABLE_NAME);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    for (Map.Entry<String, List<Pair<String, String>>> entry : segmentState.entrySet()) {
      Map<String, String> instanceStateMap = new TreeMap<>();
      for (Pair<String, String> instanceState : entry.getValue()) {
        instanceStateMap.put(instanceState.getLeft(), instanceState.getRight());
      }
      externalViewSegmentAssignment.put(entry.getKey(), instanceStateMap);
    }
    return externalView;
  }

  // --- ReplicaGroupInstanceSelector: numReplicaGroupsToQuery tests ---

  @Test
  public void testReplicaGroupInstanceSelectorNumReplicaGroupsToQuery() {
    String offlineTableName = "testTable_OFFLINE";
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    BrokerMetrics brokerMetrics = mock(BrokerMetrics.class);
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    Map<String, String> queryOptions = new HashMap<>();
    // numReplicas = 3, fanning the query to 2 replica groups
    queryOptions.put("numReplicaGroupsToQuery", "2");
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(queryOptions);

    ReplicaGroupInstanceSelector replicaGroupInstanceSelector = new ReplicaGroupInstanceSelector();

    Set<String> enabledInstances = new HashSet<>();
    IdealState idealState = new IdealState(offlineTableName);
    Map<String, Map<String, String>> idealStateSegmentAssignment = idealState.getRecord().getMapFields();
    ExternalView externalView = new ExternalView(offlineTableName);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    Set<String> onlineSegments = new HashSet<>();

    // 12 online segments with each segment having all 3 instances as online
    // replicas are 3
    String instance0 = "instance0";
    String instance1 = "instance1";
    String instance2 = "instance2";
    enabledInstances.add(instance0);
    enabledInstances.add(instance1);
    enabledInstances.add(instance2);

    Map<String, String> idealStateInstanceStateMap0 = new TreeMap<>();
    Map<String, String> externalViewInstanceStateMap0 = new TreeMap<>();

    for (String instance : enabledInstances) {
      idealStateInstanceStateMap0.put(instance, ONLINE);
      externalViewInstanceStateMap0.put(instance, ONLINE);
    }

    List<String> segments = SEGMENTS;
    // add all segments to both idealStateSegmentAssignment and externalViewSegmentAssignment maps and also to online
    // segments
    for (String segment : segments) {
      idealStateSegmentAssignment.put(segment, idealStateInstanceStateMap0);
      externalViewSegmentAssignment.put(segment, externalViewInstanceStateMap0);
      onlineSegments.add(segment);
    }

    replicaGroupInstanceSelector.init(_tableConfig, propertyStore, brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, enabledInstances, EMPTY_SERVER_MAP, idealState, externalView, onlineSegments);

    Map<String, String> expectedReplicaGroupInstanceSelectorResult = new HashMap<>();
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(0), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(1), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(2), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(3), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(4), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(5), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(6), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(7), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(8), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(9), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(10), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(11), instance1);
    InstanceSelector.SelectionResult selectionResult = replicaGroupInstanceSelector.select(brokerRequest, segments, 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedReplicaGroupInstanceSelectorResult);
    assertTrue(selectionResult.getUnavailableSegments().isEmpty());
  }

  @Test
  public void testReplicaGroupInstanceSelectorNumReplicaGroupsToQueryGreaterThanReplicas() {
    String offlineTableName = "testTable_OFFLINE";
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    BrokerMetrics brokerMetrics = mock(BrokerMetrics.class);
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    Map<String, String> queryOptions = new HashMap<>();
    queryOptions.put("numReplicaGroupsToQuery", "4");

    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(queryOptions);

    ReplicaGroupInstanceSelector replicaGroupInstanceSelector = new ReplicaGroupInstanceSelector();

    Set<String> enabledInstances = new HashSet<>();
    IdealState idealState = new IdealState(offlineTableName);
    Map<String, Map<String, String>> idealStateSegmentAssignment = idealState.getRecord().getMapFields();
    ExternalView externalView = new ExternalView(offlineTableName);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    Set<String> onlineSegments = new HashSet<>();

    // 12 online segments with each segment having all 3 instances as online
    // replicas are 3
    String instance0 = "instance0";
    String instance1 = "instance1";
    String instance2 = "instance2";
    enabledInstances.add(instance0);
    enabledInstances.add(instance1);
    enabledInstances.add(instance2);

    List<String> segments = SEGMENTS;

    Map<String, String> idealStateInstanceStateMap0 = new TreeMap<>();
    Map<String, String> externalViewInstanceStateMap0 = new TreeMap<>();

    for (String instance : enabledInstances) {
      idealStateInstanceStateMap0.put(instance, ONLINE);
      externalViewInstanceStateMap0.put(instance, ONLINE);
    }

    // add all segments to both idealStateSegmentAssignment and externalViewSegmentAssignment maps and also to online
    // segments
    for (String segment : segments) {
      idealStateSegmentAssignment.put(segment, idealStateInstanceStateMap0);
      externalViewSegmentAssignment.put(segment, externalViewInstanceStateMap0);
      onlineSegments.add(segment);
    }

    replicaGroupInstanceSelector.init(_tableConfig, propertyStore, brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, enabledInstances, EMPTY_SERVER_MAP, idealState, externalView, onlineSegments);

    Map<String, String> expectedReplicaGroupInstanceSelectorResult = new HashMap<>();
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(0), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(1), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(2), instance2);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(3), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(4), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(5), instance2);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(6), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(7), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(8), instance2);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(9), instance0);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(10), instance1);
    expectedReplicaGroupInstanceSelectorResult.put(segments.get(11), instance2);
    InstanceSelector.SelectionResult selectionResult = replicaGroupInstanceSelector.select(brokerRequest, segments, 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedReplicaGroupInstanceSelectorResult);
    assertTrue(selectionResult.getUnavailableSegments().isEmpty());
  }

  @Test
  public void testReplicaGroupInstanceSelectorFixedReplicaRotationAtMaxTableNameHash() {
    // The raw table name hashes to Integer.MAX_VALUE, the largest hash before the cap
    when(_tableConfig.getTableName()).thenReturn("aBIAa9p_OFFLINE");
    List<Pair<String, String>> instanceStates =
        List.of(Pair.of("instance0", ONLINE), Pair.of("instance1", ONLINE), Pair.of("instance2", ONLINE));
    Map<String, List<Pair<String, String>>> assignment = Map.of(
        "segment0", instanceStates,
        "segment1", instanceStates,
        "segment2", instanceStates,
        "segment3", instanceStates
    );
    ReplicaGroupInstanceSelector selector = new ReplicaGroupInstanceSelector();
    selector.init(_tableConfig, mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, Set.of("instance0", "instance1", "instance2"), EMPTY_SERVER_MAP,
        createIdealState(assignment), createExternalView(assignment), assignment.keySet());
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(Map.of(
        CommonConstants.Broker.Request.QueryOptionKey.USE_FIXED_REPLICA, "true",
        CommonConstants.Broker.Request.QueryOptionKey.NUM_REPLICA_GROUPS_TO_QUERY, "2"
    ));

    // As with the hash before the cap, the segments alternate between the candidates Integer.MAX_VALUE % 3 = 1 and
    // (Integer.MAX_VALUE + 1) % 3 = 2, the sum taken without int overflow
    InstanceSelector.SelectionResult selectionResult =
        selector.select(brokerRequest, List.of("segment0", "segment1", "segment2", "segment3"), 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), Map.of(
        "segment0", "instance1",
        "segment1", "instance2",
        "segment2", "instance1",
        "segment3", "instance2"
    ));
  }

  @Test
  public void testReplicaGroupInstanceSelectorNumReplicaGroupsNotSet() {
    String offlineTableName = "testTable_OFFLINE";
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    BrokerMetrics brokerMetrics = mock(BrokerMetrics.class);
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    Map<String, String> queryOptions = new HashMap<>();

    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(queryOptions);

    ReplicaGroupInstanceSelector replicaGroupInstanceSelector = new ReplicaGroupInstanceSelector();

    Set<String> enabledInstances = new HashSet<>();
    IdealState idealState = new IdealState(offlineTableName);
    Map<String, Map<String, String>> idealStateSegmentAssignment = idealState.getRecord().getMapFields();
    ExternalView externalView = new ExternalView(offlineTableName);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    Set<String> onlineSegments = new HashSet<>();

    // 12 online segments with each segment having all 3 instances as online
    // replicas are 3
    String instance0 = "instance0";
    String instance1 = "instance1";
    String instance2 = "instance2";
    enabledInstances.add(instance0);
    enabledInstances.add(instance1);
    enabledInstances.add(instance2);

    List<String> segments = SEGMENTS;

    Map<String, String> idealStateInstanceStateMap0 = new TreeMap<>();
    Map<String, String> externalViewInstanceStateMap0 = new TreeMap<>();

    for (String instance : enabledInstances) {
      idealStateInstanceStateMap0.put(instance, ONLINE);
      externalViewInstanceStateMap0.put(instance, ONLINE);
    }

    // add all segments to both idealStateSegmentAssignment and externalViewSegmentAssignment maps and also to online
    // segments
    for (String segment : segments) {
      idealStateSegmentAssignment.put(segment, idealStateInstanceStateMap0);
      externalViewSegmentAssignment.put(segment, externalViewInstanceStateMap0);
      onlineSegments.add(segment);
    }

    replicaGroupInstanceSelector.init(_tableConfig, propertyStore, brokerMetrics, null, Clock.systemUTC(),
        INSTANCE_SELECTOR_CONFIG, enabledInstances, EMPTY_SERVER_MAP, idealState, externalView, onlineSegments);
    // since numReplicaGroupsToQuery is not set, first query should go to first replica group,
    // 2nd query should go to next replica group

    Map<String, String> expectedReplicaGroupInstanceSelectorResult = new HashMap<>();
    for (String segment : segments) {
      expectedReplicaGroupInstanceSelectorResult.put(segment, instance0);
    }
    InstanceSelector.SelectionResult selectionResult = replicaGroupInstanceSelector.select(brokerRequest, segments, 0);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedReplicaGroupInstanceSelectorResult);

    for (String segment : segments) {
      expectedReplicaGroupInstanceSelectorResult.put(segment, instance1);
    }
    selectionResult = replicaGroupInstanceSelector.select(brokerRequest, segments, 1);
    assertEquals(getSegmentToInstanceMap(selectionResult), expectedReplicaGroupInstanceSelectorResult);
  }

  // --- Adaptive server selection tests ---

  // Shared topology for AR tests: 3 segments across 5 instances in two pools / replica groups.
  // segment2 intentionally has AR_P0_RG0_SERVER_E (unranked) so AR falls back to round-robin for that segment.
  private static final String AR_P0_RG0_SERVER_A = "ar_p0_rg0_server_a";
  private static final String AR_P1_RG1_SERVER_B = "ar_p1_rg1_server_b";
  private static final String AR_P0_RG0_SERVER_C = "ar_p0_rg0_server_c";
  private static final String AR_P1_RG1_SERVER_D = "ar_p1_rg1_server_d";
  private static final String AR_P0_RG0_SERVER_E = "ar_p0_rg0_server_e";
  private static final String AR_SEGMENT0 = "segment0";
  private static final String AR_SEGMENT1 = "segment1";
  private static final String AR_SEGMENT2 = "segment2";
  private static final List<String> AR_SEGMENTS =
      Arrays.asList(AR_SEGMENT0, AR_SEGMENT1, AR_SEGMENT2);
  // Rankings: D best → C → B → A worst; E absent (triggers AR fallback)
  private static final List<Pair<String, Double>> AR_SERVER_RANKS = Arrays.asList(
      new ImmutablePair<>(AR_P1_RG1_SERVER_D, 1.0),
      new ImmutablePair<>(AR_P0_RG0_SERVER_C, 2.0),
      new ImmutablePair<>(AR_P1_RG1_SERVER_B, 3.0),
      new ImmutablePair<>(AR_P0_RG0_SERVER_A, 4.0)
  );

  private SegmentStates buildArSegmentStates() {
    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    // segment0 → pool 0 / replica group 0 server A, pool 1 / replica group 1 server B
    candidatesMap.put(AR_SEGMENT0, Arrays.asList(
        new SegmentInstanceCandidate(AR_P0_RG0_SERVER_A, true, 0, 0),
        new SegmentInstanceCandidate(AR_P1_RG1_SERVER_B, true, 1, 1)));
    // segment1 → pool 0 / replica group 0 server C, pool 1 / replica group 1 server D
    candidatesMap.put(AR_SEGMENT1, Arrays.asList(
        new SegmentInstanceCandidate(AR_P0_RG0_SERVER_C, true, 0, 0),
        new SegmentInstanceCandidate(AR_P1_RG1_SERVER_D, true, 1, 1)));
    // segment2 → pool 0 / replica group 0 server E (unranked), pool 1 / replica group 1 server D
    candidatesMap.put(AR_SEGMENT2, Arrays.asList(
        new SegmentInstanceCandidate(AR_P0_RG0_SERVER_E, true, 0, 0),
        new SegmentInstanceCandidate(AR_P1_RG1_SERVER_D, true, 1, 1)));
    return createSegmentStates(candidatesMap, Set.of());
  }

  private ReplicaGroupInstanceSelector buildArSelector(String selectorType, HybridSelector hybridSelector) {
    return buildArSelector(selectorType, hybridSelector, new PinotConfiguration(Map.of()));
  }

  private ReplicaGroupInstanceSelector buildArSelector(String selectorType, HybridSelector hybridSelector,
      PinotConfiguration brokerConfig) {
    return buildArSelector(selectorType, hybridSelector, brokerConfig,
        Set.of(AR_P0_RG0_SERVER_A, AR_P1_RG1_SERVER_B, AR_P0_RG0_SERVER_C, AR_P1_RG1_SERVER_D, AR_P0_RG0_SERVER_E),
        FailOpenPolicy.disabled(), new NoOpFailureDetector());
  }

  // Same topology as the other buildArSelector overloads, but with the enabled-instance set and fail-open plumbing
  // parameterized so a test can simulate some AR candidates becoming unavailable and triggering fail-open.
  private ReplicaGroupInstanceSelector buildArSelector(String selectorType, HybridSelector hybridSelector,
      PinotConfiguration brokerConfig, Set<String> enabledInstances, FailOpenPolicy failOpenPolicy,
      FailureDetector failureDetector) {
    RoutingConfig routingConfig = new RoutingConfig(null, null, selectorType, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testTable")
        .setRoutingConfig(routingConfig).build();
    IdealState idealState = createIdealState(Map.of(
        AR_SEGMENT0, List.of(Pair.of(AR_P0_RG0_SERVER_A, ONLINE), Pair.of(AR_P1_RG1_SERVER_B, ONLINE)),
        AR_SEGMENT1, List.of(Pair.of(AR_P0_RG0_SERVER_C, ONLINE), Pair.of(AR_P1_RG1_SERVER_D, ONLINE)),
        AR_SEGMENT2, List.of(Pair.of(AR_P1_RG1_SERVER_D, ONLINE), Pair.of(AR_P0_RG0_SERVER_E, ONLINE))));
    ExternalView externalView = createExternalView(Map.of(
        AR_SEGMENT0, List.of(Pair.of(AR_P0_RG0_SERVER_A, ONLINE), Pair.of(AR_P1_RG1_SERVER_B, ONLINE)),
        AR_SEGMENT1, List.of(Pair.of(AR_P0_RG0_SERVER_C, ONLINE), Pair.of(AR_P1_RG1_SERVER_D, ONLINE)),
        AR_SEGMENT2, List.of(Pair.of(AR_P1_RG1_SERVER_D, ONLINE), Pair.of(AR_P0_RG0_SERVER_E, ONLINE))));
    ServerInstance serverA = mock(ServerInstance.class);
    when(serverA.getPool()).thenReturn(0);
    ServerInstance serverB = mock(ServerInstance.class);
    when(serverB.getPool()).thenReturn(1);
    ServerInstance serverC = mock(ServerInstance.class);
    when(serverC.getPool()).thenReturn(0);
    ServerInstance serverD = mock(ServerInstance.class);
    when(serverD.getPool()).thenReturn(1);
    ServerInstance serverE = mock(ServerInstance.class);
    when(serverE.getPool()).thenReturn(0);
    Map<String, ServerInstance> serverMap = Map.of(
        AR_P0_RG0_SERVER_A, serverA,
        AR_P1_RG1_SERVER_B, serverB,
        AR_P0_RG0_SERVER_C, serverC,
        AR_P1_RG1_SERVER_D, serverD,
        AR_P0_RG0_SERVER_E, serverE);
    return (ReplicaGroupInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
        mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), hybridSelector,
        brokerConfig, enabledInstances, serverMap, idealState, externalView, new HashSet<>(AR_SEGMENTS),
        failOpenPolicy, failureDetector);
  }

  @Test
  public void testReplicaGroupAdaptiveServerSelector() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    ReplicaGroupInstanceSelector instanceSelector =
        buildArSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, hybridSelector);

    assertTrue(instanceSelector instanceof ReplicaGroupInstanceSelector);
    assertFalse(instanceSelector instanceof StrictReplicaGroupInstanceSelector);
    assertNotNull(instanceSelector._adaptiveServerSelector);
    assertNotNull(instanceSelector._priorityPoolInstanceSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(AR_SERVER_RANKS);
    InstanceSelector.SelectionResult result = instanceSelector.select(AR_SEGMENTS, 0, buildArSegmentStates(), null);

    // AR prefers the better-ranked server when all candidates are ranked:
    // segment0: B (rank 3) over A (rank 4)
    // segment1: D (rank 1) over C (rank 2)
    // segment2: E unranked → AR falls back to round-robin → index 0 = E
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        AR_SEGMENT0, AR_P1_RG1_SERVER_B,
        AR_SEGMENT1, AR_P1_RG1_SERVER_D,
        AR_SEGMENT2, AR_P0_RG0_SERVER_E));
  }

  @Test
  public void testReplicaGroupAdaptiveSupportsFixedReplicaQueryOption() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    ReplicaGroupInstanceSelector instanceSelector =
        buildArSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, hybridSelector);
    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(AR_SERVER_RANKS);

    // Fixed replica routing selects the candidate index derived from the raw table name, 0 for "testTable", for every
    // request, without ranking the servers.
    Map<String, String> queryOptions = Map.of(CommonConstants.Broker.Request.QueryOptionKey.USE_FIXED_REPLICA, "true");
    SegmentStates segmentStates = buildArSegmentStates();
    Map<String, String> expectedSegmentToInstanceMap = Map.of(
        AR_SEGMENT0, AR_P0_RG0_SERVER_A,
        AR_SEGMENT1, AR_P0_RG0_SERVER_C,
        AR_SEGMENT2, AR_P0_RG0_SERVER_E
    );
    InstanceSelector.SelectionResult result = instanceSelector.select(AR_SEGMENTS, 0, segmentStates, queryOptions);
    assertEquals(getSegmentToInstanceMap(result), expectedSegmentToInstanceMap);
    result = instanceSelector.select(AR_SEGMENTS, 1, segmentStates, queryOptions);
    assertEquals(getSegmentToInstanceMap(result), expectedSegmentToInstanceMap);
    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
  }

  @Test
  public void testStrictReplicaGroupAdaptiveDisabledByFeatureFlag() {
    // When the feature flag is disabled, the factory nulls out the adaptive selector so the selector falls back to the
    // strict selector's non-adaptive, round-robin-by-replica-index path.
    HybridSelector hybridSelector = mock(HybridSelector.class);
    BrokerMetrics brokerMetrics = mock(BrokerMetrics.class);
    PinotConfiguration brokerConfig = new PinotConfiguration(Map.of(
        CommonConstants.Broker.AdaptiveServerSelector.CONFIG_OF_STRICT_REPLICA_GROUP_ENABLED, "false"));
    StrictReplicaGroupInstanceSelector instanceSelector =
        buildStrictReplicaGroupArSelector(hybridSelector, brokerMetrics, brokerConfig);

    assertNull(instanceSelector._adaptiveServerSelector);
    assertNull(instanceSelector._priorityPoolInstanceSelector);

    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);

    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));

    result = instanceSelector.select(STRICT_SEGMENTS, 1, buildStrictReplicaGroupSegmentStates(), null);
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));
  }

  @Test
  public void testStrictReplicaGroupFactoryEnablesAdaptiveRouting() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    ReplicaGroupInstanceSelector instanceSelector =
        buildArSelector(STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, hybridSelector);

    assertTrue(instanceSelector instanceof StrictReplicaGroupInstanceSelector);
    assertNotNull(instanceSelector._adaptiveServerSelector);
    assertNotNull(instanceSelector._priorityPoolInstanceSelector);
  }

  @Test
  public void testStrictReplicaGroupAdaptiveDisabledByFixedReplicaBrokerConfig() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    PinotConfiguration brokerConfig = new PinotConfiguration(Map.of(
        CommonConstants.Broker.CONFIG_OF_USE_FIXED_REPLICA, "true"));
    StrictReplicaGroupInstanceSelector instanceSelector =
        buildStrictReplicaGroupArSelector(hybridSelector, mock(BrokerMetrics.class), brokerConfig);

    assertNull(instanceSelector._adaptiveServerSelector);
    assertNull(instanceSelector._priorityPoolInstanceSelector);
    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);
    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
    Map<String, String> segmentToInstanceMap = getSegmentToInstanceMap(result);
    assertEquals(segmentToInstanceMap.get(STRICT_SEGMENT0), segmentToInstanceMap.get(STRICT_SEGMENT1));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveDisabledByFixedReplicaTableConfig() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector,
        mock(BrokerMetrics.class), new PinotConfiguration(Map.of()), true);

    assertNull(instanceSelector._adaptiveServerSelector);
    assertNull(instanceSelector._priorityPoolInstanceSelector);
    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);
    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
    Map<String, String> segmentToInstanceMap = getSegmentToInstanceMap(result);
    assertEquals(segmentToInstanceMap.get(STRICT_SEGMENT0), segmentToInstanceMap.get(STRICT_SEGMENT1));
  }

  // --- Strict replica group adaptive routing tests ---

  // Topology: 2 replica groups, 3 segments
  // Replica group 0: server_a (segment0, segment1), server_b (segment2)
  // Replica group 1: server_c (segment0, segment1), server_d (segment2)
  // If a strict-fixture server name omits `P#`, its pool is FALLBACK_POOL_ID.
  private static final String STRICT_RG0_SERVER_A = "strict_rg0_server_a";
  private static final String STRICT_RG0_SERVER_B = "strict_rg0_server_b";
  private static final String STRICT_RG1_SERVER_C = "strict_rg1_server_c";
  private static final String STRICT_RG1_SERVER_D = "strict_rg1_server_d";
  private static final String STRICT_SEGMENT0 = "seg0";
  private static final String STRICT_SEGMENT1 = "seg1";
  private static final String STRICT_SEGMENT2 = "seg2";
  private static final List<String> STRICT_SEGMENTS = Arrays.asList(STRICT_SEGMENT0, STRICT_SEGMENT1, STRICT_SEGMENT2);

  private List<SegmentInstanceCandidate> buildStrictReplicaGroupCandidates(String replicaGroup0Instance,
      String replicaGroup1Instance) {
    return buildStrictReplicaGroupCandidates(replicaGroup0Instance, replicaGroup1Instance, FALLBACK_POOL_ID,
        FALLBACK_POOL_ID);
  }

  private List<SegmentInstanceCandidate> buildStrictReplicaGroupCandidates(String replicaGroup0Instance,
      String replicaGroup1Instance, int replicaGroup0Pool, int replicaGroup1Pool) {
    return Arrays.asList(
        new SegmentInstanceCandidate(replicaGroup0Instance, true, replicaGroup0Pool, 0),
        new SegmentInstanceCandidate(replicaGroup1Instance, true, replicaGroup1Pool, 1));
  }

  private SegmentStates buildStrictReplicaGroupSegmentStates() {
    return buildStrictReplicaGroupSegmentStates(FALLBACK_POOL_ID, FALLBACK_POOL_ID);
  }

  private SegmentStates buildStrictReplicaGroupSegmentStates(int replicaGroup0Pool, int replicaGroup1Pool) {
    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    // All strict-fixture servers intentionally share FALLBACK_POOL_ID so these tests fail if strict routing regresses
    // back to grouping or filtering by pool instead of idealStateReplicaId.
    candidatesMap.put(STRICT_SEGMENT0,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_A, STRICT_RG1_SERVER_C, replicaGroup0Pool,
            replicaGroup1Pool));
    candidatesMap.put(STRICT_SEGMENT1,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_A, STRICT_RG1_SERVER_C, replicaGroup0Pool,
            replicaGroup1Pool));
    candidatesMap.put(STRICT_SEGMENT2,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_B, STRICT_RG1_SERVER_D, replicaGroup0Pool,
            replicaGroup1Pool));
    return createSegmentStates(candidatesMap, Set.of());
  }

  private StrictReplicaGroupInstanceSelector buildStrictReplicaGroupArSelector(HybridSelector hybridSelector) {
    return buildStrictReplicaGroupArSelector(hybridSelector, mock(BrokerMetrics.class));
  }

  private StrictReplicaGroupInstanceSelector buildStrictReplicaGroupArSelector(HybridSelector hybridSelector,
      BrokerMetrics brokerMetrics) {
    return buildStrictReplicaGroupArSelector(hybridSelector, brokerMetrics,
        new PinotConfiguration(Map.of()));
  }

  private StrictReplicaGroupInstanceSelector buildStrictReplicaGroupArSelector(HybridSelector hybridSelector,
      BrokerMetrics brokerMetrics, PinotConfiguration brokerConfig) {
    return buildStrictReplicaGroupArSelector(hybridSelector, brokerMetrics, brokerConfig, null);
  }

  private StrictReplicaGroupInstanceSelector buildStrictReplicaGroupArSelector(HybridSelector hybridSelector,
      BrokerMetrics brokerMetrics, PinotConfiguration brokerConfig, Boolean useFixedReplica) {
    return buildStrictReplicaGroupArSelector(hybridSelector, brokerMetrics, brokerConfig, useFixedReplica,
        Set.of(STRICT_RG0_SERVER_A, STRICT_RG0_SERVER_B, STRICT_RG1_SERVER_C, STRICT_RG1_SERVER_D),
        FailOpenPolicy.disabled(), new NoOpFailureDetector());
  }

  // Same topology as the other buildStrictReplicaGroupArSelector overloads, but with the enabled-instance set and
  // fail-open plumbing parameterized so a test can simulate some AR candidates becoming unavailable and triggering
  // fail-open.
  private StrictReplicaGroupInstanceSelector buildStrictReplicaGroupArSelector(HybridSelector hybridSelector,
      BrokerMetrics brokerMetrics, PinotConfiguration brokerConfig, Boolean useFixedReplica,
      Set<String> enabledInstances, FailOpenPolicy failOpenPolicy, FailureDetector failureDetector) {
    RoutingConfig routingConfig = new RoutingConfig(null, null, STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE,
        useFixedReplica);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testUpsertTable")
        .setRoutingConfig(routingConfig).build();
    // Ideal state: mirrors the topology above
    IdealState idealState = createIdealState(Map.of(
        STRICT_SEGMENT0, List.of(
            Pair.of(STRICT_RG0_SERVER_A, ONLINE),
            Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT1, List.of(
            Pair.of(STRICT_RG0_SERVER_A, ONLINE),
            Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT2, List.of(
            Pair.of(STRICT_RG0_SERVER_B, ONLINE),
            Pair.of(STRICT_RG1_SERVER_D, ONLINE))));
    ExternalView externalView = createExternalView(Map.of(
        STRICT_SEGMENT0, List.of(
            Pair.of(STRICT_RG0_SERVER_A, ONLINE),
            Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT1, List.of(
            Pair.of(STRICT_RG0_SERVER_A, ONLINE),
            Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT2, List.of(
            Pair.of(STRICT_RG0_SERVER_B, ONLINE),
            Pair.of(STRICT_RG1_SERVER_D, ONLINE))));
    // All servers use the fallback pool to prove strict routing keys off idealStateReplicaId rather than pool.
    ServerInstance serverA = mock(ServerInstance.class);
    when(serverA.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverB = mock(ServerInstance.class);
    when(serverB.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverC = mock(ServerInstance.class);
    when(serverC.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverD = mock(ServerInstance.class);
    when(serverD.getPool()).thenReturn(FALLBACK_POOL_ID);
    Map<String, ServerInstance> serverMap = Map.of(
        STRICT_RG0_SERVER_A, serverA, STRICT_RG0_SERVER_B, serverB,
        STRICT_RG1_SERVER_C, serverC, STRICT_RG1_SERVER_D, serverD);
    return (StrictReplicaGroupInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
        mock(ZkHelixPropertyStore.class), brokerMetrics, hybridSelector,
        brokerConfig, enabledInstances, serverMap, idealState, externalView, new HashSet<>(STRICT_SEGMENTS),
        failOpenPolicy, failureDetector);
  }

  // --- Fail-open bypasses adaptive ranking ---

  private BalancedInstanceSelector buildBalancedArSelector(HybridSelector hybridSelector,
      Set<String> enabledInstances, FailOpenPolicy failOpenPolicy, FailureDetector failureDetector) {
    RoutingConfig routingConfig = new RoutingConfig(null, null, RoutingConfig.BALANCED_INSTANCE_SELECTOR_TYPE, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testBalancedTable")
        .setRoutingConfig(routingConfig).build();
    IdealState idealState = createIdealState(Map.of(
        AR_SEGMENT0, List.of(Pair.of(AR_P0_RG0_SERVER_A, ONLINE), Pair.of(AR_P1_RG1_SERVER_B, ONLINE))));
    ExternalView externalView = createExternalView(Map.of(
        AR_SEGMENT0, List.of(Pair.of(AR_P0_RG0_SERVER_A, ONLINE), Pair.of(AR_P1_RG1_SERVER_B, ONLINE))));
    ServerInstance serverA = mock(ServerInstance.class);
    when(serverA.getPool()).thenReturn(0);
    ServerInstance serverB = mock(ServerInstance.class);
    when(serverB.getPool()).thenReturn(1);
    Map<String, ServerInstance> serverMap = Map.of(AR_P0_RG0_SERVER_A, serverA, AR_P1_RG1_SERVER_B, serverB);
    return (BalancedInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
        mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), hybridSelector,
        new PinotConfiguration(Map.of()), enabledInstances, serverMap, idealState, externalView,
        Set.of(AR_SEGMENT0), failOpenPolicy, failureDetector);
  }

  @Test
  public void testReplicaGroupFailOpenBypassesAdaptiveRanking() {
    // Scenario: segment0 has two normal candidates, AR_P0_RG0_SERVER_A and AR_P1_RG1_SERVER_B. A healthy selector
    // (both candidates enabled, fail-open disabled) ranks B ahead of A via AR and must pick B. A second selector,
    // over the same segment/candidate topology, has both candidates excluded from enabledInstances (so the segment
    // is fully unavailable) while both are reported unhealthy by the FailureDetector and fail-open is enabled; this
    // makes both candidates eligible fail-open candidates.
    // Expected: the fail-open selector must bypass AR (fail-open routing picks the candidate by index, without
    // consulting the server ranking) and fall back to deterministic round-robin-by-requestId, landing on index 0
    // (A, since fail-open candidates are produced in sorted-instance-name order) rather than AR's preferred B.
    // hybridSelector.fetchServerRankingsWithScores must never be consulted on the fail-open selector.
    Set<String> allInstances = Set.of(AR_P0_RG0_SERVER_A, AR_P1_RG1_SERVER_B);

    HybridSelector healthyHybridSelector = mock(HybridSelector.class);
    when(healthyHybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(AR_P1_RG1_SERVER_B, 1.0), new ImmutablePair<>(AR_P0_RG0_SERVER_A, 2.0)));
    ReplicaGroupInstanceSelector healthySelector = buildArSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE,
        healthyHybridSelector, new PinotConfiguration(Map.of()), allInstances, FailOpenPolicy.disabled(),
        new NoOpFailureDetector());
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(null);
    InstanceSelector.SelectionResult healthyResult = healthySelector.select(brokerRequest, List.of(AR_SEGMENT0), 0);
    assertEquals(getSegmentToInstanceMap(healthyResult), Map.of(AR_SEGMENT0, AR_P1_RG1_SERVER_B));

    HybridSelector failOpenHybridSelector = mock(HybridSelector.class);
    when(failOpenHybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(AR_P1_RG1_SERVER_B, 1.0), new ImmutablePair<>(AR_P0_RG0_SERVER_A, 2.0)));
    FailureDetector failureDetector = mock(FailureDetector.class);
    when(failureDetector.getUnhealthyServers()).thenReturn(allInstances);
    ReplicaGroupInstanceSelector failOpenSelector = buildArSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE,
        failOpenHybridSelector, new PinotConfiguration(Map.of()), Set.of(), new FailOpenPolicy(true),
        failureDetector);
    InstanceSelector.SelectionResult failOpenResult =
        failOpenSelector.select(brokerRequest, List.of(AR_SEGMENT0), 0);

    assertEquals(getSegmentToInstanceMap(failOpenResult), Map.of(AR_SEGMENT0, AR_P0_RG0_SERVER_A));
    assertTrue(failOpenResult.getUnavailableSegments().isEmpty());
    verify(failOpenHybridSelector, never()).fetchServerRankingsWithScores(any());
  }

  @Test
  public void testBalancedFailOpenBypassesAdaptiveRanking() {
    // Scenario: mirrors testReplicaGroupFailOpenBypassesAdaptiveRanking, but for BalancedInstanceSelector, whose
    // fail-open routing also picks the candidate by index instead of using adaptive selection.
    // Expected: healthy selection honors AR's preference for B; the fail-open selection (both candidates unavailable
    // + unhealthy, fail-open enabled) ignores AR and falls back to round-robin-by-requestId (candidate index 0 = A).
    Set<String> allInstances = Set.of(AR_P0_RG0_SERVER_A, AR_P1_RG1_SERVER_B);

    HybridSelector healthyHybridSelector = mock(HybridSelector.class);
    when(healthyHybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(AR_P1_RG1_SERVER_B, 1.0), new ImmutablePair<>(AR_P0_RG0_SERVER_A, 2.0)));
    // BalancedInstanceSelector's AR path (PriorityPoolInstanceSelector.choose) calls select(), not just
    // fetchServerRankingsWithScores(), so it must be stubbed too, unlike ReplicaGroup/StrictReplicaGroup.
    when(healthyHybridSelector.select(any())).thenReturn(AR_P1_RG1_SERVER_B);
    BalancedInstanceSelector healthySelector = buildBalancedArSelector(healthyHybridSelector, allInstances,
        FailOpenPolicy.disabled(), new NoOpFailureDetector());
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(null);
    InstanceSelector.SelectionResult healthyResult = healthySelector.select(brokerRequest, List.of(AR_SEGMENT0), 0);
    assertEquals(getSegmentToInstanceMap(healthyResult), Map.of(AR_SEGMENT0, AR_P1_RG1_SERVER_B));

    HybridSelector failOpenHybridSelector = mock(HybridSelector.class);
    when(failOpenHybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(AR_P1_RG1_SERVER_B, 1.0), new ImmutablePair<>(AR_P0_RG0_SERVER_A, 2.0)));
    FailureDetector failureDetector = mock(FailureDetector.class);
    when(failureDetector.getUnhealthyServers()).thenReturn(allInstances);
    BalancedInstanceSelector failOpenSelector = buildBalancedArSelector(failOpenHybridSelector, Set.of(),
        new FailOpenPolicy(true), failureDetector);
    InstanceSelector.SelectionResult failOpenResult =
        failOpenSelector.select(brokerRequest, List.of(AR_SEGMENT0), 0);

    assertEquals(getSegmentToInstanceMap(failOpenResult), Map.of(AR_SEGMENT0, AR_P0_RG0_SERVER_A));
    assertTrue(failOpenResult.getUnavailableSegments().isEmpty());
    verify(failOpenHybridSelector, never()).fetchServerRankingsWithScores(any());
  }

  @Test
  public void testStrictReplicaGroupFailOpenBypassesAdaptiveWithoutSplittingPartition() {
    // Scenario: seg0 and seg1 share one partition (candidates STRICT_RG0_SERVER_A / STRICT_RG1_SERVER_C). Both
    // candidates are excluded from enabledInstances (fully unavailable) and reported unhealthy, with fail-open
    // enabled, so AR must be bypassed for the whole partition during fail-open reselection.
    // Expected: both seg0 and seg1 land on the same instance (round-robin candidate index 0 = A, consistent with the
    // partition-shared candidate ordering), proving the AR bypass does not split a same-partition segment group
    // across different candidates. hybridSelector.fetchServerRankingsWithScores must never be consulted.
    HybridSelector hybridSelector = mock(HybridSelector.class);
    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0), new ImmutablePair<>(STRICT_RG0_SERVER_A, 2.0)));
    FailureDetector failureDetector = mock(FailureDetector.class);
    when(failureDetector.getUnhealthyServers()).thenReturn(Set.of(STRICT_RG0_SERVER_A, STRICT_RG1_SERVER_C));
    StrictReplicaGroupInstanceSelector failOpenSelector = buildStrictReplicaGroupArSelector(hybridSelector,
        mock(BrokerMetrics.class), new PinotConfiguration(Map.of()), false, Set.of(),
        new FailOpenPolicy(true), failureDetector);
    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(null);

    InstanceSelector.SelectionResult result =
        failOpenSelector.select(brokerRequest, List.of(STRICT_SEGMENT0, STRICT_SEGMENT1), 0);

    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG0_SERVER_A));
    assertTrue(result.getUnavailableSegments().isEmpty());
    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
  }

  @Test
  public void testStrictReplicaGroupAdaptivePicksHealthiestCandidatePerPartition() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    BrokerMetrics brokerMetrics = mock(BrokerMetrics.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector,
        brokerMetrics);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0),  // rank 0 (best)
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 2.0),  // rank 1
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 3.0),  // rank 2
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 4.0)   // rank 3 (worst)
    ));

    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);

    // Each partition independently prefers its healthier replica. Segments 0 and 1 share a candidate list, so they
    // make the same choice.
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));
    // Metrics are reported per selected pool.
    verify(brokerMetrics).addMeteredValue(eq(BrokerMeter.POOL_SEG_QUERIES), eq(3L),
        eq(BrokerMetrics.getTagForPreferredPool(null)), eq(String.valueOf(FALLBACK_POOL_ID)));
  }

  @Test
  public void testStrictReplicaGroupAdaptivePicksOtherHealthyCandidates() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 1.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 2.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 3.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 4.0)
    ));

    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);

    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));
  }

  @Test
  public void testStrictReplicaGroupAdaptivePrefersPoolBeforeAdaptiveHealth() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 2.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 90.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 100.0)
    ));

    Map<String, String> queryOptions = Map.of(
        CommonConstants.Broker.Request.QueryOptionKey.ORDERED_PREFERRED_POOLS, "0");
    InstanceSelector.SelectionResult result = instanceSelector.select(STRICT_SEGMENTS, 0,
        buildStrictReplicaGroupSegmentStates(0, 1), queryOptions);

    // Preferred pools are the primary selection criterion, even when another pool is healthier.
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveUsesHealthWithinPreferredPool() {
    String nonPreferredServerE = "strict_rg2_server_e";
    String nonPreferredServerF = "strict_rg2_server_f";
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(nonPreferredServerE, 0.0),
        new ImmutablePair<>(nonPreferredServerF, 0.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 2.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 20.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 30.0)
    ));

    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    List<SegmentInstanceCandidate> partition0Candidates = Arrays.asList(
        new SegmentInstanceCandidate(STRICT_RG0_SERVER_A, true, 0, 0),
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_C, true, 0, 1),
        new SegmentInstanceCandidate(nonPreferredServerE, true, 1, 2));
    candidatesMap.put(STRICT_SEGMENT0, partition0Candidates);
    candidatesMap.put(STRICT_SEGMENT1, partition0Candidates);
    candidatesMap.put(STRICT_SEGMENT2, Arrays.asList(
        new SegmentInstanceCandidate(STRICT_RG0_SERVER_B, true, 0, 0),
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_D, true, 0, 1),
        new SegmentInstanceCandidate(nonPreferredServerF, true, 1, 2)));
    SegmentStates segmentStates = createSegmentStates(candidatesMap, Set.of());

    Map<String, String> queryOptions = Map.of(
        CommonConstants.Broker.Request.QueryOptionKey.ORDERED_PREFERRED_POOLS, "0");
    InstanceSelector.SelectionResult result = instanceSelector.select(STRICT_SEGMENTS, 1, segmentStates, queryOptions);

    // The healthiest candidate within pool 0 wins, while the healthier candidates in pool 1 are ignored.
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveEmptyRankingsFallBackToRoundRobin() {
    // When adaptive ranking returns no servers, fall back to round-robin by candidate index.
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of());

    // requestId=0 picks candidate index 0.
    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), null);
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));

    // requestId=1 picks candidate index 1.
    result = instanceSelector.select(STRICT_SEGMENTS, 1, buildStrictReplicaGroupSegmentStates(), null);
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveSupportsFixedReplicaQueryOption() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    Map<String, String> queryOptions = Map.of(
        CommonConstants.Broker.Request.QueryOptionKey.USE_FIXED_REPLICA, "true");
    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), queryOptions);
    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
    Map<String, String> segmentToInstanceMap = getSegmentToInstanceMap(result);
    assertEquals(segmentToInstanceMap.get(STRICT_SEGMENT0), segmentToInstanceMap.get(STRICT_SEGMENT1));
  }

  @Test
  public void testStrictReplicaGroupAdaptivePreservesNumReplicaGroupsToQuery() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    Map<String, String> queryOptions = Map.of(
        CommonConstants.Broker.Request.QueryOptionKey.NUM_REPLICA_GROUPS_TO_QUERY, "2");
    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 0, buildStrictReplicaGroupSegmentStates(), queryOptions);

    verify(hybridSelector, never()).fetchServerRankingsWithScores(any());
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG0_SERVER_A,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveIsConsistentWithinEachPartition() {
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 2.0),
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 3.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 4.0)
    ));

    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, 42, buildStrictReplicaGroupSegmentStates(), null);

    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG0_SERVER_B));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveUsesFilteredCandidatesPerPartition() {
    String partition0Segment0 = "partition0_segment0";
    String partition0Segment1 = "partition0_segment1";
    String partition1Segment0 = "partition1_segment0";
    String partition1Segment1 = "partition1_segment1";
    List<String> segments = List.of(partition0Segment0, partition0Segment1, partition1Segment0,
        partition1Segment1);
    String partition0Replica0 = "partition0_replica0";
    String partition0Replica1 = "partition0_replica1";
    String partition1Replica0 = "partition1_replica0";
    String partition1Replica1 = "partition1_replica1";
    HybridSelector hybridSelector = mock(HybridSelector.class);

    RoutingConfig routingConfig = new RoutingConfig(null, null, STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("partitionedTable")
        .setRoutingConfig(routingConfig).build();
    IdealState idealState = createIdealState(Map.of(
        partition0Segment0, List.of(Pair.of(partition0Replica0, ONLINE), Pair.of(partition0Replica1, ONLINE)),
        partition0Segment1, List.of(Pair.of(partition0Replica0, ONLINE), Pair.of(partition0Replica1, ONLINE)),
        partition1Segment0, List.of(Pair.of(partition1Replica0, ONLINE), Pair.of(partition1Replica1, ONLINE)),
        partition1Segment1, List.of(Pair.of(partition1Replica0, ONLINE), Pair.of(partition1Replica1, ONLINE))));
    // Degrade opposite replica positions in the two partitions. Strict state construction must remove each degraded
    // replica from every old segment with the same IdealState assignment.
    ExternalView externalView = createExternalView(Map.of(
        partition0Segment0, List.of(Pair.of(partition0Replica0, ONLINE), Pair.of(partition0Replica1, ONLINE)),
        partition0Segment1, List.of(Pair.of(partition0Replica0, OFFLINE), Pair.of(partition0Replica1, ONLINE)),
        partition1Segment0, List.of(Pair.of(partition1Replica0, ONLINE), Pair.of(partition1Replica1, ONLINE)),
        partition1Segment1, List.of(Pair.of(partition1Replica0, ONLINE), Pair.of(partition1Replica1, OFFLINE))));

    ServerInstance server0 = mock(ServerInstance.class);
    when(server0.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance server1 = mock(ServerInstance.class);
    when(server1.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance server2 = mock(ServerInstance.class);
    when(server2.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance server3 = mock(ServerInstance.class);
    when(server3.getPool()).thenReturn(FALLBACK_POOL_ID);
    Map<String, ServerInstance> serverMap = Map.of(partition0Replica0, server0, partition0Replica1, server1,
        partition1Replica0, server2, partition1Replica1, server3);
    StrictReplicaGroupInstanceSelector instanceSelector =
        (StrictReplicaGroupInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
            mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), hybridSelector,
            new PinotConfiguration(Map.of()),
            Set.of(partition0Replica0, partition0Replica1, partition1Replica0, partition1Replica1), serverMap,
            idealState, externalView, new HashSet<>(segments));

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of(
        new ImmutablePair<>(partition1Replica0, 1.0), new ImmutablePair<>(partition0Replica1, 2.0)));

    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(null);

    InstanceSelector.SelectionResult result = instanceSelector.select(brokerRequest, segments, 0);

    assertEquals(getSegmentToInstanceMap(result), Map.of(
        partition0Segment0, partition0Replica1,
        partition0Segment1, partition0Replica1,
        partition1Segment0, partition1Replica0,
        partition1Segment1, partition1Replica0));
    assertTrue(result.getUnavailableSegments().isEmpty());
  }

  @Test
  public void testStrictReplicaGroupAdaptiveNewSegmentNotFalselyUnavailable() {
    // Topology: server_a (replica group 0) hosts seg0 only. seg1 has no online instance (simulating a
    // new/unassigned segment with null candidates in segmentStates). Replica group 0 is chosen (only group).
    // seg1 should NOT appear in unavailable — it is a new segment, not a dropped one.
    String serverA = "new_server_a";
    String seg0 = "new_seg0";
    String seg1 = "new_seg1";
    List<String> segments = Arrays.asList(seg0, seg1);
    HybridSelector hybridSelector = mock(HybridSelector.class);

    RoutingConfig routingConfig = new RoutingConfig(null, null, STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testNewSegTable")
        .setRoutingConfig(routingConfig).build();
    // seg1 intentionally absent from idealState/externalView → null candidates (new segment)
    IdealState idealState = createIdealState(Map.of(
        seg0, List.of(Pair.of(serverA, ONLINE))));
    ExternalView externalView = createExternalView(Map.of(
        seg0, List.of(Pair.of(serverA, ONLINE))));
    ServerInstance serverAInstance = mock(ServerInstance.class);
    when(serverAInstance.getPool()).thenReturn(FALLBACK_POOL_ID);
    StrictReplicaGroupInstanceSelector instanceSelector =
        (StrictReplicaGroupInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
            mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), hybridSelector,
            new PinotConfiguration(Map.of()),
            Set.of(serverA),
            Map.of(serverA, serverAInstance),
            idealState, externalView, new HashSet<>(List.of(seg0)));

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(serverA, 1.0)));

    BrokerRequest brokerRequest = mock(BrokerRequest.class);
    PinotQuery pinotQuery = mock(PinotQuery.class);
    when(brokerRequest.getPinotQuery()).thenReturn(pinotQuery);
    when(pinotQuery.getQueryOptions()).thenReturn(null);

    InstanceSelector.SelectionResult result = instanceSelector.select(brokerRequest, segments, 0);
    assertEquals(getSegmentToInstanceMap(result), Map.of(seg0, serverA));
    // seg1 has null candidates (not yet in the selector's state) → must NOT appear as unavailable
    assertTrue(result.getUnavailableSegments().isEmpty());
  }

  @Test
  public void testStrictReplicaGroupAdaptiveNewSegmentWithCandidateRemainsOptional() {
    String newSegment = "new_seg_with_candidate";
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);

    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 1.0),
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 2.0)
    ));

    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    candidatesMap.put(STRICT_SEGMENT0, List.of(
        new SegmentInstanceCandidate(STRICT_RG0_SERVER_A, true, FALLBACK_POOL_ID, 0)));
    candidatesMap.put(newSegment, List.of(
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_D, false, FALLBACK_POOL_ID, 1)));
    SegmentStates segmentStates = createSegmentStates(candidatesMap, Set.of());

    InstanceSelector.SelectionResult result =
        instanceSelector.select(List.of(STRICT_SEGMENT0, newSegment), 0, segmentStates, Map.of());

    assertEquals(getSegmentToInstanceMap(result), Map.of(STRICT_SEGMENT0, STRICT_RG0_SERVER_A));
    assertEquals(getOptionalSegmentToInstanceMap(result), Map.of(newSegment, STRICT_RG1_SERVER_D));
  }

  @Test
  public void testStrictReplicaGroupAdaptiveOnlyQueryRelevantServersScored() {
    // The selector has an extra server (server_e) that only hosts seg_extra, which is not in the query.
    // server_e should never be scored for a query over STRICT_SEGMENTS.
    String rg1ServerE = "server_e";
    String segExtra = "seg_extra";
    HybridSelector hybridSelector = mock(HybridSelector.class);

    RoutingConfig routingConfig = new RoutingConfig(null, null, STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testUpsertTable")
        .setRoutingConfig(routingConfig).build();
    // server_e's pool intentionally differs from the queried servers to show pool is irrelevant.
    // segExtra places server_d at position 0 and server_e at position 1 (idealStateReplicaId=1).
    IdealState idealState = createIdealState(Map.of(
        STRICT_SEGMENT0, List.of(Pair.of(STRICT_RG0_SERVER_A, ONLINE), Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT1, List.of(Pair.of(STRICT_RG0_SERVER_A, ONLINE), Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT2, List.of(Pair.of(STRICT_RG0_SERVER_B, ONLINE), Pair.of(STRICT_RG1_SERVER_D, ONLINE)),
        segExtra, List.of(Pair.of(STRICT_RG1_SERVER_D, ONLINE), Pair.of(rg1ServerE, ONLINE))));
    ExternalView externalView = createExternalView(Map.of(
        STRICT_SEGMENT0, List.of(Pair.of(STRICT_RG0_SERVER_A, ONLINE), Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT1, List.of(Pair.of(STRICT_RG0_SERVER_A, ONLINE), Pair.of(STRICT_RG1_SERVER_C, ONLINE)),
        STRICT_SEGMENT2, List.of(Pair.of(STRICT_RG0_SERVER_B, ONLINE), Pair.of(STRICT_RG1_SERVER_D, ONLINE)),
        segExtra, List.of(Pair.of(STRICT_RG1_SERVER_D, ONLINE), Pair.of(rg1ServerE, ONLINE))));
    ServerInstance serverA = mock(ServerInstance.class);
    when(serverA.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverB = mock(ServerInstance.class);
    when(serverB.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverC = mock(ServerInstance.class);
    when(serverC.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverD = mock(ServerInstance.class);
    when(serverD.getPool()).thenReturn(FALLBACK_POOL_ID);
    ServerInstance serverEInstance = mock(ServerInstance.class);
    when(serverEInstance.getPool()).thenReturn(99);
    Map<String, ServerInstance> serverMap = Map.of(
        STRICT_RG0_SERVER_A, serverA, STRICT_RG0_SERVER_B, serverB,
        STRICT_RG1_SERVER_C, serverC, STRICT_RG1_SERVER_D, serverD,
        rg1ServerE, serverEInstance);
    Set<String> allSegments = new HashSet<>(STRICT_SEGMENTS);
    allSegments.add(segExtra);
    StrictReplicaGroupInstanceSelector instanceSelector =
        (StrictReplicaGroupInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
            mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), hybridSelector,
            new PinotConfiguration(Map.of()),
            Set.of(STRICT_RG0_SERVER_A, STRICT_RG0_SERVER_B,
                STRICT_RG1_SERVER_C, STRICT_RG1_SERVER_D, rg1ServerE),
            serverMap, idealState, externalView, allSegments);

    // server_e has a much worse mocked score but hosts no query segments, so it should never be ranked.
    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(Arrays.asList(
        new ImmutablePair<>(STRICT_RG1_SERVER_C, 1.0),   // rank 0
        new ImmutablePair<>(STRICT_RG1_SERVER_D, 2.0),   // rank 1
        new ImmutablePair<>(STRICT_RG0_SERVER_A, 3.0),   // rank 2
        new ImmutablePair<>(STRICT_RG0_SERVER_B, 4.0),   // rank 3
        new ImmutablePair<>(rg1ServerE, 99.0)        // rank 4 (not query-relevant)
    ));

    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    candidatesMap.put(STRICT_SEGMENT0,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_A, STRICT_RG1_SERVER_C));
    candidatesMap.put(STRICT_SEGMENT1,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_A, STRICT_RG1_SERVER_C));
    candidatesMap.put(STRICT_SEGMENT2,
        buildStrictReplicaGroupCandidates(STRICT_RG0_SERVER_B, STRICT_RG1_SERVER_D));
    candidatesMap.put(segExtra, Arrays.asList(
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_D, true, FALLBACK_POOL_ID, 0),
        new SegmentInstanceCandidate(rg1ServerE, true, 99, 1)));
    SegmentStates segmentStates = createSegmentStates(candidatesMap, Set.of());

    InstanceSelector.SelectionResult result = instanceSelector.select(STRICT_SEGMENTS, 0, segmentStates, null);

    // Each query partition picks its healthiest candidate; server_e is not considered because it hosts no query
    // segments.
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));

    ArgumentCaptor<List<String>> rankedCandidatesCaptor = ArgumentCaptor.forClass(List.class);
    verify(hybridSelector).fetchServerRankingsWithScores(rankedCandidatesCaptor.capture());
    assertEquals(new HashSet<>(rankedCandidatesCaptor.getValue()),
        Set.of(STRICT_RG0_SERVER_A, STRICT_RG0_SERVER_B,
            STRICT_RG1_SERVER_C, STRICT_RG1_SERVER_D));
    assertEquals(rankedCandidatesCaptor.getValue().size(), 4);
  }

  @Test
  public void testStrictReplicaGroupAdaptiveHandlesMinimumRequestId() {
    String replicaGroup2ServerE = "strict_rg2_server_e";
    String replicaGroup2ServerF = "strict_rg2_server_f";
    HybridSelector hybridSelector = mock(HybridSelector.class);
    StrictReplicaGroupInstanceSelector instanceSelector = buildStrictReplicaGroupArSelector(hybridSelector);
    when(hybridSelector.fetchServerRankingsWithScores(any())).thenReturn(List.of());

    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    List<SegmentInstanceCandidate> partition0Candidates = Arrays.asList(
        new SegmentInstanceCandidate(STRICT_RG0_SERVER_A, true, FALLBACK_POOL_ID, 0),
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_C, true, FALLBACK_POOL_ID, 1),
        new SegmentInstanceCandidate(replicaGroup2ServerE, true, FALLBACK_POOL_ID, 2));
    candidatesMap.put(STRICT_SEGMENT0, partition0Candidates);
    candidatesMap.put(STRICT_SEGMENT1, partition0Candidates);
    candidatesMap.put(STRICT_SEGMENT2, Arrays.asList(
        new SegmentInstanceCandidate(STRICT_RG0_SERVER_B, true, FALLBACK_POOL_ID, 0),
        new SegmentInstanceCandidate(STRICT_RG1_SERVER_D, true, FALLBACK_POOL_ID, 1),
        new SegmentInstanceCandidate(replicaGroup2ServerF, true, FALLBACK_POOL_ID, 2)));
    SegmentStates segmentStates = createSegmentStates(candidatesMap, Set.of());

    InstanceSelector.SelectionResult result =
        instanceSelector.select(STRICT_SEGMENTS, Integer.MIN_VALUE, segmentStates, null);

    // floorMod(Integer.MIN_VALUE, 3) is 1.
    assertEquals(getSegmentToInstanceMap(result), Map.of(
        STRICT_SEGMENT0, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT1, STRICT_RG1_SERVER_C,
        STRICT_SEGMENT2, STRICT_RG1_SERVER_D));
  }
}
