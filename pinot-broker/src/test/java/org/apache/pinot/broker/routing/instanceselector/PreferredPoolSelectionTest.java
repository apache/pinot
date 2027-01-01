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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.pinot.broker.routing.adaptiveserverselector.ServerSelectionContext;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.broker.routing.instanceselector.SegmentStatesTestUtils.createSegmentStates;
import static org.apache.pinot.broker.routing.instanceselector.SelectionResultTestUtils.getSegmentToInstanceMap;
import static org.apache.pinot.spi.config.table.RoutingConfig.BALANCED_INSTANCE_SELECTOR_TYPE;
import static org.apache.pinot.spi.config.table.RoutingConfig.REPLICA_GROUP_INSTANCE_SELECTOR_TYPE;
import static org.apache.pinot.spi.config.table.RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


/// Tests that the `orderedPreferredPools` query option keeps the non-adaptive instance selection (balanced,
/// replica-group and strict replica-group) in the preferred pool, with a fallback per group of segments.
///
/// Layout: two zones, pool 0 (servers `*_a`) and pool 1 (servers `*_b`). Each mirror pair holds one copy per pool,
/// except `seg5`, which only has a copy in pool 1, and the `wide` group, which has two copies in pool 0.
public class PreferredPoolSelectionTest {
  private static final String TABLE_NAME = "testTable_OFFLINE";
  private static final String S1A = "Server_s1_a";
  private static final String S1B = "Server_s1_b";
  private static final String S2A = "Server_s2_a";
  private static final String S2B = "Server_s2_b";
  private static final String S3A = "Server_s3_a";
  private static final String S4A = "Server_s4_a";
  private static final String S3B = "Server_s3_b";
  private static final Map<String, Integer> POOLS =
      Map.of(S1A, 0, S1B, 1, S2A, 0, S2B, 1, S3A, 0, S4A, 0, S3B, 1);

  // Mirror groups: the segments of a group share the same candidates
  private static final List<String> MIRROR_SEGMENTS = List.of("seg0", "seg1", "seg2", "seg3");
  private static final String POOL_1_ONLY_SEGMENT = "seg5";
  private static final List<String> WIDE_SEGMENTS = List.of("wide0", "wide1", "wide2", "wide3");

  @DataProvider
  public static Object[][] selectorTypes() {
    return new Object[][]{
        {BALANCED_INSTANCE_SELECTOR_TYPE}, {REPLICA_GROUP_INSTANCE_SELECTOR_TYPE},
        {STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE}
    };
  }

  @Test(dataProvider = "selectorTypes")
  public void testEverySegmentIsReadFromThePreferredPool(String selectorType) {
    BaseInstanceSelector selector = newSelector(selectorType);
    List<String> segments = new ArrayList<>(MIRROR_SEGMENTS);
    for (int pool = 0; pool <= 1; pool++) {
      for (int requestId = 0; requestId < 4; requestId++) {
        Map<String, String> segmentToInstance =
            select(selector, segments, requestId, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "" + pool));
        assertEquals(segmentToInstance.keySet(), new HashSet<>(segments));
        for (Map.Entry<String, String> entry : segmentToInstance.entrySet()) {
          assertEquals((int) POOLS.get(entry.getValue()), pool,
              selectorType + " request " + requestId + " read " + entry.getKey() + " outside pool " + pool);
        }
      }
    }
  }

  @Test(dataProvider = "selectorTypes")
  public void testSegmentWithoutCopyInThePoolFallsBackToAnotherPool(String selectorType) {
    BaseInstanceSelector selector = newSelector(selectorType);
    List<String> segments = new ArrayList<>(MIRROR_SEGMENTS);
    segments.add(POOL_1_ONLY_SEGMENT);
    Map<String, String> segmentToInstance =
        select(selector, segments, 0, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"));
    // The segment stays available, on its only copy, and the other segments stay in pool 0
    assertEquals(segmentToInstance.get(POOL_1_ONLY_SEGMENT), S2B);
    for (String segment : MIRROR_SEGMENTS) {
      assertEquals((int) POOLS.get(segmentToInstance.get(segment)), 0);
    }
  }

  @Test(dataProvider = "selectorTypes")
  public void testOrderedPoolsUseTheFirstPoolWithACopy(String selectorType) {
    BaseInstanceSelector selector = newSelector(selectorType);
    // Pool 7 holds no copy, so pool 1 is used
    Map<String, String> segmentToInstance =
        select(selector, MIRROR_SEGMENTS, 0, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "7|1|0"));
    for (String instance : segmentToInstance.values()) {
      assertEquals((int) POOLS.get(instance), 1);
    }
  }

  @Test
  public void testStrictReplicaGroupKeepsAPartitionOnOneServerInThePool() {
    BaseInstanceSelector selector = newSelector(STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE);
    for (int requestId = 0; requestId < 4; requestId++) {
      Map<String, String> segmentToInstance =
          select(selector, MIRROR_SEGMENTS, requestId, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "1"));
      // seg0, seg1 form one group and seg2, seg3 another: each group on one server of pool 1
      assertEquals(segmentToInstance.get("seg0"), S1B);
      assertEquals(segmentToInstance.get("seg1"), S1B);
      assertEquals(segmentToInstance.get("seg2"), S2B);
      assertEquals(segmentToInstance.get("seg3"), S2B);
    }
  }

  @Test
  public void testReplicaGroupRotatesOverTheCopiesInThePool() {
    BaseInstanceSelector selector = newSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE);
    // The wide group has two copies in pool 0: the request id picks one of them, for all the segments of the group
    Set<String> picked = new HashSet<>();
    for (int requestId = 0; requestId < 4; requestId++) {
      Map<String, String> segmentToInstance =
          select(selector, WIDE_SEGMENTS, requestId, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"));
      assertEquals(new HashSet<>(segmentToInstance.values()).size(), 1);
      picked.addAll(segmentToInstance.values());
    }
    assertEquals(picked, Set.of(S3A, S4A));
  }

  @Test
  public void testBalancedSpreadsOverTheCopiesInThePool() {
    BaseInstanceSelector selector = newSelector(BALANCED_INSTANCE_SELECTOR_TYPE);
    Map<String, String> segmentToInstance =
        select(selector, WIDE_SEGMENTS, 0, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"));
    assertEquals(new HashSet<>(segmentToInstance.values()), Set.of(S3A, S4A));
    segmentToInstance = select(selector, WIDE_SEGMENTS, 0, Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "1"));
    assertEquals(new HashSet<>(segmentToInstance.values()), Set.of(S3B));
  }

  @Test
  public void testReplicaGroupsToQueryAndFixedReplicaStayInThePool() {
    BaseInstanceSelector replicaGroup = newSelector(REPLICA_GROUP_INSTANCE_SELECTOR_TYPE);
    Map<String, String> segmentToInstance = select(replicaGroup, MIRROR_SEGMENTS, 0,
        Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "1", QueryOptionKey.NUM_REPLICA_GROUPS_TO_QUERY, "2"));
    for (String instance : segmentToInstance.values()) {
      assertEquals((int) POOLS.get(instance), 1);
    }
    for (String selectorType : List.of(BALANCED_INSTANCE_SELECTOR_TYPE, REPLICA_GROUP_INSTANCE_SELECTOR_TYPE)) {
      segmentToInstance = select(newSelector(selectorType), MIRROR_SEGMENTS, 0,
          Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "1", QueryOptionKey.USE_FIXED_REPLICA, "true"));
      for (String instance : segmentToInstance.values()) {
        assertEquals((int) POOLS.get(instance), 1, selectorType);
      }
    }
  }

  @Test(dataProvider = "selectorTypes")
  public void testWithoutTheOptionBothPoolsAreUsedAsBefore(String selectorType) {
    BaseInstanceSelector selector = newSelector(selectorType);
    Set<Integer> poolsUsed = new HashSet<>();
    for (int requestId = 0; requestId < 4; requestId++) {
      for (String instance : select(selector, MIRROR_SEGMENTS, requestId, Map.of()).values()) {
        poolsUsed.add(POOLS.get(instance));
      }
    }
    assertEquals(poolsUsed, Set.of(0, 1));
  }

  /// The filter reads each candidate's pool from the live enabled servers, not from the pool cached in the segment
  /// groups. The cache can be stale: after a restart, a server that is ONLINE in the external view before it is
  /// enabled is cached with the fallback pool, and a pool added or changed on a running server does not rebuild the
  /// groups until the table's next assignment change.
  @Test(dataProvider = "selectorTypes")
  public void testPoolsAreReadFromTheLiveServers(String selectorType) {
    Map<String, ServerInstance> liveServers = liveServers(POOLS);
    BaseInstanceSelector selector = newSelector(selectorType, liveServers);
    Map<String, Integer> fallbackPools = new HashMap<>();
    for (String instance : POOLS.keySet()) {
      fallbackPools.put(instance, -1);
    }

    // Restart: the cached pools are the fallback pool, the live servers have their pools
    for (int requestId = 0; requestId < 4; requestId++) {
      Map<String, String> segmentToInstance = select(selector, MIRROR_SEGMENTS, requestId,
          Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"), segmentStates(fallbackPools));
      for (Map.Entry<String, String> entry : segmentToInstance.entrySet()) {
        assertEquals((int) POOLS.get(entry.getValue()), 0,
            selectorType + " request " + requestId + " read " + entry.getKey() + " outside pool 0");
      }
    }

    // Pool changed on running servers: the live pools are swapped, the cached pools are the old ones
    Map<String, Integer> swappedPools = new HashMap<>();
    for (Map.Entry<String, Integer> entry : POOLS.entrySet()) {
      swappedPools.put(entry.getKey(), 1 - entry.getValue());
    }
    liveServers.putAll(liveServers(swappedPools));
    for (int requestId = 0; requestId < 4; requestId++) {
      Map<String, String> segmentToInstance = select(selector, MIRROR_SEGMENTS, requestId,
          Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, "0"), segmentStates(POOLS));
      for (Map.Entry<String, String> entry : segmentToInstance.entrySet()) {
        assertEquals((int) swappedPools.get(entry.getValue()), 0,
            selectorType + " request " + requestId + " read " + entry.getKey() + " outside the new pool 0");
      }
    }
  }

  @Test
  public void testPreferredPoolFilter() {
    SegmentInstanceCandidate a0 = new SegmentInstanceCandidate(S3A, true, 0, 0);
    SegmentInstanceCandidate b1 = new SegmentInstanceCandidate(S3B, true, 1, 1);
    SegmentInstanceCandidate c0 = new SegmentInstanceCandidate(S4A, true, 0, 2);
    List<SegmentInstanceCandidate> candidates = List.of(a0, b1, c0);
    SegmentStates segmentStates = createSegmentStates(Map.of("seg", candidates), Set.of());
    GroupRouting routing = segmentStates.getGroupRouting(segmentStates.getGroupId("seg"));

    PreferredPoolFilter pool0 = newFilter("0");
    assertEquals(pool0.getNumCandidates(routing), 2);
    assertEquals(routing.getCandidates().get(pool0.select(routing, 0)), a0);
    assertEquals(routing.getCandidates().get(pool0.select(routing, 1)), c0);
    assertEquals(routing.getCandidates().get(pool0.select(routing, -1)), c0);

    PreferredPoolFilter pool1 = newFilter("1");
    assertEquals(pool1.getNumCandidates(routing), 1);
    assertEquals(routing.getCandidates().get(pool1.select(routing, 5)), b1);

    // No candidate in any preferred pool: all the candidates are considered
    PreferredPoolFilter pool9 = newFilter("9");
    assertEquals(pool9.getNumCandidates(routing), 3);
    assertEquals(pool9.select(routing, 4), 1);

    assertNull(PreferredPoolFilter.forQuery(
        new ServerSelectionContext(Map.of(), new InstanceSelectorConfig(false, 300, false)), liveServers(POOLS)));
  }

  private static PreferredPoolFilter newFilter(String pools) {
    Map<String, String> queryOptions = Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, pools);
    return PreferredPoolFilter.forQuery(
        new ServerSelectionContext(queryOptions, new InstanceSelectorConfig(false, 300, false)), liveServers(POOLS));
  }

  private static Map<String, String> select(BaseInstanceSelector selector, List<String> segments, int requestId,
      Map<String, String> queryOptions) {
    return select(selector, segments, requestId, queryOptions, segmentStates());
  }

  private static Map<String, String> select(BaseInstanceSelector selector, List<String> segments, int requestId,
      Map<String, String> queryOptions, SegmentStates segmentStates) {
    return getSegmentToInstanceMap(selector.select(segments, requestId, segmentStates, new HashMap<>(queryOptions)));
  }

  /// Returns enabled servers, by instance id, in the given pools.
  private static Map<String, ServerInstance> liveServers(Map<String, Integer> pools) {
    Map<String, ServerInstance> servers = new HashMap<>();
    for (Map.Entry<String, Integer> entry : pools.entrySet()) {
      ServerInstance serverInstance = mock(ServerInstance.class);
      when(serverInstance.getPool()).thenReturn(entry.getValue());
      servers.put(entry.getKey(), serverInstance);
    }
    return servers;
  }

  /// The candidates of every segment, in instance order. Segments sharing a list share a group.
  private static Map<String, List<String>> layout() {
    Map<String, List<String>> layout = new LinkedHashMap<>();
    List<String> pair1 = List.of(S1A, S1B);
    List<String> pair2 = List.of(S2A, S2B);
    List<String> wide = List.of(S3A, S3B, S4A);
    layout.put("seg0", pair1);
    layout.put("seg1", pair1);
    layout.put("seg2", pair2);
    layout.put("seg3", pair2);
    layout.put(POOL_1_ONLY_SEGMENT, List.of(S2B));
    for (String segment : WIDE_SEGMENTS) {
      layout.put(segment, wide);
    }
    return layout;
  }

  private static SegmentStates segmentStates() {
    return segmentStates(POOLS);
  }

  /// The segment states of [#layout()], with the given pools cached in the candidates.
  private static SegmentStates segmentStates(Map<String, Integer> cachedPools) {
    Map<List<String>, List<SegmentInstanceCandidate>> groups = new HashMap<>();
    Map<String, List<SegmentInstanceCandidate>> candidatesMap = new HashMap<>();
    for (Map.Entry<String, List<String>> entry : layout().entrySet()) {
      candidatesMap.put(entry.getKey(), groups.computeIfAbsent(entry.getValue(), instances -> {
        List<SegmentInstanceCandidate> candidates = new ArrayList<>();
        for (int i = 0; i < instances.size(); i++) {
          candidates.add(new SegmentInstanceCandidate(instances.get(i), true, cachedPools.get(instances.get(i)), i));
        }
        return candidates;
      }));
    }
    return createSegmentStates(candidatesMap, Set.of());
  }

  private static BaseInstanceSelector newSelector(String selectorType) {
    return newSelector(selectorType, liveServers(POOLS));
  }

  private static BaseInstanceSelector newSelector(String selectorType, Map<String, ServerInstance> serverMap) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
        .setRoutingConfig(new RoutingConfig(null, null, selectorType, false)).build();
    Map<String, List<Pair<String, String>>> segmentState = new HashMap<>();
    for (Map.Entry<String, List<String>> entry : layout().entrySet()) {
      List<Pair<String, String>> instanceStates = new ArrayList<>();
      for (String instance : entry.getValue()) {
        instanceStates.add(Pair.of(instance, ONLINE));
      }
      segmentState.put(entry.getKey(), instanceStates);
    }
    IdealState idealState = ReplicaGroupSelectorTest.createIdealState(segmentState);
    ExternalView externalView = ReplicaGroupSelectorTest.createExternalView(segmentState);
    // No adaptive server selector: the default NO_OP routing
    return (BaseInstanceSelector) InstanceSelectorFactory.getInstanceSelector(tableConfig,
        mock(ZkHelixPropertyStore.class), mock(BrokerMetrics.class), null, new PinotConfiguration(Map.of()),
        POOLS.keySet(), serverMap, idealState, externalView, new HashSet<>(layout().keySet()));
  }
}
