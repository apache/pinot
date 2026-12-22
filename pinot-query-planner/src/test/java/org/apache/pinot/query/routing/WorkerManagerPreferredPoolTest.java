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
package org.apache.pinot.query.routing;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.query.context.PlannerContext;
import org.apache.pinot.query.planner.physical.DispatchablePlanContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;


/// Tests that the worker placement the planner does outside the per-table instance selection follows the query's
/// `orderedPreferredPools`: the colocated (partitioned) leaf stages and the intermediate stage candidates.
///
/// Servers `*_a` are in pool 0 and servers `*_b` in pool 1; `noPool` has no pool.
public class WorkerManagerPreferredPoolTest {
  private static final Map<String, Integer> POOLS =
      Map.of("s1_a", 0, "s2_a", 0, "s1_b", 1, "s2_b", 1, "noPool", -1);
  private static final Map<String, ServerInstance> ENABLED_SERVERS = enabledServers();

  @Test
  public void testColocatedPickStaysInThePreferredPool() {
    Set<String> candidates = Set.of("s1_a", "s1_b", "s2_a", "s2_b");
    Set<String> picked = new HashSet<>();
    for (long index = 0; index < 8; index++) {
      ServerInstance server = WorkerManager.pickEnabledServer(candidates, ENABLED_SERVERS, index, List.of(1));
      assertEquals(server.getPool(), 1);
      picked.add(server.getInstanceId());
    }
    // The index still spreads the partitions over the servers of the pool
    assertEquals(picked, Set.of("s1_b", "s2_b"));
  }

  @Test
  public void testColocatedPickIsTheSameForColocatedTables() {
    // Two tables with the same fully replicated servers for a partition pick the same server, so the join stays local
    Set<String> table1Candidates = new HashSet<>(List.of("s2_b", "s1_a", "s1_b", "s2_a"));
    Set<String> table2Candidates = new HashSet<>(List.of("s1_b", "s2_a", "s2_b", "s1_a"));
    for (long index = 0; index < 8; index++) {
      assertSame(WorkerManager.pickEnabledServer(table1Candidates, ENABLED_SERVERS, index, List.of(0)),
          WorkerManager.pickEnabledServer(table2Candidates, ENABLED_SERVERS, index, List.of(0)));
    }
  }

  @Test
  public void testColocatedPickFallsBackWhenThePoolHasNoEnabledCandidate() {
    // s9_b is in pool 1 but not enabled: the next preferred pool, then any candidate, is used
    Set<String> candidates = Set.of("s1_a", "s9_b");
    assertEquals(WorkerManager.pickEnabledServer(candidates, ENABLED_SERVERS, 0, List.of(1, 0)).getInstanceId(),
        "s1_a");
    assertEquals(WorkerManager.pickEnabledServer(candidates, ENABLED_SERVERS, 0, List.of(1)).getInstanceId(), "s1_a");
    assertEquals(WorkerManager.pickEnabledServer(Set.of("s1_b"), ENABLED_SERVERS, 3, List.of(0)).getInstanceId(),
        "s1_b");
  }

  @Test
  public void testColocatedPickWithoutPoolIsUnchanged() {
    Set<String> candidates = Set.of("s1_a", "s1_b", "s2_a", "s2_b");
    // Sorted candidates, starting at index % size: s1_a, s1_b, s2_a, s2_b
    List<String> expected = List.of("s1_a", "s1_b", "s2_a", "s2_b");
    for (int index = 0; index < 8; index++) {
      assertEquals(WorkerManager.pickEnabledServer(candidates, ENABLED_SERVERS, index, List.of()).getInstanceId(),
          expected.get(index % 4));
    }
  }

  @Test
  public void testIntermediateCandidatesAreNarrowedToThePreferredPool() {
    WorkerManager workerManager = newWorkerManager();
    List<QueryServerInstance> servers = queryServers("s1_a", "s1_b", "s2_a", "s2_b", "noPool");

    assertEquals(instanceIds(workerManager.filterToPreferredPool(servers, context(Map.of()))),
        List.of("s1_a", "s1_b", "s2_a", "s2_b", "noPool"));
    assertEquals(instanceIds(workerManager.filterToPreferredPool(servers, context(pools("1")))),
        List.of("s1_b", "s2_b"));
    // The first preferred pool with a server is used
    assertEquals(instanceIds(workerManager.filterToPreferredPool(servers, context(pools("7|0")))),
        List.of("s1_a", "s2_a"));
    // No server in a preferred pool: all of them are kept
    assertEquals(instanceIds(workerManager.filterToPreferredPool(servers, context(pools("7")))),
        List.of("s1_a", "s1_b", "s2_a", "s2_b", "noPool"));
    // A server unknown to the routing manager (e.g. a broker) is in no pool
    List<QueryServerInstance> brokers = queryServers("Broker_1", "Broker_2");
    assertEquals(instanceIds(workerManager.filterToPreferredPool(brokers, context(pools("0")))),
        List.of("Broker_1", "Broker_2"));
  }

  private static Map<String, String> pools(String pools) {
    return Map.of(QueryOptionKey.ORDERED_PREFERRED_POOLS, pools);
  }

  private static WorkerManager newWorkerManager() {
    RoutingManager routingManager = mock(RoutingManager.class);
    when(routingManager.getEnabledServerInstanceMap()).thenReturn(ENABLED_SERVERS);
    return new WorkerManager("Broker_localhost", "localhost", 3, routingManager);
  }

  private static DispatchablePlanContext context(Map<String, String> queryOptions) {
    PlannerContext plannerContext = mock(PlannerContext.class);
    when(plannerContext.getOptions()).thenReturn(new HashMap<>(queryOptions));
    DispatchablePlanContext context = mock(DispatchablePlanContext.class);
    when(context.getPlannerContext()).thenReturn(plannerContext);
    return context;
  }

  private static List<QueryServerInstance> queryServers(String... instanceIds) {
    List<QueryServerInstance> servers = new ArrayList<>();
    for (String instanceId : instanceIds) {
      servers.add(new QueryServerInstance(instanceId, "localhost", 1, 2));
    }
    return servers;
  }

  private static List<String> instanceIds(List<QueryServerInstance> servers) {
    List<String> instanceIds = new ArrayList<>();
    for (QueryServerInstance server : servers) {
      instanceIds.add(server.getInstanceId());
    }
    return instanceIds;
  }

  private static Map<String, ServerInstance> enabledServers() {
    Map<String, ServerInstance> servers = new HashMap<>();
    for (Map.Entry<String, Integer> entry : POOLS.entrySet()) {
      ServerInstance server = mock(ServerInstance.class);
      when(server.getInstanceId()).thenReturn(entry.getKey());
      when(server.getPool()).thenReturn(entry.getValue());
      servers.put(entry.getKey(), server);
    }
    return servers;
  }
}
