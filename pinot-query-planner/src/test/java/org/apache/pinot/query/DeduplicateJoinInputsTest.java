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
package org.apache.pinot.query;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions.AggregateOptions;
import org.apache.pinot.core.routing.MockRoutingManagerFactory;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.AggregateNode.AggType;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Tests [org.apache.pinot.calcite.rel.rules.PinotDeduplicateJoinInputsRule] on the final plan nodes, so that they
/// also cover the rules that run later and rebuild the aggregates.
public class DeduplicateJoinInputsTest extends QueryEnvironmentTestBase {
  private static final String USE_RULE = "SET usePlannerRules='DeduplicateJoinInputs'; ";
  /// `FINAL` runs above the exchange that follows `LEAF`, so the aggregate sees all the duplicates.
  private static final List<AggType> SHUFFLED = List.of(AggType.FINAL, AggType.LEAF);
  private static final List<AggType> IN_PLACE = List.of(AggType.DIRECT);

  @DataProvider
  public Object[][] deduplicatedQueries() {
    return new Object[][]{
        {"SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT a.col3, COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2 GROUP BY a.col3"},
        {"SELECT a.col3, MIN(a.col6), MAX(b.col6) FROM a JOIN b ON a.col2 = b.col2 GROUP BY a.col3"},
        {"SELECT SUM(DISTINCT a.col3), AVG(DISTINCT b.col3) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCT a.col1, b.col1 FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT a.col1 FROM a JOIN b ON a.col2 = b.col2 GROUP BY a.col1"},
        // Pinot functions that ignore duplicates
        {"SELECT a.col3, MINSTRING(a.col1), MAXSTRING(b.col1) FROM a JOIN b ON a.col2 = b.col2 GROUP BY a.col3"},
        {"SELECT DISTINCTCOUNT(a.col1), DISTINCT_COUNT_HLL(b.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTSMARTHLL(a.col1), DISTINCTCOUNTSMARTHLL(b.col1, 'threshold=10') FROM a "
            + "JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTSMARTHLLPLUS(a.col1), DISTINCTCOUNTSMARTULL(a.col1), DISTINCTCOUNTHLLPLUS(a.col1), "
            + "DISTINCTCOUNTULL(a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTRAWHLL(a.col1), DISTINCTCOUNTRAWHLLPLUS(a.col1), DISTINCTCOUNTRAWULL(a.col1), "
            + "DISTINCTCOUNTRAWCPCSKETCH(a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTCPCSKETCH(a.col1), DISTINCTCOUNTTHETASKETCH(a.col1), DISTINCTCOUNTRAWTHETASKETCH(a.col1) "
            + "FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTOFFHEAP(a.col1), DISTINCTSUM(a.col3), DISTINCTAVG(a.col3) FROM a "
            + "JOIN b ON a.col2 = b.col2"},
        {"SET autoRewriteAggregationType=true; SELECT MAX(a.col1), MIN(b.ts) FROM a JOIN b ON a.col2 = b.col2"},
        // Expressions and non-equi conditions
        {"SELECT dateTrunc('MONTH', a.ts), COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col1 = b.col1 "
            + "AND b.ts - a.ts BETWEEN -90 AND 90 GROUP BY 1"},
        {"SELECT dateTrunc('MONTH', a.ts), COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col1 = b.col1 "
            + "WHERE b.ts > a.ts AND a.col3 > 5 AND b.col3 > 7 GROUP BY 1"},
        {"SELECT COUNT(DISTINCT CONCAT(a.col1, b.col1)) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.ts > b.ts"},
        // Constant group keys, which AggregateProjectPullUpConstants removes later
        {"SELECT a.col3, COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2 WHERE a.col3 = 5 AND b.col2 = 'x' "
            + "GROUP BY a.col3"},
        {"SELECT COUNT(DISTINCT a.col1) FILTER (WHERE b.col3 > 5), MAX(a.col3) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT COUNT(DISTINCT CASE WHEN b.col3 > 5 THEN a.col1 END) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT a.col3, b.col3, COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2 "
            + "GROUP BY GROUPING SETS ((a.col3), (b.col3), ())"}
    };
  }

  @Test(dataProvider = "deduplicatedQueries")
  public void testDeduplicatesBothInputs(String sql) {
    for (String prefix : List.of("", "SET enableNullHandling=true; ", "SET errorOnNumGroupsLimit=false; ")) {
      assertInputs(prefix + USE_RULE + sql, SHUFFLED, SHUFFLED);
    }
  }

  @Test(dataProvider = "deduplicatedQueries")
  public void testDisabledByDefault(String sql) {
    assertNotDeduplicated(sql);
  }

  @DataProvider
  public Object[][] unsupportedQueries() {
    return new Object[][]{
        // Calls that depend on the duplicates
        {"SELECT COUNT(*) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT SUM(a.col3) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT COUNT(DISTINCT a.col1), COUNT(b.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT SEGMENTPARTITIONEDDISTINCTCOUNT(a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT DISTINCTCOUNTTHETASKETCH(a.col1, 'nominalEntries=4096', 'col3 = 1', 'col3 = 2', "
            + "'SET_UNION($1, $2)') FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT SUMPRECISION(a.col3) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT MAXSTRING(a.col1), MODE(a.col3) FROM a JOIN b ON a.col2 = b.col2"},
        // Join types
        {"SELECT COUNT(DISTINCT a.col1) FROM a LEFT JOIN b ON a.col2 = b.col2 AND a.ts > b.ts"},
        {"SELECT COUNT(DISTINCT b.col1) FROM a RIGHT JOIN b ON a.col2 = b.col2 AND a.ts > b.ts"},
        {"SELECT COUNT(DISTINCT a.col1), MAX(b.col3) FROM a FULL JOIN b ON a.col2 = b.col2"},
        {"SELECT COUNT(DISTINCT a.col1) FROM a WHERE a.col2 IN (SELECT col2 FROM b)"},
        {"SELECT COUNT(DISTINCT a.col1), MAX(b.col3) FROM a ASOF JOIN b MATCH_CONDITION(a.ts > b.ts) "
            + "ON a.col2 = b.col2"},
        {"SELECT /*+ joinOptions(join_strategy='lookup') */ COUNT(DISTINCT a.col1), MAX(b.col3) "
            + "FROM a JOIN b ON a.col2 = b.col2"},
        // Non-deterministic expressions. They read both inputs, or the planner evaluates them below the join, where
        // they give one value per input row with and without the rule.
        {"SELECT MAX(a.col3 + b.col3 + rand()) FROM a JOIN b ON a.col2 = b.col2"},
        {"SELECT MAX(a.col3) FROM a JOIN b ON a.col2 = b.col2 AND a.col3 + b.col3 > rand()"},
        // No aggregate
        {"SELECT a.col1 FROM a JOIN b ON a.col2 = b.col2"},
        // Options that can cut the DISTINCT of the leaf stage short
        {"SET maxRowsInDistinct=10; SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SET maxRowsWithoutChangeInDistinct=10; SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        {"SET maxExecutionTimeMsInDistinct=10; SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2"},
        // The physical optimizer is not supported
        {"SET usePhysicalOptimizer=true; SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2"}
    };
  }

  @Test(dataProvider = "unsupportedQueries")
  public void testDeclines(String sql) {
    assertNotDeduplicated(USE_RULE + sql);
  }

  @Test
  public void testDeclinesReplicatedInput() {
    assertNotDeduplicated(USE_RULE + "SELECT /*+ joinOptions(left_distribution_type='local', "
        + "right_distribution_type='local') */ COUNT(DISTINCT a.col1), MAX(b.col3) FROM a "
        + "JOIN b /*+ tableOptions(is_replicated='true') */ ON a.col2 = b.col2");
  }

  @Test
  public void testSkipsInputWithMultiValueColumn() {
    assertInputs(USE_RULE + "SELECT COUNT(DISTINCT a.col1), MAX(arrayIndexOfString(e.mcol1, a.col1)) "
        + "FROM a JOIN e ON a.col2 = e.col2", SHUFFLED, List.of());
  }

  @Test
  public void testSkipsInputWithoutUsedColumns() {
    assertInputs(USE_RULE + "SELECT COUNT(DISTINCT a.col1) FROM a CROSS JOIN b", SHUFFLED, List.of());
  }

  @Test
  public void testSkipsInputThatIsAlreadyUnique() {
    List<List<AggregateNode>> inputs = joinInputs(USE_RULE + "SELECT COUNT(DISTINCT a.col1), MAX(t.m) FROM a "
        + "JOIN (SELECT col2, MAX(col3) AS m FROM b GROUP BY col2) t ON a.col2 = t.col2");
    assertEquals(types(inputs.get(0)), SHUFFLED);
    assertEquals(types(inputs.get(1)), List.of());
  }

  @Test
  public void testJoinHintsKeepThePlacement() {
    for (String joinOptions : List.of("is_colocated_by_join_keys='true'",
        "left_distribution_type='random', right_distribution_type='broadcast'",
        "left_distribution_type='hash', right_distribution_type='hash'")) {
      String sql = "SELECT /*+ joinOptions(" + joinOptions + ") */ a.col3, COUNT(DISTINCT a.col1) FROM a JOIN b "
          + "ON a.col2 = b.col2 GROUP BY a.col3";
      assertInputs(USE_RULE + sql, IN_PLACE, IN_PLACE);
      assertEquals(joinNodes(USE_RULE + sql).get(0).getNodeHint(), joinNodes(sql).get(0).getNodeHint());
      // Same number of stages: there is no additional shuffle
      assertEquals(numStages(USE_RULE + sql), numStages(sql));
    }
    assertInputs(USE_RULE + "SELECT /*+ joinOptions(is_colocated_by_join_keys='false') */ COUNT(DISTINCT a.col1) "
        + "FROM a JOIN b ON a.col2 = b.col2", SHUFFLED, SHUFFLED);
  }

  @Test
  public void testPartitionedTableKeepsThePlacement() {
    String partitioned = "a /*+ tableOptions(partition_function='hashcode', partition_key='col2', "
        + "partition_size='4') */";
    assertInputs(USE_RULE + "SELECT COUNT(DISTINCT a.col1) FROM " + partitioned + " JOIN b ON a.col2 = b.col2",
        IN_PLACE, SHUFFLED);
    // The partition key is not a group key
    assertInputs(USE_RULE + "SELECT COUNT(DISTINCT a.col1) FROM " + partitioned + " JOIN b ON a.col3 = b.col3",
        SHUFFLED, SHUFFLED);
  }

  /// The join output has all the columns of both inputs as group keys, so Calcite takes it as unique once the inputs
  /// are grouped. AggregateRemove must keep the aggregate of the user when the inputs still have duplicates.
  @Test
  public void testKeepsUserAggregateOverPartialDeduplication() {
    String sql = "SELECT /*+ joinOptions(left_distribution_type='random', right_distribution_type='broadcast') */ "
        + "DISTINCT a.col1, a.col2, b.col1, b.col2 FROM a JOIN b ON a.col2 = b.col2";
    assertEquals(userAggregates(USE_RULE + sql).size(), userAggregates(sql).size());
    assertFalse(userAggregates(sql).isEmpty());
  }

  @Test
  public void testMultipleJoins() {
    List<JoinNode> joins = joinNodes(USE_RULE + "SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2 "
        + "JOIN c ON b.col3 = c.col3");
    assertEquals(joins.size(), 2);
    for (JoinNode join : joins) {
      for (PlanNode input : join.getInputs()) {
        assertEquals(types(deduplicationsUpToJoin(input)), SHUFFLED);
      }
    }
  }

  @Test
  public void testUserAggregateKeepsItsHints() {
    List<AggregateNode> aggregates = userAggregates(USE_RULE + "SELECT /*+ aggOptions(num_groups_limit='7') */ "
        + "a.col3, COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2 GROUP BY a.col3");
    assertFalse(aggregates.isEmpty());
    for (AggregateNode aggregate : aggregates) {
      assertEquals(aggregate.getNodeHint().getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS),
          Map.of(AggregateOptions.NUM_GROUPS_LIMIT, "7"));
    }
  }

  @Test
  public void testAppliesWithApproximateFunctions() {
    MockRoutingManagerFactory factory = new MockRoutingManagerFactory(1, 2);
    for (Map.Entry<String, Schema> entry : TABLE_SCHEMAS.entrySet()) {
      factory.registerTable(entry.getValue(), entry.getKey());
    }
    SERVER1_SEGMENTS.forEach((table, segments) -> segments.forEach(s -> factory.registerSegment(1, table, s)));
    SERVER2_SEGMENTS.forEach((table, segments) -> segments.forEach(s -> factory.registerSegment(2, table, s)));
    QueryEnvironment environment = new QueryEnvironment(QueryEnvironment.configBuilder()
        .requestId(-1L)
        .database(CommonConstants.DEFAULT_DATABASE)
        .tableCache(factory.buildTableCache())
        .workerManager(new WorkerManager("Broker_localhost", "localhost", 3, factory.buildRoutingManager(null)))
        .useApproximateFunction(true)
        .build());
    String sql = "SELECT COUNT(DISTINCT a.col1) FROM a JOIN b ON a.col2 = b.col2";
    List<PlanNode> nodes = planNodes(environment, USE_RULE + sql);
    assertEquals(nodes.stream().filter(DeduplicateJoinInputsTest::isDeduplication).count(), 4);
    try (QueryEnvironment.CompiledQuery query = environment.compile(USE_RULE + "EXPLAIN PLAN FOR " + sql)) {
      assertTrue(query.explain(1, null).getExplainPlan().toLowerCase().contains("distinctcountsmarthll"));
    }
  }

  private void assertNotDeduplicated(String sql) {
    assertTrue(planNodes(_queryEnvironment, sql).stream().noneMatch(DeduplicateJoinInputsTest::isDeduplication), sql);
  }

  private void assertInputs(String sql, List<AggType> left, List<AggType> right) {
    List<List<AggregateNode>> inputs = joinInputs(sql);
    assertEquals(types(inputs.get(0)), left, sql);
    assertEquals(types(inputs.get(1)), right, sql);
  }

  /// Returns the deduplication aggregates below each input of the only join of the query.
  private List<List<AggregateNode>> joinInputs(String sql) {
    List<JoinNode> joins = joinNodes(sql);
    assertEquals(joins.size(), 1, sql);
    List<PlanNode> inputs = joins.get(0).getInputs();
    return List.of(deduplicationsUpToJoin(inputs.get(0)), deduplicationsUpToJoin(inputs.get(1)));
  }

  private List<JoinNode> joinNodes(String sql) {
    List<JoinNode> joins = new ArrayList<>();
    for (PlanNode node : planNodes(_queryEnvironment, sql)) {
      if (node instanceof JoinNode) {
        joins.add((JoinNode) node);
      }
    }
    return joins;
  }

  private List<AggregateNode> userAggregates(String sql) {
    List<AggregateNode> aggregates = new ArrayList<>();
    for (PlanNode node : planNodes(_queryEnvironment, sql)) {
      if (node instanceof AggregateNode && !isDeduplication(node)) {
        aggregates.add((AggregateNode) node);
      }
    }
    return aggregates;
  }

  private int numStages(String sql) {
    return stages(_queryEnvironment, sql).size();
  }

  private static List<AggType> types(List<AggregateNode> aggregates) {
    List<AggType> types = new ArrayList<>();
    for (AggregateNode aggregate : aggregates) {
      types.add(aggregate.getAggType());
    }
    return types;
  }

  private static boolean isDeduplication(PlanNode node) {
    Map<String, String> options =
        node.getNodeHint().getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
    return node instanceof AggregateNode && options != null
        && "true".equals(options.get(AggregateOptions.ERROR_ON_NUM_GROUPS_LIMIT));
  }

  private static List<AggregateNode> deduplicationsUpToJoin(PlanNode node) {
    List<AggregateNode> aggregates = new ArrayList<>();
    while (!(node instanceof JoinNode)) {
      if (isDeduplication(node)) {
        aggregates.add((AggregateNode) node);
      }
      List<PlanNode> inputs = children(node);
      if (inputs.isEmpty()) {
        break;
      }
      node = inputs.get(0);
    }
    return aggregates;
  }

  private static List<PlanNode> planNodes(QueryEnvironment environment, String sql) {
    List<PlanNode> nodes = new ArrayList<>();
    for (DispatchablePlanFragment stage : stages(environment, sql)) {
      collect(stage.getPlanFragment().getFragmentRoot(), nodes);
    }
    return nodes;
  }

  private static List<DispatchablePlanFragment> stages(QueryEnvironment environment, String sql) {
    try (QueryEnvironment.CompiledQuery query = environment.compile(sql)) {
      return List.copyOf(query.planQuery(0).getQueryPlan().getQueryStageMap().values());
    }
  }

  private static void collect(PlanNode node, List<PlanNode> nodes) {
    nodes.add(node);
    for (PlanNode input : node.getInputs()) {
      collect(input, nodes);
    }
  }

  /// Returns the inputs of the node, across the stage boundary.
  private static List<PlanNode> children(PlanNode node) {
    return node instanceof MailboxReceiveNode ? List.of(((MailboxReceiveNode) node).getSender()) : node.getInputs();
  }
}
