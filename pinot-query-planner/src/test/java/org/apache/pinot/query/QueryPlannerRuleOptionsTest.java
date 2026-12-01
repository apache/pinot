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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.sql.SqlNode;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.calcite.rel.rules.PinotAggregateTypeArgumentRewriteRule;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.PlannerRuleNames;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.PinotSqlType;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.testng.annotations.Test;

import static org.testng.Assert.*;


public class QueryPlannerRuleOptionsTest extends QueryEnvironmentTestBase {

  @Test
  public void testServerReturnFinalResultWithUnpartitionedGroups() {
    // Table a is partitioned by col2. The same col1 group can appear on both workers.
    String explain = "EXPLAIN PLAN FOR SELECT col1, COUNT(DISTINCT col2) FROM a GROUP BY col1";
    String options = "SET usePhysicalOptimizer=true; ";
    long requestId = RANDOM_REQUEST_ID_GEN.nextLong();
    assertEquals(_queryEnvironment.explainQuery(options + "SET serverReturnFinalResult=true; " + explain, requestId),
        _queryEnvironment.explainQuery(options + explain, requestId));
  }

  @Test
  public void testServerReturnFinalResultWithPartitionedGroups() {
    String table = "events_OFFLINE";
    Schema schema = getSchemaBuilder("events").build();
    List<String> first = List.of("p0_1", "p0_2");
    List<String> second = List.of("p1_1");
    QueryEnvironment environment = getQueryEnvironment(3, 1, 2, Map.of(table, schema), Map.of(table, first),
        Map.of(table, second), Map.of(table, Pair.of("col6", List.of(first, second))));
    String option = "SET serverReturnFinalResult=true; ";
    String query = "SELECT col6, col3, COUNT(DISTINCT col1) FROM events WHERE col3 > 0 GROUP BY col6, col3";
    String explain = "EXPLAIN PLAN FOR ";
    String directPlan = environment.explainQuery(option + "SET enableNullHandling=false; " + explain + query, 0);
    assertTrue(directPlan.contains("aggType=[DIRECT]"), directPlan);
    assertFalse(directPlan.contains("aggType=[FINAL]"), directPlan);
    DispatchablePlanFragment leaf = environment.planQuery(option + query).getQueryStagesWithoutRoot().first();
    assertEquals(leaf.getWorkerIdToSegmentsMap().get(0).get("OFFLINE").getSegments().stream().sorted().toList(), first);
    assertEquals(leaf.getWorkerIdToSegmentsMap().get(1).get("OFFLINE").getSegments(), second);

    String ordered = option + "SET enableNullHandling=false; " + explain
        + "SELECT col6, COUNT(*) AS n FROM events GROUP BY col6 HAVING COUNT(*) > 1 ORDER BY n DESC LIMIT 5";
    assertTrue(environment.explainQuery(ordered, 0).contains("aggType=[DIRECT]"));

    // The join can depend on the partition layout produced by the original FINAL stages on its inputs.
    String join = "SET enableNullHandling=false; SET inferPartitionHint=true; " + explain
        + "WITH x AS (SELECT col6, COUNT(*) AS n FROM events GROUP BY col6) "
        + "SELECT x.n, y.n FROM x JOIN (SELECT col6, MAX(col3) AS n FROM events GROUP BY col6) y ON x.col6=y.col6";
    String joinPlan = environment.explainQuery(option + join, 0);
    assertTrue(joinPlan.contains("aggType=[FINAL]"), joinPlan);
    assertFalse(joinPlan.contains("aggType=[DIRECT]"), joinPlan);
    assertEquals(joinPlan, environment.explainQuery(join, 0));

    QueryEnvironment split = getQueryEnvironment(3, 1, 2, Map.of(table, schema), Map.of(table, List.of("p0_1")),
        Map.of(table, List.of("p0_2", "p1_1")), Map.of(table, Pair.of("col6", List.of(first, second))));
    assertTrue(split.explainQuery(option + explain + query, 0).contains("aggType=[FINAL]"));

    for (String fallback : List.of(explain + query, option + "SET multiStageLeafLimit=5; " + explain + query,
        explain + query.replace("events", "events /*+ tableOptions(_use_group_by_route='true') */"),
        option + explain + "SELECT col1, COUNT(DISTINCT col6) FROM events GROUP BY col1",
        option + explain + "SELECT ABS(col6), COUNT(*) FROM events GROUP BY ABS(col6)",
        option + explain + query.replace("SELECT ",
            "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='false') */ "))) {
      String plan = environment.explainQuery(fallback, 0);
      assertTrue(plan.contains("aggType=[FINAL]"), plan);
    }
    // With null handling enabled, historical segments can restore the same SQL NULL from different sentinels.
    // Table-level null handling ignores notNull, and even column-based notNull can postdate the segments.
    schema.getFieldSpecFor("col6").setNotNull(true);
    String nullablePlan = option + "SET enableNullHandling=true; " + explain + query;
    assertTrue(environment.explainQuery(nullablePlan, 0).contains("aggType=[FINAL]"));
    schema.setEnableColumnBasedNullHandling(true);
    assertTrue(environment.explainQuery(nullablePlan, 0).contains("aggType=[FINAL]"));
  }

  private String explainQueryWithRuleDisabled(String query, String ruleToSkip) {
    SqlNodeAndOptions parsed = CalciteSqlParser.compileToSqlNodeAndOptions(query);
    SqlNode sqlNode = parsed.getSqlNode();
    Map<String, String> options = new HashMap<>(parsed.getOptions());
    // disable rule
    options.put(CommonConstants.Broker.Request.QueryOptionKey.SKIP_PLANNER_RULES, ruleToSkip);
    SqlNodeAndOptions sqlNodeAndOptions =
        new SqlNodeAndOptions(
            sqlNode,
            PinotSqlType.DQL,
            QueryOptionsUtils.resolveCaseInsensitiveOptions(options));
    return _queryEnvironment
        .compile(query, sqlNodeAndOptions)
        .explain(RANDOM_REQUEST_ID_GEN.nextLong(), null)
        .getExplainPlan();
  }

  private String explainQueryWithRuleEnabled(String query, String ruleToEnable) {
    return explainQueryWithRules(query, ruleToEnable, null);
  }

  private String explainQueryWithRules(String query, String rulesToEnable, String rulesToDisable) {
    SqlNode sqlNode = CalciteSqlParser.compileToSqlNodeAndOptions(query).getSqlNode();
    Map<String, String> options = new HashMap<>();
    if (rulesToEnable != null) {
      options.put(CommonConstants.Broker.Request.QueryOptionKey.USE_PLANNER_RULES, rulesToEnable);
    }
    if (rulesToDisable != null) {
      options.put(CommonConstants.Broker.Request.QueryOptionKey.SKIP_PLANNER_RULES, rulesToDisable);
    }
    SqlNodeAndOptions sqlNodeAndOptions =
        new SqlNodeAndOptions(
            sqlNode,
            PinotSqlType.DQL,
            QueryOptionsUtils.resolveCaseInsensitiveOptions(options));
    return _queryEnvironment
        .compile(query, sqlNodeAndOptions)
        .explain(RANDOM_REQUEST_ID_GEN.nextLong(), null)
        .getExplainPlan();
  }

  @Test
  public void testDisableCaseToFilter() {
    // Tests that when skipAggregateCaseToFilterRule=true,
    // CASE WHEN should not be optimized
    String query = "EXPLAIN PLAN FOR SELECT SUM(CASE WHEN col1 = 'a' THEN 1 ELSE 0 END) FROM a";
    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.AGGREGATE_CASE_TO_FILTER);

    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(EXPR$0=[CASE(=($1, 0), null:BIGINT, $0)])\n"
            + "  PinotLogicalAggregate(group=[{}], agg#0=[$SUM0($0)], agg#1=[COUNT($1)], aggType=[FINAL])\n"
            + "    PinotLogicalExchange(distribution=[hash])\n"
            + "      PinotLogicalAggregate(group=[{}], agg#0=[$SUM0($0)], agg#1=[COUNT()], aggType=[LEAF])\n"
            + "        LogicalProject($f0=[CASE(=($0, _UTF-8'a'), 1, 0)])\n"
            + "          PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  @Test
  public void testTypeArgumentRewriteIgnoresSkipPlannerRules() {
    // The servers require the data type argument, so naming the rule in skipPlannerRules does not turn it off.
    String query = "EXPLAIN PLAN FOR SELECT FIRST_WITH_TIME(col1, ts), ANY_VALUE(col3) FROM a";
    String explain =
        explainQueryWithRuleDisabled(query, PinotAggregateTypeArgumentRewriteRule.WITHOUT_ANY_VALUE.toString());
    assertEquals(explain, _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong()));
    assertTrue(explain.contains("FIRSTWITHTIME($0, $1, _UTF-8'STRING')"), explain);
    assertTrue(explain.contains("ANYVALUE($2)"), explain);

    // With inferAnyValueType, the program runs the rule that also rewrites ANY_VALUE
    query = "SET inferAnyValueType=true; " + query;
    explain = explainQueryWithRuleDisabled(query, PinotAggregateTypeArgumentRewriteRule.INSTANCE.toString());
    assertEquals(explain, _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong()));
    assertTrue(explain.contains("FIRSTWITHTIME($0, $1, _UTF-8'STRING')"), explain);
    assertTrue(explain.contains("ANYVALUE($2, _UTF-8'INT')"), explain);
  }

  @Test
  public void testDisableReduceFunctions() {
    // Tests that when skipPinotAggregateReduceFunctionsRule=true,
    // SUM should not be reduced
    String query = "EXPLAIN PLAN FOR SELECT SUM(CASE WHEN col1 = 'a' THEN 3 ELSE 0 END) FROM a";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.AGGREGATE_REDUCE_FUNCTIONS);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
          + "PinotLogicalAggregate(group=[{}], agg#0=[SUM($0)], aggType=[FINAL])\n"
          + "  PinotLogicalExchange(distribution=[hash])\n"
          + "    PinotLogicalAggregate(group=[{}], agg#0=[SUM($0)], aggType=[LEAF])\n"
          + "      LogicalProject($f0=[CASE(=($0, _UTF-8'a'), 3, 0)])\n"
          + "        PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  @Test
  public void testEmptyCorrelateLeftPrunedByJoinLeftAfterDecorrelation() {
    // EXISTS subquery with an always-false outer predicate (AND 1=0). Before Calcite 1.41, disabling
    // PRUNE_EMPTY_CORRELATE_LEFT left the empty-left LogicalCorrelate un-pruned. As of the 1.41+ decorrelation rework
    // the correlate is rewritten to a join before that rule could apply, so PRUNE_EMPTY_JOIN_LEFT (still enabled)
    // prunes the empty left input and the plan collapses to an empty LogicalValues regardless of whether
    // PRUNE_EMPTY_CORRELATE_LEFT is enabled. The rule is disabled here only to document that it no longer affects this
    // shape; PRUNE_EMPTY_CORRELATE_LEFT remains registered (PinotQueryRuleSets) and the dedicated
    // testDisablePruneEmptyJoinLeft below covers the rule that now performs the pruning.
    String query = "EXPLAIN PLAN FOR SELECT *\n"
        + "FROM a WHERE EXISTS (\n"
        + "  SELECT * FROM b WHERE a.col1 = b.col1\n"
        + ") AND 1=0;\n";

    String explain = explainQueryWithRuleDisabled(query,
        PlannerRuleNames.PRUNE_EMPTY_CORRELATE_LEFT);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalValues(tuples=[[]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePruneEmptyJoinLeft() {
    // without PruneEmptyRules.PRUNE_EMPTY_JOIN_LEFT,
    // some unnested queries that produces join with dummy
    // does not get simplified further to remove the join
    String query = "EXPLAIN PLAN FOR SELECT *\n"
        + "FROM (\n"
        + "  SELECT * FROM a WHERE 1 = 0\n"
        + ") t1\n"
        + "WHERE EXISTS (\n"
        + "  SELECT 1\n"
        + "  FROM a\n"
        + "  WHERE a.col1 = t1.col1\n"
        + ");\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.PRUNE_EMPTY_JOIN_LEFT);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalJoin(condition=[=($0, $9)], joinType=[semi])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    LogicalValues(tuples=[[]])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    LogicalProject(col1=[$0])\n"
            + "      PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePruneEmptyUnion() {
    // Test the knob of PruneEmptyRules.UNION_INSTANCE
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT col1 FROM a\n"
        + "WHERE 1 = 0\n"
        + "UNION\n"
        + "SELECT col1 FROM b;\n";

    // Skip AggregateUnionTranspose too so the focus stays on PruneEmptyUnion; otherwise the surviving non-empty
    // branch ends up with a partial aggregate, which is correct but unrelated to what this test is asserting.
    String explain = explainQueryWithRuleDisabled(query,
        PlannerRuleNames.PRUNE_EMPTY_UNION + "," + PlannerRuleNames.AGGREGATE_UNION_TRANSPOSE);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
          + "PinotLogicalAggregate(group=[{0}], aggType=[FINAL])\n"
          + "  PinotLogicalExchange(distribution=[hash[0]])\n"
          + "    PinotLogicalAggregate(group=[{0}], aggType=[LEAF])\n"
          + "      LogicalUnion(all=[true])\n"
          + "        PinotLogicalExchange(distribution=[single])\n"
          + "          LogicalValues(tuples=[[]])\n"
          + "        PinotLogicalExchange(distribution=[single])\n"
          + "          LogicalProject(col1=[$0])\n"
          + "            PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePinotEvaluateProjectLiteralRule() {
    // Test the knob of turning off PinotEvaluateLiteralRule.Project
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT col1, ABS(-1) FROM b;\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.EVALUATE_LITERAL_PROJECT);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(col1=[$0], EXPR$1=[ABS(-1)])\n"
            + "  PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePinotEvaluateFilterLiteralRule() {
    // Test the knob of turning off PinotEvaluateLiteralRule.Filter
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT col1 FROM b WHERE col1=ABS(-1);\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.EVALUATE_LITERAL_FILTER);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(col1=[$0])\n"
            + "  LogicalFilter(condition=[=(CAST($0):INTEGER NOT NULL, ABS(-1))])\n"
            + "    PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testFunctionVolatilityDoesNotChangeLiteralEvaluationInMultiStagePlanner() {
    String query = "EXPLAIN PLAN FOR SELECT now(), ago('PT1H'), rand(), rand(123) FROM b";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("RAND()"), "Expected RAND() to remain in logical plan");
    assertFalse(explain.contains("NOW()"), "Expected NOW() to be evaluated into a literal");
    assertFalse(explain.contains("AGO("), "Expected AGO('PT1H') to be evaluated into a literal");
    assertFalse(explain.contains("RAND(123)"), "Expected RAND(123) to be evaluated into a literal");
  }

  @Test
  public void testDisablePinotProjectJoinTransposeRule() {
    // Test the knob of turning off PinotProjectJoinTransposeRule
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT CASE WHEN a.col1=1 THEN 1 ELSE 0 END, b.col2 FROM a JOIN b ON a.col1=b.col1;\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.PROJECT_JOIN_TRANSPOSE);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(EXPR$0=[CASE(=(CAST($0):INTEGER NOT NULL, 1), 1, 0)], col2=[$2])\n"
            + "  LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
            + "    PinotLogicalExchange(distribution=[hash[0]])\n"
            + "      LogicalProject(col1=[$0])\n"
            + "        PinotLogicalTableScan(table=[[default, a]])\n"
            + "    PinotLogicalExchange(distribution=[hash[0]])\n"
            + "      LogicalProject(col1=[$0], col2=[$1])\n"
            + "        PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePinotJoinPushTransitivePredicateRule() {
    // test disable PinotJoinPushTransitivePredicatesRule
    //
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT * FROM a\n"
        + "JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "WHERE a.col1 = 1;\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.JOIN_PUSH_TRANSITIVE_PREDICATES);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
        + "LogicalJoin(condition=[=($0, $9)], joinType=[inner])\n"
        + "  PinotLogicalExchange(distribution=[hash[0]])\n"
        + "    LogicalFilter(condition=[=(CAST($0):INTEGER NOT NULL, 1)])\n"
        + "      PinotLogicalTableScan(table=[[default, a]])\n"
        + "  PinotLogicalExchange(distribution=[hash[0]])\n"
        + "    PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testDisablePinotFilterIntoJoinRule() {
    // test disable PinotJoinPushTransitivePredicatesRule
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT * FROM a, b\n"
        + "WHERE a.col1 = b.col1\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.FILTER_INTO_JOIN);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalFilter(condition=[=($0, $9)])\n"
            + "  LogicalJoin(condition=[true], joinType=[inner])\n"
            + "    PinotLogicalExchange(distribution=[random])\n"
            + "      PinotLogicalTableScan(table=[[default, a]])\n"
            + "    PinotLogicalExchange(distribution=[broadcast])\n"
            + "      PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testDisableTwoRulesSeparatedByComma() {
    // test disable PinotJoinPushTransitivePredicatesRule
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT * FROM a, b\n"
        + "WHERE a.col1 = b.col1\n";

    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.FILTER_INTO_JOIN.concat(",")
        .concat(PlannerRuleNames.PROJECT_REMOVE));
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(col1=[$0], col2=[$1], col3=[$2], col4=[$3], col5=[$4], col6=[$5], col7=[$6],"
            + " ts=[$7], ts_timestamp=[$8], col10=[$9], col20=[$10], col30=[$11], col40=[$12], col50=[$13],"
            + " col60=[$14], col70=[$15], ts0=[$16], ts_timestamp0=[$17])\n"
            + "  LogicalFilter(condition=[=($0, $9)])\n"
            + "    LogicalJoin(condition=[true], joinType=[inner])\n"
            + "      PinotLogicalExchange(distribution=[random])\n"
            + "        PinotLogicalTableScan(table=[[default, a]])\n"
            + "      PinotLogicalExchange(distribution=[broadcast])\n"
            + "        PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testEnableTwoRulesSeparatedByCommaAndSpace() {
    // The space after the comma must not stop the second rule from matching
    String query = "EXPLAIN PLAN FOR SELECT col1 FROM a ORDER BY col1";
    String explain = explainQueryWithRuleEnabled(query,
        PlannerRuleNames.SORT_JOIN_TRANSPOSE + ", " + PlannerRuleNames.SORT_PROJECT_TRANSPOSE);
    int sortIdx = explain.indexOf("LogicalSort");
    int projectIdx = explain.indexOf("LogicalProject");
    assertTrue(projectIdx >= 0 && sortIdx > projectIdx,
        "With SortProjectTranspose enabled, Project must be above Sort. Plan:\n" + explain);
  }

  @Test
  public void testAggregateJoinTransposeExtendedDisabledByDefault() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT SUM(b.col2)\n"
        + "FROM a INNER JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "GROUP BY a.col1, b.col1\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(EXPR$0=[$2])\n"
            + "  PinotLogicalAggregate(group=[{0, 1}], agg#0=[$SUM0($2)], aggType=[FINAL])\n"
            + "    PinotLogicalExchange(distribution=[hash[0, 1]])\n"
            + "      PinotLogicalAggregate(group=[{0, 1}], agg#0=[$SUM0($2)], aggType=[LEAF])\n"
            + "        LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
            + "          PinotLogicalExchange(distribution=[hash[0]])\n"
            + "            LogicalProject(col1=[$0])\n"
            + "              PinotLogicalTableScan(table=[[default, a]])\n"
            + "          PinotLogicalExchange(distribution=[hash[0]])\n"
            + "            LogicalProject(col1=[$0], $f2=[CAST($1):DECIMAL(2000, 1000) NOT NULL])\n"
            + "              PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testEnableAggregateJoinTransposeExtended() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT SUM(b.col2)\n"
        + "FROM a INNER JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "GROUP BY a.col1, b.col1\n";

    String explain = explainQueryWithRuleEnabled(query, PlannerRuleNames.AGGREGATE_JOIN_TRANSPOSE_EXTENDED);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(EXPR$0=[CAST(*($1, $3)):DECIMAL(2000, 1000) NOT NULL])\n"
            + "  LogicalJoin(condition=[=($0, $2)], joinType=[inner])\n"
            + "    PinotLogicalExchange(distribution=[hash[0]])\n"
            + "      PinotLogicalAggregate(group=[{0}], agg#0=[COUNT($1)], aggType=[FINAL])\n"
            + "        PinotLogicalExchange(distribution=[hash[0]])\n"
            + "          PinotLogicalAggregate(group=[{0}], agg#0=[COUNT()], aggType=[LEAF])\n"
            + "            PinotLogicalTableScan(table=[[default, a]])\n"
            + "    PinotLogicalExchange(distribution=[hash[0]])\n"
            + "      PinotLogicalAggregate(group=[{0}], agg#0=[$SUM0($1)], aggType=[FINAL])\n"
            + "        PinotLogicalExchange(distribution=[hash[0]])\n"
            + "          PinotLogicalAggregate(group=[{0}], agg#0=[$SUM0($1)], aggType=[LEAF])\n"
            + "            LogicalProject(col1=[$0], $f2=[CAST($1):DECIMAL(2000, 1000) NOT NULL])\n"
            + "              PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testSortJoinTransposeDisabledByDefault() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT a.col1, b.col1\n"
        + "FROM a LEFT JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "ORDER BY a.col1\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "  PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "    LogicalJoin(condition=[=($0, $1)], joinType=[left])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, a]])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testEnableSortJoinTranspose() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT a.col1, b.col1\n"
        + "FROM a LEFT JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "ORDER BY a.col1\n";

    String explain = explainQueryWithRuleEnabled(query, PlannerRuleNames.SORT_JOIN_TRANSPOSE);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "  PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "    LogicalJoin(condition=[=($0, $1)], joinType=[left])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "          PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "            LogicalProject(col1=[$0])\n"
            + "              PinotLogicalTableScan(table=[[default, a]])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testSortJoinCopyDisabledByDefault() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT a.col1, b.col1\n"
        + "FROM a INNER JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "ORDER BY a.col1\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "  PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "    LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, a]])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testEnableSortJoinCopy() {
    // test aggregate function pushdown is disabled by default
    String query = "EXPLAIN PLAN FOR \n"
        + "SELECT a.col1, b.col1\n"
        + "FROM a INNER JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "ORDER BY a.col1\n";

    String explain = explainQueryWithRuleEnabled(query, PlannerRuleNames.SORT_JOIN_COPY);
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "  PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "    LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalSort(sort0=[$0], dir0=[ASC])\n"
            + "          PinotLogicalSortExchange(distribution=[hash], collation=[[0]], "
            + "isSortOnSender=[false], isSortOnReceiver=[false])\n"
            + "            LogicalProject(col1=[$0])\n"
            + "              PinotLogicalTableScan(table=[[default, a]])\n"
            + "      PinotLogicalExchange(distribution=[hash[0]])\n"
            + "        LogicalProject(col1=[$0])\n"
            + "          PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  // ---------------------------------------------------------------------------
  // Tests for Calcite optimization rules added to the planner in this change. The 5 default-on
  // rules each have a paired enabled-by-default / disabled assertion to keep the contract
  // explicit; the SortProjectTranspose opt-in rule has the same pair so a future flip to
  // default-on is caught. ResourceBasedQueryPlansTest covers the broader plan-shape surface.
  // ---------------------------------------------------------------------------

  @Test
  public void testAggregateProjectPullUpConstantsEnabledByDefault() {
    // Default-on. `WHERE col1='US' GROUP BY col1, col2` drops col1 from the group key and
    // re-introduces it as a projected literal — shuffle key shrinks from (col1, col2) to (col2).
    String query = "EXPLAIN PLAN FOR SELECT col1, col2, COUNT(*) FROM a WHERE col1 = 'US' GROUP BY col1, col2";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(explain.contains("group=[{0, 1}]"),
        "AggregateProjectPullUpConstants should remove col1 from group keys. Plan:\n" + explain);
    assertTrue(explain.contains("col1=[_UTF-8'US'"),
        "AggregateProjectPullUpConstants should re-project col1 as the literal 'US'. Plan:\n" + explain);
  }

  @Test
  public void testDisableAggregateProjectPullUpConstants() {
    // Disabling the rule must leave the full (col1, col2) group key intact.
    String query = "EXPLAIN PLAN FOR SELECT col1, col2, COUNT(*) FROM a WHERE col1 = 'US' GROUP BY col1, col2";
    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.AGGREGATE_PROJECT_PULL_UP_CONSTANTS);
    assertTrue(explain.contains("group=[{0, 1}]"),
        "Without AggregateProjectPullUpConstants, both columns must remain in GROUP BY. Plan:\n" + explain);
  }

  @Test
  public void testLimitMergeEnabledByDefault() {
    // Default-on. An outer LIMIT 5 over an inner LIMIT 10 collapses to the tighter outer LIMIT.
    String query = "EXPLAIN PLAN FOR SELECT col1 FROM (SELECT col1 FROM a LIMIT 10) LIMIT 5";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(explain.contains("fetch=[10]"),
        "LimitMerge should drop the wider inner LIMIT=10. Plan:\n" + explain);
    assertTrue(explain.contains("fetch=[5]"),
        "LimitMerge should keep the tighter outer LIMIT=5. Plan:\n" + explain);
  }

  @Test
  public void testDisableLimitMerge() {
    // Disabling the rule must keep both LIMIT nodes (the inner fetch=10 survives).
    String query = "EXPLAIN PLAN FOR SELECT col1 FROM (SELECT col1 FROM a LIMIT 10) LIMIT 5";
    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.LIMIT_MERGE);
    assertTrue(explain.contains("fetch=[10]"),
        "Without LimitMerge, the inner fetch=[10] must remain. Plan:\n" + explain);
  }

  @Test
  public void testUnionMergeEnabledByDefault() {
    // Default-on. A 3-way UNION ALL must be a single n-ary LogicalUnion, not Union(Union(a,b), c).
    String query = "EXPLAIN PLAN FOR "
        + "SELECT col1, col2 FROM a UNION ALL "
        + "SELECT col1, col2 FROM b UNION ALL "
        + "SELECT col1, col2 FROM c";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    int unionCount = explain.split("LogicalUnion\\(all=\\[true]\\)", -1).length - 1;
    assertEquals(unionCount, 1,
        "UnionMerge should collapse nested LogicalUnion to a single n-ary Union. Plan:\n" + explain);
  }

  @Test
  public void testDisableUnionMerge() {
    // Disabling the rule preserves the nested Union(Union(a,b),c) shape.
    String query = "EXPLAIN PLAN FOR "
        + "SELECT col1, col2 FROM a UNION ALL "
        + "SELECT col1, col2 FROM b UNION ALL "
        + "SELECT col1, col2 FROM c";
    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.UNION_MERGE);
    int unionCount = explain.split("LogicalUnion\\(all=\\[true]\\)", -1).length - 1;
    assertEquals(unionCount, 2,
        "Without UnionMerge, two LogicalUnion nodes must remain in a nested 3-way UNION ALL. Plan:\n" + explain);
  }

  @Test
  public void testSortRemoveConstantKeysEnabledByDefault() {
    // Default-on. ORDER BY pinning a filtered-to-constant column should drop that column from the
    // sort key (and from the resulting exchange's hash key).
    String query = "EXPLAIN PLAN FOR SELECT col1, col2 FROM a WHERE col1 = 'US' ORDER BY col1, col2";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(explain.contains("sort0=[$0], sort1=[$1]"),
        "SortRemoveConstantKeys should drop col1 from the multi-key ORDER BY. Plan:\n" + explain);
  }

  @Test
  public void testDisableSortRemoveConstantKeys() {
    // Disabling the rule preserves the multi-key (col1, col2) ORDER BY.
    String query = "EXPLAIN PLAN FOR SELECT col1, col2 FROM a WHERE col1 = 'US' ORDER BY col1, col2";
    String explain = explainQueryWithRuleDisabled(query, PlannerRuleNames.SORT_REMOVE_CONSTANT_KEYS);
    assertTrue(explain.contains("sort0=[$0], sort1=[$1]"),
        "Without SortRemoveConstantKeys, the multi-key ORDER BY must remain. Plan:\n" + explain);
  }

  // NOTE: ProjectAggregateMergeRule has no dedicated unit test. On the query shapes we tested
  // (e.g. SELECT col1, total FROM (SELECT col1, SUM(col2) AS total, COUNT(*) AS unused FROM a
  // GROUP BY col1)), other Pinot rules already prune the unused aggregate call before
  // ProjectAggregateMergeRule gets a chance to fire. The rule is registered defensively in case
  // a future query shape evades the existing pruning, but its standalone behavior is not
  // observable in current test queries.

  @Test
  public void testSortProjectTransposeDisabledByDefault() {
    // Default-OFF (opt-in). Plan must keep Sort above Project — without the rule the outer
    // projection wraps the sort, not the other way around.
    String query = "EXPLAIN PLAN FOR SELECT col1 FROM a ORDER BY col1";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    int sortIdx = explain.indexOf("LogicalSort");
    int projectIdx = explain.indexOf("LogicalProject");
    assertTrue(sortIdx >= 0 && projectIdx > sortIdx,
        "Default plan must place Sort above Project. Plan:\n" + explain);
  }

  @Test
  public void testEnableSortProjectTranspose() {
    // Opt-in. With the rule enabled the Project bubbles above the Sort so LIMIT can apply before
    // projection expressions are evaluated.
    String query = "EXPLAIN PLAN FOR SELECT col1 FROM a ORDER BY col1";
    String explain = explainQueryWithRuleEnabled(query, PlannerRuleNames.SORT_PROJECT_TRANSPOSE);
    int sortIdx = explain.indexOf("LogicalSort");
    int projectIdx = explain.indexOf("LogicalProject");
    assertTrue(projectIdx >= 0 && sortIdx > projectIdx,
        "With SortProjectTranspose enabled, Project must be above Sort. Plan:\n" + explain);
  }

  @Test
  public void testAggregateUnionAggregateDisabledByDefault() {
    // Verify that the AggregateUnionAggregateRule is disabled by default
    //@formatter:off
    String query = "EXPLAIN PLAN FOR "
        + "SELECT * FROM "
        + "(SELECT DISTINCT col1 FROM a) "
        + "UNION "
        + "(SELECT DISTINCT col1 FROM b)";
    //@formatter:on

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());

    // The aggregates above the table scans should not be merged into the one above the UNION ALL
    assertEquals(explain,
        "Execution Plan\n"
            + "PinotLogicalAggregate(group=[{0}], aggType=[FINAL])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    PinotLogicalAggregate(group=[{0}], aggType=[LEAF])\n"
            + "      LogicalUnion(all=[true])\n"
            + "        PinotLogicalExchange(distribution=[single])\n"
            + "          PinotLogicalAggregate(group=[{0}], aggType=[FINAL])\n"
            + "            PinotLogicalExchange(distribution=[hash[0]])\n"
            + "              PinotLogicalAggregate(group=[{0}], aggType=[LEAF])\n"
            + "                PinotLogicalTableScan(table=[[default, a]])\n"
            + "        PinotLogicalExchange(distribution=[single])\n"
            + "          PinotLogicalAggregate(group=[{0}], aggType=[FINAL])\n"
            + "            PinotLogicalExchange(distribution=[hash[0]])\n"
            + "              PinotLogicalAggregate(group=[{0}], aggType=[LEAF])\n"
            + "                PinotLogicalTableScan(table=[[default, b]])\n");
  }

  @Test
  public void testAggregateUnionAggregateEnabled() {
    // Verify that the AggregateUnionAggregateRule is disabled by default
    //@formatter:off
    String query = "EXPLAIN PLAN FOR "
        + "SELECT * FROM "
        + "(SELECT DISTINCT col1 FROM a) "
        + "UNION "
        + "(SELECT DISTINCT col1 FROM b)";
    //@formatter:on

    // Disable AggregateUnionTranspose for this test so the AggregateUnionAggregate merge behavior is isolated;
    // otherwise transpose pushes aggregates back into each branch and undoes the merge.
    String explain = explainQueryWithRules(query, PlannerRuleNames.AGGREGATE_UNION_AGGREGATE,
        PlannerRuleNames.AGGREGATE_UNION_TRANSPOSE);

    // There shouldn't be aggregates above the table scans since they should be merged into the one above the UNION ALL
    assertEquals(explain,
        "Execution Plan\n"
            + "PinotLogicalAggregate(group=[{0}], aggType=[FINAL])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    PinotLogicalAggregate(group=[{0}], aggType=[LEAF])\n"
            + "      LogicalUnion(all=[true])\n"
            + "        PinotLogicalExchange(distribution=[single])\n"
            + "          LogicalProject(col1=[$0])\n"
            + "            PinotLogicalTableScan(table=[[default, a]])\n"
            + "        PinotLogicalExchange(distribution=[single])\n"
            + "          LogicalProject(col1=[$0])\n"
            + "            PinotLogicalTableScan(table=[[default, b]])\n");
  }
}
