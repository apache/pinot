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

import java.util.List;
import java.util.Map;
import org.apache.pinot.core.routing.MockRoutingManagerFactory;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Tests the multi-stage counterpart of the single-stage approximate function override.
public class ApproximateAggregateRewriteTest extends QueryEnvironmentTestBase {

  @Test
  public void testDisabledByDefault() {
    String plan = explain(newQueryEnvironment(false, "", ""), "SELECT DISTINCTCOUNT(col1) FROM a");
    assertTrue(plan.toLowerCase().contains("distinctcount"), plan);
    assertFalse(plan.toLowerCase().contains("distinctcountsmarthll"), plan);
  }

  @Test
  public void testRewritesDistinctCountAndPercentile() {
    QueryEnvironment env = newQueryEnvironment(true, "", "");

    assertRewritten(explain(env, "SELECT DISTINCTCOUNT(col1) FROM a"), "distinctcountsmarthll");
    assertRewritten(explain(env, "SELECT col2, DISTINCTCOUNT(col1) FROM a GROUP BY col2"), "distinctcountsmarthll");
    assertRewritten(explain(env, "SELECT PERCENTILE(col3, 90) FROM a"), "percentilesmarttdigest");
    assertRewritten(explain(env, "SELECT col2, PERCENTILE(col3, 90) FROM a GROUP BY col2"), "percentilesmarttdigest");

    // COUNT(DISTINCT x) is the standard SQL spelling, and the plan only renames it to DISTINCTCOUNT after this rule
    // has run, so the rule has to recognise it by kind.
    assertRewritten(explain(env, "SELECT COUNT(DISTINCT col1) FROM a"), "distinctcountsmarthll");
    assertRewritten(explain(env, "SELECT col2, COUNT(DISTINCT col1) FROM a GROUP BY col2"), "distinctcountsmarthll");

    // The multi-valued spellings too, so that the two engines agree.
    assertRewritten(explain(env, "SELECT DISTINCTCOUNTMV(mcol1) FROM e"), "distinctcountsmarthll");
    assertRewritten(explain(env, "SELECT PERCENTILEMV(mcol2, 90) FROM e"), "percentilesmarttdigest");
  }

  @Test
  public void testLeavesOtherAggregationsAlone() {
    QueryEnvironment env = newQueryEnvironment(true, "", "");
    assertNotRewritten(explain(env, "SELECT DISTINCTCOUNTHLL(col1) FROM a"));
    assertNotRewritten(explain(env, "SELECT PERCENTILETDIGEST(col3, 90) FROM a"));
    assertNotRewritten(explain(env, "SELECT SUM(col3), COUNT(*) FROM a"));
    // COUNT(DISTINCT a, b) means something different from DISTINCT_COUNT.
    assertNotRewritten(explain(env, "SELECT COUNT(DISTINCT col1, col2) FROM a"));
  }

  @Test
  public void testAppendsConfiguredParams() {
    QueryEnvironment env = newQueryEnvironment(true, "threshold=17", "threshold=23;compression=50");

    // Separate queries, so that each parameter string is seen to reach only its own function.
    String distinctCount = explain(env, "SELECT col2, DISTINCTCOUNT(col1) FROM a GROUP BY col2");
    assertRewritten(distinctCount, "distinctcountsmarthll");
    assertTrue(distinctCount.contains("threshold=17"), distinctCount);
    assertFalse(distinctCount.contains("threshold=23"), distinctCount);

    String percentile = explain(env, "SELECT col2, PERCENTILE(col3, 90) FROM a GROUP BY col2");
    assertRewritten(percentile, "percentilesmarttdigest");
    assertTrue(percentile.contains("threshold=23;compression=50"), percentile);

    // Both in one query needs two literals in the same project.
    String both = explain(env, "SELECT col2, DISTINCTCOUNT(col1), PERCENTILE(col3, 90) FROM a GROUP BY col2");
    assertRewritten(both, "distinctcountsmarthll");
    assertRewritten(both, "percentilesmarttdigest");
    assertTrue(both.contains("threshold=17"), both);
    assertTrue(both.contains("threshold=23;compression=50"), both);
  }

  /// The parameter literal has to stay in the project directly beneath the aggregate, or the split rules cannot
  /// inline it. These shapes put a join and a subquery under the aggregate, unlike the single-table cases above.
  @Test
  public void testAppendsParamsUnderAJoinAndASubquery() {
    QueryEnvironment env = newQueryEnvironment(true, "threshold=17", "threshold=23");

    String join = explain(env,
        "SELECT a.col2, DISTINCTCOUNT(a.col1) FROM a JOIN b ON a.col1 = b.col1 GROUP BY a.col2");
    assertRewritten(join, "distinctcountsmarthll");
    assertTrue(join.contains("threshold=17"), join);

    String subquery = explain(env,
        "SELECT col2, PERCENTILE(col3, 90) FROM (SELECT col2, col3 FROM a WHERE col3 > 0) GROUP BY col2");
    assertRewritten(subquery, "percentilesmarttdigest");
    assertTrue(subquery.contains("threshold=23"), subquery);
  }

  /// The parameters are appended to the project beneath the aggregate, so the literals already in it, here the data
  /// type argument of FIRST_WITH_TIME, are still inlined when ProjectMerge is skipped.
  @Test
  public void testKeepsOtherLiteralsInlinedWithoutProjectMerge() {
    for (boolean usePhysicalOptimizer : List.of(false, true)) {
      QueryEnvironment env = newQueryEnvironment(true, "threshold=17", "threshold=23", usePhysicalOptimizer);
      for (String input : List.of("a", "(SELECT * FROM a UNION ALL SELECT * FROM b UNION ALL SELECT * FROM c)")) {
        String query = "SET skipPlannerRules='ProjectMerge'; EXPLAIN PLAN FOR SELECT col2, "
            + "FIRST_WITH_TIME(col3, ts), DISTINCTCOUNT(col1) FROM " + input + " GROUP BY col2";
        String plan = env.compile(query, CalciteSqlParser.compileToSqlNodeAndOptions(query))
            .explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
        String leafAggregate = plan.lines().filter(line -> line.contains("aggType=[LEAF]")).findFirst().orElse("");
        for (String literal : List.of("_UTF-8'INT'", "_UTF-8'threshold=17'")) {
          assertTrue(leafAggregate.contains(literal), "Expected " + literal + " in the leaf aggregate of:\n" + plan);
        }
      }
    }
  }

  @Test
  public void testApproximateParamsKeepBranchSpecificUnionColumns() {
    QueryEnvironment env = newQueryEnvironment(true, "threshold=17", "threshold=23");
    String query = "EXPLAIN PLAN FOR SELECT DISTINCTCOUNT(x), COVARPOP(x, y) FROM "
        + "(SELECT col3 x, 1.0 y FROM a UNION ALL SELECT col3, CAST(col7 AS DOUBLE) FROM b)";
    String plan = env.compile(query, CalciteSqlParser.compileToSqlNodeAndOptions(query))
        .explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
    String leaf = plan.lines().filter(line -> line.contains("aggType=[LEAF]")).findFirst().orElse("");
    assertTrue(leaf.contains("_UTF-8'threshold=17'"), plan);
    assertFalse(leaf.contains("1.0"), plan);
  }

  /// `AggregateCaseToFilterRule` turns `COUNT(DISTINCT CASE WHEN c THEN x END)` into `COUNT(DISTINCT x) FILTER (WHERE
  /// c)`, so the rows that fail `c` add nothing to the count. It only matches a single-argument call, so the rewrite
  /// has to run after it: with the parameters appended first, the CASE stays and its NULL counts as one more value.
  @Test
  public void testKeepsCaseToFilterConversion() {
    QueryEnvironment exactEnv = newQueryEnvironment(false, "", "");
    QueryEnvironment approximateEnv = newQueryEnvironment(true, "", "");
    QueryEnvironment approximateWithParamsEnv = newQueryEnvironment(true, "threshold=17", "");
    QueryEnvironment physicalOptimizerEnv = newQueryEnvironment(true, "threshold=17", "", true);
    for (String query : List.of(
        "SELECT COUNT(DISTINCT CASE WHEN col3 > 0 THEN col1 ELSE NULL END) FROM a",
        "SELECT col2, COUNT(DISTINCT CASE WHEN col3 > 0 THEN col1 ELSE NULL END) FROM a GROUP BY col2",
        "SELECT DISTINCTCOUNT(CASE WHEN col3 > 0 THEN col1 ELSE NULL END) FROM a",
        "SELECT col2, DISTINCTCOUNT(CASE WHEN col3 > 0 THEN col1 END) FROM a GROUP BY col2",
        // An explicit FILTER is combined with the CASE condition, and must survive the rewrite too.
        "SELECT COUNT(DISTINCT CASE WHEN col3 > 0 THEN col1 END) FILTER (WHERE col2 = 'x') FROM a")) {
      String exact = explain(exactEnv, query);
      assertFilteredWithoutCase(exact);

      // Without parameters the only difference from the exact plan is the function name.
      String approximate = explain(approximateEnv, query);
      assertRewritten(approximate, "distinctcountsmarthll");
      assertEquals(approximate.replace("DISTINCTCOUNTSMARTHLL", "DISTINCTCOUNT"), exact);

      // This is the case that kept the CASE, because the parameter makes it a two-argument call.
      String approximateWithParams = explain(approximateWithParamsEnv, query);
      assertRewritten(approximateWithParams, "distinctcountsmarthll");
      assertTrue(approximateWithParams.contains("threshold=17"), approximateWithParams);
      assertFilteredWithoutCase(approximateWithParams);

      String physicalOptimizer = explain(physicalOptimizerEnv, query);
      assertRewritten(physicalOptimizer, "distinctcountsmarthll");
      assertTrue(physicalOptimizer.contains("threshold=17"), physicalOptimizer);
      assertFilteredWithoutCase(physicalOptimizer);
    }
  }

  /// The physical optimizer splits aggregates in its own rule, which also keys the leaf-to-final intermediate format
  /// off the function name, so the rewrite has to hold on that path too.
  @Test
  public void testRewritesUnderThePhysicalOptimizer() {
    QueryEnvironment env = newQueryEnvironment(true, "threshold=17", "threshold=23", true);
    String distinctCount = explain(env, "SELECT col2, DISTINCTCOUNT(col1) FROM a GROUP BY col2");
    assertRewritten(distinctCount, "distinctcountsmarthll");
    assertTrue(distinctCount.contains("threshold=17"), distinctCount);

    String percentile = explain(env, "SELECT col2, PERCENTILE(col3, 90) FROM a GROUP BY col2");
    assertRewritten(percentile, "percentilesmarttdigest");
    assertTrue(percentile.contains("threshold=23"), percentile);
  }

  @Test
  public void testXXH128Projection() {
    for (boolean physical : List.of(false, true)) {
      QueryEnvironment env = newQueryEnvironment(false, "", "", physical, true);
      String direct = explain(env, "SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */ col2, "
          + "COUNT(DISTINCT col1) FROM a GROUP BY col2");
      String union = explain(env, "SELECT COUNT(DISTINCT col1), PERCENTILE(col3, 50) FROM "
          + "(SELECT col1, col3 FROM a UNION ALL SELECT col1, col3 FROM b) t");
      assertTrue(direct.contains("aggType=[DIRECT]"), direct);
      assertTrue(direct.contains("Project($f0=[$1], $f1=[XXH3128(TOUTF8($0))])"), direct);
      assertTrue(union.contains("XXH3128(TOUTF8("), union);
      assertTrue(union.contains("PERCENTILE($1, 50)], aggType=[LEAF]"), union);
      assertTrue(union.contains("PERCENTILE($1, 50)], aggType=[FINAL]"), union);

      String shared = explain(env, "SELECT MIN(col1), COUNT(DISTINCT col1) FROM a");
      assertTrue(shared.contains("MIN($0)"), shared);
      assertTrue(shared.contains("DISTINCTCOUNT($1)"), shared);
    }
  }

  @Test
  public void testXXH128DistinctCount() {
    String sql = "SELECT col2, COUNT(DISTINCT valueAlias) FILTER (WHERE col3 > 0) AS dc, "
        + "DISTINCTCOUNT(payloadBytes) AS db FROM (SELECT col1 AS valueAlias, col2, col3, payloadBytes FROM a) "
        + "GROUP BY col2 ORDER BY dc";
    for (boolean physical : List.of(false, true)) {
      QueryEnvironment env = newQueryEnvironment(false, "", "", physical, true);
      String plan = explain(env, sql);
      // Only the string goes through UTF-8 encoding. The BYTES operand is hashed directly.
      assertTrue(plan.contains("XXH3128(TOUTF8("), plan);
      assertTrue(plan.contains("XXH3128($"), plan);
      assertTrue(plan.contains(") FILTER $"), plan);
      try (QueryEnvironment.CompiledQuery compiled = env.compile(sql)) {
        assertEquals(compiled.planQuery(RANDOM_REQUEST_ID_GEN.nextLong()).getQueryPlan().getQueryResultFields()
            .rightList(), List.of("col2", "dc", "db"));
      }
    }
  }

  @Test
  public void testXXH128SchemaAliases() {
    for (boolean physical : List.of(false, true)) {
      QueryEnvironment env = newQueryEnvironment(false, "", "", physical, true);
      // col1 is renamed to payload, while col2 (STRING) and payloadJson (JSON) exchange names.
      for (String column : List.of("payload", "payloadJson")) {
        String plan = explain(env, "SELECT COUNT(DISTINCT " + column + ") FROM c");
        assertTrue(plan.contains("XXH3128(TOUTF8("), plan);
      }
      String json = explain(env, "SELECT COUNT(DISTINCT col2) FROM c");
      assertFalse(json.contains("XXH3128"), json);
    }
  }

  @Test
  public void testXXH128OnlyRewritesEligibleColumns() {
    QueryEnvironment env = newQueryEnvironment(false, "", "", false, true);
    for (String sql : List.of("SELECT COUNT(DISTINCT col3), DISTINCTCOUNT(payloadJson), COUNT(col1) FROM a",
        "SELECT DISTINCTCOUNT(lower(col1)), COUNT(DISTINCT col1, col2) FROM a",
        "SELECT DISTINCTCOUNTMV(mcol1) FROM e")) {
      String plan = explain(env, sql);
      assertFalse(plan.contains("XXH3128"), plan);
    }
    String query = "SELECT COUNT(DISTINCT col1) FROM a";
    assertFalse(explain(newQueryEnvironment(false, "", ""), query).contains("XXH3128"));
    String approximate = explain(newQueryEnvironment(true, "", "", false, true), query);
    assertRewritten(approximate, "distinctcountsmarthll");
    assertFalse(approximate.contains("XXH3128"), approximate);
  }

  private static void assertRewritten(String plan, String expectedFunction) {
    assertTrue(plan.toLowerCase().contains(expectedFunction), "Expected " + expectedFunction + " in:\n" + plan);
  }

  private static void assertNotRewritten(String plan) {
    assertFalse(plan.toLowerCase().contains("smart"), "Unexpected rewrite in:\n" + plan);
  }

  private static void assertFilteredWithoutCase(String plan) {
    assertTrue(plan.contains(") FILTER $"), "Expected a filtered aggregate in:\n" + plan);
    assertFalse(plan.contains("CASE"), "Expected the CASE to be converted to a filter in:\n" + plan);
  }

  private static String explain(QueryEnvironment env, String query) {
    return env.explainQuery("EXPLAIN PLAN FOR " + query, RANDOM_REQUEST_ID_GEN.nextLong());
  }

  private static QueryEnvironment newQueryEnvironment(boolean useApproximateFunction, String distinctCountParams,
      String percentileParams) {
    return newQueryEnvironment(useApproximateFunction, distinctCountParams, percentileParams, false);
  }

  private static QueryEnvironment newQueryEnvironment(boolean useApproximateFunction, String distinctCountParams,
      String percentileParams, boolean usePhysicalOptimizer) {
    return newQueryEnvironment(useApproximateFunction, distinctCountParams, percentileParams, usePhysicalOptimizer,
        false);
  }

  private static QueryEnvironment newQueryEnvironment(boolean useApproximateFunction, String distinctCountParams,
      String percentileParams, boolean usePhysicalOptimizer, boolean useXXH128) {
    MockRoutingManagerFactory factory = new MockRoutingManagerFactory(1, 2);
    for (Map.Entry<String, Schema> entry : TABLE_SCHEMAS.entrySet()) {
      Schema schema = entry.getValue();
      if (useXXH128 && entry.getKey().equals("a_REALTIME")) {
        schema = getSchemaBuilder("a").addSingleValueDimension("payloadBytes", DataType.BYTES)
            .addSingleValueDimension("payloadJson", DataType.JSON).setEnableColumnBasedNullHandling(true).build();
      } else if (useXXH128 && entry.getKey().equals("c_OFFLINE")) {
        schema = getSchemaBuilder("c").setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE)
            .addSingleValueDimension("payloadJson", DataType.JSON).build();
        schema.getFieldSpecFor("col1").setAliases(List.of("payload"));
        schema.getFieldSpecFor("col2").setAliases(List.of("payloadJson"));
        schema.getFieldSpecFor("payloadJson").setAliases(List.of("col2"));
      }
      factory.registerTable(schema, entry.getKey());
    }
    SERVER1_SEGMENTS.forEach((table, segments) -> segments.forEach(s -> factory.registerSegment(1, table, s)));
    SERVER2_SEGMENTS.forEach((table, segments) -> segments.forEach(s -> factory.registerSegment(2, table, s)));
    RoutingManager routingManager = factory.buildRoutingManager(null);
    return new QueryEnvironment(QueryEnvironment.configBuilder()
        .requestId(-1L)
        .database(CommonConstants.DEFAULT_DATABASE)
        .tableCache(factory.buildTableCache())
        .workerManager(new WorkerManager("Broker_localhost", "localhost", 3, routingManager))
        .useApproximateFunction(useApproximateFunction)
        .useXXH128ForDistinctCount(useXXH128)
        .approximateFunctionDistinctCountParams(distinctCountParams)
        .approximateFunctionPercentileParams(percentileParams)
        .defaultUsePhysicalOptimizer(usePhysicalOptimizer)
        .build());
  }
}
