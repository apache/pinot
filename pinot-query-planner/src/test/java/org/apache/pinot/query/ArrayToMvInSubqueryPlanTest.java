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
import org.apache.pinot.query.planner.validation.ArrayToMvValidationVisitor;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Which `ARRAY_TO_MV(expr) IN (subquery)` queries the planner accepts: the IN must run as a dynamic-filter semi-join
/// in the leaf stage, and the `ARRAY_TO_MV` key must not leave the leaf stage. See [ArrayToMvValidationVisitor].
public class ArrayToMvInSubqueryPlanTest extends QueryEnvironmentTestBase {
  private static final String SUBQUERY = "(SELECT col1 FROM a WHERE col2 = 'x')";
  private static final String IN = "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY;
  private static final String ALIAS = "(SELECT col1 AS c, ARRAY_TO_MV(mcol1) AS m FROM e)";

  /// Queries whose IN subquery on `ARRAY_TO_MV` runs as a dynamic-filter semi-join in the leaf stage.
  private static final List<String> SUPPORTED_QUERIES = List.of(
      IN,
      // Array expressions other than a multi-value column
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(JSON_EXTRACT_SCALAR(col2, '$[*].id', 'STRING_ARRAY')) IN " + SUBQUERY,
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(SPLIT(col2, ',')) IN " + SUBQUERY,
      // Same type, and a cast of the subquery column: LONG MV with INT, VARCHAR, and DOUBLE_ARRAY with INT
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol2) IN (SELECT col7 FROM a)",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol2) IN (SELECT col3 FROM a)",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol2) IN (SELECT col1 FROM a)",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(JSON_EXTRACT_SCALAR(col2, '$[*]', 'DOUBLE_ARRAY')) IN (SELECT col3 FROM a)",
      // LIMIT, ORDER BY, the MV column or all columns in the SELECT list
      IN + " LIMIT 10",
      IN + " ORDER BY col1 LIMIT 10 OFFSET 2",
      "SELECT col1, mcol1 FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      "SELECT * FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      // Other WHERE conditions, also on ARRAY_TO_MV
      IN + " AND ARRAY_TO_MV(mcol1) <> 'z' AND col2 = 'q'",
      // Two IN subqueries: with a scalar key in each order, on two MV columns, and on the same MV column twice
      IN + " AND col2 IN (SELECT col2 FROM b)",
      "SELECT col1 FROM e WHERE col2 IN (SELECT col2 FROM b) AND ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      IN + " AND ARRAY_TO_MV(mcol2) IN (SELECT col7 FROM b)",
      IN + " AND ARRAY_TO_MV(mcol1) IN (SELECT col2 FROM b)",
      // A window, a join, or a UNION ALL above
      "SELECT col1, COUNT(*) OVER () FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      "SELECT t.col1, b.col3 FROM (" + IN + ") t JOIN b ON t.col1 = b.col1",
      IN + " UNION ALL SELECT col1 FROM a",
      // The explicit hint for the default strategy
      "SELECT /*+ joinOptions(join_strategy='dynamic_broadcast') */ col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN "
          + SUBQUERY,
      // Other subqueries: VALUES, a constant, a nested IN, and the IN inside the subquery of another IN
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (VALUES ('a'), ('b'))",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT 'a' FROM a)",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM a WHERE col2 IN (SELECT col2 FROM b))",
      "SELECT col1 FROM a WHERE col1 IN (SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col2 FROM b))",
      // One IN on an alias, also with a literal filter on the alias
      "SELECT c FROM " + ALIAS + " WHERE m IN " + SUBQUERY,
      "SELECT c FROM " + ALIAS + " WHERE m = 'q' AND m IN " + SUBQUERY,
      // A partitioned left table with the inferred partition hint, and spools
      "SET inferPartitionHint=true; SELECT col1 FROM a WHERE ARRAY_TO_MV(JSON_EXTRACT_SCALAR(col1, '$[*]', "
          + "'STRING_ARRAY')) IN (SELECT col1 FROM b)",
      "SET useSpools=true; WITH s AS " + SUBQUERY + " SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 "
          + "FROM s) UNION ALL SELECT col1 FROM e WHERE col2 IN (SELECT col1 FROM s)");

  /// Queries whose `ARRAY_TO_MV` IN subquery the planner rejects with the generic Project error, because the
  /// validator cannot see a dynamic-filter semi-join over the key.
  private static final List<String> UNSUPPORTED_QUERIES = List.of(
      // A hash semi-join in another stage
      "SELECT /*+ joinOptions(join_strategy='hash') */ col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      "SELECT e.col1 FROM e JOIN b ON e.col1 = b.col1 WHERE ARRAY_TO_MV(e.mcol1) IN " + SUBQUERY,
      // A lookup semi-join
      "SELECT /*+ joinOptions(join_strategy='lookup') */ col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM d)",
      // NOT IN, NOT EXISTS, EXISTS, OR, and a correlated IN
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) NOT IN " + SUBQUERY,
      "SET enableNullHandling=true; SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) NOT IN " + SUBQUERY,
      "SELECT col1 FROM e WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.col1 = ARRAY_TO_MV(e.mcol1))",
      "SELECT col1 FROM e WHERE EXISTS (SELECT 1 FROM a WHERE a.col1 = ARRAY_TO_MV(e.mcol1) AND a.col2 = 'x')",
      IN + " OR col2 = 'y'",
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM a WHERE a.col2 = e.col2)",
      // ARRAY_TO_MV in the SELECT list or in ORDER BY
      "SELECT col1, ARRAY_TO_MV(mcol1) FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      "SELECT col1, CONCAT(ARRAY_TO_MV(mcol1), 'x', '') FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      IN + " ORDER BY ARRAY_TO_MV(mcol1) LIMIT 10",
      // COUNT(*) without GROUP BY: the IN becomes an inner join
      "SELECT COUNT(*) FROM e WHERE ARRAY_TO_MV(mcol1) IN " + SUBQUERY,
      // A function of the key in the SELECT list: the planner writes it as UPPER(ARRAY_TO_MV(mcol1))
      "SELECT c, UPPER(m) FROM " + ALIAS + " WHERE m IN " + SUBQUERY);

  /// Queries that the validator rejects with the error for the key of an IN subquery: its shape or a use outside the
  /// IN.
  private static final List<String> UNSUPPORTED_KEY_QUERIES = List.of(
      // A cast or a function on the left side
      "SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col3 FROM a)",
      "SELECT col1 FROM e WHERE LOWER(ARRAY_TO_MV(mcol1)) IN " + SUBQUERY,
      // The key is selected through an alias, so no Project above the semi-join removes it
      "SELECT c, m FROM " + ALIAS + " WHERE m IN " + SUBQUERY);

  /// Queries that the validator rejects with the error for the shape of an IN subquery: it sees the semi-join over the
  /// key.
  private static final List<String> UNSUPPORTED_IN_QUERIES = List.of(
      // The colocated hint: each worker receives a part of the subquery result
      "SELECT /*+ joinOptions(is_colocated_by_join_keys='true') */ col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN "
          + SUBQUERY);

  /// Two IN subqueries on one alias or CTE column of `ARRAY_TO_MV`.
  private static final List<String> SHARED_KEY_QUERIES = List.of(
      "SELECT c FROM " + ALIAS + " WHERE m IN (SELECT col1 FROM a WHERE col1 = 'k') AND m IN (SELECT col2 FROM b)",
      "SELECT c FROM " + ALIAS + " WHERE m IN (SELECT col1 FROM a WHERE col1 < 'k') AND m IN (SELECT col2 FROM b)",
      "WITH t AS " + ALIAS + " SELECT c FROM t WHERE m IN (SELECT col1 FROM a WHERE col1 = 'k') AND m IN (SELECT col2 "
          + "FROM b)");

  @Test
  public void testPlansADynamicFilterSemiJoinOnTheArrayToMvKey() {
    for (String query : SUPPORTED_QUERIES) {
      String plan = explain(query);
      assertTrue(plan.contains("joinType=[semi]"), plan);
      assertTrue(plan.contains("distribution=[broadcast], relExchangeType=[PIPELINE_BREAKER]"), plan);
      assertTrue(plan.contains("ARRAY_TO_MV"), plan);
    }
  }

  @Test
  public void testRejectsOtherShapes() {
    for (String query : UNSUPPORTED_QUERIES) {
      assertError(query, "ARRAY_TO_MV found in PROJECT");
    }
    for (String query : UNSUPPORTED_KEY_QUERIES) {
      assertError(query, "ARRAY_TO_MV found in PROJECT in the leaf stage. In ARRAY_TO_MV(expr) IN (subquery), the left "
          + "side must be exactly ARRAY_TO_MV(expr)");
    }
    for (String query : UNSUPPORTED_IN_QUERIES) {
      assertError(query, "ARRAY_TO_MV found in PROJECT in the leaf stage. In ARRAY_TO_MV(expr) IN (subquery), the IN "
          + "must be ANDed with the other WHERE conditions on one table scan");
    }
  }

  @Test
  public void testRejectsOneArrayToMvColumnInTwoInSubqueries() {
    for (String query : SHARED_KEY_QUERIES) {
      assertError(query, "One ARRAY_TO_MV column is the left side of more than one IN subquery");
    }
    // With ARRAY_TO_MV(expr) in each IN, each IN has its own column
    explain("SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM a WHERE col1 = 'k') AND "
        + "ARRAY_TO_MV(mcol1) IN (SELECT col2 FROM b)");
    explain("SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col2 FROM b) AND "
        + "ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM a WHERE col1 = 'k')");
  }

  @Test
  public void testTwoInSubqueriesOnOneAliasStayIndependent() {
    // The leaf aggregate stops the validation, so this query runs. The second subquery must not get col2 = 'k': a row
    // with the values 'k' and 'z' matches both IN subqueries when b has 'z'.
    String plan = explain("SELECT c, COUNT(*) FROM " + ALIAS + " WHERE m IN (SELECT col1 FROM a WHERE col1 = 'k') "
        + "AND m IN (SELECT col2 FROM b) GROUP BY c");
    // Only in the first subquery: no inferred filter goes into any input of a semi-join on an ARRAY_TO_MV key
    assertEquals(count(plan, "_UTF-8'k'"), 1, plan);
    assertTrue(plan.contains("LogicalFilter(condition=[=($0, _UTF-8'k')])"), plan);
  }

  @Test
  public void testPhysicalOptimizerRejectsTheInSubquery() {
    // The physical optimizer plans no dynamic-filter semi-join
    for (String options : List.of("SET usePhysicalOptimizer=true; ",
        "SET usePhysicalOptimizer=true; SET useLiteMode=true; ")) {
      for (String query : List.of(IN, IN + " AND col2 IN (SELECT col2 FROM b)",
          "SELECT c FROM " + ALIAS + " WHERE m IN " + SUBQUERY)) {
        assertError(options + query, "ARRAY_TO_MV found in PROJECT");
      }
    }
  }

  private void assertError(String query, String expected) {
    Exception e = expectThrows(Exception.class, () -> explain(query));
    String message = getFullMessage(e);
    assertTrue(message.contains(expected), query + ": " + message);
    assertTrue(message.contains(ArrayToMvValidationVisitor.SUPPORTED_USES), query + ": " + message);
  }

  private static int count(String text, String part) {
    int count = 0;
    for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + part.length())) {
      count++;
    }
    return count;
  }

  private static String getFullMessage(Throwable t) {
    StringBuilder sb = new StringBuilder();
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      sb.append(cause.getMessage()).append('\n');
    }
    return sb.toString();
  }

  /// Returns the plan of `query` from `EXPLAIN PLAN FOR`, which also runs the validation. Leading `SET` statements
  /// stay in front of `EXPLAIN`.
  private String explain(String query) {
    int start = query.lastIndexOf(';') + 1;
    String explainQuery = query.substring(0, start) + " EXPLAIN PLAN FOR " + query.substring(start).trim();
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile(explainQuery)) {
      return compiledQuery.explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
    }
  }
}
