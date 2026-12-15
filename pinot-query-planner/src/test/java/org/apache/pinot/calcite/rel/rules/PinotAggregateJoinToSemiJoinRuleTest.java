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
package org.apache.pinot.calcite.rel.rules;

import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Plan tests for [PinotAggregateJoinToSemiJoinRule].
public class PinotAggregateJoinToSemiJoinRuleTest extends QueryEnvironmentTestBase {
  private static final String ENABLE = "SET usePlannerRules='AggregateJoinToSemiJoin'; ";

  private String explain(String query) {
    return explain("", query);
  }

  private String explain(String options, String query) {
    return _queryEnvironment.explainQuery(options + "EXPLAIN PLAN FOR " + query, RANDOM_REQUEST_ID_GEN.nextLong());
  }

  @Test
  public void testDistinctCountOfLeftColumnBecomesSemiJoin() {
    String query = "SELECT count(DISTINCT a.col1) FROM c a JOIN c b ON a.col1 = b.col1 "
        + "WHERE a.col2 = 'x' AND b.col2 = 'y'";
    String plan = explain(ENABLE, query);
    assertTrue(plan.contains("joinType=[semi]"), plan);
    assertFalse(plan.contains("joinType=[inner]"), plan);
    // Keeps the hash distribution of the join instead of broadcasting the right side as a dynamic filter
    assertFalse(plan.contains("distribution=[broadcast]"), plan);
  }

  @Test
  public void testExplicitJoinStrategyIsKept() {
    String plan = explain(ENABLE, "SELECT /*+ joinOptions(join_strategy='dynamic_broadcast') */ count(DISTINCT a.col1) "
        + "FROM c a JOIN c b ON a.col1 = b.col1 WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[semi]"), plan);
    assertTrue(plan.contains("distribution=[broadcast]"), plan);
  }

  @Test
  public void testRuleIsDisabledByDefault() {
    String plan = explain("SELECT count(DISTINCT a.col1) FROM c a JOIN c b ON a.col1 = b.col1 WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[inner]"), plan);
  }

  @Test
  public void testMinMaxGroupedByLeftColumnBecomesSemiJoin() {
    String plan = explain(ENABLE, "SELECT a.col2, MIN(a.col3), MAX(a.col3) FROM c a JOIN c b ON a.col1 = b.col1 "
        + "WHERE b.col2 = 'y' GROUP BY a.col2");
    assertTrue(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testCountStarKeepsInnerJoin() {
    // Each match counts, so the right side's multiplicity matters
    String plan = explain(ENABLE, "SELECT count(*) FROM c a JOIN c b ON a.col1 = b.col1 WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testRightColumnKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT count(DISTINCT b.col2) FROM c a JOIN c b ON a.col1 = b.col1 "
        + "WHERE a.col2 = 'x'");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testSumKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT SUM(a.col3) FROM c a JOIN c b ON a.col1 = b.col1 WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[inner]"), plan);
  }

  @Test
  public void testExpressionOnLeftColumnBecomesSemiJoin() {
    String plan = explain(ENABLE, "SELECT count(DISTINCT a.col3 + 1) FROM c a JOIN c b ON a.col1 = b.col1 "
        + "WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testNonEquiConditionKeepsInnerJoin() {
    // The semi-join probe only checks that the key exists, so it would drop the extra condition
    String plan = explain(ENABLE, "SELECT count(DISTINCT a.col1) FROM c a JOIN c b ON a.col1 = b.col1 "
        + "AND a.col3 < b.col3");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testJoinWithoutKeysKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT count(DISTINCT a.col1) FROM c a JOIN c b ON a.col3 < b.col3");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testFilterOnRightColumnKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT count(DISTINCT a.col1) FILTER (WHERE b.col2 = 'y') FROM c a JOIN c b "
        + "ON a.col1 = b.col1");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testDistributionHintKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT /*+ joinOptions(left_distribution_type='hash', "
        + "right_distribution_type='hash') */ count(DISTINCT a.col1) FROM c a JOIN c b ON a.col1 = b.col1");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testDuplicateSensitiveDistinctFunctionKeepsInnerJoin() {
    // The integer sum tuple sketch adds up the values of repeated keys, so it is not on the allowed list
    String plan = explain(ENABLE, "SELECT distinctCountRawIntegerSumTupleSketch(hexToBytes(a.col2)) FROM c a JOIN c b "
        + "ON a.col1 = b.col1");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testGroupByOnlyAndAnyValueBecomeSemiJoin() {
    String plan = explain(ENABLE, "SELECT a.col2, ANY_VALUE(a.col3), BOOL_AND(a.col3 > 0) FROM c a JOIN c b "
        + "ON a.col1 = b.col1 GROUP BY a.col2");
    assertTrue(plan.contains("joinType=[semi]"), plan);
    plan = explain(ENABLE, "SELECT a.col2 FROM c a JOIN c b ON a.col1 = b.col1 GROUP BY a.col2");
    assertTrue(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testDistinctIgnoredByPinotKeepsInnerJoin() {
    // Pinot does not apply DISTINCT to PERCENTILE, so it reads every joined row
    String plan = explain(ENABLE, "SELECT PERCENTILE(DISTINCT a.col3, 90) FROM c a JOIN c b ON a.col1 = b.col1");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testNullSafeKeyKeepsInnerJoin() {
    // IS NOT DISTINCT FROM matches null keys, which the semi-join probe never does
    String plan = explain(ENABLE, "SELECT count(DISTINCT a.col1) FROM c a JOIN c b "
        + "ON a.col1 IS NOT DISTINCT FROM b.col1");
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testGroupByRightColumnKeepsInnerJoin() {
    String plan = explain(ENABLE, "SELECT b.col2, MIN(a.col3) FROM c a JOIN c b ON a.col1 = b.col1 GROUP BY b.col2");
    assertTrue(plan.contains("joinType=[inner]"), plan);
    assertFalse(plan.contains("joinType=[semi]"), plan);
  }

  @Test
  public void testStrategyIsAddedToExistingJoinOptions() {
    String plan = explain(ENABLE, "SELECT /*+ joinOptions(max_rows_in_join='1000') */ count(DISTINCT a.col1) "
        + "FROM c a JOIN c b ON a.col1 = b.col1 WHERE b.col2 = 'y'");
    assertTrue(plan.contains("joinType=[semi]"), plan);
    assertFalse(plan.contains("distribution=[broadcast]"), plan);
  }
}
