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

import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Tests that [PinotAggregateProjectPullUpConstantsRule] keeps a group key that can hold an `ARRAY_TO_MV` value and
/// pulls up the other constant group keys.
public class PinotAggregateProjectPullUpConstantsRuleTest extends QueryEnvironmentTestBase {
  private static final String ALIAS = "(SELECT col2, ARRAY_TO_MV(mcol1) AS m FROM e)";
  private static final String CONSTANT = "_UTF-8'a':VARCHAR CHARACTER SET \"UTF-8\"";

  @Test
  public void testKeepsAnArrayToMvGroupKey() {
    // The semi-join gives the predicate m = 'a', but each row of e has several values of m
    for (String query : new String[]{
        "SELECT col2, m, COUNT(*) FROM " + ALIAS + " WHERE m IN (SELECT col1 FROM a WHERE col1 = 'a') GROUP BY col2, m",
        "SELECT DISTINCT col2, m FROM " + ALIAS + " WHERE m IN (SELECT 'a' FROM a)"}) {
      String plan = explain("EXPLAIN PLAN FOR " + query);
      assertTrue(plan.contains("PinotLogicalAggregate(group=[{0, 1}]"), plan);
      assertFalse(plan.contains(CONSTANT), plan);
      // With the aggregate above the leaf stage, the validation rejects the query: the key leaves the leaf stage
      String hint = "/*+ aggOptions(is_skip_leaf_stage_group_by='true') */ ";
      plan = explain("EXPLAIN PLAN WITHOUT IMPLEMENTATION FOR " + query.replaceFirst("SELECT ", "SELECT " + hint));
      assertTrue(plan.contains("PinotLogicalAggregate(group=[{0, 1}]"), plan);
      assertFalse(plan.contains(CONSTANT), plan);
    }
  }

  @Test
  public void testPullsUpAConstantGroupKey() {
    String plan = explain("EXPLAIN PLAN FOR SELECT col1, col2, COUNT(*) FROM a WHERE col2 = 'a' GROUP BY col1, col2");
    assertTrue(plan.contains("PinotLogicalAggregate(group=[{0}]"), plan);
    assertTrue(plan.contains("col2=[" + CONSTANT + "]"), plan);
  }

  private String explain(String explainQuery) {
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile(explainQuery)) {
      return compiledQuery.explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
    }
  }
}
