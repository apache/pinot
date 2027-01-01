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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Tests the inferred predicates that [PinotJoinPushTransitivePredicatesRule] pushes into the inputs of a semi-join.
/// In the plan text, `_UTF-8'k'` marks the literal of the first subquery and every copy of it.
public class PinotJoinPushTransitivePredicatesRuleTest extends QueryEnvironmentTestBase {
  private static final String K = "_UTF-8'k'";
  private static final String FIRST_SUBQUERY = "(SELECT col1 FROM a WHERE col1 = 'k')";
  private static final String SECOND_SUBQUERY = "(SELECT col2 FROM b)";

  @Test
  public void testPushesThroughAScalarKey() {
    // col2 = 'k' goes into the scan of e and into the second subquery
    for (String from : new String[]{"e", "(SELECT col1, col2 FROM e)"}) {
      String plan = explain("SELECT col1 FROM " + from + " WHERE col2 IN " + FIRST_SUBQUERY + " AND col2 IN "
          + SECOND_SUBQUERY);
      assertEquals(count(plan, K), 3, plan);
      assertTrue(plan.contains("LogicalFilter(condition=[=($0, " + K + ")])"), plan);
      assertTrue(plan.contains("LogicalFilter(condition=[=($1, " + K + ")])"), plan);
    }
  }

  @Test
  public void testDoesNotPushFromAnArrayToMvKeyIntoTheOtherInput() {
    // m = 'k' does not mean that m has only the value 'k', so the second subquery must not get col2 = 'k'
    String where = " FROM (SELECT col1, ARRAY_TO_MV(mcol1) AS m FROM e) WHERE m IN " + FIRST_SUBQUERY + " AND m IN "
        + SECOND_SUBQUERY;
    // The validation rejects the first query, see ArrayToMvValidationVisitor. The second query runs: the leaf aggregate
    // stops the validation.
    for (String explain : new String[]{"EXPLAIN PLAN WITHOUT IMPLEMENTATION FOR SELECT col1" + where,
        "EXPLAIN PLAN FOR SELECT col1, COUNT(*)" + where + " GROUP BY col1"}) {
      String plan = explainRaw(explain);
      assertEquals(count(plan, "LogicalFilter"), 1, plan);
      assertTrue(plan.contains("LogicalFilter(condition=[=($0, " + K + ")])"), plan);
    }
  }

  @Test
  public void testDoesNotPushIntoTheInputWithTheArrayToMvKey() {
    // The leaf stage matches ARRAY_TO_MV(mcol1) <> 'k' only when no value is 'k', so the scan of e must not get it
    for (String filter : new String[]{"col1 = 'k'", "col1 <> 'k'", "col1 NOT IN ('k', 'j')", "col1 NOT LIKE 'k%'"}) {
      String plan = explain("SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (SELECT col1 FROM a WHERE " + filter + ")");
      assertEquals(count(plan, "LogicalFilter"), 1, plan);
      assertFalse(plan.contains("ARRAY_TO_MV($7), "), plan);
    }
    String plan = explain("SELECT col1 FROM e WHERE ARRAY_TO_MV(mcol1) IN (VALUES ('a'), ('b'))");
    assertFalse(plan.contains("LogicalFilter"), plan);
  }

  private static int count(String text, String part) {
    int count = 0;
    for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + part.length())) {
      count++;
    }
    return count;
  }

  private String explain(String query) {
    return explainRaw("EXPLAIN PLAN FOR " + query);
  }

  private String explainRaw(String explainQuery) {
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile(explainQuery)) {
      return compiledQuery.explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
    }
  }
}
