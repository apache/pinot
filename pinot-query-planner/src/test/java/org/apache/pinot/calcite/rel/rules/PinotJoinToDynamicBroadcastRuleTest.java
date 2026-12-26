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

import javax.annotation.Nullable;
import org.apache.pinot.query.QueryEnvironment.CompiledQuery;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertTrue;


/// Tests which right exchange [PinotJoinToDynamicBroadcastRule] picks for each combination of join hints.
public class PinotJoinToDynamicBroadcastRuleTest extends QueryEnvironmentTestBase {
  private static final String[] DISTRIBUTION_TYPES = {null, "local", "hash", "broadcast", "random"};

  /// {right distribution type, right exchange, right exchange with the validation skipped}. The exchange is `null`
  /// when the join ignores the type.
  @DataProvider
  public static Object[][] rightDistributionTypes() {
    return new Object[][]{
        {null, null, null},
        {"local", "single", "single"},
        {"hash", null, "hash[0]"},
        {"broadcast", "broadcast", "broadcast"},
        {"random", null, "random"}
    };
  }

  @Test(dataProvider = "rightDistributionTypes")
  public void testRightExchange(@Nullable String right, @Nullable String exchange,
      @Nullable String exchangeWithoutValidation) {
    for (boolean dynamicBroadcast : new boolean[]{false, true}) {
      for (String left : DISTRIBUTION_TYPES) {
        // The types only count with the join strategy, and when they leave the left rows where they are
        boolean typesCount = dynamicBroadcast && (left == null || left.equals("local"));
        for (boolean colocated : new boolean[]{false, true}) {
          String defaultExchange = colocated ? "single" : "broadcast";
          assertRightExchange(dynamicBroadcast, left, right, false, colocated,
              typesCount && exchange != null ? exchange : defaultExchange);
          assertRightExchange(dynamicBroadcast, left, right, true, colocated,
              typesCount && exchangeWithoutValidation != null ? exchangeWithoutValidation : defaultExchange);
        }
      }
    }
  }

  private void assertRightExchange(boolean dynamicBroadcast, @Nullable String left, @Nullable String right,
      boolean skipValidation, boolean colocated, String expectedExchange) {
    String joinOptions = "skip_distribution_type_validation='" + skipValidation + "', is_colocated_by_join_keys='"
        + colocated + "'" + (dynamicBroadcast ? ", join_strategy='dynamic_broadcast'" : "")
        + (left != null ? ", left_distribution_type='" + left + "'" : "")
        + (right != null ? ", right_distribution_type='" + right + "'" : "");
    String query = "EXPLAIN PLAN WITHOUT IMPLEMENTATION FOR SELECT /*+ joinOptions(" + joinOptions + ") */ col1, col2 "
        + "FROM a WHERE col3 IN (SELECT col3 FROM b)";
    String explainPlan;
    try (CompiledQuery compiledQuery = _queryEnvironment.compile(query)) {
      explainPlan = compiledQuery.explain(1L, null).getExplainPlan();
    }
    assertTrue(explainPlan.contains("distribution=[" + expectedExchange + "], relExchangeType=[PIPELINE_BREAKER]"),
        query + "\n" + explainPlan);
  }
}
