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

import com.google.common.base.Throwables;
import java.util.List;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Verifies what the servers receive for an interval, because they have no type for it. An interval next to a constant,
/// for example `now() - INTERVAL '7' DAY`, normally does not reach them. `LiteralEvaluationPlans.json` has the tests
/// for that.
public class IntervalPlanningTest extends QueryEnvironmentTestBase {
  private static final List<String> PLANNERS = List.of("", "SET usePhysicalOptimizer=true; ");

  /// In table `a`, `ts` is the LONG column `$7`, `ts_timestamp` is the TIMESTAMP column `$8`, and `col3` is the INT
  /// column `$2`.
  @DataProvider
  public Object[][] expressions() {
    return new Object[][]{
        // Weeks to seconds are a number of milliseconds
        {"ts + INTERVAL '7' DAY", timestamp("PLUS($7, 6.048E8:DOUBLE):LONG")},
        {"INTERVAL '7' DAY + ts", timestamp("PLUS($7, 6.048E8:DOUBLE):LONG")},
        {"ts - INTERVAL '1' WEEK", timestamp("MINUS($7, 6.048E8:DOUBLE):LONG")},
        {"ts - INTERVAL -'90' MINUTE", timestamp("MINUS($7, -5400000.0:DOUBLE):LONG")},
        {"ts + INTERVAL '1 02:03:04.005' DAY TO SECOND", timestamp("PLUS($7, 9.3784005E7:DOUBLE):LONG")},
        {"ts_timestamp + INTERVAL '7' DAY", timestamp("PLUS($8, 6.048E8:DOUBLE):LONG")},
        {"CAST(ts AS TIMESTAMP) + INTERVAL '7' DAY", timestamp("PLUS($7, 6.048E8:DOUBLE):LONG")},
        // Months, quarters and years have no fixed length
        {"ts + INTERVAL '1' MONTH", timestamp("TIMESTAMP_ADD(MONTH:STRING, 1:LONG, $7):LONG")},
        {"ts - INTERVAL '2' QUARTER", timestamp("TIMESTAMP_ADD(MONTH:STRING, -6:LONG, $7):LONG")},
        {"ts_timestamp - INTERVAL '1' YEAR", timestamp("TIMESTAMP_ADD(MONTH:STRING, -12:LONG, $8):LONG")},
        {"ts + INTERVAL '1-2' YEAR TO MONTH", timestamp("TIMESTAMP_ADD(MONTH:STRING, 14:LONG, $7):LONG")},
        // More than one interval
        {"ts + INTERVAL '1' DAY - INTERVAL '1' HOUR",
            timestamp("MINUS(PLUS($7, 8.64E7:DOUBLE):LONG, 3600000.0:DOUBLE):LONG")},
        {"ts + INTERVAL '1' DAY - INTERVAL '1' MONTH",
            timestamp("TIMESTAMP_ADD(MONTH:STRING, -1:LONG, PLUS($7, 8.64E7:DOUBLE):LONG):LONG")},
        {"ts + (INTERVAL '1' YEAR - INTERVAL '1' MONTH)", timestamp("TIMESTAMP_ADD(MONTH:STRING, 11:LONG, $7):LONG")},
        // A number of intervals. Calcite reads INTERVAL n DAY, without quotes, as n * INTERVAL '1' DAY.
        {"ts + INTERVAL '1' DAY * 7", timestamp("PLUS($7, 6.048E8:DOUBLE):LONG")},
        {"ts - INTERVAL 7 DAY", timestamp("MINUS($7, 6.048E8:DOUBLE):LONG")},
        {"ts - INTERVAL 7 MONTH", timestamp("TIMESTAMP_ADD(MONTH:STRING, -7:LONG, $7):LONG")},
        {"ts + INTERVAL -7 DAY", timestamp("PLUS($7, -6.048E8:DOUBLE):LONG")},
        {"ts + INTERVAL -7 MONTH", timestamp("TIMESTAMP_ADD(MONTH:STRING, -7:LONG, $7):LONG")},
        {"ts + INTERVAL '1' DAY * col3",
            timestamp("PLUS($7, CAST(CAST(TIMES(86400000:LONG, $2):LONG, LONG:STRING):LONG, "
                + "DOUBLE:STRING):DOUBLE):LONG")},
        {"ts + INTERVAL col3 DAY",
            timestamp("PLUS($7, CAST(CAST(TIMES($2, 86400000:LONG):LONG, LONG:STRING):LONG, "
                + "DOUBLE:STRING):DOUBLE):LONG")},
        // An interval that is null
        {"ts + CASE WHEN 1 > 2 THEN INTERVAL '1' DAY END", timestamp("PLUS($7, null:DOUBLE):LONG")},
        {"ts - NULLIF(INTERVAL '1' MONTH, INTERVAL '1' MONTH)",
            timestamp("TIMESTAMP_ADD(MONTH:STRING, null:LONG, $7):LONG")},
        // The result is a number already
        {"CAST(ts + INTERVAL '7' DAY AS BIGINT)", "CAST(PLUS($7, 6.048E8:DOUBLE):LONG, LONG:STRING):LONG"},
        {"CAST(ts - INTERVAL '1' MONTH AS BIGINT)", "TIMESTAMP_ADD(MONTH:STRING, -1:LONG, $7):LONG"},
        // A DATE has no time of day, and only the whole days of an interval count
        {"CAST(ts_timestamp AS DATE) + INTERVAL '36' HOUR", timestamp(
            "PLUS(dateTrunc(DAY:STRING, CAST($8, TIMESTAMP:STRING):TIMESTAMP):LONG, 8.64E7:DOUBLE):LONG")},
        {"CAST(ts_timestamp AS DATE) - INTERVAL '1' MONTH", timestamp(
            "TIMESTAMP_ADD(MONTH:STRING, -1:LONG, dateTrunc(DAY:STRING, CAST($8, TIMESTAMP:STRING):TIMESTAMP):LONG)"
                + ":LONG")},
        {"MIN(CAST(ts_timestamp AS DATE)) + INTERVAL '1' DAY",
            timestamp("PLUS(dateTrunc(DAY:STRING, $0):LONG, 8.64E7:DOUBLE):LONG")},
        // Calcite has no literal for a time before the year 0 or after the year 9999, so the servers evaluate these
        // constants
        {"TIMESTAMP '9999-12-31 00:00:00' + INTERVAL '1' DAY",
            timestamp("PLUS(253402214400000:TIMESTAMP, 8.64E7:DOUBLE):LONG")},
        {"DATE '9999-12-31' + INTERVAL '1' MONTH",
            timestamp("TIMESTAMP_ADD(MONTH:STRING, 1:LONG, 253402214400000:TIMESTAMP):LONG")},
        {"TIMESTAMPADD(DAY, 1, TIMESTAMP '9999-12-31 00:00:00')",
            "TIMESTAMP_ADD(DAY:STRING, 1:INT, 253402214400000:TIMESTAMP):TIMESTAMP"},
        {"CAST(253402300800000 AS TIMESTAMP)", timestamp("253402300800000:LONG")},
        {"CAST(-62167219200001 AS TIMESTAMP)", timestamp("-62167219200001:LONG")},
        // Not next to a time
        {"INTERVAL '7' DAY", "604800000:LONG"},
        {"-INTERVAL '7' DAY", "-604800000:LONG"},
        {"INTERVAL '1' DAY * col3", "CAST(TIMES(86400000:LONG, $2):LONG, LONG:STRING):LONG"},
        {"CASE WHEN col3 > 0 THEN INTERVAL '1' DAY ELSE INTERVAL '1' HOUR END",
            "CASE(GREATER_THAN($2, 0:INT):BOOLEAN, 86400000:LONG, 3600000:LONG):LONG"}
    };
  }

  @Test(dataProvider = "expressions")
  public void testExpression(String expression, String expected) {
    for (String planner : PLANNERS) {
      ProjectNode project = plan(planner + "SELECT " + expression + " FROM a", ProjectNode.class);
      assertEquals(project.getProjects().stream().map(IntervalPlanningTest::format).collect(Collectors.toList()),
          List.of(expected), planner + expression);
    }
  }

  @DataProvider
  public Object[][] conditions() {
    return new Object[][]{
        // The comparison needs no cast
        {"ts - INTERVAL '7' DAY < 1700000000000",
            "LESS_THAN(CAST(MINUS($7, 6.048E8:DOUBLE):LONG, LONG:STRING):LONG, 1700000000000:LONG):BOOLEAN"},
        {"ts + INTERVAL '1' MONTH >= ts_timestamp", "GREATER_THAN_OR_EQUAL("
            + timestamp("TIMESTAMP_ADD(MONTH:STRING, 1:LONG, $7):LONG") + ", $8):BOOLEAN"},
        // The column stays without a cast
        {"ts > 1700000000000 - INTERVAL '7' DAY", "GREATER_THAN($7, 1699395200000:LONG):BOOLEAN"},
        {"ts_timestamp > 1700000000000 - INTERVAL '7' DAY", "GREATER_THAN($8, 1699395200000:TIMESTAMP):BOOLEAN"},
        {"ts_timestamp BETWEEN 1700000000000 - INTERVAL '7' DAY AND 1700000000000",
            "AND(GREATER_THAN_OR_EQUAL($8, 1699395200000:TIMESTAMP):BOOLEAN, "
                + "LESS_THAN_OR_EQUAL($8, 1700000000000:TIMESTAMP):BOOLEAN):BOOLEAN"},
        {"ts IN (1700000000000 - INTERVAL '7' DAY, 1700000000000)",
            "IN($7, 1699395200000:LONG, 1700000000000:LONG):BOOLEAN"},
        // Calcite has no TIMESTAMP literal for a time after the year 9999
        {"ts_timestamp < 253402300800000", "LESS_THAN($8, " + timestamp("253402300800000:LONG") + "):BOOLEAN"},
        {"ts_timestamp BETWEEN 0 AND 253402300800000", "AND(GREATER_THAN_OR_EQUAL($8, 0:TIMESTAMP):BOOLEAN, "
            + "LESS_THAN_OR_EQUAL($8, " + timestamp("253402300800000:LONG") + "):BOOLEAN):BOOLEAN"},
        {"ts < INTERVAL 2932897 DAY",
            "LESS_THAN($7, CAST(PLUS(0:TIMESTAMP, 2.534023008E14:DOUBLE):LONG, LONG:STRING):LONG):BOOLEAN"},
        // An interval compared with a number of milliseconds
        {"ts - 1700000000000 < INTERVAL '7' DAY",
            "LESS_THAN(MINUS($7, 1700000000000:LONG):LONG, 604800000:LONG):BOOLEAN"},
        {"INTERVAL '7' DAY >= col3", "GREATER_THAN_OR_EQUAL(604800000:LONG, $2):BOOLEAN"},
        {"ts - 1700000000000 BETWEEN INTERVAL '1' DAY AND INTERVAL '7' DAY",
            "AND(GREATER_THAN_OR_EQUAL(MINUS($7, 1700000000000:LONG):LONG, 86400000:LONG):BOOLEAN, "
                + "LESS_THAN_OR_EQUAL(MINUS($7, 1700000000000:LONG):LONG, 604800000:LONG):BOOLEAN):BOOLEAN"},
        {"ts - 1700000000000 IN (INTERVAL '1' DAY, INTERVAL '7' DAY)",
            "IN(MINUS($7, 1700000000000:LONG):LONG, 86400000:LONG, 604800000:LONG):BOOLEAN"},
        {"INTERVAL '1' DAY * col3 IN (86400000, 604800000)",
            "IN(" + timestamp("PLUS(0:TIMESTAMP, CAST(CAST(TIMES(86400000:LONG, $2):LONG, "
                + "LONG:STRING):LONG, DOUBLE:STRING):DOUBLE):LONG")
                + ", 86400000:TIMESTAMP, 604800000:TIMESTAMP):BOOLEAN"},
        // Two intervals
        {"INTERVAL '1' HOUR * col3 > INTERVAL '1' DAY",
            "GREATER_THAN(CAST(TIMES(3600000:LONG, $2):LONG, LONG:STRING):LONG, 86400000:LONG):BOOLEAN"}
    };
  }

  @Test(dataProvider = "conditions")
  public void testCondition(String condition, String expected) {
    for (String planner : PLANNERS) {
      FilterNode filter = plan(planner + "SELECT col1 FROM a WHERE " + condition, FilterNode.class);
      assertEquals(format(filter.getCondition()), expected, planner + condition);
    }
  }

  /// These conditions need columns of both tables, so they stay in the join: `$1` is `a.ts` and `$3` is `b.ts`. The
  /// planner does not evaluate the constants of a join.
  @DataProvider
  public Object[][] joinConditions() {
    return new Object[][]{
        {"a.ts - b.ts < INTERVAL '7' DAY", "LESS_THAN(MINUS($1, $3):LONG, 604800000:LONG):BOOLEAN"},
        {"a.ts - b.ts < INTERVAL 7 DAY", "LESS_THAN(MINUS($1, $3):LONG, 604800000:LONG):BOOLEAN"},
        {"GREATEST(a.ts, b.ts) + INTERVAL 2 MONTH > a.ts",
            "GREATER_THAN(TIMESTAMP_ADD(MONTH:STRING, 2:LONG, GREATEST($1, $3):LONG):LONG, $1):BOOLEAN"},
        {"GREATEST(a.ts, b.ts) - (-INTERVAL '1' YEAR) > a.ts",
            "GREATER_THAN(TIMESTAMP_ADD(MONTH:STRING, 12:LONG, GREATEST($1, $3):LONG):LONG, $1):BOOLEAN"},
        {"GREATEST(a.ts, b.ts) + INTERVAL 2 DAY > a.ts",
            "GREATER_THAN(CAST(PLUS(GREATEST($1, $3):LONG, 1.728E8:DOUBLE):LONG, LONG:STRING):LONG, $1):BOOLEAN"}
    };
  }

  @Test(dataProvider = "joinConditions")
  public void testJoinCondition(String condition, String expected) {
    for (String planner : PLANNERS) {
      JoinNode join =
          plan(planner + "SELECT a.col1 FROM a JOIN b ON a.col1 = b.col1 AND " + condition, JoinNode.class);
      assertEquals(join.getNonEquiConditions().stream().map(IntervalPlanningTest::format).collect(Collectors.toList()),
          List.of(expected), planner + condition);
    }
  }

  @DataProvider
  public Object[][] places() {
    return new Object[][]{
        {"SELECT ts + INTERVAL '7' DAY, COUNT(*) FROM a GROUP BY ts + INTERVAL '7' DAY"},
        {"SELECT DATE_TRUNC('MONTH', ts - INTERVAL '1' MONTH), COUNT(*) FROM a GROUP BY 1 ORDER BY 1"},
        {"SELECT DISTINCT ts_timestamp - INTERVAL '1' YEAR FROM a"},
        {"SELECT col1 FROM a ORDER BY ts + INTERVAL '1' MONTH LIMIT 10"},
        {"SELECT col1, MAX(ts) - INTERVAL '7' DAY FROM a GROUP BY col1 HAVING MAX(ts) - INTERVAL '7' DAY > MIN(ts)"},
        {"SELECT col1 FROM a GROUP BY col1 HAVING MAX(ts) - MIN(ts) < INTERVAL '1' HOUR"},
        {"SELECT COUNT(*) FILTER (WHERE ts - INTERVAL '7' DAY > 0), MIN(ts_timestamp + INTERVAL '1' QUARTER) FROM a"},
        {"SELECT CASE WHEN col3 > 0 THEN ts + INTERVAL '1' DAY ELSE ts END FROM a"},
        {"SELECT a.col1 FROM a JOIN b ON a.col1 = b.col1 AND a.ts < b.ts_timestamp + INTERVAL '1' MONTH"},
        {"SELECT a.col1 FROM a JOIN b ON a.ts = b.ts + INTERVAL '1' HOUR"},
        {"SELECT a.col1 FROM a LEFT JOIN b ON a.col1 = b.col1 AND a.ts BETWEEN b.ts - INTERVAL '5' MINUTE AND b.ts"},
        {"SELECT col1 FROM a WHERE ts > (SELECT MAX(ts) - INTERVAL '7' DAY FROM b)"},
        {"SELECT col1 FROM a WHERE ts_timestamp IN (SELECT ts + INTERVAL '7' DAY FROM b)"},
        {"SELECT ts - LAG(ts) OVER (PARTITION BY col1 ORDER BY ts) > INTERVAL '30' MINUTE FROM a"},
        {"SELECT SUM(col3) OVER (PARTITION BY col1 ORDER BY ts + INTERVAL '1' MONTH) FROM a"},
        {"SELECT ts + INTERVAL '7' DAY FROM a UNION ALL SELECT ts_timestamp - INTERVAL '1' MONTH FROM b"}
    };
  }

  @Test(dataProvider = "places")
  public void testPlace(String query) {
    for (String options : List.of("", "SET usePhysicalOptimizer=true; ", "SET enableNullHandling=true; ")) {
      assertNotNull(planQuery(options + query));
    }
  }

  @DataProvider
  public Object[][] unsupportedQueries() {
    String noFixedLength = "Unsupported use of an interval of months, quarters or years";
    return new Object[][]{
        // Months have no fixed length
        {"SELECT INTERVAL '1' MONTH FROM a", noFixedLength},
        {"SELECT ts + INTERVAL '1' MONTH * col3 FROM a", noFixedLength},
        {"SELECT col1 FROM a WHERE INTERVAL '1' MONTH * col3 < INTERVAL '1' YEAR", noFixedLength},
        {"SELECT col1 FROM a WHERE ts - 1700000000000 < INTERVAL '1' MONTH", "Cannot apply '<' to arguments of type"},
        {"SELECT col1 FROM a WHERE ts - 1700000000000 BETWEEN INTERVAL '1' DAY AND INTERVAL '1' MONTH",
            "<BIGINT> BETWEEN ASYMMETRIC <INTERVAL DAY> AND <INTERVAL MONTH>"},
        // The servers would use the number of milliseconds instead of the fields or the units of the interval
        {"SELECT EXTRACT(HOUR FROM INTERVAL '90' MINUTE) FROM a", "Unsupported EXTRACT of an interval"},
        {"SELECT EXTRACT(HOUR FROM INTERVAL '1' MINUTE * col3) FROM a", "Unsupported EXTRACT of an interval"},
        {"SELECT CAST(INTERVAL '1' DAY * col3 AS VARCHAR) FROM a", "Unsupported cast of an interval"},
        // A text would be compared with the number of milliseconds
        {"SELECT col3 FROM a WHERE col1 = INTERVAL '1' DAY", "Values passed to = operator must have compatible"},
        {"SELECT col3 FROM a WHERE col1 IN (INTERVAL '1' DAY)", "Values passed to IN operator must have compatible"},
        {"SELECT col3 FROM a WHERE col1 IN (SELECT INTERVAL '1' DAY * col3 FROM b)",
            "Values passed to IN operator must have compatible"},
        // The servers cannot tell the whole days of the interval
        {"SELECT CAST(ts_timestamp AS DATE) + INTERVAL '1' HOUR * col3 FROM a", "Unsupported arithmetic on DATE"},
        {"SELECT CAST(ts_timestamp AS TIME) + INTERVAL '1' HOUR FROM a", "Unsupported interval arithmetic on TIME"},
        {"SELECT TIME '10:00:00' + INTERVAL '1' HOUR FROM a", "Unsupported interval arithmetic on TIME"},
        // A frame of rows needs a number of rows
        {"SELECT SUM(col3) OVER (ORDER BY ts ROWS BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) FROM a",
            "Expected a number, got an interval"},
        // More milliseconds than a LONG can hold
        {"SELECT ts + INTERVAL '1' DAY * 106751991168 FROM a", "Interval out of range"}
    };
  }

  @Test(dataProvider = "unsupportedQueries")
  public void testUnsupportedQuery(String query, String message) {
    for (String planner : PLANNERS) {
      Throwable thrown = expectThrows(RuntimeException.class, () -> planQuery(planner + query));
      String stackTrace = Throwables.getStackTraceAsString(thrown);
      assertTrue(stackTrace.contains(message), stackTrace);
    }
  }

  private DispatchableSubPlan planQuery(String query) {
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile(query)) {
      return compiledQuery.planQuery(0).getQueryPlan();
    }
  }

  /// Returns the first node of this type in the plan of the query.
  private <T extends PlanNode> T plan(String query, Class<T> type) {
    for (DispatchablePlanFragment stage : planQuery(query).getQueryStages()) {
      T node = findNode(stage.getPlanFragment().getFragmentRoot(), type);
      if (node != null) {
        return node;
      }
    }
    throw new AssertionError("No " + type.getSimpleName() + " in the plan of: " + query);
  }

  @Nullable
  private static <T extends PlanNode> T findNode(PlanNode node, Class<T> type) {
    if (type.isInstance(node)) {
      return type.cast(node);
    }
    for (PlanNode input : node.getInputs()) {
      T found = findNode(input, type);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  private static String timestamp(String millis) {
    return "CAST(" + millis + ", TIMESTAMP:STRING):TIMESTAMP";
  }

  private static String format(RexExpression expression) {
    if (expression instanceof RexExpression.InputRef) {
      return "$" + ((RexExpression.InputRef) expression).getIndex();
    }
    if (expression instanceof RexExpression.Literal) {
      RexExpression.Literal literal = (RexExpression.Literal) expression;
      return literal.getValue() + ":" + literal.getDataType();
    }
    RexExpression.FunctionCall call = (RexExpression.FunctionCall) expression;
    return call.getFunctionName() + call.getFunctionOperands().stream().map(IntervalPlanningTest::format)
        .collect(Collectors.joining(", ", "(", "):")) + call.getDataType();
  }
}
