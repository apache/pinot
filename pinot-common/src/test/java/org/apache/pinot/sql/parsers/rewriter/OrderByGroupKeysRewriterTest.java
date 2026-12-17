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
package org.apache.pinot.sql.parsers.rewriter;

import javax.annotation.Nullable;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.spi.utils.CommonConstants.Broker.OrderByGroupKeysRewriteMode;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class OrderByGroupKeysRewriterTest {
  private static final OrderByGroupKeysRewriter REWRITER = new OrderByGroupKeysRewriter();

  /// A query; what it is rewritten to, `null` when no mode rewrites it; and whether `AUTO` rewrites it. `ON` rewrites
  /// every query that has a rewritten form, and `OFF` none.
  @DataProvider
  public Object[][] rewrites() {
    return new Object[][]{
        // Without ORDER BY: every group-by expression, in the GROUP BY order
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1", "SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1",
            true},
        {"SELECT col1, col2, COUNT(*) FROM foo GROUP BY col2, col1 LIMIT 10",
            "SELECT col1, col2, COUNT(*) FROM foo GROUP BY col2, col1 ORDER BY col2, col1 LIMIT 10", true},
        // A group-by expression the query does not select
        {"SELECT COUNT(*) FROM foo GROUP BY col1", "SELECT COUNT(*) FROM foo GROUP BY col1 ORDER BY col1", true},
        {"SELECT DATETRUNC('DAY', ts) AS day, MAX(col2) FROM foo GROUP BY day LIMIT 10 OFFSET 20",
            "SELECT DATETRUNC('DAY', ts) AS day, MAX(col2) FROM foo GROUP BY day ORDER BY DATETRUNC('DAY', ts) "
                + "LIMIT 10 OFFSET 20", true},
        // The largest LIMIT below the default sortAggregateLimitThreshold (10,000)
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 9999",
            "SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 LIMIT 9999", true},
        // A LIMIT below the sortAggregateLimitThreshold of the query
        {"SET sortAggregateLimitThreshold = 100001; SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 100000",
            "SET sortAggregateLimitThreshold = 100001; SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 "
                + "LIMIT 100000", true},
        // OrderByLiteralRemover drops a literal ORDER BY key, so the query compiles without an ORDER BY
        {"SELECT col1, COUNT(*) FROM foo GROUP BY col1 ORDER BY 'a'",
            "SELECT col1, COUNT(*) FROM foo GROUP BY col1 ORDER BY col1", true},
        // Without ORDER BY, the servers would not take the sorted combine: ON only
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 HAVING SUM(col2) > 10",
            "SELECT col1, SUM(col2) FROM foo GROUP BY col1 HAVING SUM(col2) > 10 ORDER BY col1", false},
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 10000",
            "SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 LIMIT 10000", false},
        {"SET sortAggregateLimitThreshold = 100; SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 100",
            "SET sortAggregateLimitThreshold = 100; SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 "
                + "LIMIT 100", false},
        // An invalid threshold, left for the servers to reject
        {"SET sortAggregateLimitThreshold = 0; SELECT col1, SUM(col2) FROM foo GROUP BY col1",
            "SET sortAggregateLimitThreshold = 0; SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1", false},
        // Ordered on some group-by expressions: the others follow its terms, ascending, in the GROUP BY order
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col2",
            "SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col2, col1", true},
        // The query's own direction and null ordering stay as written
        {"SELECT col1, col2, COUNT(*) FROM foo GROUP BY col1, col2 ORDER BY col1 DESC NULLS FIRST",
            "SELECT col1, col2, COUNT(*) FROM foo GROUP BY col1, col2 ORDER BY col1 DESC NULLS FIRST, col2", true},
        // A group-by expression ordered on through its alias, and one not ordered on
        {"SELECT DATETRUNC('DAY', ts) AS day, col1, MAX(col2) FROM foo GROUP BY day, col1 ORDER BY day DESC",
            "SELECT DATETRUNC('DAY', ts) AS day, col1, MAX(col2) FROM foo GROUP BY day, col1 "
                + "ORDER BY DATETRUNC('DAY', ts) DESC, col1", true},
        // Ordered on some group-by expressions, with HAVING or a LIMIT at or above the threshold: ON only
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 HAVING SUM(col3) > 10 ORDER BY col1 LIMIT 10",
            "SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 HAVING SUM(col3) > 10 ORDER BY col1, col2 "
                + "LIMIT 10", false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col1 LIMIT 10000",
            "SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col1, col2 LIMIT 10000", false},
        // Ordered on an aggregate: ON only, with or without HAVING, at any LIMIT
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY SUM(col3) DESC, col1 DESC",
            "SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY SUM(col3) DESC, col1 DESC, col2",
            false},
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC LIMIT 10",
            "SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC, col1 LIMIT 10", false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 HAVING SUM(col3) > 10 ORDER BY SUM(col3) DESC "
            + "LIMIT 10",
            "SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 HAVING SUM(col3) > 10 "
                + "ORDER BY SUM(col3) DESC, col1, col2 LIMIT 10", false},
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC LIMIT 10000",
            "SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC, col1 LIMIT 10000", false},
        {"SELECT col1, COUNT(*) FROM foo GROUP BY DATETRUNC('DAY', ts), col1 ORDER BY COUNT(*) DESC",
            "SELECT col1, COUNT(*) FROM foo GROUP BY DATETRUNC('DAY', ts), col1 "
                + "ORDER BY COUNT(*) DESC, DATETRUNC('DAY', ts), col1", false},
        // Already ordered on every group-by expression
        {"SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 DESC", null, false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY SUM(col3), col2 DESC, col1", null, false},
        // Grouping sets, in every mode
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY ROLLUP(col1, col2)", null, false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY ROLLUP(col1, col2) ORDER BY SUM(col3) DESC", null, false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY CUBE(col1, col2)", null, false},
        {"SELECT col1, col2, SUM(col3) FROM foo GROUP BY GROUPING SETS ((col1, col2), (col1), ())", null, false},
        // Without GROUP BY; one without an aggregation compiles into a DISTINCT, which has no GROUP BY
        {"SELECT col1 FROM foo GROUP BY col1", null, false},
        {"SELECT DISTINCT col1 FROM foo", null, false},
        {"SELECT SUM(col1) FROM foo", null, false},
        {"SELECT * FROM foo", null, false}
    };
  }

  @Test(dataProvider = "rewrites")
  public void testRewrite(String query, @Nullable String rewritten, boolean rewrittenInAuto) {
    String inOn = rewritten != null ? rewritten : query;
    assertRewrite(query, OrderByGroupKeysRewriteMode.ON, inOn);
    assertRewrite(query, OrderByGroupKeysRewriteMode.AUTO, rewrittenInAuto ? inOn : query);
    assertRewrite(query, OrderByGroupKeysRewriteMode.OFF, query);
    // As a QueryRewriter, without a mode, it rewrites as AUTO does
    assertEquals(REWRITER.rewrite(CalciteSqlParser.compileToPinotQuery(query)),
        CalciteSqlParser.compileToPinotQuery(rewrittenInAuto ? inOn : query));
  }

  private static void assertRewrite(String query, OrderByGroupKeysRewriteMode mode, String expected) {
    assertEquals(REWRITER.rewrite(CalciteSqlParser.compileToPinotQuery(query), mode),
        CalciteSqlParser.compileToPinotQuery(expected), mode + ": " + query);
  }

  /// A query without options, as one not built by the parser can be, against the default threshold.
  @Test
  public void testRewriteWithoutQueryOptions() {
    PinotQuery withoutOptions =
        CalciteSqlParser.compileToPinotQuery("SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 10");
    withoutOptions.setQueryOptions(null);
    PinotQuery expected =
        CalciteSqlParser.compileToPinotQuery("SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 LIMIT 10");
    expected.setQueryOptions(null);
    assertEquals(REWRITER.rewrite(withoutOptions, OrderByGroupKeysRewriteMode.AUTO), expected);
  }

  @Test
  public void testOrderByDoesNotShareTheGroupByExpressions() {
    String query = "SELECT DATETRUNC('DAY', ts), COUNT(*) FROM foo GROUP BY DATETRUNC('DAY', ts)";
    PinotQuery pinotQuery =
        REWRITER.rewrite(CalciteSqlParser.compileToPinotQuery(query), OrderByGroupKeysRewriteMode.AUTO);
    pinotQuery.getGroupByList().get(0).getFunctionCall().getOperands()
        .set(1, RequestUtils.getIdentifierExpression("otherTs"));
    assertEquals(pinotQuery.getOrderByList(),
        CalciteSqlParser.compileToPinotQuery(query + " ORDER BY DATETRUNC('DAY', ts)").getOrderByList());

    String ordered = query + " ORDER BY COUNT(*) DESC";
    pinotQuery = REWRITER.rewrite(CalciteSqlParser.compileToPinotQuery(ordered), OrderByGroupKeysRewriteMode.ON);
    pinotQuery.getGroupByList().get(0).getFunctionCall().getOperands()
        .set(1, RequestUtils.getIdentifierExpression("otherTs"));
    assertEquals(pinotQuery.getOrderByList(),
        CalciteSqlParser.compileToPinotQuery(ordered + ", DATETRUNC('DAY', ts)").getOrderByList());
  }
}
