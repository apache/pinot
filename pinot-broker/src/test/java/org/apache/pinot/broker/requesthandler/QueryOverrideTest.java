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
package org.apache.pinot.broker.requesthandler;

import com.google.common.collect.ImmutableSet;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class QueryOverrideTest {
  private static final int QUERY_LIMIT = 1000;

  @Test
  public void testLimitOverride() {
    // Selections
    testLimitOverride("SELECT * FROM vegetables LIMIT 999", 999);
    testLimitOverride("select * from vegetables limit 1000", 1000);
    testLimitOverride("SeLeCt * FrOm vegetables LiMit 1001", 1000);
    testLimitOverride("sElEcT * fRoM vegetables lImIt 10000", 1000);

    // Group-bys
    testLimitOverride("SELECT COUNT(*) FROM vegetables GROUP BY a LIMIT 999", 999);
    testLimitOverride("select count(*) from vegetables group by a limit 1000", 1000);
    testLimitOverride("SeLeCt CoUnT(*) FrOm vegetables GrOuP By a LiMit 1001", 1000);
    testLimitOverride("sElEcT cOuNt(*) fRoM vegetables gRoUp bY a lImIt 10000", 1000);
  }

  private void testLimitOverride(String query, int expectedLimit) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    BaseSingleStageBrokerRequestHandler.handleQueryLimitOverride(pinotQuery, QUERY_LIMIT);
    assertEquals(pinotQuery.getLimit(), expectedLimit);
  }

  @Test
  public void testDistinctCountOverride() {
    String query = "SELECT DISTINCT_COUNT(col1) FROM myTable";
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    BaseSingleStageBrokerRequestHandler.handleSegmentPartitionedDistinctCountOverride(pinotQuery,
        ImmutableSet.of("col2", "col3"));
    assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinctcount");
    BaseSingleStageBrokerRequestHandler.handleSegmentPartitionedDistinctCountOverride(pinotQuery,
        ImmutableSet.of("col1", "col2", "col3"));
    assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "segmentpartitioneddistinctcount");
  }

  @Test
  public void testXXH128DistinctCountOverride() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("s", DataType.STRING)
        .addSingleValueDimension("b", DataType.BYTES).addSingleValueDimension("n", DataType.INT)
        .addSingleValueDimension("j", DataType.JSON).addMultiValueDimension("mv", DataType.STRING).build();
    String select = "SELECT count(distinct s), count(distinct b) AS binaryCount, count(distinct n), "
        + "count(distinct j), count(distinct mv), count(distinct lower(s)), distinctCountHLL(s) ";
    String clauses = "FROM t GROUP BY n HAVING count(distinct s) > 1 ORDER BY count(distinct b) DESC";
    PinotQuery query = CalciteSqlParser.compileToPinotQuery(select + clauses);
    BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema, null, null);

    String textHash = "count(distinct xxh3_128(toUtf8(s)))";
    String binaryHash = "count(distinct xxh3_128(b))";
    PinotQuery expected = CalciteSqlParser.compileToPinotQuery(
        select.replace("count(distinct s)", textHash + " AS \"distinctcount(s)\"")
            .replace("count(distinct b)", binaryHash)
            + clauses.replace("count(distinct s)", textHash).replace("count(distinct b)", binaryHash));
    assertEquals(query, expected);
    // Reapplying the rewrite cannot hash a fingerprint twice.
    BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema, null, null);
    assertEquals(query, expected);
  }

  @Test
  public void testXXH128DistinctCountResultLabels() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("s", DataType.STRING).build();
    PinotQuery query = CalciteSqlParser.compileToPinotQuery(
        "SELECT count(distinct s) FILTER (WHERE s <> 'x'), count(distinct s) + 1, count(distinct s) AS total FROM t");
    DataSchema original = EmptyResponseUtils.buildEmptyResultTable(QueryContextConverterUtils.getQueryContext(query))
        .getDataSchema();
    BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema, null, null);
    DataSchema rewritten = EmptyResponseUtils.buildEmptyResultTable(QueryContextConverterUtils.getQueryContext(query))
        .getDataSchema();
    assertEquals(rewritten.getColumnNames(), original.getColumnNames());
    assertEquals(rewritten.getColumnDataTypes(), original.getColumnDataTypes());
  }

  @Test
  public void testXXH128DistinctCountPreservesExistingOverrides() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("s", DataType.STRING).build();
    String sql = "SELECT count(distinct s) FROM t";
    for (Expression overridden : List.of(RequestUtils.getIdentifierExpression("s"),
        CalciteSqlParser.compileToPinotQuery(sql).getSelectList().get(0))) {
      PinotQuery query = CalciteSqlParser.compileToPinotQuery(sql);
      BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema,
          Map.of(overridden, RequestUtils.getLiteralExpression(0)), null);
      assertEquals(query, CalciteSqlParser.compileToPinotQuery(sql));
    }

    PinotQuery smartHll = CalciteSqlParser.compileToPinotQuery(sql);
    BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(smartHll, "", "");
    PinotQuery copy = smartHll.deepCopy();
    BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(smartHll, schema, null, null);
    assertEquals(smartHll, copy);
  }

  @Test
  public void testXXH128DistinctCountAvoidsIntroducingTableOverrides() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("s", DataType.STRING).build();
    String aggregate = "count(distinct xxh3_128(toUtf8(s)))";
    Map<Expression, Expression> unrelated = Map.of(RequestUtils.getIdentifierExpression("other"),
        RequestUtils.getLiteralExpression("unused"));
    for (String key : List.of("toUtf8(s)", "xxh3_128(toUtf8(s))", aggregate,
        aggregate + " AS \"distinctcount(s)\"", "\"distinctcount(s)\"")) {
      Expression overridden = CalciteSqlParser.compileToPinotQuery("SELECT " + key + " FROM t").getSelectList().get(0);
      Map<Expression, Expression> conflict = Map.of(overridden, RequestUtils.getLiteralExpression(0));
      for (boolean onOffline : List.of(true, false)) {
        for (boolean hybrid : List.of(true, false)) {
          Map<Expression, Expression> other = hybrid ? unrelated : null;
          PinotQuery query = CalciteSqlParser.compileToPinotQuery("SELECT count(distinct s) FROM t");
          PinotQuery original = query.deepCopy();
          BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema,
              onOffline ? conflict : other, onOffline ? other : conflict);
          assertEquals(query, original, key + ", offline=" + onOffline + ", hybrid=" + hybrid);
        }
      }
    }

    // An existing post-aggregation expression can also become an override key after replacing its child.
    String sql = "SELECT count(distinct s) + 1 FROM t";
    Expression newSum = CalciteSqlParser.compileToPinotQuery("SELECT " + aggregate + " + 1 FROM t")
        .getSelectList().get(0);
    PinotQuery query = CalciteSqlParser.compileToPinotQuery(sql);
    BaseSingleStageBrokerRequestHandler.handleXXH128DistinctCountOverride(query, schema, unrelated,
        Map.of(newSum, RequestUtils.getLiteralExpression(0)));
    assertEquals(query, CalciteSqlParser.compileToPinotQuery(sql));
  }

  @Test
  public void testApproximateFunctionOverride() {
    {
      String query = "SELECT DISTINCT_COUNT(col1) FROM myTable GROUP BY col2 HAVING DISTINCT_COUNT(col1) > 10 "
          + "ORDER BY DISTINCT_COUNT(col1) DESC";
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinctcountsmarthll");
      assertEquals(
          pinotQuery.getOrderByList().get(0).getFunctionCall().getOperands().get(0).getFunctionCall().getOperator(),
          "distinctcountsmarthll");
      assertEquals(
          pinotQuery.getHavingExpression().getFunctionCall().getOperands().get(0).getFunctionCall().getOperator(),
          "distinctcountsmarthll");

      query = "SELECT DISTINCT_COUNT_MV(col1) FROM myTable";
      pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinctcountsmarthll");

      query = "SELECT DISTINCT col1 FROM myTable";
      pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinct");

      query = "SELECT DISTINCT_COUNT_HLL(col1) FROM myTable";
      pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinctcounthll");

      query = "SELECT DISTINCT_COUNT_BITMAP(col1) FROM myTable";
      pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "distinctcountbitmap");
    }

    for (String query : Arrays.asList("SELECT PERCENTILE(col1, 95) FROM myTable",
        "SELECT PERCENTILE_MV(col1, 95) FROM myTable", "SELECT PERCENTILE95(col1) FROM myTable",
        "SELECT PERCENTILE95MV(col1) FROM myTable")) {
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "percentilesmarttdigest");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperands().get(1),
          RequestUtils.getLiteralExpression(95));
    }
    {
      String query = "SELECT PERCENTILE_TDIGEST(col1, 95) FROM myTable";
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "percentiletdigest");

      query = "SELECT PERCENTILE_EST(col1, 95) FROM myTable";
      pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "", "");
      assertEquals(pinotQuery.getSelectList().get(0).getFunctionCall().getOperator(), "percentileest");
    }
  }

  @Test
  public void testApproximateFunctionOverrideReportsWhetherItRewroteAnything() {
    PinotQuery rewritten = CalciteSqlParser.compileToPinotQuery("SELECT DISTINCT_COUNT(col1) FROM myTable");
    assertTrue(BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(rewritten, "", ""));

    PinotQuery untouched = CalciteSqlParser.compileToPinotQuery("SELECT SUM(col1) FROM myTable");
    assertFalse(BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(untouched, "", ""));

    // An already approximate variant is left alone, so the query keeps reporting exact results.
    PinotQuery approximate = CalciteSqlParser.compileToPinotQuery("SELECT PERCENTILE_TDIGEST(col1, 95) FROM myTable");
    assertFalse(BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(approximate, "", ""));
  }

  @Test
  public void testApproximateFunctionOverrideAppendsConfiguredParams() {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery("SELECT DISTINCT_COUNT(col1) FROM myTable");
    assertTrue(BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(pinotQuery, "threshold=10", ""));
    Function distinctCount = pinotQuery.getSelectList().get(0).getFunctionCall();
    assertEquals(distinctCount.getOperator(), "distinctcountsmarthll");
    assertEquals(distinctCount.getOperands().size(), 2);
    assertEquals(distinctCount.getOperands().get(1), RequestUtils.getLiteralExpression("threshold=10"));

    // The percentile parameters go after the percentile itself, whichever spelling the query used.
    for (String query : Arrays.asList("SELECT PERCENTILE(col1, 95) FROM myTable",
        "SELECT PERCENTILE95(col1) FROM myTable")) {
      PinotQuery percentileQuery = CalciteSqlParser.compileToPinotQuery(query);
      assertTrue(BaseSingleStageBrokerRequestHandler.handleApproximateFunctionOverride(percentileQuery, "",
          "threshold=20;compression=50"));
      Function percentile = percentileQuery.getSelectList().get(0).getFunctionCall();
      assertEquals(percentile.getOperator(), "percentilesmarttdigest");
      assertEquals(percentile.getOperands().size(), 3);
      assertEquals(percentile.getOperands().get(1), RequestUtils.getLiteralExpression(95));
      assertEquals(percentile.getOperands().get(2),
          RequestUtils.getLiteralExpression("threshold=20;compression=50"));
    }
  }
}
