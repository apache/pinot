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

import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.spi.data.BuiltInVirtualColumnDefinitions;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.rewriter.ExprMinMaxRewriter;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests [QueryNameRewriter] on a table `t` in [ColumnNameMode#ALIASES_OVERRIDE] whose columns `a` and `b` were
/// swapped (`a` is queried as `b` and `b` as `a`), whose column `user_id_7` is queried as `user.id`, and whose column
/// `c` has no aliases and is queried by its name.
public class QueryNameRewriterTest {
  private static final String TABLE = "t";

  private static final ColumnNameResolver SWAPPED = ColumnNameResolver.create(
      schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "b"), column("b", "a"), column("user_id_7", "user.id"),
          column("c")), true);

  @Test
  public void testSelectFilterGroupByOrderBy() {
    PinotQuery query = rewrite(SWAPPED,
        "SELECT b, \"user.id\", SUM(a) FROM t WHERE b > 1 GROUP BY b, \"user.id\" ORDER BY \"user.id\" LIMIT 10");

    // Bare columns and changed expressions keep the headers the query used
    assertEquals(query.getSelectList(), List.of(as(id("a"), "b"), as(id("user_id_7"), "user.id"),
        as(RequestUtils.getFunctionExpression("sum", id("b")), "sum(a)")));
    assertEquals(query.getFilterExpression().getFunctionCall().getOperands().get(0), id("a"));
    assertEquals(query.getGroupByList(), List.of(id("a"), id("user_id_7")));
    assertEquals(query.getOrderByList().get(0).getFunctionCall().getOperands().get(0), id("user_id_7"));
  }

  @Test
  public void testExistingAliasIsKept() {
    PinotQuery query = rewrite(SWAPPED, "SELECT b AS x FROM t");
    assertEquals(query.getSelectList(), List.of(as(id("a"), "x")));
  }

  @Test
  public void testSelectAliasReferences() {
    // The parser replaces the references to `x` and `s` with the aliased expressions themselves, so the clauses share
    // their objects. Each reference must still be renamed exactly once: twice would swap `a` and `b` back.
    PinotQuery query = rewrite(SWAPPED,
        "SELECT b AS x, SUM(a) AS s FROM t GROUP BY x HAVING s > 1 AND s < 10 ORDER BY x, s LIMIT 10");
    PinotQuery expected = CalciteSqlParser.compileToPinotQuery(
        "SELECT a AS x, SUM(b) AS s FROM t GROUP BY a HAVING SUM(b) > 1 AND SUM(b) < 10 ORDER BY a, SUM(b) LIMIT 10");
    assertEquals(query.getSelectList(), expected.getSelectList());
    assertEquals(query.getGroupByList(), expected.getGroupByList());
    assertEquals(query.getHavingExpression(), expected.getHavingExpression());
    assertEquals(query.getOrderByList(), expected.getOrderByList());

    // A select alias that is also a query name refers to the select item, as in the default mode
    query = rewrite(SWAPPED, "SELECT a AS b FROM t ORDER BY b");
    assertEquals(query.getSelectList(), List.of(as(id("b"), "b")));
    assertEquals(query.getOrderByList().get(0).getFunctionCall().getOperands().get(0), id("b"));
  }

  @Test
  public void testStarExpandsColumnsByDisplayName() {
    PinotQuery query = rewrite(SWAPPED, "SELECT * FROM t");
    // Sorted by display name; virtual columns are left out
    assertEquals(query.getSelectList(),
        List.of(as(id("b"), "a"), as(id("a"), "b"), id("c"), as(id("user_id_7"), "user.id")));
  }

  @Test
  public void testStarLeavesOutDollarDisplayNames() {
    // `old` is renamed to a `$` alias, so `*` leaves it out; `$raw` is renamed to `y`, so `*` lists it. A query can
    // still name `$dropped_7`.
    ColumnNameResolver resolver = ColumnNameResolver.create(
        schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("old", "$dropped_7"), column("$raw", "y")),
        true);
    assertEquals(rewrite(resolver, "SELECT * FROM t").getSelectList(),
        List.of(as(id("a"), "x"), as(id("$raw"), "y")));
    assertEquals(rewrite(resolver, "SELECT \"$dropped_7\" FROM t").getSelectList(),
        List.of(as(id("old"), "$dropped_7")));
  }

  @Test
  public void testColumnWithoutAliasesKeepsItsName() {
    PinotQuery query = rewrite(SWAPPED, "SELECT c, SUM(b) FROM t WHERE c > 1 GROUP BY c ORDER BY c");
    assertEquals(query.getSelectList(),
        List.of(id("c"), as(RequestUtils.getFunctionExpression("sum", id("a")), "sum(b)")));
    assertEquals(query.getFilterExpression().getFunctionCall().getOperands().get(0), id("c"));
    assertEquals(query.getGroupByList(), List.of(id("c")));
    // `C` matches ignoring case and is shown as spelled in the schema, which servers print without an alias
    assertEquals(rewrite(SWAPPED, "SELECT C FROM t").getSelectList(), List.of(id("c")));
  }

  @Test
  public void testNamesReplacedByAliasesAreUnknown() {
    assertUnknownColumn(SWAPPED, "SELECT user_id_7 FROM t", "user_id_7");
    assertUnknownColumn(SWAPPED, "SELECT b FROM t WHERE user_id_7 = 1", "user_id_7");
    assertUnknownColumn(SWAPPED, "SELECT missing FROM t", "missing");
  }

  @Test
  public void testVirtualColumnsResolve() {
    PinotQuery query = rewrite(SWAPPED, "SELECT $docId, b FROM t");
    assertEquals(query.getSelectList(), List.of(id("$docId"), as(id("a"), "b")));
  }

  @Test
  public void testCaseInsensitiveMatch() {
    // Headers use the query names as spelled in the schema
    PinotQuery query = rewrite(SWAPPED, "SELECT B, \"USER.ID\", SUM(t.A) FROM t GROUP BY B, \"USER.ID\"");
    assertEquals(query.getSelectList(), List.of(as(id("a"), "b"), as(id("user_id_7"), "user.id"),
        as(RequestUtils.getFunctionExpression("sum", id("b")), "sum(a)")));
  }

  @Test
  public void testDollarNamesNeverReachRenamedColumns() {
    // `$raw` is renamed to `y`, so its name must not be passed to the server either; `$kept` has no aliases
    ColumnNameResolver resolver = ColumnNameResolver.create(
        schema(ColumnNameMode.ALIASES_OVERRIDE, column("a", "x"), column("$raw", "y"), column("$kept")), true);
    assertUnknownColumn(resolver, "SELECT \"$raw\" FROM t", "$raw");
    assertUnknownColumn(resolver, "SELECT \"$RAW\" FROM t", "$RAW");
    assertEquals(rewrite(resolver, "SELECT \"$kept\", y FROM t").getSelectList(),
        List.of(id("$kept"), as(id("$raw"), "y")));
    // Virtual columns resolve, and other `$` names are left for the server as in the default mode
    assertEquals(rewrite(resolver, "SELECT $segmentName, $other FROM t").getSelectList(),
        List.of(id("$segmentName"), id("$other")));
  }

  @Test
  public void testAmbiguousName() {
    // Invalid schema (names differing only in case), as if stored without validation
    ColumnNameResolver resolver =
        ColumnNameResolver.create(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "Foo"), column("c", "foo")),
            true);
    assertEquals(rewrite(resolver, "SELECT Foo FROM t").getSelectList(), List.of(as(id("a"), "Foo")));
    BadQueryRequestException e =
        expectThrows(BadQueryRequestException.class, () -> rewrite(resolver, "SELECT FOO FROM t"));
    assertTrue(e.getMessage().contains("ambiguous"), e.getMessage());
  }

  @Test
  public void testTableNamePrefix() {
    PinotQuery query = rewrite(SWAPPED, "SELECT t.b FROM t WHERE t.a = 1");
    assertEquals(query.getSelectList(), List.of(as(id("a"), "b")));
    assertEquals(query.getFilterExpression().getFunctionCall().getOperands().get(0), id("b"));
  }

  @Test
  public void testWholeNameBeforeTableNamePrefix() {
    // `t.x` is a query name of its own, not column `x` of table `t`
    ColumnNameResolver resolver = ColumnNameResolver.create(
        schema(ColumnNameMode.ALIASES_OVERRIDE, column("c1", "t.x"), column("c2", "x")), true);
    PinotQuery query = rewrite(resolver, "SELECT \"t.x\", x FROM t");
    assertEquals(query.getSelectList(), List.of(as(id("c1"), "t.x"), as(id("c2"), "x")));
  }

  @Test
  public void testDistinct() {
    PinotQuery query = rewrite(SWAPPED, "SELECT DISTINCT b, \"user.id\" FROM t");
    assertEquals(query.getSelectList(), List.of(
        RequestUtils.getFunctionExpression("distinct", as(id("a"), "b"), as(id("user_id_7"), "user.id"))));
  }

  @Test
  public void testLookupFactJoinKey() {
    PinotQuery query = rewrite(SWAPPED, "SELECT LOOKUP('dimTable', 'b', 'a', b) AS v FROM t");
    List<Expression> operands = query.getSelectList().get(0).getFunctionCall().getOperands().get(0)
        .getFunctionCall().getOperands();
    // Only the fact-side join key is a column of `t`
    assertEquals(operands.get(1), RequestUtils.getLiteralExpression("b"));
    assertEquals(operands.get(2), RequestUtils.getLiteralExpression("a"));
    assertEquals(operands.get(3), id("a"));
  }

  @Test
  public void testSkipIndexes() {
    PinotQuery query = rewrite(SWAPPED, "SET skipIndexes='b=inverted,range&user.id=sorted'; SELECT b FROM t");
    assertEquals(query.getQueryOptions().get(QueryOptionKey.SKIP_INDEXES), "a=inverted,range&user_id_7=sorted");
    assertUnknownColumn(SWAPPED, "SET skipIndexes='user_id_7=inverted'; SELECT b FROM t", "user_id_7");
  }

  @Test
  public void testDetectsUnsupportedFunctions() {
    assertEquals(unsupportedFunction(
        "SELECT b FROM t WHERE b > 1 AND IN_PARTITIONED_SUBQUERY(b, 'SELECT ID_SET(c) FROM t') = 1"),
        "IN_PARTITIONED_SUBQUERY");
    assertEquals(unsupportedFunction(
        "SELECT DISTINCTCOUNTTHETASKETCH(c, '', 'b = 1', 'SET_UNION($1)') FROM t"), "DISTINCTCOUNTTHETASKETCH");
    assertEquals(unsupportedFunction(
        "SELECT b, distinct_count_raw_theta_sketch(c, '', 'b = 1', '$1') FROM t GROUP BY b"),
        "DISTINCTCOUNTRAWTHETASKETCH");
    assertEquals(unsupportedFunction(
        "SELECT b FROM t GROUP BY b HAVING distinctCountThetaSketch(c) > 1"), "DISTINCTCOUNTTHETASKETCH");
    assertNull(
        unsupportedFunction("SELECT b FROM t WHERE IN_SUBQUERY(b, 'SELECT ID_SET(a) FROM t') = 1"));
    assertNull(unsupportedFunction(
        "SELECT b, COUNT(*) FROM t GROUP BY b HAVING COUNT(*) > 1 ORDER BY b"));

    // EXPR_MIN and EXPR_MAX as written, and as the broker's query rewriter turns them into parent and child
    // aggregations
    assertEquals(unsupportedFunction("SELECT b, EXPR_MIN(c, b) FROM t GROUP BY b"), "EXPR_MIN");
    assertEquals(unsupportedFunction("SELECT expr_max(c, b) FROM t"), "EXPR_MAX");
    PinotQuery rewritten = new ExprMinMaxRewriter().rewrite(
        CalciteSqlParser.compileToPinotQuery("SELECT b, EXPR_MAX(c, b) FROM t GROUP BY b"));
    assertEquals(QueryNameRewriter.getUnsupportedFunction(rewritten), "EXPR_MAX");
  }

  @Nullable
  private static String unsupportedFunction(String query) {
    return QueryNameRewriter.getUnsupportedFunction(CalciteSqlParser.compileToPinotQuery(query));
  }

  @Test
  public void testNameAndAliasesKeepsNameHeaders() {
    ColumnNameResolver resolver =
        ColumnNameResolver.create(schema(ColumnNameMode.NAME_AND_ALIASES, column("a", "x")), true);
    // References by physical name get the same headers as in the default mode, whatever their case or table prefix
    assertEquals(rewrite(resolver, "SELECT a, x, A FROM t").getSelectList(),
        List.of(id("a"), as(id("a"), "x"), id("a")));
    assertEquals(rewrite(resolver, "SELECT SUM(t.A), SUM(X) FROM t").getSelectList(),
        List.of(RequestUtils.getFunctionExpression("sum", id("a")),
            as(RequestUtils.getFunctionExpression("sum", id("a")), "sum(x)")));
  }

  private static PinotQuery rewrite(ColumnNameResolver resolver, String sql) {
    PinotQuery query = CalciteSqlParser.compileToPinotQuery(sql);
    QueryNameRewriter.rewrite(TABLE, query, resolver);
    return query;
  }

  private static void assertUnknownColumn(ColumnNameResolver resolver, String sql, String columnName) {
    BadQueryRequestException e = expectThrows(BadQueryRequestException.class, () -> rewrite(resolver, sql));
    assertTrue(e.getMessage().contains("Unknown columnName '" + columnName + "'"), e.getMessage());
  }

  private static Expression id(String name) {
    return RequestUtils.getIdentifierExpression(name);
  }

  private static Expression as(Expression expression, String alias) {
    return RequestUtils.getFunctionExpression("as", expression, id(alias));
  }

  private static DimensionFieldSpec column(String name, String... aliases) {
    DimensionFieldSpec fieldSpec = new DimensionFieldSpec(name, DataType.INT, true);
    fieldSpec.setAliases(List.of(aliases));
    return fieldSpec;
  }

  /// Builds a schema with the built-in virtual columns, as the table cache sees it.
  private static Schema schema(ColumnNameMode mode, FieldSpec... fieldSpecs) {
    Schema schema = new Schema();
    schema.setSchemaName(TABLE);
    schema.setColumnNameMode(mode);
    for (FieldSpec fieldSpec : fieldSpecs) {
      schema.addField(fieldSpec);
    }
    BuiltInVirtualColumnDefinitions.addToSchema(schema);
    return schema;
  }
}
