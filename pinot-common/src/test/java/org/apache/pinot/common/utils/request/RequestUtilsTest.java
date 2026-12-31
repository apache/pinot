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
package org.apache.pinot.common.utils.request;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.request.RequestUtils.CrossTableFunction;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.UuidUtils;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.PinotSqlType;
import org.apache.pinot.sql.parsers.SqlCompilationException;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class RequestUtilsTest {

  @Test
  public void testIsGroovyFunction() {
    for (String name : List.of("groovy", "GROOVY", "gr_oovy")) {
      assertTrue(RequestUtils.isGroovyFunction(name), name);
    }
    for (String name : List.of("groovyx", "lookup", "")) {
      assertFalse(RequestUtils.isGroovyFunction(name), name);
    }
  }

  @Test
  public void testNullLiteralParsing() {
    SqlLiteral nullLiteral = SqlLiteral.createNull(SqlParserPos.ZERO);
    Expression nullExpr = RequestUtils.getLiteralExpression(nullLiteral);
    assertEquals(nullExpr.getType(), ExpressionType.LITERAL);
    assertTrue(nullExpr.getLiteral().getNullValue());
  }

  /// Pins the factory contract that `RequestUtils.getFunction` always returns a function whose
  /// operand list is mutable, even when the caller passes an immutable list. Downstream query
  /// rewriters and filter optimizers mutate operands in place; a regression here would resurface as
  /// an `UnsupportedOperationException` far from this factory (e.g. the broker RLS +
  /// expression-override path).
  @Test
  public void testGetFunctionReturnsMutableOperandList() {
    Expression a = RequestUtils.getLiteralExpression(1L);
    Expression b = RequestUtils.getLiteralExpression(2L);

    // List overload with a genuinely immutable input list must be defensively copied.
    Function fromList = RequestUtils.getFunction("and", List.of(a, b));
    fromList.getOperands().replaceAll(o -> o);
    fromList.getOperands().set(0, b);
    fromList.getOperands().add(a);
    assertEquals(fromList.getOperands().size(), 3);

    // Varargs and single-operand overloads delegate to the List overload and share the guarantee.
    Function fromVarargs = RequestUtils.getFunction("and", a, b);
    fromVarargs.getOperands().replaceAll(o -> o);
    fromVarargs.getOperands().add(b);
    assertEquals(fromVarargs.getOperands().size(), 3);

    Function fromSingle = RequestUtils.getFunction("not", a);
    fromSingle.getOperands().replaceAll(o -> o);
    fromSingle.getOperands().add(b);
    assertEquals(fromSingle.getOperands().size(), 2);
  }

  @Test
  public void testGetLiteralExpressionForPrimitiveLong() {
    Expression literalExpression = RequestUtils.getLiteralExpression(4500L);
    assertTrue(literalExpression.getLiteral().isSetLongValue());
    assertEquals(literalExpression.getLiteral().getLongValue(), 4500L);
  }

  @Test
  public void testGetLiteralForUuid() {
    UUID uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
    Literal literal = RequestUtils.getLiteral(uuid);

    assertTrue(literal.isSetBinaryValue());
    assertEquals(literal.getBinaryValue(), UuidUtils.toBytes(uuid));
  }

  @Test
  public void testUuidCastFoldsToBinaryLiteral() {
    UUID uuid = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
    Expression expression = CalciteSqlParser.compileToPinotQuery(
        "SELECT CAST('" + uuid + "' AS UUID) FROM myTable").getSelectList().get(0);

    assertTrue(expression.isSetLiteral());
    assertEquals(expression.getLiteral().getBinaryValue(), UuidUtils.toBytes(uuid));
  }

  @Test
  public void testBytesArrayLiteralRepresentations() {
    byte[][] expected = {{0}, {(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef}};
    Literal nativeLiteral = RequestUtils.getLiteral(expected);
    assertTrue(nativeLiteral.isSetBytesArrayValue());
    assertEquals(RequestUtils.getBytesArrayValue(nativeLiteral), expected);
    assertEquals(RequestUtils.getLiteralTypeAndValue(nativeLiteral).getLeft(), ColumnDataType.BYTES_ARRAY);
    assertEquals(RequestUtils.prettyPrint(nativeLiteral), "[X'00', X'deadbeef']");

    Expression expression = CalciteSqlParser.compileToPinotQuery(
        "SELECT ARRAY[X'00', X'DEADBEEF'] FROM myTable").getSelectList().get(0);
    assertTrue(expression.isSetLiteral());
    assertTrue(expression.getLiteral().isSetBytesArrayValue());
    assertEquals(RequestUtils.getBytesArrayValue(expression.getLiteral()), expected);

    expression = CalciteSqlParser.compileToPinotQuery(
        "SELECT ARRAY['\\x00'::bytea, CAST('\\xDEADBEEF' AS BYTEA)] FROM myTable").getSelectList().get(0);
    assertTrue(expression.isSetLiteral());
    assertTrue(expression.getLiteral().isSetBytesArrayValue());
    assertEquals(RequestUtils.getBytesArrayValue(expression.getLiteral()), expected);

    expression = CalciteSqlParser.compileToPinotQuery(
        "SELECT ARRAYS_OVERLAP(ARRAY[X'00', X'0102'], ARRAY[X'03', X'0102'])").getSelectList().get(0);
    assertTrue(expression.isSetLiteral());
    assertTrue(expression.getLiteral().getBoolValue());
  }

  /// The literal `INTERVAL '7' DAY` must not lose its unit and turn into the text `7`, which arithmetic then reads as
  /// 7 milliseconds.
  @Test
  public void testIntervalLiteralKeepsItsUnit() {
    Expression filter = CalciteSqlParser.compileToPinotQuery(
        "SELECT COUNT(*) FROM myTable WHERE ts < 1700000000000 + INTERVAL '7' DAY").getFilterExpression();
    assertEquals(filter.getFunctionCall().getOperands().get(1), RequestUtils.getLiteralExpression(1700604800000L));
  }

  @DataProvider(name = "intervalMillisProvider")
  public Object[][] intervalMillisProvider() {
    return new Object[][]{
        {"INTERVAL '306783378' WEEK", 306783378L * 604800000L},
        {"INTERVAL '-306783378' WEEK", -306783378L * 604800000L},
        {"INTERVAL '306783379' WEEK", 306783379L * 604800000L},
        {"INTERVAL -'306783379' WEEK", -306783379L * 604800000L},
        {"INTERVAL '2' WEEK", 1_209_600_000L},
        {"INTERVAL '7' DAY", 604_800_000L},
        {"INTERVAL '5' HOUR", 18_000_000L},
        {"INTERVAL '90' MINUTE", 5_400_000L},
        {"INTERVAL '600' SECOND", 600_000L},
        {"INTERVAL '7' DAYS", 604_800_000L},
        {"INTERVAL '100' DAY(3)", 8_640_000_000L},
        {"INTERVAL '2147483647' DAY", 185_542_587_100_800_000L},
        {"INTERVAL '0' DAY", 0L},
        // More than one unit
        {"INTERVAL '1 2' DAY TO HOUR", 93_600_000L},
        {"INTERVAL '1 02:03' DAY TO MINUTE", 93_780_000L},
        {"INTERVAL '1 02:03:04' DAY TO SECOND", 93_784_000L},
        {"INTERVAL '30:05' HOUR TO MINUTE", 108_300_000L},
        {"INTERVAL '30:05:06' HOUR TO SECOND", 108_306_000L},
        {"INTERVAL '90:05' MINUTE TO SECOND", 5_405_000L},
        // Fractions of a second, cut to milliseconds
        {"INTERVAL '0.001' SECOND", 1L},
        {"INTERVAL '1.5' SECOND", 1_500L},
        {"INTERVAL '1.002999' SECOND", 1_002L},
        {"INTERVAL '1 02:03:04.5' DAY TO SECOND", 93_784_500L},
        {"INTERVAL '90:05.06' MINUTE TO SECOND", 5_405_060L},
        // The sign can stand before the text, in the text or in both places
        {"INTERVAL -'7' DAY", -604_800_000L},
        {"INTERVAL '-7' DAY", -604_800_000L},
        {"INTERVAL -'-7' DAY", 604_800_000L},
        {"INTERVAL +'+7' DAY", 604_800_000L},
        {"INTERVAL '-1 02:03:04.5' DAY TO SECOND", -93_784_500L},
        {"INTERVAL -'0.25' SECOND", -250L}
    };
  }

  /// An interval from weeks to seconds is a LONG literal with its number of milliseconds. A small one is not an INT,
  /// which GROUP BY and ORDER BY would take for the position of a select expression.
  @Test(dataProvider = "intervalMillisProvider")
  public void testIntervalLiteralIsMillis(String interval, long millis) {
    assertEquals(CalciteSqlParser.compileToExpression(interval), RequestUtils.getLiteralExpression(millis));
  }

  @DataProvider(name = "invalidIntervalProvider")
  public Object[][] invalidIntervalProvider() {
    return new Object[][]{
        {"INTERVAL '1 day' DAY"},
        {"INTERVAL '1.5' DAY"},
        {"INTERVAL '1000' DAY(3)"},
        {"INTERVAL '25' HOUR TO MINUTE"},
        {"INTERVAL '1 24' DAY TO HOUR"},
        {"INTERVAL '1.0000001' SECOND"},
        {"INTERVAL '1.5' MONTH"},
        {"INTERVAL '0-12' YEAR TO MONTH"}
    };
  }

  /// The multi-stage engine rejects the same literals.
  @Test(dataProvider = "invalidIntervalProvider")
  public void testInvalidIntervalLiteral(String interval) {
    SqlCompilationException exception = expectThrows(SqlCompilationException.class,
        () -> CalciteSqlParser.compileToExpression("ts + " + interval));
    assertEquals(exception.getMessage(), "Invalid interval literal: " + interval);
  }

  @Test
  public void testParseQuery() {
    SqlNodeAndOptions result = RequestUtils.parseQuery("select foo from countries where bar > 1");
    assertTrue(result.getParseTimeNs() > 0);
    assertEquals(result.getSqlType(), PinotSqlType.DQL);
    assertEquals(result.getSqlNode().toSqlString((SqlDialect) null).toString(),
        "SELECT `foo`\n" + "FROM `countries`\n" + "WHERE `bar` > 1");
  }

  @Test
  public void testClientQueryOptionsRejectRowFilters() {
    RequestUtils.validateClientQueryOptions(Map.of("timeoutMs", "100"));
    QueryException exception = expectThrows(QueryException.class,
        () -> RequestUtils.validateClientQueryOptions(Map.of(CommonConstants.RLS_FILTERS, "")));
    assertEquals(exception.getErrorCode(), QueryErrorCode.QUERY_VALIDATION);
  }

  @DataProvider(name = "queryProvider")
  public Object[][] queryProvider() {
    return new Object[][] {
      {"select foo from countries where bar > 1", Set.of("countries")},
      {"select 1", null},
      {"SET useMultiStageEngine=true; SELECT table1.foo, table2.bar FROM "
              + "table1 JOIN table2 ON table1.id = table2.id LIMIT 10;", Set.of("table1", "table2")},
      {"SET useMultiStageEngine=true; SELECT foo, occurredAt, "
              + "LAG(occurredAt) OVER (PARTITION BY foo ORDER BY occurredAt) AS laggedAt FROM events",
          Set.of("events")}
    };
  }

  @Test(dataProvider = "queryProvider")
  public void testResolveTableNames(String query, Set<String> expectedSet) {
    SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions(query);
    Set<String> tableNames =
        RequestUtils.getTableNames(CalciteSqlParser.compileSqlNodeToPinotQuery(sqlNodeAndOptions.getSqlNode()));

    if (expectedSet == null) {
      assertNull(tableNames);
    } else {
      assertEquals(tableNames, expectedSet);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Alias helpers: isAliased / unwrapAlias / extractAliasOrIdentifierName
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testIsAliasedAliasedFunctionReturnsTrue() {
    Expression expr = aliased(sumOf("amount"), "total");
    assertTrue(RequestUtils.isAliased(expr));
  }

  @Test
  public void testIsAliasedBareIdentifierReturnsFalse() {
    Expression expr = RequestUtils.getIdentifierExpression("country");
    assertFalse(RequestUtils.isAliased(expr));
  }

  @Test
  public void testIsAliasedAggregationWithoutAsReturnsFalse() {
    // SUM(x) without AS — the operator is "sum", not "as".
    Expression expr = sumOf("amount");
    assertFalse(RequestUtils.isAliased(expr));
  }

  @Test
  public void testIsAliasedNullReturnsFalse() {
    assertFalse(RequestUtils.isAliased(null));
  }

  @Test
  public void testIsAliasedLiteralReturnsFalse() {
    Expression expr = RequestUtils.getLiteralExpression(42L);
    assertFalse(RequestUtils.isAliased(expr));
  }

  @Test
  public void testUnwrapAliasAliasedReturnsUnderlyingExpression() {
    Expression sum = sumOf("amount");
    Expression aliased = aliased(sum, "total");
    Expression unwrapped = RequestUtils.unwrapAlias(aliased);
    // Same Expression instance returned (we store it in operands, no copy).
    assertSame(unwrapped, sum);
  }

  @Test
  public void testUnwrapAliasBareIdentifierReturnsExpressionUnchanged() {
    Expression expr = RequestUtils.getIdentifierExpression("country");
    Expression unwrapped = RequestUtils.unwrapAlias(expr);
    assertSame(unwrapped, expr);
  }

  @Test
  public void testUnwrapAliasAggregationWithoutAsReturnsExpressionUnchanged() {
    Expression expr = sumOf("amount");
    Expression unwrapped = RequestUtils.unwrapAlias(expr);
    assertSame(unwrapped, expr);
  }

  @Test
  public void testExtractAliasOrIdentifierNameAliasedFunctionReturnsAliasName() {
    Expression expr = aliased(sumOf("amount"), "total");
    assertEquals(RequestUtils.extractAliasOrIdentifierName(expr), "total");
  }

  @Test
  public void testExtractAliasOrIdentifierNameBareIdentifierReturnsIdentifierName() {
    Expression expr = RequestUtils.getIdentifierExpression("country");
    assertEquals(RequestUtils.extractAliasOrIdentifierName(expr), "country");
  }

  @Test
  public void testExtractAliasOrIdentifierNameAggregationWithoutAsThrows() {
    Expression expr = sumOf("amount");
    assertThrows(IllegalStateException.class, () -> RequestUtils.extractAliasOrIdentifierName(expr));
  }

  @Test
  public void testExtractAliasOrIdentifierNameLiteralThrows() {
    Expression expr = RequestUtils.getLiteralExpression(42L);
    assertThrows(IllegalStateException.class, () -> RequestUtils.extractAliasOrIdentifierName(expr));
  }

  @Test
  public void testExtractAliasOrIdentifierNameAliasOperandNotIdentifierThrows() {
    // Construct a malformed `as` call whose alias operand is a literal — should throw.
    Function asFunc = new Function(SqlKind.AS.lowerName);
    asFunc.addToOperands(RequestUtils.getIdentifierExpression("amount"));
    asFunc.addToOperands(RequestUtils.getLiteralExpression(99L));
    Expression expr = new Expression(ExpressionType.FUNCTION);
    expr.setFunctionCall(asFunc);
    assertThrows(IllegalStateException.class, () -> RequestUtils.extractAliasOrIdentifierName(expr));
  }

  // ---------- helpers ----------

  @Test
  public void testIsCrossTableFunction() {
    assertSame(RequestUtils.getCrossTableFunction("lookup"), CrossTableFunction.LOOKUP);
    assertSame(RequestUtils.getCrossTableFunction("insubquery"), CrossTableFunction.IN_SUBQUERY);
    assertSame(RequestUtils.getCrossTableFunction("inpartitionedsubquery"), CrossTableFunction.IN_PARTITIONED_SUBQUERY);
    // The names the parser leaves on a compiled call, see RequestUtils.canonicalizeFunctionName()
    String[] spellings = {
        "LOOKUP", "look_Up", "IN_SUBQUERY", "inSubquery", "IN_PARTITIONED_SUBQUERY", "In_Partitioned_Sub_Query"
    };
    for (String spelling : spellings) {
      assertTrue(RequestUtils.isCrossTableFunction(RequestUtils.canonicalizeFunctionName(spelling)), spelling);
    }
    // The input must already be canonical: a name as written in a query is not matched
    assertFalse(RequestUtils.isCrossTableFunction("IN_SUBQUERY"));
    assertFalse(RequestUtils.isCrossTableFunction("inSubquery"));
    // Other functions, IN_ID_SET on a literal included
    String[] others = {"inidset", "idset", "lookups", "subquery", "inpartitionedsubquery2", "as", ""};
    for (String other : others) {
      assertFalse(RequestUtils.isCrossTableFunction(other), other);
    }
  }

  private static Expression sumOf(String column) {
    Function func = new Function("sum");
    func.setOperands(List.of(RequestUtils.getIdentifierExpression(column)));
    Expression expr = new Expression(ExpressionType.FUNCTION);
    expr.setFunctionCall(func);
    return expr;
  }

  private static Expression aliased(Expression expression, String alias) {
    Function asFunc = new Function(SqlKind.AS.lowerName);
    asFunc.addToOperands(expression);
    Expression aliasExpr = new Expression(ExpressionType.IDENTIFIER);
    aliasExpr.setIdentifier(new Identifier(alias));
    asFunc.addToOperands(aliasExpr);
    Expression result = new Expression(ExpressionType.FUNCTION);
    result.setFunctionCall(asFunc);
    return result;
  }
}
