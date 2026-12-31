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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.RoutingTable;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.query.QueryEnvironment.CompiledQuery;
import org.apache.pinot.query.planner.PlannerUtils;
import org.apache.pinot.query.planner.logical.RelToPlanNodeConverter;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.BaseMailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.BasePlanNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxMergeReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.SetOpNode;
import org.apache.pinot.query.planner.plannode.SortNode;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Ignore;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.*;


public class QueryCompilationTest extends QueryEnvironmentTestBase {

  @Test(dataProvider = "testQueryLogicalPlanDataProvider")
  public void testQueryPlanExplainLogical(String query, String digest) {
    testQueryPlanExplain(query, digest);
  }

  private void testQueryPlanExplain(String query, String digest) {
    long requestId = RANDOM_REQUEST_ID_GEN.nextLong();
    String explainedPlan = _queryEnvironment.explainQuery(query, requestId);
    assertEquals(explainedPlan, digest);
  }

  @Test(dataProvider = "testQueryDataProvider")
  public void testQueryPlanWithoutException(String query) {
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    assertNotNull(dispatchableSubPlan);
  }

  @Test
  public void testFastJsonExtractScalarTypeInference() {
    RelDataType rowType = _queryEnvironment.compile(
            "SELECT JSON_EXTRACT_SCALAR_FAST(hexToBytes(col1), '$.foo', 'BIG_DECIMAL'), "
                + "JSON_EXTRACT_SCALAR(col1, '$.foo', 'LONG', -1), "
                + "JSON_EXTRACT_SCALAR_FAST(col1, '$.foo', 'BOOLEAN', FALSE), "
                + "JSON_EXTRACT_SCALAR_FIRST_MATCH(col1, '$.foo', 'LONG', -1), "
                + "JSON_EXTRACT_SCALAR_FAST(col1, '$.foo', 'DOUBLE_ARRAY'), "
                + "JSON_EXTRACT_SCALAR_FIRST_MATCH(col1, '$.foo', 'BIG_DECIMAL_ARRAY'), "
                + "JSON_EXTRACT_SCALAR_FAST(col1, '$.foo', 'BOOLEAN_ARRAY'), "
                + "JSON_EXTRACT_SCALAR_FIRST_MATCH(col1, '$.foo', 'TIMESTAMP_ARRAY'), "
                + "JSON_EXTRACT_SCALAR_FAST(col1, '$.foo', 'JSON') FROM a")
        .getRelRoot().validatedRowType;
    assertEquals(rowType.getFieldList().get(0).getType().getSqlTypeName(), SqlTypeName.DECIMAL);
    assertEquals(rowType.getFieldList().get(1).getType().getSqlTypeName(), SqlTypeName.BIGINT);
    assertEquals(rowType.getFieldList().get(2).getType().getSqlTypeName(), SqlTypeName.BOOLEAN);
    assertEquals(rowType.getFieldList().get(3).getType().getSqlTypeName(), SqlTypeName.BIGINT);
    RelDataType arrayType = rowType.getFieldList().get(4).getType();
    assertEquals(arrayType.getSqlTypeName(), SqlTypeName.ARRAY);
    assertEquals(arrayType.getComponentType().getSqlTypeName(), SqlTypeName.DOUBLE);
    arrayType = rowType.getFieldList().get(5).getType();
    assertEquals(arrayType.getSqlTypeName(), SqlTypeName.ARRAY);
    assertEquals(arrayType.getComponentType().getSqlTypeName(), SqlTypeName.DECIMAL);
    arrayType = rowType.getFieldList().get(6).getType();
    assertEquals(arrayType.getSqlTypeName(), SqlTypeName.ARRAY);
    assertEquals(arrayType.getComponentType().getSqlTypeName(), SqlTypeName.BOOLEAN);
    arrayType = rowType.getFieldList().get(7).getType();
    assertEquals(arrayType.getSqlTypeName(), SqlTypeName.ARRAY);
    assertEquals(arrayType.getComponentType().getSqlTypeName(), SqlTypeName.TIMESTAMP);
    assertEquals(rowType.getFieldList().get(8).getType().getSqlTypeName(), SqlTypeName.VARCHAR);

    // A non-literal resultsType or defaultValue is rejected during validation. jsonPath is deliberately not in this
    // list -- see testJsonExtractScalarAcceptsFoldableJsonPath.
    List<String> invalidQueries = List.of(
        "SELECT JSON_EXTRACT_SCALAR_FAST(col1, '$.foo', 'LONG', col3) FROM a",
        "SELECT JSON_EXTRACT_SCALAR_FIRST_MATCH(col1, '$.foo', col2, -1) FROM a");
    for (String invalidQuery : invalidQueries) {
      Throwable invalidOperand = expectThrows(RuntimeException.class, () -> _queryEnvironment.compile(invalidQuery));
      assertTrue(Throwables.getStackTraceAsString(invalidOperand).contains("Cannot apply 'JSONEXTRACTSCALAR"),
          "Unexpected failure for " + invalidQuery + ": " + Throwables.getStackTraceAsString(invalidOperand));
    }
  }

  @Test
  public void testUuidPolymorphicInputTypeInference() {
    String[] functions =
        {"IS_UUID", "TO_UUID", "UUID_TO_STRING", "UUID_TO_BYTES", "UUID_VERSION", "UUID_TIMESTAMP"};
    SqlTypeName[] returnTypes = {
        SqlTypeName.BOOLEAN, SqlTypeName.UUID, SqlTypeName.VARCHAR, SqlTypeName.VARBINARY, SqlTypeName.INTEGER,
        SqlTypeName.BIGINT
    };
    String[] inputs = {"col1", "UUID_TO_BYTES(col1)", "TO_UUID(col1)"};
    List<String> projections = new ArrayList<>();
    for (String function : functions) {
      for (String input : inputs) {
        projections.add(function + "(" + input + ")");
      }
    }

    RelDataType rowType = _queryEnvironment.compile("SELECT " + String.join(", ", projections) + " FROM a")
        .getRelRoot().validatedRowType;
    for (int functionIndex = 0; functionIndex < functions.length; functionIndex++) {
      for (int inputIndex = 0; inputIndex < inputs.length; inputIndex++) {
        int fieldIndex = functionIndex * inputs.length + inputIndex;
        assertEquals(rowType.getFieldList().get(fieldIndex).getType().getSqlTypeName(), returnTypes[functionIndex],
            functions[functionIndex] + " should accept " + inputs[inputIndex]);
      }
    }
  }

  @Test
  public void testPostgreSqlByteaLiteralTypeInference() {
    RelDataType rowType = _queryEnvironment.compile(
            "SELECT '\\x0102'::bytea, ARRAY['\\x00'::bytea, CAST('\\x0102' AS BYTEA)] FROM a")
        .getRelRoot().validatedRowType;
    assertEquals(rowType.getFieldList().get(0).getType().getSqlTypeName(), SqlTypeName.BINARY);
    RelDataType arrayType = rowType.getFieldList().get(1).getType();
    assertEquals(arrayType.getSqlTypeName(), SqlTypeName.ARRAY);
    assertEquals(arrayType.getComponentType().getSqlTypeName(), SqlTypeName.VARBINARY);
  }

  /// A bytea constant must not change which plan EXPLAIN returns. Rewriting it used to rebuild the statement node, so
  /// `EXPLAIN IMPLEMENTATION PLAN` lost its physical-plan marker and silently returned the logical plan instead.
  @Test
  public void testPostgreSqlByteaLiteralKeepsPhysicalExplain() {
    long requestId = RANDOM_REQUEST_ID_GEN.nextLong();
    String expected =
        _queryEnvironment.explainQuery("EXPLAIN IMPLEMENTATION PLAN FOR SELECT col1, X'01' FROM a", requestId);
    assertTrue(expected.contains("MAIL_RECEIVE"), expected);
    for (String bytea : List.of("'\\x01'::bytea", "CAST('\\x01' AS BYTEA)")) {
      String explain = _queryEnvironment.explainQuery(
          "EXPLAIN IMPLEMENTATION PLAN FOR SELECT col1, " + bytea + " FROM a", requestId);
      assertEquals(explain, expected, bytea);
    }
  }

  /// `jsonPath` must resolve to a literal, but the operand type checker deliberately does not demand a literal
  /// `SqlNode` in that position: operand checking runs before `PinotEvaluateLiteralRule` folds constant
  /// expressions, so an argument such as `CONCAT('$.', 'foo')` folds to a literal and plans and executes
  /// correctly. Requiring [org.apache.calcite.sql.type.OperandTypes#LITERAL] there would reject these queries,
  /// which plan and execute successfully on master. Regression guard for all JSON scalar transforms, which
  /// share one operand checker; `QueryRunnerTest#provideTestSqlWithExecutionException` covers the end-to-end half,
  /// asserting that a folded path is actually applied on the leaf stage.
  ///
  /// `resultsType` is checked separately in [#testFastJsonExtractScalarTypeInference], since it must stay a literal
  /// for return-type inference to see it.
  @Test
  public void testJsonExtractScalarAcceptsFoldableJsonPath() {
    List<String> functions = List.of("JSON_EXTRACT_SCALAR", "JSON_EXTRACT_SCALAR_FAST",
        "JSON_EXTRACT_SCALAR_FIRST_MATCH", "JSON_EXTRACT_SCALAR_FORY");
    for (String function : functions) {
      for (String path : List.of("CONCAT('$.', 'foo')", "CAST('$.foo' AS VARCHAR)", "UPPER('$.foo')")) {
        String query = "SELECT " + function + "(col1, " + path + ", 'INT') FROM a";
        // The return type must still come from the literal resultsType rather than falling back to VARCHAR.
        assertEquals(_queryEnvironment.compile(query).getRelRoot().validatedRowType.getFieldList().get(0).getType()
            .getSqlTypeName(), SqlTypeName.INTEGER, query);
      }
    }
  }

  /// All-literal `jsonExtractScalar` is deterministic, so `PinotEvaluateLiteralRule` folds it. The
  /// folder must accept INTEGER-as-BOOLEAN and primitive arrays (`int[]`, `long[]`, `float[]`).
  /// Column-input queries do not exercise this path.
  @Test
  public void testJsonExtractScalarAllLiteralFolds() {
    List<String> queries = List.of(
        "SELECT jsonExtractScalar('{\"v\":true}', '$.v', 'BOOLEAN') FROM a",
        "SELECT jsonExtractScalar('{\"v\":[1,2]}', '$.v', 'INT_ARRAY') FROM a",
        "SELECT jsonExtractScalar('{\"v\":[1,2]}', '$.v', 'LONG_ARRAY') FROM a",
        "SELECT jsonExtractScalar('{\"v\":[1.5,2.5]}', '$.v', 'FLOAT_ARRAY') FROM a",
        "SELECT jsonExtractScalar('{\"v\":[1.5,2.5]}', '$.v', 'DOUBLE_ARRAY') FROM a",
        "SELECT jsonExtractScalar('{\"v\":[true,false]}', '$.v', 'BOOLEAN_ARRAY') FROM a",
        "SELECT arraySum(jsonExtractScalar('{\"v\":[true,false]}', '$.v', 'BOOLEAN_ARRAY')) FROM a",
        "SELECT jsonExtractScalar('{\"v\":[1514805173000]}', '$.v', 'TIMESTAMP_ARRAY') FROM a",
        "SELECT jsonExtractScalar('{\"v\":null}', '$.v', 'INT', 7) FROM a"
    );
    for (String query : queries) {
      try (CompiledQuery compiledQuery = _queryEnvironment.compile(query)) {
        assertNotNull(compiledQuery.planQuery(0).getQueryPlan(), query);
      }
      String explain = explainCompiledQuery("EXPLAIN PLAN FOR " + query, RANDOM_REQUEST_ID_GEN.nextLong());
      assertFalse(explain.toUpperCase().contains("JSONEXTRACTSCALAR"),
          "all-literal call must fold away the function, but plan still has it: " + explain);
    }
    String booleanExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":true}', '$.v', 'BOOLEAN') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(booleanExplain.contains("true"), booleanExplain);
    String arrayExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[1,2]}', '$.v', 'INT_ARRAY') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(arrayExplain.contains("1") && arrayExplain.contains("2"), arrayExplain);
    String longArrayExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[9007199254740993]}', '$.v', 'LONG_ARRAY') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(longArrayExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), longArrayExplain);
    assertTrue(longArrayExplain.contains("9007199254740993"), longArrayExplain);
    String floatArrayExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[1.5]}', '$.v', 'FLOAT_ARRAY') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(floatArrayExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), floatArrayExplain);
    assertTrue(floatArrayExplain.contains("1.5"), floatArrayExplain);
    String booleanArrayExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[true,false]}', '$.v', 'BOOLEAN_ARRAY') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(booleanArrayExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), booleanArrayExplain);
    assertTrue(booleanArrayExplain.contains("true") && booleanArrayExplain.contains("false"), booleanArrayExplain);
    String timestampArrayExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[1514805173000]}', '$.v', 'TIMESTAMP_ARRAY') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(timestampArrayExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), timestampArrayExplain);
    assertTrue(timestampArrayExplain.contains("2018-01-01 11:12:53"), timestampArrayExplain);
    String defaultExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":null}', '$.v', 'INT', 7) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(defaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), defaultExplain);
    assertTrue(defaultExplain.contains("[7]"), defaultExplain);
    String nullDefaultExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":null}', '$.v', 'INT', NULL) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(nullDefaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), nullDefaultExplain);

    String emptyArrayQuery = "SELECT jsonExtractScalar('{}', '$.missing', 'INT_ARRAY') FROM a";
    try (CompiledQuery compiledQuery = _queryEnvironment.compile(emptyArrayQuery)) {
      assertNotNull(compiledQuery.planQuery(0).getQueryPlan());
    }
    String emptyArrayExplain = explainCompiledQuery("EXPLAIN PLAN FOR " + emptyArrayQuery,
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(emptyArrayExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), emptyArrayExplain);

    String timestampDefaultExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{}', '$.missing', 'STRING', "
            + "TIMESTAMP '2018-01-01 11:12:53') FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(timestampDefaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), timestampDefaultExplain);
    assertTrue(timestampDefaultExplain.contains("2018-01-01 11:12:53"), timestampDefaultExplain);
    assertFalse(timestampDefaultExplain.contains("1514805173000"), timestampDefaultExplain);

    for (String[] testCase : new String[][]{
        {"DATE '2024-02-29'", "2024-02-29"},
        {"TIME '11:12:53'", "11:12:53"},
        {"UUID '123e4567-e89b-12d3-a456-426614174000'", "123e4567-e89b-12d3-a456-426614174000"}
    }) {
      String canonicalDefaultExplain = explainCompiledQuery(
          "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{}', '$.missing', 'STRING', " + testCase[0] + ") FROM a",
          RANDOM_REQUEST_ID_GEN.nextLong());
      assertFalse(canonicalDefaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), canonicalDefaultExplain);
      assertTrue(canonicalDefaultExplain.contains(testCase[1]), canonicalDefaultExplain);
    }

    String decimalDefaultExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{}', '$.missing', 'LONG', 9007199254740993.0) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(decimalDefaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), decimalDefaultExplain);
    assertTrue(decimalDefaultExplain.contains("9007199254740992"), decimalDefaultExplain);
    assertFalse(decimalDefaultExplain.contains("9007199254740993"), decimalDefaultExplain);

    String decimalArrayDefaultExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar('{\"v\":[null]}', '$.v', 'LONG_ARRAY', "
            + "9007199254740993.0) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(decimalArrayDefaultExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), decimalArrayDefaultExplain);
    assertTrue(decimalArrayDefaultExplain.contains("9007199254740992"), decimalArrayDefaultExplain);
    assertFalse(decimalArrayDefaultExplain.contains("9007199254740993"), decimalArrayDefaultExplain);

    String nullInputExplain = explainCompiledQuery(
        "EXPLAIN PLAN FOR SELECT jsonExtractScalar(CAST(NULL AS VARCHAR), '$.missing', 'INT', 7) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(nullInputExplain.toUpperCase().contains("JSONEXTRACTSCALAR"), nullInputExplain);
  }

  private String explainCompiledQuery(String query, long requestId) {
    try (CompiledQuery compiledQuery = _queryEnvironment.compile(query)) {
      return compiledQuery.explain(requestId, null).getExplainPlan();
    }
  }

  @Test
  public void testPolymorphicArithmeticScalarFunctionsPlanQuery() {
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT abs(col3), negate(col7), least(col4, col4), greatest(col4, col4), positiveModulo(col3, col6), "
            + "moduloOrZero(col4, col4) FROM a");
    assertNotNull(dispatchableSubPlan);
  }

  /// A fractional `DECIMAL` operand of a polymorphic arithmetic function is typed by Pinot's own decimal mapping, the
  /// one the runtime uses to pick the implementation. A decimal literal such as `1.0` is `DECIMAL(2, 1)`, which Pinot
  /// runs as `DOUBLE`, so `greatest(doubleExpr, 1.0)` runs `doubleGreatest` and must be typed `DOUBLE`, not
  /// `BIG_DECIMAL`.
  /// A scale-zero `DECIMAL` operand keeps the `DECIMAL` result.
  @Test(dataProvider = "polymorphicArithmeticDecimalOperandDataProvider")
  public void testPolymorphicArithmeticScalarFunctionDecimalOperandType(String expression,
      ColumnDataType expectedType) {
    try (CompiledQuery compiledQuery = _queryEnvironment.compile("SELECT " + expression + " FROM a")) {
      RelDataType resultType = compiledQuery.getRelRoot().validatedRowType.getFieldList().get(0).getType();
      assertEquals(RelToPlanNodeConverter.convertToColumnDataType(resultType), expectedType, expression);
    }
  }

  @DataProvider
  public Object[][] polymorphicArithmeticDecimalOperandDataProvider() {
    // col3 is INT, col4 is BIG_DECIMAL and col7 is LONG.
    return new Object[][]{
        {"greatest(CAST(col3 AS DOUBLE), 1.0)", ColumnDataType.DOUBLE},
        {"least(CAST(col3 AS DOUBLE), 1.0)", ColumnDataType.DOUBLE},
        {"greatest(col3, 1.5)", ColumnDataType.DOUBLE},
        {"moduloOrZero(col7, 2.5)", ColumnDataType.DOUBLE},
        {"positiveModulo(col3, 2.5)", ColumnDataType.DOUBLE},
        {"negate(col3 * 1.5)", ColumnDataType.DOUBLE},
        // A scale-zero decimal keeps the DECIMAL result, so that the enclosing arithmetic keeps decimal semantics.
        {"greatest(col3, CAST(2 AS DECIMAL(5, 0)))", ColumnDataType.BIG_DECIMAL},
        {"greatest(col7, CAST(2 AS DECIMAL(20, 0)))", ColumnDataType.BIG_DECIMAL},
        {"greatest(CAST(col3 AS REAL), CAST(2 AS DECIMAL(8, 0)))", ColumnDataType.BIG_DECIMAL},
        // A real BIG_DECIMAL operand keeps the BIG_DECIMAL result.
        {"greatest(col4, 1.0)", ColumnDataType.BIG_DECIMAL},
        {"greatest(CAST(col3 AS DOUBLE), CAST(col7 AS DECIMAL(40, 0)))", ColumnDataType.BIG_DECIMAL},
        {"greatest(CAST(col3 AS DOUBLE), CAST(col7 AS DECIMAL(35, 2)))", ColumnDataType.BIG_DECIMAL},
        {"negate(col4)", ColumnDataType.BIG_DECIMAL}
    };
  }

  @Test
  public void testFilteredMinMaxAggregateNullability() {
    // A grouped MIN/MAX with a FILTER can observe an empty group, so its result must be nullable. Calcite 1.42 signals
    // this via SqlOperatorBinding.hasEmptyGroup() (set by SqlFilterOperator at validation time), which
    // PinotMinMaxReturnTypeInference must honor. Assert the validated RelDataType nullability directly rather than
    // relying on the downstream Project.isValid check (a JVM `assert`, disabled when tests run without -ea, so a
    // compile-only smoke test would pass vacuously): the filtered MIN/MAX output fields must be nullable, while a
    // plain grouped MIN/MAX over the non-null metric col3 must NOT be -- the negative control proving it is the
    // FILTER (hasEmptyGroup) that drives nullability, not something making every MIN/MAX nullable.
    RelDataType filtered = _queryEnvironment.compile(
            "SELECT col1, MIN(col3) FILTER (WHERE col3 > 0), MAX(col3) FILTER (WHERE col3 > 0) FROM a GROUP BY col1")
        .getRelRoot().validatedRowType;
    assertTrue(filtered.getFieldList().get(1).getType().isNullable(), "filtered MIN must be nullable");
    assertTrue(filtered.getFieldList().get(2).getType().isNullable(), "filtered MAX must be nullable");

    RelDataType plain = _queryEnvironment.compile("SELECT col1, MIN(col3), MAX(col3) FROM a GROUP BY col1")
        .getRelRoot().validatedRowType;
    assertFalse(plain.getFieldList().get(1).getType().isNullable(), "plain grouped MIN must not be nullable");
    assertFalse(plain.getFieldList().get(2).getType().isNullable(), "plain grouped MAX must not be nullable");
  }

  @Test
  public void testCorrelatedSubqueryDecorrelationNullability() {
    // CALCITE-7379: decorrelating a scalar correlated sub-query feeding an aggregate changes the nullability of the
    // output row type, which Calcite 1.42's stock RelDecorrelator still rejects with a Litmus.THROW assertion.
    // PinotRelDecorrelator downgrades that (nullability-only) divergence to a warning so the query compiles. This
    // query throws "Failed to decorrelate query" if PinotRelDecorrelator is reverted to stock
    // RelDecorrelator.decorrelateQuery.
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT a.col1, newb.sum_col3 FROM a JOIN LATERAL "
            + "(SELECT SUM(col3) AS sum_col3 FROM b WHERE col2 = a.col2) AS newb ON TRUE");
    assertNotNull(dispatchableSubPlan);
  }

  @Test
  public void testUnsignedTypeCastIsAccepted() {
    // Calcite 1.42 (CALCITE-1466) parses unsigned integer types under BABEL conformance, producing SqlTypeName.U*.
    // The representable ones (TINYINT/SMALLINT/INTEGER UNSIGNED) are ACCEPTED and reach the converter via real SQL
    // (i.e. the U* switch arms in (P)RelToPlanNodeConverter.convertToColumnDataType are not dead code). The U* ->
    // signed ColumnDataType mapping itself is pinned by the unit tests in RelToPlanNodeConverterTest /
    // PRelToPlanNodeConverterTest. BIGINT UNSIGNED (UBIGINT) is instead rejected -- see
    // testUnsignedBigintCastIsRejected.
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT CAST(col3 AS INTEGER UNSIGNED), CAST(col3 AS SMALLINT UNSIGNED), "
            + "CAST(col3 AS TINYINT UNSIGNED) FROM a");
    assertNotNull(dispatchableSubPlan);
  }

  @Test
  public void testUnsignedBigintCastIsRejected() {
    // BIGINT UNSIGNED (UBIGINT, 0..2^64-1) has no signed Pinot type wide enough to hold its full range, so it must be
    // rejected at planning rather than silently wrapping values above Long.MAX_VALUE (CALCITE-1466). The representable
    // unsigned types remain accepted (see testUnsignedTypeCastIsAccepted).
    // Both the column-cast path (reaches convertToColumnDataType directly) and the literal-cast path (reaches it via
    // the PinotEvaluateLiteralRule constant-folding path) must be rejected -- and assert the dedicated message so an
    // unrelated planning failure cannot make this pass.
    List<String> rejected = List.of(
        "SELECT CAST(col3 AS BIGINT UNSIGNED) FROM a", "SELECT CAST(5 AS BIGINT UNSIGNED) FROM a");
    for (String sql : rejected) {
      Throwable thrown = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(sql));
      assertTrue(Throwables.getStackTraceAsString(thrown).contains("unsigned 64-bit range"),
          "expected the UBIGINT-rejection error for: " + sql + ", but got: " + thrown);
    }
  }

  @Test
  public void testGroupingSetsSupportedInMultiStage() {
    /// GROUP BY GROUPING SETS / ROLLUP / CUBE plan successfully in the multi-stage engine: the per-set expansion is
    /// pushed down to the single-stage leaf. They must not throw, nor silently collapse to a plain GROUP BY (which
    /// would drop the subtotal/grand-total rows). GROUPING() / GROUPING_ID() and the explicit GROUPING SETS tuple
    /// syntax are included.
    List<String> queries = List.of(
        "SELECT col1, SUM(col3) FROM a GROUP BY ROLLUP(col1)",
        "SELECT col1, col2, SUM(col3) FROM a GROUP BY CUBE(col1, col2)",
        "SELECT col1, col2, SUM(col3) FROM a GROUP BY GROUPING SETS ((col1), (col2))",
        "SELECT col1, col2, SUM(col3) FROM a GROUP BY GROUPING SETS ((col1, col2), (col1), ())",
        "SELECT col1, GROUPING(col1), GROUPING_ID(col1, col2), SUM(col3) FROM a GROUP BY ROLLUP(col1, col2)");
    for (String sql : queries) {
      assertNotNull(_queryEnvironment.planQuery(sql), "expected a multi-stage plan for: " + sql);
    }
  }

  @Test
  public void testGroupingSetsRejectionsInMultiStage() {
    /// Combinations the multi-stage planners reject explicitly (instead of producing broken plans or silently
    /// wrong results): too many expanded sets (CUBE blow-up past the 4096 cap), WITHIN GROUP ordered aggregates
    /// under a grouping set, aggregate hints with grouping sets, aggregation-free grouping sets (GROUPING() is
    /// not an aggregation), and GROUPING() with a plain GROUP BY.
    StringBuilder cubeColumns = new StringBuilder("col1, col2");
    for (int i = 0; i < 11; i++) {
      cubeColumns.append(", col3 + ").append(i);
    }
    /// Each query must be rejected for its OWN reason, so assert on the error message (not just that some
    /// RuntimeException is thrown) — otherwise an unrelated failure would pass vacuously.
    Map<String, String> queryToExpectedMessage = new LinkedHashMap<>();
    /// CUBE over 13 grouping expressions expands to 2^13 = 8192 grouping sets, exceeding the 4096 cap.
    queryToExpectedMessage.put("SELECT COUNT(*) FROM a GROUP BY CUBE(" + cubeColumns + ")", "4096");
    queryToExpectedMessage.put(
        "SELECT col1, LISTAGG(col2, ',') WITHIN GROUP (ORDER BY col2) FROM a GROUP BY ROLLUP(col1)", "WITHIN GROUP");
    queryToExpectedMessage.put(
        "SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */ col1, COUNT(*) FROM a GROUP BY ROLLUP(col1)",
        "Aggregate hints are not supported");
    queryToExpectedMessage.put("SELECT col1 FROM a GROUP BY ROLLUP(col1)", "at least one aggregation function");
    queryToExpectedMessage.put(
        "SELECT col1, GROUPING(col1) FROM a GROUP BY ROLLUP(col1)", "at least one aggregation function");
    queryToExpectedMessage.put(
        "SELECT col1, GROUPING(col1), COUNT(*) FROM a GROUP BY col1", "GROUPING() / GROUPING_ID() requires");
    for (Map.Entry<String, String> entry : queryToExpectedMessage.entrySet()) {
      String sql = entry.getKey();
      try {
        _queryEnvironment.planQuery(sql);
        fail("expected rejection for: " + sql);
      } catch (RuntimeException e) {
        StringBuilder messages = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
          messages.append(t.getMessage()).append('\n');
        }
        assertTrue(messages.toString().contains(entry.getValue()),
            "expected rejection of [" + sql + "] to mention \"" + entry.getValue() + "\" but got: " + messages);
      }
    }
  }

  @Test
  public void testGroupingSetsUnlimitedColumnsInMultiStage() {
    /// The number of distinct grouping columns is unlimited (each grouping set is carried as a member-index
    /// list and the discriminator is the set ordinal, mirroring Calcite's per-set column bitset). 40 distinct
    /// grouping expressions — past the retired 31-column bitmask cap — must plan successfully, including with a
    /// GROUPING() call.
    StringBuilder columns = new StringBuilder("col1, col2");
    for (int i = 0; i < 38; i++) {
      columns.append(", col3 + ").append(i);
    }
    String sql = "SELECT col1, GROUPING(col1), SUM(col3) FROM a GROUP BY ROLLUP(" + columns + ")";
    assertNotNull(_queryEnvironment.planQuery(sql), "expected a multi-stage plan for a 40-column ROLLUP");
  }

  @Test
  public void testUnsignedLiteralCastIsFolded() {
    // Companion to testUnsignedTypeCastIsAccepted using literal (constant-foldable) casts, so the unsigned
    // literal-folding branch in PinotEvaluateLiteralRule#convertRexCall (which normalizes an unsigned cast to its
    // signed-equivalent type before building the RexLiteral) actually fires -- the column-cast test above never
    // reaches literal folding. Asserts the query compiles, i.e. the unsigned literal fold does not error.
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT CAST(5 AS INTEGER UNSIGNED) FROM a");
    assertNotNull(dispatchableSubPlan);
  }

  @Test
  public void testPolymorphicArithmeticScalarFunctionsOverUnsignedOperands() {
    // The polymorphic arithmetic scalar functions infer their return type via
    // ArithmeticFunctionUtils.normalizeNumericType, whose unsigned arms (CALCITE-1466) keep an unsigned-cast operand
    // integral instead of widening to DOUBLE. Plan them over unsigned-cast operands (unary, binary unsigned-unsigned,
    // and binary unsigned-signed) so those arms are exercised end-to-end.
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT negate(CAST(col3 AS INTEGER UNSIGNED)), "
            + "least(CAST(col4 AS INTEGER UNSIGNED), CAST(col4 AS INTEGER UNSIGNED)), "
            + "greatest(CAST(col3 AS INTEGER UNSIGNED), CAST(col3 AS INTEGER UNSIGNED)), "
            + "moduloOrZero(CAST(col4 AS INTEGER UNSIGNED), col4) FROM a");
    assertNotNull(dispatchableSubPlan);
  }

  @Test
  public void testWindowFunctionWithGroupByDoesNotNpe() {
    // CALCITE-7189: Calcite 1.41+ BABEL conformance reports isNonStrictGroupBy()==true, which makes validation of a
    // window function combined with GROUP BY (e.g. MIN(col) OVER() ... GROUP BY col) NPE in AggFinder. Pinot's
    // Validator overrides isNonStrictGroupBy() back to false to avoid this; this query NPEs during validation if
    // that override is removed.
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(
        "SELECT MIN(col3) OVER() FROM a GROUP BY col3");
    assertNotNull(dispatchableSubPlan);
  }

  @Test(dataProvider = "testUnaryOperatorQueries")
  public void testUnaryPrefixOperatorsPlanQuery(String query) {
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    assertNotNull(dispatchableSubPlan);
  }

  @DataProvider(name = "testUnaryOperatorQueries")
  public Object[][] provideUnaryOperatorQueries() {
    return new Object[][]{
        // INT (col3, col6)
        {"SELECT -col3 FROM a"},
        {"SELECT col3 FROM a ORDER BY -col3"},
        {"SELECT col1, col3, DENSE_RANK() OVER (PARTITION BY col1 ORDER BY "
            + "CASE WHEN col5 = true THEN -col3 ELSE col3 END) FROM a"},
        {"SELECT col1, RANK() OVER (ORDER BY -col3) FROM a"},
        {"SELECT +col3 FROM a"},
        {"SELECT col3 FROM a ORDER BY +col3"},
        {"SELECT -(col3 + col6) FROM a"},
        {"SELECT col3 FROM a WHERE -col3 < 0"},
        {"SELECT -col3, -col6 FROM a ORDER BY -col3"},
        {"SELECT col3 - col6, -col3 FROM a"},
        // LONG (col7)
        {"SELECT -col7 FROM a"},
        {"SELECT +col7 FROM a"},
        {"SELECT -col7, col7 FROM a ORDER BY -col7"},
        {"SELECT col7 FROM a WHERE -col7 < 0"},
        {"SELECT -(col3 + col7) FROM a"},
        // BIG_DECIMAL (col4)
        {"SELECT -col4 FROM a"},
        {"SELECT +col4 FROM a"},
        {"SELECT col4 FROM a WHERE -col4 < 0"},
        // double negation and compound
        {"SELECT -(-col3) FROM a"},
        {"SELECT -(-col7) FROM a"},
        {"SELECT col3 - (-col6) FROM a"},
        // GROUP BY with negation
        {"SELECT -col3, COUNT(*) FROM a GROUP BY -col3"},
        {"SELECT col1, COUNT(*) FROM a GROUP BY col1, -col3"},
        // Aggregations with negation
        {"SELECT SUM(-col3), MAX(-col3), MIN(-col3), AVG(-col3) FROM a"},
        {"SELECT SUM(-col7), MAX(-col7), MIN(-col7), AVG(-col7) FROM a"},
        {"SELECT SUM(-col4) FROM a"},
        {"SELECT -SUM(col3), -MAX(col3), -MIN(col3), -AVG(col3) FROM a"},
        {"SELECT -COUNT(*) FROM a"},
        {"SELECT -COUNT(col3) FROM a"},
        // HAVING with negation
        {"SELECT col1, SUM(col3) FROM a GROUP BY col1 HAVING -SUM(col3) < 0"},
        {"SELECT col1, SUM(col3) FROM a GROUP BY col1 HAVING SUM(-col3) > -100"},
        // alias-then-orderby
        {"SELECT -col3 AS neg FROM a ORDER BY neg"},
        {"SELECT -col3 AS neg, col1 FROM a ORDER BY neg DESC"},
        // CAST involving negation
        {"SELECT CAST(-col3 AS DOUBLE) FROM a"},
        {"SELECT CAST(-col7 AS BIGINT) FROM a"},
        {"SELECT -CAST(col3 AS DOUBLE) FROM a"},
        // JOIN with negation
        {"SELECT a.col1 FROM a JOIN b ON a.col3 = -b.col3"},
        {"SELECT a.col1, b.col1 FROM a JOIN b ON -a.col3 = b.col3"},
        // window: PARTITION BY with negation
        {"SELECT col1, RANK() OVER (PARTITION BY -col3 ORDER BY col6) FROM a"},
        {"SELECT col1, ROW_NUMBER() OVER (PARTITION BY -col3 ORDER BY -col6) FROM a"},
        // DISTINCT with negation
        {"SELECT DISTINCT -col3 FROM a"},
        {"SELECT COUNT(DISTINCT -col3) FROM a"},
        // IN with negative literals
        {"SELECT col3 FROM a WHERE col3 IN (-1, -2, -3)"},
        {"SELECT col3 FROM a WHERE -col3 IN (-1, -2)"},
        // negation in BETWEEN bounds
        {"SELECT col3 FROM a WHERE col3 BETWEEN -10 AND 10"},
        {"SELECT col3 FROM a WHERE -col3 BETWEEN -100 AND 0"},
        // negation in subquery
        {"SELECT col1 FROM a WHERE col3 > (SELECT AVG(-col3) FROM b)"},
        // FLOAT (none in schema, skip) -- verify mixed double/big_decimal negation
        {"SELECT CAST(-col3 AS DOUBLE) + col4 FROM a"},
    };
  }

  @Test(dataProvider = "testQueryExceptionDataProvider")
  public void testQueryWithException(String query, String exceptionSnippet) {
    try {
      _queryEnvironment.planQuery(query);
      fail("query plan should throw exception");
    } catch (RuntimeException e) {
      assertTrue(e.getCause().getMessage().contains(exceptionSnippet));
    }
  }

  /// [org.apache.pinot.calcite.rel.rules.PinotFilterJoinRule] refuses to push a volatile filter below a join. `now()`
  /// is volatile, but [org.apache.pinot.calcite.rel.rules.PinotEvaluateLiteralRule] folds it to a literal first, so
  /// the common time-filter-over-a-join pattern must still reach the leaf scan.
  ///
  /// Asserted here rather than in JoinPlans.json because the folded epoch literal differs on every run.
  @Test
  public void testVolatileNowFilterIsStillPushedBelowJoin() {
    String query =
        "EXPLAIN PLAN FOR SELECT a.col1, b.col2 FROM a JOIN b ON a.col1 = b.col1 WHERE a.ts > now() - 86400000";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    // now() folds to the current epoch millis, so mask the literal before comparing.
    String normalized = explain.replaceAll("(?<=\\$7, )\\d+", "<EPOCH>");
    //@formatter:off
    assertEquals(normalized,
        "Execution Plan\n"
        + "LogicalProject(col1=[$0], col2=[$2])\n"
        + "  LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
        + "    PinotLogicalExchange(distribution=[hash[0]])\n"
        + "      LogicalProject(col1=[$0])\n"
        + "        LogicalFilter(condition=[>($7, <EPOCH>)])\n"
        + "          PinotLogicalTableScan(table=[[default, a]])\n"
        + "    PinotLogicalExchange(distribution=[hash[0]])\n"
        + "      LogicalProject(col1=[$0], col2=[$1])\n"
        + "        PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testAggregateCaseToFilter() {
    // Tests that queries like "SELECT SUM(CASE WHEN col1 = 'a' THEN 1 ELSE 0 END) FROM a" are rewritten to
    // "SELECT COUNT(a) FROM a WHERE col1 = 'a'"
    String query = "EXPLAIN PLAN FOR SELECT SUM(CASE WHEN col1 = 'a' THEN 1 ELSE 0 END) FROM a";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
        + "LogicalProject(EXPR$0=[CASE(=($1, 0), null:BIGINT, $0)])\n"
        + "  PinotLogicalAggregate(group=[{}], agg#0=[COUNT($0)], agg#1=[COUNT($1)], aggType=[FINAL])\n"
        + "    PinotLogicalExchange(distribution=[hash])\n"
        + "      PinotLogicalAggregate(group=[{}], agg#0=[COUNT() FILTER $0], agg#1=[COUNT()], aggType=[LEAF])\n"
        + "        LogicalProject($f1=[=($0, _UTF-8'a')])\n"
        + "          PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  @Test
  public void testAggregateCaseToFilter2() {
    // queries like "SELECT SUM(CASE WHEN col1 = 'a' THEN cnt ELSE 0 END) FROM a" are rewritten to
    // "SELECT SUM0(cnt) FROM a WHERE col1 = 'a'"
    String query = "EXPLAIN PLAN FOR SELECT SUM(CASE WHEN col1 = 'a' THEN 3 ELSE 0 END) FROM a";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
          + "LogicalProject(EXPR$0=[CASE(=($1, 0), null:BIGINT, $0)])\n"
          + "  PinotLogicalAggregate(group=[{}], agg#0=[$SUM0($0)], agg#1=[COUNT($1)], aggType=[FINAL])\n"
          + "    PinotLogicalExchange(distribution=[hash])\n"
          + "      PinotLogicalAggregate(group=[{}], agg#0=[$SUM0($0) FILTER $1], agg#1=[COUNT()], aggType=[LEAF])\n"
          + "        LogicalProject($f1=[3], $f2=[=($0, _UTF-8'a')])\n"
          + "          PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  @Test
  public void testPruneEmptyCorrelateLeft() {
    // Test PruneEmptyRules.CORRELATE_LEFT_INSTANCE help unnest
    // some queries involving correlate and dummy conditions
    String query = "EXPLAIN PLAN FOR SELECT *\n"
        + "FROM a WHERE EXISTS (\n"
        + "  SELECT * FROM b WHERE a.col1 = b.col1\n"
        + ") AND 1=0;\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalValues(tuples=[[]])\n");
    //@formatter:on
  }

  @Test
  public void testPruneEmptyJoinLeft() {
    // Test query that produces join with dummy after unnesting
    // should be optimized to dummy by PruneEmptyRules.PRUNE_EMPTY_JOIN_LEFT
    String query = "EXPLAIN PLAN FOR SELECT *\n"
        + "FROM (\n"
        + "  SELECT * FROM a WHERE 1 = 0\n"
        + ") t1\n"
        + "WHERE EXISTS (\n"
        + "  SELECT 1\n"
        + "  FROM a\n"
        + "  WHERE a.col1 = t1.col1\n"
        + ");\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalValues(tuples=[[]])\n");
    //@formatter:on
  }

  @Test
  public void testJoinPushTransitivePredicate() {
    // queries involving extra predicate on join keys
    // should be optimized to push the predicate to both sides of the join if applicable
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT * FROM a\n"
        + "JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "WHERE a.col1 = 1;\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalJoin(condition=[=($0, $9)], joinType=[inner])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    LogicalFilter(condition=[=(CAST($0):INTEGER NOT NULL, 1)])\n"
            + "      PinotLogicalTableScan(table=[[default, a]])\n"
            + "  PinotLogicalExchange(distribution=[hash[0]])\n"
            + "    LogicalFilter(condition=[=(CAST($0):INTEGER NOT NULL, 1)])\n"
            + "      PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Test
  public void testJoinPushTransitivePredicateLookupJoin() {
    // PinotJoinPushTransitivePredicatesRule
    // should not push to the right under lookup join hint
    // NOTE: Selects explicit columns because `*` leaves no Project at all over the right table scan, which a lookup
    // join requires (see RelToPlanNodeConverter#convertLogicalJoin). That case is covered in JoinPlans.json.
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT /*+ joinOptions(join_strategy='lookup') */ \n"
        + "a.col1, b.col2 FROM a\n"
        + "JOIN b\n"
        + "ON a.col1 = b.col1\n"
        + "WHERE a.col1 = 1;\n";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
            + "LogicalProject(col1=[$0], col2=[$2])\n"
            + "  LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
            + "    PinotLogicalExchange(distribution=[single])\n"
            + "      LogicalProject(col1=[$0])\n"
            + "        LogicalFilter(condition=[=(CAST($0):INTEGER NOT NULL, 1)])\n"
            + "          PinotLogicalTableScan(table=[[default, a]])\n"
            + "    LogicalProject(col1=[$0], col2=[$1])\n"
            + "      PinotLogicalTableScan(table=[[default, b]])\n");
    //@formatter:on
  }

  @Ignore("This test requires PRUNE_RULES before BASIC_RULES to pass, however enabling that"
      + "introduces changes that ~50 hardcoded plans in ResourceBasedQueriesTest would change."
      + "It is also needed to investigate why there would be redundant Project and Exchange"
      + "when the extra pruning is enabled")
  @Test
  public void testAggregateJoinRemove() {
    // queries where join is left or right join and the aggregate above it has no aggCall
    // or all aggCalls are DISTINCT
    // should be optimized to remove the join completely
    String query = "EXPLAIN PLAN FOR\n"
        + "SELECT a.col1, COUNT(DISTINCT a.col3) \n"
        + "FROM a \n"
        + "LEFT JOIN b ON a.col2 = b.col2\n"
        + "GROUP BY a.col1;";

    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    //@formatter:off
    assertEquals(explain,
        "Execution Plan\n"
        + "PinotLogicalAggregate(group=[{0}], agg#0=[DISTINCTCOUNT($1)], aggType=[FINAL])\n"
        + "  PinotLogicalExchange(distribution=[hash[0]])\n"
        + "    PinotLogicalAggregate(group=[{0}], agg#0=[DISTINCTCOUNT($2)], aggType=[LEAF])\n"
        + "      PinotLogicalTableScan(table=[[default, a]])\n");
    //@formatter:on
  }

  private static void assertGroupBySingletonAfterJoin(DispatchableSubPlan dispatchableSubPlan, boolean shouldRewrite) {
    for (int stageId = 0; stageId < dispatchableSubPlan.getQueryStageMap().size(); stageId++) {
      if (dispatchableSubPlan.getTableNames().size() == 0 && !PlannerUtils.isRootPlanFragment(stageId)) {
        PlanNode node = dispatchableSubPlan.getQueryStageMap().get(stageId).getPlanFragment().getFragmentRoot();
        while (node != null) {
          if (node instanceof JoinNode) {
            // JOIN is exchanged with hash distribution (data shuffle)
            MailboxReceiveNode left = (MailboxReceiveNode) node.getInputs().get(0);
            MailboxReceiveNode right = (MailboxReceiveNode) node.getInputs().get(1);
            assertEquals(left.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
            assertEquals(right.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
            break;
          }
          if (node instanceof AggregateNode && node.getInputs().get(0) instanceof MailboxReceiveNode) {
            // AGG is exchanged with singleton since it has already been distributed by JOIN.
            MailboxReceiveNode input = (MailboxReceiveNode) node.getInputs().get(0);
            if (shouldRewrite) {
              assertEquals(input.getDistributionType(), RelDistribution.Type.SINGLETON);
            } else {
              assertNotEquals(input.getDistributionType(), RelDistribution.Type.SINGLETON);
            }
            break;
          }
          node = node.getInputs().get(0);
        }
      }
    }
  }

  @Test
  public void testQueryAndAssertStageContentForJoin() {
    String query = "SELECT * FROM a JOIN b ON a.col1 = b.col2";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    Set<DispatchablePlanFragment> stagePlans = dispatchableSubPlan.getQueryStages();
    int numStages = stagePlans.size();
    assertEquals(numStages, 4);
    for (DispatchablePlanFragment stagePlan : stagePlans) {
      int stageId = stagePlan.getPlanFragment().getFragmentId();
      Map<QueryServerInstance, List<Integer>> serverToWorkerIdsMap = stagePlan.getServerInstanceToWorkerIdMap();
      int numServers = serverToWorkerIdsMap.size();
      String tableName = stagePlan.getTableName();
      if (tableName != null) {
        // table scan stages; for tableA it should have 2 hosts, for tableB it should have only 1
        if (tableName.equals("a")) {
          assertEquals(numServers, 2);
          for (QueryServerInstance server : serverToWorkerIdsMap.keySet()) {
            int port = server.getQueryMailboxPort();
            assertTrue(port == 1 || port == 2);
          }
        } else {
          assertEquals(numServers, 1);
          assertEquals(serverToWorkerIdsMap.keySet().iterator().next().getQueryMailboxPort(), 1);
        }
      } else if (!PlannerUtils.isRootPlanFragment(stageId)) {
        // join stage should have both servers used.
        assertEquals(numServers, 2);
        for (QueryServerInstance server : serverToWorkerIdsMap.keySet()) {
          int port = server.getQueryMailboxPort();
          assertTrue(port == 1 || port == 2);
        }
      } else {
        // reduce stage should have the reducer instance.
        assertEquals(numServers, 1);
        assertEquals(serverToWorkerIdsMap.keySet().iterator().next().getQueryMailboxPort(), 3);
      }
    }
  }

  @Test
  public void testQueryProjectFilterPushDownForJoin() {
    String query = "SELECT a.col1, a.ts, b.col2, b.col3 FROM a JOIN b ON a.col1 = b.col2 "
        + "WHERE a.col3 >= 0 AND a.col2 IN ('b') AND b.col3 < 0";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    List<DispatchablePlanFragment> intermediateStages = dispatchableSubPlan.getQueryStageMap().values().stream()
        .filter(q -> q.getTableName() == null)
        .collect(Collectors.toList());
    // Assert that no project of filter node for any intermediate stage because all should've been pushed down.
    for (DispatchablePlanFragment dispatchablePlanFragment : intermediateStages) {
      PlanNode roots = dispatchablePlanFragment.getPlanFragment().getFragmentRoot();
      assertNodeTypeNotIn(roots, List.of(ProjectNode.class, FilterNode.class));
    }
  }

  @Test
  public void testQueryRoutingManagerCompilation() {
    String query = "SELECT * FROM d_OFFLINE";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    List<DispatchablePlanFragment> tableScanMetadataList = dispatchableSubPlan.getQueryStageMap().values().stream()
        .filter(stageMetadata -> stageMetadata.getTableName() != null)
        .collect(Collectors.toList());
    assertEquals(tableScanMetadataList.size(), 1);
    assertEquals(tableScanMetadataList.get(0).getServerInstanceToWorkerIdMap().size(), 2);

    query = "SELECT * FROM d_REALTIME";
    dispatchableSubPlan = _queryEnvironment.planQuery(query);
    tableScanMetadataList = dispatchableSubPlan.getQueryStageMap().values().stream()
        .filter(stageMetadata -> stageMetadata.getTableName() != null)
        .collect(Collectors.toList());
    assertEquals(tableScanMetadataList.size(), 1);
    assertEquals(tableScanMetadataList.get(0).getServerInstanceToWorkerIdMap().size(), 1);

    query = "SELECT * FROM d";
    dispatchableSubPlan = _queryEnvironment.planQuery(query);
    tableScanMetadataList = dispatchableSubPlan.getQueryStageMap().values().stream()
        .filter(stageMetadata -> stageMetadata.getTableName() != null)
        .collect(Collectors.toList());
    assertEquals(tableScanMetadataList.size(), 1);
    assertEquals(tableScanMetadataList.get(0).getServerInstanceToWorkerIdMap().size(), 2);
  }

  // Test that plan query can be run as multi-thread.
  @Test
  public void testPlanQueryMultiThread()
      throws Exception {
    Map<String, ArrayList<DispatchableSubPlan>> queryPlans = new HashMap<>();
    Lock lock = new ReentrantLock();
    Runnable joinQuery = () -> {
      String query = "SELECT a.col1, a.ts, b.col2, b.col3 FROM a JOIN b ON a.col1 = b.col2";
      DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
      lock.lock();
      if (!queryPlans.containsKey(dispatchableSubPlan)) {
        queryPlans.put(query, new ArrayList<>());
      }
      queryPlans.get(query).add(dispatchableSubPlan);
      lock.unlock();
    };
    Runnable selectQuery = () -> {
      String query = "SELECT * FROM a";
      DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
      lock.lock();
      if (!queryPlans.containsKey(dispatchableSubPlan)) {
        queryPlans.put(query, new ArrayList<>());
      }
      queryPlans.get(query).add(dispatchableSubPlan);
      lock.unlock();
    };
    ArrayList<Thread> threads = new ArrayList<>();
    final int numThreads = 10;
    for (int i = 0; i < numThreads; i++) {
      Thread thread = null;
      if (i % 2 == 0) {
        thread = new Thread(joinQuery);
      } else {
        thread = new Thread(selectQuery);
      }
      threads.add(thread);
    }
    for (Thread t : threads) {
      t.start();
    }
    for (Thread t : threads) {
      t.join();
    }
    for (ArrayList<DispatchableSubPlan> plans : queryPlans.values()) {
      for (DispatchableSubPlan plan : plans) {
        assertTrue(plan.equals(plans.get(0)));
      }
    }
  }

  /// `ProjectAggregateMergeRule` rebuilds the aggregate with a `RelBuilder`, and Calcite's automatic hint
  /// propagation only restores the hints of the node the rule matched on -- the `Project`, which never carries
  /// `aggOptions`. Without [org.apache.pinot.calcite.rel.rules.PinotProjectAggregateMergeRule] the aggregate's
  /// hints are dropped and the aggregate is split into LEAF + exchange + FINAL despite the colocation hint.
  ///
  /// A `Project` lands directly above the aggregate here because the `SUM` argument is nullable:
  /// `PinotAggregateReduceFunctionsRule` rewrites `SUM(x)` into `$SUM0(x) + COUNT(x)` plus a
  /// `CASE(COUNT(x) = 0, NULL, $SUM0(x))` project. With a non-nullable argument the reduction collapses to a
  /// bare `$SUM0` with no project, the rule does not match, and the hint survives either way.
  @Test
  public void testAggregateHintSurvivesProjectAggregateMerge() {
    String query = "EXPLAIN PLAN FOR SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true') */ "
        + "col1, SUM(CASE WHEN col3 > 5 THEN col3 ELSE NULL END) FROM b GROUP BY col1";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("aggType=[DIRECT]"),
        "is_partitioned_by_group_by_keys should produce a DIRECT aggregate, but got:\n" + explain);
    assertFalse(explain.contains("PinotLogicalExchange"),
        "A colocated aggregate must not have an exchange below it, but got:\n" + explain);
  }

  /// Same defect reached through a window function, which is how it shows up in practice: `LAG` is nullable, so
  /// any expression derived from it is nullable, so the `SUM` over it takes the reduction path above. The window
  /// itself is colocated by `windowOptions`; only the aggregate above it used to lose its hint.
  @Test
  public void testAggregateHintSurvivesProjectAggregateMergeAboveWindow() {
    String query = "EXPLAIN PLAN FOR WITH w AS ("
        + "SELECT /*+ windowOptions(is_partitioned_by_window_keys='true') */ col1, col3, ts, "
        + "LAG(col3, 1) OVER (PARTITION BY col1 ORDER BY ts) AS prev FROM b) "
        + "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true') */ "
        + "col1, SUM(CASE WHEN prev IS NULL THEN 0 ELSE col3 - prev END) FROM w GROUP BY col1";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("aggType=[DIRECT]"),
        "is_partitioned_by_group_by_keys should produce a DIRECT aggregate, but got:\n" + explain);
  }

  /// The other `aggOptions` options travel on the same hint and were lost the same way.
  /// `is_skip_leaf_stage_group_by` must still push the aggregate above the exchange.
  @Test
  public void testSkipLeafStageGroupByHintSurvivesProjectAggregateMerge() {
    String query = "EXPLAIN PLAN FOR SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */ "
        + "col1, SUM(CASE WHEN col3 > 5 THEN col3 ELSE NULL END) FROM b GROUP BY col1";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("aggType=[DIRECT]"),
        "is_skip_leaf_stage_group_by should produce a single DIRECT aggregate above the exchange, but got:\n"
            + explain);
    assertFalse(explain.contains("aggType=[LEAF]"),
        "is_skip_leaf_stage_group_by must not leave a LEAF aggregate, but got:\n" + explain);
  }

  @Test
  public void testQueryWithHint() {
    // Hinting the query to use final stage aggregation makes server directly return final result
    // This is useful when data is already partitioned by col1
    String query =
        "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true') */ col1, COUNT(*) FROM b GROUP BY col1";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);
    Set<DispatchablePlanFragment> stagePlans = dispatchableSubPlan.getQueryStages();
    int numStages = stagePlans.size();
    assertEquals(numStages, 2);
    for (DispatchablePlanFragment stagePlan : stagePlans) {
      int stageId = stagePlan.getPlanFragment().getFragmentId();
      Map<QueryServerInstance, List<Integer>> serverToWorkerIdsMap = stagePlan.getServerInstanceToWorkerIdMap();
      int numServers = serverToWorkerIdsMap.size();
      String tableName = stagePlan.getTableName();
      if (tableName != null) {
        // table scan stages; for tableB it should have only 1
        assertEquals(numServers, 1);
        assertEquals(stagePlan.getServerInstanceToWorkerIdMap().keySet().iterator().next().getQueryMailboxPort(), 1);
      } else if (!PlannerUtils.isRootPlanFragment(stageId)) {
        // join stage should have both servers used.
        assertEquals(numServers, 2);
        for (QueryServerInstance server : serverToWorkerIdsMap.keySet()) {
          int port = server.getQueryMailboxPort();
          assertTrue(port == 1 || port == 2);
        }
      }
    }
  }

  @Test
  public void testGetTableNamesForQuery() {
    // A simple filter query with one table
    String query = "Select * from a where col1 = 'a'";
    List<String> tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 1);
    assertEquals(tableNames.get(0), "a");

    // query with IN / NOT IN clause
    query = "SELECT COUNT(*) FROM a WHERE col1 IN (SELECT col1 FROM b) " + "and col1 NOT IN (SELECT col1 from c)";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 3);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");
    assertEquals(tableNames.get(2), "c");

    // query with JOIN clause
    query = "SELECT a.col1, b.col2 FROM a JOIN b ON a.col3 = b.col3 WHERE a.col1 = 'a'";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // query with WHERE clause JOIN
    query = "SELECT a.col1, b.col2 FROM a, b WHERE a.col3 = b.col3 AND a.col1 = 'a'";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // query with JOIN clause and table alias
    query = "SELECT A.col1, B.col2 FROM a AS A JOIN b AS B ON A.col3 = B.col3 WHERE A.col1 = 'a'";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // query with UNION clause
    query = "SELECT * FROM a UNION ALL SELECT * FROM b UNION ALL SELECT * FROM c";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 3);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");
    assertEquals(tableNames.get(2), "c");

    // query with UNION clause and table alias
    query = "SELECT * FROM (SELECT * FROM a) AS t1 UNION SELECT * FROM ( SELECT * FROM b) AS t2";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // query with UNION clause and table alias using WITH clause
    query = "WITH tmp1 AS (SELECT * FROM a), \n" + "tmp2 AS (SELECT * FROM b) \n"
        + "SELECT * FROM tmp1 UNION ALL SELECT * FROM tmp2";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    Collections.sort(tableNames);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // query with aliases, JOIN, IN/NOT-IN, group-by
    query = "with tmp as (select col1, sum(col3) as col3, count(*) from a where col1 = 'a' group by col1), "
        + "tmp2 as (select A.col1, B.col3 from b as A JOIN c AS B on A.col1 = B.col1) "
        + "select sum(col3) from tmp where col1 in (select col1 from tmp2) and col1 not in (select col1 from d)";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 4);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");
    assertEquals(tableNames.get(2), "c");
    assertEquals(tableNames.get(3), "d");

    // query with aliases, JOIN, IN/NOT-IN, group-by and explain
    query = "explain plan for with tmp as (select col1, sum(col3) as col3, count(*) from a where col1 = 'a' "
        + "group by col1), tmp2 as (select A.col1, B.col3 from b as A JOIN c AS B on A.col1 = B.col1) "
        + "select sum(col3) from tmp where col1 in (select col1 from tmp2) and col1 not in (select col1 from d)";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 4);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");
    assertEquals(tableNames.get(2), "c");
    assertEquals(tableNames.get(3), "d");

    // lateral join query
    query = "EXPLAIN PLAN FOR SELECT a.col1, newb.sum_col3 FROM a JOIN LATERAL "
        + "(SELECT SUM(col3) as sum_col3 FROM b WHERE col2 = a.col2) AS newb ON TRUE";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 2);
    assertEquals(tableNames.get(0), "a");
    assertEquals(tableNames.get(1), "b");

    // test for self join queries
    query = "SELECT a.col1 FROM a JOIN(SELECT col2 FROM a) as self ON a.col1=self.col2 ";
    tableNames = _queryEnvironment.getTableNamesForQuery(query);
    assertEquals(tableNames.size(), 1);
    assertEquals(tableNames.get(0), "a");
  }

  @Test
  public void testDuplicateWithAlias() {
    String query = "WITH tmp AS (SELECT * FROM a LIMIT 1), tmp AS (SELECT * FROM a LIMIT 2) SELECT * FROM tmp";
    RuntimeException e = expectThrows(RuntimeException.class, () -> _queryEnvironment.getTableNamesForQuery(query));
    assertTrue(e.getCause().getMessage().contains("Duplicate alias in WITH: 'tmp'"));
  }


  @Test
  public void testWindowFunctions() {
    String queryWithDefaultWindow = "SELECT col1, col2, RANK() OVER (PARTITION BY col1 ORDER BY col2) FROM a";
    _queryEnvironment.planQuery(queryWithDefaultWindow);

    String sumQueryWithCustomRowsWindow =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
            + " FROM a";
    _queryEnvironment.planQuery(sumQueryWithCustomRowsWindow);

    String queryWithUnboundedFollowingAsLowerBound =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN UNBOUNDED FOLLOWING AND "
            + "UNBOUNDED FOLLOWING) FROM a";
    RuntimeException e = expectThrows(RuntimeException.class,
        () -> _queryEnvironment.planQuery(queryWithUnboundedFollowingAsLowerBound));
    assertTrue(
        e.getCause().getMessage().contains("UNBOUNDED FOLLOWING cannot be specified for the lower frame boundary"));

    String queryWithUnboundedPrecedingAsUpperBound =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN UNBOUNDED PRECEDING AND "
            + "UNBOUNDED PRECEDING) FROM a";
    e = expectThrows(RuntimeException.class,
        () -> _queryEnvironment.planQuery(queryWithUnboundedPrecedingAsUpperBound));
    assertTrue(
        e.getCause().getMessage().contains("UNBOUNDED PRECEDING cannot be specified for the upper frame boundary"));

    String queryWithOffsetFollowingAsLowerBoundAndOffsetPrecedingAsUpperBound =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN 1 FOLLOWING AND 1 PRECEDING) "
            + "FROM a";
    e = expectThrows(RuntimeException.class,
        () -> _queryEnvironment.planQuery(queryWithOffsetFollowingAsLowerBoundAndOffsetPrecedingAsUpperBound));
    assertTrue(e.getCause().getMessage()
        .contains("Upper frame boundary cannot be PRECEDING when lower boundary is FOLLOWING"));

    String queryWithValidBounds =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING) "
            + "FROM a";
    _queryEnvironment.planQuery(queryWithValidBounds);

    // Custom RANGE window frame is not currently supported by Pinot
    String sumQueryWithCustomRangeWindow =
        "SELECT col1, col2, SUM(col3) OVER (PARTITION BY col1 ORDER BY col3 RANGE BETWEEN UNBOUNDED PRECEDING AND 1 "
            + "FOLLOWING) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(sumQueryWithCustomRangeWindow));
    assertTrue(e.getCause().getMessage()
        .contains("RANGE window frame with offset PRECEDING / FOLLOWING is not supported"));

    // RANK, DENSE_RANK, ROW_NUMBER, NTILE, LAG, LEAD with custom window frame are invalid
    String rankQuery =
        "SELECT col1, col2, RANK() OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
            + "FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(rankQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String denseRankQuery =
        "SELECT col1, col2, DENSE_RANK() OVER (PARTITION BY col1 ORDER BY col2 RANGE BETWEEN UNBOUNDED PRECEDING AND "
            + "1 FOLLOWING) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(denseRankQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String rowNumberQuery =
        "SELECT col1, col2, ROW_NUMBER() OVER (PARTITION BY col1 ORDER BY col2 RANGE BETWEEN UNBOUNDED PRECEDING AND "
            + "CURRENT ROW) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(rowNumberQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String ntileQuery =
        "SELECT col1, col2, NTILE(10) OVER (PARTITION BY col1 ORDER BY col2 RANGE BETWEEN UNBOUNDED PRECEDING AND "
            + "CURRENT ROW) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(ntileQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String lagQuery =
        "SELECT col1, col2, LAG(col2, 1) OVER (PARTITION BY col1 ORDER BY col2 ROWS BETWEEN UNBOUNDED PRECEDING AND "
            + "UNBOUNDED FOLLOWING) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(lagQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String leadQuery =
        "SELECT col1, col2, LEAD(col2, 1) OVER (PARTITION BY col1 ORDER BY col2 RANGE BETWEEN CURRENT ROW AND "
            + "UNBOUNDED FOLLOWING) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(leadQuery));
    assertTrue(e.getMessage().contains("ROW/RANGE not allowed"));

    String ntileQueryWithNoArg =
        "SELECT col1, col2, NTILE() OVER (PARTITION BY col1 ORDER BY col2 RANGE BETWEEN UNBOUNDED PRECEDING AND "
            + "CURRENT ROW) FROM a";
    e = expectThrows(RuntimeException.class, () -> _queryEnvironment.planQuery(ntileQueryWithNoArg));
    assertTrue(e.getMessage().contains("expecting 1 argument"));
  }

  @Test
  public void testLargeIn() {
    String query = "SELECT col1\n"
        + "FROM (\n"
        + "         SELECT col1\n"
        + "         FROM a\n"
        + "         WHERE col1 IN (\n"
        + "             'a0', 'a1', 'a2', 'a3', 'a4', 'a5', 'a6', 'a7', 'a8', 'a9',\n"
        + "             'a10', 'a11', 'a12', 'a13', 'a14', 'a15', 'a16', 'a17', 'a18', 'a19',\n"
        + "             'a20', 'a21', 'a22', 'a23', 'a24', 'a25', 'a26', 'a27', 'a28', 'a29',\n"
        + "             'a30', 'a31', 'a32', 'a33', 'a34', 'a35', 'a36', 'a37', 'a38', 'a39',\n"
        + "             'a40', 'a41', 'a42', 'a43', 'a44', 'a45', 'a46', 'a47', 'a48', 'a49',\n"
        + "             'a50', 'a51', 'a52', 'a53', 'a54', 'a55', 'a56', 'a57', 'a58', 'a59',\n"
        + "             'a60', 'a61', 'a62', 'a63', 'a64', 'a65', 'a66', 'a67', 'a68', 'a69',\n"
        + "             'a70', 'a71', 'a72', 'a73', 'a74', 'a75', 'a76', 'a77', 'a78', 'a79',\n"
        + "             'a80', 'a81', 'a82', 'a83', 'a84', 'a85', 'a86', 'a87', 'a88', 'a89',\n"
        + "             'a90', 'a91', 'a92', 'a93', 'a94', 'a95', 'a96', 'a97', 'a98', 'a99',\n"
        + "             'a100', 'a101', 'a102', 'a103', 'a104', 'a105', 'a106', 'a107', 'a108', 'a109',\n"
        + "             'a110', 'a111', 'a112', 'a113', 'a114', 'a115', 'a116', 'a117', 'a118', 'a119',\n"
        + "             'a120', 'a121', 'a122', 'a123', 'a124', 'a125', 'a126', 'a127', 'a128', 'a129',\n"
        + "             'a130', 'a131', 'a132', 'a133', 'a134', 'a135', 'a136', 'a137', 'a138', 'a139',\n"
        + "             'a140', 'a141', 'a142', 'a143', 'a144', 'a145', 'a146', 'a147', 'a148', 'a149',\n"
        + "             'a150', 'a151', 'a152', 'a153', 'a154', 'a155', 'a156', 'a157', 'a158', 'a159',\n"
        + "             'a160', 'a161', 'a162', 'a163', 'a164', 'a165', 'a166', 'a167', 'a168', 'a169',\n"
        + "             'a170', 'a171', 'a172', 'a173', 'a174', 'a175', 'a176', 'a177', 'a178', 'a179',\n"
        + "             'a180', 'a181', 'a182', 'a183', 'a184', 'a185', 'a186', 'a187', 'a188', 'a189',\n"
        + "             'a190', 'a191', 'a192', 'a193', 'a194', 'a195', 'a196', 'a197', 'a198', 'a199',\n"
        + "             'a200', 'a201', 'a202', 'a203', 'a204', 'a205', 'a206', 'a207', 'a208', 'a209',\n"
        + "             'a210', 'a211', 'a212', 'a213', 'a214', 'a215', 'a216', 'a217', 'a218', 'a219',\n"
        + "             'a220', 'a221', 'a222', 'a223', 'a224', 'a225', 'a226', 'a227', 'a228', 'a229',\n"
        + "             'a230', 'a231', 'a232', 'a233', 'a234', 'a235', 'a236', 'a237', 'a238', 'a239',\n"
        + "             'a240', 'a241', 'a242', 'a243', 'a244', 'a245', 'a246', 'a247', 'a248', 'a249',\n"
        + "             'a250', 'a251', 'a252', 'a253', 'a254', 'a255', 'a256', 'a257', 'a258', 'a259',\n"
        + "             'a260', 'a261', 'a262', 'a263', 'a264', 'a265', 'a266', 'a267', 'a268', 'a269',\n"
        + "             'a270', 'a271', 'a272', 'a273', 'a274', 'a275', 'a276', 'a277', 'a278', 'a279',\n"
        + "             'a280', 'a281', 'a282', 'a283', 'a284', 'a285', 'a286', 'a287', 'a288', 'a289',\n"
        + "             'a290', 'a291', 'a292', 'a293', 'a294', 'a295', 'a296', 'a297', 'a298', 'a299',\n"
        + "             'a300', 'a301', 'a302', 'a303', 'a304', 'a305', 'a306', 'a307', 'a308', 'a309',\n"
        + "             'a310', 'a311', 'a312', 'a313', 'a314', 'a315', 'a316', 'a317', 'a318', 'a319',\n"
        + "             'a320', 'a321', 'a322', 'a323', 'a324', 'a325', 'a326', 'a327', 'a328', 'a329',\n"
        + "             'a330', 'a331', 'a332', 'a333', 'a334', 'a335', 'a336', 'a337', 'a338', 'a339',\n"
        + "             'a340', 'a341', 'a342', 'a343', 'a344', 'a345', 'a346', 'a347', 'a348', 'a349',\n"
        + "             'a350', 'a351', 'a352', 'a353', 'a354', 'a355', 'a356', 'a357', 'a358', 'a359',\n"
        + "             'a360', 'a361', 'a362', 'a363', 'a364', 'a365', 'a366', 'a367', 'a368', 'a369',\n"
        + "             'a370', 'a371', 'a372', 'a373', 'a374', 'a375', 'a376', 'a377', 'a378', 'a379',\n"
        + "             'a380', 'a381', 'a382', 'a383', 'a384', 'a385', 'a386', 'a387', 'a388', 'a389',\n"
        + "             'a390', 'a391', 'a392', 'a393', 'a394', 'a395', 'a396', 'a397', 'a398', 'a399',\n"
        + "             'a400', 'a401', 'a402', 'a403', 'a404', 'a405', 'a406', 'a407', 'a408', 'a409',\n"
        + "             'a410', 'a411', 'a412', 'a413', 'a414', 'a415', 'a416', 'a417', 'a418', 'a419',\n"
        + "             'a420', 'a421', 'a422', 'a423', 'a424', 'a425', 'a426', 'a427', 'a428', 'a429',\n"
        + "             'a430', 'a431', 'a432', 'a433', 'a434', 'a435', 'a436', 'a437', 'a438', 'a439',\n"
        + "             'a440', 'a441', 'a442', 'a443', 'a444', 'a445', 'a446', 'a447', 'a448', 'a449',\n"
        + "             'a450', 'a451', 'a452', 'a453', 'a454', 'a455', 'a456', 'a457', 'a458', 'a459',\n"
        + "             'a460', 'a461', 'a462', 'a463', 'a464', 'a465', 'a466', 'a467', 'a468', 'a469',\n"
        + "             'a470', 'a471', 'a472', 'a473', 'a474', 'a475', 'a476', 'a477', 'a478', 'a479',\n"
        + "             'a480', 'a481', 'a482', 'a483', 'a484', 'a485', 'a486', 'a487', 'a488', 'a489',\n"
        + "             'a490', 'a491', 'a492', 'a493', 'a494', 'a495', 'a496', 'a497', 'a498', 'a499'\n"
        + "         )\n"
        + "     )\n"
        + "GROUP BY col1;";
    _queryEnvironment.planQuery(query);
  }

  /// Tests that queries with ORDER BY / LIMIT use singleton worker for the intermediate sort stage.
  @Test
  public void testSingletonWorkerForLimitAndOrderByQueries() {
    String[] queries =
        new String[]{"SELECT * FROM a LIMIT 10", "SELECT * FROM a OFFSET 10", "SELECT * FROM a ORDER BY col1",
            "SELECT * FROM a LIMIT 10 OFFSET 5", "SELECT * FROM a ORDER BY col1 LIMIT 10", "SELECT * FROM a ORDER BY "
              + "col1 OFFSET 10", "SELECT * FROM a ORDER BY col1 LIMIT 10 OFFSET 5"};

    for (String query : queries) {
      DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);

      // Find the intermediate stage (non-leaf, non-root)
      DispatchablePlanFragment intermediateStage = findIntermediateStage(dispatchableSubPlan);
      assertNotNull(intermediateStage, "Should have an intermediate stage");

      // Should use singleton worker (1 server, 1 worker)
      assertEquals(intermediateStage.getServerInstanceToWorkerIdMap().size(), 1,
          "LIMIT / ORDER BY query should use singleton worker for intermediate stage");
      assertEquals(intermediateStage.getWorkerMetadataList().size(), 1,
          "LIMIT / ORDER BY query should use singleton worker for intermediate stage");
    }
  }

  /// Helper method to find an intermediate stage (non-leaf, non-root).
  private DispatchablePlanFragment findIntermediateStage(DispatchableSubPlan dispatchableSubPlan) {
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      int stageId = fragment.getPlanFragment().getFragmentId();
      // Skip stage 0 (broker/root) and leaf stages (have table names)
      if (stageId > 0 && fragment.getTableName() == null) {
        return fragment;
      }
    }
    return null;
  }

  /// A Sort without fetch/offset over a hash-partitioned exchange orders each partition only. It feeds a
  /// `PARTITION BY ... ORDER BY` window or a `WITHIN GROUP` aggregate, so its stage must keep the partitioned worker
  /// assignment (one worker per server, times `stageParallelism`) instead of the single worker of a final ORDER BY.
  @Test(dataProvider = "partitionedSortQueries")
  public void testSortOverPartitionedExchangeKeepsPartitionedWorkers(String query, int expectedNumWorkers) {
    Map<SortNode, DispatchablePlanFragment> sortStages = findSortOverReceiveStages(_queryEnvironment.planQuery(query));
    assertEquals(sortStages.size(), 1, "Expected one Sort over a mailbox receive");
    Map.Entry<SortNode, DispatchablePlanFragment> entry = sortStages.entrySet().iterator().next();
    assertTrue(isOverPartitionedReceive(entry.getKey()), "Expected the Sort to read a hash-partitioned exchange");
    DispatchablePlanFragment sortStage = entry.getValue();
    assertEquals(sortStage.getServerInstanceToWorkerIdMap().size(), 2, "Sort stage should run on every server");
    assertEquals(sortStage.getWorkerMetadataList().size(), expectedNumWorkers);
  }

  @DataProvider(name = "partitionedSortQueries")
  public Object[][] partitionedSortQueries() {
    return new Object[][]{
        {"SELECT col1, ROW_NUMBER() OVER (PARTITION BY col1 ORDER BY col3 DESC) FROM a", 2},
        {"SELECT col1, SUM(col3) OVER (PARTITION BY col1 ORDER BY col3) FROM a", 2},
        {"SET stageParallelism=2; SELECT col1, ROW_NUMBER() OVER (PARTITION BY col1 ORDER BY col3 DESC) FROM a", 4},
        {"SELECT col1, LISTAGG(col2, ',') WITHIN GROUP (ORDER BY col3) FROM a GROUP BY col1", 2},
        {"SET stageParallelism=2; SELECT col1, LISTAGG(col2, ',') WITHIN GROUP (ORDER BY col3) FROM a GROUP BY col1",
            4}
    };
  }

  /// A Sort that trims (fetch/offset) or reads a keyless exchange establishes a total order, so its stage must run on
  /// a single worker even when `stageParallelism` asks for more.
  @Test(dataProvider = "globalSortQueries")
  public void testSortOverGlobalExchangeUsesSingletonWorker(String query) {
    Map<SortNode, DispatchablePlanFragment> sortStages = findSortOverReceiveStages(_queryEnvironment.planQuery(query));
    assertEquals(sortStages.size(), 1, "Expected one Sort over a mailbox receive");
    Map.Entry<SortNode, DispatchablePlanFragment> entry = sortStages.entrySet().iterator().next();
    assertFalse(isOverPartitionedReceive(entry.getKey()), "Expected the Sort to read a keyless exchange");
    assertEquals(entry.getValue().getWorkerMetadataList().size(), 1, "Global sort stage should use a single worker");
  }

  @DataProvider(name = "globalSortQueries")
  public Object[][] globalSortQueries() {
    return new Object[][]{
        {"SET stageParallelism=2; SELECT * FROM a ORDER BY col1"},
        {"SET stageParallelism=2; SELECT * FROM a ORDER BY col1 LIMIT 10"},
        {"SET stageParallelism=2; SELECT col1, ROW_NUMBER() OVER (ORDER BY col3) FROM a"},
        {"SET stageParallelism=2; SELECT LISTAGG(col2, ',') WITHIN GROUP (ORDER BY col3) FROM a"}
    };
  }

  /// A partitioned window under a final ORDER BY: the window's Sort keeps the partitioned workers, and the final Sort
  /// still runs on a single worker.
  @Test
  public void testPartitionedWindowUnderFinalOrderBy() {
    String query = "SET stageParallelism=2; SELECT col1, ROW_NUMBER() OVER (PARTITION BY col1 ORDER BY col3) AS rn "
        + "FROM a ORDER BY rn";
    Map<SortNode, DispatchablePlanFragment> sortStages = findSortOverReceiveStages(_queryEnvironment.planQuery(query));
    assertEquals(sortStages.size(), 2, "Expected the window Sort and the final Sort");
    for (Map.Entry<SortNode, DispatchablePlanFragment> entry : sortStages.entrySet()) {
      int expectedNumWorkers = isOverPartitionedReceive(entry.getKey()) ? 4 : 1;
      assertEquals(entry.getValue().getWorkerMetadataList().size(), expectedNumWorkers);
    }
  }

  /// Maps each Sort that reads straight from a mailbox to the stage that runs it.
  private static Map<SortNode, DispatchablePlanFragment> findSortOverReceiveStages(
      DispatchableSubPlan dispatchableSubPlan) {
    Map<SortNode, DispatchablePlanFragment> sortStages = new HashMap<>();
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      List<SortNode> sortNodes = new ArrayList<>();
      collectSortsOverReceive(fragment.getPlanFragment().getFragmentRoot(), sortNodes);
      for (SortNode sortNode : sortNodes) {
        sortStages.put(sortNode, fragment);
      }
    }
    return sortStages;
  }

  private static void collectSortsOverReceive(PlanNode node, List<SortNode> sortNodes) {
    if (node instanceof SortNode && node.getInputs().get(0) instanceof MailboxReceiveNode) {
      sortNodes.add((SortNode) node);
    }
    for (PlanNode input : node.getInputs()) {
      collectSortsOverReceive(input, sortNodes);
    }
  }

  private static boolean isOverPartitionedReceive(SortNode sortNode) {
    MailboxReceiveNode receiveNode = (MailboxReceiveNode) sortNode.getInputs().get(0);
    return receiveNode.getDistributionType() == RelDistribution.Type.HASH_DISTRIBUTED
        && !receiveNode.getKeys().isEmpty();
  }

  /// Tests that FULL OUTER JOIN with only non-equi conditions uses a singleton worker for the join stage, to ensure
  /// correctness of unmatched row tracking. With multiple workers, the broadcast right table would be on each worker
  /// but each worker only sees a subset of left rows, leading to incorrect unmatched-right-rows output.
  @Test
  public void testFullOuterNonEquiJoinUsesSingletonWorker() {
    String query = "SELECT * FROM a FULL OUTER JOIN b ON a.col3 > b.col3";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);

    DispatchablePlanFragment joinStage = findJoinStage(dispatchableSubPlan);
    assertNotNull(joinStage, "Should have a join stage");

    // FULL OUTER with non-equi conditions must use a singleton worker for correctness
    assertEquals(joinStage.getWorkerMetadataList().size(), 1,
        "FULL OUTER non-equi join should use singleton worker for join stage");
  }

  /// Tests that RIGHT JOIN with only non-equi conditions uses BROADCAST for the left side and RANDOM for the right
  /// side. This inverted distribution (compared to the default RANDOM left + BROADCAST right) ensures that each worker
  /// has the complete left table so it can correctly determine unmatched right rows for its local right partition.
  @Test
  public void testRightNonEquiJoinUsesBroadcastLeftRandomRight() {
    String query = "SELECT * FROM a RIGHT JOIN b ON a.col3 > b.col3";
    DispatchableSubPlan dispatchableSubPlan = _queryEnvironment.planQuery(query);

    JoinNode joinNode = findJoinNode(dispatchableSubPlan);
    assertNotNull(joinNode, "Should have a join node");

    MailboxReceiveNode leftInput = (MailboxReceiveNode) joinNode.getInputs().get(0);
    MailboxReceiveNode rightInput = (MailboxReceiveNode) joinNode.getInputs().get(1);
    assertEquals(leftInput.getDistributionType(), RelDistribution.Type.BROADCAST_DISTRIBUTED,
        "LEFT side of RIGHT non-equi join should be BROADCAST");
    assertEquals(rightInput.getDistributionType(), RelDistribution.Type.RANDOM_DISTRIBUTED,
        "RIGHT side of RIGHT non-equi join should be RANDOM");
  }

  /// The `windowOptions(is_partitioned_by_window_keys='true')` hint forces a pre-partitioned (direct) exchange
  /// below the window, avoiding a data shuffle. Here the window partitions by `col1`, which is NOT table a's
  /// partition column (`col2`), so without the hint the planner would shuffle. This exercises the
  /// [org.apache.pinot.calcite.rel.logical.PinotLogicalExchange] path (PARTITION BY only).
  @Test
  public void testWindowPartitionByKeysHintForcesPrePartitionedExchange() {
    String query = "SELECT /*+ windowOptions(is_partitioned_by_window_keys='true') */ "
        + "col1, SUM(col3) OVER (PARTITION BY col1) FROM a";
    MailboxSendNode sendNode = findWindowInputSendNode(_queryEnvironment.planQuery(query));
    assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
    assertTrue(sendNode.isPrePartitioned(),
        "windowOptions(is_partitioned_by_window_keys='true') should force a pre-partitioned exchange");
  }

  /// Without the hint and with a window partition key that does not match the table's partitioning, the exchange below
  /// the window must be a regular (shuffled) exchange.
  @Test
  public void testWindowWithoutHintIsNotPrePartitioned() {
    String query = "SELECT col1, SUM(col3) OVER (PARTITION BY col1) FROM a";
    MailboxSendNode sendNode = findWindowInputSendNode(_queryEnvironment.planQuery(query));
    assertFalse(sendNode.isPrePartitioned(),
        "Without the hint and matching partitioning, the window exchange should be a full shuffle");
  }

  /// The hint must also flow through the [org.apache.pinot.calcite.rel.logical.PinotLogicalSortExchange] path,
  /// used when PARTITION BY and ORDER BY are on different keys. This is the path the PR fixes: previously
  /// `RelToPlanNodeConverter` hardcoded `prePartitioned = null` for sort exchanges, dropping the hint.
  @Test
  public void testWindowPartitionByKeysHintForcesPrePartitionedSortExchange() {
    String query = "SELECT /*+ windowOptions(is_partitioned_by_window_keys='true') */ "
        + "col1, SUM(col3) OVER (PARTITION BY col1 ORDER BY col3) FROM a";
    MailboxSendNode sendNode = findWindowInputSendNode(_queryEnvironment.planQuery(query));
    assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
    assertTrue(sendNode.isPrePartitioned(),
        "windowOptions hint should force a pre-partitioned sort exchange (PARTITION BY + ORDER BY on different keys)");
  }

  /// Setting the hint to `'false'` overrides the planner's automatic detection of pre-partitioning. Here table a
  /// is declared partitioned by `col2` (via tableOptions) and the window also partitions by `col2`, so the
  /// planner would otherwise auto-detect a pre-partitioned exchange; the hint disables it.
  @Test
  public void testWindowPartitionByKeysHintFalseDisablesAutoDetectedPrePartitioning() {
    String query = "SELECT /*+ windowOptions(is_partitioned_by_window_keys='false') */ "
        + "col1, SUM(col3) OVER (PARTITION BY col2) "
        + "FROM a /*+ tableOptions(partition_function='hashcode', partition_key='col2', partition_size='4') */";
    MailboxSendNode sendNode = findWindowInputSendNode(_queryEnvironment.planQuery(query));
    assertFalse(sendNode.isPrePartitioned(),
        "windowOptions(is_partitioned_by_window_keys='false') should disable auto-detected pre-partitioning");
  }

  /// With matching tableOptions partitioning and no window hint, the planner auto-detects pre-partitioning. This must
  /// hold for both window exchange paths: PinotLogicalExchange (PARTITION BY only) and PinotLogicalSortExchange
  /// (PARTITION BY + ORDER BY). The latter verifies the PR preserves the `null -> auto-detect` behavior.
  @Test
  public void testWindowAutoDetectsPrePartitioningWithoutHint() {
    String partitionOnly = "SELECT col1, SUM(col3) OVER (PARTITION BY col2) "
        + "FROM a /*+ tableOptions(partition_function='hashcode', partition_key='col2', partition_size='4') */";
    assertTrue(findWindowInputSendNode(_queryEnvironment.planQuery(partitionOnly)).isPrePartitioned(),
        "PARTITION BY on the table's partition column should auto-detect a pre-partitioned exchange");

    String partitionAndOrder = "SELECT col1, SUM(col3) OVER (PARTITION BY col2 ORDER BY col3) "
        + "FROM a /*+ tableOptions(partition_function='hashcode', partition_key='col2', partition_size='4') */";
    assertTrue(findWindowInputSendNode(_queryEnvironment.planQuery(partitionAndOrder)).isPrePartitioned(),
        "Sort exchange should also auto-detect pre-partitioning when the table is partitioned by the window key");
  }

  /// A global ordered window keeps the sender-sort/receiver-merge path. Sender-sorted exchanges must express their
  /// ordering as an explicit logical Sort in the sending fragment; the send node only transports its output.
  @Test
  @SuppressWarnings("deprecation") // Verify the legacy sender ordering flag stays false for the new plan.
  public void testGlobalOrderedWindowSenderHasExplicitMatchingSortInput() {
    QueryEnvironment supportedEnv = getQueryEnvironment(3, 1, 2, TABLE_SCHEMAS, SERVER1_SEGMENTS,
        SERVER2_SEGMENTS, PARTITIONED_SEGMENTS_MAP, manager -> manager, false, true);
    String query = "SET windowKWayMerge=true; SELECT col1, SUM(col3) OVER (ORDER BY col3) FROM d";
    DispatchableSubPlan plan;
    try (CompiledQuery compiled = supportedEnv.compile(query)) {
      plan = compiled.planQuery(0).getQueryPlan();
    }
    MailboxSendNode sendNode = findWindowInputSendNode(plan);

    assertFalse(sendNode.isSort(), "Ordering belongs to upstream plan nodes, not the sender");
    assertEquals(sendNode.getInputs().size(), 1);
    assertTrue(sendNode.getInputs().get(0) instanceof SortNode);
    SortNode sortNode = (SortNode) sendNode.getInputs().get(0);
    assertEquals(sortNode.getCollations(),
        ((MailboxMergeReceiveNode) findWindowNode(plan).getInputs().get(0)).getCollations());
    assertEquals(sortNode.getFetch(), -1);
    assertTrue(sortNode.isSingleRunRequired());
    assertEquals(sortNode.getOffset(), -1);
    assertEquals(sortNode.getInputs().size(), 1, "The explicit sender sort should preserve the exchange input");

    WindowNode window = findWindowNode(plan);
    assertTrue(window.getInputs().get(0) instanceof MailboxMergeReceiveNode,
        "The merge receiver itself establishes ordering; no redundant SortNode should remain above it");

    String explain;
    try (CompiledQuery compiled = supportedEnv.compile(
        "SET windowKWayMerge=true; EXPLAIN IMPLEMENTATION PLAN FOR "
            + "SELECT col1, SUM(col3) OVER (ORDER BY col3) FROM d")) {
      explain = compiled.explain(RANDOM_REQUEST_ID_GEN.nextLong(), null).getExplainPlan();
    }
    assertTrue(explain.contains("MAIL_MERGE_RECEIVE"), explain);
    assertTrue(explain.contains("SORT"), explain);
    assertFalse(explain.contains("SORT LIMIT 2147483647"), explain);
  }

  @Test
  @SuppressWarnings("deprecation") // Verify the legacy sender ordering flag on the compatibility path.
  public void testGlobalOrderedWindowSenderSortIsDisabledByDefault() {
    DispatchableSubPlan plan;
    try (CompiledQuery compiled = _queryEnvironment.compile("SELECT col1, SUM(col3) OVER (ORDER BY col3) FROM d")) {
      plan = compiled.planQuery(0).getQueryPlan();
    }
    MailboxSendNode sendNode = findWindowInputSendNode(plan);

    assertFalse(sendNode.isSort());
    assertFalse(sendNode.getInputs().get(0) instanceof SortNode);
    assertTrue(findWindowNode(plan).getInputs().get(0) instanceof SortNode,
        "The disabled path must retain the legacy post-exchange full sort");
    assertEquals(((SortNode) findWindowNode(plan).getInputs().get(0)).getFetch(), Integer.MAX_VALUE,
        "Older servers must retain the complete window input without understanding the single-run hint");
    assertTrue(((SortNode) findWindowNode(plan).getInputs().get(0)).isSingleRunRequired());
  }

  @Test(dataProvider = "lateUnsupportedMergeWorker")
  public void testMergeFallsBackWhenUnsupportedWorkerBecomesRoutableAfterCompile(boolean oldSender, boolean explain) {
    AtomicBoolean oldWorkerRoutable = new AtomicBoolean();
    QueryEnvironment env = getQueryEnvironment(3, 1, 2, TABLE_SCHEMAS, SERVER1_SEGMENTS, SERVER2_SEGMENTS,
        PARTITIONED_SEGMENTS_MAP, delegate -> mock(RoutingManager.class, invocation -> {
          Object result = invocation.getMethod().invoke(delegate, invocation.getArguments());
          if (!oldWorkerRoutable.get()) {
            return result;
          }
          if (oldSender && result instanceof RoutingTable) {
            RoutingTable routing = (RoutingTable) result;
            Map<ServerInstance, SegmentsToQuery> servers = new LinkedHashMap<>();
            routing.getServerInstanceToSegmentsMap().forEach((server, segments) ->
                servers.put(withoutMergeCapability(server), segments));
            return new RoutingTable(servers, routing.getUnavailableSegments(), routing.getNumPrunedSegments());
          }
          if (!oldSender && invocation.getMethod().getName().equals("getRoutableServerInstanceMap")) {
            Map<String, ServerInstance> servers = new LinkedHashMap<>();
            delegate.getRoutableServerInstanceMap().forEach((id, server) ->
                servers.put(id, withoutMergeCapability(server)));
            return servers;
          }
          return result;
        }), false, true);
    try (CompiledQuery compiled = env.compile("SET windowKWayMerge=true; SET useLeafServerForIntermediateStage=false; "
        + (explain ? "EXPLAIN IMPLEMENTATION PLAN FOR " : "")
        + "SELECT col1, SUM(col3) OVER (ORDER BY col3) FROM d")) {
      oldWorkerRoutable.set(true);
      QueryEnvironment.QueryPlannerResult result = explain ? compiled.explain(0, null) : compiled.planQuery(0);
      if (explain) {
        assertFalse(result.getExplainPlan().contains("MAIL_MERGE_RECEIVE"));
      }
      DispatchableSubPlan plan = result.getQueryPlan();
      SortNode sort = (SortNode) findWindowNode(plan).getInputs().get(0);
      assertTrue(sort.getInputs().get(0) instanceof MailboxReceiveNode);
      assertEquals(sort.getFetch(), Integer.MAX_VALUE);
      assertTrue(sort.isSingleRunRequired());
      assertFalse(findWindowInputSendNode(plan).getInputs().get(0) instanceof SortNode);
    }
  }

  @DataProvider
  public Object[][] lateUnsupportedMergeWorker() {
    return new Object[][]{{true, false}, {false, false}, {true, true}, {false, true}};
  }

  private static ServerInstance withoutMergeCapability(ServerInstance server) {
    InstanceConfig config = new InstanceConfig(server.getInstanceId());
    config.setHostName(server.getHostname());
    config.setPort(Integer.toString(server.getPort()));
    config.getRecord().setIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_SERVICE_PORT_KEY,
        server.getQueryServicePort());
    config.getRecord().setIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY,
        server.getQueryMailboxPort());
    return new ServerInstance(config);
  }

  @Test
  public void testQueryOptionCannotBypassMergeCapability() {
    String query = "SET windowKWayMerge=true; SELECT col1, SUM(col3) OVER (ORDER BY col3) FROM d";
    try (CompiledQuery compiled = _queryEnvironment.compile(query)) {
      WindowNode window = findWindowNode(compiled.planQuery(0).getQueryPlan());
      assertTrue(window.getInputs().get(0) instanceof SortNode);
      assertEquals(((SortNode) window.getInputs().get(0)).getFetch(), Integer.MAX_VALUE,
          "Compatibility fallback must retain the complete window input on older servers");
      assertFalse(window.getInputs().get(0).getInputs().get(0) instanceof MailboxMergeReceiveNode);
    }
  }

  /// A partitioned ordered window keeps its authoritative full sort after the hash exchange.
  @Test
  @SuppressWarnings("deprecation") // Verify the legacy sender ordering flag for a partitioned exchange.
  public void testPartitionedOrderedWindowUsesReceiverFullSort() {
    QueryEnvironment supportedEnv = getQueryEnvironment(3, 1, 2, TABLE_SCHEMAS, SERVER1_SEGMENTS,
        SERVER2_SEGMENTS, PARTITIONED_SEGMENTS_MAP, manager -> manager, false, true);
    String query = "SET windowKWayMerge=true; "
        + "SELECT col1, SUM(col3) OVER (PARTITION BY col1 ORDER BY col3) FROM d";
    DispatchableSubPlan plan;
    try (CompiledQuery compiled = supportedEnv.compile(query)) {
      plan = compiled.planQuery(0).getQueryPlan();
    }
    MailboxSendNode sendNode = findWindowInputSendNode(plan);
    SortNode receiverSort = (SortNode) findWindowNode(plan).getInputs().get(0);
    assertEquals(receiverSort.getFetch(), Integer.MAX_VALUE);
    assertTrue(receiverSort.isSingleRunRequired());
    assertTrue(receiverSort.getInputs().get(0) instanceof MailboxReceiveNode);
    assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
    assertFalse(sendNode.getKeys().isEmpty());

    assertFalse(sendNode.isSort(), "The partitioned exchange must not advertise a globally sorted sender stream");
    assertFalse(sendNode.getInputs().get(0) instanceof SortNode,
        "The explicit full sort belongs in the receiving fragment after hash distribution");
  }

  /// Finds the [MailboxSendNode] that feeds the (single) WINDOW stage's input exchange, i.e. the sender side of
  /// the exchange inserted directly below the window. The `prePartitioned` flag lives on this send node.
  private MailboxSendNode findWindowInputSendNode(DispatchableSubPlan dispatchableSubPlan) {
    WindowNode window = findWindowNode(dispatchableSubPlan);
    BaseMailboxReceiveNode receiveNode = findNodeOfType(window, BaseMailboxReceiveNode.class);
    assertNotNull(receiveNode, "Expected the WINDOW input to be a mailbox exchange");
    PlanNode senderRoot =
        dispatchableSubPlan.getQueryStageMap().get(receiveNode.getSenderStageId()).getPlanFragment().getFragmentRoot();
    assertTrue(senderRoot instanceof MailboxSendNode, "Sender fragment root should be a MailboxSendNode");
    return (MailboxSendNode) senderRoot;
  }

  private WindowNode findWindowNode(DispatchableSubPlan dispatchableSubPlan) {
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      WindowNode window = findNodeOfType(fragment.getPlanFragment().getFragmentRoot(), WindowNode.class);
      if (window != null) {
        return window;
      }
    }
    fail("Expected a WINDOW node in the plan");
    throw new AssertionError("unreachable");
  }

  /// The `setOpOptions(is_colocated_by_set_op_keys='true')` hint forces a pre-partitioned (direct) exchange on
  /// every input of a set operation, avoiding the shuffle. Here the inputs project `col3`, which is neither
  /// table's partition column, so without the hint the planner would shuffle. UNION ALL is not covered here: it
  /// gets a local exchange with or without the hint (see [#testUnionAllUsesLocalExchange]).
  @Test(dataProvider = "setOpColocationHintQueries")
  public void testSetOpColocationHintForcesPrePartitionedExchange(String query) {
    List<MailboxSendNode> sendNodes = findSetOpInputSendNodes(_queryEnvironment.planQuery(query));
    for (MailboxSendNode sendNode : sendNodes) {
      assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
      assertTrue(sendNode.isPrePartitioned(),
          "setOpOptions(is_colocated_by_set_op_keys='true') should force a pre-partitioned exchange on every input");
    }
  }

  @DataProvider(name = "setOpColocationHintQueries")
  private Object[][] setOpColocationHintQueries() {
    String hint = "/*+ setOpOptions(is_colocated_by_set_op_keys='true') */";
    return new Object[][]{
        {"SELECT " + hint + " col3 FROM a INTERSECT SELECT col3 FROM b"},
        {"SELECT " + hint + " col3 FROM a EXCEPT SELECT col3 FROM b"},
    };
  }

  /// The hint also lands on the set operation when it is wrapped in an outer `SELECT` that carries the hint (the
  /// hint then attaches to the set operation directly rather than to a branch).
  @Test
  public void testSetOpColocationHintViaOuterSelectWrap() {
    String query = "SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='true') */ * FROM "
        + "(SELECT col3 FROM a INTERSECT SELECT col3 FROM b)";
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(query))) {
      assertTrue(sendNode.isPrePartitioned(), "Hint on the wrapping SELECT should force a pre-partitioned exchange");
    }
  }

  /// When branches carry conflicting hints, the first input that specifies the hint wins and its value is applied to
  /// all inputs (the documented precedence of the rule). Here the first branch forces it on, so both branches are
  /// pre-partitioned even though the second branch sets it to `'false'`.
  @Test
  public void testSetOpColocationHintFirstInputWins() {
    String query = "SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='true') */ col3 FROM a "
        + "INTERSECT SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='false') */ col3 FROM a";
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(query))) {
      assertTrue(sendNode.isPrePartitioned(),
          "The first input's hint value should win and apply to all inputs when branches conflict");
    }
  }

  /// Without the hint and with inputs that are not partitioned by the projected column, the exchanges below a
  /// distinct set operation must be regular (shuffled) exchanges. UNION ALL is exempt: it only concatenates, so it
  /// gets a local exchange instead (see [#testUnionAllUsesLocalExchange]).
  @Test(dataProvider = "shuffledSetOpQueries")
  public void testDistinctSetOpWithoutHintIsNotPrePartitioned(String query) {
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(query))) {
      assertFalse(sendNode.isPrePartitioned(),
          "Without the hint and matching partitioning, the set op exchanges should be a full shuffle");
    }
  }

  @DataProvider(name = "shuffledSetOpQueries")
  private Object[][] shuffledSetOpQueries() {
    return new Object[][]{
        {"SELECT col3 FROM a INTERSECT SELECT col3 FROM b"},
        {"SELECT col3 FROM a EXCEPT SELECT col3 FROM b"},
    };
  }

  /// UNION ALL only concatenates, so any row-to-worker mapping is correct and no redistribution is required. Its
  /// input exchanges are local (SINGLETON) exchanges: the union stage inherits its inputs' workers and the rows are
  /// handed over in place. Note SINGLETON is Pinot's marker for a local exchange, not a gather to one node.
  /// The projected columns ride along as keys -- unused while the exchange stays local, but they let the mailbox
  /// layer promote it to a real hash shuffle when the branches cannot share a worker assignment.
  @Test
  public void testUnionAllUsesLocalExchange() {
    // Both branches read table a, so they resolve to the same workers and the local exchange survives to the plan.
    String query = "SELECT col3 FROM a UNION ALL SELECT col3 FROM a";
    List<MailboxSendNode> sendNodes = findSetOpInputSendNodes(_queryEnvironment.planQuery(query));
    assertFalse(sendNodes.isEmpty());
    for (MailboxSendNode sendNode : sendNodes) {
      assertEquals(sendNode.getDistributionType(), RelDistribution.Type.SINGLETON);
      assertEquals(sendNode.getKeys(), List.of(0),
          "A local UNION ALL exchange should carry the projected columns as keys");
    }
  }

  /// When the branches do not resolve to the same workers -- table a lives on two servers and table b on one -- the
  /// union stage cannot inherit both. It takes the two-worker layout, so branch a is still wired 1-to-1 and stays
  /// SINGLETON, while branch b is promoted to a real hash shuffle on the projected columns. Correct either way for
  /// a concatenation, and the aligned branch still pays nothing.
  @Test
  public void testUnionAllWithMisalignedBranchesShufflesOnlyTheMisalignedOne() {
    String query = "SELECT col3 FROM a UNION ALL SELECT col3 FROM b";
    List<MailboxSendNode> sendNodes = findSetOpInputSendNodes(_queryEnvironment.planQuery(query));
    assertEquals(sendNodes.size(), 2);
    Set<RelDistribution.Type> types = new HashSet<>();
    for (MailboxSendNode sendNode : sendNodes) {
      types.add(sendNode.getDistributionType());
    }
    assertEquals(types, Set.of(RelDistribution.Type.SINGLETON, RelDistribution.Type.HASH_DISTRIBUTED),
        "The aligned branch should stay local and the misaligned one should be promoted to a hash shuffle");
  }

  /// Branches of the SAME WIDTH on DIFFERENT servers still stay local. The union stage adopts one branch's layout,
  /// and the other sends 1-to-1 by worker id -- correct for a concatenation whichever server each worker sits on,
  /// costing a network hop rather than a shuffle. Requiring identical worker maps here would push this into a full
  /// shuffle, which is worse than what it replaces.
  @Test
  public void testUnionAllWithEqualWidthBranchesOnDifferentServersStaysLocal() {
    // Table a lives only on server 1 and table b only on server 2, so both resolve to one worker on disjoint servers.
    QueryEnvironment queryEnvironment = getQueryEnvironment(3, 1, 2, TABLE_SCHEMAS,
        Map.of("a_REALTIME", List.of("a1")), Map.of("b_REALTIME", List.of("b1")), null);
    String query = "SELECT col3 FROM a UNION ALL SELECT col3 FROM b";
    List<MailboxSendNode> sendNodes = findSetOpInputSendNodes(queryEnvironment.planQuery(query));
    assertEquals(sendNodes.size(), 2);
    for (MailboxSendNode sendNode : sendNodes) {
      assertEquals(sendNode.getDistributionType(), RelDistribution.Type.SINGLETON,
          "Equal-width branches should stay local even when their workers sit on different servers");
    }
  }

  /// `setOpOptions(is_colocated_by_set_op_keys='false')` opts UNION ALL out of the local exchange and restores the
  /// full-row hash shuffle.
  @Test
  public void testUnionAllHintFalseRestoresShuffle() {
    String query = "SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='false') */ col3 FROM a "
        + "UNION ALL SELECT col3 FROM b";
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(query))) {
      assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
      assertFalse(sendNode.isPrePartitioned(),
          "setOpOptions(is_colocated_by_set_op_keys='false') should restore the shuffle for UNION ALL");
    }
  }

  /// A non-UNION-ALL set operation's input exchanges shuffle on the full row, so its output is hash distributed on
  /// all of its columns and a downstream exchange keyed on those columns is auto-detected as pre-partitioned.
  /// INTERSECT ALL is used (rather than INTERSECT) so the aggregate above survives planning: a distinct set op's
  /// output is unique on the group keys, which lets Calcite remove the aggregate and its exchange entirely.
  @Test
  public void testSetOpOutputIsHashDistributedOnAllColumns() {
    String query = "SELECT col1, col2, COUNT(*) FROM "
        + "(SELECT col1, col2 FROM a INTERSECT ALL SELECT col1, col2 FROM b) GROUP BY col1, col2";
    MailboxSendNode sendNode = findSendNodeAboveSetOp(_queryEnvironment.planQuery(query));
    assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
    assertTrue(sendNode.isPrePartitioned(),
        "An exchange keyed on all columns of a shuffled set op should auto-detect pre-partitioning");
  }

  /// UNION ALL's output carries no distribution guarantee: a local exchange does not redistribute anything, so it
  /// promises nothing about where equal rows land. A downstream exchange keyed on all of its columns must NOT be
  /// auto-detected as pre-partitioned -- the deduplicating aggregate above it needs a real shuffle to be correct.
  @Test
  public void testUnionAllOutputIsNotTreatedAsHashDistributed() {
    String query = "SELECT col1, col2, COUNT(*) FROM "
        + "(SELECT col1, col2 FROM a UNION ALL SELECT col1, col2 FROM b) GROUP BY col1, col2";
    MailboxSendNode sendNode = findSendNodeAboveSetOp(_queryEnvironment.planQuery(query));
    assertFalse(sendNode.isPrePartitioned(),
        "UNION ALL output must not be treated as hash distributed: its inputs are not shuffled");
  }

  /// `is_colocated_by_set_op_keys='true'` asserts that rows equal across all projected columns already share a
  /// worker, which is exactly the all-column hash distribution. The set op's output is therefore claimed as hash
  /// distributed just as it is for genuinely shuffled inputs, so a downstream exchange keyed on those columns is
  /// auto-detected as pre-partitioned too and the colocation carries all the way up. Same query as
  /// [#testSetOpOutputIsHashDistributedOnAllColumns] plus the hint.
  @Test
  public void testHintedColocatedSetOpOutputIsHashDistributed() {
    String query = "SELECT col1, col2, COUNT(*) FROM "
        + "(SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='true') */ col1, col2 FROM a "
        + "INTERSECT ALL SELECT col1, col2 FROM b) GROUP BY col1, col2";
    MailboxSendNode sendNode = findSendNodeAboveSetOp(_queryEnvironment.planQuery(query));
    assertEquals(sendNode.getDistributionType(), RelDistribution.Type.HASH_DISTRIBUTED);
    assertTrue(sendNode.isPrePartitioned(),
        "A hint-forced colocated set op's output should be treated as hash distributed on all columns");
  }

  /// When each input is declared partitioned by the projected column, the single-column set-op exchange matches the
  /// input partitioning, so the planner auto-detects a pre-partitioned exchange even without the hint. This is the
  /// baseline that [#testSetOpColocationHintFalseDisablesAutoDetected] overrides.
  @Test
  public void testSetOpAutoDetectsPrePartitioningWithoutHint() {
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(AUTO_DETECTED_SET_OP))) {
      assertTrue(sendNode.isPrePartitioned(),
          "A single-column set op over each table's partition column should auto-detect a pre-partitioned exchange");
    }
  }

  /// Setting the hint to `'false'` overrides the planner's automatic detection of pre-partitioning (see
  /// [#testSetOpAutoDetectsPrePartitioningWithoutHint] for the same query without the hint).
  @Test
  public void testSetOpColocationHintFalseDisablesAutoDetected() {
    String query = AUTO_DETECTED_SET_OP.replaceFirst("SELECT",
        "SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='false') */");
    for (MailboxSendNode sendNode : findSetOpInputSendNodes(_queryEnvironment.planQuery(query))) {
      assertFalse(sendNode.isPrePartitioned(),
          "setOpOptions(is_colocated_by_set_op_keys='false') should disable auto-detected pre-partitioning");
    }
  }

  // A set op whose inputs are each declared partitioned by the (single) projected column, so the exchange below the set
  // op matches the input partitioning and the planner auto-detects pre-partitioning.
  private static final String AUTO_DETECTED_SET_OP =
      "SELECT col2 FROM a /*+ tableOptions(partition_function='hashcode', partition_key='col2', partition_size='4') */ "
          + "INTERSECT "
          + "SELECT col1 FROM b /*+ tableOptions(partition_function='hashcode', partition_key='col1', "
          + "partition_size='4') */";

  /// Finds the [MailboxSendNode]s feeding each input exchange of the (single) set-op stage. A set operation has
  /// one mailbox exchange per branch, and the `prePartitioned` flag lives on each branch's send node.
  private List<MailboxSendNode> findSetOpInputSendNodes(DispatchableSubPlan dispatchableSubPlan) {
    SetOpNode setOpNode = null;
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      setOpNode = findNodeOfType(fragment.getPlanFragment().getFragmentRoot(), SetOpNode.class);
      if (setOpNode != null) {
        break;
      }
    }
    assertNotNull(setOpNode, "Expected a SetOp node in the plan");
    List<MailboxSendNode> sendNodes = new ArrayList<>();
    for (PlanNode input : setOpNode.getInputs()) {
      assertTrue(input instanceof MailboxReceiveNode, "Each SetOp input should be a mailbox exchange");
      int senderStageId = ((MailboxReceiveNode) input).getSenderStageId();
      PlanNode senderRoot =
          dispatchableSubPlan.getQueryStageMap().get(senderStageId).getPlanFragment().getFragmentRoot();
      assertTrue(senderRoot instanceof MailboxSendNode, "Sender fragment root should be a MailboxSendNode");
      sendNodes.add((MailboxSendNode) senderRoot);
    }
    assertFalse(sendNodes.isEmpty(), "Expected the SetOp to have input send nodes");
    return sendNodes;
  }

  /// Finds the [MailboxSendNode] at the root of the fragment containing the (single) set-op node, i.e. the exchange
  /// that ships the set operation's output to its consumer stage.
  private MailboxSendNode findSendNodeAboveSetOp(DispatchableSubPlan dispatchableSubPlan) {
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && findNodeOfType(root, SetOpNode.class) != null) {
        return (MailboxSendNode) root;
      }
    }
    throw new AssertionError("Expected a fragment rooted at a MailboxSendNode containing a SetOp node");
  }

  /// When colocation hints are applied to a chain of operations that are all keyed on the same (partition) column, the
  /// whole chain executes without a data shuffle: every hash-distributed exchange in the plan is pre-partitioned. This
  /// covers combinations of colocated joins, window functions and set operations (see [#colocatedChains]). The
  /// join key is `a.col2`/`b.col1` (each table's partition column), so the join is colocated, and the
  /// window and set op keep that same key.
  @Test(dataProvider = "colocatedChains")
  public void testColocatedOperationsChainWithoutShuffle(String description, String query) {
    List<MailboxSendNode> hashSends = findHashSendNodes(_queryEnvironment.planQuery(query));
    assertFalse(hashSends.isEmpty(), "Expected at least one hash exchange in the chain: " + description);
    for (MailboxSendNode sendNode : hashSends) {
      assertTrue(sendNode.isPrePartitioned(),
          "Colocated chain '" + description + "' should have no shuffle, but a hash exchange was not pre-partitioned");
    }
  }

  @DataProvider(name = "colocatedChains")
  private Object[][] colocatedChains() {
    // joinOptions + windowOptions together (attach to the join and window in a single SELECT).
    String joinAndWindowHint = "/*+ joinOptions(is_colocated_by_join_keys='true'), "
        + "windowOptions(is_partitioned_by_window_keys='true') */";
    String joinHint = "/*+ joinOptions(is_colocated_by_join_keys='true') */";
    String windowHint = "/*+ windowOptions(is_partitioned_by_window_keys='true') */";
    String setOpHint = "/*+ setOpOptions(is_colocated_by_set_op_keys='true') */";
    String join = "a JOIN b ON a.col2 = b.col1";
    return new Object[][]{
        {"join -> window",
            "SELECT " + joinAndWindowHint + " a.col2, SUM(a.col3) OVER (PARTITION BY a.col2) FROM " + join},
        {"set op of colocated joins", "SELECT " + setOpHint + " * FROM (SELECT " + joinHint + " a.col2 FROM " + join
            + " UNION ALL SELECT " + joinHint + " a.col2 FROM " + join + ")"},
        {"set op of colocated windows", "SELECT " + setOpHint + " * FROM (SELECT " + windowHint
            + " col2, SUM(col3) OVER (PARTITION BY col2) FROM a UNION ALL SELECT " + windowHint
            + " col2, SUM(col3) OVER (PARTITION BY col2) FROM a)"},
        {"join -> window -> set op", "SELECT " + setOpHint + " * FROM (SELECT " + joinAndWindowHint
            + " a.col2, SUM(a.col3) OVER (PARTITION BY a.col2) FROM " + join + " UNION ALL SELECT " + joinAndWindowHint
            + " a.col2, SUM(a.col3) OVER (PARTITION BY a.col2) FROM " + join + ")"},
    };
  }

  /// Baseline for [#testColocatedOperationsChainWithoutShuffle]: without the colocation hints the same
  /// join -> window chain still shuffles (at least one hash exchange is not pre-partitioned), proving the hints are
  /// what eliminate the shuffles.
  @Test
  public void testChainWithoutColocationHintsStillShuffles() {
    String query = "SELECT a.col2, SUM(a.col3) OVER (PARTITION BY a.col2) FROM a JOIN b ON a.col2 = b.col1";
    List<MailboxSendNode> hashSends = findHashSendNodes(_queryEnvironment.planQuery(query));
    assertTrue(hashSends.stream().anyMatch(sendNode -> !sendNode.isPrePartitioned()),
        "Without the colocation hints, the join -> window chain should contain at least one shuffled hash exchange");
  }

  /// Set-op-specific baseline for the "set op of colocated joins" chain: with
  /// `is_colocated_by_set_op_keys='false'` the set-op exchange is forced back to a shuffle (while the per-branch
  /// joins stay colocated), proving the set-op hint is what keeps the set-op level of the chain colocated.
  @Test
  public void testSetOpChainWithoutSetOpHintShuffles() {
    String join = "a JOIN b ON a.col2 = b.col1";
    String joinHint = "/*+ joinOptions(is_colocated_by_join_keys='true') */";
    String query = "SELECT /*+ setOpOptions(is_colocated_by_set_op_keys='false') */ * FROM (SELECT " + joinHint
        + " a.col2 FROM " + join + " UNION ALL SELECT " + joinHint + " a.col2 FROM " + join + ")";
    List<MailboxSendNode> hashSends = findHashSendNodes(_queryEnvironment.planQuery(query));
    assertTrue(hashSends.stream().anyMatch(sendNode -> !sendNode.isPrePartitioned()),
        "With is_colocated_by_set_op_keys='false', the set-op level of the chain should shuffle");
  }

  /// Collects the [MailboxSendNode] at the root of every hash-distributed stage in the plan (i.e. every
  /// inter-stage hash exchange). A pre-partitioned send is a direct, no-shuffle exchange; a non-pre-partitioned one is
  /// a full shuffle.
  private List<MailboxSendNode> findHashSendNodes(DispatchableSubPlan dispatchableSubPlan) {
    List<MailboxSendNode> sendNodes = new ArrayList<>();
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode
          && ((MailboxSendNode) root).getDistributionType() == RelDistribution.Type.HASH_DISTRIBUTED) {
        sendNodes.add((MailboxSendNode) root);
      }
    }
    return sendNodes;
  }

  /// Finds the DispatchablePlanFragment containing a JoinNode (non-leaf, non-root stage).
  private DispatchablePlanFragment findJoinStage(DispatchableSubPlan dispatchableSubPlan) {
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      int stageId = fragment.getPlanFragment().getFragmentId();
      if (stageId > 0 && fragment.getTableName() == null) {
        PlanNode node = fragment.getPlanFragment().getFragmentRoot();
        if (containsNodeOfType(node, JoinNode.class)) {
          return fragment;
        }
      }
    }
    return null;
  }

  /// Finds the JoinNode in the plan.
  private JoinNode findJoinNode(DispatchableSubPlan dispatchableSubPlan) {
    for (DispatchablePlanFragment fragment : dispatchableSubPlan.getQueryStages()) {
      JoinNode joinNode = findNodeOfType(fragment.getPlanFragment().getFragmentRoot(), JoinNode.class);
      if (joinNode != null) {
        return joinNode;
      }
    }
    return null;
  }

  @SuppressWarnings("unchecked")
  private static <T extends PlanNode> T findNodeOfType(PlanNode node, Class<T> type) {
    if (node == null) {
      return null;
    }
    if (type.isInstance(node)) {
      return (T) node;
    }
    for (PlanNode child : node.getInputs()) {
      T result = findNodeOfType(child, type);
      if (result != null) {
        return result;
      }
    }
    return null;
  }

  private static boolean containsNodeOfType(PlanNode node, Class<? extends PlanNode> type) {
    return findNodeOfType(node, type) != null;
  }

  // --------------------------------------------------------------------------
  // Test Utils.
  // --------------------------------------------------------------------------

  private static void assertNodeTypeNotIn(PlanNode node, List<Class<? extends BasePlanNode>> bannedNodeType) {
    assertFalse(isOneOf(bannedNodeType, node));
    for (PlanNode child : node.getInputs()) {
      assertNodeTypeNotIn(child, bannedNodeType);
    }
  }

  private static boolean isOneOf(List<Class<? extends BasePlanNode>> allowedNodeTypes, PlanNode node) {
    for (Class<? extends BasePlanNode> allowedNodeType : allowedNodeTypes) {
      if (node.getClass() == allowedNodeType) {
        return true;
      }
    }
    return false;
  }

  @Test
  public void testCompilesInSubquery() {
    // The broker runs the subquery before it compiles the query, but the paths that only compile queries accept
    // IN_SUBQUERY too. They see the tables outside the subquery only.
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile(
        "SELECT COUNT(*) FROM a WHERE IN_SUBQUERY(col1, 'SELECT IDSET(col1) FROM b') = 1")) {
      assertEquals(compiledQuery.getTableNames(), Set.of("a"));
    }
    assertTrue(_queryEnvironment.canCompileQuery(
        "SELECT inSubquery(col3, 'SELECT IDSET(col3) FROM b') FROM a WHERE INSUBQUERY(col2, 'SELECT 1') = 0"));
  }

  @Test
  public void testValidate() {
    _queryEnvironment.validate(CalciteSqlParser.compileToSqlNodeAndOptions("SELECT col1 FROM a WHERE col3 > 1"));

    // A correlated subquery does not validate on its own
    expectThrows(QueryException.class, () -> _queryEnvironment.validate(
        CalciteSqlParser.compileToSqlNodeAndOptions("SELECT IDSET(b.col1) FROM b WHERE b.col2 = a.col2")));

    // An invalid option fails before the validation starts, but is reported the same way
    SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions("SELECT col1 FROM a");
    sqlNodeAndOptions.getOptions().put(QueryOptionKey.INFER_PARTITION_HINT, "foo");
    QueryException exception =
        expectThrows(QueryException.class, () -> _queryEnvironment.validate(sqlNodeAndOptions));
    assertEquals(exception.getErrorCode(), QueryErrorCode.QUERY_VALIDATION);
    assertTrue(exception.getMessage().contains(QueryOptionKey.INFER_PARTITION_HINT), exception.getMessage());
  }

  @Test
  public void testValueWithTimeRejectsUnsupportedDataArgument() {
    // The two-argument form infers the data type from the data argument, which cannot be multi-value.
    QueryException exception = expectThrows(QueryException.class, () -> _queryEnvironment.explainQuery(
        "SELECT FIRST_WITH_TIME(mcol1, ts) FROM e", RANDOM_REQUEST_ID_GEN.nextLong()));
    assertEquals(exception.getErrorCode(), QueryErrorCode.QUERY_PLANNING);
    assertTrue(
        exception.getMessage().contains("Unsupported data type for FIRSTWITHTIME(dataColumn, timeColumn): ARRAY"),
        exception.getMessage());
  }

  @DataProvider(name = "testQueryExceptionDataProvider")
  private Object[][] provideQueriesWithException() {
    return new Object[][]{
        // wrong table is being used after JOIN
        new Object[]{"SELECT b.col1 - a.col3 FROM a JOIN c ON a.col1 = c.col3", "Table 'b' not found"},
        // non-agg column not being grouped
        new Object[]{"SELECT a.col1, SUM(a.col3) FROM a", "'a.col1' is not being grouped"},
        // empty IN clause fails compilation
        new Object[]{"SELECT a.col1 FROM a WHERE a.col1 IN ()", "Encountered \"\" at line"},
        // AT TIME ZONE should fail
        new Object[]{"SELECT a.col1 AT TIME ZONE 'PST' FROM a", "No match found for function signature AT_TIME_ZONE"},
    };
  }

  @DataProvider(name = "testQueryLogicalPlanDataProvider")
  private Object[][] provideQueriesWithExplainedLogicalPlan() {
    //@formatter:off
    return new Object[][] {
        new Object[]{"EXPLAIN PLAN INCLUDING ALL ATTRIBUTES AS JSON FOR SELECT col1, col3 FROM a",
          "{\n"
              + "  \"rels\": [\n"
              + "    {\n"
              + "      \"id\": \"0\",\n"
              + "      \"relOp\": \"org.apache.pinot.calcite.rel.logical.PinotLogicalTableScan\",\n"
              + "      \"table\": [\n"
              + "        \"default\",\n"
              + "        \"a\"\n"
              + "      ],\n"
              + "      \"inputs\": [],\n"
              + "      \"type\": \"PinotLogicalTableScan\"\n"
              + "    },\n"
              + "    {\n"
              + "      \"id\": \"1\",\n"
              + "      \"relOp\": \"LogicalProject\",\n"
              + "      \"fields\": [\n"
              + "        \"col1\",\n"
              + "        \"col3\"\n"
              + "      ],\n"
              + "      \"exprs\": [\n"
              + "        {\n"
              + "          \"input\": 0,\n"
              + "          \"name\": \"$0\"\n"
              + "        },\n"
              + "        {\n"
              + "          \"input\": 2,\n"
              + "          \"name\": \"$2\"\n"
              + "        }\n"
              + "      ],\n"
              + "      \"type\": \"LogicalProject\"\n"
              + "    }\n"
              + "  ]\n"
              + "}"},
        new Object[]{"EXPLAIN PLAN EXCLUDING ATTRIBUTES AS DOT FOR SELECT col1, COUNT(*) FROM a GROUP BY col1",
          "Execution Plan\n"
              + "digraph {\n"
              + "\"PinotLogicalExchange\\n\" -> \"PinotLogicalAggregat\\ne\\n\" [label=\"0\"]\n"
              + "\"PinotLogicalAggregat\\ne\\n\" -> \"PinotLogicalExchange\\n\" [label=\"0\"]\n"
              + "\"PinotLogicalTableSca\\nn\\n\" -> \"PinotLogicalAggregat\\ne\\n\" [label=\"0\"]\n"
              + "}\n"
        },
        new Object[]{"EXPLAIN PLAN FOR SELECT a.col1, b.col3 FROM a JOIN b ON a.col1 = b.col1",
          "Execution Plan\n"
              + "LogicalProject(col1=[$0], col3=[$2])\n"
              + "  LogicalJoin(condition=[=($0, $1)], joinType=[inner])\n"
              + "    PinotLogicalExchange(distribution=[hash[0]])\n"
              + "      LogicalProject(col1=[$0])\n"
              + "        PinotLogicalTableScan(table=[[default, a]])\n"
              + "    PinotLogicalExchange(distribution=[hash[0]])\n"
              + "      LogicalProject(col1=[$0], col3=[$2])\n"
              + "        PinotLogicalTableScan(table=[[default, b]])\n"
        },
    };
    //@formatter:on
  }

  @Test
  public void testEnrichedJoinRuleIsNoOp() {
    // Enriched joins were removed. A query still requesting the JoinToEnrichedJoin rule via usePlannerRules must
    // plan successfully (no failure for the unknown/disabled rule) and must NOT produce an enriched join — the
    // project stays above an ordinary join. See QueryEnvironment where the rule is intentionally not registered.
    String query = "SET usePlannerRules='JoinToEnrichedJoin'; "
        + "EXPLAIN PLAN FOR SELECT a.col1 + b.col1 FROM a JOIN b ON a.col1 = b.col1";
    String explain = _queryEnvironment.explainQuery(query, RANDOM_REQUEST_ID_GEN.nextLong());
    assertFalse(explain.contains("EnrichedJoin"),
        "usePlannerRules=JoinToEnrichedJoin must be a no-op, got:\n" + explain);
    assertTrue(explain.contains("LogicalJoin"), "expected an ordinary LogicalJoin, got:\n" + explain);
  }

  /// `generateArray` on literal arguments must not fold into an array literal. The array would be serialized into the
  /// plan of every worker, while the workers only need the three arguments to generate it themselves.
  @Test
  public void testGenerateArrayIsNotFolded() {
    String explain = _queryEnvironment.explainQuery(
        "EXPLAIN PLAN FOR SELECT grid.ts FROM UNNEST(generateArray(0, 6, 2)) AS grid(ts)",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("GENERATEARRAY(0, 6, 2)"), "expected an unfolded generateArray call, got:\n" + explain);
    assertFalse(explain.contains("ARRAY(0, 2, 4, 6)"), "expected no folded array literal, got:\n" + explain);
  }

  /// Folding a scalar function returning a primitive array used to fail in
  /// [org.apache.pinot.calcite.rel.rules.PinotEvaluateLiteralRule], which read the elements by casting to `Object[]`
  /// -- a cast a `long[]` cannot satisfy.
  @Test
  public void testPrimitiveArrayFunctionFoldsIntoAnArrayLiteral() {
    String explain = _queryEnvironment.explainQuery(
        "EXPLAIN PLAN FOR SELECT grid.ts FROM UNNEST(generateLongArray(0, 6, 2)) AS grid(ts)",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("ARRAY(0:BIGINT, 2:BIGINT, 4:BIGINT, 6:BIGINT)"),
        "expected a folded array literal, got:\n" + explain);
  }

  /// The element type is the widest of the argument types, so a time grid in epoch millis stays a LONG sequence
  /// instead of overflowing an INT, and a fractional increment makes the whole sequence DOUBLE.
  @Test
  public void testGenerateArrayElementTypeFollowsItsArguments() {
    assertEquals(generateArrayElementType("0, 6, 2"), SqlTypeName.INTEGER);
    assertEquals(generateArrayElementType("0, 6"), SqlTypeName.INTEGER);
    assertEquals(generateArrayElementType("1633078800000, 1633080600000, 1800000"), SqlTypeName.BIGINT);
    assertEquals(generateArrayElementType("0, 1633080600000, 1800000"), SqlTypeName.BIGINT);
    assertEquals(generateArrayElementType("CAST(0 AS FLOAT), CAST(1 AS FLOAT), CAST(0.5 AS FLOAT)"),
        SqlTypeName.REAL);
    assertEquals(generateArrayElementType("0, 1, 0.5"), SqlTypeName.DOUBLE);
    // The plan converts these decimals to INT, LONG and DOUBLE, so execution picks those element types.
    assertEquals(generateArrayElementType("CAST(0 AS DECIMAL(10, 0)), 4"), SqlTypeName.INTEGER);
    assertEquals(generateArrayElementType("CAST(0 AS DECIMAL(12, 0)), 4"), SqlTypeName.BIGINT);
    assertEquals(generateArrayElementType("CAST(0 AS DECIMAL(5, 2)), 4"), SqlTypeName.DOUBLE);
  }

  /// The function returns null when an argument is null. If the inferred type did not allow null, Calcite would drop
  /// the fallback of a `COALESCE` that follows the call.
  @Test
  public void testGenerateArrayTypeAllowsNullWhenAnArgumentDoes() {
    assertTrue(generateArrayType("CAST(NULL AS INTEGER), 4").isNullable());
    assertFalse(generateArrayType("0, 4").isNullable());
    String explain = _queryEnvironment.explainQuery("EXPLAIN PLAN FOR SELECT g.x FROM "
        + "UNNEST(COALESCE(generateArray(CAST(NULL AS INTEGER), 4), ARRAY[7])) AS g(x)",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("ARRAY(7)"), "expected the COALESCE fallback, got:\n" + explain);
  }

  @Test
  public void testAggregateFunctionRewritePreservesSum0EmptyContract() {
    String explain = _queryEnvironment.explainQuery(
        "SET autoRewriteAggregationType=true; EXPLAIN PLAN FOR SELECT SUM(a.col3) FROM a",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(explain.contains("SUMINT("), "expected SUM0 to be rewritten to SUMINT, got:\n" + explain);
    assertTrue(explain.contains("CASE(IS NOT NULL($0), $0, 0:BIGINT)"),
        "expected rewritten SUM0 to preserve empty-is-zero contract, got:\n" + explain);

    String unionCountExplain = _queryEnvironment.explainQuery(
        "SET autoRewriteAggregationType=true; EXPLAIN PLAN FOR "
            + "SELECT COUNT(*) FROM (SELECT col1 FROM a UNION ALL SELECT col1 FROM b) t",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(unionCountExplain.contains("SUMLONG("),
        "expected rolled-up SUM0 to be rewritten to SUMLONG, got:\n" + unionCountExplain);
    assertTrue(unionCountExplain.contains("CASE(IS NOT NULL($0), $0, 0:BIGINT)"),
        "expected rolled-up SUM0 rewrite to coalesce NULL to 0, got:\n" + unionCountExplain);

    // Non-empty GROUP BY over a non-nullable operand cannot produce NULL for SUMINT/SUMLONG, so no COALESCE
    // wrapper Project should be inserted and SortAggregate group trim must stay intact.
    String groupTrimExplain = _queryEnvironment.explainQuery(
        "SET autoRewriteAggregationType=true; EXPLAIN PLAN FOR "
            + "SELECT /*+ aggOptions(is_enable_group_trim='true') */ a.col1, SUM(a.col3) AS total "
            + "FROM a GROUP BY a.col1 ORDER BY total DESC LIMIT 10",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(groupTrimExplain.contains("SUMINT("),
        "expected SUM0 to be rewritten to SUMINT, got:\n" + groupTrimExplain);
    assertFalse(groupTrimExplain.contains("IS NOT NULL"),
        "expected no redundant COALESCE wrapper for non-nullable GROUP BY, got:\n" + groupTrimExplain);
    assertTrue(groupTrimExplain.contains("limit=[10]"),
        "expected SortAggregate group trim to remain enabled, got:\n" + groupTrimExplain);

    // ROLLUP includes an empty grouping set (), so rewritten SUM0 must still be coalesced to 0.
    String rollupExplain = _queryEnvironment.explainQuery(
        "SET autoRewriteAggregationType=true; EXPLAIN PLAN FOR "
            + "SELECT a.col1, SUM(a.col3) FROM a GROUP BY ROLLUP(a.col1)",
        RANDOM_REQUEST_ID_GEN.nextLong());
    assertTrue(rollupExplain.contains("SUMINT("),
        "expected ROLLUP SUM0 to be rewritten to SUMINT, got:\n" + rollupExplain);
    assertTrue(rollupExplain.contains("CASE(IS NOT NULL($1), $1, 0:BIGINT)"),
        "expected ROLLUP SUM0 rewrite to coalesce NULL to 0 for the empty grouping set, got:\n" + rollupExplain);
  }

  private SqlTypeName generateArrayElementType(String arguments) {
    String query = "SELECT grid.ts FROM UNNEST(generateArray(" + arguments + ")) AS grid(ts)";
    return _queryEnvironment.compile(query).getRelRoot().validatedRowType.getFieldList().get(0).getType()
        .getSqlTypeName();
  }

  private RelDataType generateArrayType(String arguments) {
    String query = "SELECT generateArray(" + arguments + ") AS grid FROM a";
    return _queryEnvironment.compile(query).getRelRoot().validatedRowType.getFieldList().get(0).getType();
  }
}
