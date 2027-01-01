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
package org.apache.pinot.calcite.rex;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.pinot.calcite.rel.rules.PinotEvaluateLiteralRule;
import org.apache.pinot.calcite.sql.fun.PinotOperatorTable;
import org.apache.pinot.query.type.TypeFactory;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


/// Differential regression suite verifying that [PinotRexExecutor] (SQL-to-rel / `RexSimplify` /
/// `FILTER_REDUCE_EXPRESSIONS`) and [PinotEvaluateLiteralRule] (Hep) agree on Pinot runtime semantics across casts,
/// arithmetic, CASE/COALESCE, comparisons, boolean logic, null propagation, intervals, functions, arrays, and implicit
/// coercions, with zero Calcite Janino codegen.
public class ConstantFoldingDifferentialTest {

  private enum Outcome {
    BOTH_FOLDED_EXACT_MATCH,
    BOTH_UNFOLDED,
    SAME_VALUE_DIFF_TYPE,
    VALUE_DIVERGENCE,
    ONLY_EXECUTOR_FOLDED,
    ONLY_RULE_FOLDED,
    RULE_THREW_EXECUTOR_UNFOLDED,
    RULE_THREW_EXECUTOR_FOLDED,
    EXECUTOR_THREW
  }

  private record Case(String category, String description, RexNode expr) {
  }

  private record DiffResult(Case testCase, Outcome outcome, String executorSummary, String ruleSummary) {
  }

  @Test
  @SuppressWarnings("try")
  public void testExecutorAndLiteralRuleAgreeOnPinotSemanticsWithoutCodegen() {
    TypeFactory typeFactory = new TypeFactory();
    LiteralRexBuilder rexBuilder = new LiteralRexBuilder(typeFactory);
    List<Case> cases = new ArrayList<>();

    addStringCastCases(cases, rexBuilder, typeFactory);
    addNumericCastCases(cases, rexBuilder, typeFactory);
    addTemporalAndBinaryCastCases(cases, rexBuilder, typeFactory);
    addNullCastAndNullabilityCases(cases, rexBuilder, typeFactory);
    addArithmeticCases(cases, rexBuilder, typeFactory);
    addIntervalCases(cases, rexBuilder, typeFactory);
    addCaseAndCoalesceCases(cases, rexBuilder, typeFactory);
    addComparisonAndBooleanCases(cases, rexBuilder, typeFactory);
    addFunctionCases(cases, rexBuilder, typeFactory);
    addArrayCases(cases, rexBuilder, typeFactory);
    addImplicitCoercionCases(cases, rexBuilder, typeFactory);

    Map<Outcome, Integer> totals = new EnumMap<>(Outcome.class);
    for (Outcome o : Outcome.values()) {
      totals.put(o, 0);
    }
    List<DiffResult> unexpected = new ArrayList<>();
    AtomicInteger codegenCount = new AtomicInteger();

    try (Hook.Closeable ignored = Hook.EXPRESSION_REDUCER.addThread(
        (Consumer<Object>) event -> codegenCount.incrementAndGet())) {
      for (Case c : cases) {
        DiffResult result = compare(c, rexBuilder, typeFactory);
        totals.merge(result.outcome(), 1, Integer::sum);
        if (result.outcome() == Outcome.VALUE_DIVERGENCE
            || result.outcome() == Outcome.ONLY_RULE_FOLDED
            || result.outcome() == Outcome.RULE_THREW_EXECUTOR_FOLDED
            || result.outcome() == Outcome.EXECUTOR_THREW) {
          unexpected.add(result);
        }
      }
    }

    assertEquals(codegenCount.get(), 0, "PinotRexExecutor must never trigger Calcite Janino codegen");
    assertTrue(unexpected.isEmpty(),
        "Unexpected divergences between PinotRexExecutor and PinotEvaluateLiteralRule (" + unexpected.size()
            + "):\n" + formatDiffs(unexpected));
    assertTrue(totals.get(Outcome.BOTH_FOLDED_EXACT_MATCH) + totals.get(Outcome.SAME_VALUE_DIFF_TYPE) > 300,
        "Expected wide folding coverage across the corpus, got totals: " + totals);
  }

  private static String formatDiffs(List<DiffResult> diffs) {
    StringBuilder sb = new StringBuilder();
    for (DiffResult r : diffs) {
      sb.append(String.format("[%s] (%s) %s%n    Executor: %s%n    Rule    : %s%n",
          r.outcome(), r.testCase().category(), r.testCase().description(), r.executorSummary(), r.ruleSummary()));
    }
    return sb.toString();
  }

  private static void addStringCastCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType charType = tf.createSqlType(SqlTypeName.CHAR, 32);

    // String -> Integer types
    for (SqlTypeName targetName : List.of(SqlTypeName.TINYINT, SqlTypeName.SMALLINT, SqlTypeName.INTEGER,
        SqlTypeName.BIGINT)) {
      RelDataType target = tf.createSqlType(targetName);
      for (String v : List.of("0", "42", "-42", " 42 ", "\t42\n", "+42", "1.5", "1e3", "128", "32768",
          "2147483647", "2147483648", "9223372036854775807", "9223372036854775808", "", "invalid")) {
        cases.add(new Case("CAST_STRING_TO_INT", "CAST('" + escape(v) + "' AS " + targetName + ")",
            b.makeAbstractCast(target, b.stringLiteral(v, varchar), false)));
      }
    }

    // String -> Unsigned types
    for (SqlTypeName targetName : List.of(SqlTypeName.UTINYINT, SqlTypeName.USMALLINT, SqlTypeName.UINTEGER,
        SqlTypeName.UBIGINT)) {
      RelDataType target = tf.createSqlType(targetName);
      for (String v : List.of("1", "255", "-1")) {
        cases.add(new Case("CAST_STRING_TO_UNSIGNED", "CAST('" + v + "' AS " + targetName + ")",
            b.makeAbstractCast(target, b.stringLiteral(v, varchar), false)));
      }
    }

    // String -> Float/Real/Double
    for (SqlTypeName targetName : List.of(SqlTypeName.FLOAT, SqlTypeName.REAL, SqlTypeName.DOUBLE)) {
      RelDataType target = tf.createSqlType(targetName);
      for (String v : List.of("0", "1.25", "-1.5", " 1.25 ", "1e100", "NaN", "Infinity", "-Infinity", "invalid")) {
        cases.add(new Case("CAST_STRING_TO_FLOAT", "CAST('" + v + "' AS " + targetName + ")",
            b.makeAbstractCast(target, b.stringLiteral(v, varchar), false)));
      }
    }

    // String -> Decimal (bounded and Pinot default unbounded)
    for (RelDataType target : List.of(
        tf.createSqlType(SqlTypeName.DECIMAL, 5, 2),
        tf.createSqlType(SqlTypeName.DECIMAL, 10, 0),
        tf.createSqlType(SqlTypeName.DECIMAL))) {
      for (String v : List.of("123.45", "123.455", "-123.455", "999.995", " 1.25 ", "12345678901234567890.12345",
          "invalid")) {
        cases.add(new Case("CAST_STRING_TO_DECIMAL", "CAST('" + v + "' AS " + target + ")",
            b.makeAbstractCast(target, b.stringLiteral(v, varchar), false)));
      }
    }

    // String -> Boolean
    RelDataType boolType = tf.createSqlType(SqlTypeName.BOOLEAN);
    for (String v : List.of("true", "TRUE", "false", "FALSE", " true ", "1", "0", "yes", "no", "t", "f", "",
        "invalid")) {
      cases.add(new Case("CAST_STRING_TO_BOOLEAN", "CAST('" + v + "' AS BOOLEAN)",
          b.makeAbstractCast(boolType, b.stringLiteral(v, varchar), false)));
    }

    // String -> Timestamp / Date / Time
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
    RelDataType ts0 = tf.createSqlType(SqlTypeName.TIMESTAMP, 0);
    for (String v : List.of("2026-09-01 00:00:00", "2026-09-01 12:34:56.123", "2026-09-01 12:34:56.123456789",
        "2026-09-01 23:59:59.9999", "1969-12-31 23:59:59.999", "2026-09-01", " 2026-09-01 12:34:56 ",
        "2026-09-01T12:34:56Z", "2026-09-01T12:34:56.123Z", "2026-09-01 12:34:56+02:00",
        "1788266096123", "2026-02-30 00:00:00", "", "invalid")) {
      cases.add(new Case("CAST_STRING_TO_TIMESTAMP", "CAST('" + v + "' AS TIMESTAMP(3))",
          b.makeAbstractCast(ts3, b.stringLiteral(v, varchar), false)));
    }
    cases.add(new Case("CAST_STRING_TO_TIMESTAMP", "CAST('2026-09-01 12:34:56.987' AS TIMESTAMP(0))",
        b.makeAbstractCast(ts0, b.stringLiteral("2026-09-01 12:34:56.987", varchar), false)));

    RelDataType dateType = tf.createSqlType(SqlTypeName.DATE);
    for (String v : List.of("2026-09-01", "1969-12-31", " 2026-09-01 ", "2026-02-30", "invalid")) {
      cases.add(new Case("CAST_STRING_TO_DATE", "CAST('" + v + "' AS DATE)",
          b.makeAbstractCast(dateType, b.stringLiteral(v, varchar), false)));
    }

    RelDataType time3 = tf.createSqlType(SqlTypeName.TIME, 3);
    for (String v : List.of("12:34:56", "12:34:56.789", "25:00:00", "invalid")) {
      cases.add(new Case("CAST_STRING_TO_TIME", "CAST('" + v + "' AS TIME(3))",
          b.makeAbstractCast(time3, b.stringLiteral(v, varchar), false)));
    }

    // String -> CHAR / VARCHAR / BINARY / VARBINARY / UUID
    for (RelDataType target : List.of(
        tf.createSqlType(SqlTypeName.CHAR, 3),
        tf.createSqlType(SqlTypeName.VARCHAR, 3),
        tf.createSqlType(SqlTypeName.VARCHAR),
        tf.createSqlType(SqlTypeName.BINARY, 3),
        tf.createSqlType(SqlTypeName.VARBINARY),
        tf.createSqlType(SqlTypeName.UUID))) {
      for (String v : List.of("ab", "abcdef", "0102", "123e4567-e89b-12d3-a456-426614174000", "")) {
        cases.add(new Case("CAST_STRING_TO_STR_BIN_UUID", "CAST('" + v + "' AS " + target + ")",
            b.makeAbstractCast(target, b.stringLiteral(v, charType), false)));
      }
    }
  }

  private static void addNumericCastCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType bigintType = tf.createSqlType(SqlTypeName.BIGINT);
    RelDataType floatType = tf.createSqlType(SqlTypeName.FLOAT);
    RelDataType realType = tf.createSqlType(SqlTypeName.REAL);
    RelDataType doubleType = tf.createSqlType(SqlTypeName.DOUBLE);
    RelDataType dec52 = tf.createSqlType(SqlTypeName.DECIMAL, 5, 2);
    RelDataType boolType = tf.createSqlType(SqlTypeName.BOOLEAN);
    RelDataType varcharType = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);

    List<Map.Entry<String, RexNode>> sources = List.of(
        Map.entry("INT(0)", b.makeExactLiteral(BigDecimal.ZERO, intType)),
        Map.entry("INT(1)", b.makeExactLiteral(BigDecimal.ONE, intType)),
        Map.entry("INT(-5)", b.makeExactLiteral(BigDecimal.valueOf(-5), intType)),
        Map.entry("INT(2147483647)", b.makeExactLiteral(BigDecimal.valueOf(Integer.MAX_VALUE), intType)),
        Map.entry("BIGINT(2147483648)", b.makeExactLiteral(BigDecimal.valueOf(2147483648L), bigintType)),
        Map.entry("BIGINT(1700000000000)", b.makeExactLiteral(BigDecimal.valueOf(1700000000000L), bigintType)),
        Map.entry("DOUBLE(1.5)", b.makeApproxLiteral(BigDecimal.valueOf(1.5), doubleType)),
        Map.entry("DOUBLE(-1.5)", b.makeApproxLiteral(BigDecimal.valueOf(-1.5), doubleType)),
        Map.entry("DOUBLE(1.6)", b.makeApproxLiteral(BigDecimal.valueOf(1.6), doubleType)),
        Map.entry("DOUBLE(1e20)", b.makeApproxLiteral(BigDecimal.valueOf(1e20), doubleType)),
        Map.entry("DECIMAL(123.455)",
            b.makeExactLiteral(new BigDecimal("123.455"), tf.createSqlType(SqlTypeName.DECIMAL, 6, 3))),
        Map.entry("BOOLEAN(true)", b.makeLiteral(true)),
        Map.entry("BOOLEAN(false)", b.makeLiteral(false))
    );

    List<RelDataType> targets = List.of(intType, bigintType, floatType, realType, doubleType, dec52, boolType,
        varcharType, ts3);

    for (Map.Entry<String, RexNode> src : sources) {
      for (RelDataType target : targets) {
        if (src.getValue().getType().equals(target)) {
          continue;
        }
        cases.add(new Case("CAST_NUMERIC_BOOL", "CAST(" + src.getKey() + " AS " + target + ")",
            b.makeAbstractCast(target, src.getValue(), false)));
      }
    }
  }

  private static void addTemporalAndBinaryCastCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
    RelDataType dateType = tf.createSqlType(SqlTypeName.DATE);
    RelDataType time3 = tf.createSqlType(SqlTypeName.TIME, 3);
    RelDataType varbin = tf.createSqlType(SqlTypeName.VARBINARY);

    RexNode tsLit = b.makeTimestampLiteral(new TimestampString("2026-09-01 12:34:56.123"), 3);
    RexNode dateLit = b.makeDateLiteral(new DateString("2026-09-01"));
    RexNode timeLit = b.makeTimeLiteral(new TimeString("12:34:56.123"), 3);
    RexNode binLit = b.makeBinaryLiteral(new ByteString(new byte[]{0x01, 0x02, (byte) 0xAB}));

    for (RelDataType target : List.of(
        tf.createSqlType(SqlTypeName.BIGINT),
        tf.createSqlType(SqlTypeName.INTEGER),
        tf.createSqlType(SqlTypeName.DOUBLE),
        tf.createSqlType(SqlTypeName.VARCHAR),
        dateType, time3)) {
      cases.add(new Case("CAST_TEMPORAL", "CAST(TIMESTAMP '2026-09-01 12:34:56.123' AS " + target + ")",
          b.makeAbstractCast(target, tsLit, false)));
    }
    for (RelDataType target : List.of(ts3, tf.createSqlType(SqlTypeName.VARCHAR),
        tf.createSqlType(SqlTypeName.INTEGER), tf.createSqlType(SqlTypeName.BIGINT))) {
      cases.add(new Case("CAST_TEMPORAL", "CAST(DATE '2026-09-01' AS " + target + ")",
          b.makeAbstractCast(target, dateLit, false)));
    }
    cases.add(new Case("CAST_TEMPORAL", "CAST(TIME '12:34:56.123' AS VARCHAR)",
        b.makeAbstractCast(tf.createSqlType(SqlTypeName.VARCHAR), timeLit, false)));
    cases.add(new Case("CAST_BINARY", "CAST(X'0102AB' AS VARCHAR)",
        b.makeAbstractCast(tf.createSqlType(SqlTypeName.VARCHAR), binLit, false)));
    cases.add(new Case("CAST_BINARY", "CAST(X'0102AB' AS VARBINARY)",
        b.makeAbstractCast(varbin, binLit, false)));
  }

  private static void addNullCastAndNullabilityCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType nullableVarchar = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.VARCHAR), true);
    RelDataType nullableInt = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.INTEGER), true);
    RelDataType nullableDouble = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.DOUBLE), true);
    RelDataType nullableTs = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.TIMESTAMP, 3), true);
    RelDataType nullableBool = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.BOOLEAN), true);
    RelDataType nullableDec = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.DECIMAL, 10, 2), true);

    for (RelDataType target : List.of(nullableInt, nullableDouble, nullableTs, nullableBool, nullableDec,
        nullableVarchar)) {
      cases.add(new Case("NULL_AND_NULLABILITY", "CAST(NULL:VARCHAR AS " + target + ")",
          b.makeAbstractCast(target, b.makeNullLiteral(nullableVarchar), false)));
      cases.add(new Case("NULL_AND_NULLABILITY", "CAST(NULL:INT AS " + target + ")",
          b.makeAbstractCast(target, b.makeNullLiteral(nullableInt), false)));
    }
    // Non-null literal cast to nullable target
    cases.add(new Case("NULL_AND_NULLABILITY", "CAST('42' AS INTEGER NULL)",
        b.makeAbstractCast(nullableInt, b.stringLiteral("42", tf.createSqlType(SqlTypeName.VARCHAR)), false)));
    cases.add(new Case("NULL_AND_NULLABILITY", "CAST(1 AS DOUBLE NULL)",
        b.makeAbstractCast(nullableDouble, b.makeExactLiteral(BigDecimal.ONE), false)));
    // Null propagation in operators & functions
    RexNode nullInt = b.makeNullLiteral(nullableInt);
    RexNode one = b.makeExactLiteral(BigDecimal.ONE);
    cases.add(new Case("NULL_AND_NULLABILITY", "NULL + 1",
        b.makeCall(nullableInt, SqlStdOperatorTable.PLUS, List.of(nullInt, one))));
    cases.add(new Case("NULL_AND_NULLABILITY", "1 + NULL",
        b.makeCall(nullableInt, SqlStdOperatorTable.PLUS, List.of(one, nullInt))));
    cases.add(new Case("NULL_AND_NULLABILITY", "UPPER(NULL)",
        b.makeCall(nullableVarchar, SqlStdOperatorTable.UPPER, List.of(b.makeNullLiteral(nullableVarchar)))));
    cases.add(new Case("NULL_AND_NULLABILITY", "ABS(NULL)",
        b.makeCall(nullableInt, SqlStdOperatorTable.ABS, List.of(nullInt))));
  }

  private static void addArithmeticCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType bigintType = tf.createSqlType(SqlTypeName.BIGINT);
    RelDataType doubleType = tf.createSqlType(SqlTypeName.DOUBLE);
    RelDataType decType = tf.createSqlType(SqlTypeName.DECIMAL, 10, 2);

    RexNode i5 = b.makeExactLiteral(BigDecimal.valueOf(5), intType);
    RexNode i2 = b.makeExactLiteral(BigDecimal.valueOf(2), intType);
    RexNode im5 = b.makeExactLiteral(BigDecimal.valueOf(-5), intType);
    RexNode i0 = b.makeExactLiteral(BigDecimal.ZERO, intType);
    RexNode iMax = b.makeExactLiteral(BigDecimal.valueOf(Integer.MAX_VALUE), intType);
    RexNode iMin = b.makeExactLiteral(BigDecimal.valueOf(Integer.MIN_VALUE), intType);
    RexNode i1 = b.makeExactLiteral(BigDecimal.ONE, intType);
    RexNode i3600000 = b.makeExactLiteral(BigDecimal.valueOf(3600000), intType);
    RexNode i100000 = b.makeExactLiteral(BigDecimal.valueOf(100000), intType);
    RexNode lMax = b.makeExactLiteral(BigDecimal.valueOf(Long.MAX_VALUE), bigintType);
    RexNode l1 = b.makeExactLiteral(BigDecimal.ONE, bigintType);
    RexNode d1 = b.makeApproxLiteral(BigDecimal.ONE, doubleType);
    RexNode d3 = b.makeApproxLiteral(BigDecimal.valueOf(3), doubleType);
    RexNode d0 = b.makeApproxLiteral(BigDecimal.ZERO, doubleType);
    RexNode dec10 = b.makeExactLiteral(new BigDecimal("10.00"), decType);
    RexNode dec3 = b.makeExactLiteral(new BigDecimal("3.00"), decType);

    cases.add(new Case("ARITHMETIC", "5 + 2 (INT)", b.makeCall(intType, SqlStdOperatorTable.PLUS, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "5 - 2 (INT)", b.makeCall(intType, SqlStdOperatorTable.MINUS, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "5 * 2 (INT)",
        b.makeCall(intType, SqlStdOperatorTable.MULTIPLY, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "5 / 2 (INT -> INT)",
        b.makeCall(intType, SqlStdOperatorTable.DIVIDE, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "-5 / 2 (INT -> INT)",
        b.makeCall(intType, SqlStdOperatorTable.DIVIDE, List.of(im5, i2))));
    cases.add(new Case("ARITHMETIC", "5 / 2 (INT -> DOUBLE)",
        b.makeCall(doubleType, SqlStdOperatorTable.DIVIDE, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "5 MOD 2", b.makeCall(intType, SqlStdOperatorTable.MOD, List.of(i5, i2))));
    cases.add(new Case("ARITHMETIC", "-5 MOD 2", b.makeCall(intType, SqlStdOperatorTable.MOD, List.of(im5, i2))));
    cases.add(new Case("ARITHMETIC", "INT_MAX + 1 (overflow)",
        b.makeCall(intType, SqlStdOperatorTable.PLUS, List.of(iMax, i1))));
    cases.add(new Case("ARITHMETIC", "3600000 * 100000 (INT overflow)",
        b.makeCall(intType, SqlStdOperatorTable.MULTIPLY, List.of(i3600000, i100000))));
    cases.add(new Case("ARITHMETIC", "LONG_MAX + 1 (overflow)",
        b.makeCall(bigintType, SqlStdOperatorTable.PLUS, List.of(lMax, l1))));
    cases.add(new Case("ARITHMETIC", "5 / 0 (INT div by zero)",
        b.makeCall(intType, SqlStdOperatorTable.DIVIDE, List.of(i5, i0))));
    cases.add(new Case("ARITHMETIC", "1.0 / 0.0 (DOUBLE div by zero)",
        b.makeCall(doubleType, SqlStdOperatorTable.DIVIDE, List.of(d1, d0))));
    cases.add(new Case("ARITHMETIC", "1.0 / 3.0 (DOUBLE)",
        b.makeCall(doubleType, SqlStdOperatorTable.DIVIDE, List.of(d1, d3))));
    cases.add(new Case("ARITHMETIC", "DECIMAL(10.00) / DECIMAL(3.00)",
        b.makeCall(decType, SqlStdOperatorTable.DIVIDE, List.of(dec10, dec3))));
    cases.add(new Case("ARITHMETIC", "UNARY_MINUS(INT_MIN)",
        b.makeCall(intType, SqlStdOperatorTable.UNARY_MINUS, List.of(iMin))));
  }

  private static void addIntervalCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    SqlIntervalQualifier monthQ = new SqlIntervalQualifier(TimeUnit.MONTH, null, SqlParserPos.ZERO);
    SqlIntervalQualifier dayQ = new SqlIntervalQualifier(TimeUnit.DAY, null, SqlParserPos.ZERO);
    SqlIntervalQualifier hourQ = new SqlIntervalQualifier(TimeUnit.HOUR, null, SqlParserPos.ZERO);
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
    RelDataType dateType = tf.createSqlType(SqlTypeName.DATE);
    RelDataType monthType = tf.createSqlIntervalType(monthQ);
    RelDataType dayType = tf.createSqlIntervalType(dayQ);

    RexNode jan31 = b.makeTimestampLiteral(new TimestampString("2019-01-31 00:00:00"), 3);
    RexNode date2026 = b.makeDateLiteral(new DateString("2026-01-01"));
    RexNode oneMonth = b.makeIntervalLiteral(BigDecimal.ONE, monthQ);
    RexNode hundredMonths = b.makeIntervalLiteral(BigDecimal.valueOf(100), monthQ);
    RexNode oneDay = b.makeIntervalLiteral(BigDecimal.valueOf(86400000L), dayQ);
    RexNode twelveHours = b.makeIntervalLiteral(BigDecimal.valueOf(12L * 3600000L), hourQ);

    cases.add(new Case("INTERVAL", "TIMESTAMP '2019-01-31' + INTERVAL '1' MONTH",
        b.makeCall(ts3, SqlStdOperatorTable.DATETIME_PLUS, List.of(jan31, oneMonth))));
    cases.add(new Case("INTERVAL", "TIMESTAMP '2019-01-31' - INTERVAL '1' MONTH",
        b.makeCall(ts3, SqlStdOperatorTable.MINUS_DATE, List.of(jan31, oneMonth))));
    cases.add(new Case("INTERVAL", "DATE '2026-01-01' + INTERVAL '12' HOUR",
        b.makeCall(dateType, SqlStdOperatorTable.DATETIME_PLUS, List.of(date2026, twelveHours))));
    cases.add(new Case("INTERVAL", "INTERVAL '100' MONTH * 0.29",
        b.makeCall(monthType, SqlStdOperatorTable.MULTIPLY,
            List.of(hundredMonths, b.makeExactLiteral(new BigDecimal("0.29"))))));
    cases.add(new Case("INTERVAL", "INTERVAL '1' MONTH / 2",
        b.makeCall(monthType, SqlStdOperatorTable.DIVIDE,
            List.of(oneMonth, b.makeExactLiteral(BigDecimal.valueOf(2))))));
    cases.add(new Case("INTERVAL", "INTERVAL '1' DAY * 0.7",
        b.makeCall(dayType, SqlStdOperatorTable.MULTIPLY,
            List.of(oneDay, b.makeExactLiteral(new BigDecimal("0.7"))))));
  }

  private static void addCaseAndCoalesceCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType nullableInt = tf.createTypeWithNullability(intType, true);
    RelDataType nullableBool = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.BOOLEAN), true);
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RexNode i1 = b.makeExactLiteral(BigDecimal.ONE, intType);
    RexNode i2 = b.makeExactLiteral(BigDecimal.valueOf(2), intType);
    RexNode i0 = b.makeExactLiteral(BigDecimal.ZERO, intType);
    RexNode divZero = b.makeCall(intType, SqlStdOperatorTable.DIVIDE, List.of(i1, i0));

    cases.add(new Case("CASE_COALESCE", "CASE WHEN true THEN 1 ELSE 2 END",
        b.makeCall(intType, SqlStdOperatorTable.CASE, List.of(b.makeLiteral(true), i1, i2))));
    cases.add(new Case("CASE_COALESCE", "CASE WHEN false THEN 1 ELSE 2 END",
        b.makeCall(intType, SqlStdOperatorTable.CASE, List.of(b.makeLiteral(false), i1, i2))));
    cases.add(new Case("CASE_COALESCE", "CASE WHEN NULL THEN 1 ELSE 2 END",
        b.makeCall(intType, SqlStdOperatorTable.CASE, List.of(b.makeNullLiteral(nullableBool), i1, i2))));
    cases.add(new Case("CASE_COALESCE", "CASE WHEN false THEN 1/0 ELSE 2 END (short-circuit)",
        b.makeCall(intType, SqlStdOperatorTable.CASE, List.of(b.makeLiteral(false), divZero, i2))));
    cases.add(new Case("CASE_COALESCE", "CASE WHEN true THEN 'a' ELSE 'abcd' END",
        b.makeCall(varchar, SqlStdOperatorTable.CASE,
            List.of(b.makeLiteral(true), b.makeLiteral("a"), b.makeLiteral("abcd")))));
    cases.add(new Case("CASE_COALESCE", "COALESCE(NULL, 1)",
        b.makeCall(intType, SqlStdOperatorTable.COALESCE, List.of(b.makeNullLiteral(nullableInt), i1))));
    cases.add(new Case("CASE_COALESCE", "COALESCE(NULL, NULL)",
        b.makeCall(nullableInt, SqlStdOperatorTable.COALESCE,
            List.of(b.makeNullLiteral(nullableInt), b.makeNullLiteral(nullableInt)))));
    cases.add(new Case("CASE_COALESCE", "COALESCE(1, 1/0)",
        b.makeCall(intType, SqlStdOperatorTable.COALESCE, List.of(i1, divZero))));
  }

  private static void addComparisonAndBooleanCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType boolType = tf.createSqlType(SqlTypeName.BOOLEAN);
    RelDataType nullableBool = tf.createTypeWithNullability(boolType, true);
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType nullableInt = tf.createTypeWithNullability(intType, true);
    RexNode i1 = b.makeExactLiteral(BigDecimal.ONE, intType);
    RexNode i2 = b.makeExactLiteral(BigDecimal.valueOf(2), intType);
    RexNode nullInt = b.makeNullLiteral(nullableInt);
    RexNode t = b.makeLiteral(true);
    RexNode f = b.makeLiteral(false);
    RexNode nullBool = b.makeNullLiteral(nullableBool);

    cases.add(new Case("COMP_BOOL", "1 = 1", b.makeCall(boolType, SqlStdOperatorTable.EQUALS, List.of(i1, i1))));
    cases.add(new Case("COMP_BOOL", "1 = 2", b.makeCall(boolType, SqlStdOperatorTable.EQUALS, List.of(i1, i2))));
    cases.add(new Case("COMP_BOOL", "1 <> 2", b.makeCall(boolType, SqlStdOperatorTable.NOT_EQUALS, List.of(i1, i2))));
    cases.add(new Case("COMP_BOOL", "1 < 2", b.makeCall(boolType, SqlStdOperatorTable.LESS_THAN, List.of(i1, i2))));
    cases.add(new Case("COMP_BOOL", "1 = NULL",
        b.makeCall(nullableBool, SqlStdOperatorTable.EQUALS, List.of(i1, nullInt))));
    cases.add(new Case("COMP_BOOL", "CHAR 'a' = CHAR 'a  '",
        b.makeCall(boolType, SqlStdOperatorTable.EQUALS,
            List.of(b.stringLiteral("a", tf.createSqlType(SqlTypeName.CHAR, 1)),
                b.stringLiteral("a  ", tf.createSqlType(SqlTypeName.CHAR, 3))))));
    cases.add(new Case("COMP_BOOL", "VARCHAR 'a' = VARCHAR 'a  '",
        b.makeCall(boolType, SqlStdOperatorTable.EQUALS,
            List.of(b.stringLiteral("a", tf.createSqlType(SqlTypeName.VARCHAR)),
                b.stringLiteral("a  ", tf.createSqlType(SqlTypeName.VARCHAR))))));
    cases.add(new Case("COMP_BOOL", "NULL IS NULL",
        b.makeCall(boolType, SqlStdOperatorTable.IS_NULL, List.of(nullInt))));
    cases.add(new Case("COMP_BOOL", "1 IS NULL", b.makeCall(boolType, SqlStdOperatorTable.IS_NULL, List.of(i1))));
    cases.add(new Case("COMP_BOOL", "NULL IS NOT NULL",
        b.makeCall(boolType, SqlStdOperatorTable.IS_NOT_NULL, List.of(nullInt))));
    cases.add(new Case("COMP_BOOL", "1 IS DISTINCT FROM NULL",
        b.makeCall(boolType, SqlStdOperatorTable.IS_DISTINCT_FROM, List.of(i1, nullInt))));
    cases.add(new Case("COMP_BOOL", "NULL IS DISTINCT FROM NULL",
        b.makeCall(boolType, SqlStdOperatorTable.IS_DISTINCT_FROM, List.of(nullInt, nullInt))));
    cases.add(new Case("COMP_BOOL", "true AND false", b.makeCall(boolType, SqlStdOperatorTable.AND, List.of(t, f))));
    cases.add(new Case("COMP_BOOL", "false AND NULL",
        b.makeCall(nullableBool, SqlStdOperatorTable.AND, List.of(f, nullBool))));
    cases.add(new Case("COMP_BOOL", "true OR NULL",
        b.makeCall(nullableBool, SqlStdOperatorTable.OR, List.of(t, nullBool))));
    cases.add(new Case("COMP_BOOL", "NOT true", b.makeCall(boolType, SqlStdOperatorTable.NOT, List.of(t))));
    cases.add(new Case("COMP_BOOL", "NOT NULL", b.makeCall(nullableBool, SqlStdOperatorTable.NOT, List.of(nullBool))));
  }

  private static void addFunctionCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType doubleType = tf.createSqlType(SqlTypeName.DOUBLE);
    RelDataType nullableVarchar = tf.createTypeWithNullability(varchar, true);

    cases.add(new Case("FUNCTIONS", "UPPER('month')",
        b.makeCall(varchar, SqlStdOperatorTable.UPPER, List.of(b.stringLiteral("month", varchar)))));
    cases.add(new Case("FUNCTIONS", "LOWER('MONTH')",
        b.makeCall(varchar, SqlStdOperatorTable.LOWER, List.of(b.stringLiteral("MONTH", varchar)))));
    cases.add(new Case("FUNCTIONS", "CHAR_LENGTH('hello')",
        b.makeCall(intType, SqlStdOperatorTable.CHAR_LENGTH, List.of(b.stringLiteral("hello", varchar)))));
    cases.add(new Case("FUNCTIONS", "SUBSTRING('month', 2, 3)",
        b.makeCall(varchar, SqlStdOperatorTable.SUBSTRING,
            List.of(b.stringLiteral("month", varchar), b.makeExactLiteral(BigDecimal.valueOf(2)),
                b.makeExactLiteral(BigDecimal.valueOf(3))))));
    cases.add(new Case("FUNCTIONS", "CONCAT('a', 'b')",
        b.makeCall(varchar, SqlStdOperatorTable.CONCAT,
            List.of(b.stringLiteral("a", varchar), b.stringLiteral("b", varchar)))));
    cases.add(new Case("FUNCTIONS", "CONCAT('a', NULL)",
        b.makeCall(nullableVarchar, SqlStdOperatorTable.CONCAT,
            List.of(b.stringLiteral("a", varchar), b.makeNullLiteral(nullableVarchar)))));
    cases.add(new Case("FUNCTIONS", "ABS(-5)",
        b.makeCall(intType, SqlStdOperatorTable.ABS, List.of(b.makeExactLiteral(BigDecimal.valueOf(-5), intType)))));
    cases.add(new Case("FUNCTIONS", "FLOOR(1.7)",
        b.makeCall(doubleType, SqlStdOperatorTable.FLOOR,
            List.of(b.makeApproxLiteral(BigDecimal.valueOf(1.7), doubleType)))));
    cases.add(new Case("FUNCTIONS", "CEIL(1.2)",
        b.makeCall(doubleType, SqlStdOperatorTable.CEIL,
            List.of(b.makeApproxLiteral(BigDecimal.valueOf(1.2), doubleType)))));
    cases.add(new Case("FUNCTIONS", "POWER(2.0, 3.0)",
        b.makeCall(doubleType, SqlStdOperatorTable.POWER,
            List.of(b.makeApproxLiteral(BigDecimal.valueOf(2.0), doubleType),
                b.makeApproxLiteral(BigDecimal.valueOf(3.0), doubleType)))));
    cases.add(new Case("FUNCTIONS", "ROUND(2.5)",
        b.makeCall(doubleType, SqlStdOperatorTable.ROUND,
            List.of(b.makeApproxLiteral(BigDecimal.valueOf(2.5), doubleType)))));
    cases.add(new Case("FUNCTIONS", "ROUND(-2.5)",
        b.makeCall(doubleType, SqlStdOperatorTable.ROUND,
            List.of(b.makeApproxLiteral(BigDecimal.valueOf(-2.5), doubleType)))));
    // Pinot-only UDF
    SqlOperator fromDateTime = PinotOperatorTable.instance(true).getOperatorList().stream()
        .filter(op -> op.getName().equalsIgnoreCase("FROMDATETIME"))
        .findFirst().orElse(null);
    if (fromDateTime != null) {
      cases.add(new Case("FUNCTIONS", "FROMDATETIME('2026-09-01 00:00:00', 'yyyy-MM-dd HH:mm:ss')",
          b.makeCall(tf.createSqlType(SqlTypeName.TIMESTAMP, 3), fromDateTime,
              List.of(b.stringLiteral("2026-09-01 00:00:00", varchar),
                  b.stringLiteral("yyyy-MM-dd HH:mm:ss", varchar)))));
    }
  }

  private static void addArrayCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType nullableInt = tf.createTypeWithNullability(intType, true);
    RelDataType realType = tf.createSqlType(SqlTypeName.REAL);
    cases.add(new Case("ARRAYS", "ARRAY[1, 2, 3]",
        b.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            List.of(b.makeExactLiteral(BigDecimal.ONE, intType), b.makeExactLiteral(BigDecimal.valueOf(2), intType),
                b.makeExactLiteral(BigDecimal.valueOf(3), intType)))));
    cases.add(new Case("ARRAYS", "ARRAY['a', 'abc']",
        b.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            List.of(b.makeLiteral("a"), b.makeLiteral("abc")))));
    cases.add(new Case("ARRAYS", "ARRAY[1, NULL]",
        b.makeCall(tf.createArrayType(nullableInt, -1), SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            List.of(b.makeExactLiteral(BigDecimal.ONE, intType), b.makeNullLiteral(nullableInt)))));
    cases.add(new Case("ARRAYS", "ARRAY[CAST(0.5 AS REAL), CAST(1.5 AS REAL)]",
        b.makeCall(tf.createArrayType(realType, -1), SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            List.of(b.makeAbstractCast(realType, b.makeExactLiteral(new BigDecimal("0.5")), false),
                b.makeAbstractCast(realType, b.makeExactLiteral(new BigDecimal("1.5")), false)))));
  }

  private static void addImplicitCoercionCases(List<Case> cases, LiteralRexBuilder b, TypeFactory tf) {
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType bigintType = tf.createSqlType(SqlTypeName.BIGINT);
    RelDataType doubleType = tf.createSqlType(SqlTypeName.DOUBLE);
    RelDataType dec102 = tf.createSqlType(SqlTypeName.DECIMAL, 10, 2);
    RelDataType boolType = tf.createSqlType(SqlTypeName.BOOLEAN);
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);

    // Implicit coercions that Calcite's SqlValidator inserts around literals in mixed-type expressions:
    // 1. String + numeric -> CAST('1' AS INT/DOUBLE) + 2
    cases.add(new Case("IMPLICIT_COERCION", "CAST('1' AS INT) + 2",
        b.makeCall(intType, SqlStdOperatorTable.PLUS,
            List.of(b.makeAbstractCast(intType, b.stringLiteral("1", varchar), false),
                b.makeExactLiteral(BigDecimal.valueOf(2), intType)))));
    cases.add(new Case("IMPLICIT_COERCION", "CAST('1.5' AS DOUBLE) + 2.0",
        b.makeCall(doubleType, SqlStdOperatorTable.PLUS,
            List.of(b.makeAbstractCast(doubleType, b.stringLiteral("1.5", varchar), false),
                b.makeApproxLiteral(BigDecimal.valueOf(2.0), doubleType)))));
    // 2. INT + BIGINT / INT + DOUBLE / DECIMAL + DOUBLE
    cases.add(new Case("IMPLICIT_COERCION", "CAST(1:INT AS BIGINT) + 2:BIGINT",
        b.makeCall(bigintType, SqlStdOperatorTable.PLUS,
            List.of(b.makeAbstractCast(bigintType, b.makeExactLiteral(BigDecimal.ONE, intType), false),
                b.makeExactLiteral(BigDecimal.valueOf(2), bigintType)))));
    cases.add(new Case("IMPLICIT_COERCION", "CAST(1:INT AS DOUBLE) + 2.5:DOUBLE",
        b.makeCall(doubleType, SqlStdOperatorTable.PLUS,
            List.of(b.makeAbstractCast(doubleType, b.makeExactLiteral(BigDecimal.ONE, intType), false),
                b.makeApproxLiteral(BigDecimal.valueOf(2.5), doubleType)))));
    cases.add(new Case("IMPLICIT_COERCION", "CAST(1.25:DECIMAL(10,2) AS DOUBLE) + 2.5:DOUBLE",
        b.makeCall(doubleType, SqlStdOperatorTable.PLUS,
            List.of(b.makeAbstractCast(doubleType, b.makeExactLiteral(new BigDecimal("1.25"), dec102), false),
                b.makeApproxLiteral(BigDecimal.valueOf(2.5), doubleType)))));
    // 3. String compared to TIMESTAMP (common WHERE ts > '2026-09-01 00:00:00' pattern)
    cases.add(new Case("IMPLICIT_COERCION",
        "TIMESTAMP '2026-09-02 00:00:00' > CAST('2026-09-01 00:00:00' AS TIMESTAMP(3))",
        b.makeCall(boolType, SqlStdOperatorTable.GREATER_THAN,
            List.of(b.makeTimestampLiteral(new TimestampString("2026-09-02 00:00:00"), 3),
                b.makeAbstractCast(ts3, b.stringLiteral("2026-09-01 00:00:00", varchar), false)))));
    cases.add(new Case("IMPLICIT_COERCION",
        "TIMESTAMP '2026-09-02 00:00:00' > CAST('1788266096123' AS TIMESTAMP(3)) (epoch)",
        b.makeCall(boolType, SqlStdOperatorTable.GREATER_THAN,
            List.of(b.makeTimestampLiteral(new TimestampString("2026-09-02 00:00:00"), 3),
                b.makeAbstractCast(ts3, b.stringLiteral("1788266096123", varchar), false)))));
    // 4. CASE branches with coerced types (INT vs DECIMAL)
    cases.add(new Case("IMPLICIT_COERCION",
        "CASE WHEN true THEN CAST(1:INT AS DECIMAL(10,2)) ELSE 2.50:DECIMAL(10,2) END",
        b.makeCall(dec102, SqlStdOperatorTable.CASE,
            List.of(b.makeLiteral(true),
                b.makeAbstractCast(dec102, b.makeExactLiteral(BigDecimal.ONE, intType), false),
                b.makeExactLiteral(new BigDecimal("2.50"), dec102)))));
    // 5. String compared to INT ('010' = 10)
    cases.add(new Case("IMPLICIT_COERCION", "CAST('010' AS INT) = 10",
        b.makeCall(boolType, SqlStdOperatorTable.EQUALS,
            List.of(b.makeAbstractCast(intType, b.stringLiteral("010", varchar), false),
                b.makeExactLiteral(BigDecimal.TEN, intType)))));
    // 6. String compared to BOOLEAN ('1' = true)
    cases.add(new Case("IMPLICIT_COERCION", "CAST('1' AS BOOLEAN) = true",
        b.makeCall(boolType, SqlStdOperatorTable.EQUALS,
            List.of(b.makeAbstractCast(boolType, b.stringLiteral("1", varchar), false),
                b.makeLiteral(true)))));
  }

  private static DiffResult compare(Case c, RexBuilder rexBuilder, TypeFactory typeFactory) {
    RexNode executorNode = null;
    Throwable executorErr = null;
    try {
      List<RexNode> reduced = new ArrayList<>();
      PinotRexExecutor.INSTANCE.reduce(rexBuilder, List.of(c.expr()), reduced);
      executorNode = reduced.get(0);
    } catch (Throwable t) {
      executorErr = t;
    }

    RexNode ruleNode = null;
    Throwable ruleErr = null;
    try {
      ruleNode = evaluateWithPinotRule(c.expr(), rexBuilder, typeFactory);
    } catch (Throwable t) {
      ruleErr = t;
    }

    if (executorErr != null) {
      return new DiffResult(c, Outcome.EXECUTOR_THREW,
          "THREW " + executorErr.getClass().getSimpleName() + ": " + executorErr.getMessage(),
          ruleErr != null ? "THREW " + ruleErr.getClass().getSimpleName() + ": " + ruleErr.getMessage()
              : summarize(ruleNode));
    }

    // Executor must always preserve the expression's declared type
    assertEquals(executorNode.getType(), c.expr().getType(),
        "PinotRexExecutor changed type for " + c.description());

    boolean executorFolded = isFolded(executorNode, c.expr());
    if (ruleErr != null) {
      Outcome outcome = executorFolded ? Outcome.RULE_THREW_EXECUTOR_FOLDED : Outcome.RULE_THREW_EXECUTOR_UNFOLDED;
      return new DiffResult(c, outcome, summarize(executorNode),
          "THREW " + ruleErr.getClass().getSimpleName() + ": " + firstLine(ruleErr.getMessage()));
    }

    boolean ruleFolded = isFolded(ruleNode, c.expr());
    if (!executorFolded && !ruleFolded) {
      return new DiffResult(c, Outcome.BOTH_UNFOLDED, summarize(executorNode), summarize(ruleNode));
    }
    if (executorFolded && !ruleFolded) {
      return new DiffResult(c, Outcome.ONLY_EXECUTOR_FOLDED, summarize(executorNode), summarize(ruleNode));
    }
    if (!executorFolded && ruleFolded) {
      return new DiffResult(c, Outcome.ONLY_RULE_FOLDED, summarize(executorNode), summarize(ruleNode));
    }

    // Both folded
    if (executorNode.equals(ruleNode) && executorNode.getType().equals(ruleNode.getType())) {
      return new DiffResult(c, Outcome.BOTH_FOLDED_EXACT_MATCH, summarize(executorNode), summarize(ruleNode));
    }
    if (sameLogicalValue(executorNode, ruleNode)) {
      return new DiffResult(c, Outcome.SAME_VALUE_DIFF_TYPE, summarize(executorNode), summarize(ruleNode));
    }
    return new DiffResult(c, Outcome.VALUE_DIVERGENCE, summarize(executorNode), summarize(ruleNode));
  }

  private static RexNode evaluateWithPinotRule(RexNode expr, RexBuilder rexBuilder, TypeFactory typeFactory) {
    HepProgram program = new HepProgramBuilder().addRuleInstance(PinotEvaluateLiteralRule.Project.INSTANCE).build();
    HepPlanner planner = new HepPlanner(program);
    RelOptCluster cluster = RelOptCluster.create(planner, rexBuilder);
    RelDataType emptyRowType = typeFactory.builder().add("dummy", SqlTypeName.INTEGER).build();
    LogicalValues values = LogicalValues.createOneRow(cluster);
    LogicalProject project = LogicalProject.create(values, List.of(), List.of(expr), List.of("out"), Set.of());
    planner.setRoot(project);
    RelNode best = planner.findBestExp();
    return ((LogicalProject) best).getProjects().get(0);
  }

  private static boolean isFolded(RexNode result, RexNode original) {
    if (result.equals(original)) {
      return false;
    }
    RexNode unwrapped = unwrapSingleCast(result);
    return unwrapped instanceof RexLiteral;
  }

  private static RexNode unwrapSingleCast(RexNode node) {
    if (node instanceof RexCall call && call.getKind() == SqlKind.CAST && call.getOperands().size() == 1
        && call.getOperands().get(0) instanceof RexLiteral) {
      return call.getOperands().get(0);
    }
    return node;
  }

  private static boolean sameLogicalValue(RexNode a, RexNode b) {
    RexNode ua = unwrapSingleCast(a);
    RexNode ub = unwrapSingleCast(b);
    if (!(ua instanceof RexLiteral la) || !(ub instanceof RexLiteral lb)) {
      return false;
    }
    if (la.isNull() && lb.isNull()) {
      return true;
    }
    if (la.isNull() || lb.isNull()) {
      return false;
    }
    Object va = la.getValue3();
    Object vb = lb.getValue3();
    if (va instanceof BigDecimal da && vb instanceof BigDecimal db) {
      return da.compareTo(db) == 0;
    }
    if (va instanceof Number na && vb instanceof Number nb) {
      return Double.compare(na.doubleValue(), nb.doubleValue()) == 0;
    }
    return Objects.deepEquals(va, vb);
  }

  private static String summarize(RexNode node) {
    if (node == null) {
      return "null";
    }
    String text = node.toString();
    if (text.length() > 140) {
      text = text.substring(0, 140) + "...(len=" + text.length() + ")";
    }
    return text + " [type=" + node.getType().getFullTypeString() + ", class=" + node.getClass().getSimpleName() + "]";
  }

  private static String firstLine(String msg) {
    if (msg == null) {
      return "null";
    }
    int nl = msg.indexOf('\n');
    String line = nl >= 0 ? msg.substring(0, nl) : msg;
    return line.length() > 160 ? line.substring(0, 160) + "..." : line;
  }

  private static String escape(String s) {
    return s.replace("\t", "\\t").replace("\n", "\\n");
  }

  private static class LiteralRexBuilder extends RexBuilder {
    LiteralRexBuilder(RelDataTypeFactory typeFactory) {
      super(typeFactory);
    }

    RexLiteral stringLiteral(String value, RelDataType type) {
      return makeLiteral(new NlsString(value, null, null), type, SqlTypeName.CHAR);
    }
  }
}
