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
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.calcite.DataContexts;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutor;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.pinot.calcite.rel.rules.PinotRuleUtils;
import org.apache.pinot.query.type.TypeFactory;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Verifies [PinotRexExecutor] folds constant expressions using Pinot runtime semantics without Janino codegen.
public class PinotRexExecutorTest {
  private static final RexExecutor CALCITE_EXECUTOR = new RexExecutorImpl(DataContexts.EMPTY);

  @Test
  @SuppressWarnings("try")
  public void testPinotSemanticsForCastsWithoutCodegen() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RelDataTypeFactory tf = builder.getTypeFactory();
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType boolType = tf.createSqlType(SqlTypeName.BOOLEAN);
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
    RelDataType dateType = tf.createSqlType(SqlTypeName.DATE);
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType bigintType = tf.createSqlType(SqlTypeName.BIGINT);
    RelDataType dec52 = tf.createSqlType(SqlTypeName.DECIMAL, 5, 2);

    AtomicInteger codegenCount = new AtomicInteger();
    try (Hook.Closeable ignored = Hook.EXPRESSION_REDUCER.addThread(
        (Consumer<Object>) event -> codegenCount.incrementAndGet())) {
      // Boolean -> String produces lowercase ("true"/"false"), matching Pinot runtime
      RexLiteral boolToStr = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(varchar, builder.makeLiteral(true), false));
      assertEquals(RexLiteral.stringValue(boolToStr), "true");

      // String -> Boolean supports Pinot's '1'/'0' conventions
      RexLiteral oneToBool = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(boolType, builder.stringLiteral("1", varchar), false));
      assertEquals(oneToBool.getValueAs(Boolean.class), Boolean.TRUE);

      // String -> Timestamp supports epoch millis and ISO-8601 and truncates sub-ms rather than rounding up
      RexLiteral epochTs = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(ts3, builder.stringLiteral("1788266096123", varchar), false));
      assertEquals(epochTs.getValueAs(TimestampString.class), new TimestampString("2026-09-01 12:34:56.123"));

      RexLiteral isoTs = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(ts3, builder.stringLiteral("2026-09-01T12:34:56.123Z", varchar), false));
      assertEquals(isoTs.getValueAs(TimestampString.class), new TimestampString("2026-09-01 12:34:56.123"));

      RexLiteral truncTs = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(ts3, builder.stringLiteral("2026-09-01 23:59:59.9999", varchar), false));
      assertEquals(truncTs.getValueAs(TimestampString.class), new TimestampString("2026-09-01 23:59:59.999"));

      // String -> Date and String -> Time produce DATE / TIME literals
      RexLiteral dateLit = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(dateType, builder.stringLiteral("2026-09-01", varchar), false));
      assertEquals(dateLit.getValueAs(DateString.class), new DateString("2026-09-01"));

      RelDataType time3 = tf.createSqlType(SqlTypeName.TIME, 3);
      RexLiteral timeLit = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(time3, builder.stringLiteral("12:34:56.789", varchar), false));
      assertEquals(timeLit.getValueAs(TimeString.class), new TimeString("12:34:56.789"));

      // String -> Int / Bigint
      RexLiteral intLit = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(intType, builder.stringLiteral(" 42 ", varchar), false));
      assertEquals(intLit.getValueAs(Integer.class), Integer.valueOf(42));
      RexLiteral bigintLit = (RexLiteral) reduceOne(builder,
          builder.makeAbstractCast(bigintType, builder.stringLiteral("9007199254740993", varchar), false));
      assertEquals(bigintLit.getValueAs(Long.class), Long.valueOf(9007199254740993L));

      // Exact DECIMAL(5, 2) stays a DECIMAL RexLiteral when exact, wraps DOUBLE when precision exceeds scale
      RexNode exactDec = reduceOne(builder,
          builder.makeAbstractCast(dec52, builder.stringLiteral("123.45", varchar), false));
      assertTrue(exactDec instanceof RexLiteral);
      assertEquals(((RexLiteral) exactDec).getValueAs(BigDecimal.class), new BigDecimal("123.45"));
      assertEquals(exactDec.getType(), dec52);

      RexNode unroundedDec = reduceOne(builder,
          builder.makeAbstractCast(dec52, builder.stringLiteral("123.455", varchar), false));
      assertEquals(unroundedDec.getType(), dec52);
      assertTrue(unroundedDec instanceof RexCall);
      assertEquals(((RexLiteral) ((RexCall) unroundedDec).getOperands().get(0)).getValueAs(Double.class), 123.455d);
      // Idempotent on second reduction
      assertEquals(reduceOne(builder, unroundedDec), unroundedDec);
    }
    assertEquals(codegenCount.get(), 0, "PinotRexExecutor must not trigger Calcite Janino codegen");
  }

  @Test
  public void testArithmeticAndShortCircuitSemantics() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RelDataTypeFactory tf = builder.getTypeFactory();
    RelDataType intType = tf.createSqlType(SqlTypeName.INTEGER);
    RelDataType doubleType = tf.createSqlType(SqlTypeName.DOUBLE);
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);

    // 5 / 2 to DOUBLE evaluates as 2.5 (Pinot floating-point division)
    RexLiteral div = (RexLiteral) reduceOne(builder, builder.makeCall(doubleType, SqlStdOperatorTable.DIVIDE,
        List.of(builder.makeExactLiteral(BigDecimal.valueOf(5), intType),
            builder.makeExactLiteral(BigDecimal.valueOf(2), intType))));
    assertEquals(div.getValueAs(Double.class), 2.5d);

    // CASE short-circuits dead branches without failing the batch
    RexNode badCast = builder.makeAbstractCast(intType, builder.stringLiteral("invalid", varchar), false);
    RexLiteral caseResult = (RexLiteral) reduceOne(builder, builder.makeCall(intType, SqlStdOperatorTable.CASE,
        List.of(builder.makeLiteral(false), badCast, builder.makeExactLiteral(BigDecimal.valueOf(7), intType))));
    assertEquals(caseResult.getValueAs(Integer.class), Integer.valueOf(7));

    // COALESCE short-circuits after first non-null literal
    RexLiteral coalesceResult = (RexLiteral) reduceOne(builder, builder.makeCall(intType, SqlStdOperatorTable.COALESCE,
        List.of(builder.makeExactLiteral(BigDecimal.valueOf(9), intType), badCast)));
    assertEquals(coalesceResult.getValueAs(Integer.class), Integer.valueOf(9));

    // || (CONCAT) and unary minus fold using Pinot functions
    RexLiteral concat = (RexLiteral) reduceOne(builder, builder.makeCall(varchar, SqlStdOperatorTable.CONCAT,
        List.of(builder.stringLiteral("ab", varchar), builder.stringLiteral("cd", varchar))));
    assertEquals(RexLiteral.stringValue(concat), "abcd");
  }

  @Test
  public void testNullCastsAndNullableTargetsPreserveType() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RelDataTypeFactory tf = builder.getTypeFactory();
    RelDataType varchar = tf.createSqlType(SqlTypeName.VARCHAR);
    RelDataType nullableTs = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.TIMESTAMP, 3), true);
    RelDataType nullableDouble = tf.createTypeWithNullability(tf.createSqlType(SqlTypeName.DOUBLE), true);

    RexNode nullCast = reduceOne(builder,
        builder.makeAbstractCast(nullableTs, builder.makeNullLiteral(varchar), false));
    assertTrue(RexLiteral.isNullLiteral(nullCast));
    assertEquals(nullCast.getType(), nullableTs);

    RexNode nonNullToNullable = reduceOne(builder,
        builder.makeAbstractCast(nullableDouble, builder.makeExactLiteral(new BigDecimal("0.5")), false));
    assertEquals(nonNullToNullable.getType(), nullableDouble);
    // Idempotent on second reduction
    assertEquals(reduceOne(builder, nonNullToNullable), nonNullToNullable);
  }

  @Test
  public void testFailedCastDoesNotPartiallyReduceBatch() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RexNode valid = timestampCast(builder, SqlTypeName.CHAR, "2026-09-01 12:34:56.123", 3);
    RexNode invalid = timestampCast(builder, SqlTypeName.VARCHAR, "not-a-timestamp", 3);
    for (List<RexNode> input : List.of(List.of(valid, invalid), List.of(invalid, valid))) {
      List<RexNode> actual = reduce(PinotRexExecutor.INSTANCE, builder, input);
      assertEquals(actual, input, "Batch reduction must retain all original expressions when any fails");
      for (int i = 0; i < input.size(); i++) {
        assertSame(actual.get(i), input.get(i));
      }
    }
  }

  @Test
  public void testUnsupportedExpressionsStayUnchanged() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RelDataTypeFactory tf = builder.getTypeFactory();
    RelDataType ts3 = tf.createSqlType(SqlTypeName.TIMESTAMP, 3);
    RelDataType tsLtz = tf.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3);
    RelDataType ubigint = tf.createSqlType(SqlTypeName.UBIGINT);
    RexLiteral str = builder.stringLiteral("2026-09-01 12:34:56.123", SqlTypeName.CHAR);

    List<RexNode> unsupported = List.of(
        builder.makeAbstractCast(ts3, str, true), // SAFE_CAST
        builder.makeAbstractCast(ts3, str, false, builder.makeLiteral("YYYY-MM-DD")), // formatted CAST
        builder.makeAbstractCast(tsLtz, str, false), // timezone-dependent
        builder.makeAbstractCast(ubigint, builder.stringLiteral("1", SqlTypeName.CHAR), false),
        builder.makeCall(ts3, new SqlSpecialOperator("CAST", SqlKind.CAST), List.of(str)));

    for (RexNode expr : unsupported) {
      List<RexNode> actual = reduce(PinotRexExecutor.INSTANCE, builder, List.of(expr));
      assertSame(actual.get(0), expr, "Unsupported expression should remain unchanged: " + expr);
    }
  }

  @Test
  @SuppressWarnings("try")
  public void testQueryVectorIsReducedWithoutCodegen() {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    RelDataType real = builder.getTypeFactory().createSqlType(SqlTypeName.REAL);
    List<RexNode> casts = new ArrayList<>(768);
    casts.add(builder.makeAbstractCast(real, builder.makeExactLiteral(BigDecimal.ZERO), false));
    for (int i = 1; i < 768; i++) {
      casts.add(builder.makeAbstractCast(real, builder.makeExactLiteral(BigDecimal.valueOf(i, 3)), false));
    }
    AtomicInteger codegenCount = new AtomicInteger();
    try (Hook.Closeable ignored = Hook.EXPRESSION_REDUCER.addThread(
        (Consumer<Object>) event -> codegenCount.incrementAndGet())) {
      List<RexNode> elements = reduce(PinotRexExecutor.INSTANCE, builder, casts);
      assertEquals(elements.size(), 768);
      for (RexNode elem : elements) {
        assertTrue(elem instanceof RexLiteral);
        assertEquals(elem.getType(), real);
      }
      RexNode array = builder.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, elements);
      List<RexNode> actual = reduce(PinotRexExecutor.INSTANCE, builder, List.of(array));
      assertSame(actual.get(0), array);
    }
    assertEquals(codegenCount.get(), 0, "Vector reduction must not trigger Janino codegen");
  }

  @Test
  public void testSharedExecutorHasNoCrossRequestState() throws Exception {
    ExecutorService threads = Executors.newFixedThreadPool(4);
    CountDownLatch ready = new CountDownLatch(4);
    try {
      List<Callable<Void>> tasks = new ArrayList<>();
      for (int task = 0; task < 16; task++) {
        int value = 100 + task;
        LiteralRexBuilder localBuilder = new LiteralRexBuilder();
        RelDataType source = localBuilder.getTypeFactory().createSqlType(SqlTypeName.VARCHAR, 20);
        RelDataType target = localBuilder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
        List<RexNode> input = List.of(localBuilder.makeAbstractCast(target,
            localBuilder.stringLiteral(Integer.toString(value), source), false));
        tasks.add(() -> {
          ready.countDown();
          assertTrue(ready.await(30, TimeUnit.SECONDS), "All workers must start together");
          for (int i = 0; i < 10; i++) {
            List<RexNode> reduced = reduce(PinotRexExecutor.INSTANCE, localBuilder, input);
            assertEquals(((RexLiteral) reduced.get(0)).getValueAs(Integer.class), Integer.valueOf(value));
          }
          return null;
        });
      }
      for (Future<Void> result : threads.invokeAll(tasks)) {
        result.get();
      }
    } finally {
      threads.shutdownNow();
    }
  }

  @Test
  @SuppressWarnings("try")
  public void testRelBuilderTransformPreservesPinotExecutorWithoutCodegen() {
    AtomicInteger generatedReductions = new AtomicInteger();
    RelNode expected;
    try (Hook.Closeable ignored = Hook.EXPRESSION_REDUCER.addThread(
        (Consumer<Object>) event -> generatedReductions.incrementAndGet())) {
      expected = projectTimestampCast(CALCITE_EXECUTOR);
    }
    assertTrue(generatedReductions.get() > 0, "The control must exercise Calcite's generated reducer");

    generatedReductions.set(0);
    RelNode actual;
    try (Hook.Closeable ignored = Hook.EXPRESSION_REDUCER.addThread(
        (Consumer<Object>) event -> generatedReductions.incrementAndGet())) {
      actual = projectTimestampCast(PinotRexExecutor.INSTANCE);
    }
    assertEquals(RelOptUtil.toString(actual), RelOptUtil.toString(expected));
    assertEquals(generatedReductions.get(), 0, "RelBuilder.transform must preserve PinotRexExecutor without codegen");
  }

  private static RelNode projectTimestampCast(RexExecutor executor) {
    LiteralRexBuilder builder = new LiteralRexBuilder();
    VolcanoPlanner planner = new VolcanoPlanner();
    planner.setExecutor(executor);
    RelBuilder relBuilder = PinotRuleUtils.PINOT_REL_FACTORY.create(RelOptCluster.create(planner, builder), null)
        .transform(config -> config.withPruneInputOfAggregate(true));
    RelNode result = relBuilder.values(new String[]{"unused"}, 0)
        .project(timestampCast(builder, SqlTypeName.CHAR, "2026-09-01 12:34:56.123", 3)).build();
    assertSame(planner.getExecutor(), executor, "RelBuilder.transform must not replace the planner executor");
    return result;
  }

  private static RexNode timestampCast(LiteralRexBuilder builder, SqlTypeName sourceType, String value,
      int precision) {
    return builder.makeAbstractCast(builder.getTypeFactory().createSqlType(SqlTypeName.TIMESTAMP, precision),
        builder.stringLiteral(value, sourceType), false);
  }

  private static RexNode reduceOne(RexBuilder builder, RexNode expression) {
    return reduce(PinotRexExecutor.INSTANCE, builder, List.of(expression)).get(0);
  }

  private static List<RexNode> reduce(RexExecutor executor, RexBuilder builder, List<RexNode> expressions) {
    List<RexNode> reduced = new ArrayList<>();
    executor.reduce(builder, expressions, reduced);
    return reduced;
  }

  private static class LiteralRexBuilder extends RexBuilder {
    LiteralRexBuilder() {
      this(new TypeFactory());
    }

    LiteralRexBuilder(RelDataTypeFactory typeFactory) {
      super(typeFactory);
    }

    RexLiteral stringLiteral(String value, SqlTypeName sourceType) {
      return stringLiteral(value, getTypeFactory().createSqlType(sourceType, Math.max(1, value.length())));
    }

    RexLiteral stringLiteral(String value, RelDataType type) {
      return makeLiteral(new NlsString(value, null, null), type, SqlTypeName.CHAR);
    }
  }
}
