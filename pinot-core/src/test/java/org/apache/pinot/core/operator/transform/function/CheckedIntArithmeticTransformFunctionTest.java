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
package org.apache.pinot.core.operator.transform.function;

import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.scalar.arithmetic.CheckedIntArithmetic;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.CommonConstants.NullValuePlaceHolder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Unit tests for [CheckedIntArithmeticTransformFunction] and its MSE leaf-stage selection in
/// [TransformFunctionFactory].
public class CheckedIntArithmeticTransformFunctionTest {
  private static final String CHECKED_DIV = CheckedIntArithmetic.CHECKED_INT_DIV_FUNCTION_NAME;
  private static final String OVERFLOW_MSG = CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE;
  private static final String DIV_ZERO_MSG = CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE;

  private static QueryContext queryContext(boolean multiStageLeaf, boolean nullHandling) {
    String sql = nullHandling ? "SET enableNullHandling=true; SELECT * FROM testTable" : "SELECT * FROM testTable";
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(CalciteSqlParser.compileToPinotQuery(sql));
    queryContext.setMultiStageLeafStage(multiStageLeaf);
    return queryContext;
  }

  private static TransformFunction intArg(int[] values, @Nullable RoaringBitmap nullBitmap) {
    TransformFunction fn = mock(TransformFunction.class);
    when(fn.getResultMetadata()).thenReturn(new TransformResultMetadata(DataType.INT, true, false));
    when(fn.transformToIntValuesSV(any(ValueBlock.class))).thenReturn(values);
    when(fn.getNullBitmap(any(ValueBlock.class))).thenReturn(nullBitmap);
    return fn;
  }

  private static ValueBlock valueBlock(int numDocs) {
    ValueBlock block = mock(ValueBlock.class);
    when(block.getNumDocs()).thenReturn(numDocs);
    return block;
  }

  private static CheckedIntArithmeticTransformFunction initFunction(String name, List<TransformFunction> args,
      boolean nullHandling) {
    CheckedIntArithmeticTransformFunction fn = CheckedIntArithmeticTransformFunction.maybeCreate(name, args);
    assertNotNull(fn);
    fn.init(args, Map.of(), nullHandling);
    return fn;
  }

  private static ColumnContext columnContext(DataType dataType) {
    DataSourceMetadata metadata = mock(DataSourceMetadata.class);
    when(metadata.getDataType()).thenReturn(dataType);
    when(metadata.isSingleValue()).thenReturn(true);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getDataSourceMetadata()).thenReturn(metadata);
    return ColumnContext.fromDataSource(dataSource);
  }

  @Test
  public void testFactorySelectsCheckedIntOnlyForMseLeafStage() {
    ColumnContext intContext = columnContext(DataType.INT);
    ColumnContext longContext = columnContext(DataType.LONG);
    Map<String, ColumnContext> columnContextMap = Map.of("a", intContext, "b", intContext, "l", longContext);

    QueryContext sseContext = queryContext(false, false);
    QueryContext mseLeafContext = queryContext(true, false);

    // SSE keeps existing DOUBLE transform functions
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("add(a, b)"), columnContextMap,
        sseContext) instanceof AdditionTransformFunction);
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("sub(a, b)"), columnContextMap,
        sseContext) instanceof SubtractionTransformFunction);
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("mult(a, b)"), columnContextMap,
        sseContext) instanceof MultiplicationTransformFunction);
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("mod(a, b)"), columnContextMap,
        sseContext) instanceof ModuloTransformFunction);
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("abs(a)"), columnContextMap,
        sseContext) instanceof SingleParamMathTransformFunction.AbsTransformFunction);

    // MSE leaf stage selects CheckedIntArithmeticTransformFunction for INT operands
    for (String expr : List.of("add(a, b)", "plus(a, b)", "sub(a, b)", "minus(a, b)", "mult(a, b)", "times(a, b)",
        CHECKED_DIV + "(a, b)", "mod(a, b)", "abs(a)")) {
      TransformFunction fn =
          TransformFunctionFactory.get(RequestContextUtils.getExpression(expr), columnContextMap, mseLeafContext);
      assertTrue(fn instanceof CheckedIntArithmeticTransformFunction, "Expected checked INT transform for " + expr);
      assertSame(fn.getResultMetadata().getDataType(), DataType.INT);
    }

    // Scalar divide(a, b) keeps DivisionTransformFunction (DOUBLE) even in MSE leaf stage
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("divide(a, b)"), columnContextMap,
        mseLeafContext) instanceof DivisionTransformFunction);

    // Non-INT operands fall back to standard transform functions
    assertTrue(TransformFunctionFactory.get(RequestContextUtils.getExpression("add(a, l)"), columnContextMap,
        mseLeafContext) instanceof AdditionTransformFunction);
    ExpressionContext divWithNull = RequestContextUtils.getExpression(CHECKED_DIV + "(a, null)");
    assertTrue(TransformFunctionFactory.get(divWithNull, columnContextMap,
        mseLeafContext) instanceof DivisionTransformFunction);
  }

  @Test
  public void testMaybeCreateRejectsNonIntAndWrongArity() {
    TransformFunction intFn = mock(TransformFunction.class);
    when(intFn.getResultMetadata()).thenReturn(new TransformResultMetadata(DataType.INT, true, false));
    TransformFunction boolFn = mock(TransformFunction.class);
    when(boolFn.getResultMetadata()).thenReturn(new TransformResultMetadata(DataType.BOOLEAN, true, false));
    TransformFunction mvIntFn = mock(TransformFunction.class);
    when(mvIntFn.getResultMetadata()).thenReturn(new TransformResultMetadata(DataType.INT, false, false));

    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("add", List.of(intFn)));
    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("add", List.of(intFn, intFn, intFn)));
    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("add", List.of(intFn, boolFn)));
    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("add", List.of(intFn, mvIntFn)));
    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("abs", List.of(intFn, intFn)));
    assertNull(CheckedIntArithmeticTransformFunction.maybeCreate("divide", List.of(intFn, intFn)));
  }

  @DataProvider(name = "errorCases")
  public Object[][] errorCases() {
    return new Object[][]{
        {"add", new int[]{Integer.MAX_VALUE}, new int[]{1}, OVERFLOW_MSG},
        {"add", new int[]{Integer.MIN_VALUE}, new int[]{-1}, OVERFLOW_MSG},
        {"sub", new int[]{Integer.MIN_VALUE}, new int[]{1}, OVERFLOW_MSG},
        {"sub", new int[]{Integer.MAX_VALUE}, new int[]{-1}, OVERFLOW_MSG},
        {"mult", new int[]{100_000}, new int[]{100_000}, OVERFLOW_MSG},
        {"mult", new int[]{Integer.MIN_VALUE}, new int[]{-1}, OVERFLOW_MSG},
        {"mult", new int[]{Integer.MAX_VALUE}, new int[]{2}, OVERFLOW_MSG},
        {"mult", new int[]{Integer.MIN_VALUE}, new int[]{2}, OVERFLOW_MSG},
        {CHECKED_DIV, new int[]{Integer.MIN_VALUE}, new int[]{-1}, OVERFLOW_MSG},
        {CHECKED_DIV, new int[]{10}, new int[]{0}, DIV_ZERO_MSG},
        {CHECKED_DIV, new int[]{0}, new int[]{0}, DIV_ZERO_MSG},
        {"mod", new int[]{10}, new int[]{0}, DIV_ZERO_MSG},
        {"mod", new int[]{0}, new int[]{0}, DIV_ZERO_MSG},
        {"mod", new int[]{-5}, new int[]{0}, DIV_ZERO_MSG},
        {"abs", new int[]{Integer.MIN_VALUE}, null, OVERFLOW_MSG}
    };
  }

  @Test(dataProvider = "errorCases")
  public void testOverflowAndDivideByZeroThrow(String op, int[] first, @Nullable int[] second, String expectedMsg) {
    ValueBlock block = valueBlock(1);
    List<TransformFunction> args = second == null
        ? List.of(intArg(first, null))
        : List.of(intArg(first, null), intArg(second, null));
    CheckedIntArithmeticTransformFunction fn = initFunction(op, args, false);
    ArithmeticException exception = expectThrows(ArithmeticException.class, () -> fn.transformToIntValuesSV(block));
    assertEquals(exception.getMessage(), expectedMsg, op);
  }

  @Test
  public void testNullRowsDoNotTriggerSpuriousErrorsForAllOps() {
    ValueBlock block = valueBlock(5);
    // Rows 1 and 3 hold NULL sentinel in first arg (Integer.MIN_VALUE); rows 2 and 3 hold NULL in second arg (0).
    // Row 0 is a normal row; row 4 is a valid boundary row (MIN_VALUE / 1, MAX_VALUE + 0, MIN_VALUE % -1).
    RoaringBitmap firstNulls = RoaringBitmap.bitmapOf(1, 3);
    RoaringBitmap secondNulls = RoaringBitmap.bitmapOf(2, 3);
    RoaringBitmap combinedNulls = RoaringBitmap.bitmapOf(1, 2, 3);
    int np = NullValuePlaceHolder.INT;

    int[] addFirst = {10, np, Integer.MAX_VALUE, np, Integer.MAX_VALUE};
    int[] addSecond = {2, -1, 0, 0, 0};
    CheckedIntArithmeticTransformFunction addFn =
        initFunction("add", List.of(intArg(addFirst, firstNulls), intArg(addSecond, secondNulls)), true);
    assertEquals(addFn.transformToIntValuesSV(block), new int[]{12, np, np, np, Integer.MAX_VALUE});
    assertEquals(addFn.getNullBitmap(block), combinedNulls);

    int[] subFirst = {10, np, Integer.MIN_VALUE, np, Integer.MIN_VALUE};
    int[] subSecond = {2, 1, 0, 0, 0};
    CheckedIntArithmeticTransformFunction subFn =
        initFunction("sub", List.of(intArg(subFirst, firstNulls), intArg(subSecond, secondNulls)), true);
    assertEquals(subFn.transformToIntValuesSV(block), new int[]{8, np, np, np, Integer.MIN_VALUE});
    assertEquals(subFn.getNullBitmap(block), combinedNulls);

    int[] multFirst = {10, np, Integer.MIN_VALUE, np, Integer.MIN_VALUE};
    int[] multSecond = {2, -1, 0, 0, 1};
    CheckedIntArithmeticTransformFunction multFn =
        initFunction("mult", List.of(intArg(multFirst, firstNulls), intArg(multSecond, secondNulls)), true);
    assertEquals(multFn.transformToIntValuesSV(block), new int[]{20, np, np, np, Integer.MIN_VALUE});
    assertEquals(multFn.getNullBitmap(block), combinedNulls);

    int[] divFirst = {10, np, 10, np, Integer.MIN_VALUE};
    int[] divSecond = {2, -1, 0, 0, 1};
    CheckedIntArithmeticTransformFunction divFn =
        initFunction(CHECKED_DIV, List.of(intArg(divFirst, firstNulls), intArg(divSecond, secondNulls)), true);
    assertEquals(divFn.transformToIntValuesSV(block), new int[]{5, np, np, np, Integer.MIN_VALUE});
    assertEquals(divFn.getNullBitmap(block), combinedNulls);

    int[] modFirst = {9, np, 10, np, Integer.MIN_VALUE};
    int[] modSecond = {-5, 0, 0, 0, -1};
    CheckedIntArithmeticTransformFunction modFn =
        initFunction("mod", List.of(intArg(modFirst, firstNulls), intArg(modSecond, secondNulls)), true);
    assertEquals(modFn.transformToIntValuesSV(block), new int[]{4, np, np, np, 0});
    assertEquals(modFn.getNullBitmap(block), combinedNulls);

    CheckedIntArithmeticTransformFunction absFn =
        initFunction("abs", List.of(intArg(new int[]{-10, np, 5, np, Integer.MAX_VALUE}, firstNulls)), true);
    assertEquals(absFn.transformToIntValuesSV(block), new int[]{10, np, 5, np, Integer.MAX_VALUE});
    assertEquals(absFn.getNullBitmap(block), firstNulls);
  }

  @Test
  public void testNullHandlingEnabledStillThrowsOnRealNonNullError() {
    ValueBlock block = valueBlock(2);
    RoaringBitmap firstNulls = RoaringBitmap.bitmapOf(0);
    // Row 0 is NULL (sentinel safely skipped); row 1 is a real non-null MIN_VALUE / -1 overflow.
    CheckedIntArithmeticTransformFunction divFn = initFunction(CHECKED_DIV,
        List.of(intArg(new int[]{NullValuePlaceHolder.INT, Integer.MIN_VALUE}, firstNulls),
            intArg(new int[]{-1, -1}, null)),
        true);
    ArithmeticException overflow = expectThrows(ArithmeticException.class, () -> divFn.transformToIntValuesSV(block));
    assertEquals(overflow.getMessage(), OVERFLOW_MSG);

    // Row 0 is NULL; row 1 is a real non-null 10 % 0.
    CheckedIntArithmeticTransformFunction modFn = initFunction("mod",
        List.of(intArg(new int[]{NullValuePlaceHolder.INT, 10}, firstNulls), intArg(new int[]{0, 0}, null)), true);
    ArithmeticException divByZero = expectThrows(ArithmeticException.class, () -> modFn.transformToIntValuesSV(block));
    assertEquals(divByZero.getMessage(), DIV_ZERO_MSG);
  }

  @Test
  public void testEmptyBlockReturnsEmptyResult() {
    ValueBlock emptyBlock = valueBlock(0);
    CheckedIntArithmeticTransformFunction fn =
        initFunction("add", List.of(intArg(new int[0], null), intArg(new int[0], null)), true);
    assertEquals(fn.transformToIntValuesSV(emptyBlock).length, 0);
  }
}
