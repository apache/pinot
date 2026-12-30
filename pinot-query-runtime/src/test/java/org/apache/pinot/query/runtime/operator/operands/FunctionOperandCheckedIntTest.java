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
package org.apache.pinot.query.runtime.operator.operands;

import java.util.Arrays;
import java.util.List;
import org.apache.pinot.common.function.scalar.arithmetic.CheckedIntArithmetic;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Unit tests verifying checked 32-bit `INT` arithmetic semantics in [FunctionOperand] (intermediate MSE stages).
public class FunctionOperandCheckedIntTest {
  private static final DataSchema INT_PAIR_SCHEMA =
      new DataSchema(new String[]{"a", "b"}, new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.INT});
  private static final String OVERFLOW_MSG = CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE;
  private static final String DIV_ZERO_MSG = CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE;

  private static FunctionOperand binaryOperand(String functionName, ColumnDataType resultType) {
    RexExpression.FunctionCall call = new RexExpression.FunctionCall(resultType, functionName,
        List.of(new RexExpression.InputRef(0), new RexExpression.InputRef(1)));
    return new FunctionOperand(call, INT_PAIR_SCHEMA, true);
  }

  private static FunctionOperand unaryOperand(String functionName, ColumnDataType resultType) {
    RexExpression.FunctionCall call =
        new RexExpression.FunctionCall(resultType, functionName, List.of(new RexExpression.InputRef(0)));
    return new FunctionOperand(call, INT_PAIR_SCHEMA, true);
  }

  @DataProvider(name = "errorCases")
  public Object[][] errorCases() {
    return new Object[][]{
        {"PLUS", Integer.MAX_VALUE, 1, OVERFLOW_MSG},
        {"ADD", Integer.MIN_VALUE, -1, OVERFLOW_MSG},
        {"MINUS", Integer.MIN_VALUE, 1, OVERFLOW_MSG},
        {"SUB", Integer.MAX_VALUE, -1, OVERFLOW_MSG},
        {"TIMES", 100_000, 100_000, OVERFLOW_MSG},
        {"MULT", Integer.MIN_VALUE, -1, OVERFLOW_MSG},
        {"TIMES", Integer.MAX_VALUE, 2, OVERFLOW_MSG},
        {"MULT", Integer.MIN_VALUE, 2, OVERFLOW_MSG},
        {"DIVIDE", Integer.MIN_VALUE, -1, OVERFLOW_MSG},
        {"DIV", Integer.MIN_VALUE, -1, OVERFLOW_MSG},
        {"DIVIDE", 5, 0, DIV_ZERO_MSG},
        {"DIVIDE", 0, 0, DIV_ZERO_MSG},
        {"MOD", 5, 0, DIV_ZERO_MSG},
        {"MOD", 0, 0, DIV_ZERO_MSG},
        {"MOD", -5, 0, DIV_ZERO_MSG},
        {"ABS", Integer.MIN_VALUE, null, OVERFLOW_MSG}
    };
  }

  @Test(dataProvider = "errorCases")
  public void testErrorsThrowQueryExecutionException(String op, int first, Integer second, String expectedSubstring) {
    FunctionOperand operand =
        second == null ? unaryOperand(op, ColumnDataType.INT) : binaryOperand(op, ColumnDataType.INT);
    List<Object> row = second == null ? List.of(first, 0) : List.of(first, second);
    QueryException exception = expectThrows(QueryException.class, () -> operand.apply(row));
    assertEquals(exception.getErrorCode(), QueryErrorCode.QUERY_EXECUTION, op);
    assertTrue(exception.getMessage().contains(expectedSubstring),
        op + ": expected message containing '" + expectedSubstring + "' but got: " + exception.getMessage());
  }

  @DataProvider(name = "validBoundaryCases")
  public Object[][] validBoundaryCases() {
    return new Object[][]{
        {"PLUS", Integer.MAX_VALUE, 0, Integer.MAX_VALUE},
        {"PLUS", Integer.MIN_VALUE, 0, Integer.MIN_VALUE},
        {"PLUS", Integer.MAX_VALUE, Integer.MIN_VALUE, -1},
        {"MINUS", Integer.MIN_VALUE, 0, Integer.MIN_VALUE},
        {"TIMES", Integer.MIN_VALUE, 1, Integer.MIN_VALUE},
        {"TIMES", Integer.MIN_VALUE, 0, 0},
        {"DIVIDE", -9, 2, -4},
        {"DIVIDE", Integer.MIN_VALUE, 1, Integer.MIN_VALUE},
        {"DIVIDE", Integer.MAX_VALUE, -1, -Integer.MAX_VALUE},
        {"MOD", Integer.MIN_VALUE, -1, 0},
        {"MOD", 9, -5, 4},
        {"MOD", -9, -5, -4},
        {"ABS", 0, null, 0},
        {"ABS", -42, null, 42},
        {"ABS", Integer.MAX_VALUE, null, Integer.MAX_VALUE}
    };
  }

  @Test(dataProvider = "validBoundaryCases")
  public void testValidBoundaryValues(String op, int first, Integer second, int expected) {
    FunctionOperand operand =
        second == null ? unaryOperand(op, ColumnDataType.INT) : binaryOperand(op, ColumnDataType.INT);
    List<Object> row = second == null ? List.of(first, 0) : List.of(first, second);
    assertEquals(operand.apply(row), expected, op);
  }

  @Test
  public void testNullsPropagateWithoutError() {
    assertNull(binaryOperand("PLUS", ColumnDataType.INT).apply(Arrays.asList(Integer.MAX_VALUE, null)));
    assertNull(binaryOperand("PLUS", ColumnDataType.INT).apply(Arrays.asList(null, Integer.MAX_VALUE)));
    assertNull(binaryOperand("MINUS", ColumnDataType.INT).apply(Arrays.asList(Integer.MIN_VALUE, null)));
    assertNull(binaryOperand("TIMES", ColumnDataType.INT).apply(Arrays.asList(null, Integer.MIN_VALUE)));
    assertNull(binaryOperand("DIVIDE", ColumnDataType.INT).apply(Arrays.asList(null, 0)));
    assertNull(binaryOperand("DIVIDE", ColumnDataType.INT).apply(Arrays.asList(Integer.MIN_VALUE, null)));
    assertNull(binaryOperand("MOD", ColumnDataType.INT).apply(Arrays.asList(null, 0)));
    assertNull(binaryOperand("MOD", ColumnDataType.INT).apply(Arrays.asList(10, null)));
    assertNull(unaryOperand("ABS", ColumnDataType.INT).apply(Arrays.asList(null, 0)));
  }

  @Test
  public void testLiteralOnlyErrorIsNotCached() {
    RexExpression.FunctionCall call = new RexExpression.FunctionCall(ColumnDataType.INT, "DIVIDE",
        List.of(new RexExpression.Literal(ColumnDataType.INT, Integer.MIN_VALUE),
            new RexExpression.Literal(ColumnDataType.INT, -1)));
    FunctionOperand operand = new FunctionOperand(call, INT_PAIR_SCHEMA, true);
    for (int i = 0; i < 2; i++) {
      QueryException exception = expectThrows(QueryException.class, () -> operand.apply(List.of(0, 0)));
      assertEquals(exception.getErrorCode(), QueryErrorCode.QUERY_EXECUTION);
      assertTrue(exception.getMessage().contains(OVERFLOW_MSG));
    }
  }

  @Test
  public void testNonIntResultTypesAreNotIntercepted() {
    // Scalar divide(int, int) has DOUBLE return type and must keep floating-point semantics.
    assertEquals(binaryOperand("divide", ColumnDataType.DOUBLE).apply(List.of(1, 2)), 0.5d);
    assertEquals(binaryOperand("divide", ColumnDataType.DOUBLE).apply(List.of(1, 0)), Double.POSITIVE_INFINITY);

    // Explicit LONG result type must keep LONG widening semantics.
    assertEquals(binaryOperand("PLUS", ColumnDataType.LONG).apply(List.of(Integer.MAX_VALUE, 1)),
        (long) Integer.MAX_VALUE + 1L);
  }
}
