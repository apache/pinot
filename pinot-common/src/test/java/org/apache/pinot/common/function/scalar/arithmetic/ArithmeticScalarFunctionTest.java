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
package org.apache.pinot.common.function.scalar.arithmetic;

import java.util.List;
import java.util.function.IntSupplier;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.expectThrows;


/// Tests for arithmetic scalar function edge cases.
public class ArithmeticScalarFunctionTest {

  @Test
  public void testAbsIntegralOverflowFailsFast() {
    expectThrows(ArithmeticException.class, () -> AbsScalarFunction.intAbs(Integer.MIN_VALUE));
    expectThrows(ArithmeticException.class, () -> AbsScalarFunction.longAbs(Long.MIN_VALUE));
  }

  @Test
  public void testNegateIntegralOverflowFailsFast() {
    expectThrows(ArithmeticException.class, () -> NegateScalarFunction.intNegate(Integer.MIN_VALUE));
    expectThrows(ArithmeticException.class, () -> NegateScalarFunction.longNegate(Long.MIN_VALUE));
  }

  /// Regression test: additive/multiplicative operators expose only LONG and DOUBLE overloads, so an INT x INT pair
  /// must widen to the LONG overload. Otherwise the equal-argument-types branch in
  /// [BaseBinaryArithmeticScalarFunction] resolves the (absent) INT overload and silently falls back to DOUBLE,
  /// flipping whole-number arithmetic such as `COUNT(DISTINCT ...) * 60` from LONG to DOUBLE.
  @Test
  public void testWholeNumberArithmeticWidensToLong() {
    ColumnDataType[] intOperands = {ColumnDataType.INT, ColumnDataType.INT};
    List<BaseBinaryArithmeticScalarFunction> functions =
        List.of(new PlusScalarFunction(), new MinusScalarFunction(), new MultScalarFunction());
    for (BaseBinaryArithmeticScalarFunction function : functions) {
      FunctionInfo functionInfo = function.getFunctionInfo(intOperands);
      assertNotNull(functionInfo, function.getName() + " should resolve an overload for (INT, INT)");
      assertEquals(functionInfo.getMethod().getReturnType(), long.class,
          function.getName() + "(INT, INT) must widen to LONG");
    }
  }

  /// Companion invariant to [#testWholeNumberArithmeticWidensToLong()]: operators that expose a dedicated INT
  /// overload (and cannot overflow for equal-width operands) must keep INT x INT as INT. This asymmetry is why the
  /// widening fix lives in the individual functions rather than the shared [BaseBinaryArithmeticScalarFunction]
  /// dispatch - a blanket dispatch change would force these to LONG as well.
  @Test
  public void testIntPreservingArithmeticStaysInt() {
    ColumnDataType[] intOperands = {ColumnDataType.INT, ColumnDataType.INT};
    List<BaseBinaryArithmeticScalarFunction> functions =
        List.of(new ModScalarFunction(), new GreatestScalarFunction(), new LeastScalarFunction());
    for (BaseBinaryArithmeticScalarFunction function : functions) {
      FunctionInfo functionInfo = function.getFunctionInfo(intOperands);
      assertNotNull(functionInfo, function.getName() + " should resolve an overload for (INT, INT)");
      assertEquals(functionInfo.getMethod().getReturnType(), int.class,
          function.getName() + "(INT, INT) should stay INT");
    }
  }

  @DataProvider(name = "checkedIntValidCases")
  public Object[][] checkedIntValidCases() {
    return new Object[][]{
        {"add(MAX, 0)", (IntSupplier) () -> CheckedIntArithmetic.add(Integer.MAX_VALUE, 0), Integer.MAX_VALUE},
        {"add(MIN, 0)", (IntSupplier) () -> CheckedIntArithmetic.add(Integer.MIN_VALUE, 0), Integer.MIN_VALUE},
        {"add(MAX, MIN)", (IntSupplier) () -> CheckedIntArithmetic.add(Integer.MAX_VALUE, Integer.MIN_VALUE), -1},
        {"add(0, 0)", (IntSupplier) () -> CheckedIntArithmetic.add(0, 0), 0},
        {"add(-5, 3)", (IntSupplier) () -> CheckedIntArithmetic.add(-5, 3), -2},
        {"sub(MIN, 0)", (IntSupplier) () -> CheckedIntArithmetic.sub(Integer.MIN_VALUE, 0), Integer.MIN_VALUE},
        {"sub(MAX, 0)", (IntSupplier) () -> CheckedIntArithmetic.sub(Integer.MAX_VALUE, 0), Integer.MAX_VALUE},
        {"sub(MAX, MAX)", (IntSupplier) () -> CheckedIntArithmetic.sub(Integer.MAX_VALUE, Integer.MAX_VALUE), 0},
        {"sub(MIN, MIN)", (IntSupplier) () -> CheckedIntArithmetic.sub(Integer.MIN_VALUE, Integer.MIN_VALUE), 0},
        {"mult(MIN, 1)", (IntSupplier) () -> CheckedIntArithmetic.mult(Integer.MIN_VALUE, 1), Integer.MIN_VALUE},
        {"mult(MIN, 0)", (IntSupplier) () -> CheckedIntArithmetic.mult(Integer.MIN_VALUE, 0), 0},
        {"mult(0, MIN)", (IntSupplier) () -> CheckedIntArithmetic.mult(0, Integer.MIN_VALUE), 0},
        {"mult(-7, 6)", (IntSupplier) () -> CheckedIntArithmetic.mult(-7, 6), -42},
        {"div(-9, 2)", (IntSupplier) () -> CheckedIntArithmetic.div(-9, 2), -4},
        {"div(9, -2)", (IntSupplier) () -> CheckedIntArithmetic.div(9, -2), -4},
        {"div(-9, -2)", (IntSupplier) () -> CheckedIntArithmetic.div(-9, -2), 4},
        {"div(MIN, 1)", (IntSupplier) () -> CheckedIntArithmetic.div(Integer.MIN_VALUE, 1), Integer.MIN_VALUE},
        {"div(MAX, -1)", (IntSupplier) () -> CheckedIntArithmetic.div(Integer.MAX_VALUE, -1), -Integer.MAX_VALUE},
        {"mod(MIN, -1)", (IntSupplier) () -> CheckedIntArithmetic.mod(Integer.MIN_VALUE, -1), 0},
        {"mod(-9, 5)", (IntSupplier) () -> CheckedIntArithmetic.mod(-9, 5), -4},
        {"mod(9, -5)", (IntSupplier) () -> CheckedIntArithmetic.mod(9, -5), 4},
        {"mod(-9, -5)", (IntSupplier) () -> CheckedIntArithmetic.mod(-9, -5), -4},
        {"abs(0)", (IntSupplier) () -> CheckedIntArithmetic.abs(0), 0},
        {"abs(-42)", (IntSupplier) () -> CheckedIntArithmetic.abs(-42), 42},
        {"abs(MAX)", (IntSupplier) () -> CheckedIntArithmetic.abs(Integer.MAX_VALUE), Integer.MAX_VALUE}
    };
  }

  @Test(dataProvider = "checkedIntValidCases")
  public void testCheckedIntArithmeticValidValues(String label, IntSupplier operation, int expected) {
    assertEquals(operation.getAsInt(), expected, label);
  }

  @DataProvider(name = "checkedIntErrorCases")
  public Object[][] checkedIntErrorCases() {
    return new Object[][]{
        {"add(MAX, 1)", (Runnable) () -> CheckedIntArithmetic.add(Integer.MAX_VALUE, 1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"add(MIN, -1)", (Runnable) () -> CheckedIntArithmetic.add(Integer.MIN_VALUE, -1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"sub(MIN, 1)", (Runnable) () -> CheckedIntArithmetic.sub(Integer.MIN_VALUE, 1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"sub(MAX, -1)", (Runnable) () -> CheckedIntArithmetic.sub(Integer.MAX_VALUE, -1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"mult(100000, 100000)", (Runnable) () -> CheckedIntArithmetic.mult(100_000, 100_000),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"mult(MIN, -1)", (Runnable) () -> CheckedIntArithmetic.mult(Integer.MIN_VALUE, -1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"mult(MAX, 2)", (Runnable) () -> CheckedIntArithmetic.mult(Integer.MAX_VALUE, 2),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"mult(MIN, 2)", (Runnable) () -> CheckedIntArithmetic.mult(Integer.MIN_VALUE, 2),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"div(MIN, -1)", (Runnable) () -> CheckedIntArithmetic.div(Integer.MIN_VALUE, -1),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE},
        {"div(1, 0)", (Runnable) () -> CheckedIntArithmetic.div(1, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"div(0, 0)", (Runnable) () -> CheckedIntArithmetic.div(0, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"div(-1, 0)", (Runnable) () -> CheckedIntArithmetic.div(-1, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"div(MIN, 0)", (Runnable) () -> CheckedIntArithmetic.div(Integer.MIN_VALUE, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"div(MAX, 0)", (Runnable) () -> CheckedIntArithmetic.div(Integer.MAX_VALUE, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"mod(1, 0)", (Runnable) () -> CheckedIntArithmetic.mod(1, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"mod(0, 0)", (Runnable) () -> CheckedIntArithmetic.mod(0, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"mod(-5, 0)", (Runnable) () -> CheckedIntArithmetic.mod(-5, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"mod(MIN, 0)", (Runnable) () -> CheckedIntArithmetic.mod(Integer.MIN_VALUE, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"mod(MAX, 0)", (Runnable) () -> CheckedIntArithmetic.mod(Integer.MAX_VALUE, 0),
            CheckedIntArithmetic.DIVIDE_BY_ZERO_MESSAGE},
        {"abs(MIN)", (Runnable) () -> CheckedIntArithmetic.abs(Integer.MIN_VALUE),
            CheckedIntArithmetic.INTEGER_OVERFLOW_MESSAGE}
    };
  }

  @Test(dataProvider = "checkedIntErrorCases")
  public void testCheckedIntArithmeticOverflowAndDivideByZero(String label, Runnable action, String expectedMessage) {
    ArithmeticException exception = expectThrows(ArithmeticException.class, action::run);
    assertEquals(exception.getMessage(), expectedMessage, label);
  }
}
