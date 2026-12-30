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


/// Checked 32-bit `INT` arithmetic operations shared by multi-stage query engine leaf and intermediate execution.
///
/// Every operation fails fast with an [ArithmeticException] on 32-bit overflow (`"integer overflow"`) or division /
/// modulo by zero (`"/ by zero"`), matching [NegateScalarFunction#intNegate], [AbsScalarFunction#intAbs], and
/// [ModScalarFunction#intMod]. `mod(Integer.MIN_VALUE, -1)` returns `0` because the mathematical remainder does not
/// overflow.
///
/// This is intentionally separate from [PlusScalarFunction], [MinusScalarFunction], and [MultScalarFunction], which
/// widen `(INT, INT)` to `LONG` for single-stage post-aggregation and planner literal folding.
///
/// This utility is stateless and thread-safe.
public final class CheckedIntArithmetic {
  /// Internal canonical function name emitted on the server leaf plan for SQL `INT / INT` division, distinguishing it
  /// from the `divide(double, double)` scalar function whose return type is `DOUBLE`.
  public static final String CHECKED_INT_DIV_FUNCTION_NAME = "checkedintdiv";

  public static final String INTEGER_OVERFLOW_MESSAGE = "integer overflow";
  public static final String DIVIDE_BY_ZERO_MESSAGE = "/ by zero";

  private CheckedIntArithmetic() {
  }

  public static int add(int a, int b) {
    return Math.addExact(a, b);
  }

  public static int sub(int a, int b) {
    return Math.subtractExact(a, b);
  }

  public static int mult(int a, int b) {
    return Math.multiplyExact(a, b);
  }

  public static int div(int a, int b) {
    if (b == 0) {
      throw new ArithmeticException(DIVIDE_BY_ZERO_MESSAGE);
    }
    if (a == Integer.MIN_VALUE && b == -1) {
      throw new ArithmeticException(INTEGER_OVERFLOW_MESSAGE);
    }
    return a / b;
  }

  public static int mod(int a, int b) {
    if (b == 0) {
      throw new ArithmeticException(DIVIDE_BY_ZERO_MESSAGE);
    }
    return a % b;
  }

  public static int abs(int a) {
    if (a == Integer.MIN_VALUE) {
      throw new ArithmeticException(INTEGER_OVERFLOW_MESSAGE);
    }
    return Math.abs(a);
  }
}
