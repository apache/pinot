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
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.CommonConstants.NullValuePlaceHolder;
import org.roaringbitmap.RoaringBitmap;


/// Multi-stage leaf-stage transform function for checked 32-bit `INT` arithmetic.
///
/// Delegates to [CheckedIntArithmetic] so leaf execution matches intermediate execution (`FunctionOperand`): both
/// throw [ArithmeticException] on 32-bit overflow or division/modulo by zero instead of clamping via `double`
/// narrowing or returning `0` on `y % 0`.
///
/// When null handling is enabled, rows present in any argument's null bitmap are skipped and receive
/// [NullValuePlaceHolder#INT], so null-sentinel storage values (`Integer.MIN_VALUE`, `0`) never trigger spurious
/// overflows or divide-by-zero errors.
///
/// Instances hold mutable per-block result buffers and are scoped to a single operator chain (not thread-safe).
public class CheckedIntArithmeticTransformFunction extends BaseTransformFunction {
  public enum Operation {
    ADD("add") {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.add(a, b);
      }
    },
    SUB("sub") {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.sub(a, b);
      }
    },
    MULT("mult") {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.mult(a, b);
      }
    },
    DIV(CheckedIntArithmetic.CHECKED_INT_DIV_FUNCTION_NAME) {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.div(a, b);
      }
    },
    MOD("mod") {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.mod(a, b);
      }
    },
    ABS("abs") {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.abs(a);
      }
    };

    private final String _name;

    Operation(String name) {
      _name = name;
    }

    abstract int apply(int a, int b);
  }

  private final Operation _operation;
  private TransformFunction _firstArgument;
  @Nullable
  private TransformFunction _secondArgument;

  CheckedIntArithmeticTransformFunction(Operation operation) {
    _operation = operation;
  }

  /// Returns a checked `INT` arithmetic transform function if `canonicalFunctionName` and `arguments` represent a
  /// supported single-value `INT` operation, or `null` to fall back to standard transform lookup.
  @Nullable
  public static CheckedIntArithmeticTransformFunction maybeCreate(String canonicalFunctionName,
      List<TransformFunction> arguments) {
    Operation operation = resolveOperation(canonicalFunctionName, arguments.size());
    if (operation == null) {
      return null;
    }
    for (TransformFunction argument : arguments) {
      TransformResultMetadata metadata = argument.getResultMetadata();
      if (!metadata.isSingleValue() || metadata.getDataType() != DataType.INT) {
        return null;
      }
    }
    return new CheckedIntArithmeticTransformFunction(operation);
  }

  @Nullable
  private static Operation resolveOperation(String canonicalFunctionName, int numArguments) {
    if (numArguments == 2) {
      switch (canonicalFunctionName) {
        case "add":
        case "plus":
          return Operation.ADD;
        case "sub":
        case "minus":
          return Operation.SUB;
        case "mult":
        case "times":
          return Operation.MULT;
        case CheckedIntArithmetic.CHECKED_INT_DIV_FUNCTION_NAME:
          return Operation.DIV;
        case "mod":
          return Operation.MOD;
        default:
          return null;
      }
    }
    if (numArguments == 1 && "abs".equals(canonicalFunctionName)) {
      return Operation.ABS;
    }
    return null;
  }

  @Override
  public String getName() {
    return _operation._name;
  }

  @Override
  public void init(List<TransformFunction> arguments, Map<String, ColumnContext> columnContextMap) {
    super.init(arguments, columnContextMap);
    _firstArgument = arguments.get(0);
    _secondArgument = arguments.size() > 1 ? arguments.get(1) : null;
  }

  @Override
  public TransformResultMetadata getResultMetadata() {
    return INT_SV_NO_DICTIONARY_METADATA;
  }

  @Override
  public int[] transformToIntValuesSV(ValueBlock valueBlock) {
    int length = valueBlock.getNumDocs();
    initIntValuesSV(length);
    RoaringBitmap nullBitmap = _nullHandlingEnabled ? getNullBitmap(valueBlock) : null;
    int[] firstValues = _firstArgument.transformToIntValuesSV(valueBlock);
    if (_secondArgument == null) {
      if (nullBitmap == null) {
        for (int i = 0; i < length; i++) {
          _intValuesSV[i] = _operation.apply(firstValues[i], 0);
        }
      } else {
        for (int i = 0; i < length; i++) {
          _intValuesSV[i] = nullBitmap.contains(i) ? NullValuePlaceHolder.INT : _operation.apply(firstValues[i], 0);
        }
      }
    } else {
      int[] secondValues = _secondArgument.transformToIntValuesSV(valueBlock);
      if (nullBitmap == null) {
        for (int i = 0; i < length; i++) {
          _intValuesSV[i] = _operation.apply(firstValues[i], secondValues[i]);
        }
      } else {
        for (int i = 0; i < length; i++) {
          _intValuesSV[i] =
              nullBitmap.contains(i) ? NullValuePlaceHolder.INT : _operation.apply(firstValues[i], secondValues[i]);
        }
      }
    }
    return _intValuesSV;
  }
}
