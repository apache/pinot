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

import com.google.common.base.Preconditions;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.function.FunctionUtils;
import org.apache.pinot.common.function.QueryFunctionInvoker;
import org.apache.pinot.common.function.TransformFunctionType;
import org.apache.pinot.common.function.scalar.arithmetic.CheckedIntArithmetic;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.runtime.operator.utils.TypeUtils;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.PinotDataType;


/// Evaluates scalar function calls generated from [RexExpression]s. Immutable and stable calls on literal arguments
/// cache their result on first use, including null. Like [LiteralOperand], cached results are shared and must not be
/// mutated. Instances are scoped to one query and operator chain and are not thread-safe.
public class FunctionOperand implements TransformOperand {
  private enum CheckedIntOp {
    ADD {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.add(a, b);
      }
    },
    SUB {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.sub(a, b);
      }
    },
    MULT {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.mult(a, b);
      }
    },
    DIV {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.div(a, b);
      }
    },
    MOD {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.mod(a, b);
      }
    },
    ABS {
      @Override
      int apply(int a, int b) {
        return CheckedIntArithmetic.abs(a);
      }
    };

    abstract int apply(int a, int b);
  }

  private final ColumnDataType _resultType;
  @Nullable
  private final CheckedIntOp _checkedIntOp;
  private final QueryFunctionInvoker _functionInvoker;
  private final ColumnDataType _functionInvokerResultType;
  private final boolean _needsConversion;
  private final List<TransformOperand> _operands;
  private final Object[] _reusableOperandHolder;
  private final boolean _replaceNullJsonOperands;
  @Nullable
  private final Object _jsonNullDefault;
  private final boolean _cacheable;
  private boolean _resultCached;
  private Object _cachedResult;

  public FunctionOperand(RexExpression.FunctionCall functionCall, DataSchema dataSchema) {
    this(functionCall, dataSchema, false);
  }

  public FunctionOperand(RexExpression.FunctionCall functionCall, DataSchema dataSchema,
      boolean nullHandlingEnabled) {
    _resultType = functionCall.getDataType();
    List<RexExpression> operands = functionCall.getFunctionOperands();
    int numOperands = operands.size();
    ColumnDataType[] argumentTypes = new ColumnDataType[numOperands];
    for (int i = 0; i < numOperands; i++) {
      RexExpression operand = operands.get(i);
      ColumnDataType argumentType;
      if (operand instanceof RexExpression.InputRef) {
        argumentType = dataSchema.getColumnDataType(((RexExpression.InputRef) operand).getIndex());
      } else if (operand instanceof RexExpression.Literal) {
        argumentType = ((RexExpression.Literal) operand).getDataType();
      } else {
        assert operand instanceof RexExpression.FunctionCall;
        argumentType = ((RexExpression.FunctionCall) operand).getDataType();
      }
      argumentTypes[i] = argumentType;
    }
    String functionName = functionCall.getFunctionName();
    String canonicalName = FunctionRegistry.canonicalize(functionName);
    _checkedIntOp = resolveCheckedIntOp(canonicalName, argumentTypes, _resultType);
    _replaceNullJsonOperands = !nullHandlingEnabled && TransformFunctionType.isJsonExtractScalar(canonicalName);
    FunctionInfo functionInfo = FunctionRegistry.lookupFunctionInfo(canonicalName, argumentTypes);
    if (functionInfo == null) {
      if (FunctionRegistry.contains(canonicalName)) {
        throw new IllegalArgumentException(
            String.format("Unsupported function: %s with argument types: %s", functionName,
                Arrays.toString(argumentTypes)));
      } else {
        throw new IllegalArgumentException(String.format("Unsupported function: %s", functionName));
      }
    }
    _functionInvoker = new QueryFunctionInvoker(functionInfo);
    if (!_functionInvoker.getMethod().isVarArgs()) {
      Class<?>[] parameterClasses = _functionInvoker.getParameterClasses();
      PinotDataType[] parameterTypes = _functionInvoker.getParameterTypes();
      boolean needsConversion = false;
      for (int i = 0; i < numOperands; i++) {
        Preconditions.checkState(parameterTypes[i] != null, "Unsupported parameter class: %s for method: %s",
            parameterClasses[i], functionInfo.getMethod());
        if (!needsConversion) {
          // For array-typed parameters, always require conversion: the runtime Java class may
          // differ from the canonical stored type (e.g. Double[] vs double[] after DataBlock
          // deserialization in the multi-stage engine), and Method.invoke does not autobox arrays.
          ColumnDataType parameterColumnType = FunctionUtils.getColumnDataType(parameterClasses[i]);
          if (parameterColumnType == null || argumentTypes[i] != parameterColumnType
              || parameterClasses[i].isArray()) {
            needsConversion = true;
          }
        }
      }
      _needsConversion = needsConversion;
    } else {
      _needsConversion = false;
    }
    ColumnDataType functionInvokerResultType = FunctionUtils.getColumnDataType(_functionInvoker.getResultClass());
    // Handle unrecognized result class with STRING
    _functionInvokerResultType = functionInvokerResultType != null ? functionInvokerResultType : ColumnDataType.STRING;
    _operands = new ArrayList<>(numOperands);
    for (RexExpression operand : operands) {
      _operands.add(TransformOperandFactory.getTransformOperand(operand, dataSchema, nullHandlingEnabled));
    }
    _jsonNullDefault = _replaceNullJsonOperands && numOperands == 4
        ? getJsonNullDefault(((RexExpression.Literal) operands.get(2)).getValue()) : null;
    _reusableOperandHolder = new Object[numOperands];
    _cacheable = functionInfo.getVolatility() != FunctionVolatility.VOLATILE
        && _operands.stream().allMatch(LiteralOperand.class::isInstance);
  }

  @Override
  public ColumnDataType getResultType() {
    return _resultType;
  }

  @Nullable
  @Override
  public Object apply(List<Object> row) {
    if (_resultCached) {
      return _cachedResult;
    }
    if (_checkedIntOp != null) {
      Object convertedResult = applyCheckedIntOp(row);
      if (_cacheable) {
        _cachedResult = convertedResult;
        _resultCached = true;
      }
      return convertedResult;
    }
    for (int i = 0; i < _operands.size(); i++) {
      TransformOperand operand = _operands.get(i);
      Object value = operand.apply(row);
      _reusableOperandHolder[i] = value != null ? operand.getResultType().toExternal(value) : null;
    }
    if (_replaceNullJsonOperands) {
      if (_reusableOperandHolder[0] == null) {
        ColumnDataType inputType = _operands.get(0).getResultType();
        Object nullPlaceholder = inputType.getNullPlaceholder();
        // An untyped SQL NULL has UNKNOWN type and therefore no generic placeholder. The leaf transform reads every
        // non-BYTES JSON input through transformToStringValuesSV(), whose NULL literal value is the empty string.
        _reusableOperandHolder[0] = nullPlaceholder != null ? inputType.toExternal(nullPlaceholder) : "";
      }
      if (_reusableOperandHolder.length == 4 && _reusableOperandHolder[3] == null) {
        _reusableOperandHolder[3] = _jsonNullDefault;
      }
    }
    Object result;
    if (_functionInvoker.getMethod().isVarArgs()) {
      result = _functionInvoker.invoke(new Object[]{_reusableOperandHolder});
    } else {
      if (_needsConversion) {
        _functionInvoker.convertTypes(_reusableOperandHolder);
      }
      result = _functionInvoker.invoke(_reusableOperandHolder);
    }
    Object convertedResult = result != null ? TypeUtils.convert(_functionInvokerResultType.toInternal(result),
        _resultType.getStoredType()) : null;
    if (_cacheable) {
      _cachedResult = convertedResult;
      _resultCached = true;
    }
    return convertedResult;
  }

  @Nullable
  private static CheckedIntOp resolveCheckedIntOp(String canonicalName, ColumnDataType[] argumentTypes,
      ColumnDataType resultType) {
    if (resultType != ColumnDataType.INT) {
      return null;
    }
    int numArguments = argumentTypes.length;
    if (numArguments == 2 && argumentTypes[0] == ColumnDataType.INT && argumentTypes[1] == ColumnDataType.INT) {
      switch (canonicalName) {
        case "add":
        case "plus":
          return CheckedIntOp.ADD;
        case "sub":
        case "minus":
          return CheckedIntOp.SUB;
        case "mult":
        case "times":
          return CheckedIntOp.MULT;
        case "div":
        case "divide":
          return CheckedIntOp.DIV;
        case "mod":
          return CheckedIntOp.MOD;
        default:
          return null;
      }
    }
    if (numArguments == 1 && argumentTypes[0] == ColumnDataType.INT && "abs".equals(canonicalName)) {
      return CheckedIntOp.ABS;
    }
    return null;
  }

  @Nullable
  private Object applyCheckedIntOp(List<Object> row) {
    Object first = _operands.get(0).apply(row);
    Object second = _operands.size() == 2 ? _operands.get(1).apply(row) : null;
    if (first == null || (_operands.size() == 2 && second == null)) {
      return null;
    }
    int firstInt = ((Number) first).intValue();
    int secondInt = second != null ? ((Number) second).intValue() : 0;
    try {
      return _checkedIntOp.apply(firstInt, secondInt);
    } catch (ArithmeticException e) {
      throw QueryErrorCode.QUERY_EXECUTION.asException(e);
    }
  }

  @Nullable
  private static Object getJsonNullDefault(@Nullable Object resultsType) {
    if (resultsType == null) {
      return null;
    }
    String baseType = resultsType.toString().toUpperCase(Locale.ROOT);
    if (baseType.endsWith("_ARRAY")) {
      baseType = baseType.substring(0, baseType.length() - 6);
    }
    switch (baseType) {
      case "INT":
      case "BOOLEAN":
        return 0;
      case "LONG":
      case "TIMESTAMP":
        return 0L;
      case "FLOAT":
        return 0F;
      case "DOUBLE":
        return 0D;
      case "BIG_DECIMAL":
        return BigDecimal.ZERO;
      case "STRING":
      case "JSON":
        return "";
      case "BYTES":
        return new byte[0];
      default:
        return null;
    }
  }
}
