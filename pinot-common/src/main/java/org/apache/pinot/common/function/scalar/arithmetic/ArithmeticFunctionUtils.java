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

import com.google.common.annotations.VisibleForTesting;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.pinot.common.function.sql.PinotSqlFunction;


/// Shared Calcite registration utilities for arithmetic scalar functions.
///
/// This helper is stateless and thread-safe.
final class ArithmeticFunctionUtils {
  private ArithmeticFunctionUtils() {
  }

  static PinotSqlFunction unaryArithmeticSqlFunction(String name) {
    return new PinotSqlFunction(name, ArithmeticFunctionUtils::inferUnaryReturnType,
        OperandTypes.family(List.of(SqlTypeFamily.ANY)));
  }

  static PinotSqlFunction binaryArithmeticSqlFunction(String name) {
    return new PinotSqlFunction(name, ArithmeticFunctionUtils::inferBinaryReturnType,
        OperandTypes.family(List.of(SqlTypeFamily.ANY, SqlTypeFamily.ANY)));
  }

  private static RelDataType inferUnaryReturnType(SqlOperatorBinding opBinding) {
    SqlTypeName returnType =
        SqlTypeUtil.isNumeric(opBinding.getOperandType(0)) ? normalizeNumericType(opBinding.getOperandType(0))
            : SqlTypeName.DOUBLE;
    return createTypeWithOperandNullability(opBinding, returnType);
  }

  private static RelDataType inferBinaryReturnType(SqlOperatorBinding opBinding) {
    RelDataType leftType = opBinding.getOperandType(0);
    RelDataType rightType = opBinding.getOperandType(1);
    SqlTypeName returnType;
    if (SqlTypeUtil.isNumeric(leftType) && SqlTypeUtil.isNumeric(rightType)) {
      SqlTypeName leftSqlType = normalizeNumericType(leftType);
      SqlTypeName rightSqlType = normalizeNumericType(rightType);
      if (leftSqlType == rightSqlType) {
        returnType = leftSqlType;
      } else if (isIntegral(leftSqlType) && isIntegral(rightSqlType)) {
        returnType = SqlTypeName.BIGINT;
      } else if (leftSqlType == SqlTypeName.DECIMAL || rightSqlType == SqlTypeName.DECIMAL) {
        returnType = SqlTypeName.DECIMAL;
      } else if (leftSqlType == SqlTypeName.DOUBLE || rightSqlType == SqlTypeName.DOUBLE) {
        returnType = SqlTypeName.DOUBLE;
      } else {
        returnType = SqlTypeName.REAL;
      }
    } else {
      // Preserve legacy coercions (for example, STRING inputs) by validating these functions as DOUBLE-returning.
      returnType = SqlTypeName.DOUBLE;
    }
    return createTypeWithOperandNullability(opBinding, returnType);
  }

  @VisibleForTesting
  static SqlTypeName normalizeNumericType(RelDataType relDataType) {
    switch (relDataType.getSqlTypeName()) {
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      // Unsigned integer types (Calcite 1.41+, CALCITE-1466) are now reachable under BABEL. Normalize the supported
      // ones to the narrowest signed integral type that holds their range (UTINYINT/USMALLINT fit in INTEGER; UINTEGER
      // needs BIGINT) so arithmetic over an unsigned-cast operand stays integral instead of falling through to DOUBLE.
      // UBIGINT is unsupported (rejected during plan conversion), so it is not handled here. isIntegral() below
      // operates on this normalized output, so it needs no separate unsigned arms.
      case UTINYINT:
      case USMALLINT:
        return SqlTypeName.INTEGER;
      case BIGINT:
      case UINTEGER:
        return SqlTypeName.BIGINT;
      case REAL:
      case FLOAT:
        return SqlTypeName.REAL;
      case DOUBLE:
        return SqlTypeName.DOUBLE;
      case DECIMAL:
        return normalizeDecimalType(relDataType);
      default:
        return SqlTypeName.DOUBLE;
    }
  }

  /// Maps a fractional `DECIMAL` that Pinot runs as `DOUBLE` to `DOUBLE`, using the same precision limit as
  /// `RelToPlanNodeConverter#resolveDecimal` in the multi-stage planner. The runtime picks the implementation from that
  /// column type, so the return type must agree with it. For example, the literal `1.0` is `DECIMAL(2, 1)` and runs as
  /// `DOUBLE`, so `greatest(doubleExpr, 1.0)` returns `DOUBLE`.
  ///
  /// A scale-zero `DECIMAL` stays `DECIMAL`, although Pinot runs a small one as `INT` or `LONG`. An integral return
  /// type makes Calcite type the enclosing arithmetic as integral, so
  /// `greatest(intExpr, CAST(3 AS DECIMAL(5, 0))) / 2` divides as integers. Paired with `REAL`, an integral type also
  /// makes the result `REAL`, which rounds a large value.
  private static SqlTypeName normalizeDecimalType(RelDataType relDataType) {
    boolean runsAsDouble = relDataType.getScale() > 0 && relDataType.getPrecision() <= 30;
    return runsAsDouble ? SqlTypeName.DOUBLE : SqlTypeName.DECIMAL;
  }

  private static boolean isIntegral(SqlTypeName sqlTypeName) {
    return sqlTypeName == SqlTypeName.INTEGER || sqlTypeName == SqlTypeName.BIGINT;
  }

  private static RelDataType createTypeWithOperandNullability(SqlOperatorBinding opBinding, SqlTypeName sqlTypeName) {
    RelDataTypeFactory typeFactory = opBinding.getTypeFactory();
    RelDataType type = typeFactory.createSqlType(sqlTypeName);
    boolean nullable = opBinding.collectOperandTypes().stream().anyMatch(RelDataType::isNullable);
    return typeFactory.createTypeWithNullability(type, nullable);
  }
}
