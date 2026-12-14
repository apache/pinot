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

  /// Maps a `DECIMAL` to the type Pinot runs it as, using the same precision and scale limits as
  /// `RelToPlanNodeConverter#resolveDecimal` in the multi-stage planner. The runtime picks the implementation from that
  /// column type, so the return type must agree with it. For example, the literal `1.0` is `DECIMAL(2, 1)` and runs as
  /// `DOUBLE`, so `greatest(doubleExpr, 1.0)` returns `DOUBLE`. Only a decimal that Pinot runs as `BIG_DECIMAL` stays
  /// `DECIMAL`.
  private static SqlTypeName normalizeDecimalType(RelDataType relDataType) {
    int precision = relDataType.getPrecision();
    if (relDataType.getScale() == 0) {
      if (precision <= 10) {
        return SqlTypeName.INTEGER;
      }
      return precision <= 38 ? SqlTypeName.BIGINT : SqlTypeName.DECIMAL;
    }
    return precision <= 30 ? SqlTypeName.DOUBLE : SqlTypeName.DECIMAL;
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
