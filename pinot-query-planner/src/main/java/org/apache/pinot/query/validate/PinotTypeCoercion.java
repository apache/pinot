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
package org.apache.pinot.query.validate;

import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.sql.validate.implicit.TypeCoercionImpl;
import org.apache.calcite.util.Static;
import org.apache.calcite.util.TimestampString;
import org.apache.pinot.calcite.sql.fun.PinotOperatorTable;


/// Custom implementation of Calcite's default type coercion implementation to add Pinot specific type coercion rules.
/// The additional rules are for TIMESTAMP / BIGINT types and for intervals. For binary arithmetic and binary
/// comparison operators, we add implicit casts between TIMESTAMP and BIGINT. For other standard operators, we add
/// implicit casts in both directions as and when needed (TIMESTAMP -> BIGINT and BIGINT -> TIMESTAMP).
///
/// This always works since Pinot's execution type for the TIMESTAMP SQL type is LONG (i.e., BIGINT). We add these
/// implicit casts for convenience since the single-stage engine already treats the two types as interchangeable and
/// many common user query patterns include things like TIMESTAMP + LONG or TIMESTAMP - LONG or TIMESTAMP > LONG.
///
/// For binary arithmetic, the cast is always added on the TIMESTAMP side so that the result is BIGINT (long) arithmetic
/// (e.g., TIMESTAMP - LONG -> BIGINT). For binary comparisons, we prefer to add the cast on the operand that is not a
/// column reference whenever possible. For example, given a TIMESTAMP column `ts` and a BIGINT literal `L`,
/// `ts > L` is rewritten as `ts > CAST(L AS TIMESTAMP)` rather than `CAST(ts AS BIGINT) > L`. This
/// avoids wrapping the column in a per-row CAST (which is expensive on the query path and breaks index applicability)
/// while remaining semantically equivalent. If both sides are column references (or neither is), we fall back to
/// casting the TIMESTAMP side to BIGINT to preserve the long-standing default behavior. `BETWEEN` and `IN` cast the
/// bounds or the list to the type of the value.
///
/// A TIMESTAMP is compared as a number with a number that can have a fraction, for example in
/// `ts > (SELECT AVG(ts) FROM t)`, because a cast of the number to TIMESTAMP would drop the fraction.
///
/// An interval of weeks to seconds can be compared with a number or a TIMESTAMP, for example in
/// `ts2 - ts1 < INTERVAL '1' HOUR`. It stands for its number of milliseconds, so `ts > INTERVAL '7' DAY` compares `ts`
/// with 1970-01-08, as in the single-stage engine. Months, quarters and years have no fixed length, so they cannot be
/// compared with a number.
public class PinotTypeCoercion extends TypeCoercionImpl {
  public PinotTypeCoercion(RelDataTypeFactory typeFactory,
      SqlValidator validator) {
    super(typeFactory, validator);
  }

  @Override
  public boolean binaryArithmeticCoercion(SqlCallBinding binding) {
    SqlOperator operator = binding.getOperator();
    SqlKind kind = operator.getKind();

    if (binding.getOperandCount() == 2 && kind.belongsTo(SqlKind.BINARY_ARITHMETIC)) {
      final RelDataType type1 = binding.getOperandType(0);
      final RelDataType type2 = binding.getOperandType(1);

      if (SqlTypeUtil.isTimestamp(type1) && SqlTypeUtil.isIntType(type2)) {
        return coerceOperandType(binding.getScope(), binding.getCall(), 0, factory.createSqlType(SqlTypeName.BIGINT));
      }
      if (SqlTypeUtil.isIntType(type1) && SqlTypeUtil.isTimestamp(type2)) {
        return coerceOperandType(binding.getScope(), binding.getCall(), 1, factory.createSqlType(SqlTypeName.BIGINT));
      }
    }

    return super.binaryArithmeticCoercion(binding);
  }

  @Override
  public boolean binaryComparisonCoercion(SqlCallBinding binding) {
    SqlOperator operator = binding.getOperator();
    SqlKind kind = operator.getKind();
    rejectTextNextToInterval(binding);
    boolean coerced = coerceIntervals(binding);

    if (binding.getOperandCount() == 2 && kind.belongsTo(SqlKind.BINARY_COMPARISON)) {
      final RelDataType type1 = binding.getOperandType(0);
      final RelDataType type2 = binding.getOperandType(1);

      boolean firstIsTimestamp = SqlTypeUtil.isTimestamp(type1);
      boolean secondIsTimestamp = SqlTypeUtil.isTimestamp(type2);

      if ((firstIsTimestamp && SqlTypeUtil.isNumeric(type2)) || (SqlTypeUtil.isNumeric(type1) && secondIsTimestamp)) {
        int timestampIdx = firstIsTimestamp ? 0 : 1;
        int numberIdx = firstIsTimestamp ? 1 : 0;
        // Prefer casting the non-column-reference operand to keep the column unwrapped.
        // When the TIMESTAMP operand is a column and the BIGINT operand is not, cast the BIGINT operand to TIMESTAMP
        // rather than wrapping the column in a per-row CAST. This is semantically equivalent because Pinot's
        // execution type for TIMESTAMP is LONG. A number with a fraction must stay a number.
        if (SqlTypeUtil.isIntType(binding.getOperandType(numberIdx)) && isColumnReference(binding.operand(timestampIdx))
            && !isColumnReference(binding.operand(numberIdx))) {
          return coerceOperandType(binding.getScope(), binding.getCall(), numberIdx,
              factory.createSqlType(SqlTypeName.TIMESTAMP));
        }
        return coerceOperandType(binding.getScope(), binding.getCall(), timestampIdx,
            factory.createSqlType(SqlTypeName.BIGINT));
      }
    }

    return super.binaryComparisonCoercion(binding) || coerced;
  }

  /// Finds the type in which `BETWEEN` and `IN` compare a TIMESTAMP and a number.
  ///
  /// The first type is the type of the value and the second type is the type of a bound or of the list. An integer or
  /// TIMESTAMP value keeps its type, because the value is the operand that usually is a column. A number with a
  /// fraction is always compared as a number.
  @Nullable
  @Override
  public RelDataType commonTypeForBinaryComparison(@Nullable RelDataType type1, @Nullable RelDataType type2) {
    if (type1 != null && type2 != null) {
      boolean nullable = type1.isNullable() || type2.isNullable();
      RelDataType bigint = factory.createTypeWithNullability(factory.createSqlType(SqlTypeName.BIGINT), nullable);
      if (SqlTypeUtil.isTimestamp(type1) && SqlTypeUtil.isNumeric(type2)) {
        // A TIMESTAMP(0) cast would round both integer bounds down to the same second.
        if (SqlTypeUtil.isIntType(type2) && type1.getPrecision() < 3) {
          return bigint;
        }
        return SqlTypeUtil.isIntType(type2) ? factory.createTypeWithNullability(type1, nullable)
            : super.commonTypeForBinaryComparison(bigint, type2);
      }
      if (SqlTypeUtil.isNumeric(type1) && SqlTypeUtil.isTimestamp(type2)) {
        return SqlTypeUtil.isIntType(type1) ? bigint : super.commonTypeForBinaryComparison(type1, bigint);
      }
    }
    return super.commonTypeForBinaryComparison(type1, type2);
  }

  @Override
  public boolean inOperationCoercion(SqlCallBinding binding) {
    rejectTextNextToInterval(binding);
    boolean coerced = false;
    SqlNode values = binding.operand(1);
    if (values instanceof SqlNodeList) {
      RelDataType valueType = binding.getOperandType(0);
      RelDataType listType = binding.getOperandType(1);
      if (isDayTimeInterval(valueType) && isNumberOrTimestamp(listType)) {
        binding.getCall().setOperand(0, intervalToTimestamp(binding.getScope(), binding.operand(0)));
        coerced = true;
      } else if (isNumberOrTimestamp(valueType) && isDayTimeInterval(listType)) {
        SqlNodeList list = (SqlNodeList) values;
        for (int i = 0; i < list.size(); i++) {
          list.set(i, intervalToTimestamp(binding.getScope(), list.get(i)));
        }
        updateInferredType(list, factory.createSqlType(SqlTypeName.TIMESTAMP));
        coerced = true;
      }
    }
    return super.inOperationCoercion(binding) || coerced;
  }

  /// Rejects a comparison of a text with an interval, for example `city = INTERVAL '1' DAY`. Calcite accepts it without
  /// a cast, so the servers would compare the text with the number of milliseconds.
  private static void rejectTextNextToInterval(SqlCallBinding binding) {
    boolean hasText = false;
    boolean hasInterval = false;
    for (RelDataType operandType : binding.collectOperandTypes()) {
      // A subquery has a row type
      RelDataType type = operandType.isStruct() && operandType.getFieldCount() == 1
          ? operandType.getFieldList().get(0).getType() : operandType;
      hasText |= SqlTypeUtil.inCharFamily(type);
      hasInterval |= SqlTypeUtil.isInterval(type);
    }
    if (hasText && hasInterval) {
      throw binding.newError(Static.RESOURCE.incompatibleValueType(binding.getOperator().getName()));
    }
  }

  /// Replaces the intervals of a comparison with numbers or TIMESTAMPs, for example `ts2 - ts1 < INTERVAL '1' HOUR`, by
  /// the TIMESTAMP with the same number of milliseconds.
  private boolean coerceIntervals(SqlCallBinding binding) {
    int numOperands = binding.getOperandCount();
    boolean hasNumberOrTimestamp = false;
    for (int i = 0; i < numOperands; i++) {
      RelDataType type = binding.getOperandType(i);
      if (SqlTypeName.YEAR_INTERVAL_TYPES.contains(type.getSqlTypeName())) {
        // The validator rejects the comparison. Its message shows the types of the query.
        return false;
      }
      hasNumberOrTimestamp |= isNumberOrTimestamp(type);
    }
    if (!hasNumberOrTimestamp) {
      return false;
    }
    boolean coerced = false;
    for (int i = 0; i < numOperands; i++) {
      if (isDayTimeInterval(binding.getOperandType(i))) {
        binding.getCall().setOperand(i, intervalToTimestamp(binding.getScope(), binding.operand(i)));
        coerced = true;
      }
    }
    return coerced;
  }

  /// Returns the TIMESTAMP `1970-01-01 00:00:00 + interval`. This is the only way to write the number of milliseconds
  /// of an interval in SQL: a CAST to BIGINT returns the number of its units, for example 7 for `INTERVAL '7' DAY`.
  private SqlNode intervalToTimestamp(SqlValidatorScope scope, SqlNode interval) {
    SqlNode epoch = SqlLiteral.createTimestamp(SqlTypeName.TIMESTAMP, TimestampString.fromMillisSinceEpoch(0), 3,
        interval.getParserPosition());
    SqlNode timestamp = PinotOperatorTable.PINOT_PLUS.createCall(interval.getParserPosition(), epoch, interval);
    validator.deriveType(scope, timestamp);
    return timestamp;
  }

  private static boolean isNumberOrTimestamp(RelDataType type) {
    return SqlTypeUtil.isNumeric(type) || SqlTypeUtil.isTimestamp(type);
  }

  /// Returns whether the type is an interval with a fixed length: weeks, days, hours, minutes or seconds.
  private static boolean isDayTimeInterval(RelDataType type) {
    return SqlTypeName.DAY_INTERVAL_TYPES.contains(type.getSqlTypeName());
  }

  private static boolean isColumnReference(SqlNode node) {
    return node instanceof SqlIdentifier && !((SqlIdentifier) node).isStar();
  }

  @Override
  public RelDataType implicitCast(RelDataType in, SqlTypeFamily expected) {
    if (in.getSqlTypeName() == SqlTypeName.TIMESTAMP && expected == SqlTypeFamily.NUMERIC) {
      return factory.createSqlType(SqlTypeName.BIGINT);
    }
    if (in.getSqlTypeName() == SqlTypeName.BIGINT && expected == SqlTypeFamily.DATETIME) {
      return factory.createSqlType(SqlTypeName.TIMESTAMP);
    }
    return super.implicitCast(in, expected);
  }
}
