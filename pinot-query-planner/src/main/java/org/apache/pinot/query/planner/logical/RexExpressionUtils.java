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
package org.apache.pinot.query.planner.logical;

import com.google.common.base.Preconditions;
import com.google.common.collect.BoundType;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.avatica.util.DateTimeUtils;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlNameMatchers;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.pinot.calcite.rel.rules.PinotEvaluateLiteralRule;
import org.apache.pinot.calcite.rex.PinotSealedSearchOperator;
import org.apache.pinot.calcite.sql.fun.PinotOperatorTable;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.function.TransformFunctionType;
import org.apache.pinot.common.function.scalar.arithmetic.NegateScalarFunction;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.type.OpenStructSqlType;
import org.apache.pinot.spi.utils.BooleanUtils;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.UuidUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@SuppressWarnings({"rawtypes", "unchecked"})
public class RexExpressionUtils {
  public static final Logger LOGGER = LoggerFactory.getLogger(RexExpressionUtils.class);

  private RexExpressionUtils() {
  }

  public static RexNode toRexNode(RelBuilder builder, RexExpression rexExpression) {
    if (rexExpression instanceof RexExpression.InputRef) {
      return toRexInputRef(builder, (RexExpression.InputRef) rexExpression);
    } else if (rexExpression instanceof RexExpression.Literal) {
      return toRexLiteral(builder, (RexExpression.Literal) rexExpression);
    } else if (rexExpression instanceof RexExpression.FunctionCall) {
      return toRexCall(builder, (RexExpression.FunctionCall) rexExpression);
    } else {
      throw new IllegalArgumentException("Unsupported RexExpression type: " + rexExpression.getClass().getName());
    }
  }

  private static RexNode toRexInputRef(RelBuilder builder, RexExpression.InputRef rexExpression) {
    return builder.field(rexExpression.getIndex());
  }

  private static RexNode toRexCall(RelBuilder builder, RexExpression.FunctionCall rexExpression) {
    List<RexExpression> functionOperands = rexExpression.getFunctionOperands();
    List<RexNode> operands = new ArrayList<>(functionOperands.size());
    for (RexExpression functionOperand : functionOperands) {
      operands.add(toRexNode(builder, functionOperand));
    }
    String functionName = rexExpression.getFunctionName();
    List<SqlOperator> operators = lookupOperators(functionName);

    if (operators.isEmpty()) {
      throw new IllegalArgumentException("No operator found for function: " + functionName);
    }
    if (operators.size() > 1) {
      LOGGER.info("Multiple operators found for function: {}, using the first one", functionName);
    }
    SqlOperator operator = operators.get(0);
    if (operator.kind == SqlKind.IN) {
      // Calcite creates IN as SEARCH
      return builder.in(operands.get(0), operands.subList(1, operands.size()));
    }
    if (operator.kind == SqlKind.CAST) {
      // The second operand only holds the target type name (see handleCast). Calcite would use its type as the result.
      RexNode operand = operands.get(0);
      RelDataTypeFactory typeFactory = builder.getTypeFactory();
      RelDataType type = typeFactory.createTypeWithNullability(rexExpression.getDataType().toType(typeFactory),
          operand.getType().isNullable());
      return builder.getRexBuilder().makeCast(type, operand);
    }

    // The third ITEM operand is the leaf's planned output type. SQL ITEM itself takes two operands.
    if (operator.kind == SqlKind.ITEM && operands.size() == 3) {
      return builder.call(operator, operands.subList(0, 2));
    }
    return builder.call(operator, operands);
  }

  public static RexLiteral toRexLiteral(RelBuilder builder, RexExpression.Literal literal) {
    RexBuilder rexBuilder = builder.getRexBuilder();
    Object value = literal.getValue();
    switch (literal.getDataType()) {
      case INT: {
        assert value != null;
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf((int) value));
      }
      case LONG: {
        assert value != null;
        return rexBuilder.makeExactLiteral(BigDecimal.valueOf((long) value));
      }
      case FLOAT: {
        assert value != null;
        return rexBuilder.makeApproxLiteral((double) value,
            rexBuilder.getTypeFactory().createSqlType(SqlTypeName.REAL));
      }
      case DOUBLE: {
        assert value != null;
        return rexBuilder.makeApproxLiteral((double) value,
            rexBuilder.getTypeFactory().createSqlType(SqlTypeName.DOUBLE));
      }
      case BIG_DECIMAL: {
        assert value != null;
        return rexBuilder.makeExactLiteral((BigDecimal) value);
      }
      case BOOLEAN: {
        assert value != null;
        return rexBuilder.makeLiteral((boolean) value);
      }
      case TIMESTAMP: {
        assert value != null;
        TimestampString tsString = TimestampString.fromMillisSinceEpoch((long) value);
        return rexBuilder.makeTimestampLiteral(tsString, 1);
      }
      case STRING: {
        assert value != null;
        return rexBuilder.makeLiteral((String) value);
      }
      case BYTES: {
        assert value != null;
        ByteArray byteArray = (ByteArray) value;
        byte[] bytes = byteArray.getBytes();
        ByteString byteString = new ByteString(bytes);
        return rexBuilder.makeBinaryLiteral(byteString);
      }
      case UUID:
        assert value != null;
        return rexBuilder.makeUuidLiteral(UuidUtils.toUUID((ByteArray) value));
      default:
        throw new IllegalStateException("Unsupported ColumnDataType: " + literal.getDataType());
    }
  }

  public static RelBuilder.AggCall toAggCall(RelBuilder builder, RexExpression.FunctionCall functionCall) {
    List<RexExpression> functionOperands = functionCall.getFunctionOperands();
    List<RexNode> operands = new ArrayList<>(functionOperands.size());
    for (RexExpression functionOperand : functionOperands) {
      operands.add(toRexNode(builder, functionOperand));
    }
    SqlAggFunction sqlAggFunction = getAggFunction(functionCall);

    return builder.aggregateCall(sqlAggFunction, operands);
  }

  public static SqlAggFunction getAggFunction(RexExpression.FunctionCall functionCall) {
    String functionName = functionCall.getFunctionName();
    List<SqlOperator> operators = lookupOperators(functionName);

    ArrayList<SqlAggFunction> aggFunctions = new ArrayList<>(operators.size());
    for (SqlOperator operator : operators) {
      if (operator instanceof SqlAggFunction) {
        aggFunctions.add((SqlAggFunction) operator);
      }
    }
    if (aggFunctions.isEmpty()) {
      throw new IllegalArgumentException("No agg operator found for function: " + functionName);
    }
    if (aggFunctions.size() > 1) {
      LOGGER.info("Multiple agg operators found for function: {}, using the first one", functionName);
    }
    return aggFunctions.get(0);
  }

  /// Looks up the operators for a function name from [#getFunctionName], which uses the [SqlKind] name for most
  /// standard operators, e.g. `SUM0` for `$SUM0`. Null handling does not change how these names resolve.
  private static List<SqlOperator> lookupOperators(String functionName) {
    PinotOperatorTable operatorTable = PinotOperatorTable.instance(true);
    List<SqlOperator> operators = new ArrayList<>();
    operatorTable.lookupOperatorOverloads(new SqlIdentifier(functionName, SqlParserPos.ZERO), null,
        SqlSyntax.FUNCTION, operators, SqlNameMatchers.liberal());
    if (operators.isEmpty()) {
      for (SqlOperator operator : operatorTable.getOperatorList()) {
        if (operator.kind.name().equals(functionName)) {
          operators.add(operator);
        }
      }
    }
    return operators;
  }

  public static RexExpression fromRexNode(RexNode rexNode) {
    if (rexNode instanceof RexInputRef) {
      return fromRexInputRef((RexInputRef) rexNode);
    } else if (rexNode instanceof RexLiteral) {
      return fromRexLiteral((RexLiteral) rexNode);
    } else if (rexNode instanceof RexCall) {
      return fromRexCall((RexCall) rexNode);
    } else {
      throw new IllegalArgumentException("Unsupported RexNode type with SqlKind: " + rexNode.getKind());
    }
  }

  public static List<RexExpression> fromRexNodes(List<RexNode> rexNodes) {
    List<RexExpression> rexExpressions = new ArrayList<>(rexNodes.size());
    for (RexNode rexNode : rexNodes) {
      rexExpressions.add(fromRexNode(rexNode));
    }
    return rexExpressions;
  }

  public static RexExpression.InputRef fromRexInputRef(RexInputRef rexInputRef) {
    return new RexExpression.InputRef(rexInputRef.getIndex());
  }

  public static RexExpression.Literal fromRexLiteral(RexLiteral rexLiteral) {
    // TODO: Handle SYMBOL in the planning phase.
    if (rexLiteral.getTypeName() == SqlTypeName.SYMBOL) {
      Comparable value = rexLiteral.getValue();
      assert value instanceof Enum;
      return new RexExpression.Literal(ColumnDataType.STRING, value.toString());
    }
    ColumnDataType dataType = RelToPlanNodeConverter.convertToColumnDataType(rexLiteral.getType());
    if (rexLiteral.isNull()) {
      return new RexExpression.Literal(dataType, null);
    } else if (SqlTypeUtil.isInterval(rexLiteral.getType())) {
      return new RexExpression.Literal(dataType, getIntervalValue(rexLiteral));
    } else {
      return fromRexLiteralValue(dataType, rexLiteral.getValue());
    }
  }

  private static RexExpression.Literal fromRexLiteralValue(ColumnDataType dataType, Comparable value) {
    // Convert the value to the internal representation of the data type.
    switch (dataType) {
      case INT:
        value = ((BigDecimal) value).intValue();
        break;
      case LONG:
        value = ((BigDecimal) value).longValue();
        break;
      case FLOAT:
        value = ((Double) value).floatValue();
        break;
      case DOUBLE:
        value = ((Number) value).doubleValue();
        break;
      case BIG_DECIMAL:
        break;
      case BOOLEAN:
        value = Boolean.TRUE.equals(value) ? BooleanUtils.INTERNAL_TRUE : BooleanUtils.INTERNAL_FALSE;
        break;
      case TIMESTAMP:
        if (value instanceof Calendar) {
          value = ((Calendar) value).getTimeInMillis();
        } else if (value instanceof TimestampString) {
          value = ((TimestampString) value).getMillisSinceEpoch();
        } else if (value instanceof Long) {
          // Already in millis
        } else {
          throw new IllegalStateException("Unsupported value type for TIMESTAMP: " + value.getClass().getName());
        }
        break;
      case STRING:
        value = ((NlsString) value).getValue();
        break;
      case BYTES:
        value = new ByteArray(((ByteString) value).getBytes());
        break;
      case UUID:
        value = new ByteArray(UuidUtils.toBytes((UUID) value));
        break;
      default:
        throw new IllegalStateException("Unsupported ColumnDataType: " + dataType);
    }
    return new RexExpression.Literal(dataType, value);
  }

  public static RexExpression fromRexCall(RexCall rexCall) {
    if (rexCall.op instanceof PinotSealedSearchOperator) {
      // Sealed searches are restored to SEARCH at the end of optimization. Convert them the same way in case a
      // conversion runs before that.
      return handleSearch(rexCall.operands.get(0), ((PinotSealedSearchOperator) rexCall.op).getSargLiteral());
    }
    if (isDatetimeIntervalArithmetic(rexCall)) {
      return handleDatetimeIntervalArithmetic(rexCall, ColumnDataType.TIMESTAMP);
    }
    switch (rexCall.op.kind) {
      case ITEM: {
        ColumnDataType resultType = RelToPlanNodeConverter.convertToColumnDataType(rexCall.type);
        RexNode column = rexCall.operands.get(0);
        if (!(column.getType() instanceof OpenStructSqlType)) {
          return new RexExpression.FunctionCall(resultType, SqlKind.ITEM.name(), fromRexNodes(rexCall.operands));
        }
        RexNode key = rexCall.operands.get(1);
        if (RexLiteral.isNullLiteral(key)) {
          return new RexExpression.Literal(resultType, null);
        }
        Preconditions.checkArgument(column instanceof RexInputRef,
            "OPEN_STRUCT key lookup requires a column reference");
        // A segment may have inferred a different type or shape. Carry the planned type into pushed-down expressions.
        return new RexExpression.FunctionCall(resultType, SqlKind.ITEM.name(), List.of(fromRexNode(column),
            fromRexNode(key), new RexExpression.Literal(ColumnDataType.STRING, resultType.name())));
      }
      case CAST:
        return handleCast(rexCall);
      case REINTERPRET:
        return handleReinterpret(rexCall);
      case SEARCH:
        assert rexCall.operands.size() == 2;
        return handleSearch(rexCall.operands.get(0), (RexLiteral) rexCall.operands.get(1));
      case CHECKED_TIMES:
        // Calcite converts `INTERVAL 7 DAY`, without quotes, to `7 * INTERVAL '1' DAY` with this operator
        RexExpression product = new RexExpression.FunctionCall(
            RelToPlanNodeConverter.convertToColumnDataType(rexCall.type), SqlKind.TIMES.name(),
            fromRexNodes(rexCall.operands));
        return SqlTypeUtil.isInterval(rexCall.type) ? cast(product, ColumnDataType.LONG) : product;
      case MINUS_PREFIX:
        // Without this explicit case the default branch calls getFunctionName(), which returns
        // SqlKind.MINUS_PREFIX.name() = "MINUS_PREFIX". That canonicalizes to "minusprefix", which is
        // not registered in FunctionRegistry. Map directly to NegateScalarFunction's registered name.
        // Note: PLUS_PREFIX is intentionally not handled here. Calcite's StandardConvertletTable strips
        // UNARY_PLUS during SqlNode -> RexNode conversion, so it never reaches this switch.
        return new RexExpression.FunctionCall(RelToPlanNodeConverter.convertToColumnDataType(rexCall.type),
            NegateScalarFunction.FUNCTION_NAME, fromRexNodes(rexCall.operands));
      default:
        Preconditions.checkArgument(!readsIntervalFields(rexCall), "Unsupported %s of an interval: %s", rexCall.op.kind,
            rexCall);
        String functionName = getFunctionName(rexCall.op);
        List<RexExpression> operands = fromRexNodes(rexCall.operands);
        if (TransformFunctionType.isJsonExtractScalar(FunctionRegistry.canonicalize(functionName))
            && rexCall.operands.size() == 4
            && rexCall.operands.get(3) instanceof RexLiteral) {
          operands.set(3, fromJsonExtractScalarDefaultLiteral((RexLiteral) rexCall.operands.get(3)));
        }
        RexExpression result = new RexExpression.FunctionCall(
            RelToPlanNodeConverter.convertToColumnDataType(rexCall.type), functionName, operands);
        // The leaf evaluator ignores the result type on arithmetic. Truncate each interval before its next use.
        if (SqlTypeUtil.isInterval(rexCall.type) && (rexCall.getKind() == SqlKind.DIVIDE
            || rexCall.getKind() == SqlKind.TIMES)) {
          return cast(result, ColumnDataType.LONG);
        }
        return result;
    }
  }

  /// Converts a `jsonExtractScalar` default to the representation produced by `RequestUtils#getLiteral(SqlLiteral)`.
  /// The single-stage parser keeps temporal and UUID literals as their canonical source text rather than their
  /// internal epoch/byte representations. Numeric literals retain the parser's historical narrowing and overflow
  /// behavior. Both constant folding and runtime Rex serialization must use this bridge to stay engine-compatible.
  public static RexExpression.Literal fromJsonExtractScalarDefaultLiteral(RexLiteral rexLiteral) {
    if (rexLiteral.isNull()) {
      return fromRexLiteral(rexLiteral);
    }
    switch (rexLiteral.getTypeName()) {
      case DATE:
        return new RexExpression.Literal(ColumnDataType.STRING,
            Preconditions.checkNotNull(rexLiteral.getValueAs(DateString.class)).toString());
      case TIME:
        return new RexExpression.Literal(ColumnDataType.STRING,
            Preconditions.checkNotNull(rexLiteral.getValueAs(TimeString.class)).toString());
      case TIMESTAMP:
        return new RexExpression.Literal(ColumnDataType.STRING,
            Preconditions.checkNotNull(rexLiteral.getValueAs(TimestampString.class)).toString());
      case UUID:
        return new RexExpression.Literal(ColumnDataType.STRING,
            Preconditions.checkNotNull(rexLiteral.getValueAs(UUID.class)).toString());
      case DECIMAL:
        // Exact integers narrow through longValue() (including its historical overflow behavior), while exact
        // non-integers become DOUBLE.
        BigDecimal decimalValue = (BigDecimal) rexLiteral.getValue();
        if (rexLiteral.getType().getScale() == 0) {
          long longValue = decimalValue.longValue();
          return longValue <= Integer.MAX_VALUE && longValue >= Integer.MIN_VALUE
              ? new RexExpression.Literal(ColumnDataType.INT, (int) longValue)
              : new RexExpression.Literal(ColumnDataType.LONG, longValue);
        }
        return new RexExpression.Literal(ColumnDataType.DOUBLE, decimalValue.doubleValue());
      default:
        return fromRexLiteral(rexLiteral);
    }
  }

  private static String getFunctionName(SqlOperator operator) {
    switch (operator.kind) {
      case OTHER: {
        // NOTE: SqlStdOperatorTable.CONCAT has OTHER kind and "||" as name
        String name = operator.getName();
        return name.equals("||") ? "CONCAT" : name;
      }
      case OTHER_FUNCTION: {
        // See https://github.com/apache/pinot/pull/16658
        // If null handling is disabled, functions `is null` and `is not null` are registered as OTHER_FUNCTION with
        // name "IS NULL" and "IS NOT NULL".
        // They have to be registered with these names in order to be recognized in the SQL parser, but at the same
        // time, servers won't recognize function names with spaces. This is why we convert them to "IS_NULL" and
        // "IS_NOT_NULL" here to match the SqlKind name.
        String name = operator.getName();
        switch (name) {
          case "IS NULL":
            return SqlKind.IS_NULL.name();
          case "IS NOT NULL":
            return SqlKind.IS_NOT_NULL.name();
          default:
            return name;
        }
      }
      default:
        return operator.kind.name();
    }
  }

  private static RexExpression handleCast(RexCall rexCall) {
    // CAST is being rewritten into "rexCall.CAST<targetType>(inputValue)",
    //   - e.g. result type has already been converted into the CAST RexCall, so we assert single operand.
    assert rexCall.operands.size() == 1;
    RexNode operand = rexCall.operands.get(0);
    // In SQL, a cast between an interval and a number or a string uses the unit of the interval: 7 DAY is 7. The
    // servers would use the number of milliseconds.
    Preconditions.checkArgument(SqlTypeUtil.isInterval(operand.getType()) == SqlTypeUtil.isInterval(rexCall.type),
        "Unsupported cast of an interval: %s", rexCall);
    ColumnDataType castType = RelToPlanNodeConverter.convertToColumnDataType(rexCall.type);
    if (castType == ColumnDataType.LONG && operand instanceof RexCall
        && isDatetimeIntervalArithmetic((RexCall) operand)) {
      // The validator adds this cast to compare `ts + INTERVAL ...` with a number
      return handleDatetimeIntervalArithmetic((RexCall) operand, castType);
    }
    return cast(fromRexNode(operand), castType);
  }

  private static RexExpression.FunctionCall cast(RexExpression operand, ColumnDataType castType) {
    return new RexExpression.FunctionCall(castType, SqlKind.CAST.name(),
        List.of(operand, new RexExpression.Literal(ColumnDataType.STRING, castType.name())));
  }

  /// Returns whether the call is `datetime + interval` (Calcite's `DATETIME_PLUS`) or `datetime - interval`
  /// (`MINUS_DATE`). Calcite puts the interval second for both.
  public static boolean isDatetimeIntervalArithmetic(RexCall rexCall) {
    SqlKind kind = rexCall.getKind();
    List<RexNode> operands = rexCall.getOperands();
    return (kind == SqlKind.PLUS || kind == SqlKind.MINUS) && SqlTypeUtil.isDatetime(rexCall.getType())
        && operands.size() == 2 && SqlTypeUtil.isInterval(operands.get(1).getType());
  }

  /// Returns whether the call splits an interval into fields, for example `EXTRACT(HOUR FROM INTERVAL '90' MINUTE)`.
  /// The servers cannot do that: they would take the number of milliseconds as a time since epoch.
  public static boolean readsIntervalFields(RexCall rexCall) {
    switch (rexCall.getKind()) {
      case CEIL:
      case FLOOR:
        return SqlTypeUtil.isInterval(rexCall.getOperands().get(0).getType());
      case EXTRACT:
        return SqlTypeUtil.isInterval(rexCall.getOperands().get(1).getType());
      default:
        return false;
    }
  }

  /// Returns whether the type is an interval of years, quarters or months. Calcite stores such an interval as a number
  /// of months, and every other interval as a number of milliseconds.
  public static boolean isYearMonthInterval(RelDataType type) {
    return SqlTypeName.YEAR_INTERVAL_TYPES.contains(type.getSqlTypeName());
  }

  /// Converts `datetime + interval` or `datetime - interval` to a LONG, the number of milliseconds since epoch, or to a
  /// TIMESTAMP.
  private static RexExpression handleDatetimeIntervalArithmetic(RexCall rexCall, ColumnDataType resultType) {
    // In the condition of a join, constants such as `2 * INTERVAL '1' MONTH` are not evaluated yet
    RexNode evaluated = PinotEvaluateLiteralRule.evaluateLiterals(rexCall);
    if (evaluated instanceof RexLiteral) {
      return new RexExpression.Literal(resultType, fromRexLiteral((RexLiteral) evaluated).getValue());
    }
    RexExpression.FunctionCall millis = addInterval((RexCall) evaluated);
    // The servers compute a LONG or a DOUBLE, but some functions, for example `CASE` and a `CAST` to STRING, check the
    // type of their arguments at runtime
    if (resultType == ColumnDataType.LONG && isYearMonthInterval(rexCall.getOperands().get(1).getType())) {
      return millis;
    }
    return cast(millis, resultType);
  }

  /// Converts `datetime + interval` or `datetime - interval` to functions on numbers, because the servers do not have
  /// intervals:
  /// - An interval of weeks to seconds is a number of milliseconds, which `PLUS` or `MINUS` adds. It is a DOUBLE,
  ///   because leaf stages and the single-stage engine always add in DOUBLE, but an intermediate stage adds two LONGs
  ///   in LONG. There, a week before a missing time, which is `Long.MIN_VALUE` when null handling is disabled, would
  ///   wrap around to the far future.
  /// - Years, quarters and months have no fixed length. `TIMESTAMP_ADD` adds their number of months with calendar
  ///   arithmetic, so `ts + INTERVAL '1' MONTH` is the same as `TIMESTAMPADD(MONTH, 1, ts)`.
  private static RexExpression.FunctionCall addInterval(RexCall rexCall) {
    SqlTypeName resultType = rexCall.getType().getSqlTypeName();
    Preconditions.checkArgument(resultType == SqlTypeName.TIMESTAMP || resultType == SqlTypeName.DATE,
        "Unsupported interval arithmetic on %s: %s", resultType, rexCall);
    RexExpression datetime = toMillis(rexCall.getOperands().get(0));
    RexNode interval = rexCall.getOperands().get(1);
    if (!(interval instanceof RexLiteral)) {
      // Like Calcite, add only the whole days of an interval to a DATE. A server cannot cut off the rest.
      Preconditions.checkArgument(resultType != SqlTypeName.DATE,
          "Unsupported arithmetic on DATE with an interval that is not a constant: %s", rexCall);
      return new RexExpression.FunctionCall(ColumnDataType.LONG, rexCall.getKind().name(),
          List.of(datetime, cast(fromRexNode(interval), ColumnDataType.DOUBLE)));
    }
    Long intervalValue = getIntervalValue((RexLiteral) interval);
    if (isYearMonthInterval(interval.getType())) {
      if (intervalValue != null && rexCall.getKind() == SqlKind.MINUS) {
        intervalValue = -intervalValue;
      }
      return new RexExpression.FunctionCall(ColumnDataType.LONG, SqlKind.TIMESTAMP_ADD.name(),
          List.of(new RexExpression.Literal(ColumnDataType.STRING, TimeUnit.MONTH.name()),
              new RexExpression.Literal(ColumnDataType.LONG, intervalValue), datetime));
    }
    if (intervalValue != null && resultType == SqlTypeName.DATE) {
      intervalValue = intervalValue / DateTimeUtils.MILLIS_PER_DAY * DateTimeUtils.MILLIS_PER_DAY;
    }
    return new RexExpression.FunctionCall(ColumnDataType.LONG, rexCall.getKind().name(), List.of(datetime,
        new RexExpression.Literal(ColumnDataType.DOUBLE, intervalValue != null ? intervalValue.doubleValue() : null)));
  }

  /// Converts a datetime expression, but leaves out a cast from or to the number of milliseconds since epoch.
  private static RexExpression toMillis(RexNode datetime) {
    if (datetime instanceof RexCall && isDatetimeIntervalArithmetic((RexCall) datetime)) {
      return addInterval((RexCall) datetime);
    }
    if (datetime.getType().getSqlTypeName() == SqlTypeName.DATE && !(datetime instanceof RexLiteral)) {
      // The servers keep the time of day in a CAST to DATE. For a missing time in a LONG column, which is
      // `Long.MIN_VALUE` when null handling is disabled, DATE_TRUNC wraps around.
      return new RexExpression.FunctionCall(ColumnDataType.LONG, TransformFunctionType.DATE_TRUNC.getName(),
          List.of(new RexExpression.Literal(ColumnDataType.STRING, TimeUnit.DAY.name()), fromRexNode(datetime)));
    }
    if (datetime.getKind() == SqlKind.CAST) {
      RexNode operand = ((RexCall) datetime).getOperands().get(0);
      if (operand.getType().getSqlTypeName() == SqlTypeName.BIGINT) {
        // The validator adds this cast to a BIGINT next to an interval
        return fromRexNode(operand);
      }
    }
    return fromRexNode(datetime);
  }

  /// Returns the number of months of a year-month interval or the number of milliseconds of any other interval.
  @Nullable
  private static Long getIntervalValue(RexLiteral interval) {
    if (interval.isNull()) {
      return null;
    }
    try {
      return ((BigDecimal) interval.getValue()).longValueExact();
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException("Interval out of range: " + interval, e);
    }
  }

  /// Reinterpret is a pass-through function that does not change the type of the input.
  private static RexExpression handleReinterpret(RexCall rexCall) {
    assert rexCall.operands.size() == 1;
    return fromRexNode(rexCall.operands.get(0));
  }

  private static RexExpression handleSearch(RexNode leftOperand, RexLiteral searchArgument) {
    ColumnDataType dataType = RelToPlanNodeConverter.convertToColumnDataType(searchArgument.getType());
    Sarg sarg = searchArgument.getValueAs(Sarg.class);
    assert sarg != null;
    if (sarg.isPoints()) {
      if (leftOperand instanceof RexLiteral) {
        return evaluateLiteralIn((RexLiteral) leftOperand, sarg.rangeSet.asRanges(), sarg.nullAs);
      }
      RexExpression inExpr = new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.IN.name(),
          toSearchFunctionOperands(leftOperand, sarg.rangeSet.asRanges(), dataType));
      return addNullCheckIfRequired(leftOperand, sarg.nullAs, inExpr);
    } else if (sarg.isComplementedPoints()) {
      if (leftOperand instanceof RexLiteral) {
        return evaluateLiteralNotIn((RexLiteral) leftOperand, sarg.rangeSet.complement().asRanges(), sarg.nullAs);
      }
      RexExpression notInExpr = new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.NOT_IN.name(),
          toSearchFunctionOperands(leftOperand, sarg.rangeSet.complement().asRanges(), dataType));
      return addNullCheckIfRequired(leftOperand, sarg.nullAs, notInExpr);
    } else {
      if (leftOperand instanceof RexLiteral) {
        return evaluateLiteralOrRanges((RexLiteral) leftOperand, sarg.rangeSet.asRanges(), sarg.nullAs);
      }
      RexExpression rangesExpr = convertRanges(dataType, leftOperand, sarg.rangeSet);
      return addNullCheckIfRequired(leftOperand, sarg.nullAs, rangesExpr);
    }
  }

  /// The smallest number of single values in a range set with other ranges that ships as one `IN` or `NOT_IN`.
  /// Below it, one range per value costs the servers little.
  static final int MIN_POINTS_FOR_IN = 20;

  /// Converts a range set that is neither only points nor only the complement of points.
  ///
  /// Each range becomes comparisons, except when the range set holds many single points. A large OR of
  /// `x >= v AND x <= v` terms costs the servers one scan per value, so:
  /// - When the ranges hold at least [#MIN_POINTS_FOR_IN] points, for example `x IN (<list>) OR x > 10`, the points
  ///   become one `IN` and only the other ranges become comparisons: `OR(IN(x, <list>), x > 10)`.
  /// - When the complement holds at least [#MIN_POINTS_FOR_IN] points, for example `x NOT IN (<list>) AND x > 0`, the
  ///   result is `AND(NOT_IN(x, <list>), x > 0)`.
  /// - When both forms apply, the one with fewer values is used.
  ///
  /// `BIG_DECIMAL` ranges always become comparisons: an intermediate stage matches `IN` values with `equals`, which
  /// depends on the scale of the value.
  private static RexExpression convertRanges(ColumnDataType dataType, RexNode leftOperand, RangeSet rangeSet) {
    Set<Range> ranges = rangeSet.asRanges();
    if (dataType == ColumnDataType.BIG_DECIMAL) {
      return convertRangesToOr(dataType, leftOperand, ranges);
    }
    List<Range> points = new ArrayList<>();
    List<Range> others = new ArrayList<>();
    splitPoints(ranges, points, others);
    List<Range> complementPoints = new ArrayList<>();
    List<Range> complementOthers = new ArrayList<>();
    splitPoints(rangeSet.complement().asRanges(), complementPoints, complementOthers);
    boolean inForm = points.size() >= MIN_POINTS_FOR_IN;
    boolean notInForm = complementPoints.size() >= MIN_POINTS_FOR_IN;
    if (inForm && notInForm) {
      // Use the form with fewer values. A range costs up to 2 values.
      inForm = points.size() + 2 * others.size() <= complementPoints.size() + 2 * complementOthers.size();
      notInForm = !inForm;
    }
    if (inForm) {
      List<RexExpression> terms = new ArrayList<>(1 + others.size());
      terms.add(new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.IN.name(),
          toSearchFunctionOperands(leftOperand, points, dataType)));
      for (Range range : others) {
        terms.add(convertRangesToOr(dataType, leftOperand, Set.of(range)));
      }
      return combine(SqlKind.OR, terms);
    }
    if (notInForm) {
      List<RexExpression> terms = new ArrayList<>(1 + complementOthers.size());
      terms.add(new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.NOT_IN.name(),
          toSearchFunctionOperands(leftOperand, complementPoints, dataType)));
      for (Range range : complementOthers) {
        // x is not in the range: x is in one of the (at most two) ranges of the range's complement.
        terms.add(convertRangesToOr(dataType, leftOperand, ImmutableRangeSet.of(range).complement().asRanges()));
      }
      return combine(SqlKind.AND, terms);
    }
    return convertRangesToOr(dataType, leftOperand, ranges);
  }

  private static RexExpression combine(SqlKind kind, List<RexExpression> terms) {
    if (terms.size() == 1) {
      return terms.get(0);
    }
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, kind.name(), terms);
  }

  private static void splitPoints(Set<Range> ranges, List<Range> points, List<Range> others) {
    for (Range range : ranges) {
      if (isPoint(range)) {
        points.add(range);
      } else {
        others.add(range);
      }
    }
  }

  private static boolean isPoint(Range range) {
    return range.hasLowerBound() && range.hasUpperBound() && range.lowerBoundType() == BoundType.CLOSED
        && range.upperBoundType() == BoundType.CLOSED && range.lowerEndpoint().compareTo(range.upperEndpoint()) == 0;
  }

  private static RexExpression evaluateLiteralIn(RexLiteral leftOperand, Set<Range> ranges, RexUnknownAs nullAs) {
    // No need to do normal evaluation if the literal is a null literal and nulls need to be included/excluded, so we
    // can return early. Otherwise, continue with normal evaluation
    if (leftOperand.isNull() && nullAs != RexUnknownAs.UNKNOWN) {
      return fromRexUnknownAs(nullAs);
    }
    Comparable leftVal = leftOperand.getValue();
    for (Range range : ranges) {
      if (range.lowerEndpoint().equals(leftVal)) {
        return RexExpression.Literal.TRUE;
      }
    }
    return RexExpression.Literal.FALSE;
  }

  private static RexExpression evaluateLiteralNotIn(RexLiteral leftOperand, Set<Range> ranges, RexUnknownAs nullAs) {
    // No need to do normal evaluation if the literal is a null literal and nulls need to be included/excluded, so we
    // can return early. Otherwise, continue with normal evaluation
    if (leftOperand.isNull() && nullAs != RexUnknownAs.UNKNOWN) {
      return fromRexUnknownAs(nullAs);
    }
    Comparable leftVal = leftOperand.getValue();
    for (Range range : ranges) {
      if (range.lowerEndpoint().equals(leftVal)) {
        return RexExpression.Literal.FALSE;
      }
    }
    return RexExpression.Literal.TRUE;
  }

  private static RexExpression evaluateLiteralOrRanges(RexLiteral leftOperand, Set<Range> ranges, RexUnknownAs nullAs) {
    // No need to do normal evaluation if the literal is a null literal and nulls need to be included/excluded, so we
    // can return early. If the literal is a null literal but nulls should be treated as unknown, we cannot continue
    // with normal evaluation because it fails for null values and we cannot evaluate an unknown value anyway, so we
    // return false instead
    if (leftOperand.isNull()) {
      if (nullAs != RexUnknownAs.UNKNOWN) {
        return fromRexUnknownAs(nullAs);
      }
      return RexExpression.Literal.FALSE;
    }
    Comparable leftVal = leftOperand.getValue();
    for (Range range : ranges) {
      if (range.contains(leftVal)) {
        return RexExpression.Literal.TRUE;
      }
    }
    return RexExpression.Literal.FALSE;
  }

  private static RexExpression fromRexUnknownAs(RexUnknownAs nullAs) {
    switch (nullAs) {
      case TRUE:
        return RexExpression.Literal.TRUE;

      case FALSE:
        return RexExpression.Literal.FALSE;

      default:
        throw new IllegalArgumentException("Unsupported RexUnknownAs: " + nullAs);
    }
  }

  private static RexExpression addNullCheckIfRequired(RexNode leftOperand, RexUnknownAs nullAs, RexExpression expr) {
    switch (nullAs) {
      case TRUE:
        RexExpression isNullExpr = new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.IS_NULL.name(),
            List.of(fromRexNode(leftOperand)));
        return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.OR.name(), List.of(expr, isNullExpr));

      case FALSE:
        RexExpression isNotNullExpr = new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.IS_NOT_NULL.name(),
            List.of(fromRexNode(leftOperand)));
        return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.AND.name(), List.of(expr, isNotNullExpr));

      default:
        return expr;
    }
  }

  private static RexExpression convertRangesToOr(ColumnDataType dataType, RexNode leftOperand, Set<Range> ranges) {
    int numRanges = ranges.size();
    if (numRanges == 0) {
      return RexExpression.Literal.FALSE;
    }
    RexExpression convertedLeftOperand = fromRexNode(leftOperand);
    List<RexExpression> operands = new ArrayList<>(numRanges);
    for (Range range : ranges) {
      RexExpression operand = convertRange(convertedLeftOperand, dataType, range);
      if (operand == RexExpression.Literal.TRUE) {
        return operand;
      }
      if (operand != RexExpression.Literal.FALSE) {
        operands.add(operand);
      }
    }
    int numOperands = operands.size();
    if (numOperands == 0) {
      return RexExpression.Literal.FALSE;
    } else if (numOperands == 1) {
      return operands.get(0);
    } else {
      return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.OR.name(), operands);
    }
  }

  private static RexExpression convertRange(RexExpression leftOperand, ColumnDataType dataType, Range range) {
    if (range.isEmpty()) {
      return RexExpression.Literal.FALSE;
    }
    if (!range.hasLowerBound()) {
      return !range.hasUpperBound() ? RexExpression.Literal.TRUE : convertUpperBound(leftOperand, dataType, range);
    }
    if (!range.hasUpperBound()) {
      return convertLowerBound(leftOperand, dataType, range);
    }
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, SqlKind.AND.name(),
        List.of(convertLowerBound(leftOperand, dataType, range), convertUpperBound(leftOperand, dataType, range)));
  }

  private static RexExpression convertLowerBound(RexExpression leftOperand, ColumnDataType dataType,
      Range range) {
    assert range.hasLowerBound();
    SqlKind sqlKind = range.lowerBoundType() == BoundType.OPEN ? SqlKind.GREATER_THAN : SqlKind.GREATER_THAN_OR_EQUAL;
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, sqlKind.name(),
        List.of(leftOperand, fromRexLiteralValue(dataType, range.lowerEndpoint())));
  }

  private static RexExpression convertUpperBound(RexExpression leftOperand, ColumnDataType dataType,
      Range range) {
    assert range.hasUpperBound();
    SqlKind sqlKind = range.upperBoundType() == BoundType.OPEN ? SqlKind.LESS_THAN : SqlKind.LESS_THAN_OR_EQUAL;
    return new RexExpression.FunctionCall(ColumnDataType.BOOLEAN, sqlKind.name(),
        List.of(leftOperand, fromRexLiteralValue(dataType, range.upperEndpoint())));
  }

  /// Transforms a collection of **point based** ranges into a list of expressions.
  private static List<RexExpression> toSearchFunctionOperands(RexNode leftOperand, Collection<Range> ranges,
      ColumnDataType dataType) {
    List<RexExpression> operands = new ArrayList<>(1 + ranges.size());
    operands.add(fromRexNode(leftOperand));
    for (Range range : ranges) {
      operands.add(fromRexLiteralValue(dataType, range.lowerEndpoint()));
    }
    return operands;
  }

  public static RexExpression.FunctionCall fromAggregateCall(AggregateCall aggregateCall) {
    return new RexExpression.FunctionCall(RelToPlanNodeConverter.convertToColumnDataType(aggregateCall.type),
        getFunctionName(aggregateCall.getAggregation()), fromRexNodes(aggregateCall.rexList),
        aggregateCall.isDistinct(), false);
  }

  public static RexExpression.FunctionCall fromWindowAggregateCall(Window.RexWinAggCall winAggCall) {
    return new RexExpression.FunctionCall(RelToPlanNodeConverter.convertToColumnDataType(winAggCall.type),
        getFunctionName(winAggCall.op), fromRexNodes(winAggCall.operands), winAggCall.distinct, winAggCall.ignoreNulls);
  }

  public static Integer getValueAsInt(@Nullable RexNode in) {
    if (in == null) {
      return -1;
    }
    Preconditions.checkArgument(in instanceof RexLiteral, "expected literal, got " + in);
    Preconditions.checkArgument(!SqlTypeUtil.isInterval(in.getType()), "Expected a number, got an interval: %s", in);
    RexLiteral literal = (RexLiteral) in;
    return literal.getValueAs(Integer.class);
  }
}
