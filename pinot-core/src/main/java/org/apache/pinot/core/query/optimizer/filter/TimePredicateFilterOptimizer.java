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
package org.apache.pinot.core.query.optimizer.filter;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.function.DateTimeUtils;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.operator.transform.function.DateTimeConversionTransformFunction;
import org.apache.pinot.core.operator.transform.function.DateTruncTransformFunction;
import org.apache.pinot.core.operator.transform.function.TimeConversionTransformFunction;
import org.apache.pinot.spi.data.DateTimeFieldSpec.TimeFormat;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.DateTimeGranularitySpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.sql.FilterKind;
import org.joda.time.DateTimeField;
import org.joda.time.chrono.ISOChronology;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `TimePredicateFilterOptimizer` optimizes the time related predicates:
///
/// - Optimizes TIME_CONVERT/DATE_TIME_CONVERT function with range/equality predicate to directly apply the predicate
///   to the inner expression.
///
///   E.g. "dateTimeConvert(col, '1:SECONDS:EPOCH', '1:MINUTES:EPOCH', '30:MINUTES') > 27013846" will be optimized
///   to "col >= 1620831600".
///
///   NOTE: Other predicates such as NOT_EQUALS, IN, NOT_IN are not supported for now because these predicates are
///   not common on time column, and they cannot be optimized to a single range predicate.
/// - Optimizes DATE_TRUNC function with range/equality predicate to directly apply the predicate to the inner
///   expression. Each bound of the new range is the start of a period (day, week, month etc.).
///
///   E.g. "dateTrunc('DAY', col, 'MILLISECONDS') > 1620777600000" will be optimized to "col >= 1620864000000", the
///   start of the next day.
///
///   E.g. "dateTrunc('MONTH', col, 'MILLISECONDS') = 1698796800000" will be optimized to "col >= 1698796800000 AND
///   col < 1701388800000", the start of that month and the start of the next month.
///
///   NOTE: Other predicates such as NOT_EQUALS, IN, NOT_IN are not supported for now because these predicates are
///   not common on time column, and they cannot be optimized to a single range predicate.
///
///   NOTE: Timezones are not yet supported for the datetrunc optimizer
///
/// NOTE: This optimizer is followed by the [MergeRangeFilterOptimizer], which can merge the generated ranges.
public class TimePredicateFilterOptimizer implements FilterOptimizer {
  private static final Logger LOGGER = LoggerFactory.getLogger(TimePredicateFilterOptimizer.class);

  @Override
  public Expression optimize(Expression filterExpression, @Nullable Schema schema) {
    if (filterExpression.getType() != ExpressionType.FUNCTION) {
      return filterExpression;
    }
    Function filterFunction = filterExpression.getFunctionCall();
    FilterKind filterKind = FilterKind.valueOf(filterFunction.getOperator());
    List<Expression> operands = filterFunction.getOperands();
    if (filterKind == FilterKind.AND || filterKind == FilterKind.OR || filterKind == FilterKind.NOT) {
      // NOTE: We don't need to replace the children because all the changes are applied in-place
      for (Expression operand : operands) {
        optimize(operand, schema);
      }
    } else if (filterKind.isRange() || filterKind == FilterKind.EQUALS) {
      Expression expression = operands.get(0);
      if (expression.getType() == ExpressionType.FUNCTION) {
        Function expressionFunction = expression.getFunctionCall();
        String functionName = StringUtils.remove(expressionFunction.getOperator(), '_');
        if (functionName.equalsIgnoreCase(TimeConversionTransformFunction.FUNCTION_NAME)) {
          optimizeTimeConvert(filterFunction, filterKind);
        } else if (functionName.equalsIgnoreCase(DateTimeConversionTransformFunction.FUNCTION_NAME)) {
          optimizeDateTimeConvert(filterFunction, filterKind);
        } else if (functionName.equalsIgnoreCase(DateTruncTransformFunction.FUNCTION_NAME)) {
          optimizeDateTrunc(filterFunction, filterKind, schema);
        }
      }
    }
    return filterExpression;
  }

  /// Helper method to optimize TIME_CONVERT function with range/equality predicate to directly apply the predicate to
  /// the inner expression. Changes are applied in-place of the filter function.
  private static void optimizeTimeConvert(Function filterFunction, FilterKind filterKind) {
    List<Expression> filterOperands = filterFunction.getOperands();
    List<Expression> timeConvertOperands = filterOperands.get(0).getFunctionCall().getOperands();
    Preconditions.checkArgument(timeConvertOperands.size() == 3,
        "Exactly 3 arguments are required for TIME_CONVERT transform function");
    Preconditions.checkArgument(
        isStringLiteral(timeConvertOperands.get(1)) && isStringLiteral(timeConvertOperands.get(2)),
        "The 2nd and 3rd argument for TIME_CONVERT transform function must be string literal");

    try {
      TimeUnit inputTimeUnit = TimeUnit.valueOf(timeConvertOperands.get(1).getLiteral().getStringValue().toUpperCase());
      TimeUnit outputTimeUnit =
          TimeUnit.valueOf(timeConvertOperands.get(2).getLiteral().getStringValue().toUpperCase());

      // For the same input and output time unit, directly remove the TIME_CONVERT function
      if (inputTimeUnit == outputTimeUnit) {
        filterOperands.set(0, timeConvertOperands.get(0));
        return;
      }

      // Step 1: Convert output range to millis range
      Long lowerMillis = null;
      Long upperMillis = null;
      switch (filterKind) {
        case GREATER_THAN: {
          // millisToFormat(millis) > n
          // -> millisToFormat(millis) >= n + 1
          // -> millis >= formatToMillis(n + 1)
          //
          // E.g.
          // millisToSeconds(millis) > 0
          // -> millisToSeconds(millis) >= 1
          // -> millis >= 1000
          //
          // Note that 'millisToSeconds(millis) > 0' is not equivalent to 'millis > 0'
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = outputTimeUnit.toMillis(lowerValue + 1);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          break;
        }
        case GREATER_THAN_OR_EQUAL: {
          // millisToFormat(millis) >= n
          // -> millis >= formatToMillis(n)
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = outputTimeUnit.toMillis(lowerValue);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          break;
        }
        case LESS_THAN: {
          // millisToFormat(millis) < n
          // -> millis < formatToMillis(n)
          long upperValue = getLongValue(filterOperands.get(1));
          upperMillis = outputTimeUnit.toMillis(upperValue);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case LESS_THAN_OR_EQUAL: {
          // millisToFormat(millis) <= n
          // -> millisToFormat(millis) < n + 1
          // -> millis < formatToMillis(n + 1)
          //
          // E.g.
          // millisToSeconds(millis) <= 0
          // -> millisToSeconds(millis) < 1
          // -> millis < 1000
          //
          // Note that 'millisToSeconds(millis) <= 0' is not equivalent to 'millis <= 0'
          long upperValue = getLongValue(filterOperands.get(1));
          upperMillis = outputTimeUnit.toMillis(upperValue + 1);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case BETWEEN: {
          // Combine GREATER_THAN_OR_EQUAL and LESS_THAN_OR_EQUAL
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = outputTimeUnit.toMillis(lowerValue);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          long upperValue = getLongValue(filterOperands.get(2));
          upperMillis = outputTimeUnit.toMillis(upperValue + 1);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case EQUALS: {
          // Combine GREATER_THAN_OR_EQUAL and LESS_THAN_OR_EQUAL
          long value = getLongValue(filterOperands.get(1));
          lowerMillis = outputTimeUnit.toMillis(value);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          upperMillis = outputTimeUnit.toMillis(value + 1);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        default:
          throw new IllegalStateException();
      }

      // Step 2: Convert millis range to input range
      Long lowerValue = null;
      boolean lowerInclusive = false;
      if (lowerMillis != null) {
        // formatToMillis(col) >= millis
        // - if (formatToMillis(millisToFormat(millis)) == millis)
        //   -> col >= millisToFormat(millis)
        // - else (formatToMillis(millisToFormat(millis)) < millis)
        //   -> col > millisToFormat(millis)
        //
        // E.g.
        // secondsToMillis(seconds) >= 123
        // -> seconds > 0
        // secondsToMillis(seconds) >= 0
        // -> seconds >= 0
        lowerValue = inputTimeUnit.convert(lowerMillis, TimeUnit.MILLISECONDS);
        lowerInclusive = inputTimeUnit.toMillis(lowerValue) == lowerMillis;
      }
      Long upperValue = null;
      boolean upperInclusive = false;
      if (upperMillis != null) {
        // formatToMillis(col) < millis
        // - if (formatToMillis(millisToFormat(millis)) == millis)
        //   -> col < millisToFormat(millis)
        // - else (formatToMillis(millisToFormat(millis)) < millis)
        //   -> col <= millisToFormat(millis)
        //
        // E.g.
        // secondsToMillis(seconds) < 123
        // -> seconds <= 0
        // secondsToMillis(seconds) < 0
        // -> seconds < 0
        upperValue = inputTimeUnit.convert(upperMillis, TimeUnit.MILLISECONDS);
        upperInclusive = inputTimeUnit.toMillis(upperValue) != upperMillis;
      }

      // Step 3: Rewrite the filter function
      String rangeString = new Range(lowerValue, lowerInclusive, upperValue, upperInclusive).getRangeString();
      rewriteToRange(filterFunction, timeConvertOperands.get(0), rangeString);
    } catch (Exception e) {
      LOGGER.warn("Caught exception while optimizing TIME_CONVERT predicate: {}, skipping the optimization",
          filterFunction, e);
    }
  }

  /// Helper method to optimize DATE_TIME_CONVERT function with range/equality predicate to directly apply the predicate
  /// to the inner expression. Changes are applied in-place of the filter function.
  private static void optimizeDateTimeConvert(Function filterFunction, FilterKind filterKind) {
    List<Expression> filterOperands = filterFunction.getOperands();
    List<Expression> dateTimeConvertOperands = filterOperands.get(0).getFunctionCall().getOperands();

    // dateTimeConvert with bucketing time zone is not optimized yet
    if (dateTimeConvertOperands.size() == 5) {
      return;
    }

    Preconditions.checkArgument(dateTimeConvertOperands.size() == 4,
        "Exactly 4 arguments are required for DATE_TIME_CONVERT transform function");
    Preconditions.checkArgument(
        isStringLiteral(dateTimeConvertOperands.get(1)) && isStringLiteral(dateTimeConvertOperands.get(2))
            && isStringLiteral(dateTimeConvertOperands.get(3)),
        "The 2nd to 4th arguments for DATE_TIME_CONVERT transform function must be string literal");

    try {
      DateTimeFormatSpec inputFormat =
          new DateTimeFormatSpec(dateTimeConvertOperands.get(1).getLiteral().getStringValue());
      DateTimeFormatSpec outputFormat =
          new DateTimeFormatSpec(dateTimeConvertOperands.get(2).getLiteral().getStringValue());
      // SDF output format is not supported because:
      // 1. No easy way to get the next time value (instead of simply +1 for EPOCH format)
      // 2. Hard to calculate the bucket boundary (need to consider time zone)
      // TODO: Support SDF output format
      if (outputFormat.getTimeFormat() == TimeFormat.SIMPLE_DATE_FORMAT) {
        return;
      }
      long granularityMillis = new DateTimeGranularitySpec(
          dateTimeConvertOperands.get(3).getLiteral().getStringValue()).granularityToMillis();

      // Step 1: Convert output range to millis range
      Long lowerMillis = null;
      Long upperMillis = null;
      switch (filterKind) {
        case GREATER_THAN: {
          // millisToFormat(floor(millis, granularity)) > n
          // -> millisToFormat(floor(millis, granularity)) >= n + 1
          // -> floor(millis, granularity) >= formatToMillis(n + 1)
          // -> millis >= ceil(formatToMillis(n + 1), granularity)
          //
          // E.g.
          // millisToSeconds(floor(millis, 1 minute)) > 0
          // -> millisToSeconds(floor(millis, 1 minute)) >= 1
          // -> floor(millis, 1 minute) >= 1000
          // -> millis >= 60000
          //
          // Note that 'millisToSeconds(floor(millis, 1 minute)) > 0' is not equivalent to 'millis > 0'
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = ceil(outputFormat.fromFormatToMillis(lowerValue + 1), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          break;
        }
        case GREATER_THAN_OR_EQUAL: {
          // millisToFormat(floor(millis, granularity)) >= n
          // -> floor(millis, granularity) >= formatToMillis(n)
          // -> millis >= ceil(formatToMillis(n), granularity)
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = ceil(outputFormat.fromFormatToMillis(lowerValue), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          break;
        }
        case LESS_THAN: {
          // millisToFormat(floor(millis, granularity)) < n
          // -> floor(millis, granularity) < formatToMillis(n)
          // -> millis < ceil(formatToMillis(n), granularity)
          long upperValue = getLongValue(filterOperands.get(1));
          upperMillis = ceil(outputFormat.fromFormatToMillis(upperValue), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case LESS_THAN_OR_EQUAL: {
          // millisToFormat(floor(millis, granularity)) <= n
          // -> millisToFormat(floor(millis, granularity)) < n + 1
          // -> floor(millis, granularity) < formatToMillis(n + 1)
          // -> millis < ceil(formatToMillis(n + 1), granularity)
          //
          // E.g.
          // millisToSeconds(floor(millis, 1 minute)) <= 0
          // -> millisToSeconds(floor(millis, 1 minute)) < 1
          // -> floor(millis, 1 minute) < 1000
          // -> millis < 60000
          //
          // Note that 'millisToSeconds(floor(millis, 1 minute)) <= 0' is not equivalent to 'millis <= 0'
          long upperValue = getLongValue(filterOperands.get(1));
          upperMillis = ceil(outputFormat.fromFormatToMillis(upperValue + 1), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case BETWEEN: {
          // Combine GREATER_THAN_OR_EQUAL and LESS_THAN_OR_EQUAL
          long lowerValue = getLongValue(filterOperands.get(1));
          lowerMillis = ceil(outputFormat.fromFormatToMillis(lowerValue), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          long upperValue = getLongValue(filterOperands.get(2));
          upperMillis = ceil(outputFormat.fromFormatToMillis(upperValue + 1), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        case EQUALS: {
          // Combine GREATER_THAN_OR_EQUAL and LESS_THAN_OR_EQUAL
          long value = getLongValue(filterOperands.get(1));
          lowerMillis = ceil(outputFormat.fromFormatToMillis(value), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(lowerMillis), "Invalid lower bound in millis: %s",
              lowerMillis);
          upperMillis = ceil(outputFormat.fromFormatToMillis(value + 1), granularityMillis);
          Preconditions.checkState(TimeUtils.timeValueInValidRange(upperMillis), "Invalid upper bound in millis: %s",
              upperMillis);
          break;
        }
        default:
          throw new IllegalStateException();
      }

      // Step 2: Convert millis range to input range
      String lowerValue = null;
      boolean lowerInclusive = false;
      if (lowerMillis != null) {
        // formatToMillis(col) >= millis
        // - if (formatToMillis(millisToFormat(millis)) == millis)
        //   -> col >= millisToFormat(millis)
        // - else (formatToMillis(millisToFormat(millis)) < millis)
        //   -> col > millisToFormat(millis)
        //
        // E.g.
        // secondsToMillis(seconds) >= 123
        // -> seconds > 0
        // secondsToMillis(seconds) >= 0
        // -> seconds >= 0
        lowerValue = inputFormat.fromMillisToFormat(lowerMillis);
        lowerInclusive = inputFormat.fromFormatToMillis(lowerValue) == lowerMillis;
      }
      String upperValue = null;
      boolean upperInclusive = false;
      if (upperMillis != null) {
        // formatToMillis(col) < millis
        // - if (formatToMillis(millisToFormat(millis)) == millis)
        //   -> col < millisToFormat(millis)
        // - else (formatToMillis(millisToFormat(millis)) < millis)
        //   -> col <= millisToFormat(millis)
        //
        // E.g.
        // secondsToMillis(seconds) < 123
        // -> seconds <= 0
        // secondsToMillis(seconds) < 0
        // -> seconds < 0
        upperValue = inputFormat.fromMillisToFormat(upperMillis);
        upperInclusive = inputFormat.fromFormatToMillis(upperValue) != upperMillis;
      }

      // Step 3: Rewrite the filter function
      String rangeString = new Range(lowerValue, lowerInclusive, upperValue, upperInclusive).getRangeString();
      rewriteToRange(filterFunction, dateTimeConvertOperands.get(0), rangeString);
    } catch (Exception e) {
      LOGGER.warn("Caught exception while optimizing DATE_TIME_CONVERT predicate: {}, skipping the optimization",
          filterFunction, e);
    }
  }

  /// Helper method to optimize DATE_TRUNC function with range/equality predicate to directly apply the predicate to the
  /// inner expression. Changes are applied in-place of the filter function.
  private static void optimizeDateTrunc(Function filterFunction, FilterKind filterKind, @Nullable Schema schema) {
    List<Expression> filterOperands = filterFunction.getOperands();
    List<Expression> dateTruncOperands = filterOperands.get(0).getFunctionCall().getOperands();
    int numDateTruncOperands = dateTruncOperands.size();

    try {
      // dateTrunc with non-UTC time zone is not optimized yet
      if (numDateTruncOperands >= 4 && !dateTruncOperands.get(3).getLiteral().getStringValue().equals("UTC")) {
        return;
      }

      DateTimeField field = DateTimeUtils.getTimestampField(ISOChronology.getInstanceUTC(),
          dateTruncOperands.get(0).getLiteral().getStringValue());
      // Same defaults as DateTruncTransformFunction when unspecified: the input unit is milliseconds, and the output
      // unit is the input unit
      TimeUnit inputTimeUnit =
          numDateTruncOperands >= 3 ? getTimeUnit(dateTruncOperands.get(2)) : TimeUnit.MILLISECONDS;
      TimeUnit outputTimeUnit = numDateTruncOperands >= 5 ? getTimeUnit(dateTruncOperands.get(4)) : inputTimeUnit;

      // DATE_TRUNC reads longs, but a range compares in the input type. Floating point can collapse adjacent
      // bounds and string ordering is lexicographic. Leave unresolved expressions (e.g. COALESCE) alone as well.
      Expression expression = dateTruncOperands.get(1);
      DataType type = schema != null ? NumericalFilterOptimizer.getDataType(expression, schema) : null;
      if (type != DataType.INT && type != DataType.LONG && type != DataType.TIMESTAMP) {
        return;
      }
      // Step 1: Convert the predicate to a range of output values: lowerOutput <= dateTrunc(col) < upperOutput
      Long lowerOutput = null;
      Long upperOutput = null;
      switch (filterKind) {
        case GREATER_THAN:
          lowerOutput = exclusiveUpper(getLongValue(filterOperands.get(1)));
          break;
        case GREATER_THAN_OR_EQUAL:
          lowerOutput = getLongValue(filterOperands.get(1));
          break;
        case LESS_THAN:
          upperOutput = getLongValue(filterOperands.get(1));
          break;
        case LESS_THAN_OR_EQUAL:
          upperOutput = exclusiveUpper(getLongValue(filterOperands.get(1)));
          break;
        case BETWEEN:
          lowerOutput = getLongValue(filterOperands.get(1));
          upperOutput = exclusiveUpper(getLongValue(filterOperands.get(2)));
          break;
        case EQUALS:
          lowerOutput = getLongValue(filterOperands.get(1));
          upperOutput = exclusiveUpper(lowerOutput);
          break;
        default:
          throw new IllegalStateException();
      }

      // Avoid overflowing the server's exclusive endpoints. An empty range retains the input null bitmap.
      if ((filterKind == FilterKind.GREATER_THAN && lowerOutput == null)
          || (upperOutput != null && upperOutput == Long.MIN_VALUE)) {
        rewriteToRange(filterFunction, expression, new Range(0L, true, 0L, false).getRangeString());
        return;
      }
      // A saturated output includes all earlier inputs. Converting MIN_VALUE back loses that open end.
      if (lowerOutput != null && lowerOutput == Long.MIN_VALUE) {
        return;
      }

      // Step 2: Convert output range to input range
      // dateTrunc(col) returns the start of the period that contains col, so with ceil(n) being the first start of a
      // period at or after n:
      // dateTrunc(col) >= n
      // -> col >= ceil(n)
      // dateTrunc(col) < n
      // -> col < ceil(n)
      //
      // E.g.
      // dateTrunc('DAY', col) >= 1620777600000
      // -> col >= 1620777600000
      // dateTrunc('DAY', col) >= 1620777600001
      // -> col >= 1620864000000
      Long lowerValue =
          lowerOutput != null ? ceilToPeriodStart(field, lowerOutput, outputTimeUnit, inputTimeUnit) : null;
      Long upperValue =
          upperOutput != null ? ceilToPeriodStart(field, upperOutput, outputTimeUnit, inputTimeUnit) : null;

      // Keep the range index usable even when the forward index is disabled.
      boolean includeUpper = false;
      if (type == DataType.INT) {
        if ((lowerValue != null && lowerValue > Integer.MAX_VALUE)
            || (upperValue != null && upperValue <= Integer.MIN_VALUE)) {
          rewriteToRange(filterFunction, expression, new Range(0L, true, 0L, false).getRangeString());
          return;
        }
        if (lowerValue != null && lowerValue < Integer.MIN_VALUE) {
          lowerValue = (long) Integer.MIN_VALUE;
        }
        if (upperValue != null && upperValue > Integer.MAX_VALUE) {
          upperValue = (long) Integer.MAX_VALUE;
          includeUpper = true;
        }
      }

      // Step 3: Rewrite the filter function
      String rangeString = new Range(lowerValue, true, upperValue, includeUpper).getRangeString();
      rewriteToRange(filterFunction, expression, rangeString);
    } catch (Exception e) {
      LOGGER.warn("Caught exception while optimizing DATE_TRUNC predicate: {}, skipping the optimization",
          filterFunction, e);
    }
  }

  private static boolean isStringLiteral(Expression expression) {
    Literal literal = expression.getLiteral();
    return literal != null && literal.isSetStringValue();
  }

  private static long getLongValue(Expression expression) {
    Literal literal = expression.getLiteral();
    Preconditions.checkArgument(literal != null, "Got non-literal expression: %s", expression);
    switch (literal.getSetField()) {
      case INT_VALUE:
        return literal.getIntValue();
      case LONG_VALUE:
        return literal.getLongValue();
      case STRING_VALUE:
        return Long.parseLong(literal.getStringValue());
      default:
        throw new IllegalStateException("Unsupported literal type: " + literal.getSetField() + " as long value");
    }
  }

  @Nullable
  private static Long exclusiveUpper(long value) {
    return value == Long.MAX_VALUE ? null : value + 1;
  }

  private static TimeUnit getTimeUnit(Expression expression) {
    return TimeUnit.valueOf(expression.getLiteral().getStringValue().toUpperCase());
  }

  /// Helper method to round up the given value based on the granularity.
  private static long ceil(long millisValue, long granularityMillis) {
    return (millisValue + granularityMillis - 1) / granularityMillis * granularityMillis;
  }

  private static void rewriteToRange(Function filterFunction, Expression expression, String rangeString) {
    filterFunction.setOperator(FilterKind.RANGE.name());
    // NOTE: Create an ArrayList because we might need to modify the list later
    List<Expression> newOperands = new ArrayList<>(2);
    newOperands.add(expression);
    newOperands.add(RequestUtils.getLiteralExpression(rangeString));
    filterFunction.setOperands(newOperands);
  }

  /// Helper method to round up the given time value to the start of a period of the given field, and convert it to the
  /// target time unit.
  private static long ceilToPeriodStart(DateTimeField field, long timeValue, TimeUnit timeUnit,
      TimeUnit targetTimeUnit) {
    long millis = convertCeil(timeValue, timeUnit, TimeUnit.MILLISECONDS);
    long periodStartMillis = field.roundCeiling(millis);
    // NOTE: DateTimeField does not check for overflow
    Preconditions.checkState(periodStartMillis >= millis, "Time value out of range: %s %s", timeValue, timeUnit);
    return convertCeil(periodStartMillis, TimeUnit.MILLISECONDS, targetTimeUnit);
  }

  /// Helper method to find the smallest value in the target time unit that [TimeUnit] converts to the given time value
  /// or a larger one. E.g. in milliseconds, it is 1000 for 1 second, but -999 for 0 seconds because [TimeUnit] rounds
  /// towards zero.
  private static long convertCeil(long timeValue, TimeUnit timeUnit, TimeUnit targetTimeUnit) {
    boolean startAfterPrevious = timeValue <= 0 && targetTimeUnit.compareTo(timeUnit) < 0;
    long targetTimeValue = targetTimeUnit.convert(startAfterPrevious ? timeValue - 1 : timeValue, timeUnit);
    // NOTE: TimeUnit converts to the min/max long value on overflow
    Preconditions.checkState(targetTimeValue != Long.MIN_VALUE && targetTimeValue != Long.MAX_VALUE,
        "Time value out of range: %s %s", timeValue, timeUnit);
    return startAfterPrevious || timeUnit.convert(targetTimeValue, targetTimeUnit) < timeValue ? targetTimeValue + 1
        : targetTimeValue;
  }
}
