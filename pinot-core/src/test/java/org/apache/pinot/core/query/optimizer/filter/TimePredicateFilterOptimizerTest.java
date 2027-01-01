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

import java.time.Instant;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.pinot.common.function.scalar.DateTimeFunctions;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluatorProvider;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class TimePredicateFilterOptimizerTest {
  private static final TimePredicateFilterOptimizer OPTIMIZER = new TimePredicateFilterOptimizer();
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName("testTable")
      .addSingleValueDimension("col", DataType.LONG)
      .addSingleValueDimension("intCol", DataType.INT)
      .build();

  @Test
  public void testTimeConvert() {
    // Same input/output format
    testNoOpTimeConvert("timeConvert(col, 'MILLISECONDS', 'MILLISECONDS') > 1620830760000");
    testNoOpTimeConvert("TIME_CONVERT(col, 'MILLISECONDS', 'MILLISECONDS') < 1620917160000");
    testNoOpTimeConvert("timeconvert(col, 'MILLISECONDS', 'MILLISECONDS') BETWEEN 1620830760000 AND 1620917160000");
    testNoOpTimeConvert("TIMECONVERT(col, 'MILLISECONDS', 'MILLISECONDS') = 1620830760000");

    // Other output format
    testTimeConvert("timeConvert(col, 'MILLISECONDS', 'SECONDS') > 1620830760",
        new Range(1620830761000L, true, null, false));
    testTimeConvert("timeConvert(col, 'MILLISECONDS', 'MINUTES') < 27015286",
        new Range(null, false, 1620917160000L, false));
    testTimeConvert("timeConvert(col, 'MILLISECONDS', 'HOURS') BETWEEN 450230 AND 450254",
        new Range(1620828000000L, true, 1620918000000L, false));
    testTimeConvert("timeConvert(col, 'MILLISECONDS', 'DAYS') = 18759",
        new Range(1620777600000L, true, 1620864000000L, false));

    // Other input format
    testTimeConvert("timeConvert(col, 'MINUTES', 'SECONDS') > 1620830760", new Range(27013846L, false, null, false));
    testTimeConvert("timeConvert(col, 'HOURS', 'MINUTES') < 27015286", new Range(null, false, 450254L, true));
    testTimeConvert("timeConvert(col, 'DAYS', 'HOURS') BETWEEN 450230 AND 450254",
        new Range(18759L, false, 18760L, true));
    testTimeConvert("timeConvert(col, 'SECONDS', 'DAYS') = 18759", new Range(1620777600L, true, 1620864000L, false));

    // Invalid time
    testInvalidFilterOptimizer("timeConvert(col, 'MINUTES', 'SECONDS') > 1620830760.5");
    testInvalidFilterOptimizer("timeConvert(col, 'HOURS', 'MINUTES') > 1620830760");
  }

  @Test
  public void testEpochToEpochDateTimeConvert() {
    // Value not on granularity boundary
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') > 1620830760000",
        new Range(1620831600000L, true, null, false));
    testTimeConvert(
        "DATE_TIME_CONVERT(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') < 1620917160000",
        new Range(null, false, 1620918000000L, false));
    testTimeConvert(
        "datetimeconvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') BETWEEN 1620830760000 AND"
            + " 1620917160000", new Range(1620831600000L, true, 1620918000000L, false));
    testTimeConvert(
        "DATETIMECONVERT(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') = 1620830760000",
        new Range(1620831600000L, true, 1620831600000L, false));

    // Value on granularity boundary
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') > 1620831600000",
        new Range(1620833400000L, true, null, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') < 1620918000000",
        new Range(null, false, 1620918000000L, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') BETWEEN 1620831600000 AND"
            + " 1620918000000", new Range(1620831600000L, true, 1620919800000L, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '30:MINUTES') = 1620831600000",
        new Range(1620831600000L, true, 1620833400000L, false));

    // Other output format
    testTimeConvert("dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:MINUTES:EPOCH', '30:MINUTES') > 27013846",
        new Range(1620831600000L, true, null, false));
    testTimeConvert("dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '10:MINUTES:EPOCH', '30:MINUTES') < 2701528",
        new Range(null, false, 1620918000000L, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:SECONDS:EPOCH', '30:MINUTES') BETWEEN 1620830760 AND "
            + "1620917160", new Range(1620831600000L, true, 1620918000000L, false));
    testTimeConvert("dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '30:MINUTES:EPOCH', '30:MINUTES') > 900462",
        new Range(1620833400000L, true, null, false));
    testTimeConvert("dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:HOURS:EPOCH', '30:MINUTES') < 450255",
        new Range(null, false, 1620918000000L, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:DAYS:EPOCH', '30:MINUTES') BETWEEN 18759 AND 18760",
        new Range(1620777600000L, true, 1620950400000L, false));
    testTimeConvert("dateTimeConvert(col, '1:MILLISECONDS:EPOCH', '1:DAYS:EPOCH', '30:MINUTES') = 18759",
        new Range(1620777600000L, true, 1620864000000L, false));

    // Other input format
    testTimeConvert("dateTimeConvert(col, '1:SECONDS:EPOCH', '1:MINUTES:EPOCH', '30:MINUTES') > 27013846",
        new Range(1620831600L, true, null, false));
    testTimeConvert("dateTimeConvert(col, '1:MINUTES:EPOCH', '10:MINUTES:EPOCH', '30:MINUTES') < 2701528",
        new Range(null, false, 27015300L, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:DAYS:EPOCH', '1:SECONDS:EPOCH', '30:MINUTES') BETWEEN 1620830760 AND 1620917160",
        new Range(18759L, false, 18760L, true));
    testTimeConvert("dateTimeConvert(col, '1:SECONDS:EPOCH', '30:MINUTES:EPOCH', '30:MINUTES') > 900462",
        new Range(1620833400L, true, null, false));
    testTimeConvert("dateTimeConvert(col, '1:MINUTES:EPOCH', '1:HOURS:EPOCH', '30:MINUTES') < 450255",
        new Range(null, false, 27015300L, false));
    testTimeConvert("dateTimeConvert(col, '1:DAYS:EPOCH', '1:DAYS:EPOCH', '30:MINUTES') BETWEEN 18759 AND 18760",
        new Range(18759L, true, 18761L, false));
    testTimeConvert("dateTimeConvert(col, '1:DAYS:EPOCH', '1:DAYS:EPOCH', '30:MINUTES') = 18759",
        new Range(18759L, true, 18760L, false));

    // Invalid time
    testInvalidFilterOptimizer("dateTimeConvert(col, '1:SECONDS:EPOCH', '1:MINUTES:EPOCH', '30:MINUTES') > 27013846.5");
    testInvalidFilterOptimizer("dateTimeConvert(col, '1:SECONDS:EPOCH', '30:MINUTES:EPOCH', '30:MINUTES') > 27013846");
  }

  @Test
  public void testSDFToEpochDateTimeConvert() {
    testTimeConvert(
        "dateTimeConvert(col, '1:MILLISECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss.SSS', '1:MILLISECONDS:EPOCH', "
            + "'30:MINUTES') > 1620830760000",
        new Range("2021-05-12 15:00:00.000", true, null, false));
    testTimeConvert(
        "dateTimeConvert(col, '1:SECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss', '1:MILLISECONDS:EPOCH', "
            + "'30:MINUTES') < 1620917160000",
        new Range(null, false, "2021-05-13 15:00:00", false));
    testTimeConvert(
        "dateTimeConvert(col, '1:MINUTES:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm', '1:MILLISECONDS:EPOCH', '30:MINUTES') "
            + "BETWEEN 1620830760000 AND 1620917160000",
        new Range("2021-05-12 15:00", true, "2021-05-13 15:00", false));
    testTimeConvert(
        "dateTimeConvert(col, '1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd', '1:MILLISECONDS:EPOCH', '30:MINUTES') = "
            + "1620830760000",
        new Range("2021-05-12", false, "2021-05-12", true));

    // Invalid time
    testInvalidFilterOptimizer(
        "dateTimeConvert(col, '1:MILLISECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss.SSS', '1:MILLISECONDS:EPOCH', "
            + "'30:MINUTES') > 1620830760000.5");
    testInvalidFilterOptimizer(
        "dateTimeConvert(col, '1:SECONDS:SIMPLE_DATE_FORMAT:yyyy-MM-dd HH:mm:ss', '1:MILLISECONDS:EPOCH', "
            + "'30:MINUTES') < 1620917160");
  }

  @Test
  public void testDateTruncOptimizer() {
    testDateTrunc("datetrunc('DAY', col) = 1620777600000", new Range(1620777600000L, true, 1620864000000L, false));
    // Not the start of a day, so the range is empty
    testDateTrunc("dateTrunc('DAY', col) = 1620777600001", new Range(1620864000000L, true, 1620864000000L, false));

    testDateTrunc("datetrunc('DAY', col) < 1620777600000", new Range(null, false, 1620777600000L, false));
    testDateTrunc("DATETRUNC('DAY', col) < 1620777600010", new Range(null, false, 1620864000000L, false));
    testDateTrunc("DATE_TRUNC('DAY', col) < 1620863999999", new Range(null, false, 1620864000000L, false));

    testDateTrunc("datetrunc('DAY', col) <= 1620777600000", new Range(null, false, 1620864000000L, false));
    testDateTrunc("datetrunc('DAY', col) <= 1620777600010", new Range(null, false, 1620864000000L, false));

    testDateTrunc("datetrunc('DAY', col) > 1620777600000", new Range(1620864000000L, true, null, false));
    testDateTrunc("dateTrunc('DAY', col) > 1620863999999", new Range(1620864000000L, true, null, false));
    testDateTrunc("DATETRUNC('DAY', col) > 1620864000000", new Range(1620950400000L, true, null, false));

    testDateTrunc("datetrunc('DAY', col) >= 1620863999909", new Range(1620864000000L, true, null, false));
    testDateTrunc("datetrunc('DAY', col) >= 1620777600000", new Range(1620777600000L, true, null, false));

    testInvalidFilterOptimizer("datetrunc('DAY', col, 'MILLISECONDS', 'CET', 'MILLISECONDS') = 1620770400000");
    testDateTrunc("datetrunc('DAY', col, 'DAYS', 'UTC', 'DAYS') = 453631", new Range(453631L, true, 453632L, false));
    testInvalidFilterOptimizer("datetrunc('DAY', col, 'DAYS', 'CET', 'MILLISECONDS') = 39193714800000");
    testDateTrunc("datetrunc('DAY', col, 'MILLISECONDS', 'UTC', 'DAYS') = 453630",
        new Range(39193632000000L, true, 39193718400000L, false));
    testInvalidFilterOptimizer("datetrunc('DAY', col, 'MILLISECONDS', 'CET', 'DAYS') = 453630");

    testDateTrunc("datetrunc('DAY', col) BETWEEN 1620777600000 AND 1620863999999",
        new Range(1620777600000L, true, 1620864000000L, false));
    // The lower bound is not the start of a day, so the first match is the start of the next day
    testDateTrunc("datetrunc('DAY', col) BETWEEN 1620950399000 AND 1621036799999",
        new Range(1620950400000L, true, 1621036800000L, false));
    testDateTrunc("datetrunc('DAY', col) BETWEEN 1620777600000 AND 1620950399999",
        new Range(1620777600000L, true, 1620950400000L, false));
    testDateTrunc("DATETRUNC('DAY', col) between 1620777600000 and 1620863999999",
        new Range(1620777600000L, true, 1620864000000L, false));
    testInvalidFilterOptimizer("datetrunc('DAY', col, 'MILLISECONDS', 'CET', 'DAYS') BETWEEN 453630 AND 453631");
    testInvalidFilterOptimizer(
        "datetrunc('DAY', col, 'DAYS', 'CET', 'MILLISECONDS') BETWEEN 39193632000000 AND 39193718399999");
    testDateTrunc("dateTrunc('DAY', col) BETWEEN 1620777600000 AND 1621036799999",
        new Range(1620777600000L, true, 1621036800000L, false));
    testDateTrunc("datetrunc('DAY', col, 'DAYS', 'UTC', 'DAYS') BETWEEN 453630 AND 453632",
        new Range(453630L, true, 453633L, false));

    // Before 1970
    testDateTrunc("datetrunc('DAY', col) = -86400000", new Range(-86400000L, true, 0L, false));
    testDateTrunc("datetrunc('DAY', col, 'SECONDS') = -86400", new Range(-86400L, true, 0L, false));

    // Time units are case-insensitive
    testDateTrunc("datetrunc('day', col, 'seconds', 'UTC', 'milliseconds') = 1620777600000",
        new Range(1620777600L, true, 1620864000L, false));

    // Invalid time
    testInvalidFilterOptimizer("datetrunc('DAY', col) > 1620777600000.5");
    // No day starts after this time
    testDateTrunc("datetrunc('SECOND', col, 'NANOSECONDS') BETWEEN 1700000000000000000 AND 9223372036854775807",
        new Range(1700000000000000000L, true, null, false));
    testInvalidFilterOptimizer("datetrunc('DAY', col, 'DAYS') > 9223372036854775806");

    // TODO: Currently time filter optimizers do not support 'literal = func()' syntax
    testInvalidFilterOptimizer("453630 = datetrunc('DAY', col)");
  }

  @Test
  public void testDateTruncOptimizerDefaultOutputUnit() {
    // Without the output unit argument, DATETRUNC returns values in the input unit, so the literal is in the input unit
    testDateTrunc("datetrunc('DAY', col, 'MICROSECONDS') = 1620777600000000",
        new Range(1620777600000000L, true, 1620864000000000L, false));
    testDateTrunc("datetrunc('DAY', col, 'MICROSECONDS') >= 1620777600000000",
        new Range(1620777600000000L, true, null, false));
    testDateTrunc("datetrunc('DAY', col, 'MICROSECONDS') < 1620777600000000",
        new Range(null, false, 1620777600000000L, false));
    testDateTrunc("datetrunc('DAY', col, 'SECONDS') = 1620777600", new Range(1620777600L, true, 1620864000L, false));
    testDateTrunc("datetrunc('DAY', col, 'SECONDS') BETWEEN 1620777600 AND 1620863999",
        new Range(1620777600L, true, 1620864000L, false));

    // Same with the time zone argument
    testDateTrunc("datetrunc('DAY', col, 'MICROSECONDS', 'UTC') >= 1620777600000000",
        new Range(1620777600000000L, true, null, false));
    testDateTrunc("datetrunc('DAY', col, 'SECONDS', 'UTC') = 1620777600",
        new Range(1620777600L, true, 1620864000L, false));
  }

  @Test
  public void testDateTruncOptimizerOpenEnd() {
    // The open end has no bound, so the default null value of a LONG column matches as in "col < 1620777600"
    testDateTrunc("datetrunc('DAY', col, 'SECONDS') < 1620777600", new Range(null, false, 1620777600L, false));
    // The smallest and largest LONG values do not fit an INT column
    testDateTrunc("datetrunc('DAY', intCol, 'SECONDS') < 1620777600", new Range(null, false, 1620777600L, false));
    testDateTrunc("datetrunc('DAY', intCol, 'SECONDS') > 1620777600", new Range(1620864000L, true, null, false));
  }

  @Test
  public void testDateTruncSaturatedOutput() {
    long output = DateTimeFunctions.dateTrunc("DAY", Long.MIN_VALUE, "MILLISECONDS", "UTC", "NANOSECONDS");
    assertEquals(output, Long.MIN_VALUE);
    testInvalidFilterOptimizer("dateTrunc('DAY', col, 'MILLISECONDS', 'UTC', 'NANOSECONDS') = '" + output + "'");
    // Toronto skipped midnight on 1919-03-31. Joda resolves it to 05:00 UTC.
    assertEquals(DateTimeFunctions.dateTrunc("DAY", -1601752500000L, "MILLISECONDS", "America/Toronto",
        "MILLISECONDS"), -1601751600000L);
  }

  @Test
  public void testDateTruncOptimizerIntColumn() {
    testDateTrunc("datetrunc('DAY', intCol, 'SECONDS') BETWEEN 1620777600 AND 1620864000",
        new Range(1620777600L, true, 1620950400L, false));
    // Bounds out of the INT range cannot be applied to an INT column
    testDateTrunc("datetrunc('DAY', col, 'SECONDS') < 4102444800", new Range(null, false, 4102444800L, false));
    testDateTrunc("datetrunc('DAY', intCol, 'SECONDS') < 4102444800",
        new Range(null, false, 2147483647L, true));
    testDateTrunc("datetrunc('DAY', intCol, 'SECONDS') >= -4102444800",
        new Range(-2147483648L, true, null, false));
    testDateTrunc("datetrunc('DAY', intCol, 'DAYS') BETWEEN 18759 AND 2147483647",
        new Range(18759L, true, 2147483647L, true));
    // With a cast, the target type matters instead of the type of the column
    testDateTrunc("datetrunc('DAY', CAST(col AS INT), 'DAYS') BETWEEN 18759 AND 2147483647",
        new Range(18759L, true, 2147483647L, true));
    testInvalidFilterOptimizer("datetrunc('DAY', CAST(intCol AS DOUBLE), 'SECONDS') < 4102444800");
    testInvalidFilterOptimizer("datetrunc('SECOND', COALESCE(intCol, intCol), 'SECONDS') = 2147483647");
    testDateTrunc("datetrunc('SECOND', CAST(col AS INT), 'SECONDS') < -2147483648",
        new Range(0L, true, 0L, false));
  }

  @Test
  public void testDateTruncOptimizerPeriodsOfDifferentLength() {
    // Weeks start on Monday, 1970-01-01 is a Thursday
    testDateTrunc("datetrunc('WEEK', col) = 1700438400000", new Range(1700438400000L, true, 1701043200000L, false));
    // November 2023 has 30 days, January 1970 has 31
    testDateTrunc("datetrunc('MONTH', col) = 1698796800000", new Range(1698796800000L, true, 1701388800000L, false));
    testDateTrunc("datetrunc('MONTH', col) > 1698796800000", new Range(1701388800000L, true, null, false));
    testDateTrunc("datetrunc('MONTH', col) <= 1698796800000", new Range(null, false, 1701388800000L, false));
    // The last quarter of 2023 has 92 days, the first quarter of 1970 has 90
    testDateTrunc("datetrunc('QUARTER', col) = 1696118400000", new Range(1696118400000L, true, 1704067200000L, false));
    // 2024 has 366 days, 1970 has 365
    testDateTrunc("datetrunc('YEAR', col) = 1704067200000", new Range(1704067200000L, true, 1735689600000L, false));
  }

  @DataProvider
  public Object[][] dateTruncUnits() {
    return new Object[][]{
        {"MILLISECOND"}, {"SECOND"}, {"MINUTE"}, {"HOUR"}, {"DAY"}, {"WEEK"}, {"MONTH"}, {"QUARTER"}, {"YEAR"}
    };
  }

  /// The optimized filter must match a value if and only if the original filter matches what DATE_TRUNC returns for it.
  @Test(dataProvider = "dateTruncUnits")
  public void testDateTruncOptimizerMatchesFunction(String unit) {
    // Both sides of the start of a week, month, quarter and year, and times in the middle of all of them
    long[] times = Stream.of("1968-02-29T12:34:56.789Z", "1969-12-28T23:59:59.999Z", "1969-12-29T00:00:00Z",
        "1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00Z", "2023-09-30T23:59:59.999Z", "2023-10-01T00:00:00Z",
        "2023-11-19T23:59:59.999Z", "2023-11-20T00:00:00Z", "2023-11-30T23:59:59.999Z", "2023-12-01T00:00:00Z",
        "2023-12-31T23:59:59.999Z", "2024-01-01T00:00:00Z", "2024-02-29T12:34:56.789Z")
        .mapToLong(time -> Instant.parse(time).toEpochMilli())
        .toArray();
    for (TimeUnit inputTimeUnit : TimeUnit.values()) {
      for (TimeUnit outputTimeUnit : TimeUnit.values()) {
        TreeMap<Long, Long> valueToOutput = new TreeMap<>();
        valueToOutput.put(Long.MIN_VALUE,
            DateTimeFunctions.dateTrunc(unit, Long.MIN_VALUE, inputTimeUnit.name(), "UTC", outputTimeUnit.name()));
        TreeSet<Long> literals = new TreeSet<>();
        for (long time : times) {
          long timeValue = inputTimeUnit.convert(time, TimeUnit.MILLISECONDS);
          for (long value = timeValue - 1; value <= timeValue + 1; value++) {
            long output =
                DateTimeFunctions.dateTrunc(unit, value, inputTimeUnit.name(), "UTC", outputTimeUnit.name());
            valueToOutput.put(value, output);
            literals.add(output);
            literals.add(output + 1);
          }
        }
        Expression dateTrunc = CalciteSqlParser.compileToExpression(
            String.format("dateTrunc('%s', col, '%s', 'UTC', '%s')", unit, inputTimeUnit, outputTimeUnit));
        for (long literal : literals) {
          for (FilterKind filterKind : List.of(FilterKind.EQUALS, FilterKind.LESS_THAN, FilterKind.LESS_THAN_OR_EQUAL,
              FilterKind.GREATER_THAN, FilterKind.GREATER_THAN_OR_EQUAL, FilterKind.BETWEEN)) {
            Expression filterExpression = RequestUtils.getFunctionExpression(filterKind.name(), dateTrunc,
                RequestUtils.getLiteralExpression(literal));
            if (filterKind == FilterKind.BETWEEN) {
              filterExpression.getFunctionCall().addToOperands(RequestUtils.getLiteralExpression(literals.last()));
            }
            String message = filterExpression.toString();
            PredicateEvaluator originalFilter = getPredicateEvaluator(filterExpression);
            Expression optimizedFilterExpression = OPTIMIZER.optimize(filterExpression, SCHEMA);
            assertEquals(optimizedFilterExpression.getFunctionCall().getOperator(), FilterKind.RANGE.name(), message);
            PredicateEvaluator optimizedFilter = getPredicateEvaluator(optimizedFilterExpression);
            valueToOutput.forEach((value, output) -> assertEquals(optimizedFilter.applySV(value.longValue()),
                originalFilter.applySV(output.longValue()), message + " for value: " + value));
          }
        }
      }
    }
  }

  private static PredicateEvaluator getPredicateEvaluator(Expression filterExpression) {
    return PredicateEvaluatorProvider.getPredicateEvaluator(
        RequestContextUtils.getFilter(filterExpression).getPredicate(), null, DataType.LONG, null);
  }

  /// Helper method to test optimizing DATE_TRUNC on the given filter.
  private void testDateTrunc(String filterString, Range expectedRange) {
    Expression originalExpression = CalciteSqlParser.compileToExpression(filterString);
    Expression optimizedFilterExpression =
        OPTIMIZER.optimize(CalciteSqlParser.compileToExpression(filterString), SCHEMA);
    Function function = optimizedFilterExpression.getFunctionCall();
    assertEquals(function.getOperator(), FilterKind.RANGE.name());
    List<Expression> operands = function.getOperands();
    assertEquals(operands.size(), 2);
    assertEquals(operands.get(0),
        originalExpression.getFunctionCall().getOperands().get(0).getFunctionCall().getOperands().get(1));
    String rangeString = operands.get(1).getLiteral().getStringValue();
    assertEquals(rangeString, expectedRange.getRangeString());
  }

  /// Helper method to test no-op TIME_CONVERT filter (same input and output time unit).
  private void testNoOpTimeConvert(String filterString) {
    Expression originalExpression = CalciteSqlParser.compileToExpression(filterString);
    Function originalFunction = originalExpression.getFunctionCall();
    List<Expression> originalOperands = originalFunction.getOperands();
    Expression optimizedFilterExpression =
        OPTIMIZER.optimize(CalciteSqlParser.compileToExpression(filterString), SCHEMA);
    Function optimizedFunction = optimizedFilterExpression.getFunctionCall();
    List<Expression> optimizedOperands = optimizedFunction.getOperands();
    assertEquals(optimizedFunction.getOperator(), originalFunction.getOperator());
    assertEquals(optimizedOperands.size(), originalOperands.size());
    // TIME_CONVERT transform should be removed
    assertEquals(optimizedOperands.get(0), originalOperands.get(0).getFunctionCall().getOperands().get(0));
    int numOperands = optimizedOperands.size();
    for (int i = 1; i < numOperands; i++) {
      assertEquals(optimizedOperands.get(i), originalOperands.get(i));
    }
  }

  /// Helper method to test optimizing TIME_CONVERT/DATE_TIME_CONVERT on the given filter.
  private void testTimeConvert(String filterString, Range expectedRange) {
    Expression originalExpression = CalciteSqlParser.compileToExpression(filterString);
    Expression optimizedFilterExpression =
        OPTIMIZER.optimize(CalciteSqlParser.compileToExpression(filterString), SCHEMA);
    Function function = optimizedFilterExpression.getFunctionCall();
    assertEquals(function.getOperator(), FilterKind.RANGE.name());
    List<Expression> operands = function.getOperands();
    assertEquals(operands.size(), 2);
    assertEquals(operands.get(0),
        originalExpression.getFunctionCall().getOperands().get(0).getFunctionCall().getOperands().get(0));
    String rangeString = operands.get(1).getLiteral().getStringValue();
    assertEquals(rangeString, expectedRange.getRangeString());
  }

  /// Helper method to test optimizing TIME_CONVERT/DATE_TIME_CONVERT/DATE_TRUNC with invalid time in filter.
  private void testInvalidFilterOptimizer(String filterString) {
    Expression originalExpression = CalciteSqlParser.compileToExpression(filterString);
    Expression optimizedFilterExpression =
        OPTIMIZER.optimize(CalciteSqlParser.compileToExpression(filterString), SCHEMA);
    assertEquals(optimizedFilterExpression, originalExpression);
  }
}
