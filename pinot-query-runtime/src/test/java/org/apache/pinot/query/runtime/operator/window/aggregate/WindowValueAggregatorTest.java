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
package org.apache.pinot.query.runtime.operator.window.aggregate;

import java.math.BigDecimal;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class WindowValueAggregatorTest {

  // ========================
  // Factory dispatch tests
  // ========================

  @Test
  public void testFactoryReturnsSumAggregatorByType() {
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.INT, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.LONG, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.DOUBLE, false))
        .isInstanceOf(SumDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.FLOAT, false))
        .isInstanceOf(SumDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.BIG_DECIMAL, false))
        .isInstanceOf(SumBigDecimalWindowValueAggregator.class);
  }

  @Test
  public void testFactoryReturnsSumAggregatorForStoredTypes() {
    // BOOLEAN stored as INT → LongSum
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.BOOLEAN, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
    // TIMESTAMP stored as LONG → LongSum
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM", ColumnDataType.TIMESTAMP, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
  }

  @Test
  public void testFactoryReturnsSum0AggregatorByType() {
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM0", ColumnDataType.INT, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("$SUM0", ColumnDataType.LONG, false))
        .isInstanceOf(SumLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("SUM0", ColumnDataType.DOUBLE, false))
        .isInstanceOf(SumDoubleWindowValueAggregator.class);
  }

  @Test
  public void testFactoryReturnsMinAggregatorByType() {
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MIN", ColumnDataType.INT, false))
        .isInstanceOf(MinIntWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MIN", ColumnDataType.LONG, false))
        .isInstanceOf(MinLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MIN", ColumnDataType.FLOAT, false))
        .isInstanceOf(MinDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MIN", ColumnDataType.DOUBLE, false))
        .isInstanceOf(MinDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MIN", ColumnDataType.BIG_DECIMAL, false))
        .isInstanceOf(MinComparableWindowValueAggregator.class);
  }

  @Test
  public void testFactoryReturnsMaxAggregatorByType() {
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MAX", ColumnDataType.INT, false))
        .isInstanceOf(MaxIntWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MAX", ColumnDataType.LONG, false))
        .isInstanceOf(MaxLongWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MAX", ColumnDataType.FLOAT, false))
        .isInstanceOf(MaxDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MAX", ColumnDataType.DOUBLE, false))
        .isInstanceOf(MaxDoubleWindowValueAggregator.class);
    assertThat(WindowValueAggregatorFactory.getWindowValueAggregator("MAX", ColumnDataType.BIG_DECIMAL, false))
        .isInstanceOf(MaxComparableWindowValueAggregator.class);
  }

  // ========================
  // SumLongWindowValueAggregator tests
  // ========================

  @Test
  public void testLongSumWithIntValues() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    agg.addValue(1);
    agg.addValue(2);
    agg.addValue(3);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(6L).isInstanceOf(Long.class);
  }

  @Test
  public void testLongSumWithLongValues() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    // Use values that would lose precision if converted to double
    long largeValue = (1L << 53) + 1;  // 9007199254740993
    agg.addValue(largeValue);
    agg.addValue(1L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(largeValue + 1).isInstanceOf(Long.class);
  }

  @Test
  public void testLongSumNullHandling() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);
  }

  @Test
  public void testLongSumRemoval() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    agg.addValue(10L);
    agg.addValue(20L);
    agg.addValue(30L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(60L);
    agg.removeValue(10L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(50L);
    agg.removeValue(20L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(30L);
    agg.removeValue(30L);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testLongSumClear() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    agg.addValue(100L);
    agg.clear();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  // ========================
  // SumBigDecimalWindowValueAggregator tests
  // ========================

  @Test
  public void testBigDecimalSumWithBigDecimalValues() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    agg.addValue(new BigDecimal("123456789.123456789"));
    agg.addValue(new BigDecimal("987654321.987654321"));
    Object result = agg.getCurrentAggregatedValue();
    assertThat(result).isInstanceOf(BigDecimal.class).isEqualTo(new BigDecimal("1111111111.111111110"));
  }

  @Test
  public void testBigDecimalSumWithNumberValues() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    agg.addValue(1.5);
    agg.addValue(2.5);
    Object result = agg.getCurrentAggregatedValue();
    assertThat(result).isInstanceOfSatisfying(BigDecimal.class, sum -> assertThat(sum.doubleValue()).isEqualTo(4.0));
  }

  @Test
  public void testBigDecimalSumNullHandling() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(BigDecimal.TEN);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(BigDecimal.TEN);
  }

  @Test
  public void testBigDecimalSumRemoval() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    agg.addValue(new BigDecimal("10"));
    agg.addValue(new BigDecimal("20"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("30"));
    agg.removeValue(new BigDecimal("10"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("20"));
  }

  @Test
  public void testBigDecimalSumPreservesLongPrecision() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    // Value beyond double precision range (9007199254740993)
    long largeValue = (1L << 53) + 1;
    agg.addValue(largeValue);
    agg.addValue(1L);
    BigDecimal result = (BigDecimal) agg.getCurrentAggregatedValue();
    assertThat(result).isEqualTo(BigDecimal.valueOf(largeValue + 1));
  }

  @Test
  public void testBigDecimalSumClear() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    agg.addValue(BigDecimal.ONE);
    agg.clear();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  // ========================
  // MinIntWindowValueAggregator tests
  // ========================

  @Test
  public void testIntMinBasic() {
    WindowValueAggregator<Object> agg = new MinIntWindowValueAggregator(false);
    agg.addValue(3);
    agg.addValue(1);
    agg.addValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1).isInstanceOf(Integer.class);
  }

  @Test
  public void testIntMinNullHandling() {
    WindowValueAggregator<Object> agg = new MinIntWindowValueAggregator(false);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
  }

  @Test
  public void testIntMinWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MinIntWindowValueAggregator(true);
    agg.addValue(10);
    agg.addValue(5);
    agg.addValue(8);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);

    agg.removeValue(10);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);

    agg.removeValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8);
  }

  @Test
  public void testIntMinRemovalToEmpty() {
    WindowValueAggregator<Object> agg = new MinIntWindowValueAggregator(true);
    agg.addValue(5);
    agg.removeValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testIntMinRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MinIntWindowValueAggregator(false);
    agg.addValue(1);
    agg.removeValue(1);
  }

  // ========================
  // MaxIntWindowValueAggregator tests
  // ========================

  @Test
  public void testIntMaxBasic() {
    WindowValueAggregator<Object> agg = new MaxIntWindowValueAggregator(false);
    agg.addValue(1);
    agg.addValue(3);
    agg.addValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(3).isInstanceOf(Integer.class);
  }

  @Test
  public void testIntMaxWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MaxIntWindowValueAggregator(true);
    agg.addValue(5);
    agg.addValue(10);
    agg.addValue(8);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10);

    agg.removeValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10);

    agg.removeValue(10);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8);
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testIntMaxRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MaxIntWindowValueAggregator(false);
    agg.addValue(1);
    agg.removeValue(1);
  }

  // ========================
  // MinLongWindowValueAggregator tests
  // ========================

  @Test
  public void testLongMinBasic() {
    WindowValueAggregator<Object> agg = new MinLongWindowValueAggregator(false);
    agg.addValue(300L);
    agg.addValue(100L);
    agg.addValue(200L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(100L).isInstanceOf(Long.class);
  }

  @Test
  public void testLongMinNullHandling() {
    WindowValueAggregator<Object> agg = new MinLongWindowValueAggregator(false);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);
  }

  @Test
  public void testLongMinWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MinLongWindowValueAggregator(true);
    agg.addValue(10L);
    agg.addValue(5L);
    agg.addValue(8L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);

    agg.removeValue(10L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);

    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8L);
  }

  @Test
  public void testLongMinPreservesPrecision() {
    WindowValueAggregator<Object> agg = new MinLongWindowValueAggregator(false);
    long largeVal = (1L << 53) + 1;
    agg.addValue(largeVal);
    agg.addValue(largeVal + 1);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(largeVal).isInstanceOf(Long.class);
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testLongMinRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MinLongWindowValueAggregator(false);
    agg.addValue(1L);
    agg.removeValue(1L);
  }

  // ========================
  // MaxLongWindowValueAggregator tests
  // ========================

  @Test
  public void testLongMaxBasic() {
    WindowValueAggregator<Object> agg = new MaxLongWindowValueAggregator(false);
    agg.addValue(100L);
    agg.addValue(300L);
    agg.addValue(200L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(300L).isInstanceOf(Long.class);
  }

  @Test
  public void testLongMaxWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MaxLongWindowValueAggregator(true);
    agg.addValue(5L);
    agg.addValue(10L);
    agg.addValue(8L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10L);

    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10L);

    agg.removeValue(10L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8L);
  }

  @Test
  public void testLongMaxPreservesPrecision() {
    WindowValueAggregator<Object> agg = new MaxLongWindowValueAggregator(false);
    long largeVal = (1L << 53) + 1;
    agg.addValue(largeVal);
    agg.addValue(largeVal - 1);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(largeVal).isInstanceOf(Long.class);
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testLongMaxRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MaxLongWindowValueAggregator(false);
    agg.addValue(1L);
    agg.removeValue(1L);
  }

  // ========================
  // MinComparableWindowValueAggregator tests
  // ========================

  @Test
  public void testComparableMinWithIntValues() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(3);
    agg.addValue(1);
    agg.addValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1).isInstanceOf(Integer.class);
  }

  @Test
  public void testComparableMinWithLongValues() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(300L);
    agg.addValue(100L);
    agg.addValue(200L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(100L).isInstanceOf(Long.class);
  }

  @Test
  public void testComparableMinWithBigDecimalValues() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(new BigDecimal("3.0"));
    agg.addValue(new BigDecimal("1.0"));
    agg.addValue(new BigDecimal("2.0"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("1.0")).isInstanceOf(BigDecimal.class);
  }

  @Test
  public void testComparableMinNullHandling() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
  }

  @Test
  public void testComparableMinWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(true);
    // Simulate sliding window: [3, 1, 4, 1, 5]
    agg.addValue(3);
    agg.addValue(1);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1);

    // Remove 3 (oldest), add 4
    agg.removeValue(3);
    agg.addValue(4);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1);

    // Remove 1, add 1
    agg.removeValue(1);
    agg.addValue(1);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1);

    // Remove 4, add 5
    agg.removeValue(4);
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1);
  }

  @Test
  public void testComparableMinRemovalToEmpty() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(true);
    agg.addValue(5L);
    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testComparableMinRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(1);
    agg.removeValue(1);
  }

  @Test
  public void testComparableMinClear() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(42);
    agg.clear();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testComparableMinMonotonicDequeWithLong() {
    // Test the monotonic deque behavior preserves long type through sliding window
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(true);
    agg.addValue(10L);
    agg.addValue(5L);
    agg.addValue(8L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L).isInstanceOf(Long.class);

    // Remove 10 (was already discarded from deque since 5 < 10)
    agg.removeValue(10L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5L);

    // Remove 5
    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8L).isInstanceOf(Long.class);
  }

  // ========================
  // MaxComparableWindowValueAggregator tests
  // ========================

  @Test
  public void testComparableMaxWithIntValues() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(1);
    agg.addValue(3);
    agg.addValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(3).isInstanceOf(Integer.class);
  }

  @Test
  public void testComparableMaxWithLongValues() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(100L);
    agg.addValue(300L);
    agg.addValue(200L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(300L).isInstanceOf(Long.class);
  }

  @Test
  public void testComparableMaxWithBigDecimalValues() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(new BigDecimal("1.0"));
    agg.addValue(new BigDecimal("3.0"));
    agg.addValue(new BigDecimal("2.0"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("3.0")).isInstanceOf(BigDecimal.class);
  }

  @Test
  public void testComparableMaxNullHandling() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
    agg.addValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
  }

  @Test
  public void testComparableMaxWithRemovalSupport() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(true);
    agg.addValue(3);
    agg.addValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);

    // Remove 3 (was already discarded from deque since 5 > 3)
    agg.removeValue(3);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);

    // Remove 5, add 2
    agg.removeValue(5);
    agg.addValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(2);
  }

  @Test
  public void testComparableMaxRemovalToEmpty() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(true);
    agg.addValue(5L);
    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testComparableMaxRemovalUnsupported() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(1);
    agg.removeValue(1);
  }

  @Test
  public void testComparableMaxClear() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(42);
    agg.clear();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testComparableMaxMonotonicDequeWithLong() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(true);
    agg.addValue(5L);
    agg.addValue(10L);
    agg.addValue(8L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10L).isInstanceOf(Long.class);

    agg.removeValue(5L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(10L);

    agg.removeValue(10L);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(8L).isInstanceOf(Long.class);
  }

  // ========================
  // Existing aggregator tests (regression)
  // ========================

  @Test
  public void testDoubleSumAggregator() {
    WindowValueAggregator<Object> agg = new SumDoubleWindowValueAggregator();
    agg.addValue(1.5);
    agg.addValue(2.5);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(4.0).isInstanceOf(Double.class);
  }

  @Test
  public void testDoubleSumNullReturnsNull() {
    WindowValueAggregator<Object> agg = new SumDoubleWindowValueAggregator();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testComparableMinWithDoubleValues() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    agg.addValue(3.0);
    agg.addValue(1.0);
    agg.addValue(2.0);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(1.0).isInstanceOf(Double.class);
  }

  @Test
  public void testComparableMaxWithDoubleValues() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    agg.addValue(1.0);
    agg.addValue(3.0);
    agg.addValue(2.0);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(3.0).isInstanceOf(Double.class);
  }

  @Test
  public void testAvgAggregator() {
    WindowValueAggregator<Object> agg = new AvgWindowValueAggregator();
    agg.addValue(2.0);
    agg.addValue(4.0);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(3.0).isInstanceOf(Double.class);
  }

  @Test
  public void testCountAggregator() {
    WindowValueAggregator<Object> agg = new CountWindowValueAggregator();
    agg.addValue(1);
    agg.addValue(null);
    agg.addValue(3);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(2L);
  }

  // ========================
  // Precision preservation tests
  // ========================

  @Test
  public void testLongSumPreservesPrecisionBeyondDoubleRange() {
    WindowValueAggregator<Object> agg = new SumLongWindowValueAggregator();
    // 2^53 + 1 = 9007199254740993, which cannot be exactly represented as double
    long val1 = (1L << 53) + 1;
    long val2 = 1L;
    agg.addValue(val1);
    agg.addValue(val2);

    long result = (Long) agg.getCurrentAggregatedValue();
    assertThat(result).isEqualTo(val1 + val2);

    // Verify that double would have lost precision
    double doubleSum = (double) val1 + (double) val2;
    assertThat((long) doubleSum)
        .as("Double should lose precision for this value, confirming the need for LongSum")
        .isNotEqualTo(val1 + val2);
  }

  @Test
  public void testBigDecimalSumPreservesScale() {
    WindowValueAggregator<Object> agg = new SumBigDecimalWindowValueAggregator();
    agg.addValue(new BigDecimal("0.1"));
    agg.addValue(new BigDecimal("0.2"));
    BigDecimal result = (BigDecimal) agg.getCurrentAggregatedValue();
    assertThat(result).isEqualTo(new BigDecimal("0.3"));
  }

  @Test
  public void testComparableMinPreservesLongType() {
    WindowValueAggregator<Object> agg = new MinComparableWindowValueAggregator(false);
    long largeVal = (1L << 53) + 1;
    agg.addValue(largeVal);
    agg.addValue(largeVal + 1);
    Object result = agg.getCurrentAggregatedValue();
    assertThat(result).isInstanceOf(Long.class).isEqualTo(largeVal);
  }

  @Test
  public void testComparableMaxPreservesLongType() {
    WindowValueAggregator<Object> agg = new MaxComparableWindowValueAggregator(false);
    long largeVal = (1L << 53) + 1;
    agg.addValue(largeVal);
    agg.addValue(largeVal - 1);
    Object result = agg.getCurrentAggregatedValue();
    assertThat(result).isInstanceOf(Long.class).isEqualTo(largeVal);
  }

  // ========================
  // SortedMultisetMinMaxWindowValueAggregator (used for MIN/MAX under EXCLUDE)
  // ========================

  @Test
  public void testSortedMultisetMin() {
    WindowValueAggregator<Object> agg = new SortedMultisetMinMaxWindowValueAggregator(true);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
    agg.addValue(5);
    agg.addValue(2);
    agg.addValue(2);
    agg.addValue(8);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(2);
    // Removing one occurrence of the duplicate min leaves the other
    agg.removeValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(2);
    agg.removeValue(2);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
    // Out-of-order removal still works (we remove the max next)
    agg.removeValue(8);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(5);
    agg.removeValue(5);
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testSortedMultisetMaxIgnoresNullsAndUnknownRemovals() {
    WindowValueAggregator<Object> agg = new SortedMultisetMinMaxWindowValueAggregator(false);
    agg.addValue(null);
    agg.addValue(7);
    agg.addValue(3);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(7);
    // Removing a value never added is a no-op
    agg.removeValue(99);
    agg.removeValue(null);
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(7);
    agg.clear();
    assertThat(agg.getCurrentAggregatedValue()).isNull();
  }

  @Test
  public void testSortedMultisetWithBigDecimal() {
    WindowValueAggregator<Object> agg = new SortedMultisetMinMaxWindowValueAggregator(true);
    agg.addValue(new BigDecimal("3.14"));
    agg.addValue(new BigDecimal("2.71"));
    agg.addValue(new BigDecimal("1.41"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("1.41"));
    agg.removeValue(new BigDecimal("1.41"));
    assertThat(agg.getCurrentAggregatedValue()).isEqualTo(new BigDecimal("2.71"));
  }
}
