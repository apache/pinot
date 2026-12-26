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
package org.apache.pinot.core.query.aggregation.function;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.commons.math3.stat.correlation.Covariance;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.SyntheticBlockValSets;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction.SerializedResult;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.local.customobject.CovarianceTuple;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


/// Null handling, precision and wire format of `COVAR_POP` and `COVAR_SAMP`, which pair a value from each of two
/// columns per row.
public class CovarianceAggregationFunctionTest {
  private static final ExpressionContext X = ExpressionContext.forIdentifier("x");
  private static final ExpressionContext Y = ExpressionContext.forIdentifier("y");
  private static final double[] X_VALUES = {1.0, 2.0, 3.0, 4.0};
  private static final double[] Y_VALUES = {10.0, 20.0, 30.0, 40.0};

  private static CovarianceAggregationFunction create(boolean nullHandlingEnabled) {
    return new CovarianceAggregationFunction(List.of(X, Y), false, nullHandlingEnabled);
  }

  private static Map<ExpressionContext, BlockValSet> blocks(RoaringBitmap nullsInX, RoaringBitmap nullsInY) {
    return Map.of(X, SyntheticBlockValSets.Double.create(nullsInX, X_VALUES),
        Y, SyntheticBlockValSets.Double.create(nullsInY, Y_VALUES));
  }

  private static CovarianceTuple aggregate(CovarianceAggregationFunction function,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    return aggregate(function, X_VALUES.length, blockValSetMap);
  }

  private static CovarianceTuple aggregate(CovarianceAggregationFunction function, int length,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    AggregationResultHolder resultHolder = function.createAggregationResultHolder();
    function.aggregate(length, resultHolder, blockValSetMap);
    return function.extractAggregationResult(resultHolder);
  }

  /// A row contributes only when both of its values are present, so the rows skipped are the union of the two
  /// columns' nulls rather than either one alone.
  @Test
  public void testRowIsSkippedWhenEitherColumnIsNull() {
    CovarianceTuple result =
        aggregate(create(true), blocks(RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)));

    // Rows 1 and 2 drop out, leaving rows 0 and 3
    assertEquals(result.getCount(), 2L);
    assertEquals(result.getSumX(), 5.0);
    assertEquals(result.getSumY(), 50.0);
    assertEquals(result.getSumXY(), 170.0);
  }

  /// Both columns null in the same row, including row 0: the merged null stream reports the row once, and the row
  /// is dropped once.
  @Test
  public void testRowNullInBothColumnsIsDroppedOnce() {
    CovarianceTuple result =
        aggregate(create(true), blocks(RoaringBitmap.bitmapOf(0, 2), RoaringBitmap.bitmapOf(0, 3)));

    // Rows 0, 2 and 3 drop out, leaving row 1 alone
    assertEquals(result.getCount(), 1L);
    assertEquals(result.getSumX(), 2.0);
    assertEquals(result.getSumY(), 20.0);
    assertEquals(result.getSumXY(), 40.0);
  }

  @Test
  public void testNothingAggregatedWhenEveryRowIsNull() {
    RoaringBitmap allNull = new RoaringBitmap();
    allNull.add(0L, X_VALUES.length);
    CovarianceAggregationFunction function = create(true);

    assertNull(aggregate(function, blocks(allNull, null)));
    assertNull(function.extractFinalResult(null));
  }

  /// With the option disabled the column default is folded in, which is the answer this mode has always given.
  @Test
  public void testNullRowsFoldedInWhenOptionDisabled() {
    RoaringBitmap allNull = new RoaringBitmap();
    allNull.add(0L, X_VALUES.length);

    CovarianceTuple result = aggregate(create(false), blocks(allNull, allNull));

    assertEquals(result.getCount(), 4L);
    assertEquals(result.getSumX(), 10.0);
  }

  /// `COVAR_SAMP` divides by `count - 1`, so one contributing row leaves it undefined rather than zero.
  @Test
  public void testSampleCovarianceOverASingleRowIsNull() {
    RoaringBitmap allButFirst = RoaringBitmap.bitmapOf(1, 2, 3);
    CovarianceAggregationFunction sample = new CovarianceAggregationFunction(List.of(X, Y), true, true);
    AggregationResultHolder resultHolder = sample.createAggregationResultHolder();
    sample.aggregate(X_VALUES.length, resultHolder, blocks(allButFirst, null));
    CovarianceTuple tuple = sample.extractAggregationResult(resultHolder);

    assertEquals(tuple.getCount(), 1L);
    assertNull(sample.extractFinalResult(tuple));
  }

  /// An untouched accumulator renders the identity with the option disabled, and `NULL` with it enabled.
  @Test
  public void testEmptyInputRendersIdentityOnlyWhenOptionDisabled() {
    assertEquals(create(false).extractFinalResult(null), Double.NEGATIVE_INFINITY);
    assertNull(create(true).extractFinalResult(null));
  }

  /// A covariance does not change when a constant is added to a column, so values that are large relative to their
  /// spread, e.g. timestamps, must give the covariance of the spread.
  @Test
  public void testLargeValuesWithSmallSpread() {
    int blockSize = 1000;
    double[] xOffsets = new double[blockSize];
    double[] yOffsets = new double[blockSize];
    for (int i = 0; i < blockSize; i++) {
      xOffsets[i] = i % 2;
      yOffsets[i] = i % 2 + i % 5;
    }
    double[][][] blocks = new double[100][][];
    Arrays.fill(blocks, new double[][]{xOffsets, yOffsets});
    assertCovarianceOfLargeValues(blocks, new Covariance().covariance(xOffsets, yOffsets, false));
  }

  /// In sorted rows, a value that is new after many equal ones moves the average by less than the distance between two
  /// doubles.
  @Test
  public void testLargeSortedValues() {
    double[] zeros = new double[1000];
    double[] ones = new double[1000];
    double[] signs = new double[1000];
    Arrays.fill(ones, 1.0);
    for (int i = 0; i < signs.length; i++) {
      signs[i] = i % 2 == 0 ? -1.0 : 1.0;
    }
    double[][][] equalColumns = new double[100][][];
    double[][][] unrelatedColumns = new double[100][][];
    for (int i = 0; i < 100; i++) {
      equalColumns[i] = i < 50 ? new double[][]{zeros, zeros} : new double[][]{ones, ones};
      unrelatedColumns[i] = i < 50 ? new double[][]{zeros, zeros} : new double[][]{signs, ones};
    }
    assertCovarianceOfLargeValues(equalColumns, 0.25);
    assertCovarianceOfLargeValues(unrelatedColumns, 0.0);
  }

  /// Each `y` comes with both signs of `x`, but the rows of the first range alone do not cancel out. Its averages must
  /// reach the result with their rests, also when it is the first range that is added.
  @Test
  public void testLargeValuesInUnevenRanges() {
    double large = 49152.0;
    assertCovarianceOfLargeValues(new double[][][]{
        {{-large, large, -large}, {0.0, 0.0, 1.0}},
        {{large}, {1.0}}
    }, 0.0);

    double[] xValues = addLargeValue(new double[]{-large, large, -large, 0.0, large});
    double[] yValues = addLargeValue(new double[]{0.0, 0.0, 1.0, 0.0, 1.0});
    CovarianceAggregationFunction function = create(true);
    CovarianceTuple tuple = aggregate(function, xValues.length,
        Map.of(X, SyntheticBlockValSets.Double.create(RoaringBitmap.bitmapOf(3), xValues),
            Y, SyntheticBlockValSets.Double.create(null, yValues)));
    assertEquals(tuple.getCount(), 4L);
    assertEquals(function.extractFinalResult(tuple), 0.0, 1e-9);
  }

  /// Adds a large value to the offsets, and aggregates them on one server and on two. A server aggregates many blocks
  /// into the same result holder.
  private static void assertCovarianceOfLargeValues(double[][][] offsets, double population) {
    int numBlocks = offsets.length;
    double numRows = 0;
    List<Map<ExpressionContext, BlockValSet>> blocks = new ArrayList<>();
    for (double[][] block : offsets) {
      numRows += block[0].length;
      blocks.add(Map.of(X, SyntheticBlockValSets.Double.create(null, addLargeValue(block[0])),
          Y, SyntheticBlockValSets.Double.create(null, addLargeValue(block[1]))));
    }
    for (boolean isSample : new boolean[]{false, true}) {
      CovarianceAggregationFunction function = new CovarianceAggregationFunction(List.of(X, Y), isSample, false);
      double expected = isSample ? population * numRows / (numRows - 1) : population;
      for (int numServers : new int[]{1, 2}) {
        CovarianceTuple aggregated = new CovarianceTuple();
        CovarianceTuple groupedBySV = new CovarianceTuple();
        CovarianceTuple groupedByMV = new CovarianceTuple();
        for (int server = 0; server < numServers; server++) {
          AggregationResultHolder resultHolder = function.createAggregationResultHolder();
          GroupByResultHolder resultHolderSV = function.createGroupByResultHolder(1, 1);
          GroupByResultHolder resultHolderMV = function.createGroupByResultHolder(1, 1);
          for (int i = server * numBlocks / numServers; i < (server + 1) * numBlocks / numServers; i++) {
            int blockSize = offsets[i][0].length;
            function.aggregate(blockSize, resultHolder, blocks.get(i));
            function.aggregateGroupBySV(blockSize, new int[blockSize], resultHolderSV, blocks.get(i));
            function.aggregateGroupByMV(blockSize, new int[blockSize][1], resultHolderMV, blocks.get(i));
          }
          function.merge(aggregated, sendAndReceive(function, function.extractAggregationResult(resultHolder)));
          function.merge(groupedBySV, sendAndReceive(function, function.extractGroupByResult(resultHolderSV, 0)));
          function.merge(groupedByMV, sendAndReceive(function, function.extractGroupByResult(resultHolderMV, 0)));
        }
        assertEquals(function.extractFinalResult(aggregated), expected, 1e-9);
        assertEquals(function.extractFinalResult(groupedBySV), expected, 1e-9);
        assertEquals(function.extractFinalResult(groupedByMV), expected, 1e-9);
      }
    }
  }

  private static double[] addLargeValue(double[] offsets) {
    return Arrays.stream(offsets).map(offset -> 1700000000001.0 + offset).toArray();
  }

  private static CovarianceTuple sendAndReceive(CovarianceAggregationFunction function, CovarianceTuple tuple) {
    SerializedResult serialized = function.serializeIntermediateResult(tuple);
    return function.deserializeIntermediateResult(
        new CustomObject(serialized.getType(), ByteBuffer.wrap(serialized.getBytes())));
  }

  private static CovarianceTuple tupleOf(double[]... rows) {
    CovarianceTuple tuple = new CovarianceTuple();
    for (double[] row : rows) {
      tuple.apply(row[0], row[1]);
    }
    return tuple;
  }

  /// The covariance fits in a double, but the products of the values and of the row counts do not always.
  @Test
  public void testLargeProducts() {
    double[] zero = {0.0, 0.0};
    for (double value : new double[]{1e154, 1.6e154}) {
      double[] large = {value, value};
      double square = value / 9 * value;
      CovarianceTuple merged = tupleOf(zero, zero);
      merged.apply(tupleOf(large));
      for (CovarianceTuple tuple : List.of(tupleOf(zero, zero, large), merged)) {
        assertEquals(tuple.getPopulationCovariance(), square * 2, square * 1e-12);
        assertEquals(tuple.getSampleCovariance(), square * 3, square * 1e-12);
      }
      merged = tupleOf(zero);
      merged.apply(tupleOf(large));
      assertEquals(merged.getPopulationCovariance(), value / 4 * value, square * 1e-12);
    }
  }

  /// The square of the row count does not fit in a `long` above about 3 billion rows.
  @Test
  public void testRowCountAboveThreeBillion() {
    CovarianceTuple tuple = tupleOf(new double[]{0.0, 0.0}, new double[]{1.0, 1.0});
    CovarianceTuple sumsOnly = new CovarianceTuple(1.0, 1.0, 1.0, 2L);
    for (int i = 0; i < 31; i++) {
      tuple.apply(tuple);
      sumsOnly.apply(sumsOnly);
    }
    for (CovarianceTuple result : List.of(tuple, sumsOnly)) {
      assertEquals(result.getCount(), 1L << 32);
      assertEquals(result.getPopulationCovariance(), 0.25, 1e-9);
      assertEquals(result.getSampleCovariance(), 0.25, 1e-9);
    }
  }

  /// Older brokers read only the sums and the count, and must get the same ones as from an older server.
  @Test
  public void testOlderBroker() {
    int numRows = 10;
    double[][] rows = new double[numRows][];
    double sumX = 0.0;
    double sumY = 0.0;
    double sumXY = 0.0;
    for (int i = 0; i < numRows; i++) {
      rows[i] = new double[]{1700000000001.0 + i, 1600000000003.0 - i * i};
      sumX += rows[i][0];
      sumY += rows[i][1];
      sumXY += rows[i][0] * rows[i][1];
    }
    CovarianceTuple tuple = tupleOf(rows);
    byte[] bytes = create(false).serializeIntermediateResult(tuple).getBytes();
    assertEquals(bytes.length, 8 * Double.BYTES + Long.BYTES);
    ByteBuffer payload = ByteBuffer.wrap(bytes);
    assertEquals(payload.getDouble(), sumX);
    assertEquals(payload.getDouble(), sumY);
    // Not calculated from the co-moment, which would round it differently
    assertEquals(payload.getDouble(), sumXY);
    assertEquals(payload.getLong(), numRows);
    // Newer brokers read the averages and the co-moment behind them
    assertEquals(CovarianceTuple.fromBytes(bytes).getPopulationCovariance(), tuple.getPopulationCovariance());
    assertEquals(tuple.getPopulationCovariance(), -74.25, 1e-9);
  }

  /// Older servers add up the rows between two nulls first, and then the results. Another order rounds the sum of the
  /// products differently, and an older broker then no longer gets 0 for a constant column.
  @Test
  public void testOlderBrokerWithNulls() {
    double[] values = new double[6];
    Arrays.fill(values, 1700000000017.0);
    CovarianceAggregationFunction function = create(true);
    AggregationResultHolder resultHolder = function.createAggregationResultHolder();
    function.aggregate(values.length, resultHolder,
        Map.of(X, SyntheticBlockValSets.Double.create(RoaringBitmap.bitmapOf(2), values),
            Y, SyntheticBlockValSets.Double.create(null, values)));
    CovarianceTuple tuple = function.extractAggregationResult(resultHolder);
    double product = values[0] * values[0];
    assertEquals(tuple.getCount(), 5L);
    assertEquals(tuple.getSumXY(), (product + product) + (product + product + product));
    assertEquals(tuple.getSumXY() / 5 - tuple.getSumX() * tuple.getSumY() / 25, 0.0);
  }

  /// The covariance of rows from an older server is calculated from the sums, also when other servers sent more.
  @Test
  public void testOlderServer() {
    CovarianceAggregationFunction function = create(false);
    double value = 1700000000001.0;
    ByteBuffer olderPayload = ByteBuffer.allocate(3 * Double.BYTES + Long.BYTES);
    olderPayload.putDouble(3 * value).putDouble(3 * value).putDouble(value * value + value * value + value * value)
        .putLong(3L).flip();
    CustomObject olderResult = new CustomObject(32, olderPayload);
    CovarianceTuple row = tupleOf(new double[]{value, value});

    CovarianceTuple olderFirst = function.deserializeIntermediateResult(olderResult);
    olderFirst.apply(row);
    olderPayload.rewind();
    CovarianceTuple olderLast = tupleOf();
    olderLast.apply(row);
    olderLast.apply(function.deserializeIntermediateResult(olderResult));
    for (CovarianceTuple tuple : List.of(olderFirst, olderLast)) {
      double sum = tuple.getSumX();
      assertEquals(function.extractFinalResult(tuple), tuple.getSumXY() / 4 - sum * sum / 16);
      assertEquals(function.extractFinalResult(tuple), 0.0);
      // The next reader must not take the averages and the co-moment for those of all rows
      byte[] bytes = function.serializeIntermediateResult(tuple).getBytes();
      assertEquals(bytes.length, 3 * Double.BYTES + Long.BYTES);
      assertEquals(CovarianceTuple.fromBytes(bytes).getPopulationCovariance(), 0.0);
    }
  }

  /// A row with a value that is not finite has no covariance, wherever the row is.
  @Test
  public void testNonFiniteValues() {
    double[] finite = {2.0, 3.0};
    for (double value : new double[]{Double.NaN, Double.POSITIVE_INFINITY}) {
      double[] row = {value, 1.0};
      assertEquals(tupleOf(row).getPopulationCovariance(), Double.NaN);
      assertEquals(tupleOf(row, finite).getPopulationCovariance(), Double.NaN);
      assertEquals(tupleOf(finite, row).getPopulationCovariance(), Double.NaN);
    }
  }
}
