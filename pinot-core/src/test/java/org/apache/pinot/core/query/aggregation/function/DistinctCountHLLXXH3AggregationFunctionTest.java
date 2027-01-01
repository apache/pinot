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

import com.clearspring.analytics.stream.cardinality.HyperLogLog;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;


/// Register-level tests for raw, dictionary and intermediate-state inputs to DISTINCTCOUNTHLLXXH3_128.
public class DistinctCountHLLXXH3AggregationFunctionTest {
  private static final ExpressionContext COLUMN = ExpressionContext.forIdentifier("col");
  private static final int LOG2M = 12;
  private static final List<ExpressionContext> ARGUMENTS =
      List.of(COLUMN, ExpressionContext.forLiteral(Literal.intValue(LOG2M)));
  private static final DistinctCountHLLXXH3AggregationFunction FUNCTION =
      new DistinctCountHLLXXH3AggregationFunction(ARGUMENTS, true);

  @DataProvider
  public Object[][] encodings() {
    return new Object[][]{{DataType.STRING, false}, {DataType.STRING, true}, {DataType.BYTES, false},
        {DataType.BYTES, true}};
  }

  @Test(dataProvider = "encodings")
  public void testRawAndDictionarySketches(DataType type, boolean encoded)
      throws IOException {
    String[] unique = {"", "🍎déjà", "長".repeat(4096), "null placeholder"};
    byte[][] bytes = new byte[unique.length][];
    for (int i = 0; i < unique.length; i++) {
      bytes[i] = unique[i].getBytes(StandardCharsets.UTF_8);
    }
    if (type == DataType.BYTES) {
      bytes[1] = new byte[]{0, (byte) 0xff, 0, (byte) 0x80};
    }
    int[] ids = {2, 1, 2, 3, 0};
    Dictionary dictionary = mock(Dictionary.class);
    when(dictionary.length()).thenReturn(unique.length);
    when(dictionary.getValueType()).thenReturn(type);
    for (int i = 0; i < bytes.length; i++) {
      when(dictionary.getStringValue(i)).thenReturn(unique[i]);
      when(dictionary.getBytesValue(i)).thenReturn(bytes[i]);
    }

    BlockValSet values = mock(BlockValSet.class);
    when(values.isSingleValue()).thenReturn(true);
    when(values.getValueType()).thenReturn(type);
    when(values.isDictionaryEncoded()).thenReturn(encoded);
    when(values.getDictionary()).thenReturn(dictionary);
    when(values.getNullBitmap()).thenReturn(RoaringBitmap.bitmapOf(3));
    when(values.getDictionaryIdsSV()).thenReturn(ids);
    when(values.getStringValuesSV()).thenReturn(new String[]{unique[2], unique[1], unique[2], null, unique[0]});
    when(values.getBytesValuesSV()).thenReturn(new byte[][]{bytes[2], bytes[1], bytes[2], null, bytes[0]});

    Map<ExpressionContext, BlockValSet> blocks = Map.of(COLUMN, values);
    AggregationResultHolder all = FUNCTION.createAggregationResultHolder();
    FUNCTION.aggregate(ids.length, all, blocks);
    assertSketch(FUNCTION.extractAggregationResult(all), bytes[0], bytes[1], bytes[2]);
    if (encoded) {
      for (int id : List.of(0, 1, 2)) {
        if (type == DataType.STRING) {
          verify(dictionary).getStringValue(id);
        } else {
          verify(dictionary).getBytesValue(id);
        }
      }
      verify(dictionary, never()).getStringValue(3);
      verify(dictionary, never()).getBytesValue(3);
    } else {
      verify(values, never()).getDictionaryIdsSV();
    }

    GroupByResultHolder groups = FUNCTION.createGroupByResultHolder(3, 3);
    FUNCTION.aggregateGroupBySV(ids.length, new int[]{0, 1, 0, 2, 1}, groups, blocks);
    assertSketch(FUNCTION.extractGroupByResult(groups, 0), bytes[2]);
    assertSketch(FUNCTION.extractGroupByResult(groups, 1), bytes[0], bytes[1]);
    assertSketch(FUNCTION.extractGroupByResult(groups, 2));

    groups = FUNCTION.createGroupByResultHolder(3, 3);
    FUNCTION.aggregateGroupByMV(ids.length, new int[][]{{0, 1}, {1}, {0}, {2}, {0, 1}}, groups, blocks);
    assertSketch(FUNCTION.extractGroupByResult(groups, 0), bytes[0], bytes[2]);
    assertSketch(FUNCTION.extractGroupByResult(groups, 1), bytes[0], bytes[1], bytes[2]);
    assertSketch(FUNCTION.extractGroupByResult(groups, 2));

    DataSource source = mock(DataSource.class);
    when(source.getDictionary()).thenReturn(dictionary);
    assertSketch((HyperLogLog) AggregationFunctionUtils.getAggregationResult(FUNCTION, source, ids.length,
        "AGGREGATE_NO_SCAN"), bytes);
  }

  @Test
  public void testOpaqueSerializedSketchAndIntermediateMerge()
      throws IOException {
    HyperLogLog legacy = new HyperLogLog(LOG2M);
    for (int i = 0; i < 100; i++) {
      legacy.offer(i);
    }
    byte[] legacyBytes = legacy.getBytes();
    BlockValSet values = mock(BlockValSet.class);
    when(values.isSingleValue()).thenReturn(true);
    when(values.getValueType()).thenReturn(DataType.BYTES);
    when(values.getBytesValuesSV()).thenReturn(new byte[][]{legacyBytes, legacyBytes});
    AggregationResultHolder holder = FUNCTION.createAggregationResultHolder();
    FUNCTION.aggregate(2, holder, Map.of(COLUMN, values));

    HyperLogLog result = FUNCTION.extractAggregationResult(holder);
    assertSketch(result, legacyBytes);
    assertFalse(FUNCTION.canUseStarTree(Map.of()));
    AggregationFunction.SerializedResult serialized = FUNCTION.serializeIntermediateResult(result);
    HyperLogLog partial = FUNCTION.deserializeIntermediateResult(
        new CustomObject(serialized.getType(), ByteBuffer.wrap(serialized.getBytes())));
    byte[] extra = {(byte) 0x80, 0x00};
    when(values.getBytesValuesSV()).thenReturn(new byte[][]{extra});
    AggregationResultHolder other = FUNCTION.createAggregationResultHolder();
    FUNCTION.aggregate(1, other, Map.of(COLUMN, values));
    assertSketch(FUNCTION.merge(partial, FUNCTION.extractAggregationResult(other)), legacyBytes, extra);
  }

  @Test
  public void testLargeRankDoesNotSpillIntoAdjacentRegister()
      throws IOException {
    HyperLogLog sketch = new HyperLogLog(LOG2M);
    // Register index 0, with ranks 31 and 32. Neither fits a positive (1 << rank) in stream-lib.
    FUNCTION.offerHashed(sketch, 1L << (Long.SIZE - LOG2M - 31));
    FUNCTION.offerHashed(sketch, 1L << (Long.SIZE - LOG2M - 32));
    HyperLogLog expected = new HyperLogLog(LOG2M);
    expected.offerHashed(1L << (Long.SIZE - LOG2M - 30));
    assertEquals(sketch.getBytes(), expected.getBytes());
  }

  @Test
  public void testRank31KeepsPositiveWeightInEveryBucket() {
    int precision = 4;
    int buckets = 1 << precision;
    DistinctCountHLLXXH3AggregationFunction function = new DistinctCountHLLXXH3AggregationFunction(
        List.of(COLUMN, ExpressionContext.forLiteral(Literal.intValue(precision))), true);
    HyperLogLog sketch = new HyperLogLog(precision);
    for (long i = 0; i < buckets; i++) {
      long bucketBits = i << (Long.SIZE - precision);
      function.offerHashed(sketch, bucketBits | (1L << (Long.SIZE - precision - 31)));
    }
    // HLL's alpha for 16 buckets is 0.673. All 16 capped registers have the same weight, 2^-30.
    assertEquals(sketch.cardinality(), Math.round(0.673 * buckets * (1L << 30)));
  }

  @Test
  public void testEmptyAndLegacyNullHandling()
      throws IOException {
    BlockValSet values = mock(BlockValSet.class);
    when(values.isSingleValue()).thenReturn(true);
    when(values.getValueType()).thenReturn(DataType.STRING);
    when(values.getStringValuesSV()).thenReturn(new String[]{"placeholder"});
    when(values.getNullBitmap()).thenReturn(RoaringBitmap.bitmapOf(0));
    Map<ExpressionContext, BlockValSet> blocks = Map.of(COLUMN, values);
    AggregationResultHolder allNull = FUNCTION.createAggregationResultHolder();
    FUNCTION.aggregate(1, allNull, blocks);
    assertSketch(FUNCTION.extractAggregationResult(allNull));
    FUNCTION.aggregate(0, allNull, blocks);
    assertSketch(FUNCTION.extractAggregationResult(allNull));

    DistinctCountHLLXXH3AggregationFunction legacy = new DistinctCountHLLXXH3AggregationFunction(ARGUMENTS, false);
    AggregationResultHolder withDefault = legacy.createAggregationResultHolder();
    legacy.aggregate(1, withDefault, blocks);
    assertSketch(legacy.extractAggregationResult(withDefault), "placeholder".getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testUnsupportedInputs() {
    BlockValSet values = mock(BlockValSet.class);
    when(values.isSingleValue()).thenReturn(true);
    when(values.getValueType()).thenReturn(DataType.INT);
    Map<ExpressionContext, BlockValSet> blocks = Map.of(COLUMN, values);
    expectThrows(IllegalArgumentException.class, () -> FUNCTION.aggregate(1, FUNCTION.createAggregationResultHolder(),
        blocks));
    when(values.getValueType()).thenReturn(DataType.STRING);
    when(values.isSingleValue()).thenReturn(false);
    expectThrows(IllegalArgumentException.class, () -> FUNCTION.aggregate(1, FUNCTION.createAggregationResultHolder(),
        blocks));
  }

  private static void assertSketch(HyperLogLog actual, byte[]... values)
      throws IOException {
    HyperLogLog expected = new HyperLogLog(LOG2M);
    for (byte[] value : values) {
      // Pinot encodes the XXH3-128 digest in big-endian order, high half first.
      long lowBits = ByteBuffer.wrap(HashUtils.hashXXH128(value)).getLong(Long.BYTES);
      expected.offerHashed(lowBits | (1L << (Long.SIZE - LOG2M - 30)));
    }
    assertEquals(actual.getBytes(), expected.getBytes());
  }
}
