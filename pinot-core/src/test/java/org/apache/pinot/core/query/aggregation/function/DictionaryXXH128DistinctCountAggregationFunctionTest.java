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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.function.scalar.HashFunctions;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.SyntheticBlockValSets;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction.SerializedResult;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.core.startree.StarTreeUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.startree.AggregationFunctionColumnPair;
import org.apache.pinot.segment.spi.index.startree.AggregationSpec;
import org.apache.pinot.segment.spi.index.startree.StarTreeV2Metadata;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.Utf8Utils;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;


public class DictionaryXXH128DistinctCountAggregationFunctionTest {
  private static final ExpressionContext COLUMN = ExpressionContext.forIdentifier("payload");
  private static final ExpressionContext TEXT_HASH = RequestContextUtils.getExpression("xxh3_128(toUtf8(payload))");
  private static final ExpressionContext BYTES_HASH = RequestContextUtils.getExpression("xxh3_128(payload)");

  @Test
  public void testFilteredDictionaryAndScalarPartialMerge() {
    DistinctCountAggregationFunction scalar = new DistinctCountAggregationFunction(List.of(TEXT_HASH), true);
    DictionaryXXH128DistinctCountAggregationFunction direct =
        new DictionaryXXH128DistinctCountAggregationFunction(COLUMN, scalar);
    assertEquals(direct.getType(), AggregationFunctionType.DISTINCTCOUNT);
    assertEquals(direct.getInputExpressions(), List.of(COLUMN));
    assertEquals(direct.getResultColumnName(), scalar.getResultColumnName());
    assertEquals(direct.getFinalResultColumnType(), scalar.getFinalResultColumnType());

    String large = "長".repeat(40000) + "\0🙂";
    Dictionary dictionary = mock(Dictionary.class);
    when(dictionary.getValueType()).thenReturn(DataType.STRING);
    when(dictionary.length()).thenReturn(3);
    when(dictionary.getStringValue(0)).thenReturn(large);
    // Simulate an implementation whose logical string normalizes malformed stored UTF-8.
    when(dictionary.getStringValue(1)).thenReturn("�");
    when(dictionary.getBytesValue(1)).thenReturn(new byte[]{(byte) 0xff});
    when(dictionary.getStringValue(2)).thenReturn("");
    BlockValSet block = dictBlock(dictionary, new int[]{1, 0, 0, 2}, RoaringBitmap.bitmapOf(3));
    AggregationResultHolder local = direct.createAggregationResultHolder();
    direct.aggregate(4, local, Map.of(COLUMN, block));
    verify(dictionary, never()).getStringValue(0);
    Set<?> state = direct.extractAggregationResult(local);
    assertEquals(state, Set.of(hash(Utf8Utils.encode(large)), hash(Utf8Utils.encode("�"))));
    verify(dictionary).getStringValue(0);
    verify(dictionary, never()).getStringValue(2);
    verify(dictionary, never()).getBytesValue(1);

    SerializedResult wire = direct.serializeIntermediateResult(state);
    assertEquals(wire.getType(), 19); // BYTES_SET
    Set<?> restored = scalar.deserializeIntermediateResult(new CustomObject(wire.getType(),
        ByteBuffer.wrap(wire.getBytes())));
    AggregationResultHolder raw = scalar.createAggregationResultHolder();
    BlockValSet hashes = SyntheticBlockValSets.Bytes.create(null,
        new byte[][]{HashFunctions.xxh3Hash128(Utf8Utils.encode(large)), HashFunctions.xxh3Hash128(new byte[0])});
    scalar.aggregate(2, raw, Map.of(TEXT_HASH, hashes));
    assertEquals(scalar.extractFinalResult(scalar.merge(restored, scalar.extractAggregationResult(raw))),
        Integer.valueOf(3));

    DataSource ds = mock(DataSource.class);
    when(ds.getDictionary()).thenReturn(dictionary);
    assertEquals(AggregationFunctionUtils.getAggregationResult(direct, ds, 4, "AGGREGATE_NO_SCAN"),
        Set.of(hash(Utf8Utils.encode(large)), hash(Utf8Utils.encode("�")), hash(new byte[0])));
  }

  @Test
  public void testGroupedBytesAndNullModes() {
    byte[] a = {0, (byte) 0xff};
    byte[] b = {(byte) 0x80};
    Dictionary dictionary = mock(Dictionary.class);
    when(dictionary.getValueType()).thenReturn(DataType.BYTES);
    when(dictionary.getBytesValue(0)).thenReturn(a);
    when(dictionary.getBytesValue(1)).thenReturn(b);
    BlockValSet block = dictBlock(dictionary, new int[]{0, 1, 0}, RoaringBitmap.bitmapOf(2));
    for (boolean nulls : List.of(true, false)) {
      DistinctCountAggregationFunction scalar = new DistinctCountAggregationFunction(List.of(BYTES_HASH), nulls);
      DictionaryXXH128DistinctCountAggregationFunction direct =
          new DictionaryXXH128DistinctCountAggregationFunction(COLUMN, scalar);
      GroupByResultHolder sv = direct.createGroupByResultHolder(3, 3);
      direct.aggregateGroupBySV(3, new int[]{0, 0, 2}, sv, Map.of(COLUMN, block));
      assertEquals(direct.extractGroupByResult(sv, 0), Set.of(hash(a), hash(b)));
      assertEquals(direct.extractFinalResult(direct.extractGroupByResult(sv, 2)), Integer.valueOf(nulls ? 0 : 1));
      GroupByResultHolder mv = direct.createGroupByResultHolder(3, 3);
      direct.aggregateGroupByMV(3, new int[][]{{0, 1}, {1, 2}, {0, 2}}, mv, Map.of(COLUMN, block));
      assertEquals(direct.extractGroupByResult(mv, 0), Set.of(hash(a)));
      assertEquals(direct.extractGroupByResult(mv, 1), Set.of(hash(a), hash(b)));
      assertEquals(direct.extractGroupByResult(mv, 2), nulls ? Set.of(hash(b)) : Set.of(hash(a), hash(b)));
    }
  }

  @Test
  public void testOrdinaryDistinctStarTreeCannotServeFingerprints() {
    DictionaryXXH128DistinctCountAggregationFunction direct = new DictionaryXXH128DistinctCountAggregationFunction(
        COLUMN, new DistinctCountAggregationFunction(List.of(BYTES_HASH), true));
    AggregationFunctionColumnPair pair = AggregationFunctionUtils.getStoredFunctionColumnPair(direct, true);
    StarTreeV2Metadata metadata = mock(StarTreeV2Metadata.class);
    AggregationSpec spec = mock(AggregationSpec.class);
    when(metadata.getAggregationSpecs()).thenReturn(new TreeMap<>(Map.of(pair, spec)));
    assertFalse(StarTreeUtils.isFitForStarTree(metadata, List.of(Pair.of(direct, pair)), null, Set.of()));
  }

  private static BlockValSet dictBlock(Dictionary dictionary, int[] ids, RoaringBitmap nullBitmap) {
    DataType type = dictionary.getValueType();
    BlockValSet block = mock(BlockValSet.class);
    when(block.getValueType()).thenReturn(type);
    when(block.isSingleValue()).thenReturn(true);
    when(block.isDictionaryEncoded()).thenReturn(true);
    when(block.getDictionary()).thenReturn(dictionary);
    when(block.getDictionaryIdsSV()).thenReturn(ids);
    when(block.getNullBitmap()).thenReturn(nullBitmap);
    return block;
  }

  private static ByteArray hash(byte[] bytes) {
    return new ByteArray(HashFunctions.xxh3Hash128(bytes));
  }
}
