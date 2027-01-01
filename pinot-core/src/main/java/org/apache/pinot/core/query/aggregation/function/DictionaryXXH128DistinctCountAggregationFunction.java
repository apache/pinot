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

import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.objects.ObjectOpenHashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.scalar.HashFunctions;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.Utf8Utils;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.RoaringBitmap;


/// Segment-local implementation of a distinct count over XXH3-128 fingerprints. It accumulates dictionary IDs
/// and hashes the referenced values when producing a partial result. The result name and byte-set wire format
/// agree with the original scalar plan, so other segments can execute that plan independently.
/// The function is immutable; each result holder owns its dictionary-ID bitmap.
public final class DictionaryXXH128DistinctCountAggregationFunction extends DistinctCountAggregationFunction {
  private final String _resultColumnName;

  public DictionaryXXH128DistinctCountAggregationFunction(ExpressionContext column,
      DistinctCountAggregationFunction original) {
    super(column, AggregationFunctionType.DISTINCTCOUNT, original._nullHandlingEnabled);
    _resultColumnName = original.getResultColumnName();
  }

  @Override
  public String getResultColumnName() {
    return _resultColumnName;
  }

  @Override
  public String toExplainString() {
    return "distinctCountXXH128Dictionary(" + _expression + ")";
  }

  @Override
  public boolean canUseStarTree(Map<String, Object> functionParameters) {
    // Stored DISTINCTCOUNT(column) cells hold original values, which cannot be merged with fingerprint sets.
    return false;
  }

  @Override
  public void aggregate(int length, AggregationResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    svAggregate(dictionaryBlock(blockValSetMap), length, holder);
  }

  @Override
  public void aggregateGroupBySV(int length, int[] groupKeys, GroupByResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    svAggregateGroupBySV(dictionaryBlock(blockValSetMap), length, groupKeys, holder);
  }

  @Override
  public void aggregateGroupByMV(int length, int[][] groupKeys, GroupByResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    svAggregateGroupByMV(dictionaryBlock(blockValSetMap), length, groupKeys, holder);
  }

  private BlockValSet dictionaryBlock(Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet block = blockValSetMap.get(_expression);
    // A raw value set from the inherited aggregator would violate the fingerprint wire contract.
    Preconditions.checkState(block.isSingleValue() && block.isDictionaryEncoded() && block.getDictionary() != null,
        "Expected a dictionary-encoded, single-valued input for %s", _expression);
    return block;
  }

  @Override
  protected Set<ByteArray> convertToValueSet(Dictionary dictionary, RoaringBitmap dictIds) {
    return fingerprints(dictionary, dictIds, _resultColumnName);
  }

  Set<ByteArray> extractDictionaryResult(Dictionary dictionary, String explainPlanName) {
    return fingerprints(dictionary, null, explainPlanName);
  }

  /// Matches the scalar's logical STRING-to-UTF-8 conversion, including dictionary implementations that normalize
  /// malformed input bytes when decoding strings. BYTES inputs retain their original representation.
  private static byte[] getXXH128Input(Dictionary dictionary, int dictId) {
    return dictionary.getValueType() == DataType.STRING
        ? Utf8Utils.encode(dictionary.getStringValue(dictId))
        : dictionary.getBytesValue(dictId);
  }

  private static Set<ByteArray> fingerprints(Dictionary dictionary, @Nullable RoaringBitmap dictIds, String scope) {
    DataType type = dictionary.getValueType();
    Preconditions.checkState(type == DataType.STRING || type == DataType.BYTES,
        "Expected a STRING or BYTES dictionary, got %s", type);
    int count = dictIds == null ? dictionary.length() : dictIds.getCardinality();
    IntIterator iterator = dictIds == null ? null : dictIds.getIntIterator();
    Set<ByteArray> result = new ObjectOpenHashSet<>(count);
    for (int i = 0; i < count; i++) {
      QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, scope);
      int dictId = iterator == null ? i : iterator.next();
      result.add(new ByteArray(HashFunctions.xxh3Hash128(getXXH128Input(dictionary, dictId))));
    }
    return result;
  }
}
