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
import com.dynatrace.hash4j.hashing.Hasher128;
import com.dynatrace.hash4j.hashing.Hashing;
import com.google.common.base.Preconditions;
import java.util.List;
import java.util.Map;
import java.util.function.IntToLongFunction;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.Utf8Utils;


/// `SELECT DISTINCTCOUNTHLLXXH3_128(payload, 12) FROM events` estimates cardinality of single-valued STRING
/// or BYTES inputs. Omit the second argument to use the default HLL precision. Strings are encoded as UTF-8.
/// Each value contributes the low 64 bits of its seed-zero XXH3-128 fingerprint to the sketch.
/// Unlike `DISTINCTCOUNTHLL`, this function always treats BYTES as opaque values, even when they contain
/// serialized sketches. Both dictionary and raw segments use the same hash.
/// The function is immutable; each query operator owns its result holders.
public final class DistinctCountHLLXXH3AggregationFunction extends DistinctCountHLLAggregationFunction {
  private static final Hasher128 HASHER = Hashing.xxh3_128();
  private static final int MAX_RANK = 30;
  private final long _rankCapMask;

  public DistinctCountHLLXXH3AggregationFunction(List<ExpressionContext> arguments, boolean nullHandlingEnabled) {
    super(arguments, nullHandlingEnabled);
    _rankCapMask = 1L << (Long.SIZE - _log2m - MAX_RANK);
  }

  @Override
  public AggregationFunctionType getType() {
    return AggregationFunctionType.DISTINCTCOUNTHLLXXH3128;
  }

  @Override
  public boolean canUseStarTree(Map<String, Object> functionParameters) {
    return false;
  }

  @Override
  public void aggregate(int length, AggregationResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet values = blockValSetMap.get(_expression);
    DataType type = checkInput(values);
    if (values.isDictionaryEncoded() && values.getDictionary() != null) {
      super.aggregateSV(length, holder, values, type);
      return;
    }

    IntToLongFunction hashes = rawHashes(values, type);
    forEachNotNull(length, values, (from, to) -> {
      HyperLogLog sketch = getHyperLogLog(holder);
      for (int i = from; i < to; i++) {
        offerHashed(sketch, hashes.applyAsLong(i));
      }
    });
  }

  @Override
  public void aggregateGroupBySV(int length, int[] groupKeys, GroupByResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet values = blockValSetMap.get(_expression);
    DataType type = checkInput(values);
    if (values.isDictionaryEncoded() && values.getDictionary() != null) {
      super.aggregateSVGroupBySV(length, groupKeys, holder, values, type);
      return;
    }

    IntToLongFunction hashes = rawHashes(values, type);
    forEachNotNull(length, values, (from, to) -> {
      for (int i = from; i < to; i++) {
        offerHashed(getHyperLogLog(holder, groupKeys[i]), hashes.applyAsLong(i));
      }
    });
  }

  @Override
  public void aggregateGroupByMV(int length, int[][] groupKeys, GroupByResultHolder holder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet values = blockValSetMap.get(_expression);
    DataType type = checkInput(values);
    if (values.isDictionaryEncoded() && values.getDictionary() != null) {
      super.aggregateSVGroupByMV(length, groupKeys, holder, values, type);
      return;
    }

    IntToLongFunction hashes = rawHashes(values, type);
    forEachNotNull(length, values, (from, to) -> {
      for (int i = from; i < to; i++) {
        long hash = hashes.applyAsLong(i);
        for (int groupKey : groupKeys[i]) {
          offerHashed(getHyperLogLog(holder, groupKey), hash);
        }
      }
    });
  }

  private static DataType checkInput(BlockValSet values) {
    DataType type = values.getValueType();
    Preconditions.checkArgument(values.isSingleValue() && (type == DataType.STRING || type == DataType.BYTES),
        "DISTINCTCOUNTHLLXXH3_128 requires a single-valued STRING or BYTES input");
    return type;
  }

  private static IntToLongFunction rawHashes(BlockValSet values, DataType type) {
    if (type == DataType.STRING) {
      String[] strings = values.getStringValuesSV();
      return i -> hash(Utf8Utils.encode(strings[i]));
    }
    byte[][] bytes = values.getBytesValuesSV();
    return i -> hash(bytes[i]);
  }

  private static long hash(byte[] bytes) {
    return HASHER.hashBytesTo128Bits(bytes).getLeastSignificantBits();
  }

  /// In stream-lib 2.9.8, [HyperLogLog#cardinality()] evaluates each weight as `1.0 / (1 << rank)`,
  /// so rank 31 would contribute a negative weight. Larger ranks can overflow the five-bit field in
  /// [com.clearspring.analytics.stream.cardinality.RegisterSet#updateIfGreater(int, int)]. Setting the 30th
  /// suffix bit preserves the bucket and all ranks below 30 in [HyperLogLog#offerHashed(long)].
  void offerHashed(HyperLogLog sketch, long hash) {
    sketch.offerHashed(hash | _rankCapMask);
  }

  @Override
  protected void offerDictionaryValue(HyperLogLog sketch, Dictionary dictionary, int dictId) {
    // Match the logical string value returned by the raw reader even when a dictionary normalizes malformed UTF-8.
    byte[] bytes = dictionary.getValueType() == DataType.STRING
        ? Utf8Utils.encode(dictionary.getStringValue(dictId))
        : dictionary.getBytesValue(dictId);
    offerHashed(sketch, hash(bytes));
  }

  /// Builds the no-scan result when the query plan can consume every dictionary entry.
  HyperLogLog extractDictionaryResult(Dictionary dictionary, String explainPlanName) {
    DataType type = dictionary.getValueType();
    Preconditions.checkArgument(type == DataType.STRING || type == DataType.BYTES,
        "DISTINCTCOUNTHLLXXH3_128 requires a STRING or BYTES dictionary");
    HyperLogLog sketch = new HyperLogLog(_log2m);
    int size = dictionary.length();
    for (int i = 0; i < size; i++) {
      QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
      offerDictionaryValue(sketch, dictionary, i);
    }
    return sketch;
  }
}
