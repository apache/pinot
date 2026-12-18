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
import com.google.common.base.Preconditions;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.ObjectAggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.ObjectGroupByResultHolder;
import org.apache.pinot.segment.local.utils.ObjectSerDeUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.CommonConstants;
import org.roaringbitmap.RoaringBitmap;


public class DistinctCountHLLAggregationFunction extends BaseSingleInputAggregationFunction<HyperLogLog, Long> {
  private static final int HYPER_LOG_LOG_TYPE = 6;

  protected final int _log2m;

  public DistinctCountHLLAggregationFunction(List<ExpressionContext> arguments, boolean nullHandlingEnabled) {
    super(arguments.get(0), nullHandlingEnabled);
    int numExpressions = arguments.size();
    // This function expects 1 or 2 arguments.
    Preconditions.checkArgument(numExpressions <= 2, "DistinctCountHLL expects 1 or 2 arguments, got: %s",
        numExpressions);
    if (numExpressions == 2) {
      _log2m = arguments.get(1).getLiteral().getIntValue();
    } else {
      _log2m = CommonConstants.Helix.DEFAULT_HYPERLOGLOG_LOG2M;
    }
  }

  public int getLog2m() {
    return _log2m;
  }

  @Override
  public AggregationFunctionType getType() {
    return AggregationFunctionType.DISTINCTCOUNTHLL;
  }

  @Override
  public AggregationResultHolder createAggregationResultHolder() {
    return new ObjectAggregationResultHolder();
  }

  @Override
  public GroupByResultHolder createGroupByResultHolder(int initialCapacity, int maxCapacity) {
    return new ObjectGroupByResultHolder(initialCapacity, maxCapacity);
  }

  @Override
  public void aggregate(int length, AggregationResultHolder aggregationResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet blockValSet = blockValSetMap.get(_expression);

    DataType dataType = blockValSet.getValueType();
    boolean singleValue = blockValSet.isSingleValue();
    if (dataType == DataType.BYTES && singleValue) {
      // Logical BYTES is a serialized HyperLogLog and always uses the single-value representation.
      byte[][] bytesValues = blockValSet.getBytesValuesSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        try {
          int i = from;
          HyperLogLog hyperLogLog = aggregationResultHolder.getResult();
          if (hyperLogLog == null) {
            if (i == to) {
              return;
            }
            // The first HyperLogLog read becomes the accumulator instead of being merged into a fresh one
            hyperLogLog = ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(bytesValues[i++]);
            aggregationResultHolder.setValue(hyperLogLog);
          }
          for (; i < to; i++) {
            hyperLogLog.addAll(ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(bytesValues[i]));
          }
        } catch (Exception e) {
          throw new RuntimeException("Caught exception while merging HyperLogLogs", e);
        }
      });
      return;
    }

    DataType storedType = dataType.getStoredType();
    if (singleValue) {
      aggregateSV(length, aggregationResultHolder, blockValSet, storedType);
    } else {
      aggregateMV(length, aggregationResultHolder, blockValSet, storedType);
    }
  }

  protected void aggregateSV(int length, AggregationResultHolder aggregationResultHolder, BlockValSet blockValSet,
      DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a BitSet for deduplication.
    // BitSet gives O(1) insertion with no container-switching overhead (unlike RoaringBitmap), and uses
    // dictSize/8 bytes of memory (e.g. 128 KB for a 1M-entry dictionary).
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[] dictIds = blockValSet.getDictionaryIdsSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        BitSet bitSet = getDictIdBitSet(aggregationResultHolder, dictionary);
        for (int i = from; i < to; i++) {
          bitSet.set(dictIds[i]);
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[] intValues = blockValSet.getIntValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(intValues[i]);
          }
        });
        break;
      case LONG:
        long[] longValues = blockValSet.getLongValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(longValues[i]);
          }
        });
        break;
      case FLOAT:
        float[] floatValues = blockValSet.getFloatValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(floatValues[i]);
          }
        });
        break;
      case DOUBLE:
        double[] doubleValues = blockValSet.getDoubleValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(doubleValues[i]);
          }
        });
        break;
      case STRING:
        String[] stringValues = blockValSet.getStringValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(stringValues[i]);
          }
        });
        break;
      case BYTES:
        byte[][] bytesValues = blockValSet.getBytesValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            hyperLogLog.offer(bytesValues[i]);
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  protected void aggregateMV(int length, AggregationResultHolder aggregationResultHolder, BlockValSet blockValSet,
      DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a BitSet for deduplication.
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[][] dictIds = blockValSet.getDictionaryIdsMV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        BitSet bitSet = getDictIdBitSet(aggregationResultHolder, dictionary);
        for (int i = from; i < to; i++) {
          for (int dictId : dictIds[i]) {
            bitSet.set(dictId);
          }
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[][] intValuesArray = blockValSet.getIntValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (int value : intValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case LONG:
        long[][] longValuesArray = blockValSet.getLongValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (long value : longValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case FLOAT:
        float[][] floatValuesArray = blockValSet.getFloatValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (float value : floatValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case DOUBLE:
        double[][] doubleValuesArray = blockValSet.getDoubleValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (double value : doubleValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case STRING:
        String[][] stringValuesArray = blockValSet.getStringValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (String value : stringValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case BYTES:
        byte[][][] bytesValuesArray = blockValSet.getBytesValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          HyperLogLog hyperLogLog = getHyperLogLog(aggregationResultHolder);
          for (int i = from; i < to; i++) {
            for (byte[] value : bytesValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  @Override
  public void aggregateGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet blockValSet = blockValSetMap.get(_expression);

    DataType dataType = blockValSet.getValueType();
    boolean singleValue = blockValSet.isSingleValue();
    if (dataType == DataType.BYTES && singleValue) {
      // Logical BYTES is a serialized HyperLogLog and always uses the single-value representation.
      byte[][] bytesValues = blockValSet.getBytesValuesSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        try {
          for (int i = from; i < to; i++) {
            HyperLogLog value = ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(bytesValues[i]);
            int groupKey = groupKeyArray[i];
            HyperLogLog hyperLogLog = groupByResultHolder.getResult(groupKey);
            if (hyperLogLog != null) {
              hyperLogLog.addAll(value);
            } else {
              groupByResultHolder.setValueForKey(groupKey, value);
            }
          }
        } catch (Exception e) {
          throw new RuntimeException("Caught exception while merging HyperLogLogs", e);
        }
      });
      return;
    }

    DataType storedType = dataType.getStoredType();
    if (singleValue) {
      aggregateSVGroupBySV(length, groupKeyArray, groupByResultHolder, blockValSet, storedType);
    } else {
      aggregateMVGroupBySV(length, groupKeyArray, groupByResultHolder, blockValSet, storedType);
    }
  }

  protected void aggregateSVGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      BlockValSet blockValSet, DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a RoaringBitmap for deduplication.
    // RoaringBitmap is used (not BitSet) because it is sparse: memory scales with the number of distinct dict IDs
    // seen per group, not with the full dictionary size. This avoids OOM when many groups each see few distinct values
    // (contrast with the non-group-by path, which uses a single BitSet across the entire dictionary).
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[] dictIds = blockValSet.getDictionaryIdsSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        for (int i = from; i < to; i++) {
          getDictIdBitmap(groupByResultHolder, groupKeyArray[i], dictionary).add(dictIds[i]);
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[] intValues = blockValSet.getIntValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(intValues[i]);
          }
        });
        break;
      case LONG:
        long[] longValues = blockValSet.getLongValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(longValues[i]);
          }
        });
        break;
      case FLOAT:
        float[] floatValues = blockValSet.getFloatValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(floatValues[i]);
          }
        });
        break;
      case DOUBLE:
        double[] doubleValues = blockValSet.getDoubleValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(doubleValues[i]);
          }
        });
        break;
      case STRING:
        String[] stringValues = blockValSet.getStringValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(stringValues[i]);
          }
        });
        break;
      case BYTES:
        byte[][] bytesValues = blockValSet.getBytesValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            getHyperLogLog(groupByResultHolder, groupKeyArray[i]).offer(bytesValues[i]);
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  protected void aggregateMVGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      BlockValSet blockValSet, DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a RoaringBitmap (see aggregateSVGroupBySV).
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[][] dictIds = blockValSet.getDictionaryIdsMV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        for (int i = from; i < to; i++) {
          getDictIdBitmap(groupByResultHolder, groupKeyArray[i], dictionary).add(dictIds[i]);
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[][] intValuesArray = blockValSet.getIntValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (int value : intValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case LONG:
        long[][] longValuesArray = blockValSet.getLongValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (long value : longValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case FLOAT:
        float[][] floatValuesArray = blockValSet.getFloatValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (float value : floatValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case DOUBLE:
        double[][] doubleValuesArray = blockValSet.getDoubleValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (double value : doubleValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case STRING:
        String[][] stringValuesArray = blockValSet.getStringValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (String value : stringValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      case BYTES:
        byte[][][] bytesValuesArray = blockValSet.getBytesValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKeyArray[i]);
            for (byte[] value : bytesValuesArray[i]) {
              hyperLogLog.offer(value);
            }
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  @Override
  public void aggregateGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet blockValSet = blockValSetMap.get(_expression);

    DataType dataType = blockValSet.getValueType();
    boolean singleValue = blockValSet.isSingleValue();
    if (dataType == DataType.BYTES && singleValue) {
      // Logical BYTES is a serialized HyperLogLog and always uses the single-value representation.
      byte[][] bytesValues = blockValSet.getBytesValuesSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        try {
          for (int i = from; i < to; i++) {
            HyperLogLog value = ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(bytesValues[i]);
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = groupByResultHolder.getResult(groupKey);
              if (hyperLogLog != null) {
                hyperLogLog.addAll(value);
              } else {
                // Create a new HyperLogLog for the group
                groupByResultHolder.setValueForKey(groupKey,
                    ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(bytesValues[i]));
              }
            }
          }
        } catch (Exception e) {
          throw new RuntimeException("Caught exception while merging HyperLogLogs", e);
        }
      });
      return;
    }

    DataType storedType = dataType.getStoredType();
    if (singleValue) {
      aggregateSVGroupByMV(length, groupKeysArray, groupByResultHolder, blockValSet, storedType);
    } else {
      aggregateMVGroupByMV(length, groupKeysArray, groupByResultHolder, blockValSet, storedType);
    }
  }

  protected void aggregateSVGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      BlockValSet blockValSet, DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a RoaringBitmap (see aggregateSVGroupBySV).
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[] dictIds = blockValSet.getDictionaryIdsSV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        for (int i = from; i < to; i++) {
          int dictId = dictIds[i];
          for (int groupKey : groupKeysArray[i]) {
            getDictIdBitmap(groupByResultHolder, groupKey, dictionary).add(dictId);
          }
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[] intValues = blockValSet.getIntValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], intValues[i]);
          }
        });
        break;
      case LONG:
        long[] longValues = blockValSet.getLongValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], longValues[i]);
          }
        });
        break;
      case FLOAT:
        float[] floatValues = blockValSet.getFloatValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], floatValues[i]);
          }
        });
        break;
      case DOUBLE:
        double[] doubleValues = blockValSet.getDoubleValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], doubleValues[i]);
          }
        });
        break;
      case STRING:
        String[] stringValues = blockValSet.getStringValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], stringValues[i]);
          }
        });
        break;
      case BYTES:
        byte[][] bytesValues = blockValSet.getBytesValuesSV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            setValueForGroupKeys(groupByResultHolder, groupKeysArray[i], bytesValues[i]);
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  protected void aggregateMVGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      BlockValSet blockValSet, DataType storedType) {
    // For dictionary-encoded expression, collect dictionary ids into a RoaringBitmap (see aggregateSVGroupBySV).
    Dictionary dictionary = blockValSet.isDictionaryEncoded() ? blockValSet.getDictionary() : null;
    if (dictionary != null) {
      int[][] dictIds = blockValSet.getDictionaryIdsMV();
      forEachNotNull(length, blockValSet, (from, to) -> {
        for (int i = from; i < to; i++) {
          int[] rowDictIds = dictIds[i];
          for (int groupKey : groupKeysArray[i]) {
            getDictIdBitmap(groupByResultHolder, groupKey, dictionary).add(rowDictIds);
          }
        }
      });
      return;
    }

    // For non-dictionary-encoded expression, store values into the HyperLogLog
    switch (storedType) {
      case INT:
        int[][] intValuesArray = blockValSet.getIntValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            int[] intValues = intValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (int value : intValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      case LONG:
        long[][] longValuesArray = blockValSet.getLongValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            long[] longValues = longValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (long value : longValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      case FLOAT:
        float[][] floatValuesArray = blockValSet.getFloatValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            float[] floatValues = floatValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (float value : floatValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      case DOUBLE:
        double[][] doubleValuesArray = blockValSet.getDoubleValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            double[] doubleValues = doubleValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (double value : doubleValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      case STRING:
        String[][] stringValuesArray = blockValSet.getStringValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            String[] stringValues = stringValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (String value : stringValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      case BYTES:
        byte[][][] bytesValuesArray = blockValSet.getBytesValuesMV();
        forEachNotNull(length, blockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            byte[][] bytesValues = bytesValuesArray[i];
            for (int groupKey : groupKeysArray[i]) {
              HyperLogLog hyperLogLog = getHyperLogLog(groupByResultHolder, groupKey);
              for (byte[] value : bytesValues) {
                hyperLogLog.offer(value);
              }
            }
          }
        });
        break;
      default:
        throw new IllegalStateException("Illegal data type for DISTINCT_COUNT_HLL aggregation function: " + storedType);
    }
  }

  @Override
  public HyperLogLog extractAggregationResult(AggregationResultHolder aggregationResultHolder) {
    Object result = aggregationResultHolder.getResult();
    if (result == null) {
      return new HyperLogLog(_log2m);
    }

    if (result instanceof DictIdsWrapper) {
      // For dictionary-encoded expression, convert dictionary ids to HyperLogLog
      return convertToHyperLogLog((DictIdsWrapper) result);
    } else {
      // For non-dictionary-encoded expression, directly return the HyperLogLog
      return (HyperLogLog) result;
    }
  }

  @Override
  public HyperLogLog extractGroupByResult(GroupByResultHolder groupByResultHolder, int groupKey) {
    Object result = groupByResultHolder.getResult(groupKey);
    if (result == null) {
      return new HyperLogLog(_log2m);
    }
    if (result instanceof GroupByDictIdsWrapper) {
      // For dictionary-encoded expression, convert the collected dict IDs to a HyperLogLog
      return convertToHyperLogLog((GroupByDictIdsWrapper) result);
    } else {
      // For non-dictionary-encoded expression, the result is already a HyperLogLog
      return (HyperLogLog) result;
    }
  }

  @Override
  public HyperLogLog merge(HyperLogLog intermediateResult1, HyperLogLog intermediateResult2) {
    // Can happen when aggregating serialized HyperLogLog with non-default log2m
    if (intermediateResult1.sizeof() != intermediateResult2.sizeof()) {
      if (intermediateResult1.cardinality() == 0) {
        return intermediateResult2;
      } else {
        Preconditions.checkState(intermediateResult2.cardinality() == 0,
            "Cannot merge HyperLogLogs of different sizes");
        return intermediateResult1;
      }
    }
    try {
      intermediateResult1.addAll(intermediateResult2);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while merging HyperLogLogs", e);
    }
    return intermediateResult1;
  }

  @Override
  public ColumnDataType getIntermediateResultColumnType() {
    return ColumnDataType.OBJECT;
  }

  @Override
  public SerializedResult serializeIntermediateResult(HyperLogLog hyperLogLog) {
    return new SerializedValue<>(HYPER_LOG_LOG_TYPE, hyperLogLog, ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE);
  }

  @Override
  public HyperLogLog deserializeIntermediateResult(CustomObject customObject) {
    return ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(customObject.getBuffer());
  }

  @Override
  public ColumnDataType getFinalResultColumnType() {
    return ColumnDataType.LONG;
  }

  @Override
  public Long extractFinalResult(@Nullable HyperLogLog intermediateResult) {
    return intermediateResult == null ? 0L : intermediateResult.cardinality();
  }

  @Override
  public Long mergeFinalResult(Long finalResult1, Long finalResult2) {
    return finalResult1 + finalResult2;
  }

  @Override
  public boolean canUseStarTree(Map<String, Object> functionParameters) {
    // Check if log2m matches
    Object log2m = functionParameters.get(Constants.HLL_LOG2M_KEY);
    if (log2m != null) {
      return _log2m == Integer.parseInt(String.valueOf(log2m));
    } else {
      // If the functionParameters don't have an explicit log2m set, it means that the star-tree index was built with
      // the default value for log2m
      return _log2m == CommonConstants.Helix.DEFAULT_HYPERLOGLOG_LOG2M;
    }
  }

  /// Returns the [RoaringBitmap] for the given group key, creating a new [GroupByDictIdsWrapper] if absent.
  /// Uses a sparse bitmap so memory scales with distinct values per group, not dictionary size.
  protected static RoaringBitmap getDictIdBitmap(GroupByResultHolder groupByResultHolder, int groupKey,
      Dictionary dictionary) {
    GroupByDictIdsWrapper wrapper = groupByResultHolder.getResult(groupKey);
    if (wrapper == null) {
      wrapper = new GroupByDictIdsWrapper(dictionary);
      groupByResultHolder.setValueForKey(groupKey, wrapper);
    }
    return wrapper._dictIdBitmap;
  }

  /// Returns the [BitSet] from the result holder, creating a new [DictIdsWrapper] if absent.
  protected static BitSet getDictIdBitSet(AggregationResultHolder aggregationResultHolder,
      Dictionary dictionary) {
    DictIdsWrapper dictIdsWrapper = aggregationResultHolder.getResult();
    if (dictIdsWrapper == null) {
      dictIdsWrapper = new DictIdsWrapper(dictionary);
      aggregationResultHolder.setValue(dictIdsWrapper);
    }
    return dictIdsWrapper._bitSet;
  }

  /// Returns the HyperLogLog from the result holder or creates a new one if it does not exist.
  protected HyperLogLog getHyperLogLog(AggregationResultHolder aggregationResultHolder) {
    HyperLogLog hyperLogLog = aggregationResultHolder.getResult();
    if (hyperLogLog == null) {
      hyperLogLog = new HyperLogLog(_log2m);
      aggregationResultHolder.setValue(hyperLogLog);
    }
    return hyperLogLog;
  }

  /// Returns the HyperLogLog for the given group key or creates a new one if it does not exist.
  protected HyperLogLog getHyperLogLog(GroupByResultHolder groupByResultHolder, int groupKey) {
    HyperLogLog hyperLogLog = groupByResultHolder.getResult(groupKey);
    if (hyperLogLog == null) {
      hyperLogLog = new HyperLogLog(_log2m);
      groupByResultHolder.setValueForKey(groupKey, hyperLogLog);
    }
    return hyperLogLog;
  }

  /// Helper method to set value for the given group keys into the result holder.
  private void setValueForGroupKeys(GroupByResultHolder groupByResultHolder, int[] groupKeys, Object value) {
    for (int groupKey : groupKeys) {
      getHyperLogLog(groupByResultHolder, groupKey).offer(value);
    }
  }

  /// Converts a [GroupByDictIdsWrapper] to a HyperLogLog by offering each distinct dictionary value exactly once.
  private HyperLogLog convertToHyperLogLog(GroupByDictIdsWrapper wrapper) {
    HyperLogLog hyperLogLog = new HyperLogLog(_log2m);
    Dictionary dictionary = wrapper._dictionary;
    for (int dictId : wrapper._dictIdBitmap) {
      offerDictionaryValue(hyperLogLog, dictionary, dictId);
    }
    return hyperLogLog;
  }

  /// Converts a [DictIdsWrapper] to a HyperLogLog by offering each distinct dictionary value exactly once.
  private HyperLogLog convertToHyperLogLog(DictIdsWrapper dictIdsWrapper) {
    HyperLogLog hyperLogLog = new HyperLogLog(_log2m);
    Dictionary dictionary = dictIdsWrapper._dictionary;
    BitSet bitSet = dictIdsWrapper._bitSet;
    for (int dictId = bitSet.nextSetBit(0); dictId >= 0; dictId = bitSet.nextSetBit(dictId + 1)) {
      offerDictionaryValue(hyperLogLog, dictionary, dictId);
    }
    return hyperLogLog;
  }

  protected void offerDictionaryValue(HyperLogLog hyperLogLog, Dictionary dictionary, int dictId) {
    hyperLogLog.offer(dictionary.get(dictId));
  }

  /// Wraps a [Dictionary] with a [BitSet] to collect and deduplicate dictionary IDs before offering
  /// to HyperLogLog. BitSet gives O(1) insertion with no container-management overhead (unlike RoaringBitmap),
  /// and uses dictSize/8 bytes of memory (e.g. 128 KB for a 1M-entry dictionary).
  protected static final class DictIdsWrapper {
    final Dictionary _dictionary;
    final BitSet _bitSet;

    DictIdsWrapper(Dictionary dictionary) {
      _dictionary = dictionary;
      _bitSet = new BitSet(dictionary.length());
    }
  }

  /// Wraps a [Dictionary] with a [RoaringBitmap] to collect and deduplicate dictionary IDs in the
  /// group-by aggregation path. Unlike [DictIdsWrapper] (which uses a pre-allocated [BitSet] of
  /// dictSize/8 bytes), this uses a sparse RoaringBitmap whose memory grows only with the number of distinct dict
  /// IDs seen per group. This is critical for group-by: one wrapper per group means memory = numGroups ×
  /// (distinct values/group × ~2 bytes), which stays bounded even when there are many groups or a large dictionary.
  protected static final class GroupByDictIdsWrapper {
    final Dictionary _dictionary;
    final RoaringBitmap _dictIdBitmap;

    GroupByDictIdsWrapper(Dictionary dictionary) {
      _dictionary = dictionary;
      _dictIdBitmap = new RoaringBitmap();
    }
  }
}
