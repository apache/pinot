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
package org.apache.pinot.segment.local.segment.creator.impl.stats;

import com.clearspring.analytics.stream.cardinality.HyperLogLogPlus;
import com.google.common.base.Preconditions;
import java.math.BigDecimal;
import java.util.HashSet;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.segment.creator.impl.stats.StringColumnPreIndexStatsCollector.CLPStatsCollector;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.BigDecimalUtils;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.Utf8Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Column statistics collector for no-dictionary columns that avoids storing unique values and thus reduces memory
/// Behavior:
/// - getUniqueValuesSet() returns null
/// - getCardinality() returns approximate cardinality using HLL++
/// - Doesn't handle cases where values are of different types (e.g. int and long). This is expected.
///   Individual type collectors (e.g. IntColumnPreIndexStatsCollector) also don't handle this case.
///   At this point in the Pinot process, the type consistency of a key should already be enforced.
///   So if such a case is encountered, it will be raised as an exception during collect()
/// Doesn't handle MAP data type as MapColumnPreIndexStatsCollector is optimized for no-dictionary collection
/// For a CLP-compressed column, also collects the CLP stats the CLP forward index writer needs. Those grow with the
/// distinct log types and dictionary variables, not with the distinct values.
@SuppressWarnings({"rawtypes", "unchecked"})
public class NoDictColumnStatisticsCollector extends AbstractColumnStatisticsCollector implements CLPStatsProvider {
  private static final Logger LOGGER = LoggerFactory.getLogger(NoDictColumnStatisticsCollector.class);
  // Track exact uniques up to a threshold to avoid small-N underestimation and test flakiness
  private static final int EXACT_UNIQUE_TRACKING_THRESHOLD = 2048;

  private final boolean _isFixedWidth;
  private Comparable _minValue;
  private Comparable _maxValue;
  private int _minLength = Integer.MAX_VALUE;
  private int _maxLength = 0;
  private boolean _isAscii;
  private int _maxRowLength = 0;
  private boolean _sealed = false;

  // HLL Plus generally returns approximate cardinality >= actual cardinality which is desired
  private final HyperLogLogPlus _hllPlus;
  // Single-threaded: simple Set is sufficient; set to null once threshold exceeded to cap memory
  private Set<Object> _exactUniques = new HashSet<>();
  // Set only for CLP-compressed columns
  @Nullable
  private final CLPStatsCollector _clpStatsCollector;

  public NoDictColumnStatisticsCollector(String column, StatsCollectorConfig statsCollectorConfig) {
    super(column, statsCollectorConfig);
    _isFixedWidth = _storedType.isFixedWidth();
    _isAscii = _storedType == DataType.STRING;
    // Use default p and sp; can be made configurable via StatsCollectorConfig later if needed
    _hllPlus = new HyperLogLogPlus(
        CommonConstants.Helix.DEFAULT_HYPERLOGLOG_PLUS_P,
        CommonConstants.Helix.DEFAULT_HYPERLOGLOG_PLUS_SP);
    _clpStatsCollector = createCLPStatsCollector(_fieldConfig);
    LOGGER.info("Initialized NoDictColumnStatisticsCollector for column: {}", column);
  }

  /// Constructs a collector directly from a [FieldSpec], without a [StatsCollectorConfig]. Lets callers
  /// that operate outside schema-driven segment generation (e.g. OPEN_STRUCT materialized child columns,
  /// whose synthetic columns exist in no schema) reuse this no-dictionary collector, same as the other
  /// per-type collectors already do.
  public NoDictColumnStatisticsCollector(FieldSpec fieldSpec, @Nullable FieldConfig fieldConfig,
      @Nullable PartitionFunction partitionFunction) {
    super(fieldSpec, fieldConfig, partitionFunction);
    _isFixedWidth = _storedType.isFixedWidth();
    _isAscii = _storedType == DataType.STRING;
    _hllPlus = new HyperLogLogPlus(
        CommonConstants.Helix.DEFAULT_HYPERLOGLOG_PLUS_P,
        CommonConstants.Helix.DEFAULT_HYPERLOGLOG_PLUS_SP);
    _clpStatsCollector = createCLPStatsCollector(_fieldConfig);
    LOGGER.info("Initialized NoDictColumnStatisticsCollector for column: {}", fieldSpec.getName());
  }

  @Nullable
  private static CLPStatsCollector createCLPStatsCollector(@Nullable FieldConfig fieldConfig) {
    return fieldConfig != null && fieldConfig.getCompressionCodec() == FieldConfig.CompressionCodec.CLP
        ? new CLPStatsCollector()
        : null;
  }

  @Override
  public void collect(Object entry) {
    assert !_sealed;
    _totalDocs++;

    if (entry instanceof Object[]) {
      Object[] values = (Object[]) entry;
      int rowLength = 0;
      for (Object value : values) {
        Comparable comparable = toComparable(value);
        updateMinMax(comparable);
        updateHllPlus(value);
        trackExactUnique(value);
        collectCLPStats(value);
        if (!_isFixedWidth) {
          int length = getValueLength(value);
          _minLength = Math.min(_minLength, length);
          _maxLength = Math.max(_maxLength, length);
          if (_isAscii) {
            _isAscii = length == ((String) value).length();
          }
          rowLength += length;
        }
      }
      _maxNumberOfMultiValues = Math.max(_maxNumberOfMultiValues, values.length);
      _maxRowLength = Math.max(_maxRowLength, rowLength);
      updateTotalNumberOfEntries(values);
    } else if (entry instanceof int[] || entry instanceof long[]
        || entry instanceof float[] || entry instanceof double[]) {
      // Native multi-value types don't require length calculation because they're not variable-length
      int length;
      if (entry instanceof int[]) {
        int[] values = (int[]) entry;
        for (int value : values) {
          updateMinMax(value);
          updateHllPlus(value);
          trackExactUnique(value);
        }
        length = values.length;
      } else if (entry instanceof long[]) {
        long[] values = (long[]) entry;
        for (long value : values) {
          updateMinMax(value);
          updateHllPlus(value);
          trackExactUnique(value);
        }
        length = values.length;
      } else if (entry instanceof float[]) {
        float[] values = (float[]) entry;
        for (float value : values) {
          updateMinMax(value);
          updateHllPlus(value);
          trackExactUnique(value);
        }
        length = values.length;
      } else {
        double[] values = (double[]) entry;
        for (double value : values) {
          updateMinMax(value);
          updateHllPlus(value);
          trackExactUnique(value);
        }
        length = values.length;
      }
      _maxNumberOfMultiValues = Math.max(_maxNumberOfMultiValues, length);
      updateTotalNumberOfEntries(length);
    } else {
      Comparable comparable = toComparable(entry);
      addressSorted(comparable);
      updateMinMax(comparable);
      updateHllPlus(entry);
      trackExactUnique(entry);
      collectCLPStats(entry);
      if (!_isFixedWidth) {
        int length = getValueLength(entry);
        _minLength = Math.min(_minLength, length);
        _maxLength = Math.max(_maxLength, length);
        if (_isAscii) {
          _isAscii = length == ((String) entry).length();
        }
      }
      if (isPartitionEnabled()) {
        // See BytesColumnPreIndexStatsCollector: UUID columns must use DataType.toString to produce the
        // canonical dashed form that matches the runtime MutableSegmentImpl partition path and
        // UuidPartitionFunction expectation. comparable.toString() for UUID would yield the bare hex
        // (ByteArray.toString) which breaks both Murmur (different partition value) and Uuid (rejected).
        updatePartition(_fieldSpec.getDataType().toString(entry));
      }
      _totalNumberOfEntries++;
    }
  }

  private void updateMinMax(Comparable value) {
    if (_minValue == null || value.compareTo(_minValue) < 0) {
      _minValue = value;
    }
    if (_maxValue == null || value.compareTo(_maxValue) > 0) {
      _maxValue = value;
    }
  }

  private Comparable toComparable(Object value) {
    if (value instanceof byte[]) {
      return new ByteArray((byte[]) value);
    }
    if (value instanceof Comparable) {
      return (Comparable) value;
    }
    throw new IllegalStateException("Unsupported value type " + value.getClass());
  }

  private int getValueLength(Object value) {
    switch (_storedType) {
      case BIG_DECIMAL:
        return BigDecimalUtils.byteSize((BigDecimal) value);
      case STRING:
        return Utf8Utils.encodedLength((String) value);
      case BYTES:
        return ((byte[]) value).length;
      default:
        throw new IllegalStateException("Unsupported variable-width value type: " + _storedType);
    }
  }

  @Nullable
  @Override
  public Comparable<?> getMinValue() {
    if (_sealed) {
      return _minValue;
    }
    throw new IllegalStateException("you must seal the collector first before asking for min value");
  }

  @Nullable
  @Override
  public Comparable<?> getMaxValue() {
    if (_sealed) {
      return _maxValue;
    }
    throw new IllegalStateException("you must seal the collector first before asking for max value");
  }

  @Nullable
  @Override
  public Object getUniqueValuesSet() {
    return null;
  }

  @Override
  public int getCardinality() {
    // If we are still tracking exact uniques, return exact cardinality
    if (_exactUniques != null) {
      return _exactUniques.size();
    }
    // Get approximate distinct count estimate using HLL++ with a 10% upward buffer
    long estimate = Math.round(_hllPlus.cardinality() * 1.1);
    // There are cases where approximation can overshoot the actual number of entries.
    // Returning a cardinality greater than total entries can break assumptions.
    return estimate > getTotalNumberOfEntries() ? getTotalNumberOfEntries() : (int) estimate;
  }

  @Override
  public int getLengthOfShortestElement() {
    if (_isFixedWidth) {
      return _storedType.size();
    } else {
      return _minLength != Integer.MAX_VALUE ? _minLength : 0;
    }
  }

  @Override
  public int getLengthOfLongestElement() {
    return _isFixedWidth ? _storedType.size() : _maxLength;
  }

  @Override
  public boolean isAscii() {
    return _isAscii;
  }

  @Override
  public int getMaxRowLengthInBytes() {
    if (_isFixedWidth) {
      int elementSize = _storedType.size();
      return isSingleValue() ? elementSize : _maxNumberOfMultiValues * elementSize;
    } else {
      return isSingleValue() ? _maxLength : _maxRowLength;
    }
  }

  @Override
  public CLPStats getCLPStats() {
    Preconditions.checkState(_sealed, "The collector must be sealed before calling getCLPStats");
    Preconditions.checkState(_clpStatsCollector != null, "Column: %s is not CLP compressed", _fieldSpec.getName());
    return _clpStatsCollector.getCLPStats();
  }

  @Override
  public void seal() {
    if (!_sealed && _clpStatsCollector != null) {
      _clpStatsCollector.seal();
    }
    _sealed = true;
  }

  private void collectCLPStats(Object value) {
    if (_clpStatsCollector != null) {
      _clpStatsCollector.collect((String) value);
    }
  }

  private void updateHllPlus(Object value) {
    _hllPlus.offer(value);
  }

  private void trackExactUnique(Object value) {
    if (_exactUniques == null) {
      return;
    }
    Object key;
    if (value instanceof byte[]) {
      key = new ByteArray((byte[]) value);
    } else if (value instanceof BigDecimal) {
      // Use string representation to avoid scale-related equality issues:
      // BigDecimals with different scales (e.g., 1.0 vs 1.00) are not equal by default,
      // but their string representations normalize the value for cardinality tracking.
      key = value.toString();
    } else {
      key = value;
    }
    _exactUniques.add(key);
    if (_exactUniques.size() > EXACT_UNIQUE_TRACKING_THRESHOLD) {
      // Drop exact tracking once the threshold is exceeded to avoid unbounded memory.
      _exactUniques = null;
    }
  }
}
