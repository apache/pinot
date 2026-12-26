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
package org.apache.pinot.core.operator.docvalsets;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.EnumSet;
import javax.annotation.Nullable;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.operator.transform.function.BaseTransformFunction;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.roaringbitmap.RoaringBitmap;


/// A reusable, single-worker view of a non-null, single-valued argument. Read the source once per WHERE block,
/// then copy runs of native values or dictionary ids into each FILTER's batch. Only convert the selected rows,
/// since a conversion can fail on an excluded row. All getters are valid until the next batch.
public final class FilteredBlockValSet extends TransformBlockValSet {
  private final SelectedValues _values;
  private Object _buffer;

  public FilteredBlockValSet(ValueBlock block, ColumnContext column) {
    this(block, new SelectedValues(column));
  }

  private FilteredBlockValSet(ValueBlock block, SelectedValues values) {
    super(block, values);
    _values = values;
  }

  /// Bind the input for a WHERE block. An aggregate can stop reading an argument, e.g. ANY_VALUE after its
  /// first result. Leave scalars lazy since evaluating them on skipped rows can raise an error.
  public void bind(BlockValSet source) {
    _values.reset(null);
    _values._source = source;
    if (_values._column.getDataSource() != null) {
      _values.nativeValues();
    }
  }

  /// Accumulate matching rows across source blocks. If an unfiltered aggregate skipped a scalar in any of
  /// those blocks, let the caller project it independently for this batch of selected document ids.
  public void copyFrom(FilteredBlockValSet source, int offset, int dest, int count, int capacity) {
    Object values = source._values._nativeValues;
    if (values == null) {
      _values.reset(null);
      return;
    }
    if (dest == 0) {
      if (_buffer == null) {
        _buffer = Array.newInstance(values.getClass().getComponentType(), capacity);
      }
      _values.reset(_buffer);
    }
    if (_values._nativeValues != null) {
      System.arraycopy(values, offset, _buffer, dest, count);
    }
  }

  public boolean isAvailable() {
    return _values._source != null || _values._nativeValues != null;
  }

  @Override
  public boolean isDictionaryEncoded() {
    return _values._column.isDictionaryEncoded();
  }

  @Override
  @Nullable
  public Dictionary getDictionary() {
    return _values._column.getDictionary();
  }

  @Override
  @Nullable
  public RoaringBitmap getNullBitmap() {
    return null;
  }

  /// Reuse the standard dictionary decoders and transform conversions. Each representation has a separate
  /// scratch array, since different aggregates can request different types for the same argument.
  private static final class SelectedValues extends BaseTransformFunction {
    private final ColumnContext _column;
    private final TransformResultMetadata _metadata;
    private final EnumSet<DataType> _cached = EnumSet.noneOf(DataType.class);
    private BlockValSet _source;
    private Object _nativeValues;

    SelectedValues(ColumnContext column) {
      _column = column;
      _metadata = new TransformResultMetadata(column.getDataType(), true, column.isDictionaryEncoded());
    }

    void reset(@Nullable Object values) {
      _source = null;
      _nativeValues = values;
      _cached.clear();
    }

    Object nativeValues() {
      if (_source != null) {
        if (_source.isDictionaryEncoded()) {
          _nativeValues = _source.getDictionaryIdsSV();
        } else {
          _nativeValues = switch (_source.getValueType().getStoredType()) {
            case INT -> _source.getIntValuesSV();
            case LONG -> _source.getLongValuesSV();
            case FLOAT -> _source.getFloatValuesSV();
            case DOUBLE -> _source.getDoubleValuesSV();
            case BIG_DECIMAL -> _source.getBigDecimalValuesSV();
            case STRING -> _source.getStringValuesSV();
            case BYTES -> _source.getBytesValuesSV();
            default -> throw new IllegalStateException("Unexpected projection type: " + _source.getValueType());
          };
        }
        _source = null;
      }
      return _nativeValues;
    }

    @Override
    public String getName() {
      return "filteredValues";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return _metadata;
    }

    @Override
    @Nullable
    public Dictionary getDictionary() {
      // A raw forward index can have a separate dictionary, but its values are never dictionary ids.
      return _column.isDictionaryEncoded() ? _column.getDictionary() : null;
    }

    @Override
    public int[] transformToDictIdsSV(ValueBlock block) {
      return _column.isDictionaryEncoded() ? (int[]) nativeValues() : super.transformToDictIdsSV(block);
    }

    @Override
    public int[] transformToIntValuesSV(ValueBlock block) {
      if (nativeValues() instanceof int[] ints && !_column.isDictionaryEncoded()) {
        return ints;
      }
      if (_cached.add(DataType.INT)) {
        // Raw STRING columns use strict integer parsing in ForwardIndexReader. Scalar transforms allow fractions.
        if (nativeValues() instanceof String[] strings && _column.getDataSource() != null) {
          initIntValuesSV(block.getNumDocs());
          for (int i = 0; i < block.getNumDocs(); i++) {
            _intValuesSV[i] = Integer.parseInt(strings[i]);
          }
        } else {
          super.transformToIntValuesSV(block);
        }
      }
      return _intValuesSV;
    }

    @Override
    public long[] transformToLongValuesSV(ValueBlock block) {
      if (nativeValues() instanceof long[] longs) {
        return longs;
      }
      if (_cached.add(DataType.LONG)) {
        if (nativeValues() instanceof String[] strings && _column.getDataSource() != null) {
          initLongValuesSV(block.getNumDocs());
          for (int i = 0; i < block.getNumDocs(); i++) {
            _longValuesSV[i] = Long.parseLong(strings[i]);
          }
        } else {
          super.transformToLongValuesSV(block);
        }
      }
      return _longValuesSV;
    }

    @Override
    public float[] transformToFloatValuesSV(ValueBlock block) {
      if (nativeValues() instanceof float[] floats) {
        return floats;
      }
      return _cached.add(DataType.FLOAT) ? super.transformToFloatValuesSV(block) : _floatValuesSV;
    }

    @Override
    public double[] transformToDoubleValuesSV(ValueBlock block) {
      if (nativeValues() instanceof double[] doubles) {
        return doubles;
      }
      return _cached.add(DataType.DOUBLE) ? super.transformToDoubleValuesSV(block) : _doubleValuesSV;
    }

    @Override
    public BigDecimal[] transformToBigDecimalValuesSV(ValueBlock block) {
      if (nativeValues() instanceof BigDecimal[] decimals) {
        return decimals;
      }
      return _cached.add(DataType.BIG_DECIMAL) ? super.transformToBigDecimalValuesSV(block) : _bigDecimalValuesSV;
    }

    @Override
    public String[] transformToStringValuesSV(ValueBlock block) {
      if (nativeValues() instanceof String[] strings) {
        return strings;
      }
      return _cached.add(DataType.STRING) ? super.transformToStringValuesSV(block) : _stringValuesSV;
    }

    @Override
    public byte[][] transformToBytesValuesSV(ValueBlock block) {
      if (_cached.add(DataType.BYTES)) {
        byte[][] bytes = nativeValues() instanceof byte[][] raw ? raw : super.transformToBytesValuesSV(block);
        // TransformBlockValSet hashes the entire array, including any unused tail of a reused buffer.
        _bytesValuesSV = bytes.length == block.getNumDocs() ? bytes : Arrays.copyOf(bytes, block.getNumDocs());
      }
      return _bytesValuesSV;
    }
  }
}
