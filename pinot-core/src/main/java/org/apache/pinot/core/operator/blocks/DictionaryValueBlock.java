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
package org.apache.pinot.core.operator.blocks;

import com.google.common.base.Preconditions;
import java.math.BigDecimal;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.roaringbitmap.RoaringBitmap;


/// A [ValueBlock] whose rows are the values of a single-value column's dictionary, for the dictionary ids
/// `[startDictId, startDictId + numDictIds)`.
///
/// Row `i` of the block holds dictionary id `startDictId + i` and its value. A transform function runs on it exactly as
/// on a projection block of the column, so the planner can evaluate a filter expression once per dictionary value with
/// the same code that evaluates it once per row.
///
/// The block has no document ids and no nulls: a null row of the column stores the default null value, which is a
/// regular dictionary value here. Value arrays are read on the first call and cached. A transform function can cache
/// its result per block instance, so callers must create a new block for each range of dictionary ids.
///
/// Not thread-safe.
public class DictionaryValueBlock implements ValueBlock {
  private final String _column;
  private final DictionaryBlockValSet _blockValSet;

  /// @param column the column name, as the identifier in the expression
  /// @param dictionary the dictionary of the column
  /// @param dataType the data type of the column
  /// @param startDictId the first dictionary id of the block
  /// @param numDictIds the number of dictionary ids of the block
  public DictionaryValueBlock(String column, Dictionary dictionary, DataType dataType, int startDictId,
      int numDictIds) {
    Preconditions.checkArgument(startDictId >= 0 && numDictIds >= 0 && startDictId + numDictIds <= dictionary.length(),
        "Invalid dictionary id range: [%s, %s) for dictionary of length: %s", startDictId, startDictId + numDictIds,
        dictionary.length());
    _column = column;
    _blockValSet = new DictionaryBlockValSet(dictionary, dataType, startDictId, numDictIds);
  }

  @Override
  public int getNumDocs() {
    return _blockValSet._numDictIds;
  }

  @Nullable
  @Override
  public int[] getDocIds() {
    return null;
  }

  @Override
  public BlockValSet getBlockValueSet(ExpressionContext expression) {
    Preconditions.checkArgument(expression.getType() == ExpressionContext.Type.IDENTIFIER,
        "Dictionary value block only has the values of column: %s, not of expression: %s", _column, expression);
    return getBlockValueSet(expression.getIdentifier());
  }

  @Override
  public BlockValSet getBlockValueSet(String column) {
    Preconditions.checkArgument(_column.equals(column), "Dictionary value block only has the values of column: %s, "
        + "not of column: %s", _column, column);
    return _blockValSet;
  }

  @Override
  public BlockValSet getBlockValueSet(String[] paths) {
    throw new UnsupportedOperationException("Dictionary value block does not support column paths");
  }

  private static class DictionaryBlockValSet implements BlockValSet {
    final Dictionary _dictionary;
    final DataType _dataType;
    final int _numDictIds;
    final int[] _dictIds;

    int[] _intValues;
    long[] _longValues;
    float[] _floatValues;
    double[] _doubleValues;
    BigDecimal[] _bigDecimalValues;
    String[] _stringValues;
    byte[][] _bytesValues;

    DictionaryBlockValSet(Dictionary dictionary, DataType dataType, int startDictId, int numDictIds) {
      _dictionary = dictionary;
      _dataType = dataType;
      _numDictIds = numDictIds;
      _dictIds = new int[numDictIds];
      for (int i = 0; i < numDictIds; i++) {
        _dictIds[i] = startDictId + i;
      }
    }

    @Nullable
    @Override
    public RoaringBitmap getNullBitmap() {
      return null;
    }

    @Override
    public DataType getValueType() {
      return _dataType;
    }

    @Override
    public boolean isSingleValue() {
      return true;
    }

    @Override
    public Dictionary getDictionary() {
      return _dictionary;
    }

    @Override
    public int[] getDictionaryIdsSV() {
      return _dictIds;
    }

    @Override
    public int[] getIntValuesSV() {
      if (_intValues == null) {
        _intValues = new int[_numDictIds];
        _dictionary.readIntValues(_dictIds, _numDictIds, _intValues);
      }
      return _intValues;
    }

    @Override
    public long[] getLongValuesSV() {
      if (_longValues == null) {
        _longValues = new long[_numDictIds];
        _dictionary.readLongValues(_dictIds, _numDictIds, _longValues);
      }
      return _longValues;
    }

    @Override
    public float[] getFloatValuesSV() {
      if (_floatValues == null) {
        _floatValues = new float[_numDictIds];
        _dictionary.readFloatValues(_dictIds, _numDictIds, _floatValues);
      }
      return _floatValues;
    }

    @Override
    public double[] getDoubleValuesSV() {
      if (_doubleValues == null) {
        _doubleValues = new double[_numDictIds];
        _dictionary.readDoubleValues(_dictIds, _numDictIds, _doubleValues);
      }
      return _doubleValues;
    }

    @Override
    public BigDecimal[] getBigDecimalValuesSV() {
      if (_bigDecimalValues == null) {
        _bigDecimalValues = new BigDecimal[_numDictIds];
        _dictionary.readBigDecimalValues(_dictIds, _numDictIds, _bigDecimalValues);
      }
      return _bigDecimalValues;
    }

    @Override
    public String[] getStringValuesSV() {
      if (_stringValues == null) {
        _stringValues = new String[_numDictIds];
        _dictionary.readStringValues(_dictIds, _numDictIds, _stringValues);
      }
      return _stringValues;
    }

    @Override
    public byte[][] getBytesValuesSV() {
      if (_bytesValues == null) {
        _bytesValues = new byte[_numDictIds][];
        _dictionary.readBytesValues(_dictIds, _numDictIds, _bytesValues);
      }
      return _bytesValues;
    }

    @Override
    public int[][] getDictionaryIdsMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int[][] getIntValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public long[][] getLongValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public float[][] getFloatValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public double[][] getDoubleValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public BigDecimal[][] getBigDecimalValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public String[][] getStringValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[][][] getBytesValuesMV() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int[] getNumMVEntries() {
      throw new UnsupportedOperationException();
    }
  }
}
