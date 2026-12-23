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
package org.apache.pinot.segment.local.segment.creator;

import java.io.IOException;
import java.math.BigDecimal;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.ThrottledLogger;
import org.apache.pinot.segment.local.columntransformer.SpecialValueColumnTransformer;
import org.apache.pinot.segment.local.columntransformer.TimeValidationColumnTransformer;
import org.apache.pinot.segment.local.utils.DataTypeTransformerUtils;
import org.apache.pinot.segment.local.utils.NullValueTransformerUtils;
import org.apache.pinot.segment.local.utils.SanitizationTransformerUtils;
import org.apache.pinot.segment.local.utils.SanitizationTransformerUtils.SanitizationResult;
import org.apache.pinot.segment.local.utils.SanitizationTransformerUtils.SanitizedColumnInfo;
import org.apache.pinot.spi.columntransformer.ColumnTransformer;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.MultiValueResult;
import org.apache.pinot.spi.utils.PinotDataType;
import org.roaringbitmap.RoaringBitmap;


/// [ColumnReader] that serves a column of the input in the form the segment stores it, for the column-major build. The
/// row-major build runs each record through a `TransformPipeline`; this reader applies the per-value transformers of
/// that pipeline to each value of the column, in the same order:
/// 1. `DataTypeTransformer`: standardizes the value and converts it to the stored type of the column. A value that
///    fails the conversion, or a UUID primary key of an upsert / dedup table that is not in canonical form, turns
///    `null` when the table enables `continueOnError`, and fails the build otherwise.
/// 2. `TimeValidationTransformer`: when the table enables `rowTimeValueCheck`, a value of the time column outside the
///    valid range turns `null`, or fails the build unless the table enables `continueOnError`.
/// 3. `SpecialValueTransformer`: a FLOAT / DOUBLE `NaN` turns `null` and `-0.0` turns `0.0`, and a BIG_DECIMAL loses
///    its trailing zeros unless the column allows them.
/// 4. `NullValueTransformer`: a `null` value turns into the default null value of the column.
/// 5. `SanitizationTransformer`: a STRING / JSON / BYTES value loses its null characters and is held to the max length
///    of the column. When the `MaxLengthExceedStrategy` of the column is `ERROR`, a value that does not conform fails
///    the build, even when the table enables `continueOnError`.
///
/// The record-level transformers of the row-major build (expression transforms, filter, complex type, ...) are not
/// applied; `ColumnarSegmentCreationDataSource` rejects a table config that needs one.
///
/// [#isNull(int)] reports the documents whose value is `null` in the input or turns `null` in steps 1 to 3, which the
/// row-major build records in the null value vector. [#getValue(int)] returns the default null value for them and never
/// returns `null`; a null document whose input reader still has a value, e.g. the stored default of a segment, keeps
/// that value. A column the input does not have is `null` in every document.
///
/// [#setInput] chooses the documents to read: the whole column, or the column in one batch of documents. Document ids
/// passed to this reader count from the first document of that input.
///
/// The reader records the documents whose value turns `null` in step 1 or 2, which the row-major build counts as
/// incomplete records, and the documents whose value step 5 changes, which it counts as sanitized records (see
/// [#getIncompleteDocIds()] and [#getSanitizedDocIds()]). They are recorded by their document id in the segment.
///
/// The build reads each column twice, for the statistics and then for the indexes, through the same instance, so both
/// passes and all batches see the same default value, including a default time value taken from the current time.
///
/// [#getValueType()] reports a type only for a single-value INT / LONG / FLOAT / DOUBLE column without time validation
/// whose input reader serves the stored type through its typed accessor. The accessor of that type reads the input
/// directly and returns `0.0` for `-0.0`, and [#isNull(int)] also reports a `NaN` as null. Every other column is read
/// through [#getValue(int)]; the other typed accessors are not supported.
///
/// The input reader stays owned by its factory, so [#close()] leaves it open. Not thread-safe.
final class NormalizedColumnReader implements ColumnReader {
  private final String _columnName;
  private final PinotDataType _destDataType;
  private final boolean _canonicalUuid;
  private final boolean _continueOnError;
  private final ThrottledLogger _throttledLogger;
  @Nullable
  private final ColumnTransformer _timeValidationTransformer;
  @Nullable
  private final ColumnTransformer _specialValueTransformer;
  @Nullable
  private final SanitizedColumnInfo _sanitizedColumnInfo;
  private final Object _defaultNullValue;
  // The type served through its typed accessor when the input reader serves it too, null when there is none
  @Nullable
  private final PinotDataType _primitiveValueType;
  private final RoaringBitmap _incompleteDocIds = new RoaringBitmap();
  private final RoaringBitmap _sanitizedDocIds = new RoaringBitmap();

  // The input set last
  @Nullable
  private ColumnReader _reader;
  private int _startDocId;
  private int _numDocs;
  @Nullable
  private PinotDataType _valueType;

  // The document read last through the transformers, with its null flag and value
  private int _docId = -1;
  private boolean _isNull;
  private Object _value;

  /// @param fieldSpec field spec of the column
  /// @param tableConfig table config, which configures the error handling, the time validation and the default time
  ///                    value
  /// @param schema schema of the segment
  /// @param throttledLogger logger of the values that fail their conversion, shared by the readers of one build so the
  ///                        log rate limit of the table applies to the build as a whole
  NormalizedColumnReader(FieldSpec fieldSpec, TableConfig tableConfig, Schema schema,
      ThrottledLogger throttledLogger) {
    _columnName = fieldSpec.getName();
    _destDataType = PinotDataType.getPinotDataTypeForIngestion(fieldSpec);
    _canonicalUuid = DataTypeTransformerUtils.getUuidPrimaryKeyColumns(tableConfig, schema).contains(_columnName);
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    _continueOnError = ingestionConfig != null && ingestionConfig.isContinueOnError();
    _throttledLogger = throttledLogger;
    _timeValidationTransformer = nullIfNoOp(new TimeValidationColumnTransformer(tableConfig, schema, _columnName));
    _specialValueTransformer = nullIfNoOp(new SpecialValueColumnTransformer(fieldSpec));
    _sanitizedColumnInfo = SanitizationTransformerUtils.getSanitizedColumnInfo(fieldSpec);
    _defaultNullValue = NullValueTransformerUtils.getDefaultNullValue(fieldSpec, tableConfig, schema);
    _primitiveValueType = fieldSpec.isSingleValueField() && _timeValidationTransformer == null
        ? getPrimitiveValueType(fieldSpec.getDataType())
        : null;
  }

  @Nullable
  private static ColumnTransformer nullIfNoOp(ColumnTransformer transformer) {
    return !transformer.isNoOp() ? transformer : null;
  }

  /// Returns the value type of a single-value column of the given data type when it is a primitive, `null` otherwise.
  @Nullable
  private static PinotDataType getPrimitiveValueType(DataType dataType) {
    switch (dataType) {
      case INT:
      case LONG:
      case FLOAT:
      case DOUBLE:
        return ColumnReader.toValueType(dataType, true);
      default:
        return null;
    }
  }

  /// Sets the documents to read.
  ///
  /// @param reader reader of the documents in the input, or `null` when the input does not have the column
  /// @param startDocId document id in the segment of the first document
  /// @param numDocs number of documents
  void setInput(@Nullable ColumnReader reader, int startDocId, int numDocs) {
    _reader = reader;
    _startDocId = startDocId;
    _numDocs = numDocs;
    _valueType = reader != null && reader.getValueType() == _primitiveValueType ? _primitiveValueType : null;
    _docId = -1;
    _value = null;
    if (_sanitizedColumnInfo != null) {
      _sanitizedColumnInfo.clearResult();
    }
  }

  @Override
  public String getColumnName() {
    return _columnName;
  }

  @Nullable
  @Override
  public PinotDataType getValueType() {
    return _valueType;
  }

  @Override
  public int getTotalDocs() {
    return _numDocs;
  }

  @Override
  public void rewind()
      throws IOException {
    _docId = -1;
    if (_reader != null) {
      _reader.rewind();
    }
  }

  @Override
  public boolean isNull(int docId)
      throws IOException {
    if (_valueType == null) {
      transform(docId);
      return _isNull;
    }
    assert _reader != null;
    if (_reader.isNull(docId)) {
      return true;
    }
    if (_valueType == PinotDataType.FLOAT) {
      return Float.isNaN(_reader.getFloat(docId));
    }
    if (_valueType == PinotDataType.DOUBLE) {
      return Double.isNaN(_reader.getDouble(docId));
    }
    return false;
  }

  @Override
  public Object getValue(int docId)
      throws IOException {
    transform(docId);
    return _value;
  }

  /// Reads the value of the given document through the transformers, unless it is the document read last.
  private void transform(int docId)
      throws IOException {
    if (docId == _docId) {
      return;
    }
    boolean isNull;
    Object value;
    if (_reader != null) {
      isNull = _reader.isNull(docId);
      value = convert(docId, _reader.getValue(docId));
      if (_timeValidationTransformer != null && value != null) {
        value = _timeValidationTransformer.transform(value);
        if (value == null) {
          _incompleteDocIds.add(_startDocId + docId);
        }
      }
      if (_specialValueTransformer != null) {
        value = _specialValueTransformer.transform(value);
      }
    } else {
      isNull = true;
      value = null;
    }
    if (value == null) {
      isNull = true;
      value = _defaultNullValue;
    }
    if (_sanitizedColumnInfo != null) {
      SanitizationResult result = SanitizationTransformerUtils.sanitizeValue(_sanitizedColumnInfo, value);
      if (result != null && result.isSanitized()) {
        value = result.getValue();
        _sanitizedDocIds.add(_startDocId + docId);
      }
    }
    _docId = docId;
    _isNull = isNull;
    _value = value;
  }

  /// Converts a value of the input to the stored type of the column. A value that fails the conversion fails the
  /// build, or turns `null` and marks the document incomplete when the table enables `continueOnError`.
  @Nullable
  private Object convert(int docId, @Nullable Object value) {
    try {
      return _canonicalUuid
          ? DataTypeTransformerUtils.transformUuidPrimaryKeyValue(_columnName, value, _destDataType)
          : DataTypeTransformerUtils.transformValue(_columnName, value, _destDataType);
    } catch (Exception e) {
      if (!_continueOnError) {
        throw new RuntimeException("Caught exception while transforming data type for column: " + _columnName, e);
      }
      _throttledLogger.warn("Caught exception while transforming data type for column: " + _columnName, e);
      _incompleteDocIds.add(_startDocId + docId);
      return null;
    }
  }

  /// Returns the documents read so far whose value turned `null` because it failed the conversion to the stored type
  /// or the time validation.
  RoaringBitmap getIncompleteDocIds() {
    return _incompleteDocIds;
  }

  /// Returns the documents read so far whose value the sanitization changed.
  RoaringBitmap getSanitizedDocIds() {
    return _sanitizedDocIds;
  }

  @Override
  public int getInt(int docId)
      throws IOException {
    assert _reader != null && _valueType == PinotDataType.INT;
    return _reader.getInt(docId);
  }

  @Override
  public long getLong(int docId)
      throws IOException {
    assert _reader != null && _valueType == PinotDataType.LONG;
    return _reader.getLong(docId);
  }

  @Override
  public float getFloat(int docId)
      throws IOException {
    assert _reader != null && _valueType == PinotDataType.FLOAT;
    float value = _reader.getFloat(docId);
    // -0.0 equals 0.0, so both return 0.0
    return value != 0.0f ? value : 0.0f;
  }

  @Override
  public double getDouble(int docId)
      throws IOException {
    assert _reader != null && _valueType == PinotDataType.DOUBLE;
    double value = _reader.getDouble(docId);
    // -0.0 equals 0.0, so both return 0.0
    return value != 0.0d ? value : 0.0d;
  }

  @Override
  public BigDecimal getBigDecimal(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public String getString(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public byte[] getBytes(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public MultiValueResult<int[]> getIntMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public MultiValueResult<long[]> getLongMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public MultiValueResult<float[]> getFloatMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public MultiValueResult<double[]> getDoubleMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public BigDecimal[] getBigDecimalMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public String[] getStringMV(int docId) {
    throw unsupportedAccessor();
  }

  @Override
  public byte[][] getBytesMV(int docId) {
    throw unsupportedAccessor();
  }

  private UnsupportedOperationException unsupportedAccessor() {
    return new UnsupportedOperationException("Read column: " + _columnName + " through getValue()");
  }

  /// Leaves the input reader open: it is owned by its factory.
  @Override
  public void close() {
  }
}
