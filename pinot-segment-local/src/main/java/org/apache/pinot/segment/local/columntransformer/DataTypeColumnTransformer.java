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
package org.apache.pinot.segment.local.columntransformer;

import org.apache.pinot.common.utils.ThrottledLogger;
import org.apache.pinot.segment.local.utils.DataTypeTransformerUtils;
import org.apache.pinot.spi.columntransformer.ColumnTransformer;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.utils.PinotDataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `DataTypeColumnTransformer` is the column-major counterpart of the row-major `DataTypeTransformer`. It converts
/// the values read from a [ColumnReader] to a target [PinotDataType]. It has two usages:
/// - Schema columns: constructed from a [FieldSpec], it converts the values to the data type defined for the column in
///   the [Schema]. Constructed with the schema, it also rejects a UUID primary key that is not in canonical form, as
///   the row-major build does.
/// - Source fields: constructed from an explicit [PinotDataType] (see `IngestionConfig.sourceFieldConfigs`), it fixes
///   the data type of a source field before other transformers (such as the expression transformer) consume it.
///   Constructed with the schema, it also rejects a UUID primary key that is not in canonical form when the conversion
///   turns strings into bytes, as the row-major build does.
public class DataTypeColumnTransformer implements ColumnTransformer {
  private static final Logger LOGGER = LoggerFactory.getLogger(DataTypeColumnTransformer.class);

  private final PinotDataType _destDataType;
  private final ColumnReader _columnReader;
  private final boolean _canonicalUuid;
  private final boolean _continueOnError;
  private final ThrottledLogger _throttledLogger;

  /// Creates a transformer that converts the values read from `columnReader` to the data type defined for the column
  /// in the [Schema] (derived from the given [FieldSpec]). A value of a UUID primary-key column of a table that enables
  /// upsert or dedup fails the conversion when it is not a UUID in canonical form (see
  /// [DataTypeTransformerUtils#transformUuidPrimaryKeyValue]).
  public DataTypeColumnTransformer(TableConfig tableConfig, Schema schema, FieldSpec fieldSpec,
      ColumnReader columnReader) {
    this(tableConfig, PinotDataType.getPinotDataTypeForIngestion(fieldSpec), columnReader,
        DataTypeTransformerUtils.getUuidPrimaryKeyColumns(tableConfig, schema).contains(fieldSpec.getName()));
  }

  /// Creates a transformer that converts the values read from `columnReader` to the data type defined for the column
  /// in the [Schema] (derived from the given [FieldSpec]), without the primary-key check of
  /// [#DataTypeColumnTransformer(TableConfig, Schema, FieldSpec, ColumnReader)].
  public DataTypeColumnTransformer(TableConfig tableConfig, FieldSpec fieldSpec, ColumnReader columnReader) {
    this(tableConfig, PinotDataType.getPinotDataTypeForIngestion(fieldSpec), columnReader, false);
  }

  /// Creates a transformer that converts the values read from `columnReader` to the given [PinotDataType]. This is
  /// useful for fixing the data type of a source field before other transformers (such as the expression transformer)
  /// consume it.
  ///
  /// The source field is the column of the same name in the [Schema]. When that column is a UUID primary-key column of
  /// a table that enables upsert or dedup, and the conversion turns strings into bytes (see
  /// [DataTypeTransformerUtils#convertsStringToBytes]), the conversion hides the original strings from the conversion
  /// of the schema column, so it checks that they are UUIDs in canonical form (see
  /// [DataTypeTransformerUtils#transformUuidPrimaryKeyValue]).
  public DataTypeColumnTransformer(TableConfig tableConfig, Schema schema, PinotDataType destDataType,
      ColumnReader columnReader) {
    this(tableConfig, destDataType, columnReader,
        isUuidPrimaryKeyField(tableConfig, schema, destDataType, columnReader.getColumnName()));
  }

  /// Creates a transformer that converts the values read from `columnReader` to the given [PinotDataType], without the
  /// primary-key check of [#DataTypeColumnTransformer(TableConfig, Schema, PinotDataType, ColumnReader)].
  public DataTypeColumnTransformer(TableConfig tableConfig, PinotDataType destDataType, ColumnReader columnReader) {
    this(tableConfig, destDataType, columnReader, false);
  }

  private DataTypeColumnTransformer(TableConfig tableConfig, PinotDataType destDataType, ColumnReader columnReader,
      boolean canonicalUuid) {
    _destDataType = destDataType;
    _columnReader = columnReader;
    _canonicalUuid = canonicalUuid;
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    _continueOnError = ingestionConfig != null && ingestionConfig.isContinueOnError();
    _throttledLogger = new ThrottledLogger(LOGGER, ingestionConfig);
  }

  private static boolean isUuidPrimaryKeyField(TableConfig tableConfig, Schema schema, PinotDataType destDataType,
      String field) {
    return DataTypeTransformerUtils.convertsStringToBytes(destDataType)
        && DataTypeTransformerUtils.getUuidPrimaryKeyColumns(tableConfig, schema).contains(field);
  }

  @Override
  public boolean isNoOp() {
    // No transformation is needed when the source can be read directly as the destination type. For source types that
    // cannot be read directly (getValueType() returns null), always transform().
    return _columnReader.getValueType() == _destDataType;
  }

  @Override
  public Object transform(Object value) {
    String columnName = _columnReader.getColumnName();
    try {
      return _canonicalUuid
          ? DataTypeTransformerUtils.transformUuidPrimaryKeyValue(columnName, value, _destDataType)
          : DataTypeTransformerUtils.transformValue(columnName, value, _destDataType);
    } catch (Exception e) {
      if (!_continueOnError) {
        throw new RuntimeException("Caught exception while transforming data type for column: " + columnName
            + " to data type: " + _destDataType, e);
      }
      _throttledLogger.warn("Caught exception while transforming data type for column: " + columnName
          + " to data type: " + _destDataType + ". Returning null. Exception: {}", e);
      return null;
    }
  }
}
