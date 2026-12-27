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

import java.math.BigDecimal;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.utils.PinotDataType;
import org.apache.pinot.spi.utils.UuidUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.Mockito;
import org.testng.annotations.Test;

import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


/// Comprehensive tests for DataTypeColumnTransformer.
/// Tests data type conversions, isNoOp optimization, and error handling.
public class DataTypeColumnTransformerTest {
  private static final String COLUMN_NAME = "testColumn";

  /// Mocks a [ColumnReader] whose [ColumnReader#getValueType()] returns the given type (`null` for a
  /// column with no directly-readable type, e.g. JSON / BOOLEAN).
  private static ColumnReader mockReader(@Nullable PinotDataType valueType) {
    return mockReader(COLUMN_NAME, valueType);
  }

  /// Mocks a [ColumnReader] of the given column whose [ColumnReader#getValueType()] returns the given type.
  private static ColumnReader mockReader(String columnName, @Nullable PinotDataType valueType) {
    ColumnReader reader = Mockito.mock(ColumnReader.class);
    when(reader.getColumnName()).thenReturn(columnName);
    when(reader.getValueType()).thenReturn(valueType);
    return reader;
  }

  // isNoOp - SV matching types (in order: INT, LONG, FLOAT, DOUBLE, BIG_DECIMAL, STRING, BYTES)

  @Test
  public void testIsNoOpForMatchingIntTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both INT");
  }

  @Test
  public void testIsNoOpForMatchingLongTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.LONG)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.LONG);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both LONG");
  }

  @Test
  public void testIsNoOpForMatchingFloatTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.FLOAT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.FLOAT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both FLOAT");
  }

  @Test
  public void testIsNoOpForMatchingDoubleTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.DOUBLE)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.DOUBLE);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both DOUBLE");
  }

  @Test
  public void testIsNoOpForMatchingBigDecimalTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.BIG_DECIMAL)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BIG_DECIMAL);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both BIG_DECIMAL");
  }

  @Test
  public void testIsNoOpForMatchingStringTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both STRING");
  }

  @Test
  public void testIsNoOpForMatchingBytesTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.BYTES)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BYTES);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both BYTES");
  }

  // isNoOp - MV matching types (in order: INT, LONG, FLOAT, DOUBLE, STRING, BYTES)

  @Test
  public void testIsNoOpForMatchingIntMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both INT[]");
  }

  @Test
  public void testIsNoOpForMatchingLongMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.LONG)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.LONG_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both LONG[]");
  }

  @Test
  public void testIsNoOpForMatchingFloatMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.FLOAT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.FLOAT_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both FLOAT[]");
  }

  @Test
  public void testIsNoOpForMatchingDoubleMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.DOUBLE)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.DOUBLE_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both DOUBLE[]");
  }

  @Test
  public void testIsNoOpForMatchingStringMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both STRING[]");
  }

  @Test
  public void testIsNoOpForMatchingBytesMVTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.BYTES)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BYTES_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertTrue(transformer.isNoOp(), "Should be no-op when source and dest are both BYTES[]");
  }

  // isNoOp - non-matching types

  @Test
  public void testIsNotNoOpForDifferentTypes() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.LONG)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertFalse(transformer.isNoOp(), "Should not be no-op when converting INT to LONG");
  }

  @Test
  public void testIsNotNoOpForBytesMismatch() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BYTES);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertFalse(transformer.isNoOp(), "Should not be no-op when source is BYTES but dest is STRING");
  }

  @Test
  public void testIsNotNoOpForBytesMVMismatch() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BYTES_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertFalse(transformer.isNoOp(), "Should not be no-op when source is BYTES[] but dest is STRING[]");
  }

  @Test
  public void testIsNotNoOpForJson() {
    // JSON type should not be no-op
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.JSON)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(null);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    assertFalse(transformer.isNoOp());
  }

  // transform tests

  @Test
  public void testTransformNullValue() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(null);
    assertNull(result, "Null values should pass through as null");
  }

  @Test
  public void testTransformStringToInt() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("42");
    assertEquals(result, 42);
  }

  @Test
  public void testTransformStringToLong() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.LONG)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("1234567890");
    assertEquals(result, 1234567890L);
  }

  @Test
  public void testTransformStringToFloat() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.FLOAT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("3.14");
    assertEquals(result, 3.14f);
  }

  @Test
  public void testTransformStringToDouble() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.DOUBLE)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("3.14159");
    assertEquals(result, 3.14159);
  }

  @Test
  public void testTransformStringToBigDecimal() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.BIG_DECIMAL)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("123.456");
    assertTrue(result instanceof BigDecimal);
    assertEquals(((BigDecimal) result).compareTo(new BigDecimal("123.456")), 0);
  }

  @Test
  public void testTransformStringToBoolean() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.BOOLEAN)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform("true");
    assertEquals(result, 1); // Boolean true is stored as 1

    result = transformer.transform("false");
    assertEquals(result, 0); // Boolean false is stored as 0
  }

  @Test
  public void testTransformIntToLong() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.LONG)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(42);
    assertEquals(result, 42L);
  }

  @Test
  public void testTransformIntToString() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(42);
    assertEquals(result, "42");
  }

  @Test
  public void testTransformLongToTimestamp() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.TIMESTAMP)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.LONG);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    long timestampValue = 1609459200000L; // 2021-01-01 00:00:00 UTC
    Object result = transformer.transform(timestampValue);
    assertEquals(result, timestampValue);
  }

  @Test
  public void testTransformFloatToDouble() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.DOUBLE)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.FLOAT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(3.14f);
    assertTrue(result instanceof Double);
    assertEquals((Double) result, 3.14, 0.001);
  }

  @Test
  public void testTransformDoubleToFloat() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.FLOAT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.DOUBLE);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(3.14159);
    assertTrue(result instanceof Float);
    assertEquals((Float) result, 3.14159f, 0.001f);
  }

  @Test
  public void testTransformBooleanToString() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(null);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(true);
    assertEquals(result, "true");
  }

  @Test
  public void testTransformBytesToString() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.STRING)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.BYTES);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    byte[] bytes = "test".getBytes();
    Object result = transformer.transform(bytes);
    assertTrue(result instanceof String);
  }

  @Test
  public void testTransformStringArrayToIntArray() {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING_ARRAY);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(new Object[]{"1", "2", "3"});
    Object[] intArray = (Object[]) result;
    assertEquals(intArray.length, 3);
    assertEquals(intArray[0], 1);
    assertEquals(intArray[1], 2);
    assertEquals(intArray[2], 3);
  }

  @Test
  public void testTransformEmptyArray() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    // Empty arrays should be standardized to null
    Object result = transformer.transform(new Object[0]);
    assertNull(result);
  }

  @Test
  public void testTransformSingleElementArray() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    // Single element arrays should be unwrapped
    Object result = transformer.transform(new Object[]{"42"});
    assertEquals(result, 42);
  }

  @Test
  public void testTransformPreservesValue() {
    // When source and dest types match (no-op case), value should still be transformed
    // to ensure any internal representation conversion happens
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.INT);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    Object result = transformer.transform(42);
    assertEquals(result, 42);
  }

  @Test
  public void testMVToSVConversionError() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(null);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    // Try to convert multi-value array to single-value
    expectThrows(RuntimeException.class, () -> transformer.transform(new Object[]{"1", "2", "3"}));
  }

  @Test
  public void testInvalidConversionWithContinueOnErrorFalse() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);

    // Default table config has continueOnError = false
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    // Try to convert invalid string to int
    expectThrows(RuntimeException.class, () -> transformer.transform("not_a_number"));
  }

  @Test
  public void testInvalidConversionWithContinueOnErrorTrue() {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.INT)
        .build();
    FieldSpec fieldSpec = schema.getFieldSpecFor(COLUMN_NAME);

    // Set continueOnError = true
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setContinueOnError(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("testTable")
        .setIngestionConfig(ingestionConfig)
        .build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, fieldSpec, reader);

    // Try to convert invalid string to int - should return null
    Object result = transformer.transform("not_a_number");
    assertNull(result, "Invalid conversion should return null when continueOnError=true");
  }

  @Test
  public void testUuidPrimaryKeyMustBeCanonical() {
    String canonicalUuid = "550e8400-e29b-41d4-a716-446655440000";
    String uppercaseUuid = "550E8400-E29B-41D4-A716-446655440000";
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.UUID)
        .setPrimaryKeyColumns(List.of(COLUMN_NAME))
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testTable")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .build();
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, schema,
        schema.getFieldSpecFor(COLUMN_NAME), mockReader(PinotDataType.STRING));

    assertEquals(transformer.transform(List.of(canonicalUuid)), UuidUtils.toBytes(canonicalUuid));
    for (Object value : List.of(uppercaseUuid, List.of(uppercaseUuid))) {
      RuntimeException e = expectThrows(RuntimeException.class, () -> transformer.transform(value));
      assertTrue(e.getCause().getMessage().startsWith("Non-canonical UUID primary key value '" + uppercaseUuid + "'"));
    }
  }

  /// A source field converted to bytes checks the strings of the UUID primary key, which the conversion hides from the
  /// conversion of the schema column. A `BYTES` source field decodes a hex string, which is never a UUID in canonical
  /// form. A source field that keeps the strings leaves the check to the conversion of the schema column. A UUID column
  /// outside the primary key is not checked.
  @Test
  public void testSourceFieldUuidPrimaryKeyMustBeCanonical() {
    String canonicalUuid = "550e8400-e29b-41d4-a716-446655440000";
    String uppercaseUuid = "550E8400-E29B-41D4-A716-446655440000";
    String hexUuid = "550e8400e29b41d4a716446655440000";
    String otherUuidColumn = "otherUuidColumn";
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(COLUMN_NAME, FieldSpec.DataType.UUID)
        .addSingleValueDimension(otherUuidColumn, FieldSpec.DataType.UUID)
        .setPrimaryKeyColumns(List.of(COLUMN_NAME))
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testTable")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .build();

    DataTypeColumnTransformer uuidTransformer =
        new DataTypeColumnTransformer(tableConfig, schema, PinotDataType.UUID, mockReader(PinotDataType.STRING));
    assertEquals(uuidTransformer.transform(canonicalUuid), UuidUtils.toBytes(canonicalUuid));
    RuntimeException e = expectThrows(RuntimeException.class, () -> uuidTransformer.transform(uppercaseUuid));
    assertTrue(e.getCause().getMessage().startsWith("Non-canonical UUID primary key value '" + uppercaseUuid + "'"));

    DataTypeColumnTransformer bytesTransformer =
        new DataTypeColumnTransformer(tableConfig, schema, PinotDataType.BYTES, mockReader(PinotDataType.STRING));
    e = expectThrows(RuntimeException.class, () -> bytesTransformer.transform(hexUuid));
    assertTrue(e.getCause().getMessage().startsWith("Non-canonical UUID primary key value '" + hexUuid + "'"));

    DataTypeColumnTransformer stringTransformer =
        new DataTypeColumnTransformer(tableConfig, schema, PinotDataType.STRING, mockReader(null));
    assertEquals(stringTransformer.transform(uppercaseUuid), uppercaseUuid);

    DataTypeColumnTransformer otherUuidTransformer = new DataTypeColumnTransformer(tableConfig, schema,
        PinotDataType.UUID, mockReader(otherUuidColumn, PinotDataType.STRING));
    assertEquals(otherUuidTransformer.transform(uppercaseUuid), UuidUtils.toBytes(canonicalUuid));
  }

  @Test
  public void testExplicitDestDataTypeConstructor() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    ColumnReader reader = mockReader(PinotDataType.STRING);
    // The explicit target type drives the conversion, independent of any field spec.
    DataTypeColumnTransformer transformer = new DataTypeColumnTransformer(tableConfig, PinotDataType.LONG, reader);

    assertFalse(transformer.isNoOp(), "STRING source, LONG dest should not be a no-op");
    assertEquals(transformer.transform("12345"), 12345L);
  }
}
