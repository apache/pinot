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
package org.apache.pinot.segment.local.recordtransformer;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder;
import org.apache.pinot.segment.local.utils.DataTypeTransformerUtils;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.PinotDataType;
import org.apache.pinot.spi.utils.UuidUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.testng.Assert.*;


public class DataTypeTransformerTest {
  private static final String COLUMN = "testColumn";

  /// The JSON parse-once cache: for a JSON column with a JSON index, the DataTypeTransformer caches the parsed Map on
  /// the row (so the index can flatten it directly) and still serializes the column value to a string. For a JSON
  /// column without a JSON index, nothing is cached.
  @Test
  public void testJsonParseOnceCache()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("jsonCol", DataType.JSON).build();
    Map<String, Object> doc = new HashMap<>();
    doc.put("a", 1);
    doc.put("b", "x");

    TableConfig withIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName("t")
        .setJsonIndexColumns(List.of("jsonCol")).build();
    GenericRow indexed = new GenericRow();
    indexed.putValue("jsonCol", doc);
    new DataTypeTransformer(withIndex, schema).transform(indexed);
    // The column value is serialized for the forward index...
    assertTrue(indexed.getValue("jsonCol") instanceof String);
    // ...and the parsed Map is cached for the JSON index to flatten directly.
    assertEquals(indexed.getParsedJsonValue("jsonCol"), doc);
    // JSON decoders store arrays nested in maps as Object[]. They remain eligible for the parsed path.
    GenericRow arrays = new GenericRow();
    arrays.putValue("jsonCol", Map.of("array", new Object[]{Map.of("n", 1), 2}));
    new DataTypeTransformer(withIndex, schema).transform(arrays);
    String arraysForwardValue = (String) arrays.getValue("jsonCol");
    JsonIndexConfig config = new JsonIndexConfig();
    assertEquals(JsonUtils.flattenParsed(arrays.getParsedJsonValue("jsonCol"), arraysForwardValue, config),
        JsonUtils.flatten(arraysForwardValue, config));

    // Avro-style leaves, and values exceeding the string path's parser limits, are cached unchanged: the JSON index
    // classifies the value and flattens the forward string instead, without another tree conversion or serialization.
    BigInteger longInteger = new BigInteger("9".repeat(StreamReadConstraints.defaults().getMaxNumberLength() + 1));
    for (Object unsafe : new Object[]{0.1f, new byte[]{1, 2, 3}, longInteger}) {
      GenericRow fallback = new GenericRow();
      fallback.putValue("jsonCol", Map.of("value", unsafe));
      new DataTypeTransformer(withIndex, schema).transform(fallback);
      assertEquals(fallback.getParsedJsonValue("jsonCol"), Map.of("value", unsafe));
      GenericRow reference = new GenericRow();
      reference.putValue("jsonCol", Map.of("value", unsafe));
      new DataTypeTransformer(new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build(), schema)
          .transform(reference);
      assertEquals(fallback.getValue("jsonCol"), reference.getValue("jsonCol"));
    }

    // No JSON index on the column -> no caching (the index, if any, would re-parse as before).
    TableConfig noIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    GenericRow unindexed = new GenericRow();
    unindexed.putValue("jsonCol", doc);
    new DataTypeTransformer(noIndex, schema).transform(unindexed);
    assertTrue(unindexed.getValue("jsonCol") instanceof String);
    assertNull(unindexed.getParsedJsonValue("jsonCol"));
  }

  /// The common case: a JSON column is fed as JSON text (e.g. a stringified log payload). With a JSON index, the
  /// transformer parses it once, caches the JsonNode for the index, and the forward-index string is byte-identical to
  /// the normal conversion. A non-JSON string falls through to the normal conversion with nothing cached.
  @Test
  public void testJsonParseOnceCacheFromString() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("jsonCol", DataType.JSON).build();
    TableConfig withIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName("t")
        .setJsonIndexColumns(List.of("jsonCol")).build();
    TableConfig noIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();

    // Includes a fractional number (BigDecimal canonicalization) and an integer to cover both flatten paths.
    for (String json : new String[]{"{\"b\":\"x\",\"a\":1}", "{\"bd\":1234567890.5,\"n\":42}"}) {
      // Reference: the same column without a JSON index serializes via the normal PinotDataType conversion.
      GenericRow reference = new GenericRow();
      reference.putValue("jsonCol", json);
      new DataTypeTransformer(noIndex, schema).transform(reference);
      assertNull(reference.getParsedJsonValue("jsonCol"));

      GenericRow row = new GenericRow();
      row.putValue("jsonCol", json);
      new DataTypeTransformer(withIndex, schema).transform(row);
      // Forward-index value is byte-identical to the normal conversion...
      assertEquals(row.getValue("jsonCol"), reference.getValue("jsonCol"));
      // ...and the parsed node is cached for the JSON index to flatten directly.
      assertTrue(row.getParsedJsonValue("jsonCol") instanceof JsonNode);
    }

    // A non-JSON string is not cached and is serialized exactly as the normal conversion would.
    GenericRow nonJsonReference = new GenericRow();
    nonJsonReference.putValue("jsonCol", "not json");
    new DataTypeTransformer(noIndex, schema).transform(nonJsonReference);
    GenericRow nonJson = new GenericRow();
    nonJson.putValue("jsonCol", "not json");
    new DataTypeTransformer(withIndex, schema).transform(nonJson);
    assertEquals(nonJson.getValue("jsonCol"), nonJsonReference.getValue("jsonCol"));
    assertNull(nonJson.getParsedJsonValue("jsonCol"));
  }

  /// A transformer that runs after DataTypeTransformer and rewrites a JSON column's value must not leave a stale parsed
  /// node cached: SanitizationTransformer trims an over-length JSON string, which has to invalidate the cache so the
  /// JSON index re-parses the trimmed forward value instead of flattening the original (full) document.
  @Test
  public void testParsedJsonCacheInvalidatedBySanitization() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("jsonCol", DataType.JSON).build();
    FieldSpec jsonSpec = schema.getFieldSpecFor("jsonCol");
    jsonSpec.setMaxLength(8);
    jsonSpec.setMaxLengthExceedStrategy(FieldSpec.MaxLengthExceedStrategy.TRIM_LENGTH);
    TableConfig withIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName("t")
        .setJsonIndexColumns(List.of("jsonCol")).build();

    GenericRow row = new GenericRow();
    row.putValue("jsonCol", "{\"a\":\"averylongvalue\",\"b\":2}");
    new DataTypeTransformer(withIndex, schema).transform(row);
    // After type transformation the full parsed node is cached for the JSON index.
    assertTrue(row.getParsedJsonValue("jsonCol") instanceof JsonNode);

    // Sanitization trims the forward-index string; the stale node must be dropped so the index re-parses the trimmed
    // value (which the forward index now holds) rather than flattening the full document.
    new SanitizationTransformer(schema).transform(row);
    assertTrue(((String) row.getValue("jsonCol")).length() <= 8);
    assertNull(row.getParsedJsonValue("jsonCol"));

    // A value within the max length is left unchanged, so its cached node survives sanitization.
    GenericRow shortRow = new GenericRow();
    shortRow.putValue("jsonCol", "{\"a\":1}");
    new DataTypeTransformer(withIndex, schema).transform(shortRow);
    new SanitizationTransformer(schema).transform(shortRow);
    assertEquals(shortRow.getValue("jsonCol"), "{\"a\":1}");
    assertTrue(shortRow.getParsedJsonValue("jsonCol") instanceof JsonNode);
    assertFalse(shortRow.isSanitized());
  }

  @Test
  public void testStandardize() {
    /// Tests for Map

    // Empty Map
    Map<String, Object> map = Map.of();
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, map, true));
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, map, false));

    // Map with single entry
    String expectedValue = "testValue";
    map = Map.of("testKey", expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, true), expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValue);

    // Map with multiple entries
    Object[] expectedValues = new Object[]{"testValue1", "testValue2"};
    map = new HashMap<>();
    map.put("testKey1", "testValue1");
    map.put("testKey2", "testValue2");
    try {
      // Should fail because Map with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, map, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEqualsNoOrder((Object[]) DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValues);

    /// Tests for List

    // Empty List
    List<Object> list = List.of();
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, list, true));
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, list, false));

    // List with single entry
    list = List.of(expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, list, true), expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, list, false), expectedValue);

    // List with multiple entries
    list = Arrays.asList(expectedValues);
    try {
      // Should fail because List with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, list, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEquals((Object[]) DataTypeTransformerUtils.standardize(COLUMN, list, false), expectedValues);

    /// Tests for Object\[\]

    // Empty Object[]
    Object[] values = new Object[0];
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, values, true));
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, values, false));

    // Object[] with single entry
    values = new Object[]{expectedValue};
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, values, true), expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, values, false), expectedValue);

    // Object[] with multiple entries
    values = new Object[]{"testValue1", "testValue2"};
    try {
      // Should fail because Object[] with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, values, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEquals((Object[]) DataTypeTransformerUtils.standardize(COLUMN, values, false), expectedValues);

    /// Tests for nested Map/List/Object\[\]

    // Map with empty List
    map = Map.of("testKey", List.of());
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, map, true));
    assertNull(DataTypeTransformerUtils.standardize(COLUMN, map, false));

    // Map with single-entry List
    map = Map.of("testKey", List.of(expectedValue));
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, true), expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValue);

    // Map with one empty Map and one single-entry Map
    map = new HashMap<>();
    map.put("testKey1", Map.of());
    map.put("testKey2", Map.of("testKey", expectedValue));
    // Can be standardized into single value because empty Map should be ignored
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, true), expectedValue);
    assertEquals(DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValue);

    // Map with multi-entries List
    map = Map.of("testKey", Arrays.asList(expectedValues));
    try {
      // Should fail because Map with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, map, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEqualsNoOrder((Object[]) DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValues);

    // Map with one empty Map, one single-entry List and one single-entry Object[]
    map = new HashMap<>();
    map.put("testKey1", Map.of());
    map.put("testKey2", List.of("testValue1"));
    map.put("testKey3", new Object[]{"testValue2"});
    try {
      // Should fail because Map with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, map, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEqualsNoOrder((Object[]) DataTypeTransformerUtils.standardize(COLUMN, map, false), expectedValues);

    // List with two single-entry Maps and one empty Map
    list = Arrays
        .asList(Map.of("testKey", "testValue1"), Map.of("testKey", "testValue2"),
            Map.of());
    try {
      // Should fail because List with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, list, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEquals((Object[]) DataTypeTransformerUtils.standardize(COLUMN, list, false), expectedValues);

    // Object[] with two single-entry Maps
    values = new Object[]{
        Map.of("testKey", "testValue1"), Map.of("testKey", "testValue2")
    };
    try {
      // Should fail because Object[] with multiple entries cannot be standardized as single value
      DataTypeTransformerUtils.standardize(COLUMN, values, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEqualsNoOrder((Object[]) DataTypeTransformerUtils.standardize(COLUMN, values, false), expectedValues);

    // Object[] with one empty Object[], one multi-entries List of nested Map/List/Object[]
    values = new Object[]{
        new Object[0], List.of(Map.of("testKey", "testValue1")),
        Map.of("testKey", Arrays.asList(new Object[]{"testValue2"}, Map.of()))
    };
    try {
      DataTypeTransformerUtils.standardize(COLUMN, values, true);
      fail();
    } catch (Exception e) {
      // Expected
    }
    assertEqualsNoOrder((Object[]) DataTypeTransformerUtils.standardize(COLUMN, values, false), expectedValues);
  }

  /// Verifies that non-canonical (uppercase) UUID strings in upsert/dedup primary key columns are rejected,
  /// while canonical lowercase UUIDs are accepted, and non-primary-key UUID columns are unaffected.
  @Test
  public void testUuidUpsertPrimaryKeyCanonicalValidation() {
    String uuidCol = "uuidPk";
    String nonPkUuidCol = "uuidOther";
    String canonicalUuid = "550e8400-e29b-41d4-a716-446655440000";
    String uppercaseUuid = "550E8400-E29B-41D4-A716-446655440000";
    // Dash-less 32-hex and whitespace-padded forms are accepted by UuidUtils.toBytes(String) (and would normalise to
    // the same bytes), but they are NOT canonical and route to a different Kafka partition, so they must be rejected.
    String noDashUuid = "550e8400e29b41d4a716446655440000";
    String whitespaceUuid = " 550e8400-e29b-41d4-a716-446655440000 ";

    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(uuidCol, DataType.UUID)
        .addSingleValueDimension(nonPkUuidCol, DataType.UUID)
        .setPrimaryKeyColumns(List.of(uuidCol))
        .build();
    TableConfig upsertTableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testUpsertUuid")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .build();

    DataTypeTransformer upsertTransformer = new DataTypeTransformer(upsertTableConfig, schema);

    // Canonical lowercase UUID primary key: accepted
    GenericRow canonicalRow = new GenericRow();
    canonicalRow.putValue(uuidCol, canonicalUuid);
    canonicalRow.putValue(nonPkUuidCol, canonicalUuid);
    upsertTransformer.transform(canonicalRow); // must not throw

    // Non-canonical uppercase UUID primary key: rejected
    GenericRow uppercaseRow = new GenericRow();
    uppercaseRow.putValue(uuidCol, uppercaseUuid);
    uppercaseRow.putValue(nonPkUuidCol, canonicalUuid);
    try {
      upsertTransformer.transform(uppercaseRow);
      fail("Expected RuntimeException for non-canonical UUID primary key in upsert table");
    } catch (RuntimeException e) {
      // Expected: DataTypeTransformer wraps the IllegalArgumentException in a RuntimeException
    }

    // Dash-less 32-hex UUID primary key: rejected (parses via UuidUtils.toBytes hex fallback, but not canonical)
    GenericRow noDashRow = new GenericRow();
    noDashRow.putValue(uuidCol, noDashUuid);
    noDashRow.putValue(nonPkUuidCol, canonicalUuid);
    try {
      upsertTransformer.transform(noDashRow);
      fail("Expected RuntimeException for dash-less UUID primary key in upsert table");
    } catch (RuntimeException e) {
      // Expected
    }

    // Whitespace-padded UUID primary key: rejected
    GenericRow whitespaceRow = new GenericRow();
    whitespaceRow.putValue(uuidCol, whitespaceUuid);
    whitespaceRow.putValue(nonPkUuidCol, canonicalUuid);
    try {
      upsertTransformer.transform(whitespaceRow);
      fail("Expected RuntimeException for whitespace-padded UUID primary key in upsert table");
    } catch (RuntimeException e) {
      // Expected
    }

    // Non-canonical uppercase UUID in a NON-primary-key column: accepted (no restriction)
    GenericRow nonPkUppercaseRow = new GenericRow();
    nonPkUppercaseRow.putValue(uuidCol, canonicalUuid);
    nonPkUppercaseRow.putValue(nonPkUuidCol, uppercaseUuid);
    upsertTransformer.transform(nonPkUppercaseRow); // must not throw

    // For a non-upsert table, non-canonical UUID in primary-key column is also accepted
    TableConfig offlineTableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("testOfflineUuid").build();
    DataTypeTransformer offlineTransformer = new DataTypeTransformer(offlineTableConfig, schema);
    GenericRow offlineUppercaseRow = new GenericRow();
    offlineUppercaseRow.putValue(uuidCol, uppercaseUuid);
    offlineUppercaseRow.putValue(nonPkUuidCol, uppercaseUuid);
    offlineTransformer.transform(offlineUppercaseRow); // must not throw

    // A present-but-disabled upsert config (Mode.NONE) must not enforce the canonical-PK restriction
    TableConfig disabledUpsertTableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testDisabledUpsertUuid")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.NONE))
        .build();
    DataTypeTransformer disabledUpsertTransformer = new DataTypeTransformer(disabledUpsertTableConfig, schema);
    GenericRow disabledUpsertUppercaseRow = new GenericRow();
    disabledUpsertUppercaseRow.putValue(uuidCol, uppercaseUuid);
    disabledUpsertUppercaseRow.putValue(nonPkUuidCol, canonicalUuid);
    disabledUpsertTransformer.transform(disabledUpsertUppercaseRow); // must not throw

    // A present-but-disabled dedup config must not enforce the canonical-PK restriction either
    TableConfig disabledDedupTableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testDisabledDedupUuid")
        .setDedupConfig(new DedupConfig(false, null))
        .build();
    DataTypeTransformer disabledDedupTransformer = new DataTypeTransformer(disabledDedupTableConfig, schema);
    GenericRow disabledDedupUppercaseRow = new GenericRow();
    disabledDedupUppercaseRow.putValue(uuidCol, uppercaseUuid);
    disabledDedupUppercaseRow.putValue(nonPkUuidCol, canonicalUuid);
    disabledDedupTransformer.transform(disabledDedupUppercaseRow); // must not throw
  }

  /// JSON floats are decoded as BigDecimal. A decoded 0.0 must become boolean false (internal 0) through
  /// schema conversion, not true: BigDecimal.equals() is scale-sensitive, so 0.0 does not equal ZERO.
  @Test
  public void testTransformBigDecimalToBoolean() {
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new BigDecimal("0.0"), PinotDataType.BOOLEAN), 0);
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new BigDecimal("-0.0"), PinotDataType.BOOLEAN), 0);
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new BigDecimal("0E+3"), PinotDataType.BOOLEAN), 0);
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new BigDecimal("1.5"), PinotDataType.BOOLEAN), 1);

    // Mixed-type MV array (e.g. JSON [0.0, 1]): source type comes from the first element only.
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new Object[]{new BigDecimal("0.0"), 1},
        PinotDataType.BOOLEAN_ARRAY), new Integer[]{0, 1});
  }

  /// Mixed-type MV arrays from JSON (e.g. [1.5, 2] decodes to BigDecimal + Integer) must convert to STRING
  /// per element: no ClassCastException, and BigDecimal elements keep plain (non-exponent) form.
  @Test
  public void testTransformMixedTypeArrayToString() {
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new Object[]{new BigDecimal("1.5"), 2},
        PinotDataType.STRING_ARRAY), new String[]{"1.5", "2"});
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, new Object[]{2, new BigDecimal("1E+7")},
        PinotDataType.STRING_ARRAY), new String[]{"2", "10000000"});
  }

  @Test
  public void testTransformDecodedMixedNumericArrays()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addMultiValueDimension("decimals", FieldSpec.DataType.BIG_DECIMAL)
        .addMultiValueDimension("strings", FieldSpec.DataType.STRING)
        .addSingleValueDimension("flag", FieldSpec.DataType.BOOLEAN).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("test").build();
    DataTypeTransformer transformer = new DataTypeTransformer(tableConfig, schema);
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    decoder.init(Map.of(), schema.getPhysicalColumnNames(), "testTopic");

    for (String zero : List.of("0.0", "-0.0", "0E+3")) {
      String json = "{\"decimals\":[1.50,null,2],\"strings\":[2,1E+7],\"flag\":" + zero + "}";
      GenericRow row = decoder.decode(json.getBytes(UTF_8), new GenericRow());
      transformer.transform(row);
      assertEquals(row.getValue("decimals"), new BigDecimal[]{new BigDecimal("1.50"), BigDecimal.valueOf(2)});
      assertEquals(row.getValue("strings"), new String[]{"2", "10000000"});
      assertEquals(row.getValue("flag"), 0);
    }
    GenericRow empty = decoder.decode("{\"decimals\":[]}".getBytes(UTF_8), new GenericRow());
    transformer.transform(empty);
    assertNull(empty.getValue("decimals"));
  }

  /// Out-of-range JSON floats saturate in INT and LONG columns, as they did when JSON floats were decoded as
  /// Double, instead of wrapping around.
  @Test
  public void testTransformDecodedOutOfRangeDecimals()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("i", FieldSpec.DataType.INT)
        .addSingleValueDimension("l", FieldSpec.DataType.LONG)
        .addSingleValueDimension("negI", FieldSpec.DataType.INT)
        .addSingleValueDimension("negL", FieldSpec.DataType.LONG)
        .addMultiValueDimension("ints", FieldSpec.DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("test").build();
    DataTypeTransformer transformer = new DataTypeTransformer(tableConfig, schema);
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    decoder.init(Map.of(), schema.getPhysicalColumnNames(), "testTopic");

    String json = "{\"i\":3000000000.0,\"l\":1e19,\"negI\":-3000000000.0,\"negL\":-1e19,"
        + "\"ints\":[3000000000.0,1]}";
    GenericRow row = decoder.decode(json.getBytes(UTF_8), new GenericRow());
    assertTrue(row.getValue("i") instanceof BigDecimal);
    transformer.transform(row);
    assertEquals(row.getValue("i"), Integer.MAX_VALUE);
    assertEquals(row.getValue("l"), Long.MAX_VALUE);
    assertEquals(row.getValue("negI"), Integer.MIN_VALUE);
    assertEquals(row.getValue("negL"), Long.MIN_VALUE);
    assertEquals(row.getValue("ints"), new Integer[]{Integer.MAX_VALUE, 1});
  }

  /// Out-of-range decimals saturate per element in MV columns whatever the first element's type: the conversion
  /// infers the array's source type from the first element only, so `[1, 1e19]` converts as an INT array.
  @Test
  public void testTransformDecodedMixedOutOfRangeArrays()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addMultiValueDimension("l", FieldSpec.DataType.LONG)
        .addMultiValueDimension("l2", FieldSpec.DataType.LONG)
        .addMultiValueDimension("i", FieldSpec.DataType.INT)
        .addMultiValueDimension("i2", FieldSpec.DataType.INT)
        .addMultiValueDimension("i3", FieldSpec.DataType.INT)
        .addMultiValueDimension("t", FieldSpec.DataType.TIMESTAMP)
        .addMultiValueDimension("t2", FieldSpec.DataType.TIMESTAMP).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("test").build();
    DataTypeTransformer transformer = new DataTypeTransformer(tableConfig, schema);
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    decoder.init(Map.of(), schema.getPhysicalColumnNames(), "testTopic");

    String json = "{\"l\":[1,1e19],\"l2\":[1e19,1],\"i\":[1,3000000000.0],\"i2\":[3000000000.0,1],"
        + "\"i3\":[2147483648,3000000000.0],\"t\":[1700000000000,1e19],\"t2\":[-1e19,1700000000000]}";
    GenericRow row = decoder.decode(json.getBytes(UTF_8), new GenericRow());
    transformer.transform(row);
    assertEquals(row.getValue("l"), new Long[]{1L, Long.MAX_VALUE});
    assertEquals(row.getValue("l2"), new Long[]{Long.MAX_VALUE, 1L});
    assertEquals(row.getValue("i"), new Integer[]{1, Integer.MAX_VALUE});
    assertEquals(row.getValue("i2"), new Integer[]{Integer.MAX_VALUE, 1});
    // 2147483648 is a JSON integer, decoded as a Long, which narrows to INT by wrapping exactly as before JSON floats
    // were decoded as BigDecimal. Only the decimal element saturates.
    assertEquals(row.getValue("i3"), new Integer[]{Integer.MIN_VALUE, Integer.MAX_VALUE});
    assertEquals(row.getValue("t"), new Long[]{1700000000000L, Long.MAX_VALUE});
    assertEquals(row.getValue("t2"), new Long[]{Long.MIN_VALUE, 1700000000000L});
  }

  /// Saturation covers boxed and primitive destination arrays and typed source arrays, and never modifies the
  /// caller's array.
  @Test
  public void testTransformOutOfRangeDecimalArrays() {
    BigDecimal tooLarge = new BigDecimal("1E+19");
    Object[] values = {1, tooLarge};
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, values, PinotDataType.LONG_ARRAY),
        new Long[]{1L, Long.MAX_VALUE});
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, values, PinotDataType.PRIMITIVE_LONG_ARRAY),
        new long[]{1L, Long.MAX_VALUE});
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, values, PinotDataType.PRIMITIVE_INT_ARRAY),
        new int[]{1, Integer.MAX_VALUE});
    BigDecimal[] decimals = {new BigDecimal("-3000000000.5"), new BigDecimal("2.5")};
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, decimals, PinotDataType.INT_ARRAY),
        new Integer[]{Integer.MIN_VALUE, 2});
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, decimals, PinotDataType.TIMESTAMP_ARRAY),
        new Long[]{-3000000000L, 2L});
    assertEquals(values, new Object[]{1, tooLarge});
    assertEquals(decimals, new BigDecimal[]{new BigDecimal("-3000000000.5"), new BigDecimal("2.5")});
    // Destinations other than INT, LONG and TIMESTAMP keep the decimal unchanged.
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, tooLarge, PinotDataType.BIG_DECIMAL), tooLarge);
    assertEquals(DataTypeTransformerUtils.transformValue(COLUMN, tooLarge, PinotDataType.DOUBLE), 1e19);
  }

  /// `1e-10001` decodes to `Double` 0.0 (its scale is out of bounds), so `[1e-10001, 1.5]` mixes `Double` and
  /// `BigDecimal`. Each element must convert by its own type in MV BOOLEAN and TIMESTAMP columns.
  @Test
  public void testTransformDecodedMixedDoubleAndDecimalArrays()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addMultiValueDimension("b", FieldSpec.DataType.BOOLEAN)
        .addMultiValueDimension("b2", FieldSpec.DataType.BOOLEAN)
        .addMultiValueDimension("t", FieldSpec.DataType.TIMESTAMP).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("test").build();
    DataTypeTransformer transformer = new DataTypeTransformer(tableConfig, schema);
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    decoder.init(Map.of(), schema.getPhysicalColumnNames(), "testTopic");

    String json = "{\"b\":[1e-10001,1.5],\"b2\":[1.5,1e-10001],\"t\":[1e-10001,1.5]}";
    GenericRow row = decoder.decode(json.getBytes(UTF_8), new GenericRow());
    assertEquals(row.getValue("b"), new Object[]{0.0, new BigDecimal("1.5")});
    transformer.transform(row);
    assertEquals(row.getValue("b"), new Integer[]{0, 1});
    assertEquals(row.getValue("b2"), new Integer[]{1, 0});
    assertEquals(row.getValue("t"), new Long[]{0L, 1L});
  }

  /// Verifies that the canonical check of a UUID primary key runs on the standardized value, so a UUID string wrapped
  /// in a single-entry `List` or `Object[]` is checked the same way as the string itself, with and without
  /// `continueOnError`.
  @Test
  public void testUuidUpsertPrimaryKeyCanonicalValidationOfWrappedValue() {
    String uuidCol = "uuidPk";
    String canonicalUuid = "550e8400-e29b-41d4-a716-446655440000";
    String uppercaseUuid = "550E8400-E29B-41D4-A716-446655440000";
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(uuidCol, DataType.UUID)
        .setPrimaryKeyColumns(List.of(uuidCol))
        .build();
    TableConfig upsertTableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testUpsertUuid")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .build();
    DataTypeTransformer upsertTransformer = new DataTypeTransformer(upsertTableConfig, schema);

    GenericRow canonicalRow = new GenericRow();
    canonicalRow.putValue(uuidCol, List.of(canonicalUuid));
    upsertTransformer.transform(canonicalRow);
    assertEquals(canonicalRow.getValue(uuidCol), UuidUtils.toBytes(canonicalUuid));

    for (Object uppercaseValue : List.of(List.of(uppercaseUuid), new Object[]{uppercaseUuid})) {
      GenericRow uppercaseRow = new GenericRow();
      uppercaseRow.putValue(uuidCol, uppercaseValue);
      RuntimeException e = expectThrows(RuntimeException.class, () -> upsertTransformer.transform(uppercaseRow));
      assertTrue(e.getCause().getMessage().startsWith("Non-canonical UUID primary key value '" + uppercaseUuid + "'"));
    }

    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setContinueOnError(true);
    TableConfig continueOnErrorTableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName("testUpsertUuid")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setIngestionConfig(ingestionConfig)
        .build();
    DataTypeTransformer continueOnErrorTransformer = new DataTypeTransformer(continueOnErrorTableConfig, schema);
    GenericRow uppercaseRow = new GenericRow();
    uppercaseRow.putValue(uuidCol, List.of(uppercaseUuid));
    continueOnErrorTransformer.transform(uppercaseRow);
    assertNull(uppercaseRow.getValue(uuidCol));
    assertTrue(uppercaseRow.isIncomplete());
  }
}
