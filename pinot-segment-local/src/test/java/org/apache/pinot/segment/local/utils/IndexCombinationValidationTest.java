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
package org.apache.pinot.segment.local.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.CompressionCodec;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.FieldConfig.IndexType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TimestampConfig;
import org.apache.pinot.spi.config.table.ingestion.AggregationConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;


/// Exhaustive tests for all valid and invalid combinations of:
/// - Forward index encoding: DICTIONARY vs RAW
/// - Dictionary: enabled (default), disabled (noDictionaryColumns), or explicit (indexes.dictionary)
/// - Secondary indexes: inverted, FST, IFST, range, text, JSON, bloom filter
/// - Column data types: STRING (SV), INT (SV), INT (MV), FLOAT (SV)
///
/// The core invariant under test: any column that uses an index requiring a dictionary
/// (inverted, FST, IFST) must have an explicit dictionary config when the forward index is raw.
public class IndexCombinationValidationTest {

  private static final String TABLE_NAME = "testTable";
  private static final String STR_COL = "strCol";   // STRING SV
  private static final String INT_COL = "intCol";   // INT SV
  private static final String INT_MV_COL = "intMvCol"; // INT MV
  private static final String FLOAT_COL = "floatCol"; // FLOAT SV
  private static final String BIG_DECIMAL_COL = "bigDecimalCol"; // BIG_DECIMAL SV

  private static final Schema SCHEMA = new Schema.SchemaBuilder()
      .setSchemaName(TABLE_NAME)
      .addSingleValueDimension(STR_COL, DataType.STRING)
      .addSingleValueDimension(INT_COL, DataType.INT)
      .addMultiValueDimension(INT_MV_COL, DataType.INT)
      .addSingleValueDimension(FLOAT_COL, DataType.FLOAT)
      .addSingleValueDimension(BIG_DECIMAL_COL, DataType.BIG_DECIMAL)
      .build();

  // ----- helpers -----

  /// Build a FieldConfig with an explicit dictionary node in the indexes section.
  private static FieldConfig rawWithExplicitDict(String col, List<IndexType> indexes) {
    ObjectNode indexesNode = JsonUtils.newObjectNode();
    indexesNode.set("dictionary", JsonUtils.newObjectNode());
    return fieldConfig(col, EncodingType.RAW, null, indexes, null, null, indexesNode, null, null);
  }

  private static FieldConfig fieldConfig(String name, EncodingType encodingType, IndexType indexType,
      CompressionCodec compressionCodec, Map<String, String> properties) {
    return fieldConfig(name, encodingType, indexType, null, compressionCodec, null, null, properties, null);
  }

  private static FieldConfig fieldConfig(String name, EncodingType encodingType, List<IndexType> indexTypes,
      CompressionCodec compressionCodec, Map<String, String> properties) {
    return fieldConfig(name, encodingType, null, indexTypes, compressionCodec, null, null, properties, null);
  }

  private static FieldConfig fieldConfig(String name, EncodingType encodingType, IndexType indexType,
      List<IndexType> indexTypes, CompressionCodec compressionCodec, TimestampConfig timestampConfig,
      JsonNode indexes, Map<String, String> properties, JsonNode tierOverwrites) {
    ObjectNode indexesNode = withForwardEncoding(indexes, encodingType);
    if (compressionCodec != null) {
      withForwardCompression(indexesNode, compressionCodec);
    }
    if (properties != null) {
      withForwardProperties(indexesNode, properties);
    }
    return new FieldConfig(name, null, indexType, indexTypes, null, timestampConfig, indexesNode, null,
        tierOverwrites);
  }

  private static ObjectNode withForwardEncoding(JsonNode indexes, EncodingType encodingType) {
    ObjectNode indexesNode =
        indexes != null && indexes.isObject() ? (ObjectNode) indexes.deepCopy() : JsonUtils.newObjectNode();
    ObjectNode forward;
    if (indexesNode.has("forward") && indexesNode.get("forward").isObject()) {
      forward = (ObjectNode) indexesNode.get("forward");
    } else {
      forward = JsonUtils.newObjectNode();
      indexesNode.set("forward", forward);
    }
    forward.put("encodingType", encodingType.name());
    return indexesNode;
  }

  private static void withForwardCompression(ObjectNode indexes, CompressionCodec compressionCodec) {
    forwardNode(indexes).put("compressionCodec", compressionCodec.name());
  }

  private static void withForwardProperties(ObjectNode indexes, Map<String, String> properties) {
    ObjectNode forward = forwardNode(indexes);
    for (Map.Entry<String, String> entry : properties.entrySet()) {
      switch (entry.getKey()) {
        case FieldConfig.FORWARD_INDEX_DISABLED:
          forward.put("disabled", Boolean.parseBoolean(entry.getValue()));
          break;
        case FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY:
          forward.put("deriveNumDocsPerChunk", Boolean.parseBoolean(entry.getValue()));
          break;
        case FieldConfig.RAW_INDEX_WRITER_VERSION:
          forward.put("rawIndexWriterVersion", Integer.parseInt(entry.getValue()));
          break;
        default:
          forward.put(entry.getKey(), entry.getValue());
          break;
      }
    }
  }

  private static ObjectNode forwardNode(ObjectNode indexes) {
    if (indexes.has("forward") && indexes.get("forward").isObject()) {
      return (ObjectNode) indexes.get("forward");
    }
    ObjectNode forward = JsonUtils.newObjectNode();
    indexes.set("forward", forward);
    return forward;
  }

  /// Validate and expect success.
  private static void assertValid(TableConfig tableConfig) {
    try {
      TableConfigUtils.validate(tableConfig, SCHEMA);
    } catch (Exception e) {
      fail("Expected validation to pass but got: " + e.getMessage(), e);
    }
  }

  /// Validate and expect failure containing the given message fragment.
  private static void assertInvalid(TableConfig tableConfig, String errorFragment) {
    try {
      TableConfigUtils.validate(tableConfig, SCHEMA);
      fail("Expected validation to fail with: " + errorFragment);
    } catch (Exception e) {
      assertTrue(e.getMessage() != null && e.getMessage().contains(errorFragment),
          "Expected '" + errorFragment + "' in error but got: " + e.getMessage());
    }
  }

  /// Validate and expect failure containing any one of the given message fragments. Used when the same misconfig is
  /// caught by multiple validation checks and the order of checks (and hence which error surfaces) is not
  /// guaranteed across releases. For example, "raw forward + inverted with no explicit dictionary" can be flagged
  /// either by `validateExplicitDictionaryForRawForwardIndex` ("require a dictionary") or by the older legacy
  /// check that ran from `InvertedIndexType.validate` ("without dictionary"); both reject the same scenario.
  private static void assertInvalidContains(TableConfig tableConfig, String... errorFragments) {
    try {
      TableConfigUtils.validate(tableConfig, SCHEMA);
      fail("Expected validation to fail with one of: " + String.join(" | ", errorFragments));
    } catch (Exception e) {
      String message = e.getMessage();
      boolean matched = false;
      if (message != null) {
        for (String fragment : errorFragments) {
          if (message.contains(fragment)) {
            matched = true;
            break;
          }
        }
      }
      assertTrue(matched,
          "Expected any of [" + String.join(" | ", errorFragments) + "] in error but got: " + message);
    }
  }

  // ============================================================
  // 1. Dictionary-requiring indexes (inverted / FST / IFST)
  //    with dictionary-encoded forward index
  // ============================================================

  @Test
  public void testDictEncodedWithInvertedIndexPasses() {
    // dict-encoded forward + inverted: standard, always valid
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(STR_COL)).build();
    assertValid(tc);
  }

  @Test
  public void testDictEncodedWithFstIndexPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.DICTIONARY, IndexType.FST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc)).build();
    assertValid(tc);
  }

  @Test
  public void testDictEncodedWithInvertedAndTextAndBloomPasses() {
    // multiple indexes on a dict-encoded column
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(STR_COL))
        .setBloomFilterColumns(List.of(STR_COL))
        .build();
    assertValid(tc);
  }

  // ============================================================
  // 2. RAW forward index without explicit dictionary
  //    + inverted/FST/IFST index → FAILS (all require a dictionary)
  // ============================================================

  @Test
  public void testRawWithInvertedIndexNoExplicitDictFails() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setInvertedIndexColumns(List.of(STR_COL))
        .build();
    assertInvalidContains(tc, "require a dictionary", "without dictionary");
  }

  @Test
  public void testRawWithInvertedIndexIntColumnNoExplicitDictFails() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_COL))
        .setInvertedIndexColumns(List.of(INT_COL))
        .build();
    assertInvalidContains(tc, "require a dictionary", "without dictionary");
  }

  @Test
  public void testRawWithFstIndexNoExplicitDictFails() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.FST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "dictionary");
  }

  @Test
  public void testRawWithIfstIndexNoExplicitDictFails() {
    // IFSTIndexType.validate() fires: "Cannot create IFST index on column: <col> without dictionary"
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.IFST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "dictionary");
  }

  @Test
  public void testRawWithMultipleDictRequiringIndexesNoExplicitDictFails() {
    // Both inverted and FST require dictionary; at least one validator fires mentioning "dictionary"
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, null, List.of(IndexType.FST),
        null, null, null, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setInvertedIndexColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "dictionary");
  }

  // ============================================================
  // 3. RAW forward index WITH explicit dictionary
  //    + dictionary-requiring indexes → must PASS
  // ============================================================

  @Test
  public void testRawWithExplicitDictAndInvertedIndexPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithExplicitDictAndFstIndexPasses() {
    assertValid(new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(rawWithExplicitDict(STR_COL, List.of(IndexType.FST))))
        .build());
  }

  @Test
  public void testRawWithExplicitDictAndIfstIndexPasses() {
    assertValid(new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(rawWithExplicitDict(STR_COL, List.of(IndexType.IFST))))
        .build());
  }

  @Test
  public void testRawWithExplicitDictAndInvertedPlusFstPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, null, List.of(IndexType.FST),
        null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithExplicitDictAndInvertedIndexIntColumnPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  // ============================================================
  // 4. RAW forward index with indexes that do NOT require dict
  //    (text, bloom, JSON, range-on-numeric) → must PASS
  // ============================================================

  @Test
  public void testRawWithTextIndexNoDictPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.TEXT, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithBloomFilterNoDictPasses() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setBloomFilterColumns(List.of(STR_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithJsonIndexStringColumnNoDictPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.JSON, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithRangeIndexNumericColumnNoDictPasses() {
    // Range index on numeric (INT) column does NOT require a dictionary
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_COL))
        .setRangeIndexColumns(List.of(INT_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithRangeIndexFloatColumnNoDictPasses() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(FLOAT_COL))
        .setRangeIndexColumns(List.of(FLOAT_COL))
        .build();
    assertValid(tc);
  }

  // ============================================================
  // 5. Range index on non-numeric column: requires dictionary
  // ============================================================

  @Test
  public void testDictWithRangeIndexStringColumnPasses() {
    // dict-encoded STRING + range: valid
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(List.of(STR_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithRangeIndexStringColumnNoDictFails() {
    // RAW STRING + range without dict: invalid (range on non-numeric needs dict)
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setRangeIndexColumns(List.of(STR_COL))
        .build();
    assertInvalid(tc, "Cannot create range index on non-numeric column");
  }

  @Test
  public void testRawWithRangeIndexStringColumnWithExplicitDictPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testDictWithRangeIndexBigDecimalColumnPasses() {
    // dict-encoded BIG_DECIMAL + range: the range index is built over dictionary ids
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(List.of(BIG_DECIMAL_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithRangeIndexBigDecimalColumnNoDictFails() {
    // RAW BIG_DECIMAL + range without dict: BIG_DECIMAL is numeric, but neither range index creator supports raw
    // BIG_DECIMAL values, so segment creation would fail
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(BIG_DECIMAL_COL))
        .setRangeIndexColumns(List.of(BIG_DECIMAL_COL))
        .build();
    assertInvalid(tc, "Cannot create range index on BIG_DECIMAL column");
  }

  @Test
  public void testRawWithRangeIndexBigDecimalColumnWithExplicitDictPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = new FieldConfig(BIG_DECIMAL_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(List.of(BIG_DECIMAL_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  // ============================================================
  // 6. Multi-value column combinations
  // ============================================================

  @Test
  public void testDictMvWithInvertedIndexPasses() {
    // MV INT + dict + inverted: valid
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_MV_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawMvWithInvertedIndexNoDictFails() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_MV_COL))
        .setInvertedIndexColumns(List.of(INT_MV_COL))
        .build();
    assertInvalidContains(tc, "require a dictionary", "without dictionary");
  }

  @Test
  public void testRawMvWithInvertedIndexWithExplicitDictPasses() {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(INT_MV_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_MV_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testFstIndexMvColumnFails() {
    // FST on MV column is never valid regardless of encoding
    FieldConfig fc = fieldConfig(INT_MV_COL, EncodingType.DICTIONARY, IndexType.FST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "Cannot create FST index on multi-value column");
  }

  // ============================================================
  // 7. Multiple columns: one valid, one invalid
  // ============================================================

  @Test
  public void testMixedColumnsOneRawInvertedNoDictFails() {
    // strCol is raw + inverted without dict → fails; intCol is dict + inverted → valid on its own
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setInvertedIndexColumns(Arrays.asList(STR_COL, INT_COL))
        .build();
    assertInvalidContains(tc, "require a dictionary", "without dictionary");
  }

  @Test
  public void testMixedColumnsAllValidPasses() {
    // strCol: raw + text (no dict required); intCol: dict + inverted; floatCol: dict + range
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.TEXT, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setInvertedIndexColumns(List.of(INT_COL))
        .setRangeIndexColumns(List.of(FLOAT_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testMixedColumnsRawDictAndRawNoDictInvertedOnlyFails() {
    // strCol: raw + explicit dict + inverted (valid); intCol: raw + no dict + inverted → fails
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, null, null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_COL))
        .setInvertedIndexColumns(Arrays.asList(STR_COL, INT_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalidContains(tc, "require a dictionary", "without dictionary");
  }

  // ============================================================
  // 8. Forward index disabled combinations
  // ============================================================

  @Test
  public void testForwardIndexDisabledWithDictAndInvertedPasses() {
    // Forward index disabled but dictionary + inverted still enabled: valid
    ObjectNode indexes = JsonUtils.newObjectNode();
    ObjectNode fwdDisabled = JsonUtils.newObjectNode();
    fwdDisabled.put("disabled", true);
    indexes.set("forward", fwdDisabled);
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.DICTIONARY, null,
        null, null, null, indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testLegacyForwardIndexDisabledIgnoresNestedRawEncoding() {
    FieldConfig fieldConfig = new FieldConfig(STR_COL, null, null, null, null, null,
        withForwardEncoding(null, EncodingType.RAW), Map.of(FieldConfig.FORWARD_INDEX_DISABLED, "true"), null);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fieldConfig))
        .build();
    assertValid(tableConfig);
  }

  // ============================================================
  // 9. Compression codec validation
  // ============================================================

  @Test
  public void testRawWithLz4CodecPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.LZ4, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithSnappyCodecPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.SNAPPY, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithZstdCodecPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.ZSTANDARD, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithClpCodecStringColumnPasses() {
    // CLP codecs are valid for raw STRING columns
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.CLP, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testRawWithClpCodecNonStringColumnFails() {
    // CLP is only valid on STRING stored type
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.CLP, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "CLP");
  }

  @Test
  public void testDeltaDeltaCodecNonNumericColumnFails() {
    // DELTADELTA only valid on INT/LONG columns
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, (IndexType) null, CompressionCodec.DELTADELTA, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "DELTADELTA can only be used on INT/LONG");
  }

  @Test
  public void testDeltaDeltaCodecRawWithExplicitDictFails() {
    // EncodingType.RAW + explicit dictionary + DELTADELTA codec is rejected by ForwardIndexType.validate:
    // when the dictionary is enabled (regardless of forward-index encoding), the codec must be applicable to a
    // dict-encoded index. DELTADELTA is applicable to neither raw nor dict-encoded forward indexes (it is a
    // dict-id stream codec), so the validation surfaces the dict-encoded message even though the column will end
    // up with a RAW forward index alongside the standalone dictionary at segment-creation time.
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.RAW, null, null, CompressionCodec.DELTADELTA, null,
        indexes, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "DELTADELTA");
  }

  // ============================================================
  // 10. Index type restrictions by data type / cardinality
  // ============================================================

  @Test
  public void testFstIndexNonStringColumnFails() {
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.DICTIONARY, IndexType.FST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "Cannot create FST index on column: " + INT_COL + " of stored type other than STRING");
  }

  @Test
  public void testTextIndexNonStringColumnFails() {
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.DICTIONARY, IndexType.TEXT, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "Cannot create TEXT index on column: " + INT_COL + " of stored type other than STRING");
  }

  @Test
  public void testTextIndexStringColumnRawPasses() {
    // Text index does not require dictionary
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.TEXT, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testTextIndexStringColumnDictPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.DICTIONARY, IndexType.TEXT, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testJsonIndexStringColumnRawPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.JSON, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testJsonIndexStringColumnDictPasses() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.DICTIONARY, IndexType.JSON, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertValid(tc);
  }

  @Test
  public void testJsonIndexIntColumnFails() {
    // JSON index not valid on non-STRING/non-MAP column
    FieldConfig fc = fieldConfig(INT_COL, EncodingType.DICTIONARY, IndexType.JSON, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(fc))
        .build();
    assertInvalid(tc, "Cannot create JSON index on column: " + INT_COL);
  }

  // ============================================================
  // 11. Bloom filter combinations
  // ============================================================

  @Test
  public void testBloomFilterDictEncodedPasses() {
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setBloomFilterColumns(List.of(INT_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testBloomFilterRawEncodedPasses() {
    // Bloom filter does not require dictionary
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(INT_COL))
        .setBloomFilterColumns(List.of(INT_COL))
        .build();
    assertValid(tc);
  }

  @Test
  public void testBloomFilterAllTypesRawPasses() {
    // Bloom filter is valid on all types (except BOOLEAN) without dictionary
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList(STR_COL, INT_COL, FLOAT_COL))
        .setBloomFilterColumns(Arrays.asList(STR_COL, INT_COL, FLOAT_COL))
        .build();
    assertValid(tc);
  }

  // ============================================================
  // 12. Error message quality: FST index without dict must name the index type
  // ============================================================

  @Test
  public void testErrorMessageNamesFstIndex() {
    FieldConfig fc = fieldConfig(STR_COL, EncodingType.RAW, IndexType.FST, null, null);
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(STR_COL))
        .setFieldConfigList(List.of(fc))
        .build();
    try {
      TableConfigUtils.validate(tc, SCHEMA);
      fail("Expected validation to fail");
    } catch (Exception e) {
      // FstIndexType.validate() fires: "Cannot create FST index on column: <col> without dictionary"
      String msg = e.getMessage();
      assertTrue(msg.contains(STR_COL), "Error should name the column");
      assertTrue(msg.contains("without dictionary"), "Error should explain the problem");
    }
  }

  // ============================================================
  // 13. BitSliced range index (version 2) on ingestion-aggregated columns
  //     Ingestion-time metrics aggregation forces its aggregated metric columns to be no-dictionary and does not
  //     track their min/max during consumption. The value domain is recovered by scanning the sealed forward index
  //     at segment build time (see MutableNoDictColumnStatistics), so the combination is supported and must pass
  //     table-config validation.
  // ============================================================

  private static final String AGG_METRIC_COL = "m1";     // LONG metric, aggregation destination
  private static final String AGG_SOURCE_COL = "s1";     // INT dimension, aggregation source
  private static final String TIME_COL = "ts";           // realtime tables require a time column

  /// Schema with a metric (aggregation destination), a dimension source column, and a time column.
  private static Schema aggregationSchema() {
    return new Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension(AGG_SOURCE_COL, DataType.INT)
        .addMetric(AGG_METRIC_COL, DataType.LONG)
        .addDateTime(TIME_COL, DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
  }

  private static Map<String, String> streamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "test");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");
    return streamConfigs;
  }

  /// REALTIME table builder wired with a stream config and time column so full validation can run.
  private static TableConfigBuilder realtimeBuilder() {
    return new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setStreamConfigs(streamConfigs());
  }

  /// IngestionConfig that aggregates `SUM(s1)` into the no-dictionary metric column `m1`.
  private static IngestionConfig sumAggregationIngestionConfig() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setAggregationConfigs(
        List.of(new AggregationConfig(AGG_METRIC_COL, "SUM(" + AGG_SOURCE_COL + ")")));
    return ingestionConfig;
  }

  private static void assertValid(TableConfig tableConfig, Schema schema) {
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Expected validation to pass but got: " + e.getMessage(), e);
    }
  }

  @Test
  public void testRangeIndexOnIngestionAggregatedColumnPasses() {
    // aggregationConfigs (SUM into a no-dictionary metric column) + BitSliced range index on that metric column.
    // Min/max are recovered at segment build time, so this combination is accepted.
    TableConfig tc = realtimeBuilder()
        .setIngestionConfig(sumAggregationIngestionConfig())
        .setNoDictionaryColumns(List.of(AGG_METRIC_COL))
        .setRangeIndexColumns(List.of(AGG_METRIC_COL))
        .build();
    assertValid(tc, aggregationSchema());
  }

  @Test
  public void testRangeIndexOnAggregateMetricsColumnPasses() {
    // Legacy aggregateMetrics flag (implicitly SUMs every metric) + BitSliced range index on the no-dictionary
    // metric column. Also accepted for the same reason.
    TableConfig tc = realtimeBuilder()
        .setAggregateMetrics(true)
        .setNoDictionaryColumns(List.of(AGG_METRIC_COL))
        .setRangeIndexColumns(List.of(AGG_METRIC_COL))
        .build();
    assertValid(tc, aggregationSchema());
  }

  @Test
  public void testRangeIndexV1OnIngestionAggregatedColumnPasses() {
    // Version 1 (legacy) range index does not read min/max, so it is safe on an aggregated no-dictionary column.
    TableConfig tc = realtimeBuilder()
        .setIngestionConfig(sumAggregationIngestionConfig())
        .setNoDictionaryColumns(List.of(AGG_METRIC_COL))
        .setRangeIndexColumns(List.of(AGG_METRIC_COL))
        .build();
    tc.getIndexingConfig().setRangeIndexVersion(1);
    assertValid(tc, aggregationSchema());
  }

  @Test
  public void testRangeIndexOnNonAggregatedNoDictNumericColumnPasses() {
    // A plain no-dictionary numeric column (not an aggregation destination) still supports the range index.
    TableConfig tc = realtimeBuilder()
        .setIngestionConfig(sumAggregationIngestionConfig())
        .setNoDictionaryColumns(List.of(AGG_METRIC_COL, AGG_SOURCE_COL))
        .setRangeIndexColumns(List.of(AGG_SOURCE_COL))
        .build();
    assertValid(tc, aggregationSchema());
  }

  @Test
  public void testRangeIndexOnAggregatedColumnOfflineTablePasses() {
    // Ingestion aggregation is inert for OFFLINE tables (min/max are computed normally), so the range index is
    // allowed there - the validation is scoped to REALTIME to avoid over-rejecting inert offline configs.
    TableConfig tc = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIngestionConfig(sumAggregationIngestionConfig())
        .setNoDictionaryColumns(List.of(AGG_METRIC_COL))
        .setRangeIndexColumns(List.of(AGG_METRIC_COL))
        .build();
    assertValid(tc, aggregationSchema());
  }
}
