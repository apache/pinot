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
package org.apache.pinot.queries;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.blocks.results.SelectionResultsBlock;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.FieldConfig.IndexType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;


/// Verifies that a dictionary-based TEXT index (`buildOnDictionary = true`) returns the same `TEXT_MATCH`
/// results as the default per-row TEXT index for single-value STRING columns, while multi-value columns retain
/// the per-row index. The dictionary-based index returns matching dictIds resolved to docIds by dictionary-based
/// filter operators; this test confirms that resolution is correct end-to-end.
public class DictionaryBasedTextIndexQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), DictionaryBasedTextIndexQueriesTest.class.getSimpleName());
  private static final String TABLE_NAME = "testTable";
  private static final String SV_COL = "SV_TEXT";
  private static final String MV_COL = "MV_TEXT";
  private static final String INT_COL = "INT_COL";
  private static final int NUM_ROWS = 1000;

  // SV value cycles over 5 distinct tokens; MV value pairs a constant token with a cycling token.
  private static final String[] SV_TOKENS = {"apple", "banana", "cherry", "date", "elderberry"};
  private static final String[] MV_TOKENS = {"red", "green", "blue"};

  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
      .addSingleValueDimension(SV_COL, FieldSpec.DataType.STRING)
      .addMultiValueDimension(MV_COL, FieldSpec.DataType.STRING)
      .addMetric(INT_COL, FieldSpec.DataType.INT)
      .build();

  private IndexSegment _indexSegment;
  private List<IndexSegment> _indexSegments;

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _indexSegment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return _indexSegments;
  }

  @BeforeClass
  public void setUp() {
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  @AfterClass
  public void tearDown() {
    if (_indexSegment != null) {
      _indexSegment.destroy();
    }
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  private static List<GenericRow> createTestData() {
    return createTestData(NUM_ROWS);
  }

  private static List<GenericRow> createTestData(int numRows) {
    List<GenericRow> rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      GenericRow row = new GenericRow();
      row.putValue(SV_COL, SV_TOKENS[i % SV_TOKENS.length]);
      row.putValue(MV_COL, new String[]{"fruit", MV_TOKENS[i % MV_TOKENS.length]});
      row.putValue(INT_COL, i);
      rows.add(row);
    }
    return rows;
  }

  private TableConfig tableConfig(boolean buildOnDictionary) {
    return tableConfig(buildOnDictionary, false);
  }

  private TableConfig tableConfig(boolean buildOnDictionary, boolean storeInSegmentFile) {
    List<FieldConfig> fieldConfigs = List.of(
        new FieldConfig.Builder(SV_COL).withEncodingType(EncodingType.DICTIONARY).withIndexes(
            JsonUtils.objectToJsonNode(Map.of("text",
                Map.of("buildOnDictionary", buildOnDictionary, "storeInSegmentFile", storeInSegmentFile)))).build(),
        new FieldConfig.Builder(MV_COL).withEncodingType(EncodingType.DICTIONARY).withIndexes(
            JsonUtils.objectToJsonNode(Map.of("text", Map.of("storeInSegmentFile", storeInSegmentFile)))).build());
    TableConfig config =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setFieldConfigList(fieldConfigs).build();
    if (buildOnDictionary) {
      // The text index must retain its dictionary even when these heuristics would otherwise remove it.
      config.getIndexingConfig().setOptimizeDictionary(true);
      config.getIndexingConfig().setNoDictionaryCardinalityRatioThreshold(0.001);
    }
    return config;
  }

  private ImmutableSegment buildAndLoad(String segmentName, boolean buildOnDictionary)
      throws Exception {
    return buildAndLoad(segmentName, buildOnDictionary, false);
  }

  private ImmutableSegment buildAndLoad(String segmentName, boolean buildOnDictionary, boolean storeInSegmentFile)
      throws Exception {
    return buildAndLoad(segmentName, tableConfig(buildOnDictionary, storeInSegmentFile), createTestData());
  }

  private ImmutableSegment buildAndLoad(String segmentName, TableConfig tableConfig, List<GenericRow> rows)
      throws Exception {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, SCHEMA);
    config.setOutDir(INDEX_DIR.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName(segmentName);
    try (RecordReader recordReader = new GenericRowRecordReader(rows)) {
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, recordReader);
      driver.build();
    }
    return ImmutableSegmentLoader.load(new File(INDEX_DIR, segmentName),
        new IndexLoadingConfig(tableConfig, SCHEMA));
  }

  @Test
  public void dictionaryBasedTextMatchWithNullHandling()
      throws Exception {
    List<GenericRow> rows = new ArrayList<>();
    String[] values = {"apple", "null", "banana", "apple"};
    for (int i = 0; i < values.length; i++) {
      GenericRow row = new GenericRow();
      row.putValue(SV_COL, values[i]);
      row.putValue(MV_COL, new String[]{"fruit"});
      row.putValue(INT_COL, i);
      if (i == 1) {
        row.putDefaultNullValue(SV_COL, values[i]);
      }
      rows.add(row);
    }
    String[] filters = {
        "TEXT_MATCH(SV_TEXT, 'apple')", "NOT TEXT_MATCH(SV_TEXT, 'apple')",
        "TEXT_MATCH(SV_TEXT, 'null')", "NOT TEXT_MATCH(SV_TEXT, 'null')",
        "TEXT_MATCH(SV_TEXT, 'missing')", "NOT TEXT_MATCH(SV_TEXT, 'missing')",
        "TEXT_MATCH(SV_TEXT, '*:*')", "NOT TEXT_MATCH(SV_TEXT, '*:*')",
        "NOT TEXT_MATCH(SV_TEXT, 'apple') AND SV_TEXT IS NULL",
        "NOT TEXT_MATCH(SV_TEXT, 'apple') AND SV_TEXT = 'null'",
        "NOT (TEXT_MATCH(SV_TEXT, 'missing') AND SV_TEXT = 'apple')",
        "NOT (TEXT_MATCH(SV_TEXT, 'apple') OR SV_TEXT IS NULL)"
    };
    long[] perRowExpected = {2, 2, 1, 3, 0, 4, 4, 0, 1, 0, 4, 1};
    // Dictionary predicates honor query null handling; the legacy per-row TEXT filter evaluates stored defaults.
    long[] dictionaryExpected = {2, 1, 0, 3, 0, 3, 3, 0, 0, 0, 3, 1};
    for (boolean invertedIndex : new boolean[]{false, true}) {
      for (boolean buildOnDictionary : new boolean[]{false, true}) {
        TableConfig config = tableConfig(buildOnDictionary);
        config.getIndexingConfig().setNullHandlingEnabled(true);
        if (invertedIndex) {
          config.getIndexingConfig().setInvertedIndexColumns(List.of(SV_COL));
        }
        ImmutableSegment segment = buildAndLoad("nulls-" + invertedIndex + "-" + buildOnDictionary, config, rows);
        _indexSegment = segment;
        _indexSegments = List.of(segment);
        try {
          NullValueVectorReader nullValueVector = segment.getDataSource(SV_COL).getNullValueVector();
          assertEquals(nullValueVector.getNullBitmap(rows.size()).getCardinality(), 1);
          for (int i = 0; i < filters.length; i++) {
            String query = "SET enableNullHandling = true; SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE " + filters[i];
            assertEquals(count(query), (buildOnDictionary ? dictionaryExpected : perRowExpected)[i],
                "inverted=" + invertedIndex + ", dictionary=" + buildOnDictionary
                + ": " + query);
          }
          if (buildOnDictionary) {
            String prefix = "SET enableNullHandling = true; SELECT SUM(TEXT_MATCH(" + SV_COL;
            assertEquals(count(prefix + ", '*:*')) FROM " + TABLE_NAME), 3L);
            assertEquals(count(prefix + ", 'missing')) FROM " + TABLE_NAME), 0L);
          }
          SelectionResultsBlock result = (SelectionResultsBlock) getOperator("SET enableNullHandling = true; SELECT "
              + INT_COL + " FROM " + TABLE_NAME + " WHERE NOT TEXT_MATCH(SV_TEXT, 'apple') ORDER BY " + INT_COL)
              .nextBlock();
          assertEquals(result.getRows().size(), buildOnDictionary ? 1 : 2);
          assertEquals(result.getRows().get(0)[0], buildOnDictionary ? 2 : 1);
          if (!buildOnDictionary) {
            assertEquals(result.getRows().get(1)[0], 2);
          }
        } finally {
          segment.destroy();
          _indexSegment = null;
        }
      }
    }
  }

  private long count(String query) {
    AggregationResultsBlock block = (AggregationResultsBlock) ((Operator) getOperator(query)).nextBlock();
    return ((Number) block.getResults().get(0)).longValue();
  }

  @Test
  public void dictionaryBasedTextMatchEqualsPerRow()
      throws Exception {
    String[] queries = {
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'cherry')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'missing')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple banana') AND TEXT_MATCH("
            + SV_COL + ", 'banana cherry')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple banana') AND NOT TEXT_MATCH("
            + SV_COL + ", 'banana')",
        "SELECT SUM(TEXT_MATCH(" + SV_COL + ", 'apple')) FROM " + TABLE_NAME,
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'fruit')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'green')",
        "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'red OR blue')"
    };
    // Expected counts derived from the deterministic data generator.
    long[] expected = {
        NUM_ROWS / SV_TOKENS.length,          // 'apple' -> i % 5 == 0
        NUM_ROWS / SV_TOKENS.length,          // 'cherry' -> i % 5 == 2
        0,                                    // not present
        NUM_ROWS / SV_TOKENS.length,          // ('apple' OR 'banana') AND ('banana' OR 'cherry') -> 'banana'
        NUM_ROWS / SV_TOKENS.length,          // ('apple' OR 'banana') AND NOT 'banana' -> 'apple'
        NUM_ROWS / SV_TOKENS.length,          // transform path also resolves dictIds to the matching rows
        NUM_ROWS,                             // 'fruit' present in every MV row
        countMv(1),                           // 'green' -> i % 3 == 1
        countMv(0) + countMv(2)               // 'red' (i%3==0) OR 'blue' (i%3==2)
    };

    // Per-row index results (the reference) ...
    ImmutableSegment perRow = buildAndLoad("perRow", false);
    _indexSegment = perRow;
    _indexSegments = List.of(perRow);
    long[] perRowCounts = new long[queries.length];
    for (int i = 0; i < queries.length; i++) {
      perRowCounts[i] = count(queries[i]);
      assertEquals(perRowCounts[i], expected[i], "Per-row count mismatch for: " + queries[i]);
    }
    perRow.destroy();

    // ... must equal the dictionary-based index results.
    ImmutableSegment dictBased = buildAndLoad("dictBased", true);
    _indexSegment = dictBased;
    _indexSegments = List.of(dictBased);
    for (int i = 0; i < queries.length; i++) {
      assertEquals(count(queries[i]), perRowCounts[i], "Dictionary-based count mismatch for: " + queries[i]);
    }
    dictBased.destroy();
    _indexSegment = null;
  }

  @Test
  public void dictionaryBasedTextMatchAcrossProjectionBatches()
      throws Exception {
    int numRows = 10_005;
    ImmutableSegment segment = buildAndLoad("dictBatches", tableConfig(true), createTestData(numRows));
    _indexSegment = segment;
    _indexSegments = List.of(segment);
    try {
      String expression = "TEXT_MATCH(" + SV_COL + ", 'apple')";
      SelectionResultsBlock result = (SelectionResultsBlock) getOperator("SELECT " + INT_COL + ", CAST("
          + expression + " AS INT) FROM " + TABLE_NAME + " ORDER BY " + INT_COL + " LIMIT " + numRows).nextBlock();
      List<Object[]> rows = result.getRows();
      assertEquals(rows.size(), numRows);
      for (int i = 0; i < numRows; i++) {
        assertEquals(rows.get(i)[0], i);
        assertEquals(rows.get(i)[1], i % SV_TOKENS.length == 0 ? 1 : 0);
      }
      assertEquals(count("SELECT SUM(" + expression + ") FROM " + TABLE_NAME), numRows / SV_TOKENS.length);
    } finally {
      segment.destroy();
      _indexSegment = null;
    }
  }

  @Test
  public void reloadBuildsDictionaryBasedTextIndex()
      throws Exception {
    // Build a segment with NO text index (dictionary-encoded columns only) ...
    TableConfig noTextConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(noTextConfig, SCHEMA);
    config.setOutDir(INDEX_DIR.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName("reload");
    try (RecordReader recordReader = new GenericRowRecordReader(createTestData())) {
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, recordReader);
      driver.build();
    }

    // ... then reload with a buildOnDictionary text index, which the SegmentPreProcessor (TextIndexHandler) builds
    // by looping the dictionary.
    ImmutableSegment segment = ImmutableSegmentLoader.load(new File(INDEX_DIR, "reload"),
        new IndexLoadingConfig(tableConfig(true), SCHEMA));
    _indexSegment = segment;
    _indexSegments = List.of(segment);

    assertTrue(segment.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary(),
        "Reloaded text index should be dictionary-based");
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"),
        NUM_ROWS / SV_TOKENS.length);
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'green')"),
        countMv(1));
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'fruit')"), NUM_ROWS);

    segment.destroy();
    _indexSegment = null;
  }

  @DataProvider(name = "storageFormats")
  public Object[][] storageFormats() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "storageFormats")
  public void reloadRebuildsWhenBuildModeChanges(boolean storeInSegmentFile)
      throws Exception {
    String segmentName = "modeChange_" + storeInSegmentFile;
    buildAndLoad(segmentName, false, storeInSegmentFile).destroy();
    File segmentDir = new File(INDEX_DIR, segmentName);
    ImmutableSegment dictionaryBased = ImmutableSegmentLoader.load(segmentDir,
        new IndexLoadingConfig(tableConfig(true, storeInSegmentFile), SCHEMA));
    _indexSegment = dictionaryBased;
    _indexSegments = List.of(dictionaryBased);
    try {
      assertTrue(dictionaryBased.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary());
      assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"),
          NUM_ROWS / SV_TOKENS.length);
    } finally {
      dictionaryBased.destroy();
      _indexSegment = null;
    }

    TableConfig rawForwardConfig = tableConfig(true, storeInSegmentFile);
    List<FieldConfig> fields = new ArrayList<>(rawForwardConfig.getFieldConfigList());
    ObjectNode indexes = fields.get(0).getIndexes().deepCopy();
    indexes.putObject("forward").put("encodingType", EncodingType.RAW.name());
    indexes.putObject("dictionary");
    fields.set(0,
        new FieldConfig.Builder(fields.get(0)).withEncodingType(EncodingType.RAW).withIndexes(indexes).build());
    rawForwardConfig.setFieldConfigList(fields);
    ImmutableSegment rawForward =
        ImmutableSegmentLoader.load(segmentDir, new IndexLoadingConfig(rawForwardConfig, SCHEMA));
    _indexSegment = rawForward;
    _indexSegments = List.of(rawForward);
    try {
      assertTrue(rawForward.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary());
      assertFalse(rawForward.getDataSource(SV_COL).getForwardIndex().isDictionaryEncoded());
      assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"),
          NUM_ROWS / SV_TOKENS.length);
      assertEquals(count("SELECT SUM(TEXT_MATCH(" + SV_COL + ", 'apple')) FROM " + TABLE_NAME),
          NUM_ROWS / SV_TOKENS.length);
    } finally {
      rawForward.destroy();
      _indexSegment = null;
    }

    rawForwardConfig.getIndexingConfig().setInvertedIndexColumns(List.of(SV_COL));
    ImmutableSegment rawWithInverted =
        ImmutableSegmentLoader.load(segmentDir, new IndexLoadingConfig(rawForwardConfig, SCHEMA));
    _indexSegment = rawWithInverted;
    _indexSegments = List.of(rawWithInverted, rawWithInverted);
    try {
      String query = "SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')";
      BrokerResponseNative indexed = getBrokerResponse(query);
      BrokerResponseNative scanned = getBrokerResponse("SET skipIndexes = 'SV_TEXT=inverted'; " + query);
      assertEquals(((Number) indexed.getResultTable().getRows().get(0)[0]).longValue(),
          4L * NUM_ROWS / SV_TOKENS.length);
      assertEquals(scanned.getResultTable().getRows().get(0), indexed.getResultTable().getRows().get(0));
      assertEquals(indexed.getNumEntriesScannedInFilter(), 0L);
      assertTrue(scanned.getNumEntriesScannedInFilter() > 0);
    } finally {
      rawWithInverted.destroy();
      _indexSegment = null;
    }

    // Turning the feature off while removing the dictionary must also replace the old dictId-based text index.
    TableConfig perRowConfig = tableConfig(false, storeInSegmentFile);
    perRowConfig.getIndexingConfig().setNoDictionaryColumns(List.of(SV_COL));
    ImmutableSegment perRow = ImmutableSegmentLoader.load(segmentDir, new IndexLoadingConfig(perRowConfig, SCHEMA));
    _indexSegment = perRow;
    _indexSegments = List.of(perRow);
    try {
      assertFalse(perRow.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary());
      assertNull(perRow.getDataSource(SV_COL).getDictionary());
      assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"),
          NUM_ROWS / SV_TOKENS.length);
    } finally {
      perRow.destroy();
      _indexSegment = null;
    }
  }

  @DataProvider(name = "unsupportedColumns")
  public Object[][] unsupportedColumns() {
    return new Object[][]{{SV_COL, EncodingType.RAW}, {MV_COL, EncodingType.DICTIONARY}};
  }

  @Test(dataProvider = "unsupportedColumns")
  public void buildOnDictionaryRejectsUnsupportedColumns(String column, EncodingType encodingType)
      throws Exception {
    Map<String, String> props = Map.of(FieldConfig.TEXT_INDEX_BUILD_ON_DICTIONARY, "true");
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(encodingType == EncodingType.RAW ? List.of(column) : List.of())
        .setFieldConfigList(List.of(new FieldConfig(column, encodingType, List.of(IndexType.TEXT), null, props)))
        .build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, SCHEMA);
    config.setOutDir(INDEX_DIR.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName("unsupported_" + column);
    try (RecordReader recordReader = new GenericRowRecordReader(createTestData())) {
      TableConfigUtils.validate(tableConfig, SCHEMA);
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, recordReader);
      driver.build();
      fail("Expected buildOnDictionary to reject column: " + column);
    } catch (Exception e) {
      assertTrue(ExceptionUtils.getStackTrace(e).contains("buildOnDictionary"),
          "Expected a buildOnDictionary validation failure, got: " + e);
    }
  }

  @Test(dataProvider = "storageFormats")
  public void dictionaryBasedTextMatchWithOptions(boolean storeInSegmentFile)
      throws Exception {
    ImmutableSegment perRow = buildAndLoad("perRowOptions-" + storeInSegmentFile, false, storeInSegmentFile);
    ImmutableSegment dictBased = buildAndLoad("dictOptions-" + storeInSegmentFile, true, storeInSegmentFile);
    _indexSegment = dictBased;
    _indexSegments = List.of(perRow, dictBased);
    try {
      String[] arguments = {
          "'apple banana', 'parser=CLASSIC,defaultOperator=OR'",
          "'apple banana', 'parser=CLASSIC,defaultOperator=AND'",
          "'*pple', 'parser=CLASSIC,allowLeadingWildcard=true'",
          "'apple', 'parser=MATCHPHRASE'"
      };
      long[] expected = {2L * NUM_ROWS / SV_TOKENS.length, 0, NUM_ROWS / SV_TOKENS.length, NUM_ROWS / SV_TOKENS.length};
      for (int i = 0; i < arguments.length; i++) {
        String expression = "TEXT_MATCH(" + SV_COL + ", " + arguments[i] + ")";
        for (String query : List.of("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE " + expression,
            "SELECT SUM(" + expression + ") FROM " + TABLE_NAME)) {
          assertEquals(count(query), expected[i], query);
          // The two instances each query both a per-row and a dictionary-mode segment during gradual conversion.
          BrokerResponseNative response = getBrokerResponse(query);
          assertTrue(response.getExceptions().isEmpty(), query);
          assertEquals(((Number) response.getResultTable().getRows().get(0)[0]).longValue(), expected[i] * 4, query);
        }
      }
    } finally {
      perRow.destroy();
      dictBased.destroy();
      _indexSegment = null;
    }
  }

  @Test
  public void dictionaryBasedTextMatchWithStoreInSegmentFile()
      throws Exception {
    // storeInSegmentFile packs the Lucene index into the segment's single file, exercising the buffer-based reader
    // path (LuceneTextIndexReader buffer constructor + buffer property overlay) in dictionary mode.
    ImmutableSegment perRow = buildAndLoad("perRowSif", false, true);
    _indexSegment = perRow;
    _indexSegments = List.of(perRow);
    long svCount = count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')");
    long mvCount = count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'green')");
    perRow.destroy();

    ImmutableSegment dictBased = buildAndLoad("dictSif", true, true);
    _indexSegment = dictBased;
    _indexSegments = List.of(dictBased);
    assertTrue(dictBased.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary(),
        "store-in-segment-file segment should still self-describe as dictionary-based");
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"), svCount);
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + MV_COL + ", 'green')"), mvCount);
    dictBased.destroy();
    _indexSegment = null;
  }

  @Test
  public void dictionaryBasedTextMatchMatchingAllValues()
      throws Exception {
    // Matching every distinct dictionary value exercises the always-true short-circuit in the dict-id evaluator.
    ImmutableSegment dictBased = buildAndLoad("dictAll", true);
    _indexSegment = dictBased;
    _indexSegments = List.of(dictBased);
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL
        + ", '" + String.join(" OR ", SV_TOKENS) + "')"), NUM_ROWS);
    dictBased.destroy();
    _indexSegment = null;
  }

  @Test
  public void segmentWithoutPersistedFlagReadsAsPerRow()
      throws Exception {
    // Build a per-row segment, then strip the buildOnDictionary key from its persisted properties to simulate a
    // segment written before this feature existed.
    buildAndLoad("preFeature", false).destroy();
    for (File propsFile : FileUtils.listFiles(new File(INDEX_DIR, "preFeature"), new String[]{"properties"}, true)) {
      if (propsFile.getName().equals("lucene.properties")) {
        List<String> kept = new ArrayList<>();
        for (String line : FileUtils.readLines(propsFile, StandardCharsets.UTF_8)) {
          if (!line.contains(FieldConfig.TEXT_INDEX_BUILD_ON_DICTIONARY)) {
            kept.add(line);
          }
        }
        FileUtils.writeLines(propsFile, kept);
      }
    }

    // Open without preprocessing under a table config that turns buildOnDictionary ON. The existing segment
    // must still be read as per-row until it is explicitly reloaded and rebuilt.
    ImmutableSegment segment = ImmutableSegmentLoader.load(new File(INDEX_DIR, "preFeature"),
        new IndexLoadingConfig(tableConfig(true), SCHEMA), false);
    _indexSegment = segment;
    _indexSegments = List.of(segment);
    assertFalse(segment.getDataSource(SV_COL).getTextIndex().isBuildOnDictionary(),
        "A segment whose persisted properties lack the flag must be read as per-row, regardless of table config");
    assertEquals(count("SELECT COUNT(*) FROM " + TABLE_NAME + " WHERE TEXT_MATCH(" + SV_COL + ", 'apple')"),
        NUM_ROWS / SV_TOKENS.length);
    segment.destroy();
    _indexSegment = null;
  }

  private static long countMv(int mod) {
    long count = 0;
    for (int i = 0; i < NUM_ROWS; i++) {
      if (i % MV_TOKENS.length == mod) {
        count++;
      }
    }
    return count;
  }
}
