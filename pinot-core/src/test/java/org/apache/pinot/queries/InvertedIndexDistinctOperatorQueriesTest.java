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

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.blocks.results.DistinctResultsBlock;
import org.apache.pinot.core.operator.filter.MatchAllFilterOperator;
import org.apache.pinot.core.operator.query.InvertedIndexDistinctOperator;
import org.apache.pinot.core.query.distinct.table.DistinctTable;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImplTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.virtualcolumn.VirtualColumnContext;
import org.apache.pinot.segment.local.segment.virtualcolumn.VirtualColumnProviderFactory;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.CommonConstants.Segment.BuiltInVirtualColumn;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Tests for [org.apache.pinot.core.operator.query.InvertedIndexDistinctOperator].
///
/// Eight segments exercise distinct operator features:
/// - **INT segment**: 10K records, 100 unique INT values (interleaved), inverted index.
///   Tests cost heuristic path selection and inverted-vs-scan correctness.
/// - **MV segment**: 1K records, MV INT column (50 unique values), inverted index.
///   Tests multi-value column support.
/// - **Sorted segment**: 10K records, sorted INT column (100 unique), sorted forward index.
///   Tests sorted index path.
/// - **Mutable segment**: consuming segment with unsorted dictionary + inverted index.
///   Tests ORDER BY correctness without relying on sorted dictIds.
/// - **STRING segment**: 5K records, STRING column (50 unique), inverted index.
///   Tests STRING data type handling.
/// - **Null segment**: 1K records, INT column with nulls, inverted index.
///   Tests null handling.
/// - **Scan-filter segment**: 2500 records, indexed INT column (50 unique) plus a non-indexed scan filter column.
///   Tests the force-inverted-index branch when the filter cannot directly produce bitmaps.
/// - **No-forward-index segment**: 100 records, INT column (10 unique) with inverted index and no forward index, plus a
///   non-indexed scan filter column.
///   Tests that the inverted index answers the query when the column cannot be scanned.
///
/// Small segments, built by the test that uses them, cover the values stored for null rows: the default null value,
/// which a row can also hold as a real value, and the ingestion time in the time column.
public class InvertedIndexDistinctOperatorQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), "InvertedIndexDistinctOperatorQueriesTest");
  private static final String RAW_TABLE_NAME = "testTable";

  private static final String OPT = "SET useIndexBasedDistinctOperator=true; ";
  private static final String OPT_INV = OPT + "SET invertedIndexDistinctCostRatio=0; ";
  private static final String OPT_SCAN = OPT + "SET invertedIndexDistinctCostRatio=100000; ";
  private static final String OPT_INV_NULLS = OPT_INV + "SET enableNullHandling=true; ";
  private static final String OPT_SCAN_NULLS = OPT_SCAN + "SET enableNullHandling=true; ";

  private static String optWithRatio(int ratio) {
    return OPT + "SET invertedIndexDistinctCostRatio=" + ratio + "; ";
  }

  // Active segment — swapped per test group
  private IndexSegment _activeSegment;
  private final List<IndexSegment> _allSegments = new ArrayList<>();

  // --- INT segment (cost heuristic tests) ---
  private static final String INT_COLUMN = "intColumn";
  private static final int INT_NUM_UNIQUE = 100;
  private static final int INT_RECORDS_PER_VALUE = 100;
  private static final int INT_NUM_RECORDS = INT_NUM_UNIQUE * INT_RECORDS_PER_VALUE;
  private IndexSegment _intSegment;

  // --- MV segment ---
  private static final String MV_INT_COLUMN = "mvIntColumn";
  private static final String SV_FILTER_COLUMN = "svFilterColumn";
  private static final int MV_NUM_RECORDS = 1000;
  private static final int MV_CARDINALITY = 50;
  private IndexSegment _mvSegment;
  private Set<Integer> _allMvValues;
  private Set<Integer> _filteredMvValues;

  // --- Sorted segment ---
  private static final String SORTED_COLUMN = "sortedColumn";
  private static final String FILTER_COLUMN = "filterColumn";
  private static final int SORTED_NUM_UNIQUE = 100;
  private static final int SORTED_RECORDS_PER_VALUE = 100;
  private IndexSegment _sortedSegment;

  // --- Mutable segment with unsorted dictionary ---
  private static final int MUTABLE_NUM_UNIQUE = 10;
  private static final int MUTABLE_RECORDS_PER_VALUE = 100;
  private IndexSegment _mutableSegment;

  // --- STRING segment ---
  private static final String STRING_COLUMN = "stringColumn";
  private static final int STRING_NUM_UNIQUE = 50;
  private static final int STRING_RECORDS_PER_VALUE = 100;
  private IndexSegment _stringSegment;

  // --- Null segment ---
  private static final int NULL_NUM_RECORDS = 1000;
  private static final int NULL_NUM_NON_NULL = 950;
  private static final int NULL_NUM_UNIQUE = 50;
  private IndexSegment _nullSegment;

  // --- Scan-filter segment: inverted-indexed INT + non-indexed scan filter column ---
  private static final String SCAN_FILTER_COLUMN = "scanFilterColumn";
  private static final int SCAN_FILTER_NUM_UNIQUE = 50;
  private static final int SCAN_FILTER_RECORDS_PER_VALUE = 50;
  private IndexSegment _scanFilterSegment;

  // --- No-forward-index segment: inverted-indexed INT without forward index + non-indexed scan filter column ---
  private static final FieldConfig NO_FORWARD_INDEX_CONFIG =
      new FieldConfig(INT_COLUMN, FieldConfig.EncodingType.DICTIONARY, List.of(), null,
          Map.of(FieldConfig.FORWARD_INDEX_DISABLED, "true"));
  private static final int NO_FORWARD_INDEX_NUM_RECORDS = 100;
  private static final int NO_FORWARD_INDEX_NUM_UNIQUE = 10;
  private IndexSegment _noForwardIndexSegment;

  @Override
  protected String getFilter() {
    throw new UnsupportedOperationException();
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _activeSegment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return List.of(_activeSegment);
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);
    _intSegment = buildIntSegment();
    _mvSegment = buildMvSegment();
    _sortedSegment = buildSortedSegment();
    _mutableSegment = buildMutableSegment();
    _stringSegment = buildStringSegment();
    _nullSegment = buildNullSegment();
    _scanFilterSegment = buildScanFilterSegment();
    _noForwardIndexSegment = buildNoForwardIndexSegment();
  }

  @AfterClass
  public void tearDown() {
    for (IndexSegment segment : _allSegments) {
      segment.destroy();
    }
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  // ==================== Segment Builders ====================

  private IndexSegment buildIntSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME).setInvertedIndexColumns(List.of(INT_COLUMN)).build();

    List<GenericRow> records = new ArrayList<>(INT_NUM_RECORDS);
    for (int j = 0; j < INT_RECORDS_PER_VALUE; j++) {
      for (int i = 0; i < INT_NUM_UNIQUE; i++) {
        GenericRow record = new GenericRow();
        record.putValue(INT_COLUMN, i);
        records.add(record);
      }
    }
    return buildSegment("intSegment", schema, tableConfig, records);
  }

  private IndexSegment buildMvSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addMultiValueDimension(MV_INT_COLUMN, DataType.INT)
        .addSingleValueDimension(SV_FILTER_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(MV_INT_COLUMN, SV_FILTER_COLUMN)).build();

    _allMvValues = new HashSet<>();
    _filteredMvValues = new HashSet<>();
    List<GenericRow> records = new ArrayList<>(MV_NUM_RECORDS);
    for (int i = 0; i < MV_NUM_RECORDS; i++) {
      GenericRow record = new GenericRow();
      List<Integer> mvValues = new ArrayList<>();
      mvValues.add(i % MV_CARDINALITY);
      mvValues.add((i + 1) % MV_CARDINALITY);
      if (i % 3 == 0) {
        mvValues.add((i + 2) % MV_CARDINALITY);
      }
      record.putValue(MV_INT_COLUMN, mvValues.toArray(new Integer[0]));
      record.putValue(SV_FILTER_COLUMN, i);
      records.add(record);
      for (int v : mvValues) {
        _allMvValues.add(v);
        if (i < 500) {
          _filteredMvValues.add(v);
        }
      }
    }
    return buildSegment("mvSegment", schema, tableConfig, records);
  }

  private IndexSegment buildSortedSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(SORTED_COLUMN, DataType.INT)
        .addSingleValueDimension(FILTER_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME).setSortedColumn(SORTED_COLUMN).build();

    List<GenericRow> records = new ArrayList<>();
    for (int i = 0; i < SORTED_NUM_UNIQUE; i++) {
      for (int j = 0; j < SORTED_RECORDS_PER_VALUE; j++) {
        GenericRow record = new GenericRow();
        record.putValue(SORTED_COLUMN, i);
        record.putValue(FILTER_COLUMN, i * SORTED_RECORDS_PER_VALUE + j);
        records.add(record);
      }
    }
    return buildSegment("sortedSegment", schema, tableConfig, records);
  }

  private IndexSegment buildMutableSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addSingleValueDimension(FILTER_COLUMN, DataType.INT)
        .addSingleValueDimension(SCAN_FILTER_COLUMN, DataType.INT).build();
    MutableSegment mutableSegment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COLUMN, FILTER_COLUMN), false);
    int[] insertionOrder = new int[]{5, 1, 9, 0, 8, 2, 7, 3, 6, 4};
    int docId = 0;
    for (int i = 0; i < MUTABLE_RECORDS_PER_VALUE; i++) {
      for (int value : insertionOrder) {
        GenericRow record = new GenericRow();
        record.putValue(INT_COLUMN, value);
        record.putValue(FILTER_COLUMN, docId);
        record.putValue(SCAN_FILTER_COLUMN, docId % 2);
        mutableSegment.index(record, null);
        docId++;
      }
    }
    assertFalse(mutableSegment.getDataSource(INT_COLUMN).getDictionary().isSorted());
    _allSegments.add(mutableSegment);
    return mutableSegment;
  }

  private IndexSegment buildStringSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(STRING_COLUMN, DataType.STRING)
        .addSingleValueDimension(FILTER_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, FILTER_COLUMN)).build();

    List<GenericRow> records = new ArrayList<>();
    for (int j = 0; j < STRING_RECORDS_PER_VALUE; j++) {
      for (int i = 0; i < STRING_NUM_UNIQUE; i++) {
        GenericRow record = new GenericRow();
        record.putValue(STRING_COLUMN, String.format("val_%02d", i));
        record.putValue(FILTER_COLUMN, j * STRING_NUM_UNIQUE + i);
        records.add(record);
      }
    }
    return buildSegment("stringSegment", schema, tableConfig, records);
  }

  private IndexSegment buildNullSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addSingleValueDimension(FILTER_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_COLUMN, FILTER_COLUMN))
        .setNullHandlingEnabled(true).build();

    List<GenericRow> records = new ArrayList<>(NULL_NUM_RECORDS);
    for (int i = 0; i < NULL_NUM_RECORDS; i++) {
      GenericRow record = new GenericRow();
      record.putValue(INT_COLUMN, i >= NULL_NUM_NON_NULL ? null : i % NULL_NUM_UNIQUE);
      record.putValue(FILTER_COLUMN, i);
      records.add(record);
    }

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setTableName(RAW_TABLE_NAME);
    config.setSegmentName("nullSegment");
    config.setOutDir(new File(INDEX_DIR, "nullSegment_dir").getAbsolutePath());
    config.setDefaultNullHandlingEnabled(true);

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(records));
    driver.build();

    ImmutableSegment segment = ImmutableSegmentLoader.load(
        new File(new File(INDEX_DIR, "nullSegment_dir"), "nullSegment"),
        new IndexLoadingConfig(tableConfig, schema));
    _allSegments.add(segment);
    return segment;
  }

  /// Segment with [INT_COLUMN] inverted-indexed and a separate [SCAN_FILTER_COLUMN] that is neither sorted nor
  /// inverted-indexed, so a `WHERE` predicate on [SCAN_FILTER_COLUMN] resolves to a scan-based filter that cannot
  /// produce bitmaps directly. Used to exercise the `matchingDocsThreshold == 0` branch.
  private IndexSegment buildScanFilterSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addSingleValueDimension(SCAN_FILTER_COLUMN, DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_COLUMN)).build();

    int numRecords = SCAN_FILTER_NUM_UNIQUE * SCAN_FILTER_RECORDS_PER_VALUE;
    List<GenericRow> records = new ArrayList<>(numRecords);
    for (int j = 0; j < SCAN_FILTER_RECORDS_PER_VALUE; j++) {
      for (int i = 0; i < SCAN_FILTER_NUM_UNIQUE; i++) {
        GenericRow record = new GenericRow();
        record.putValue(INT_COLUMN, i);
        record.putValue(SCAN_FILTER_COLUMN, numRecords - 1 - (j * SCAN_FILTER_NUM_UNIQUE + i));
        records.add(record);
      }
    }
    IndexSegment segment = buildSegment("scanFilterSegment", schema, tableConfig, records);
    assertFalse(segment.getDataSource(SCAN_FILTER_COLUMN).getDataSourceMetadata().isSorted());
    return segment;
  }

  /// Segment where document `i` holds `i % 10` in [INT_COLUMN], which has a dictionary and an inverted index but no
  /// forward index, and `99 - i` in [SCAN_FILTER_COLUMN], which is not sorted so that a filter on it has to scan.
  private IndexSegment buildNoForwardIndexSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addSingleValueDimension(SCAN_FILTER_COLUMN, DataType.INT)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(INT_COLUMN))
        .setFieldConfigList(List.of(NO_FORWARD_INDEX_CONFIG))
        .build();

    List<GenericRow> records = new ArrayList<>(NO_FORWARD_INDEX_NUM_RECORDS);
    for (int i = 0; i < NO_FORWARD_INDEX_NUM_RECORDS; i++) {
      GenericRow record = new GenericRow();
      record.putValue(INT_COLUMN, i % NO_FORWARD_INDEX_NUM_UNIQUE);
      record.putValue(SCAN_FILTER_COLUMN, NO_FORWARD_INDEX_NUM_RECORDS - 1 - i);
      records.add(record);
    }
    IndexSegment segment = buildSegment("noForwardIndexSegment", schema, tableConfig, records);
    assertNull(segment.getDataSource(INT_COLUMN).getForwardIndex());
    assertFalse(segment.getDataSource(SCAN_FILTER_COLUMN).getDataSourceMetadata().isSorted());
    return segment;
  }

  private IndexSegment buildSegment(String segmentName, Schema schema, TableConfig tableConfig,
      List<GenericRow> records)
      throws Exception {
    File segmentDir = new File(INDEX_DIR, segmentName + "_dir");
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setTableName(RAW_TABLE_NAME);
    config.setSegmentName(segmentName);
    config.setOutDir(segmentDir.getAbsolutePath());

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(records));
    driver.build();

    ImmutableSegment segment = ImmutableSegmentLoader.load(
        new File(segmentDir, segmentName), new IndexLoadingConfig(tableConfig, schema));
    _allSegments.add(segment);
    return segment;
  }

  // ==================== Helpers ====================

  private BaseOperator<DistinctResultsBlock> runDistinct(String query) {
    BaseOperator<DistinctResultsBlock> op = getOperator(query);
    op.nextBlock();
    return op;
  }

  private boolean usedInvertedIndex(BaseOperator<DistinctResultsBlock> op) {
    return op.toExplainString().contains("DISTINCT_INVERTED_INDEX");
  }

  private boolean usedSortedIndex(BaseOperator<DistinctResultsBlock> op) {
    return op.toExplainString().contains("DISTINCT_SORTED_INDEX");
  }

  private Set<Integer> extractIntValues(DistinctTable table) {
    Set<Integer> values = new HashSet<>();
    for (Object[] row : table.getRows()) {
      if (row[0] != null) {
        values.add(((Number) row[0]).intValue());
      }
    }
    return values;
  }

  private List<Integer> extractOrderedIntValues(ResultTable resultTable) {
    List<Integer> values = new ArrayList<>();
    for (Object[] row : resultTable.getRows()) {
      values.add((Integer) row[0]);
    }
    return values;
  }

  private List<String> extractOrderedStringValues(ResultTable resultTable) {
    List<String> values = new ArrayList<>();
    for (Object[] row : resultTable.getRows()) {
      values.add((String) row[0]);
    }
    return values;
  }

  private boolean containsNull(DistinctTable table) {
    for (Object[] row : table.getRows()) {
      if (row[0] == null) {
        return true;
      }
    }
    return false;
  }

  private boolean containsNull(ResultTable resultTable) {
    for (Object[] row : resultTable.getRows()) {
      if (row[0] == null) {
        return true;
      }
    }
    return false;
  }

  // ==================== Cost Heuristic Tests ====================

  @Test
  public void testCostRatioPathSelection() {
    _activeSegment = _intSegment;
    String wideQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn <> 0";
    String selectiveQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn = 0";

    // Without the query option → old DistinctOperator
    assertFalse(usedInvertedIndex(runDistinct(wideQuery)));

    // costRatio=1, wide filter (9900 docs): 100*1 <= 9900 → inverted
    assertTrue(usedInvertedIndex(runDistinct(optWithRatio(1) + wideQuery)));

    // costRatio=200, wide filter: 100*200=20000 > 9900 → scan
    assertFalse(usedInvertedIndex(runDistinct(optWithRatio(200) + wideQuery)));

    // costRatio=1, selective filter (100 docs): 100*1 <= 100 → inverted
    assertTrue(usedInvertedIndex(runDistinct(optWithRatio(1) + selectiveQuery)));

    // costRatio=2, selective filter: 100*2=200 > 100 → scan
    assertFalse(usedInvertedIndex(runDistinct(optWithRatio(2) + selectiveQuery)));

    // costRatio=0: force inverted index for non-empty filters
    assertTrue(usedInvertedIndex(runDistinct(optWithRatio(0) + selectiveQuery)));

    // Default costRatio=30: 100*30=3000 <= 9900 → inverted
    assertTrue(usedInvertedIndex(runDistinct(OPT + wideQuery)));

    // Boundary: costRatio=99: 100*99=9900 <= 9900 → inverted
    assertTrue(usedInvertedIndex(runDistinct(optWithRatio(99) + wideQuery)));

    // Above boundary: costRatio=100: 100*100=10000 > 9900 → scan
    assertFalse(usedInvertedIndex(runDistinct(optWithRatio(100) + wideQuery)));
  }

  /// `costRatio = 0` forces the inverted-index path even when the filter cannot produce bitmaps directly.
  ///
  /// `scanFilterColumn` has no inverted index, so `WHERE scanFilterColumn < N` resolves to a scan-based filter and
  /// `canProduceBitmaps()` returns false. With the default cost ratio, the operator can't cheaply count matching docs
  /// and falls back to the scan path. With `costRatio = 0`, the new `matchingDocsThreshold == 0` branch materializes
  /// the filter eagerly via `getFilteredDocIds()` so the inverted-index path can run. Both paths must agree on the
  /// distinct values produced.
  @Test
  public void testCostRatioZeroForcesInvertedIndexWithScanFilter() {
    _activeSegment = _scanFilterSegment;
    int filterThreshold = (SCAN_FILTER_NUM_UNIQUE * SCAN_FILTER_RECORDS_PER_VALUE) / 2;
    String query = "SELECT DISTINCT " + INT_COLUMN + " FROM testTable WHERE " + SCAN_FILTER_COLUMN + " < "
        + filterThreshold + " ORDER BY " + INT_COLUMN + " LIMIT " + SCAN_FILTER_NUM_UNIQUE;

    // Default cost ratio: scan-based filter can't produce bitmaps → numMatchingDocs stays at -1 → scan path.
    BaseOperator<DistinctResultsBlock> defaultOp = getOperator(OPT + query);
    DistinctTable defaultTable = defaultOp.nextBlock().getDistinctTable();
    assertFalse(usedInvertedIndex(defaultOp));

    // costRatio=0: matchingDocsThreshold == 0 → new branch materializes the filter; inverted-index path runs.
    BaseOperator<DistinctResultsBlock> forcedOp = getOperator(OPT_INV + query);
    DistinctTable forcedTable = forcedOp.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(forcedOp));

    // Both halves of the segment contain every distinct INT value, so the result is the full distinct set.
    Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < SCAN_FILTER_NUM_UNIQUE; i++) {
      expected.add(i);
    }
    assertEquals(extractIntValues(defaultTable), expected);
    assertEquals(extractIntValues(forcedTable), expected);
  }

  @Test
  public void testInvertedIndexVsScanCorrectness() {
    _activeSegment = _intSegment;

    // With ORDER BY
    String orderByQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn IN (0,1,2,3,4,5,6,7,8,9) "
        + "ORDER BY intColumn LIMIT 100";
    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV + orderByQuery);
    DistinctTable invertedTable = invertedOp.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(invertedOp));

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN + orderByQuery);
    DistinctTable scanTable = scanOp.nextBlock().getDistinctTable();
    assertFalse(usedInvertedIndex(scanOp));

    Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 10; i++) {
      expected.add(i);
    }
    assertEquals(extractIntValues(invertedTable), expected);
    assertEquals(extractIntValues(scanTable), expected);

    // Without ORDER BY — same count
    String noOrderByQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn <> 0 LIMIT 200";
    BaseOperator<DistinctResultsBlock> inv2 = getOperator(OPT_INV + noOrderByQuery);
    assertEquals(inv2.nextBlock().getDistinctTable().size(), INT_NUM_UNIQUE - 1);

    BaseOperator<DistinctResultsBlock> scan2 = getOperator(OPT_SCAN + noOrderByQuery);
    assertEquals(scan2.nextBlock().getDistinctTable().size(), INT_NUM_UNIQUE - 1);
  }

  // ==================== Multi-Value Tests ====================

  @Test
  public void testMvColumnWithFilter() {
    _activeSegment = _mvSegment;

    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV + "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn < 500 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertEquals(extractIntValues(table), _filteredMvValues);
  }

  @Test
  public void testMvColumnInvertedVsScan() {
    _activeSegment = _mvSegment;
    String query = "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn < 500 "
        + "ORDER BY mvIntColumn LIMIT 1000";

    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV + query);
    DistinctTable invertedTable = invertedOp.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(invertedOp));

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN + query);
    DistinctTable scanTable = scanOp.nextBlock().getDistinctTable();
    assertFalse(usedInvertedIndex(scanOp));

    assertEquals(extractIntValues(invertedTable), extractIntValues(scanTable));
  }

  @Test
  public void testMvColumnMatchAll() {
    _activeSegment = _mvSegment;

    BaseOperator<DistinctResultsBlock> matchAllOp = getOperator(
        OPT_INV + "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn >= 0 LIMIT 1000");
    DistinctTable matchAllTable = matchAllOp.nextBlock().getDistinctTable();
    assertEquals(extractIntValues(matchAllTable), _allMvValues);
  }

  @Test
  public void testMvColumnLimit() {
    _activeSegment = _mvSegment;

    BaseOperator<DistinctResultsBlock> limitOp = getOperator(
        OPT_INV + "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn > 0 LIMIT 10");
    assertEquals(limitOp.nextBlock().getDistinctTable().size(), 10);
  }

  @Test
  public void testMvColumnOrderByDesc() {
    _activeSegment = _mvSegment;
    String query = "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn < 500 "
        + "ORDER BY mvIntColumn DESC LIMIT 1000";

    BaseOperator<DistinctResultsBlock> descOp = getOperator(OPT_INV + query);
    BaseOperator<DistinctResultsBlock> descScanOp = getOperator(OPT_SCAN + query);
    assertEquals(extractOrderedIntValues(descOp.nextBlock().getDistinctTable().toResultTable()),
        extractOrderedIntValues(descScanOp.nextBlock().getDistinctTable().toResultTable()));
  }

  @Test
  public void testMvColumnSelectiveFilter() {
    _activeSegment = _mvSegment;

    BaseOperator<DistinctResultsBlock> selectiveOp = getOperator(
        OPT_INV + "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn < 3 "
            + "ORDER BY mvIntColumn LIMIT 100");
    assertEquals(extractIntValues(selectiveOp.nextBlock().getDistinctTable()),
        new HashSet<>(Arrays.asList(0, 1, 2, 3)));
  }

  @Test
  public void testMvColumnEmptyFilter() {
    _activeSegment = _mvSegment;

    BaseOperator<DistinctResultsBlock> emptyOp = getOperator(
        OPT_INV + "SELECT DISTINCT mvIntColumn FROM testTable WHERE svFilterColumn > 99999 LIMIT 1000");
    assertEquals(emptyOp.nextBlock().getDistinctTable().size(), 0);
  }

  // ==================== Sorted Index Tests ====================

  @Test
  public void testSortedColumnPath() {
    _activeSegment = _sortedSegment;

    // Should use sorted index path
    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT + "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn > 0 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedSortedIndex(op));
    assertEquals(table.size(), SORTED_NUM_UNIQUE);
  }

  @Test
  public void testSortedColumnFilters() {
    _activeSegment = _sortedSegment;

    // Selective filter: filterColumn < 500 → sorted values 0..4
    BaseOperator<DistinctResultsBlock> selOp = getOperator(
        OPT + "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn < 500 LIMIT 1000");
    Set<Integer> expected = new HashSet<>();
    for (int i = 0; i < 5; i++) {
      expected.add(i);
    }
    assertEquals(extractIntValues(selOp.nextBlock().getDistinctTable()), expected);

    // Sparse filter: filterColumn=50 (value 0) OR filterColumn=150 (value 1)
    BaseOperator<DistinctResultsBlock> sparseOp = getOperator(
        OPT + "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn = 50 OR filterColumn = 150 "
            + "LIMIT 1000");
    assertEquals(extractIntValues(sparseOp.nextBlock().getDistinctTable()), Set.of(0, 1));

    // Empty filter
    BaseOperator<DistinctResultsBlock> emptyOp = getOperator(
        OPT + "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn > 99999 LIMIT 1000");
    DistinctTable emptyTable = emptyOp.nextBlock().getDistinctTable();
    assertTrue(usedSortedIndex(emptyOp));
    assertEquals(emptyTable.size(), 0);
  }

  @Test
  public void testSortedColumnLimit() {
    _activeSegment = _sortedSegment;

    BaseOperator<DistinctResultsBlock> limitOp = getOperator(
        OPT + "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn > 0 LIMIT 10");
    assertEquals(limitOp.nextBlock().getDistinctTable().size(), 10);
  }

  @Test
  public void testSortedColumnMatchesScan() {
    _activeSegment = _sortedSegment;
    String query = "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn < 500 LIMIT 1000";

    BaseOperator<DistinctResultsBlock> sortedOp = getOperator(OPT + query);
    BaseOperator<DistinctResultsBlock> scanOp = getOperator(query);
    assertEquals(extractIntValues(sortedOp.nextBlock().getDistinctTable()),
        extractIntValues(scanOp.nextBlock().getDistinctTable()));
  }

  @Test
  public void testSortedColumnOrderByDesc() {
    _activeSegment = _sortedSegment;
    String query = "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn < 500 "
        + "ORDER BY sortedColumn DESC LIMIT 1000";

    BaseOperator<DistinctResultsBlock> descOp = getOperator(OPT + query);
    BaseOperator<DistinctResultsBlock> descScanOp = getOperator(query);
    assertEquals(extractOrderedIntValues(descOp.nextBlock().getDistinctTable().toResultTable()),
        extractOrderedIntValues(descScanOp.nextBlock().getDistinctTable().toResultTable()));
  }

  @Test
  public void testSortedColumnOrderByDescWithLimit() {
    _activeSegment = _sortedSegment;
    int limit = 5;
    String query = "SELECT DISTINCT sortedColumn FROM testTable WHERE filterColumn > 0 "
        + "ORDER BY sortedColumn DESC LIMIT " + limit;

    BaseOperator<DistinctResultsBlock> descLimitOp = getOperator(OPT + query);
    BaseOperator<DistinctResultsBlock> descLimitScanOp = getOperator(query);
    DistinctTable descLimitTable = descLimitOp.nextBlock().getDistinctTable();
    ResultTable descLimitResultTable = descLimitTable.toResultTable();
    assertEquals(extractOrderedIntValues(descLimitResultTable),
        extractOrderedIntValues(descLimitScanOp.nextBlock().getDistinctTable().toResultTable()));
    assertEquals(descLimitResultTable.getRows().size(), limit);
  }

  @Test
  public void testMutableSegmentOrderByUsesInvertedIndex() {
    _activeSegment = _mutableSegment;
    String query = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn IN (0,1,2,3,4,5,6,7,8,9) "
        + "ORDER BY intColumn DESC LIMIT 5";

    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV + query);
    DistinctTable invertedTable = invertedOp.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(invertedOp));

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN + query);
    DistinctTable scanTable = scanOp.nextBlock().getDistinctTable();
    assertFalse(usedInvertedIndex(scanOp));

    ResultTable invertedResultTable = invertedTable.toResultTable();
    ResultTable scanResultTable = scanTable.toResultTable();
    assertEquals(extractOrderedIntValues(invertedResultTable), extractOrderedIntValues(scanResultTable));
    assertEquals(extractOrderedIntValues(invertedResultTable), List.of(9, 8, 7, 6, 5));
  }

  /// `intColumn < 10` matches every document when the query is planned, so it is not evaluated. A row indexed after
  /// that adds a value to the dictionary that it does not match, and the value must stay out of the result. The row
  /// matches `filterColumn = 1`, which reads the inverted index when the query is executed, and `scanFilterColumn = 1`,
  /// which scans the documents from the inverted index.
  @Test(dataProvider = "consumingSegmentFilters")
  public void testMutableSegmentExcludesValueIndexedAfterPlanning(boolean useInvertedIndex, String filter,
      Set<Integer> expectedValues)
      throws Exception {
    MutableSegment mutableSegment = (MutableSegment) buildMutableSegment();
    _activeSegment = mutableSegment;
    BaseOperator<DistinctResultsBlock> op = getOperator((useInvertedIndex ? OPT_INV : "")
        + "SELECT DISTINCT intColumn FROM testTable WHERE " + filter + " LIMIT 1000");

    GenericRow record = new GenericRow();
    record.putValue(INT_COLUMN, MUTABLE_NUM_UNIQUE);
    record.putValue(FILTER_COLUMN, 1);
    record.putValue(SCAN_FILTER_COLUMN, 1);
    mutableSegment.index(record, null);

    assertEquals(extractIntValues(op.nextBlock().getDistinctTable()), expectedValues);
    assertEquals(usedInvertedIndex(op), useInvertedIndex);
  }

  @DataProvider(name = "consumingSegmentFilters")
  public Object[][] consumingSegmentFilters() {
    String matchAllFilter = "intColumn < " + MUTABLE_NUM_UNIQUE;
    Set<Integer> allValues = Set.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    // The second document, which is the only one with 1 in the filter column, holds 1
    String selectiveFilter = "filterColumn = 1 AND " + matchAllFilter;
    return new Object[][]{
        {true, matchAllFilter, allValues},
        {false, matchAllFilter, allValues},
        {true, selectiveFilter, Set.of(1)},
        {false, selectiveFilter, Set.of(1)},
        {true, "scanFilterColumn = 1 AND " + selectiveFilter, Set.of(1)}
    };
  }

  /// A consuming segment builds the dictionary of `$docId` over the documents it holds when the column is looked up,
  /// which can be more than the filter covers.
  @Test(dataProvider = "docIdQueries")
  public void testMutableSegmentExcludesDocIdsBeyondNumDocs(String query, List<Integer> expectedDocIds)
      throws Exception {
    IndexSegment mutableSegment = buildMutableSegment();
    int numDocs = 5;
    Schema schema = new Schema();
    VirtualColumnProviderFactory.addBuiltInVirtualColumnsToSegmentSchema(schema, "testSegment");
    VirtualColumnContext context =
        new VirtualColumnContext(schema.getFieldSpecFor(BuiltInVirtualColumn.DOCID), 2 * numDocs);
    DataSource dataSource = VirtualColumnProviderFactory.buildProvider(context).buildDataSource(context);
    InvertedIndexDistinctOperator op = new InvertedIndexDistinctOperator(mutableSegment,
        new SegmentContext(mutableSegment), QueryContextConverterUtils.getQueryContext(query),
        new MatchAllFilterOperator(numDocs), numDocs, dataSource);

    assertEquals(extractOrderedIntValues(op.nextBlock().getDistinctTable().toResultTable()), expectedDocIds);
    assertTrue(usedSortedIndex(op));
  }

  @DataProvider(name = "docIdQueries")
  public Object[][] docIdQueries() {
    String select = "SELECT DISTINCT $docId FROM testTable ORDER BY $docId";
    return new Object[][]{
        {select + " LIMIT 1000", List.of(0, 1, 2, 3, 4)},
        {select + " DESC LIMIT 3", List.of(4, 3, 2)}
    };
  }

  // ==================== STRING Tests ====================

  @Test
  public void testStringColumnWithFilter() {
    _activeSegment = _stringSegment;

    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV + "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn < 500 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertEquals(table.size(), STRING_NUM_UNIQUE);
  }

  @Test
  public void testStringColumnInvertedVsScan() {
    _activeSegment = _stringSegment;
    String query = "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn < 200 "
        + "ORDER BY stringColumn LIMIT 1000";

    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV + query);
    DistinctTable invertedTable = invertedOp.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(invertedOp));

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN + query);
    assertEquals(extractOrderedStringValues(invertedTable.toResultTable()),
        extractOrderedStringValues(scanOp.nextBlock().getDistinctTable().toResultTable()));
  }

  @Test
  public void testStringColumnOrderByDesc() {
    _activeSegment = _stringSegment;
    String query = "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn > 0 "
        + "ORDER BY stringColumn DESC LIMIT 1000";

    BaseOperator<DistinctResultsBlock> descOp = getOperator(OPT_INV + query);
    BaseOperator<DistinctResultsBlock> descScanOp = getOperator(OPT_SCAN + query);
    assertEquals(extractOrderedStringValues(descOp.nextBlock().getDistinctTable().toResultTable()),
        extractOrderedStringValues(descScanOp.nextBlock().getDistinctTable().toResultTable()));
  }

  @Test
  public void testStringColumnOrderByDescWithLimit() {
    _activeSegment = _stringSegment;
    String query = "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn > 0 "
        + "ORDER BY stringColumn DESC LIMIT 5";

    BaseOperator<DistinctResultsBlock> descLimitOp = getOperator(OPT_INV + query);
    BaseOperator<DistinctResultsBlock> descLimitScanOp = getOperator(query);
    DistinctTable descLimitStrTable = descLimitOp.nextBlock().getDistinctTable();
    ResultTable descLimitResultTable = descLimitStrTable.toResultTable();
    assertEquals(extractOrderedStringValues(descLimitResultTable),
        extractOrderedStringValues(descLimitScanOp.nextBlock().getDistinctTable().toResultTable()));
    assertEquals(descLimitResultTable.getRows().size(), 5);
  }

  @Test
  public void testStringColumnEmptyFilter() {
    _activeSegment = _stringSegment;

    BaseOperator<DistinctResultsBlock> emptyOp = getOperator(
        OPT_INV + "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn > 99999 LIMIT 1000");
    assertEquals(emptyOp.nextBlock().getDistinctTable().size(), 0);
  }

  @Test
  public void testStringColumnSelectiveFilter() {
    _activeSegment = _stringSegment;
    String query = "SELECT DISTINCT stringColumn FROM testTable WHERE filterColumn < 100 "
        + "ORDER BY stringColumn LIMIT 100";

    BaseOperator<DistinctResultsBlock> selectiveOp = getOperator(OPT_INV + query);
    BaseOperator<DistinctResultsBlock> selectiveScanOp = getOperator(OPT_SCAN + query);
    assertEquals(extractOrderedStringValues(selectiveOp.nextBlock().getDistinctTable().toResultTable()),
        extractOrderedStringValues(selectiveScanOp.nextBlock().getDistinctTable().toResultTable()));
  }

  // ==================== Column Without Forward Index Tests ====================

  /// The values of the column can only be read through the inverted index, so it is used without the query option, and
  /// whatever the cost ratio. `validDocIds` are the documents in the upsert snapshot of the segment, if it has one.
  @Test(dataProvider = "noForwardIndexQueries")
  public void testColumnWithoutForwardIndex(String query, @Nullable int[] validDocIds, Set<Integer> expectedValues) {
    SegmentContext segmentContext = new SegmentContext(_noForwardIndexSegment);
    if (validDocIds != null) {
      segmentContext.setDocIdsSnapshot(MutableRoaringBitmap.bitmapOf(validDocIds));
    }
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    //noinspection unchecked
    BaseOperator<DistinctResultsBlock> op =
        (BaseOperator<DistinctResultsBlock>) PLAN_MAKER.makeSegmentPlanNode(segmentContext, queryContext).run();
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertEquals(table.size(), expectedValues.size());
    assertEquals(extractIntValues(table), expectedValues);
  }

  @DataProvider(name = "noForwardIndexQueries")
  public Object[][] noForwardIndexQueries() {
    String select = "SELECT DISTINCT intColumn FROM testTable";
    String indexFilter = " WHERE intColumn IN (3, 4)";
    // Documents 13 to 24
    String scanFilter = " WHERE scanFilterColumn BETWEEN 75 AND 86";
    // Documents 13 to 15
    String narrowScanFilter = " WHERE scanFilterColumn BETWEEN 84 AND 86";
    int[] validDocIds = new int[]{13, 24, 25, 35};
    return new Object[][]{
        {select, validDocIds, Set.of(3, 4, 5)},
        {select + indexFilter, validDocIds, Set.of(3, 4)},
        {select + scanFilter, validDocIds, Set.of(3, 4)},
        {OPT_SCAN + select, validDocIds, Set.of(3, 4, 5)},
        {select + indexFilter, null, Set.of(3, 4)},
        {select + narrowScanFilter, null, Set.of(3, 4, 5)},
        {OPT_SCAN + select + narrowScanFilter, null, Set.of(3, 4, 5)}
    };
  }

  // ==================== Null Handling Tests ====================

  @Test
  public void testNullIncludedWithWideFilter() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 0 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertEquals(table.size(), NULL_NUM_UNIQUE + 1);
    assertTrue(containsNull(table));
  }

  @Test
  public void testNullExcludedWithSelectiveFilter() {
    _activeSegment = _nullSegment;

    // filterColumn < 500 → docs 0-499, all non-null
    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn < 500 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertFalse(containsNull(table));
    assertEquals(table.size(), NULL_NUM_UNIQUE);
  }

  @Test
  public void testNullWithPartialFilter() {
    _activeSegment = _nullSegment;

    // filterColumn >= 940 → docs 940-999 (10 non-null + 50 null)
    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 940 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertTrue(containsNull(table));
    assertEquals(table.size(), 11); // 10 unique non-null + null
  }

  @Test
  public void testNullHandlingOrderBy() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> orderOp = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 0 "
            + "ORDER BY intColumn LIMIT 1000");
    ResultTable resultTable = orderOp.nextBlock().getDistinctTable().toResultTable();
    assertEquals(resultTable.getRows().size(), NULL_NUM_UNIQUE + 1);
    assertEquals(resultTable.getRows().get(0)[0], 0);
    assertNull(resultTable.getRows().get(resultTable.getRows().size() - 1)[0]);
  }

  @Test
  public void testNullHandlingOrderByNullsFirstLimit() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> limitOp = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 0 "
            + "ORDER BY intColumn NULLS FIRST LIMIT 10");
    ResultTable resultTable = limitOp.nextBlock().getDistinctTable().toResultTable();
    assertEquals(resultTable.getRows().size(), 10);
    assertNull(resultTable.getRows().get(0)[0]);
    assertTrue(containsNull(resultTable));
  }

  @Test
  public void testNullHandlingOrderByNullsLastLimit() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> limitOp = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 0 "
            + "ORDER BY intColumn LIMIT 10");
    ResultTable resultTable = limitOp.nextBlock().getDistinctTable().toResultTable();
    assertEquals(resultTable.getRows().size(), 10);
    assertFalse(containsNull(resultTable));
    assertEquals(resultTable.getRows().get(0)[0], 0);
    assertEquals(resultTable.getRows().get(resultTable.getRows().size() - 1)[0], 9);
  }

  @Test
  public void testNullHandlingOrderByDescNullsLastLimit() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> limitOp = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 0 "
            + "ORDER BY intColumn DESC NULLS LAST LIMIT 10");
    ResultTable resultTable = limitOp.nextBlock().getDistinctTable().toResultTable();
    assertEquals(resultTable.getRows().size(), 10);
    assertFalse(containsNull(resultTable));
    assertEquals(resultTable.getRows().get(0)[0], 49);
    assertEquals(resultTable.getRows().get(resultTable.getRows().size() - 1)[0], 40);
  }

  @Test
  public void testNullHandlingInvertedVsScan() {
    _activeSegment = _nullSegment;
    String query = "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 940 "
        + "ORDER BY intColumn LIMIT 1000";

    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV_NULLS + query);
    ResultTable invertedResultTable = invertedOp.nextBlock().getDistinctTable().toResultTable();
    assertTrue(usedInvertedIndex(invertedOp));

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN_NULLS + query);
    ResultTable scanResultTable = scanOp.nextBlock().getDistinctTable().toResultTable();
    assertFalse(usedInvertedIndex(scanOp));

    assertEquals(extractOrderedIntValues(invertedResultTable), extractOrderedIntValues(scanResultTable));
    assertTrue(containsNull(invertedResultTable));
  }

  @Test
  public void testNullPreservedInBrokerResultWithoutOrderByLimit() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV_NULLS + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn >= 940 LIMIT 10");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));

    ResultTable resultTable = table.toResultTable();
    assertEquals(resultTable.getRows().size(), 10);
    assertTrue(containsNull(resultTable));

    int nonNullValues = 0;
    for (Object[] row : resultTable.getRows()) {
      if (row[0] != null) {
        nonNullValues++;
      }
    }
    assertEquals(nonNullValues, 9);
  }

  /// Without a filter, the value stored for null rows is in the result only when some row holds it as a real value. It
  /// is the default null value, or the ingestion time when the column is the time column and its default is not a valid
  /// time.
  @Test(dataProvider = "segmentsWithNullRows")
  public void testNullRowsWithoutFilter(String segmentName, boolean isTimeColumn, boolean hasForwardIndex,
      Integer[] values)
      throws Exception {
    Schema.SchemaBuilder schemaBuilder = new Schema.SchemaBuilder();
    if (isTimeColumn) {
      schemaBuilder.addDateTime(INT_COLUMN, DataType.INT, "1:DAYS:EPOCH", "1:DAYS");
    } else {
      schemaBuilder.addSingleValueDimension(INT_COLUMN, DataType.INT);
    }
    Schema schema = schemaBuilder.build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setTimeColumnName(isTimeColumn ? INT_COLUMN : null)
        .setInvertedIndexColumns(List.of(INT_COLUMN))
        .setFieldConfigList(hasForwardIndex ? List.of() : List.of(NO_FORWARD_INDEX_CONFIG))
        .setNullHandlingEnabled(true)
        .build();
    List<GenericRow> records = new ArrayList<>(values.length);
    Set<Integer> expectedValues = new HashSet<>();
    for (Integer value : values) {
      GenericRow record = new GenericRow();
      record.putValue(INT_COLUMN, value);
      records.add(record);
      if (value != null) {
        expectedValues.add(value);
      }
    }
    _activeSegment = buildSegment(segmentName, schema, tableConfig, records);

    String query = "SET enableNullHandling=true; SELECT DISTINCT intColumn FROM testTable";
    BaseOperator<DistinctResultsBlock> op = getOperator(hasForwardIndex ? OPT_INV + query : query);
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op) || usedSortedIndex(op));
    assertEquals(table.size(), expectedValues.size() + 1);
    assertEquals(extractIntValues(table), expectedValues);
    assertTrue(containsNull(table));
  }

  @DataProvider(name = "segmentsWithNullRows")
  public Object[][] segmentsWithNullRows() {
    // Integer.MIN_VALUE is the default null value of the column. It is not a valid time, so the time column stores the
    // current day instead, which is after the other days and keeps the last segment sorted.
    return new Object[][]{
        {"unsortedRealValue", false, true, new Integer[]{7, null, 8, Integer.MIN_VALUE}},
        {"noForwardIndexRealValue", false, false, new Integer[]{7, null, 8, Integer.MIN_VALUE}},
        {"sortedRealValue", false, true, new Integer[]{null, Integer.MIN_VALUE, 7, 8}},
        {"unsortedNullOnly", false, true, new Integer[]{7, null, 8}},
        {"noForwardIndexNullOnly", false, false, new Integer[]{7, null, 8}},
        {"sortedNullOnly", false, true, new Integer[]{null, 7, 8}},
        {"unsortedTime", true, true, new Integer[]{19000, null, 18000}},
        {"noForwardIndexTime", true, false, new Integer[]{19000, null, 18000}},
        {"sortedTime", true, true, new Integer[]{18000, 19000, null}}
    };
  }

  @Test
  public void testPlaceholderWithoutNullHandling() {
    _activeSegment = _nullSegment;

    BaseOperator<DistinctResultsBlock> op = getOperator(
        OPT_INV + "SELECT DISTINCT intColumn FROM testTable WHERE filterColumn > 0 LIMIT 1000");
    DistinctTable table = op.nextBlock().getDistinctTable();
    assertTrue(usedInvertedIndex(op));
    assertFalse(containsNull(table));
    // Without null handling: 50 real values + Integer.MIN_VALUE placeholder = 51
    assertEquals(table.size(), NULL_NUM_UNIQUE + 1);
  }

  // ==================== Execution Statistics ====================

  /// Inverted-index path emits `numDocsScanned` for matching docs and `numEntriesScannedPostFilter` for dictionary
  /// entries examined; scan fallback emits the same `numDocsScanned` but reports it again as
  /// `numEntriesScannedPostFilter` since the scan visits every matching doc. Both paths agree on total docs and on
  /// the matching doc count for the same filter.
  @Test
  public void testExecutionStatistics() {
    _activeSegment = _intSegment;

    // IN-list filter matches 10 values × 100 records = 1000 docs.
    String inListQuery =
        "SELECT DISTINCT intColumn FROM testTable WHERE intColumn IN (0,1,2,3,4,5,6,7,8,9) LIMIT 100";
    BaseOperator<DistinctResultsBlock> invertedOp = getOperator(OPT_INV + inListQuery);
    invertedOp.nextBlock();
    assertTrue(usedInvertedIndex(invertedOp));
    ExecutionStatistics invertedStats = invertedOp.getExecutionStatistics();
    assertEquals(invertedStats.getNumDocsScanned(), 1000);
    assertEquals(invertedStats.getNumTotalDocs(), INT_NUM_RECORDS);
    assertTrue(invertedStats.getNumEntriesScannedPostFilter() > 0);

    BaseOperator<DistinctResultsBlock> scanOp = getOperator(OPT_SCAN + inListQuery);
    scanOp.nextBlock();
    assertFalse(usedInvertedIndex(scanOp));
    ExecutionStatistics scanStats = scanOp.getExecutionStatistics();
    assertEquals(scanStats.getNumDocsScanned(), 1000);
    assertEquals(scanStats.getNumTotalDocs(), INT_NUM_RECORDS);
    assertEquals(scanStats.getNumEntriesScannedPostFilter(), 1000);

    // Empty filter: no docs scanned, no entries examined.
    String emptyQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn = -1 LIMIT 100";
    BaseOperator<DistinctResultsBlock> emptyOp = getOperator(OPT_INV + emptyQuery);
    emptyOp.nextBlock();
    ExecutionStatistics emptyStats = emptyOp.getExecutionStatistics();
    assertEquals(emptyStats.getNumDocsScanned(), 0);
    assertEquals(emptyStats.getNumEntriesScannedPostFilter(), 0);
    assertEquals(emptyStats.getNumTotalDocs(), INT_NUM_RECORDS);

    // Wide filter matching all docs but those of one value.
    String wideQuery = "SELECT DISTINCT intColumn FROM testTable WHERE intColumn <> 0 LIMIT 1000";
    BaseOperator<DistinctResultsBlock> wideOp = getOperator(OPT_INV + wideQuery);
    wideOp.nextBlock();
    ExecutionStatistics wideStats = wideOp.getExecutionStatistics();
    assertEquals(wideStats.getNumDocsScanned(), INT_NUM_RECORDS - INT_RECORDS_PER_VALUE);
    assertEquals(wideStats.getNumTotalDocs(), INT_NUM_RECORDS);
  }
}
