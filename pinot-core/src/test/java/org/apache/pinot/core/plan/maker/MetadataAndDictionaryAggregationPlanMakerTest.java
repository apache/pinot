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
package org.apache.pinot.core.plan.maker;

import java.io.File;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.query.AggregationOperator;
import org.apache.pinot.core.operator.query.DictionaryBasedDistinctOperator;
import org.apache.pinot.core.operator.query.DistinctOperator;
import org.apache.pinot.core.operator.query.FastFilteredCountOperator;
import org.apache.pinot.core.operator.query.GroupByOperator;
import org.apache.pinot.core.operator.query.NonScanBasedAggregationOperator;
import org.apache.pinot.core.operator.query.SelectionOnlyOperator;
import org.apache.pinot.core.plan.AggregationPlanNode;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.QueryContext.SegmentRowFilter;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImplTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.upsert.ConcurrentMapPartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.local.upsert.UpsertUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeGranularitySpec;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterTest;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class MetadataAndDictionaryAggregationPlanMakerTest {
  private static final String AVRO_DATA = "data" + File.separator + "test_data-sv.avro";
  private static final String SEGMENT_NAME = "testTable_201711219_20171120";
  // A small segment with fully predictable data so aggregation results can be asserted exactly. It holds the 10 rows
  // metricCol = i, intCol = i + 10, bytesCol = new byte[]{(byte) i} for i = 1..10, with every row duplicated (20 rows
  // total).
  private static final String PREDICTABLE_TABLE_NAME = "predictableTable";
  private static final String PREDICTABLE_SEGMENT_NAME = "predictableTable_segment";
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), "MetadataAndDictionaryAggregationPlanMakerTest");
  private static final InstancePlanMakerImplV2 PLAN_MAKER = new InstancePlanMakerImplV2();
  private static final Schema CONSUMING_SCHEMA = new Schema.SchemaBuilder()
      .setSchemaName("consumingTable")
      .addSingleValueDimension("intCol", DataType.INT)
      .build();

  private IndexSegment _indexSegment;
  private IndexSegment _upsertIndexSegment;
  private IndexSegment _predictableSegment;

  @BeforeTest
  public void buildSegment()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);

    // Get resource file path.
    URL resource = getClass().getClassLoader().getResource(AVRO_DATA);
    assertNotNull(resource);
    String filePath = resource.getFile();

    // Build the segment schema.
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testTable").addMetric("column1", FieldSpec.DataType.INT)
        .addMetric("column3", FieldSpec.DataType.INT).addSingleValueDimension("column5", FieldSpec.DataType.STRING)
        .addSingleValueDimension("column6", FieldSpec.DataType.INT)
        .addSingleValueDimension("column7", FieldSpec.DataType.INT)
        .addSingleValueDimension("column9", FieldSpec.DataType.INT)
        .addSingleValueDimension("column11", FieldSpec.DataType.STRING)
        .addSingleValueDimension("column12", FieldSpec.DataType.STRING).addMetric("column17", FieldSpec.DataType.INT)
        .addMetric("column18", FieldSpec.DataType.INT)
        .addTime(new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "daysSinceEpoch"), null).build();
    // The segment generation code in SegmentColumnarIndexCreator will throw
    // exception if start and end time in time column are not in acceptable
    // range. For this test, we first need to fix the input avro data
    // to have the time column values in allowed range. Until then, the check
    // is explicitly disabled
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setSegmentTimeValueCheck(false);
    ingestionConfig.setRowTimeValueCheck(false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
        .setTimeColumnName("daysSinceEpoch")
        .setInvertedIndexColumns(List.of("column6", "column7", "column11", "column17", "column18"))
        .setIngestionConfig(ingestionConfig)
        .build();

    // Create the segment generator config.
    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(tableConfig, schema);
    segmentGeneratorConfig.setInputFilePath(filePath);
    segmentGeneratorConfig.setTableName("testTable");
    segmentGeneratorConfig.setSegmentName(SEGMENT_NAME);
    segmentGeneratorConfig.setOutDir(INDEX_DIR.getAbsolutePath());

    // Build the index segment.
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(segmentGeneratorConfig);
    driver.build();

    buildPredictableSegment();
  }

  /// Builds a segment with fully predictable data so that aggregation results can be asserted exactly. It contains the
  /// 10 rows where row {@code i} (for {@code i = 1..10}) has {@code metricCol = i}, {@code intCol = i + 10},
  /// {@code doubleCol = i + 0.5} and {@code bytesCol = new byte[]{(byte) i}}, and every row is duplicated (20 rows
  /// total).
  private void buildPredictableSegment()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(PREDICTABLE_TABLE_NAME)
        .addMetric("metricCol", FieldSpec.DataType.INT)
        .addMetric("intCol", FieldSpec.DataType.INT)
        .addMetric("doubleCol", FieldSpec.DataType.DOUBLE)
        .addSingleValueDimension("bytesCol", FieldSpec.DataType.BYTES)
        .build();
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(PREDICTABLE_TABLE_NAME).build();

    List<GenericRow> records = new ArrayList<>(20);
    // Add each row twice.
    for (int n = 0; n < 2; n++) {
      for (int i = 1; i <= 10; i++) {
        GenericRow record = new GenericRow();
        record.putValue("metricCol", i);
        record.putValue("intCol", i + 10);
        record.putValue("doubleCol", i + 0.5);
        record.putValue("bytesCol", new byte[]{(byte) i});
        records.add(record);
      }
    }

    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(tableConfig, schema);
    segmentGeneratorConfig.setTableName(PREDICTABLE_TABLE_NAME);
    segmentGeneratorConfig.setSegmentName(PREDICTABLE_SEGMENT_NAME);
    segmentGeneratorConfig.setOutDir(INDEX_DIR.getAbsolutePath());

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(segmentGeneratorConfig,
        new GenericRowRecordReader(records));
    driver.build();
  }

  @BeforeClass
  public void loadSegment()
      throws Exception {
    ServerMetrics.register(mock(ServerMetrics.class));
    _indexSegment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.heap);
    _upsertIndexSegment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.heap);
    _predictableSegment = ImmutableSegmentLoader.load(new File(INDEX_DIR, PREDICTABLE_SEGMENT_NAME), ReadMode.heap);
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getTableDataDir()).thenReturn(INDEX_DIR);
    UpsertContext upsertContext = new UpsertContext.Builder()
        .setTableConfig(mock(TableConfig.class))
        .setSchema(mock(Schema.class))
        .setTableDataManager(tableDataManager)
        .setPrimaryKeyColumns(List.of("column6"))
        .setComparisonColumns(List.of("daysSinceEpoch"))
        .build();
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager("testTable_REALTIME", 0, upsertContext);
    ((ImmutableSegmentImpl) _upsertIndexSegment).enableUpsert(upsertMetadataManager,
        new ThreadSafeMutableRoaringBitmap(), null);
  }

  @AfterClass
  public void destroySegment() {
    _indexSegment.destroy();
    _upsertIndexSegment.offload();
    _upsertIndexSegment.destroy();
    _predictableSegment.destroy();
  }

  @AfterTest
  public void deleteSegment() {
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  @Test(dataProvider = "testPlanMakerDataProvider")
  public void testPlanMaker(String query, Class<? extends Operator<?>> operatorClass,
      Class<? extends Operator<?>> upsertOperatorClass) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_indexSegment), queryContext).run();
    assertTrue(operatorClass.isInstance(operator));
    if (operator instanceof NonScanBasedAggregationOperator) {
      for (AggregationFunction<?, ?> function : queryContext.getAggregationFunctions()) {
        assertTrue(AggregationPlanNode.isDictionaryOrMetadataBased(function.getType()), function.getType().getName());
      }
    }

    SegmentContext segmentContext = new SegmentContext(_upsertIndexSegment);
    segmentContext.setDocIdsSnapshot(UpsertUtils.getQueryableDocIdsSnapshotFromSegment(_upsertIndexSegment));
    Operator<?> upsertOperator = PLAN_MAKER.makeSegmentPlanNode(segmentContext, queryContext).run();
    assertTrue(upsertOperatorClass.isInstance(upsertOperator));

    // When every document is valid, the segment is planned like one without upsert
    segmentContext.setDocIdsSnapshot(
        MutableRoaringBitmap.bitmapOfRange(0, _upsertIndexSegment.getSegmentMetadata().getTotalDocs()));
    Operator<?> allValidOperator = PLAN_MAKER.makeSegmentPlanNode(segmentContext, queryContext).run();
    assertTrue(operatorClass.isInstance(allValidOperator));
  }

  @Test(dataProvider = "dictionaryOrMetadataBasedFunctions")
  public void testIsDictionaryOrMetadataBased(AggregationFunctionType functionType, boolean expected) {
    assertEquals(AggregationPlanNode.isDictionaryOrMetadataBased(functionType), expected);
  }

  @DataProvider(name = "dictionaryOrMetadataBasedFunctions")
  public Object[][] dictionaryOrMetadataBasedFunctions() {
    return new Object[][]{
        // Metadata only
        {AggregationFunctionType.COUNT, true},
        // Dictionary or metadata
        {AggregationFunctionType.MAX, true},
        // Dictionary only
        {AggregationFunctionType.MAXSTRING, true},
        {AggregationFunctionType.DISTINCTCOUNTBITMAP, true},
        // Always scanned
        {AggregationFunctionType.SUM, false},
        {AggregationFunctionType.AVG, false},
        // Answered from the text index
        {AggregationFunctionType.TEXTSCORESTATS, false}
    };
  }

  /// Verifies the partial metadata-based aggregation path. When a query mixes a metadata-eligible function (MAX) with a
  /// non-eligible one (SUM), the plan uses an {@link AggregationOperator} that pre-aggregates the eligible function
  /// from metadata while scanning the rest. Before this feature, a non-scan based operator was used only when _all_
  /// functions were metadata eligible; a mixed query would have scanned every function.
  ///
  /// To prove the eligible function is actually served from metadata (and not scanned), the column dictionary is
  /// overridden to report a bogus max value that does not exist in the data. MAX equals the bogus value only if the
  /// metadata path is taken (a scan would return the true max of 10), while SUM equals the true scanned sum of
  /// {@code metricCol} ((1 + 2 + ... + 10) over the two row copies = 110).
  @Test
  public void testPartialMetadataBasedAggregationServesEligibleFromMetadata() {
    int bogusMax = 999_999_999;
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "select max(metricCol), sum(metricCol) from " + PREDICTABLE_TABLE_NAME);

    // Override only metricCol's dictionary max value; everything else delegates to the real segment.
    DataSource realDataSource = _predictableSegment.getDataSource("metricCol", queryContext.getSchema());
    Dictionary dictionaryWithBogusMax = mock(Dictionary.class, delegatesTo(realDataSource.getDictionary()));
    doReturn(bogusMax).when(dictionaryWithBogusMax).getMaxVal();
    DataSource dataSourceWithBogusMax = mock(DataSource.class, delegatesTo(realDataSource));
    doReturn(dictionaryWithBogusMax).when(dataSourceWithBogusMax).getDictionary();
    IndexSegment segment = mock(IndexSegment.class, delegatesTo(_predictableSegment));
    doReturn(dataSourceWithBogusMax).when(segment).getDataSource(eq("metricCol"), any());

    Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), queryContext).run();
    // A mixed query must use the (partial) AggregationOperator, not the fully non-scan based operator.
    assertTrue(operator instanceof AggregationOperator);

    AggregationResultsBlock resultsBlock = (AggregationResultsBlock) operator.nextBlock();
    List<Object> results = resultsBlock.getResults();
    assertNotNull(results);
    // MAX is served from the (overridden) dictionary metadata, so the bogus value proves the metadata path was used.
    assertEquals(((Number) results.get(0)).doubleValue(), (double) bogusMax);
    // SUM is scanned, so the result is the true sum of metricCol: (1 + 2 + ... + 10) over the two row copies = 110.
    assertEquals(((Number) results.get(1)).doubleValue(), 110.0);
  }

  /// {@code distinctcount} over a dictionary-encoded column is resolved entirely from the dictionary (its cardinality
  /// is the number of distinct values), so it must plan to the fully non-scan {@link NonScanBasedAggregationOperator}
  /// without a mock. {@code metricCol} holds the 10 distinct values 1..10 across 20 (duplicated) rows, so the distinct
  /// count is 10 even though the segment has 20 docs.
  @Test
  public void testDistinctCountResolvedFromDictionary() {
    // Sanity check that the fixture actually has duplicate rows, so distinct count < total docs is a meaningful result.
    assertEquals(_predictableSegment.getSegmentMetadata().getTotalDocs(), 20);

    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("select distinctcount(metricCol) from " + PREDICTABLE_TABLE_NAME);

    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    // The column is dictionary-encoded, so DISTINCTCOUNT is resolved from the dictionary without scanning the segment.
    assertTrue(operator instanceof NonScanBasedAggregationOperator);

    AggregationResultsBlock resultsBlock = (AggregationResultsBlock) operator.nextBlock();
    List<Object> results = resultsBlock.getResults();
    assertNotNull(results);
    // The intermediate result is the set of distinct dictionary values: metricCol has 10 distinct values (1..10),
    // fewer than the 20 total docs, proving DISTINCTCOUNT counts distinct values rather than rows.
    assertEquals(((Set<?>) results.get(0)).size(), 10);
  }

  /// Tests for aggregations that cannot be resolved from dictionary/metadata and must therefore fall back to
  /// the scan-based {@link AggregationOperator}, still returning the correct scanned result:
  ///
  /// - a single non-resolvable aggregation with no filter ({@code sum(metricCol)}): the partial metadata path
  ///   evaluates eligibility per function, and when none is resolvable it must fall back to a full scan rather than
  ///   emitting a (partial) non-scan operator with zero resolved functions;
  /// - an aggregation over an expression argument ({@code max(add(metricCol, intCol))}): the argument is not a plain
  ///   column reference, so it cannot be resolved from dictionary/metadata.
  @Test(dataProvider = "nonResolvableScanQueries")
  public void testNonResolvableAggregationFallsToScan(String description, String query, double expectedResult) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);

    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    assertTrue(operator instanceof AggregationOperator, description);

    AggregationResultsBlock resultsBlock = (AggregationResultsBlock) operator.nextBlock();
    List<Object> results = resultsBlock.getResults();
    assertNotNull(results, description);
    assertEquals(((Number) results.get(0)).doubleValue(), expectedResult, description);
  }

  @DataProvider(name = "nonResolvableScanQueries")
  public Object[][] nonResolvableScanQueries() {
    return new Object[][]{
        // SUM is not resolvable from metadata and is scanned: (1 + 2 + ... + 10) over the two row copies = 110.
        {"single non-resolvable aggregation", "select sum(metricCol) from " + PREDICTABLE_TABLE_NAME, 110.0},
        // add(metricCol, intCol) = i + (i + 10) is an expression argument, so it is scanned; max over i = 1..10 is 30.
        {"aggregation over expression argument",
            "select max(add(metricCol, intCol)) from " + PREDICTABLE_TABLE_NAME, 30.0}
    };
  }

  /// MIN/MAX derive their result numerically from the column min/max, which is only valid for numeric columns.
  /// For a non-numeric (BYTES) column the dictionary stores raw values that cannot be
  /// parsed as numbers, so {@code max(bytesCol)} and {@code min(bytesCol)} must fall back to the scan-based
  /// {@link AggregationOperator} rather than being (wrongly) resolved from the dictionary by a
  /// {@link NonScanBasedAggregationOperator}. The scan path in turn throws a
  /// {@link BadQueryRequestException} for non-numeric aggregation.
  @Test
  public void testMinMaxOnNonNumericColumnFallsToScan() {
    assertNotNull(_predictableSegment.getDataSourceNullable("bytesCol").getDictionary());

    for (String function : List.of("max", "min")) {
      String query = "select " + function + "(bytesCol) from " + PREDICTABLE_TABLE_NAME;
      QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
      Operator<?> operator =
          PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
      // MIN/MAX on a non-numeric column must fall back to the scan-based AggregationOperator, not the metadata path.
      assertTrue(operator instanceof AggregationOperator, query);
      assertFalse(operator instanceof NonScanBasedAggregationOperator, query);

      // Running the scan path proves it still executes and correctly rejects the non-numeric aggregation rather than
      // producing a wrong result.
      BadQueryRequestException exception = expectThrows(BadQueryRequestException.class, operator::nextBlock);
      assertTrue(exception.getMessage().contains("Cannot compute " + function + " for non-numeric type: BYTES"),
          exception.getMessage());
    }
  }

  /// MINLONG/MAXLONG only accept integer columns and MINSTRING/MAXSTRING only accept STRING columns. A dictionary on
  /// a column of any other type must not make them resolvable from the dictionary: the resolver would either throw
  /// (MINLONG over DOUBLE) or return the raw dictionary value (MINSTRING over INT). They must fall back to the scan.
  @Test(dataProvider = "typedMinMaxOnWrongColumnType")
  public void testTypedMinMaxOnWrongColumnTypeFallsToScan(String query) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    assertTrue(operator instanceof AggregationOperator, query);
    assertFalse(operator instanceof NonScanBasedAggregationOperator, query);
  }

  @DataProvider(name = "typedMinMaxOnWrongColumnType")
  public Object[][] typedMinMaxOnWrongColumnType() {
    return new Object[][]{
        {"select minLong(doubleCol) from " + PREDICTABLE_TABLE_NAME},
        {"select maxLong(doubleCol) from " + PREDICTABLE_TABLE_NAME},
        {"select minLong(doubleCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME},
        {"select minString(intCol) from " + PREDICTABLE_TABLE_NAME},
        {"select maxString(intCol) from " + PREDICTABLE_TABLE_NAME},
        {"select minString(intCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME}
    };
  }

  /// With a scanned aggregation present, the metadata-eligible functions are still resolved by the partial path.
  /// MINLONG over a DOUBLE column used to throw there because it was treated as eligible; it must now be scanned.
  @Test
  public void testMinLongOnDoubleColumnWithScannedAggregationExecutes() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "select minLong(doubleCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    List<Object> results = ((AggregationResultsBlock) operator.nextBlock()).getResults();
    assertNotNull(results);
    // minLong(doubleCol) scans 1.5 as 1
    assertEquals(results.get(0), 1L);
    // sum(intCol) = (11 + ... + 20) over the two row copies
    assertEquals(((Number) results.get(1)).doubleValue(), 310.0);
  }

  /// With a scanned aggregation present, MINSTRING/MAXSTRING over a numeric column used to be resolved from the
  /// numeric dictionary by the partial path. They must be scanned now, which rejects the numeric input.
  @Test(dataProvider = "stringMinMaxOnIntColumnWithScannedAggregation")
  public void testStringMinMaxOnIntColumnWithScannedAggregationIsRejected(String query) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    expectThrows(BadQueryRequestException.class, operator::nextBlock);
  }

  @DataProvider(name = "stringMinMaxOnIntColumnWithScannedAggregation")
  public Object[][] stringMinMaxOnIntColumnWithScannedAggregation() {
    return new Object[][]{
        {"select minString(intCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME},
        {"select maxString(intCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME}
    };
  }

  /// MINLONG/MAXLONG over an integer column are still resolved from the dictionary.
  @Test
  public void testMinMaxLongOnIntegerColumnStillResolvedFromDictionary() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "select minLong(intCol), maxLong(intCol) from " + PREDICTABLE_TABLE_NAME);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    assertTrue(operator instanceof NonScanBasedAggregationOperator);
    List<Object> results = ((AggregationResultsBlock) operator.nextBlock()).getResults();
    assertEquals(results, List.of(11L, 20L));
  }

  /// Verifies that a column aggregation resolved by metadata is excluded from the scan projection,
  /// so the partial path only reads the columns needed by the scanned aggregations. The reduced projection is also
  /// reflected in numEntriesScannedPostFilter (20 docs * 1 column instead of 40).
  @Test
  public void testResolvedOnlyColumnExcludedFromProjection() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "select max(metricCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    assertTrue(operator instanceof AggregationOperator);

    BaseProjectOperator<?> projectOperator = ((AggregationOperator) operator).getChildOperators().get(0);
    // Only intCol (used by the scanned sum) is projected; metricCol (used solely by the resolved max) is excluded.
    assertEquals(projectOperator.getNumColumnsProjected(), 1);
    assertTrue(projectOperator.getSourceColumnContextMap().containsKey("intCol"));
    assertFalse(projectOperator.getSourceColumnContextMap().containsKey("metricCol"));

    AggregationResultsBlock resultsBlock = (AggregationResultsBlock) operator.nextBlock();
    List<Object> results = resultsBlock.getResults();
    assertNotNull(results);
    // max(metricCol) is resolved from the dictionary; sum(intCol) is scanned.
    // intCol = i + 10 for i = 1..10 over the two row copies, so sum(intCol) = 2 * (11 + 12 + ... + 20) = 310.
    assertEquals(((Number) results.get(0)).doubleValue(), 10.0);
    assertEquals(((Number) results.get(1)).doubleValue(), 310.0);

    // All 20 docs are still scanned for the unresolved sum(intCol).
    assertEquals(operator.getExecutionStatistics().getNumDocsScanned(), 20);
    // With metricCol excluded, only 1 column is projected, so entries scanned post-filter is 20 docs * 1 column = 20
    // (it would be 40 if the resolved-only metricCol were still projected).
    assertEquals(operator.getExecutionStatistics().getNumEntriesScannedPostFilter(), 20);
  }

  /// Without a filter, a consuming segment answers from the dictionary like a sealed one. With a filter that matches
  /// every document, only COUNT is answered without a scan.
  @Test(dataProvider = "consumingSegmentPlans")
  public void testConsumingSegmentPlan(String query, Class<?> expectedOperatorClass)
      throws Exception {
    MutableSegment segment = createConsumingSegment();
    try {
      QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
      Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), queryContext).run();
      assertTrue(expectedOperatorClass.isInstance(operator), query);
    } finally {
      segment.destroy();
    }
  }

  @DataProvider(name = "consumingSegmentPlans")
  public Object[][] consumingSegmentPlans() {
    return new Object[][]{
        {"select max(intCol) from consumingTable", NonScanBasedAggregationOperator.class},
        {"select max(intCol) from consumingTable where intCol between 1 and 10", AggregationOperator.class},
        {"select count(*) from consumingTable where intCol between 1 and 10", NonScanBasedAggregationOperator.class},
        {"select distinct intCol from consumingTable", DictionaryBasedDistinctOperator.class},
        {"select distinct intCol from consumingTable where intCol between 1 and 10", DistinctOperator.class}
    };
  }

  /// The filter, or the row-level security policy, matches every document of the consuming segment when the query is
  /// planned. It does not match the rows indexed after that, so they must stay out of the result.
  @Test(dataProvider = "trueFalse")
  public void testConsumingSegmentExcludesRowsIndexedAfterPlanning(boolean useRowFilter)
      throws Exception {
    MutableSegment segment = createConsumingSegment();
    try {
      String select = "select count(*), min(intCol), max(intCol), distinctcount(intCol) from consumingTable";
      QueryContext filteredQueryContext =
          QueryContextConverterUtils.getQueryContext(select + " where intCol between 1 and 10");
      QueryContext queryContext;
      if (useRowFilter) {
        queryContext = QueryContextConverterUtils.getQueryContext(select);
        queryContext.setSegmentRowFilters(
            Map.of(segment, new SegmentRowFilter(filteredQueryContext.getFilter(), CONSUMING_SCHEMA)));
      } else {
        queryContext = filteredQueryContext;
      }
      Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), queryContext).run();
      indexIntCol(segment, 0);
      indexIntCol(segment, 11);

      List<Object> results = ((AggregationResultsBlock) operator.nextBlock()).getResults();
      assertNotNull(results);
      assertEquals(results.get(0), 10L);
      assertEquals(((Number) results.get(1)).doubleValue(), 1.0);
      assertEquals(((Number) results.get(2)).doubleValue(), 10.0);
      assertEquals(results.get(3), Set.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
    } finally {
      segment.destroy();
    }
  }

  @DataProvider(name = "trueFalse")
  public Object[][] trueFalse() {
    return new Object[][]{{true}, {false}};
  }

  /// COUNT is answered without a scan and DISTINCTCOUNT is scanned. Every row holds a different value, so both return
  /// the same number when they cover the same documents, even when rows are indexed while the query is planned.
  @Test
  public void testConsumingSegmentCountCoversScannedDocs()
      throws Exception {
    MutableSegment segment = createConsumingSegment();
    try {
      // Indexes another row each time the number of documents is about to be read
      MutableSegment growingSegment = mock(MutableSegment.class, delegatesTo(segment));
      doAnswer(invocation -> {
        indexIntCol(segment, segment.getSegmentMetadata().getTotalDocs() + 1);
        return segment.getSegmentMetadata();
      }).when(growingSegment).getSegmentMetadata();
      QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
          "select count(*), distinctcount(intCol) from consumingTable where intCol > 0");
      Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(growingSegment), queryContext).run();
      assertTrue(operator instanceof AggregationOperator);

      List<Object> results = ((AggregationResultsBlock) operator.nextBlock()).getResults();
      assertNotNull(results);
      assertEquals(results.get(0), (long) ((Set<?>) results.get(1)).size());
    } finally {
      segment.destroy();
    }
  }

  /// Creates a consuming segment holding the 10 rows `intCol = i` for `i = 1..10`.
  private MutableSegment createConsumingSegment()
      throws Exception {
    MutableSegment segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(CONSUMING_SCHEMA, Set.of(), Set.of(), Set.of(), false);
    for (int i = 1; i <= 10; i++) {
      indexIntCol(segment, i);
    }
    return segment;
  }

  private void indexIntCol(MutableSegment segment, int value)
      throws Exception {
    GenericRow row = new GenericRow();
    row.putValue("intCol", value);
    segment.index(row, null);
  }

  /// Verifies numDocsScanned and numEntriesScannedPostFilter across the three routing paths: partial metadata
  /// resolution, fully metadata-resolvable (non-scan), and full scan over multiple aggregations.
  @Test(dataProvider = "scanCostStatistics")
  public void testScanCostStatistics(String description, String query, Class<?> expectedOperatorClass,
      long expectedNumDocsScanned, long expectedNumEntriesScannedPostFilter) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    Operator<?> operator =
        PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(_predictableSegment), queryContext).run();
    assertTrue(expectedOperatorClass.isInstance(operator), description);
    // Drain the blocks so scan operators accumulate their document counts (harmless for the non-scan operator, whose
    // statistics are constant).
    operator.nextBlock();
    ExecutionStatistics stats = operator.getExecutionStatistics();
    assertEquals(stats.getNumDocsScanned(), expectedNumDocsScanned, description);
    assertEquals(stats.getNumEntriesScannedPostFilter(), expectedNumEntriesScannedPostFilter, description);
  }

  @DataProvider(name = "scanCostStatistics")
  public Object[][] scanCostStatistics() {
    return new Object[][]{
        // Partial metadata resolution: max(metricCol) is resolved from the dictionary and only sum(intCol) is
        // scanned, so a single column is projected -> 20 docs * 1 column = 20 entries scanned post-filter.
        {
            "partial metadata resolution",
            "select max(metricCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME,
            AggregationOperator.class,
            20L,
            20L
        },
        // Fully metadata-resolvable: max + min on the numeric dictionary column are both resolved, so the non-scan
        // operator is used and nothing is scanned post-filter. numDocsScanned is reported as numTotalDocs (20) for
        // backward compatibility even though no rows are actually scanned.
        {
            "fully metadata-resolvable",
            "select max(metricCol), min(metricCol) from " + PREDICTABLE_TABLE_NAME,
            NonScanBasedAggregationOperator.class,
            20L,
            0L
        },
        // Full scan over multiple aggregations: neither sum is resolvable, so both columns are scanned for all 20
        // docs -> 20 docs * 2 columns = 40 entries scanned post-filter.
        {
            "full scan multiple aggregations",
            "select sum(metricCol), sum(intCol) from " + PREDICTABLE_TABLE_NAME,
            AggregationOperator.class,
            20L,
            40L
        }
    };
  }

  @DataProvider(name = "testPlanMakerDataProvider")
  public Object[][] testPlanMakerDataProvider() {
    List<Object[]> entries = new ArrayList<>();
    // Selection
    entries.add(new Object[]{
        "select * from testTable", SelectionOnlyOperator.class, SelectionOnlyOperator.class
    });
    // Selection
    entries.add(new Object[]{
        "select column1,column5 from testTable", SelectionOnlyOperator.class, SelectionOnlyOperator.class
    });
    // Selection with filter
    entries.add(new Object[]{
        "select * from testTable where daysSinceEpoch > 100", SelectionOnlyOperator.class, SelectionOnlyOperator.class
    });
    // COUNT from metadata (via non-scan-based aggregation because it is an all-match)
    entries.add(new Object[]{
        "select count(*) from testTable", NonScanBasedAggregationOperator.class, FastFilteredCountOperator.class
    });
    // COUNT from metadata with a non-match-all filter, fast filtered count is to be used
    entries.add(new Object[]{
        "select count(*) from testTable where column1 <= 10", FastFilteredCountOperator.class,
        FastFilteredCountOperator.class
    });
    // COUNT from metadata with match all filter
    entries.add(new Object[]{
        "select count(*) from testTable where column1 > 10", NonScanBasedAggregationOperator.class,
        FastFilteredCountOperator.class
    });
    // MIN/MAX from dictionary
    entries.add(new Object[]{
        "select max(daysSinceEpoch),min(daysSinceEpoch) from testTable", NonScanBasedAggregationOperator.class,
        AggregationOperator.class
    });
    // MIN/MAX from dictionary with match all filter
    entries.add(new Object[]{
        "select max(daysSinceEpoch),min(daysSinceEpoch) from testTable where column1 > 10",
        NonScanBasedAggregationOperator.class, AggregationOperator.class
    });
    // MINMAXRANGE from dictionary
    entries.add(new Object[]{
        "select minmaxrange(daysSinceEpoch) from testTable", NonScanBasedAggregationOperator.class,
        AggregationOperator.class
    });
    // MINMAXRANGE from dictionary with match all filter
    entries.add(new Object[]{
        "select minmaxrange(daysSinceEpoch) from testTable where column1 > 10", NonScanBasedAggregationOperator.class,
        AggregationOperator.class
    });
    // Aggregation
    entries.add(new Object[]{
        "select sum(column1) from testTable", AggregationOperator.class, AggregationOperator.class
    });
    entries.add(new Object[]{
        "select count(*), sum(column1) from testTable", AggregationOperator.class, AggregationOperator.class
    });
    // Aggregation group-by
    entries.add(new Object[]{
        "select sum(column1) from testTable group by daysSinceEpoch", GroupByOperator.class, GroupByOperator.class
    });
    // COUNT from metadata, MIN from dictionary
    entries.add(new Object[]{
        "select count(*),min(column17) from testTable", NonScanBasedAggregationOperator.class, AggregationOperator.class
    });
    // Aggregation group-by
    entries.add(new Object[]{
        "select count(*),min(daysSinceEpoch) from testTable group by daysSinceEpoch", GroupByOperator.class,
        GroupByOperator.class
    });
    // DISTINCT from dictionary
    entries.add(new Object[]{
        "select distinct column6 from testTable", DictionaryBasedDistinctOperator.class, DistinctOperator.class
    });
    // DISTINCT from dictionary with match all filter
    entries.add(new Object[]{
        "select distinct column6 from testTable where column1 > 10", DictionaryBasedDistinctOperator.class,
        DistinctOperator.class
    });

    return entries.toArray(new Object[entries.size()][]);
  }
}
