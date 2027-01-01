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
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.function.FunctionRegistry.ArgumentCountBasedScalarFunction;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.core.common.BlockDocIdIterator;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.FilterBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.docidsets.NotDocIdSet;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.query.FilteredAggregationOperator;
import org.apache.pinot.core.operator.query.SharedFilteredAggregationOperator;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils.FilteredAggregationPlan;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.TerminationException;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.ArgumentCaptor;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class FilteredAggregationsTest extends BaseQueriesTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "FilteredAggregationsTest");
  private static final String TABLE_NAME = "MyTable";
  private static final String FIRST_SEGMENT_NAME = "firstTestSegment";
  private static final String SECOND_SEGMENT_NAME = "secondTestSegment";
  private static final String RAW_LONG_COL = "RAW_LONG_COL";
  private static final String RAW_FLOAT_COL = "RAW_FLOAT_COL";
  private static final String RAW_DOUBLE_COL = "RAW_DOUBLE_COL";
  private static final String RAW_DECIMAL_COL = "RAW_DECIMAL_COL";
  private static final String INT_COL_NAME = "INT_COL";
  private static final String NO_INDEX_INT_COL_NAME = "NO_INDEX_COL";
  private static final String STATIC_INT_COL_NAME = "STATIC_INT_COL";
  private static final String BOOLEAN_COL_NAME = "BOOLEAN_COL";
  private static final String STRING_COL_NAME = "STRING_COL";
  private static final Integer NUM_ROWS = 30000;
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
      .addSingleValueDimension(NO_INDEX_INT_COL_NAME, FieldSpec.DataType.INT)
      .addSingleValueDimension(STATIC_INT_COL_NAME, FieldSpec.DataType.INT)
      .addSingleValueDimension(BOOLEAN_COL_NAME, FieldSpec.DataType.BOOLEAN)
      .addSingleValueDimension(STRING_COL_NAME, FieldSpec.DataType.STRING)
      .addMetric(RAW_LONG_COL, FieldSpec.DataType.LONG)
      .addMetric(RAW_FLOAT_COL, FieldSpec.DataType.FLOAT)
      .addMetric(RAW_DOUBLE_COL, FieldSpec.DataType.DOUBLE)
      .addMetric(RAW_DECIMAL_COL, FieldSpec.DataType.BIG_DECIMAL)
      .addMetric(INT_COL_NAME, FieldSpec.DataType.INT).build();
  private static final List<FieldConfig> FIELD_CONFIGS = new ArrayList<>();
  private static final TableConfig TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
      .setNoDictionaryColumns(List.of(RAW_LONG_COL, RAW_FLOAT_COL, RAW_DOUBLE_COL, RAW_DECIMAL_COL))
      .setInvertedIndexColumns(List.of(INT_COL_NAME, BOOLEAN_COL_NAME)).setRangeIndexColumns(List.of(INT_COL_NAME))
      .setFieldConfigList(FIELD_CONFIGS).build();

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
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);

    buildSegment(FIRST_SEGMENT_NAME);
    buildSegment(SECOND_SEGMENT_NAME);

    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(TABLE_CONFIG, SCHEMA);
    ImmutableSegment firstImmutableSegment =
        ImmutableSegmentLoader.load(new File(INDEX_DIR, FIRST_SEGMENT_NAME), indexLoadingConfig);
    ImmutableSegment secondImmutableSegment =
        ImmutableSegmentLoader.load(new File(INDEX_DIR, SECOND_SEGMENT_NAME), indexLoadingConfig);
    _indexSegment = firstImmutableSegment;
    _indexSegments = Arrays.asList(firstImmutableSegment, secondImmutableSegment);
  }

  @AfterClass
  public void tearDown() {
    _indexSegment.destroy();
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  private List<GenericRow> createTestData() {
    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    Random random = new Random();
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      row.putValue(INT_COL_NAME, i);
      // Adjacent values above 2^53 must remain distinct even when MIN also consumes the projection.
      row.putValue(RAW_LONG_COL, (1L << 53) + i);
      row.putValue(RAW_FLOAT_COL, (i % 97) * 0.125f);
      row.putValue(RAW_DOUBLE_COL, switch (i) {
        case 9999 -> 1e16;
        case 10000 -> -1e16;
        case 10001 -> 1.0;
        default -> i * 0.25;
      });
      row.putValue(RAW_DECIMAL_COL, BigDecimal.valueOf(i, 2));
      row.putValue(NO_INDEX_INT_COL_NAME, i);
      row.putValue(STATIC_INT_COL_NAME, 10);
      row.putValue(BOOLEAN_COL_NAME, random.nextBoolean());
      row.putValue(STRING_COL_NAME, RandomStringUtils.secure().nextAlphabetic(4));
      rows.add(row);
    }
    return rows;
  }

  private void buildSegment(String segmentName)
      throws Exception {
    List<GenericRow> rows = createTestData();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    config.setOutDir(INDEX_DIR.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName(segmentName);

    try (RecordReader recordReader = new GenericRowRecordReader(rows)) {
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, recordReader);
      driver.build();
    }
  }

  private void testQuery(String filterQuery, String nonFilterQuery) {
    ResultTable filterQueryResultTable = getBrokerResponse(filterQuery).getResultTable();
    ResultTable nonFilterQueryResultTable = getBrokerResponse(nonFilterQuery).getResultTable();
    assertEquals(filterQueryResultTable.getDataSchema(), nonFilterQueryResultTable.getDataSchema());
    List<Object[]> filterQueryRows = filterQueryResultTable.getRows();
    List<Object[]> nonFilterQueryRows = nonFilterQueryResultTable.getRows();
    assertEquals(filterQueryRows.size(), nonFilterQueryRows.size());
    for (int i = 0; i < filterQueryRows.size(); i++) {
      assertEquals(filterQueryRows.get(i), nonFilterQueryRows.get(i));
    }
  }

  @Test
  public void testSharedFilteredProjection() {
    // Three overlapping inputs spanning multiple blocks. A row in both filters must contribute to both sets.
    String key = "intDiv(NO_INDEX_COL, 2)";
    String query = "SELECT DISTINCTCOUNT(" + key + ") FILTER(WHERE INT_COL < 20000), "
        + "MIN(" + key + ") FILTER(WHERE INT_COL >= 10000), DISTINCTCOUNT(" + key + "), "
        + "DISTINCTCOUNT(" + key + ") FILTER(WHERE INT_COL >= 10000), "
        + "MIN(" + key + ") FILTER(WHERE INT_COL < 20000) FROM MyTable WHERE INT_COL >= 2";
    assertEquals(getBrokerResponse(query).getResultTable().getRows().getFirst(),
        new Object[]{9999, 5000.0, 14999, 10000, 1.0});

    var operator = getOperator(query);
    operator.nextBlock();
    assertEquals(operator.getExecutionStatistics().getNumEntriesScannedPostFilter(), 29998L);
    assertEquals(operator.getExecutionStatistics().getNumDocsScanned(), 29998L);
  }

  @Test
  public void testSharedProjectionReadCount() {
    String sql = "SELECT DISTINCTCOUNT(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL < 20000), "
        + "MIN(RAW_LONG_COL) FILTER(WHERE INT_COL >= 10000), "
        + "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL >= 10000) FROM MyTable WHERE INT_COL >= 2";
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst(),
        new Object[]{29998, 19998, (double) ((1L << 53) + 10000), 20000});

    // The fixture has no nulls. Enabling null handling selects the independent projection path on the same rows.
    assertEquals(countProjectedValues("SET enableNullHandling=true; " + sql, RAW_LONG_COL), 69996);
    assertEquals(countProjectedValues(sql, RAW_LONG_COL), 29998);
    assertEquals(countProjectedValues(sql.replace(RAW_LONG_COL, NO_INDEX_INT_COL_NAME), NO_INDEX_INT_COL_NAME), 29998);
  }

  private int countProjectedValues(String sql, String column) {
    DataSource source = _indexSegment.getDataSource(column);
    ForwardIndexReader<?> reader = mock(ForwardIndexReader.class, delegatesTo(source.getForwardIndex()));
    DataSource trackedSource = mock(DataSource.class, delegatesTo(source));
    doReturn(reader).when(trackedSource).getForwardIndex();
    IndexSegment segment = mock(IndexSegment.class, delegatesTo(_indexSegment));
    doReturn(trackedSource).when(segment).getDataSource(eq(column), any());
    QueryContext context = QueryContextConverterUtils.getQueryContext(sql);
    QueryScanCostContext scanCost = new QueryScanCostContext();
    try (QueryThreadContext thread = QueryThreadContext.openForSseTest()) {
      thread.getExecutionContext().setQueryScanCostContext(scanCost);
      Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), context).run();
      operator.nextBlock();
      assertEquals(scanCost.getNumDocsScanned(), operator.getExecutionStatistics().getNumDocsScanned());
      assertEquals(scanCost.getNumEntriesScannedPostFilter(),
          operator.getExecutionStatistics().getNumEntriesScannedPostFilter());
    }
    ArgumentCaptor<Integer> lengths = ArgumentCaptor.forClass(Integer.class);
    if (reader.isDictionaryEncoded()) {
      verify(reader, atLeastOnce()).readDictIds(any(int[].class), lengths.capture(), any(int[].class), any());
    } else {
      verify(reader, atLeastOnce()).readValuesSV(any(int[].class), lengths.capture(), any(long[].class), any());
      if (!context.isNullHandlingEnabled()) {
        verify(reader, never()).readValuesSV(any(int[].class), anyInt(), any(double[].class), any());
      }
    }
    return lengths.getAllValues().stream().mapToInt(Integer::intValue).sum();
  }

  @Test
  public void testSharedArgumentsWithIndependentColumns() {
    // Two shared inputs, a WHERE-only projection and a second argument needed only on matching rows.
    String sql = "SELECT SUM(RAW_LONG_COL), AVG(RAW_LONG_COL) FILTER(WHERE INT_COL < 20000), "
        + "PERCENTILE95(RAW_LONG_COL) FILTER(WHERE INT_COL >= 9999), MAX(RAW_DOUBLE_COL), "
        + "MIN(RAW_FLOAT_COL), COVAR_POP(RAW_FLOAT_COL, NO_INDEX_COL) FILTER(WHERE INT_COL >= 9999) "
        + "FROM MyTable WHERE INT_COL NOT IN (1, 25000)";
    assertSharedResults(sql);
    assertEquals(countProjectedValues(sql, RAW_LONG_COL), 29998);
    assertEquals(countProjectedValues(sql, NO_INDEX_INT_COL_NAME), 20000);
    var operator = getOperator(sql);
    operator.nextBlock();
    assertEquals(operator.getExecutionStatistics().getNumEntriesScannedPostFilter(), 3 * 29998L + 20000);
    assertEquals(operator.getExecutionStatistics().getNumDocsScanned(), 29998L + 20000);

    // factorial rejects values above 20. Only evaluate this independent argument on matching rows.
    assertSharedResults("SELECT SUM(NO_INDEX_COL), AVG(NO_INDEX_COL) FILTER(WHERE INT_COL < 10), "
        + "MAX(factorial(INT_COL)) FILTER(WHERE INT_COL < 10) FROM MyTable");
  }

  @Test
  public void testSharedProjectionTypes() {
    for (String input : List.of(NO_INDEX_INT_COL_NAME, RAW_LONG_COL, RAW_FLOAT_COL, RAW_DOUBLE_COL, RAW_DECIMAL_COL)) {
      assertSharedResults("SELECT MAX(" + input + "), SUM(" + input + ") FILTER(WHERE INT_COL >= 9999), "
          + "AVG(" + input + ") FILTER(WHERE INT_COL >= 9999), COUNT(*) FILTER(WHERE INT_COL >= 9999), "
          + "MAX(" + input + ") FILTER(WHERE INT_COL >= 9999), "
          + "DISTINCTCOUNT(" + input + ") FILTER(WHERE INT_COL < 20009), "
          + "MINMAXRANGE(" + input + ") FILTER(WHERE INT_COL < 20009) FROM MyTable WHERE INT_COL NOT IN (1, 25000)");
    }
    for (String input : List.of(STRING_COL_NAME, "substr(STRING_COL, 0, 2)")) {
      assertSharedResults("SELECT MINSTRING(" + input + "), MAXSTRING(" + input + ") FILTER(WHERE INT_COL >= 9999), "
          + "DISTINCTCOUNT(" + input + ") FILTER(WHERE INT_COL IN (1, 10000, 29999)) FROM MyTable");
    }
    assertSharedResults("SELECT DISTINCTCOUNT(BOOLEAN_COL), DISTINCTCOUNT(BOOLEAN_COL) FILTER(WHERE INT_COL < 100), "
        + "DISTINCTCOUNT(toUtf8(STRING_COL)), DISTINCTCOUNTOFFHEAP(toUtf8(STRING_COL)) "
        + "FILTER(WHERE INT_COL BETWEEN 9999 AND 20000) FROM MyTable");
    assertSharedResults("SELECT MAXLONG(RAW_LONG_COL), MINLONG(RAW_LONG_COL) FILTER(WHERE INT_COL = 1), "
        + "SUMLONG(RAW_LONG_COL) FILTER(WHERE INT_COL IN (1, 2, 3)) FROM MyTable");
    assertSharedResults("SELECT SUMINT(NO_INDEX_COL), DISTINCTSUM(NO_INDEX_COL) FILTER(WHERE INT_COL < 10001), "
        + "DISTINCTAVG(NO_INDEX_COL) FILTER(WHERE INT_COL >= 9999) FROM MyTable");
  }

  private void assertSharedResults(String sql) {
    assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator, sql);
    testQuery(sql, "SET enableNullHandling=true; " + sql);
  }

  @Test
  public void testFilteredSumKeepsBatchBoundaries() {
    // The three matches straddle a WHERE block boundary. Splitting after 1e16 would lose the final 1.
    String sql = "SELECT MIN(RAW_DOUBLE_COL), SUM(RAW_DOUBLE_COL) FILTER(WHERE INT_COL BETWEEN 9999 AND 10001), "
        + "AVG(RAW_DOUBLE_COL) FILTER(WHERE INT_COL BETWEEN 9999 AND 10001) FROM MyTable";
    assertSharedResults(sql);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst()[2], 1.0 / 3);
  }

  @Test
  public void testSharedProjectionEmptySubsetAndNestedExpression() {
    String key = "hexDecimalToLong(substr(concat('1', STRING_COL), 0, 1))";
    String sql = "SELECT DISTINCTCOUNT(" + key + ") FILTER(WHERE INT_COL = 0), "
        + "MIN(" + key + "), DISTINCTCOUNT(" + key + ") FILTER(WHERE INT_COL = 2) "
        + "FROM MyTable WHERE INT_COL IN (2, 4, 6)";
    assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst(), new Object[]{0, 1.0, 1});
  }

  @Test
  public void testSkippedArgumentBlocks() {
    // ANY_VALUE stops reading after the first batch. Evaluating the last batch would call factorial(21).
    String value = "factorial(intDiv(INT_COL, 1000))";
    String sql = "SELECT ANY_VALUE(" + value + ", 'LONG'), MAX(" + value + ") FILTER(WHERE INT_COL < 20001), "
        + "SUM(NO_INDEX_COL), MIN(NO_INDEX_COL) FILTER(WHERE INT_COL < 20001) FROM MyTable";
    assertSharedResults(sql);
  }

  @Test
  public void testSkippedIdentifierBlocks() {
    String sql = "SELECT ANY_VALUE(RAW_LONG_COL, 'LONG'), MIN(RAW_LONG_COL) FILTER (WHERE INT_COL = %d) FROM MyTable";
    // ANY_VALUE reads just the first block. A later match needs only its own value on the fallback path.
    for (int docId : List.of(2, 20002)) {
      String query = sql.formatted(docId);
      assertSharedResults(query);
      assertEquals(countProjectedValues("SET enableNullHandling=true; " + query, RAW_LONG_COL), 10001);
      assertEquals(countProjectedValues(query, RAW_LONG_COL), docId == 2 ? 10000 : 10001);
    }
  }

  @Test
  public void testTypedScalarOverloadSkipsSharing() {
    // A plugin can override typed dispatch even if its arity lookup describes an immutable scalar.
    var plugin = new ArgumentCountBasedScalarFunction("factorial", Map.of(1,
        FunctionRegistry.lookupFunctionInfo("factorial", 1))) {
      @Override
      public FunctionInfo getFunctionInfo(ColumnDataType[] types) {
        return FunctionRegistry.lookupFunctionInfo("toepochsecondsmv", 1);
      }
    };
    assertEquals(plugin.getFunctionInfo(1).getMethod().getReturnType(), long.class);
    ColumnDataType[] argumentTypes = {ColumnDataType.INT};
    FunctionInfo typed = plugin.getFunctionInfo(argumentTypes);
    assertEquals(typed.getMethod().getReturnType(), long[].class);
    var functions = new HashMap<>(FunctionRegistry.getFunctions());
    functions.put("factorial", plugin);
    for (String input : List.of("factorial(INT_COL)", "intDiv(factorial(INT_COL), 2)")) {
      String sql = "SELECT MIN(" + input + "), DISTINCTCOUNT(" + input + ") FILTER (WHERE INT_COL = 2) FROM MyTable";
      assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator);
      try (var registry = mockStatic(FunctionRegistry.class, CALLS_REAL_METHODS)) {
        registry.when(FunctionRegistry::getFunctions).thenReturn(functions);
        registry.when(() -> FunctionRegistry.lookupFunctionInfo("factorial", argumentTypes)).thenReturn(typed);
        assertTrue(getOperator(sql) instanceof FilteredAggregationOperator);
        registry.verify(() -> FunctionRegistry.lookupFunctionInfo("factorial", argumentTypes), atLeastOnce());
      }
    }
  }

  @Test
  public void testNoFilterReadPastLastWhereCandidate() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER (WHERE INT_COL != 1) "
        + "FROM MyTable WHERE INT_COL = 0";
    QueryContext context = QueryContextConverterUtils.getQueryContext(sql);
    context.setServerReturnFinalResult(true);
    SegmentContext segment = new SegmentContext(_indexSegment);
    var plan = mock(FilteredAggregationPlan.class, delegatesTo(new FilteredAggregationPlan(segment, context)));
    // The NOT filter accepts doc 0. Seeking another match would consume the entire excluded tail.
    BlockDocIdIterator excluded = mock(BlockDocIdIterator.class);
    doReturn(1, 2, 3, Constants.EOF).when(excluded).next();
    BlockDocIdSet child = mock(BlockDocIdSet.class);
    doReturn(excluded).when(child).iterator();
    BaseFilterOperator filter = mock(BaseFilterOperator.class);
    doReturn(true).when(filter).canProduceBitmaps();
    doReturn(new FilterBlock(new NotDocIdSet(child, 4))).when(filter).nextBlock();
    doReturn(filter).when(plan).getFilter(any());
    var operator = SharedFilteredAggregationOperator.tryCreate(segment, context, plan);
    assertEquals(operator.nextBlock().getRows().getFirst(), new Object[]{(double) (1L << 53), 1});
    verify(excluded).next();
    verify(excluded).close();
  }

  @Test
  public void testInvertedIndexIntersection() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER (WHERE BOOLEAN_COL = false) "
        + "FROM MyTable WHERE BOOLEAN_COL = true";
    // The two bitmaps are disjoint. Intersect them directly instead of seeking once per WHERE candidate.
    assertTrue(getOperator(sql) instanceof FilteredAggregationOperator);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst()[1], 0);
    // A shared transform can still be worth computing only once for overlapping filters.
    assertSharedResults(sql.replace("RAW_LONG_COL", "intDiv(RAW_LONG_COL, 2)").replace("false", "true"));
  }

  @Test
  public void testIndependentProjections() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL = 2) FROM MyTable";
    assertTrue(getOperator("SET enableNullHandling=true; " + sql) instanceof FilteredAggregationOperator);
    assertTrue(getOperator(sql.replace("MIN(RAW_LONG_COL)", "COUNT(*)")) instanceof FilteredAggregationOperator);
    assertTrue(getOperator(sql.replace("INT_COL = 2", "intDiv(NO_INDEX_COL, 2) = 2"))
        instanceof FilteredAggregationOperator);
    assertTrue(getOperator(sql.replace("RAW_LONG_COL", "intDiv(rand(), 2)")) instanceof FilteredAggregationOperator);
    assertTrue(getOperator(sql.replace("MIN(RAW_LONG_COL)", "MIN(INT_COL)")) instanceof FilteredAggregationOperator);
    assertTrue(getOperator(sql.replace("MIN(RAW_LONG_COL)", "MIN(RAW_LONG_COL) FILTER(WHERE INT_COL < 5)"))
        instanceof FilteredAggregationOperator);
  }

  private Operator<?> planWithStringSource(String sql, DataSource stringSource) {
    IndexSegment segment = mock(IndexSegment.class, delegatesTo(_indexSegment));
    doReturn(stringSource).when(segment).getDataSource(eq(STRING_COL_NAME), any());
    QueryContext context = QueryContextConverterUtils.getQueryContext(sql);
    context.setServerReturnFinalResult(true);
    return PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), context).run();
  }

  private Operator<?> planWithTextIndex(String sql, TextIndexReader reader) {
    DataSource source = mock(DataSource.class, delegatesTo(_indexSegment.getDataSource(STRING_COL_NAME)));
    doReturn(reader).when(source).getTextIndex();
    Operator<?> operator = planWithStringSource(sql, source);
    assertTrue(operator instanceof SharedFilteredAggregationOperator);
    return operator;
  }

  @Test
  public void testSharedProjectionHonorsSearchableDocCount() {
    // A refresh after planning makes doc 2 visible to the text reader but not to this query.
    TextIndexReader reader = mock(TextIndexReader.class);
    doReturn(2, 3).when(reader).getSearchableDocCount();
    doAnswer(invocation -> {
      MutableRoaringBitmap hits = MutableRoaringBitmap.bitmapOf(0, 2);
      RoaringBitmapUtils.truncate(hits, invocation.getArgument(3));
      return hits;
    }).when(reader).getDocIds(eq("red"), any(), any(), anyInt());
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'red')) "
        + "FROM MyTable";
    var result = (AggregationResultsBlock) planWithTextIndex(sql, reader).nextBlock();
    assertEquals(result.getRows().getFirst(), new Object[]{(double) (1L << 53), 1});
    verify(reader).getDocIds(eq("red"), any(), any(), eq(2));
  }

  @Test
  public void testFilteredProjectionsShareMainFilterDocCount() {
    // The segment grows after WHERE. A scan filter forces fallback before the text filter is planned.
    for (boolean shared : List.of(true, false)) {
      SegmentMetadata metadata = mock(SegmentMetadata.class);
      doReturn(true).when(metadata).isMutableSegment();
      doReturn(2, 3).when(metadata).getTotalDocs();
      IndexSegment segment = mock(IndexSegment.class, delegatesTo(_indexSegment));
      doReturn(metadata).when(segment).getSegmentMetadata();
      TextIndexReader reader = mock(TextIndexReader.class);
      doReturn(3).when(reader).getSearchableDocCount();
      doReturn(MutableRoaringBitmap.bitmapOf(0)).when(reader).getDocIds(eq("red"), any(), any(), eq(2));
      DataSource source = mock(DataSource.class, delegatesTo(_indexSegment.getDataSource(STRING_COL_NAME)));
      doReturn(reader).when(source).getTextIndex();
      doReturn(source).when(segment).getDataSource(eq(STRING_COL_NAME), any());

      String scan = shared ? "" : "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE intDiv(NO_INDEX_COL, 2) = 1), ";
      String sql = "SELECT DISTINCTCOUNT(RAW_LONG_COL), " + scan
          + "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'red')) FROM MyTable";
      QueryContext context = QueryContextConverterUtils.getQueryContext(sql);
      context.setServerReturnFinalResult(true);
      Operator<?> operator = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), context).run();
      assertEquals(operator instanceof SharedFilteredAggregationOperator, shared);
      var result = (AggregationResultsBlock) operator.nextBlock();
      assertEquals(result.getRows().getFirst(), shared ? new Object[]{2, 1} : new Object[]{2, 0, 1});
      verify(reader).getDocIds(eq("red"), any(), any(), eq(2));
      assertEquals(operator.getExecutionStatistics().getNumTotalDocs(), 2L);
    }
  }

  @Test
  public void testFilteredProjectionsShareSearchableDocCount() {
    // WHERE includes doc 2 via INT_COL. A text index refresh before FILTER must not make doc 2 a text match.
    for (boolean shared : List.of(true, false)) {
      TextIndexReader reader = mock(TextIndexReader.class);
      doReturn(2, 3).when(reader).getSearchableDocCount();
      doReturn(MutableRoaringBitmap.bitmapOf(0)).when(reader).getDocIds(eq("blue"), any(), any(), anyInt());
      doAnswer(invocation -> {
        MutableRoaringBitmap hits = MutableRoaringBitmap.bitmapOf(0, 2);
        RoaringBitmapUtils.truncate(hits, invocation.getArgument(3));
        return hits;
      }).when(reader).getDocIds(eq("red"), any(), any(), anyInt());
      DataSource source = mock(DataSource.class, delegatesTo(_indexSegment.getDataSource(STRING_COL_NAME)));
      doReturn(reader).when(source).getTextIndex();

      String scan = shared ? "" : "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE intDiv(NO_INDEX_COL, 2) = 1), ";
      String sql = "SELECT DISTINCTCOUNT(RAW_LONG_COL), " + scan
          + "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'red')) FROM MyTable "
          + "WHERE TEXT_MATCH(STRING_COL, 'blue') OR INT_COL = 2";
      Operator<?> operator = planWithStringSource(sql, source);
      assertEquals(operator instanceof SharedFilteredAggregationOperator, shared);
      var result = (AggregationResultsBlock) operator.nextBlock();
      assertEquals(result.getRows().getFirst(), shared ? new Object[]{2, 1} : new Object[]{2, 1, 1});
      verify(reader).getSearchableDocCount();
    }
  }

  @Test
  public void testEmptyWhereSkipsAggregateFilter() {
    TextIndexReader reader = mock(TextIndexReader.class);
    doReturn(-1).when(reader).getSearchableDocCount();
    doReturn(new MutableRoaringBitmap()).when(reader).getDocIds(eq("absent"), any(), any(), anyInt());
    doReturn(MutableRoaringBitmap.bitmapOf(1, 3)).when(reader).getDocIds(eq("common"), any(), any(), anyInt());
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'common')) "
        + "FROM MyTable WHERE TEXT_MATCH(STRING_COL, 'absent')";
    var result = (AggregationResultsBlock) planWithTextIndex(sql, reader).nextBlock();
    assertEquals(result.getRows().getFirst()[1], 0);
    verify(reader).getDocIds(eq("absent"), any(), any(), anyInt());
    verify(reader, never()).getDocIds(eq("common"), any(), any(), anyInt());
  }

  @Test
  public void testScanFallbackPlansEachFilterOnce() {
    // No inverted index. The eager REGEXP_LIKE evaluator reads the dictionary while constructing the scan filter.
    for (boolean main : List.of(true, false)) {
      Dictionary dictionary = mock(Dictionary.class);
      doReturn(2).when(dictionary).length();
      doReturn("abc").when(dictionary).getStringValue(0);
      doReturn("xyz").when(dictionary).getStringValue(1);
      DataSource source = mock(DataSource.class, delegatesTo(_indexSegment.getDataSource(STRING_COL_NAME)));
      doReturn(dictionary).when(source).getDictionary();
      String regex = "REGEXP_LIKE(STRING_COL, '^ab')";
      String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE "
          + (main ? "INT_COL = 2" : regex) + ") FROM MyTable" + (main ? " WHERE " + regex : "");
      assertTrue(planWithStringSource(sql, source) instanceof FilteredAggregationOperator);
      verify(dictionary).getStringValue(0);
      verify(dictionary).getStringValue(1);
    }
  }

  @Test
  public void testSharedProjectionCancellation() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'red')), "
        + "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE TEXT_MATCH(STRING_COL, 'blue')) FROM MyTable";
    try (QueryThreadContext thread = QueryThreadContext.openForSseTest()) {
      TextIndexReader reader = mock(TextIndexReader.class);
      doReturn(-1).when(reader).getSearchableDocCount();
      doAnswer(invocation -> {
        thread.getExecutionContext().terminate(QueryErrorCode.QUERY_CANCELLATION, "cancel between filters");
        return MutableRoaringBitmap.bitmapOf(0);
      }).when(reader).getDocIds(eq("red"), any(), any(), anyInt());
      var operator = planWithTextIndex(sql, reader);
      expectThrows(TerminationException.class, operator::nextBlock);
      verify(reader).getDocIds(eq("red"), any(), any(), anyInt());
      verify(reader, never()).getDocIds(eq("blue"), any(), any(), anyInt());
    }
  }

  @Test
  public void testSparseFiltersAcrossBlocks() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL IN (1, 20001, 29999)), "
        + "DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL = 0) FROM MyTable WHERE INT_COL >= 2";
    assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst(),
        new Object[]{(double) ((1L << 53) + 2), 2, 0});
  }

  @Test
  public void testSharedProjectionWithGapsAndEmptyFilters() {
    String sql = "SELECT MIN(RAW_LONG_COL), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL IN (0, 1, 3, 10002, "
        + "20004, 29999)), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL = -1) FROM MyTable "
        + "WHERE INT_COL NOT IN (1, 10002, 20004)";
    assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst(),
        new Object[]{(double) (1L << 53), 3, 0});
    assertEquals(getBrokerResponse(sql.replace("INT_COL = -1", "INT_COL >= 0")).getResultTable().getRows().getFirst(),
        new Object[]{(double) (1L << 53), 3, 29997});
  }

  @Test
  public void testSortedFilterAcrossGappedAndContiguousBlocks() {
    // The middle block is contiguous and can use range offsets. The next block must resume past that slice.
    String sql = "SELECT DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL >= 9990), "
        + "MIN(RAW_LONG_COL) FILTER(WHERE INT_COL >= 9990), DISTINCTCOUNT(RAW_LONG_COL) FILTER(WHERE INT_COL < 20009), "
        + "MIN(RAW_LONG_COL) FROM MyTable WHERE INT_COL NOT IN (1, 9992, 25000)";
    assertTrue(getOperator(sql) instanceof SharedFilteredAggregationOperator);
    assertEquals(getBrokerResponse(sql).getResultTable().getRows().getFirst(),
        new Object[]{20008, (double) ((1L << 53) + 9990), 20007, (double) (1L << 53)});
  }

  @Test
  public void testSimpleQueries() {
    String filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 9999) sum1 FROM MyTable WHERE INT_COL < 1000000";
    String nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE INT_COL > 9999 AND INT_COL < 1000000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL < 3) sum1 FROM MyTable WHERE INT_COL > 1";
    nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE INT_COL > 1 AND INT_COL < 3";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT COUNT(*) FILTER(WHERE INT_COL = 4) count1 FROM MyTable";
    nonFilterQuery = "SELECT COUNT(*) count1 FROM MyTable WHERE INT_COL = 4";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 8000) sum1 FROM MyTable ";
    nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE INT_COL > 8000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE NO_INDEX_COL <= 1) sum1 FROM MyTable WHERE INT_COL > 1";
    nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE NO_INDEX_COL <= 1 AND INT_COL > 1";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT AVG(NO_INDEX_COL) avg1 FROM MyTable WHERE NO_INDEX_COL > -1";
    nonFilterQuery = "SELECT AVG(NO_INDEX_COL) avg1 FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT AVG(INT_COL) FILTER(WHERE NO_INDEX_COL > -1) avg1 FROM MyTable";
    nonFilterQuery = "SELECT AVG(INT_COL) avg1 FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery =
        "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) min1, MAX(INT_COL) FILTER(WHERE INT_COL > 29990) max1"
            + " FROM MyTable";
    nonFilterQuery = "SELECT MIN(INT_COL) min1, MAX(INT_COL) max1 FROM MyTable WHERE INT_COL > 29990";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE BOOLEAN_COL) sum1 FROM MyTable";
    nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE BOOLEAN_COL=true";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE BOOLEAN_COL AND STARTSWITH(STRING_COL, 'abc')) sum1 FROM MyTable";
    nonFilterQuery = "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE BOOLEAN_COL=true AND STARTSWITH(STRING_COL, 'abc')";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE BOOLEAN_COL AND STARTSWITH(REVERSE(STRING_COL), 'abc')) sum1 FROM MyTable";
    nonFilterQuery =
        "SELECT SUM(INT_COL) sum1 FROM MyTable WHERE BOOLEAN_COL=true AND STARTSWITH(REVERSE(STRING_COL), " + "'abc')";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testFilterResultColumnNameGroupBy() {
    String filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 9999) FROM MyTable WHERE INT_COL < 1000000 GROUP BY BOOLEAN_COL";
    String nonFilterQuery =
        "SELECT SUM(INT_COL) \"sum(INT_COL) FILTER(WHERE INT_COL > '9999')\" FROM MyTable WHERE INT_COL > 9999 AND "
            + "INT_COL < 1000000 GROUP BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 9999 AND INT_COL < 1000000) FROM MyTable GROUP BY BOOLEAN_COL";
    nonFilterQuery =
        "SELECT SUM(INT_COL) \"sum(INT_COL) FILTER(WHERE (INT_COL > '9999' AND INT_COL < '1000000'))\" FROM MyTable "
            + "WHERE INT_COL > 9999 AND INT_COL < 1000000 GROUP BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testFilterResultColumnNameNonGroupBy() {
    String filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 9999) FROM MyTable WHERE INT_COL < 1000000";
    String nonFilterQuery =
        "SELECT SUM(INT_COL) \"sum(INT_COL) FILTER(WHERE INT_COL > '9999')\" FROM MyTable WHERE INT_COL > 9999 AND "
            + "INT_COL < 1000000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 9999 AND INT_COL < 1000000) FROM MyTable";
    nonFilterQuery =
        "SELECT SUM(INT_COL) \"sum(INT_COL) FILTER(WHERE (INT_COL > '9999' AND INT_COL < '1000000'))\" FROM MyTable "
            + "WHERE INT_COL > 9999 AND INT_COL < 1000000";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testFilterVsCase() {
    String filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 1234 AND INT_COL < 22000) AS total_sum FROM MyTable";
    String nonFilterQuery =
        "SELECT SUM(CASE WHEN (INT_COL > 1234 AND INT_COL < 22000) THEN INT_COL ELSE 0 END) AS total_sum FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE INT_COL % 10 = 0) AS total_sum, SUM(NO_INDEX_COL), MAX(INT_COL) FROM MyTable";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL % 10 = 0) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(NO_INDEX_COL), MAX(INT_COL) FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL % 10 = 0) AS total_sum, MAX(NO_INDEX_COL) FROM MyTable";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL % 10 = 0) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(NO_INDEX_COL) FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL % 10 = 0) AS total_sum, "
        + "MAX(NO_INDEX_COL) FROM MyTable WHERE NO_INDEX_COL > 5";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL % 10 = 0) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(NO_INDEX_COL) FROM MyTable WHERE NO_INDEX_COL > 5";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT MAX(INT_COL) FILTER(WHERE INT_COL < 100) AS total_max FROM MyTable";
    nonFilterQuery = "SELECT MAX(CASE WHEN (INT_COL < 100) THEN INT_COL ELSE 0 END) AS total_max FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT MIN(NO_INDEX_COL) FILTER(WHERE INT_COL < 100) AS total_min FROM MyTable";
    nonFilterQuery = "SELECT MIN(CASE WHEN (INT_COL < 100) THEN NO_INDEX_COL ELSE 0 END) AS total_min FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 3) AS total_sum, "
        + "SUM(INT_COL) FILTER(WHERE INT_COL < 4) AS total_sum2 FROM MyTable WHERE INT_COL > 2";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL > 3) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN (INT_COL < 4) THEN INT_COL ELSE 0 END) AS total_sum2 FROM MyTable WHERE INT_COL > 2";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 12345) AS total_sum, "
        + "SUM(INT_COL) FILTER(WHERE INT_COL < 59999) AS total_sum2, "
        + "MIN(INT_COL) FILTER(WHERE INT_COL > 5000) AS total_min FROM MyTable WHERE INT_COL > 1000";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL > 12345) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN (INT_COL < 59999) THEN INT_COL ELSE 0 END) AS total_sum2, "
        + "MIN(CASE WHEN (INT_COL > 5000) THEN INT_COL ELSE 9999999 END) AS total_min "
        + "FROM MyTable WHERE INT_COL > 1000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE NO_INDEX_COL > 12345) AS total_sum, "
        + "SUM(INT_COL) FILTER(WHERE NO_INDEX_COL < 59999) AS total_sum2, "
        + "MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 5000) AS total_min FROM MyTable WHERE INT_COL > 1000";
    nonFilterQuery = "SELECT SUM(CASE WHEN (NO_INDEX_COL > 12345) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN (NO_INDEX_COL < 59999) THEN INT_COL ELSE 0 END) AS total_sum2, "
        + "MIN(CASE WHEN (NO_INDEX_COL > 5000) THEN INT_COL ELSE 9999999 END) AS total_min "
        + "FROM MyTable WHERE INT_COL > 1000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 12345) AS total_sum, "
        + "SUM(NO_INDEX_COL) FILTER(WHERE INT_COL < 59999) AS total_sum2, "
        + "MIN(INT_COL) FILTER(WHERE INT_COL > 5000) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL > 12345) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN (INT_COL < 59999) THEN NO_INDEX_COL ELSE 0 END) AS total_sum2, "
        + "MIN(CASE WHEN (INT_COL > 5000) THEN INT_COL ELSE 9999999 END) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE ABS(INT_COL) > 12345) AS total_sum, "
        + "SUM(NO_INDEX_COL) FILTER(WHERE LN(INT_COL) < 59999) AS total_sum2, "
        + "MIN(INT_COL) FILTER(WHERE INT_COL > 5000) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    nonFilterQuery = "SELECT SUM(CASE WHEN (ABS(INT_COL) > 12345) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN (LN(INT_COL) < 59999) THEN NO_INDEX_COL ELSE 0 END) AS total_sum2, "
        + "MIN(CASE WHEN (INT_COL > 5000) THEN INT_COL ELSE 9999999 END) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE MOD(INT_COL, STATIC_INT_COL) = 0) AS total_sum, "
        + "MIN(INT_COL) FILTER(WHERE INT_COL > 5000) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    nonFilterQuery = "SELECT SUM(CASE WHEN (MOD(INT_COL, STATIC_INT_COL) = 0) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MIN(CASE WHEN (INT_COL > 5000) THEN INT_COL ELSE 9999999 END) AS total_min "
        + "FROM MyTable WHERE INT_COL < 28000 AND NO_INDEX_COL > 3000";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 123 AND INT_COL < 25000) AS total_sum, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 123 AND INT_COL < 25000) AS total_max "
        + "FROM MyTable WHERE NO_INDEX_COL > 5 AND NO_INDEX_COL < 29999";
    nonFilterQuery = "SELECT SUM(CASE WHEN (INT_COL > 123 AND INT_COL < 25000) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(CASE WHEN (INT_COL > 123 AND INT_COL < 25000) THEN INT_COL ELSE 0 END) AS total_max "
        + "FROM MyTable WHERE NO_INDEX_COL > 5 AND NO_INDEX_COL < 29999";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testMultipleAggregationsOnSameFilter() {
    String filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) testMin, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) testMax FROM MyTable";
    String nonFilterQuery = "SELECT MIN(INT_COL) testMin, MAX(INT_COL) testMax FROM MyTable WHERE INT_COL > 29990";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) AS total_min, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) AS total_max, "
        + "SUM(INT_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_sum, "
        + "MAX(NO_INDEX_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_max2 FROM MyTable";
    nonFilterQuery = "SELECT MIN(CASE WHEN (NO_INDEX_COL > 29990) THEN INT_COL ELSE 99999 END) AS total_min, "
        + "MAX(CASE WHEN (INT_COL > 29990) THEN INT_COL ELSE 0 END) AS total_max, "
        + "SUM(CASE WHEN (NO_INDEX_COL < 5000) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(CASE WHEN (NO_INDEX_COL < 5000) THEN NO_INDEX_COL ELSE 0 END) AS total_max2 FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testMultipleAggregationsOnSameFilterOrderByFiltered() {
    String filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) testMin, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) testMax FROM MyTable ORDER BY testMax";
    String nonFilterQuery =
        "SELECT MIN(INT_COL) testMin, MAX(INT_COL) testMax FROM MyTable WHERE INT_COL > 29990 ORDER BY testMax";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) AS total_min, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) AS total_max, "
        + "SUM(INT_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_sum, "
        + "MAX(NO_INDEX_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_max2 FROM MyTable ORDER BY total_sum";
    nonFilterQuery = "SELECT MIN(CASE WHEN (NO_INDEX_COL > 29990) THEN INT_COL ELSE 99999 END) AS total_min, "
        + "MAX(CASE WHEN (INT_COL > 29990) THEN INT_COL ELSE 0 END) AS total_max, "
        + "SUM(CASE WHEN (NO_INDEX_COL < 5000) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(CASE WHEN (NO_INDEX_COL < 5000) THEN NO_INDEX_COL ELSE 0 END) AS total_max2 FROM MyTable ORDER BY "
        + "total_sum";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testMixedAggregationsOfSameType() {
    String filterQuery = "SELECT SUM(INT_COL), SUM(INT_COL) FILTER(WHERE INT_COL > 25000) AS total_sum FROM MyTable";
    String nonFilterQuery =
        "SELECT SUM(INT_COL), SUM(CASE WHEN INT_COL > 25000 THEN INT_COL ELSE 0 END) AS total_sum FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT SUM(INT_COL), SUM(INT_COL) FILTER(WHERE INT_COL < 5000) AS total_sum, "
        + "SUM(INT_COL) FILTER(WHERE INT_COL > 12345) AS total_sum2 FROM MyTable";
    nonFilterQuery = "SELECT SUM(INT_COL), SUM(CASE WHEN INT_COL < 5000 THEN INT_COL ELSE 0 END) AS total_sum, "
        + "SUM(CASE WHEN INT_COL > 12345 THEN INT_COL ELSE 0 END) AS total_sum2 FROM MyTable";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testGroupBy() {
    String filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 25000) testSum FROM MyTable GROUP BY BOOLEAN_COL "
        + "ORDER BY BOOLEAN_COL";
    String nonFilterQuery =
        "SELECT SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000 GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testGroupByMultipleColumns() {
    String filterQuery = "SET " + CommonConstants.Broker.Request.QueryOptionKey.FILTERED_AGGREGATIONS_SKIP_EMPTY_GROUPS
        + "=true; SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 25000) testSum FROM MyTable GROUP BY BOOLEAN_COL, "
        + "STRING_COL ORDER BY BOOLEAN_COL, STRING_COL";
    String nonFilterQuery =
        "SELECT SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000 GROUP BY BOOLEAN_COL, STRING_COL "
            + "ORDER BY BOOLEAN_COL, STRING_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testGroupByCaseAlternative() {
    String filterQuery = "SELECT SUM(INT_COL), SUM(INT_COL) FILTER(WHERE INT_COL > 25000) AS total_sum FROM MyTable "
        + "GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    String nonFilterQuery =
        "SELECT SUM(INT_COL), SUM(CASE WHEN INT_COL > 25000 THEN INT_COL ELSE 0 END) AS total_sum FROM MyTable "
            + "GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testGroupBySameFilter() {
    String filterQuery =
        "SELECT AVG(INT_COL) FILTER(WHERE INT_COL > 25000) testAvg, SUM(INT_COL) FILTER(WHERE INT_COL > 25000) testSum "
            + "FROM MyTable GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    String nonFilterQuery = "SELECT AVG(INT_COL) testAvg, SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000 "
        + "GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testMultipleAggregationsOnSameFilterGroupBy() {
    String filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) testMin, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) testMax FROM MyTable GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    String nonFilterQuery =
        "SELECT MIN(INT_COL) testMin, MAX(INT_COL) testMax FROM MyTable WHERE INT_COL > 29990 GROUP BY BOOLEAN_COL "
            + "ORDER BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);

    filterQuery = "SELECT MIN(INT_COL) FILTER(WHERE NO_INDEX_COL > 29990) AS total_min, "
        + "MAX(INT_COL) FILTER(WHERE INT_COL > 29990) AS total_max, "
        + "SUM(INT_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_sum, "
        + "MAX(NO_INDEX_COL) FILTER(WHERE NO_INDEX_COL < 5000) AS total_max2 "
        + "FROM MyTable GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    nonFilterQuery = "SELECT MIN(CASE WHEN (NO_INDEX_COL > 29990) THEN INT_COL ELSE 99999 END) AS total_min, "
        + "MAX(CASE WHEN (INT_COL > 29990) THEN INT_COL ELSE 0 END) AS total_max, "
        + "SUM(CASE WHEN (NO_INDEX_COL < 5000) THEN INT_COL ELSE 0 END) AS total_sum, "
        + "MAX(CASE WHEN (NO_INDEX_COL < 5000) THEN NO_INDEX_COL ELSE 0 END) AS total_max2 "
        + "FROM MyTable GROUP BY BOOLEAN_COL ORDER BY BOOLEAN_COL";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testGroupBySameFilterOrderByFiltered() {
    String filterQuery =
        "SELECT AVG(INT_COL) FILTER(WHERE INT_COL > 25000) testAvg, SUM(INT_COL) FILTER(WHERE INT_COL > 25000) "
            + "testSum FROM MyTable GROUP BY BOOLEAN_COL ORDER BY testAvg";
    String nonFilterQuery =
        "SELECT AVG(INT_COL) testAvg, SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000 GROUP BY BOOLEAN_COL "
            + "ORDER BY testAvg";
    testQuery(filterQuery, nonFilterQuery);
  }

  @Test
  public void testSameNumScannedFilteredAggMatchAll() {
    // For a single filtered aggregation, the same number of docs should be scanned regardless of which portions of
    // the filter are in the filter expression Vs. the main predicate i.e. the applied filters are commutative.
    String filterQuery = "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 25000) testSum FROM MyTable";
    String nonFilterQuery = "SELECT SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000";
    long filterQueryDocsScanned = getBrokerResponse(filterQuery).getNumDocsScanned();
    long nonFilterQueryDocsScanned = getBrokerResponse(nonFilterQuery).getNumDocsScanned();
    assertEquals(filterQueryDocsScanned, nonFilterQueryDocsScanned);
  }

  @Test
  public void testSameNumScannedFilteredAgg() {
    // For a single filtered aggregation, the same number of docs should be scanned regardless of which portions of
    // the filter are in the filter expression Vs. the main predicate i.e. the applied filters are commutative.
    String filterQuery =
        "SELECT SUM(INT_COL) FILTER(WHERE INT_COL > 25000) testSum FROM MyTable WHERE INT_COL < 1000000";
    String nonFilterQuery = "SELECT SUM(INT_COL) testSum FROM MyTable WHERE INT_COL > 25000 AND INT_COL < 1000000";
    long filterQueryDocsScanned = getBrokerResponse(filterQuery).getNumDocsScanned();
    long nonFilterQueryDocsScanned = getBrokerResponse(nonFilterQuery).getNumDocsScanned();
    assertEquals(filterQueryDocsScanned, nonFilterQueryDocsScanned);
  }

  @Test
  public void testFilteredAggregationOnlyInHaving() {
    // An aggregation with a FILTER clause that is referenced only in the HAVING clause (and not in the SELECT list)
    // must still have its filter applied. With the main filter INT_COL < 8, each group holds a single distinct
    // INT_COL value, so groups 0-4 hold only rows matching INT_COL < 5 and groups 5-7 only rows matching
    // INT_COL >= 5. The HAVING clause therefore keeps groups 0-4.
    String havingQuery =
        "SELECT NO_INDEX_COL, COUNT(*) testCount FROM MyTable WHERE INT_COL < 8 GROUP BY NO_INDEX_COL "
            + "HAVING COUNT(*) FILTER(WHERE INT_COL < 5) > 0 AND COUNT(*) FILTER(WHERE INT_COL >= 5) < 1 "
            + "ORDER BY NO_INDEX_COL";
    List<Object[]> rows = getBrokerResponse(havingQuery).getResultTable().getRows();
    assertEquals(rows.size(), 5);
    for (int i = 0; i < 5; i++) {
      assertEquals(rows.get(i)[0], i);
      assertEquals(rows.get(i)[1], 4L);
    }

    // Projecting the same filtered aggregations in the SELECT list must not change the groups that are kept.
    String selectQuery =
        "SELECT NO_INDEX_COL, COUNT(*) testCount, COUNT(*) FILTER(WHERE INT_COL < 5) testLow, "
            + "COUNT(*) FILTER(WHERE INT_COL >= 5) testHigh FROM MyTable WHERE INT_COL < 8 GROUP BY NO_INDEX_COL "
            + "HAVING COUNT(*) FILTER(WHERE INT_COL < 5) > 0 AND COUNT(*) FILTER(WHERE INT_COL >= 5) < 1 "
            + "ORDER BY NO_INDEX_COL";
    List<Object[]> selectRows = getBrokerResponse(selectQuery).getResultTable().getRows();
    assertEquals(selectRows.size(), rows.size());
    for (int i = 0; i < selectRows.size(); i++) {
      assertEquals(selectRows.get(i)[0], rows.get(i)[0]);
      assertEquals(selectRows.get(i)[1], rows.get(i)[1]);
      assertEquals(selectRows.get(i)[2], 4L);
      assertEquals(selectRows.get(i)[3], 0L);
    }
  }

  @Test
  public void testFilteredAggregationOnlyInOrderBy() {
    // Same as above for an aggregation that is referenced only in the ORDER-BY clause. Groups 5-7 hold only rows
    // matching INT_COL >= 5, so they must sort before groups 0-4 on the filtered count.
    String query = "SELECT NO_INDEX_COL FROM MyTable WHERE INT_COL < 8 GROUP BY NO_INDEX_COL "
        + "ORDER BY COUNT(*) FILTER(WHERE INT_COL >= 5) DESC, NO_INDEX_COL ASC";
    List<Object[]> rows = getBrokerResponse(query).getResultTable().getRows();
    assertEquals(rows.size(), 8);
    int[] groups = new int[rows.size()];
    for (int i = 0; i < rows.size(); i++) {
      groups[i] = (int) rows.get(i)[0];
    }
    assertEquals(groups, new int[]{5, 6, 7, 0, 1, 2, 3, 4});
  }

  @Test
  public void testFilteredAggregationOnlyInOrderBySkipEmptyGroups() {
    // The query below has no non-filtered aggregation, so enabling the skip-empty-groups option drops the groups that
    // match no aggregation filter. Groups 0-4 hold no row matching INT_COL >= 5 and are therefore not returned.
    String query = "SET " + CommonConstants.Broker.Request.QueryOptionKey.FILTERED_AGGREGATIONS_SKIP_EMPTY_GROUPS
        + "=true; SELECT NO_INDEX_COL FROM MyTable WHERE INT_COL < 8 GROUP BY NO_INDEX_COL "
        + "ORDER BY COUNT(*) FILTER(WHERE INT_COL >= 5) DESC, NO_INDEX_COL ASC";
    List<Object[]> rows = getBrokerResponse(query).getResultTable().getRows();
    int[] groups = new int[rows.size()];
    for (int i = 0; i < rows.size(); i++) {
      groups[i] = (int) rows.get(i)[0];
    }
    assertEquals(groups, new int[]{5, 6, 7});
  }

  @Test
  public void testFilteredAggregationOnlyInHavingWithoutGroupBy() {
    // Without a GROUP BY the query is planned by AggregationPlanNode, which switches to the filtered operator here
    // too. The main filter matches INT_COL 0-7 across the 4 segments, and the HAVING condition holds either way, so
    // the projected count must stay the same.
    String query = "SELECT COUNT(*) testCount FROM MyTable WHERE INT_COL < 8 "
        + "HAVING COUNT(*) FILTER(WHERE INT_COL < 5) > 0";
    List<Object[]> rows = getBrokerResponse(query).getResultTable().getRows();
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0)[0], 32L);
  }
}
