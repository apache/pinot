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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.LongPredicate;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.core.operator.dociditerators.ScanBasedDocIdIterator;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.BitmapBasedFilterOperator;
import org.apache.pinot.core.operator.filter.EmptyFilterOperator;
import org.apache.pinot.core.operator.filter.ExpressionFilterOperator;
import org.apache.pinot.core.operator.filter.InvertedIndexFilterOperator;
import org.apache.pinot.core.operator.filter.MatchAllFilterOperator;
import org.apache.pinot.core.operator.filter.ScanBasedFilterOperator;
import org.apache.pinot.core.operator.filter.SortedIndexBasedFilterOperator;
import org.apache.pinot.core.operator.filter.predicate.DictIdSetPredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.DictionaryExpressionPredicateEvaluatorFactory;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.plan.FilterPlanNode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.QueryContext.SegmentRowFilter;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Server.ExpressionDictFilterMode;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Checks that a filter predicate on a function of one dictionary-encoded column gives the same result when evaluated
/// once per dictionary value (`expressionDictFilterMode` `auto`, `inverted`, `scan`) as when evaluated once per row
/// (`off`), and that the planner takes the dictionary path only when it is safe.
public class DictionaryExpressionFilterQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "DictionaryExpressionFilterQueriesTest");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final int NUM_ROWS = 24_000;
  private static final int NUM_BITSET_VALUES = 300;
  // Segments queried by getBrokerResponse: 2 instances of the same 2 segments
  private static final int NUM_SEGMENT_COPIES = 4;

  // Same LONG values in each BITSET column, with different indexes and default null values
  private static final String BITSET = "BITSET";
  private static final String BITSET_NO_INDEX = "BITSET_NO_INDEX";
  private static final String BITSET_RANGE = "BITSET_RANGE";
  private static final String BITSET_DEFAULT_ZERO = "BITSET_DEFAULT_ZERO";
  private static final String BITSET_DEFAULT_32 = "BITSET_DEFAULT_32";
  private static final String CODE = "CODE";
  private static final String STR_NUM = "STR_NUM";
  private static final String SORTED_INT = "SORTED_INT";
  private static final String TS = "TS";
  private static final String HIGH_CARD = "HIGH_CARD";
  private static final String OTHER = "OTHER";
  private static final String MV_INT = "MV_INT";
  private static final String MV_ID = "MV_ID";
  private static final String RAW_LONG = "RAW_LONG";
  private static final int HIGH_CARDINALITY = 12_000;
  private static final String[] CODES = {"AB1", "AB1.1", "ab1.9", "CD2", "CD2.2", "EF3", "EF3.x", "GH4", "XY0"};
  private static final long TS_START = 1_577_836_800_000L; // 2020-01-01

  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
      .addSingleValueDimension(BITSET, DataType.LONG)
      .addSingleValueDimension(BITSET_NO_INDEX, DataType.LONG)
      .addSingleValueDimension(BITSET_RANGE, DataType.LONG)
      .addSingleValueDimension(BITSET_DEFAULT_ZERO, DataType.LONG, 0L)
      .addSingleValueDimension(BITSET_DEFAULT_32, DataType.LONG, 32L)
      .addSingleValueDimension(CODE, DataType.STRING)
      .addSingleValueDimension(STR_NUM, DataType.STRING)
      .addSingleValueDimension(SORTED_INT, DataType.INT)
      .addSingleValueDimension(TS, DataType.LONG)
      .addSingleValueDimension(HIGH_CARD, DataType.INT)
      .addSingleValueDimension(OTHER, DataType.INT)
      .addMultiValueDimension(MV_INT, DataType.INT)
      .addMultiValueDimension(MV_ID, DataType.INT)
      .addSingleValueDimension(RAW_LONG, DataType.LONG)
      .build();
  private static final TableConfig TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE)
      .setTableName(RAW_TABLE_NAME)
      .setInvertedIndexColumns(List.of(BITSET, CODE, TS, MV_ID))
      .setRangeIndexColumns(List.of(BITSET_RANGE, RAW_LONG))
      .setSortedColumn(SORTED_INT)
      .setNoDictionaryColumns(List.of(RAW_LONG))
      .build();

  private final List<GenericRow> _rows = new ArrayList<>(NUM_ROWS);
  private ImmutableSegment _segment;
  private List<IndexSegment> _segments;

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _segment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return _segments;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(INDEX_DIR);
    Random random = new Random(42);
    // Bit 0 is never set, bit 5 is set in a fifth of the values: "BITAND(col, 1) = 0" is always true, and
    // "BITAND(col, 33) = 0" fails for some values only
    long[] bitsetValues = new long[NUM_BITSET_VALUES];
    for (int i = 0; i < NUM_BITSET_VALUES; i++) {
      long value = 0;
      int numBits = 1 + random.nextInt(4);
      for (int j = 0; j < numBits; j++) {
        value |= 1L << (1 + random.nextInt(50));
      }
      bitsetValues[i] = i % 5 == 0 ? value | 32 : value & ~32L;
    }
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      boolean isNull = i % 37 == 0;
      Long bitset = isNull ? null : bitsetValues[(int) (Math.abs(random.nextGaussian()) * 60) % NUM_BITSET_VALUES];
      row.putValue(BITSET, bitset);
      row.putValue(BITSET_NO_INDEX, bitset);
      row.putValue(BITSET_RANGE, bitset);
      row.putValue(BITSET_DEFAULT_ZERO, bitset);
      row.putValue(BITSET_DEFAULT_32, bitset);
      boolean isBad = i % 101 == 0 && !isNull;
      row.putValue(CODE, isNull ? null : isBad ? "BAD" : CODES[i % CODES.length]);
      row.putValue(STR_NUM, isBad ? "abc" : Integer.toString(i % 31));
      row.putValue(SORTED_INT, i / 10);
      row.putValue(TS, isNull ? null : TS_START + (i % 800) * 43_200_000L);
      row.putValue(HIGH_CARD, i % HIGH_CARDINALITY);
      row.putValue(OTHER, i % 13);
      row.putValue(MV_INT, new Object[]{i % 5, i % 7});
      row.putValue(MV_ID, new Object[]{i, i + 1});
      row.putValue(RAW_LONG, (long) i);
      _rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    config.setTableName(RAW_TABLE_NAME);
    config.setSegmentName(SEGMENT_NAME);
    config.setDefaultNullHandlingEnabled(true);
    config.setOutDir(INDEX_DIR.getPath());
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(_rows));
    driver.build();
    _segment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.mmap);
    _segments = List.of(_segment, _segment);
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    _segment.destroy();
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  @DataProvider
  public Object[][] predicates() {
    String[] predicates = {
        // Bitwise functions on columns with an inverted index, a range index or none
        "BITAND(BITSET, 33) = 0", "BITAND(BITSET_NO_INDEX, 33) = 0", "BITAND(BITSET_RANGE, 33) = 0",
        "BITAND(BITSET_DEFAULT_ZERO, 33) = 0", "BITAND(BITSET_DEFAULT_32, 33) = 0",
        "BITAND(BITSET, 33) <> 0", "BITAND(BITSET_NO_INDEX, 33) <> 0",
        "BITAND(BITSET, 1) = 0", "BITAND(BITSET, 1) = 1", "BITAND(BITSET_NO_INDEX, 1) = 0",
        "BITAND(BITSET, 96) IN (32, 64)", "BITAND(BITSET, 96) NOT IN (0)",
        "BITAND(BITSET, 1023) BETWEEN 100 AND 500", "BITAND(BITSET_RANGE, 1023) BETWEEN 100 AND 500",
        "BITAND(BITSET_RANGE, 1023) > 600", "BITOR(BITSET, 1) > 1000000", "BITEXTRACT(BITSET, 5) = 1",
        "BITAND(BITSET, 32) = 0 AND BITAND(BITSET, 2) = 2",
        // Arithmetic
        "MOD(BITSET, 64) < 32", "BITSET_NO_INDEX + 1 > 1048577", "MOD(SORTED_INT, 7) = 0",
        "SORTED_INT * 2 + 1 IN (11, 21, 31, 2999)", "SORTED_INT * 3 > 300", "SORTED_INT * 3 <> 300",
        // Strings
        "SUBSTR(CODE, 0, 3) = 'AB1'", "SUBSTR(CODE, 0, 3) <> 'AB1'", "LOWER(CODE) LIKE 'ab%'",
        "REGEXP_LIKE(LOWER(CODE), '^ef')", "UPPER(CODE) IN ('AB1.9', 'EF3')",
        // Casts and dates
        "CAST(STR_NUM AS INT) BETWEEN 0 AND 15 AND CODE <> 'BAD'", "CAST(BITSET AS STRING) LIKE '%2'",
        "CAST(HIGH_CARD AS DOUBLE) > 5000.5", "YEAR(TS) = 2020", "DATETRUNC('MONTH', TS) = 1580515200000",
        // Results of type FLOAT, BIG_DECIMAL and BYTES
        "CAST(BITSET AS FLOAT) > 100.5", "CAST(HIGH_CARD AS BIG_DECIMAL) > 5000.5", "TOUTF8(CODE) = '414231'",
        // Not evaluated over the dictionary: more than one column, multi-value or raw column, null-handling functions
        "BITAND(BITSET, BITSET_NO_INDEX) = 0", "ARRAYLENGTH(MV_INT) = 2", "BITAND(RAW_LONG, 33) = 0",
        "COALESCE(BITSET_NO_INDEX, 0) = 0", "CASE WHEN BITSET_NO_INDEX > 100 THEN 1 ELSE 0 END = 1"
    };
    List<Object[]> parameters = new ArrayList<>();
    for (String predicate : predicates) {
      parameters.add(new Object[]{predicate, true});
      parameters.add(new Object[]{predicate, false});
    }
    return parameters.toArray(new Object[0][]);
  }

  @Test(dataProvider = "predicates")
  public void testSameResultAsPerRowEvaluation(String predicate, boolean nullHandling) {
    List<String> queries = new ArrayList<>();
    queries.add("SELECT COUNT(*), SUM(HIGH_CARD) FROM testTable WHERE " + predicate);
    queries.add("SELECT COUNT(*), SUM(HIGH_CARD) FROM testTable WHERE CODE IN ('AB1', 'CD2', 'EF3') AND " + predicate);
    // A selective sibling keeps the per-row path in auto mode
    queries.add("SELECT COUNT(*), SUM(HIGH_CARD) FROM testTable WHERE SORTED_INT = 5 AND " + predicate);
    // The bad values of STR_NUM make the per-row CAST throw outside the AND with CODE <> 'BAD'
    if (!predicate.contains("STR_NUM")) {
      queries.add("SELECT COUNT(*), SUM(HIGH_CARD) FROM testTable WHERE NOT (" + predicate + ")");
      queries.add("SELECT COUNT(*), SUM(HIGH_CARD) FROM testTable WHERE " + predicate + " OR SORTED_INT < 100");
      queries.add("SELECT OTHER, COUNT(*) FROM testTable WHERE " + predicate + " GROUP BY OTHER ORDER BY OTHER");
    }
    for (String query : queries) {
      List<List<Object>> expected = getRows(query, nullHandling, ExpressionDictFilterMode.OFF, null);
      for (ExpressionDictFilterMode mode : ExpressionDictFilterMode.values()) {
        // 20,000 covers HIGH_CARD, which takes two blocks of dictionary values
        for (Integer threshold : Arrays.asList(null, 20_000)) {
          assertEquals(getRows(query, nullHandling, mode, threshold), expected,
              "Query: " + query + ", nullHandling: " + nullHandling + ", mode: " + mode + ", threshold: "
                  + threshold);
        }
      }
    }
  }

  /// The per-row path is the reference above. This test checks the null semantics against the data, so the two paths
  /// cannot agree on a wrong answer: a null row stores the default null value, which can match the expression, and must
  /// never be in the result under null handling.
  @Test
  public void testNullRows() {
    LongPredicate passes = value -> (value & 33) == 0;
    int numNullRows = 0;
    int numPassingNonNullRows = 0;
    for (GenericRow row : _rows) {
      Long value = (Long) row.getValue(BITSET);
      if (value == null) {
        numNullRows++;
      } else if (passes.test(value)) {
        numPassingNonNullRows++;
      }
    }
    int numNonNullRows = NUM_ROWS - numNullRows;
    assertTrue(numNullRows > 0 && numPassingNonNullRows > 0 && numPassingNonNullRows < numNonNullRows);
    // The default null value matches the predicate for BITSET (Long.MIN_VALUE) and BITSET_DEFAULT_ZERO (0), not for
    // BITSET_DEFAULT_32 (32)
    for (ExpressionDictFilterMode mode : ExpressionDictFilterMode.values()) {
      for (String column : List.of(BITSET, BITSET_NO_INDEX, BITSET_RANGE, BITSET_DEFAULT_ZERO, BITSET_DEFAULT_32)) {
        boolean defaultMatches = !column.equals(BITSET_DEFAULT_32);
        String predicate = "BITAND(" + column + ", 33) = 0";
        assertEquals(getCount(predicate, true, mode), numPassingNonNullRows, column + " " + mode);
        assertEquals(getCount("NOT (" + predicate + ")", true, mode), numNonNullRows - numPassingNonNullRows,
            column + " " + mode);
        assertEquals(getCount(predicate, false, mode), numPassingNonNullRows + (defaultMatches ? numNullRows : 0),
            column + " " + mode);
        assertEquals(getCount("NOT (" + predicate + ")", false, mode),
            numNonNullRows - numPassingNonNullRows + (defaultMatches ? 0 : numNullRows), column + " " + mode);
        // Always true over the dictionary: only the null rows are left out under null handling
        String alwaysTrue = "BITAND(" + column + ", 1) = 0";
        assertEquals(getCount(alwaysTrue, true, mode), numNonNullRows, column + " " + mode);
        assertEquals(getCount("NOT (" + alwaysTrue + ")", true, mode), 0, column + " " + mode);
        assertEquals(getCount(alwaysTrue, false, mode), NUM_ROWS,
            column + " " + mode);
      }
    }
  }

  @Test
  public void testAlwaysTrueSegmentDoesNotScan() {
    BrokerResponseNative response =
        getBrokerResponse("SELECT COUNT(*) FROM testTable WHERE BITAND(BITSET_NO_INDEX, 1) = 0", options(true,
            ExpressionDictFilterMode.AUTO, null));
    assertEquals(response.getNumEntriesScannedInFilter(), 0);
    response = getBrokerResponse("SELECT COUNT(*) FROM testTable WHERE BITAND(BITSET_NO_INDEX, 1) = 0",
        options(true, ExpressionDictFilterMode.OFF, null));
    assertTrue(response.getNumEntriesScannedInFilter() > 0);
  }

  @DataProvider
  public Object[][] operators() {
    ExpressionDictFilterMode auto = ExpressionDictFilterMode.AUTO;
    return new Object[][]{
        // Leaf operator chosen like for a predicate on the column
        {"BITAND(BITSET, 33) = 0", true, auto, null, InvertedIndexFilterOperator.class},
        {"BITAND(BITSET_NO_INDEX, 33) = 0", false, auto, null, ScanBasedFilterOperator.class},
        // A scan on a column with null rows under null handling skips the null rows itself
        {"BITAND(BITSET_NO_INDEX, 33) = 0", true, auto, null, ScanBasedFilterOperator.class},
        {"MOD(BITSET_NO_INDEX, 64) < 32", true, auto, null, ScanBasedFilterOperator.class},
        // A range index on the column must not evaluate a range predicate on the expression
        {"BITAND(BITSET_RANGE, 1023) BETWEEN 100 AND 500", false, auto, null, ScanBasedFilterOperator.class},
        {"MOD(SORTED_INT, 7) = 0", true, auto, null, SortedIndexBasedFilterOperator.class},
        {"SORTED_INT * 3 > 300", true, auto, null, SortedIndexBasedFilterOperator.class},
        {"BITAND(BITSET, 1) = 0", false, auto, null, MatchAllFilterOperator.class},
        {"BITAND(BITSET, 1) = 0", true, auto, null, BitmapBasedFilterOperator.class},
        {"BITAND(BITSET, 1) = 1", false, auto, null, EmptyFilterOperator.class},
        {"BITAND(BITSET, 1) = 1", true, auto, null, BitmapBasedFilterOperator.class},
        // Other function families take the same path
        {"BITEXTRACT(BITSET, 5) = 1", true, auto, null, InvertedIndexFilterOperator.class},
        {"BITOR(BITSET, 1) > 1000000", true, auto, null, InvertedIndexFilterOperator.class},
        {"SUBSTR(CODE, 0, 3) = 'AB1'", true, auto, null, InvertedIndexFilterOperator.class},
        {"LOWER(CODE) LIKE 'ab%'", true, auto, null, InvertedIndexFilterOperator.class},
        {"UPPER(CODE) IN ('AB1.9', 'EF3')", true, auto, null, InvertedIndexFilterOperator.class},
        {"CAST(BITSET AS STRING) LIKE '%2'", true, auto, null, InvertedIndexFilterOperator.class},
        {"YEAR(TS) = 2020", true, auto, null, InvertedIndexFilterOperator.class},
        {"DATETRUNC('MONTH', TS) = 1580515200000", true, auto, null, InvertedIndexFilterOperator.class},
        {"MOD(BITSET_NO_INDEX, 64) < 32", false, auto, null, ScanBasedFilterOperator.class},
        // Forced modes
        {"BITAND(BITSET, 33) = 0", true, ExpressionDictFilterMode.SCAN, null, ScanBasedFilterOperator.class},
        {"BITAND(BITSET, 33) = 0", true, ExpressionDictFilterMode.INVERTED, null, InvertedIndexFilterOperator.class},
        {"BITAND(BITSET_NO_INDEX, 33) = 0", true, ExpressionDictFilterMode.INVERTED, null,
            ScanBasedFilterOperator.class},
        {"MOD(SORTED_INT, 7) = 0", true, ExpressionDictFilterMode.INVERTED, null,
            SortedIndexBasedFilterOperator.class},
        {"MOD(SORTED_INT, 7) = 0", true, ExpressionDictFilterMode.SCAN, null, ScanBasedFilterOperator.class},
        {"BITAND(BITSET, 1) = 0", false, ExpressionDictFilterMode.SCAN, null, MatchAllFilterOperator.class},
        // Kill switch and threshold
        {"BITAND(BITSET, 33) = 0", true, ExpressionDictFilterMode.OFF, null, ExpressionFilterOperator.class},
        {"BITAND(BITSET, 33) = 0", true, auto, 0, ExpressionFilterOperator.class},
        {"BITAND(BITSET, 33) = 0", true, auto, 10, ExpressionFilterOperator.class},
        {"CAST(HIGH_CARD AS DOUBLE) > 5000.5", true, auto, null, ExpressionFilterOperator.class},
        {"CAST(HIGH_CARD AS DOUBLE) > 5000.5", true, auto, HIGH_CARDINALITY, ScanBasedFilterOperator.class},
        {"CAST(HIGH_CARD AS DOUBLE) > 5000.5", true, auto, HIGH_CARDINALITY - 1, ExpressionFilterOperator.class},
        // Conditions that keep the per-row path
        {"BITAND(BITSET, BITSET_NO_INDEX) = 0", true, auto, null, ExpressionFilterOperator.class},
        {"ARRAYLENGTH(MV_INT) = 2", true, auto, null, ExpressionFilterOperator.class},
        {"BITAND(RAW_LONG, 33) = 0", true, auto, null, ExpressionFilterOperator.class},
        {"COALESCE(BITSET_NO_INDEX, 0) = 0", true, auto, null, ExpressionFilterOperator.class},
        {"CASE WHEN BITSET_NO_INDEX > 100 THEN 1 ELSE 0 END = 1", true, auto, null, ExpressionFilterOperator.class},
        {"JSONPATHSTRING(CODE, '$.a', 'x') = 'x'", true, auto, null, ExpressionFilterOperator.class},
        {"BITAND(BITSET, 33) IS NULL", true, auto, null, ExpressionFilterOperator.class},
        // The transform throws on a dictionary value ('abc') that no candidate row holds
        {"CAST(STR_NUM AS INT) BETWEEN 0 AND 15", true, auto, null, ExpressionFilterOperator.class}
    };
  }

  @Test(dataProvider = "operators")
  public void testOperatorChoice(String predicate, boolean nullHandling, ExpressionDictFilterMode mode,
      @Nullable Integer threshold, Class<? extends BaseFilterOperator> expectedOperatorClass) {
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE " + predicate);
    queryContext.setSchema(SCHEMA);
    queryContext.setNullHandlingEnabled(nullHandling);
    queryContext.setExpressionDictFilterMode(mode);
    if (threshold != null) {
      queryContext.setExpressionDictSizeThreshold(threshold);
    }
    FilterPlanNode filterPlanNode = new FilterPlanNode(new SegmentContext(_segment), queryContext);
    BaseFilterOperator filterOperator = filterPlanNode.run();
    assertSame(filterOperator.getClass(), expectedOperatorClass);
    List<Pair<Predicate, PredicateEvaluator>> predicateEvaluators =
        filterPlanNode.getPredicateEvaluators();
    if (expectedOperatorClass == ExpressionFilterOperator.class) {
      assertTrue(predicateEvaluators.isEmpty());
    } else {
      assertEquals(predicateEvaluators.size(), 1);
      assertTrue(predicateEvaluators.get(0).getRight() instanceof DictIdSetPredicateEvaluator);
      // The evaluator keeps the original predicate, so the plan shows the expression
      assertSame(predicateEvaluators.get(0).getLeft(), queryContext.getFilter().getPredicate());
      assertSame(predicateEvaluators.get(0).getRight().getPredicate(), queryContext.getFilter().getPredicate());
    }
  }

  /// The dictionary must have at most one value per `MIN_DOCS_PER_DICT_ID` documents of the segment.
  @Test
  public void testDictionaryAboutAsLargeAsTheSegmentKeepsPerRowPath() {
    QueryContext queryContext = newQueryContext("CAST(HIGH_CARD AS DOUBLE) > 5000.5");
    queryContext.setExpressionDictSizeThreshold(HIGH_CARDINALITY);
    Predicate predicate = queryContext.getFilter().getPredicate();
    int minNumDocs = HIGH_CARDINALITY * 2;
    assertNotNull(DictionaryExpressionPredicateEvaluatorFactory.newPredicateEvaluator(predicate, HIGH_CARD,
        _segment.getDataSource(HIGH_CARD, SCHEMA), minNumDocs, queryContext));
    assertNull(DictionaryExpressionPredicateEvaluatorFactory.newPredicateEvaluator(predicate, HIGH_CARD,
        _segment.getDataSource(HIGH_CARD, SCHEMA), minNumDocs - 1, queryContext));
  }

  /// An index-based sibling in the AND that matches fewer documents than the dictionary has values keeps the per-row
  /// path in auto mode. The forced modes ignore it.
  @Test(dataProvider = "siblings")
  public void testSelectiveSiblingKeepsPerRowPath(String sibling, ExpressionDictFilterMode mode,
      boolean expectDictionaryPath) {
    int numBitsetValues = _segment.getDataSource(BITSET, SCHEMA).getDictionary().length();
    QueryContext queryContext = newQueryContext(sibling + " AND BITAND(BITSET, 33) = 0");
    queryContext.setExpressionDictFilterMode(mode);
    FilterPlanNode filterPlanNode = new FilterPlanNode(new SegmentContext(_segment), queryContext);
    filterPlanNode.run();
    boolean dictionaryPath = false;
    for (Pair<Predicate, PredicateEvaluator> pair : filterPlanNode.getPredicateEvaluators()) {
      dictionaryPath |= pair.getRight() instanceof DictIdSetPredicateEvaluator;
    }
    assertEquals(dictionaryPath, expectDictionaryPath,
        "Sibling: " + sibling + ", mode: " + mode + ", dictionary length: " + numBitsetValues);
  }

  @DataProvider
  public Object[][] siblings() {
    return new Object[][]{
        // 10 rows on the sorted index, fewer than 4 per value of BITSET
        {"SORTED_INT = 5", ExpressionDictFilterMode.AUTO, false},
        {"SORTED_INT = 5", ExpressionDictFilterMode.INVERTED, true},
        {"SORTED_INT = 5", ExpressionDictFilterMode.SCAN, true},
        // 10,000 rows on the sorted index
        {"SORTED_INT BETWEEN 0 AND 999", ExpressionDictFilterMode.AUTO, true},
        // About 2,600 rows on the inverted index
        {"CODE = 'AB1'", ExpressionDictFilterMode.AUTO, true},
        // A scan gives no cheap count, so it does not bound the candidates
        {"OTHER = 3", ExpressionDictFilterMode.AUTO, true},
        // 4 rows on the inverted index of a multi-value column: the count needs the union, so it does not bound
        {"MV_ID IN (5, 6, 7)", ExpressionDictFilterMode.AUTO, true},
        // 10 and 10,000 rows on the exact range index of a raw column
        {"RAW_LONG BETWEEN 100 AND 109", ExpressionDictFilterMode.AUTO, false},
        {"RAW_LONG BETWEEN 100 AND 109", ExpressionDictFilterMode.INVERTED, true},
        {"RAW_LONG BETWEEN 0 AND 9999", ExpressionDictFilterMode.AUTO, true}
    };
  }

  /// The dictionary of a consuming segment grows while the query runs, so it keeps the per-row path.
  @Test
  public void testMutableSegmentKeepsPerRowPath() {
    IndexSegment mutableSegment = spy(_segment);
    SegmentMetadata mutableSegmentMetadata = spy(_segment.getSegmentMetadata());
    when(mutableSegmentMetadata.isMutableSegment()).thenReturn(true);
    when(mutableSegment.getSegmentMetadata()).thenReturn(mutableSegmentMetadata);
    QueryContext queryContext = newQueryContext("BITAND(BITSET, 33) = 0");
    FilterPlanNode filterPlanNode = new FilterPlanNode(new SegmentContext(mutableSegment), queryContext);
    assertSame(filterPlanNode.run().getClass(), ExpressionFilterOperator.class);
    assertTrue(filterPlanNode.getPredicateEvaluators().isEmpty());
  }

  /// With row-level security, no user expression runs on the values of hidden rows, so the per-row path stays.
  @Test
  public void testRowLevelSecurityKeepsPerRowPath() {
    QueryContext queryContext = newQueryContext("BITAND(BITSET, 33) = 0");
    queryContext.setRowFilter(
        QueryContextConverterUtils.getQueryContext("SELECT * FROM testTable WHERE SORTED_INT >= 100").getFilter());
    FilterPlanNode filterPlanNode = new FilterPlanNode(new SegmentContext(_segment), queryContext);
    filterPlanNode.run();
    for (Pair<Predicate, PredicateEvaluator> pair : filterPlanNode.getPredicateEvaluators()) {
      assertFalse(pair.getRight() instanceof DictIdSetPredicateEvaluator, "Predicate: " + pair.getLeft());
    }
  }

  /// The per-segment policy of a logical table also keeps the per-row path, although the query has no shared policy.
  @Test
  public void testLogicalTableRowLevelSecurityKeepsPerRowPath() {
    QueryContext queryContext = newQueryContext("BITAND(BITSET, 33) = 0");
    FilterContext rowFilter =
        QueryContextConverterUtils.getQueryContext("SELECT * FROM testTable WHERE SORTED_INT >= 100").getFilter();
    queryContext.setSegmentRowFilters(Map.of(_segment, new SegmentRowFilter(rowFilter, SCHEMA)));
    assertNull(queryContext.getRowFilter());
    FilterPlanNode filterPlanNode = new FilterPlanNode(new SegmentContext(_segment), queryContext);
    filterPlanNode.run();
    for (Pair<Predicate, PredicateEvaluator> pair : filterPlanNode.getPredicateEvaluators()) {
      assertFalse(pair.getRight() instanceof DictIdSetPredicateEvaluator, "Predicate: " + pair.getLeft());
    }
  }

  private static QueryContext newQueryContext(String predicate) {
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE " + predicate);
    queryContext.setSchema(SCHEMA);
    queryContext.setNullHandlingEnabled(true);
    queryContext.setExpressionDictFilterMode(ExpressionDictFilterMode.AUTO);
    return queryContext;
  }

  /// The scan of a nullable column skips the null rows itself, so a parent AND restricts it to its candidates without
  /// the AND restriction push-down: the scan reads the 10,000 rows of the sorted range, not the whole segment.
  @Test
  public void testParentAndRestrictsNullSkippingScan() {
    String query =
        "SELECT COUNT(*) FROM testTable WHERE SORTED_INT BETWEEN 0 AND 999 AND BITAND(BITSET_NO_INDEX, 33) = 0";
    Map<String, String> options = options(true, ExpressionDictFilterMode.AUTO, null);
    options.put(QueryOptionKey.AND_RESTRICTION_PUSHDOWN_MODE, "NEVER");
    BrokerResponseNative response = getBrokerResponse(query, options);
    assertEquals(response.getNumEntriesScannedInFilter(), 10_000L * NUM_SEGMENT_COPIES);
    assertEquals(getRows(query, options), getRows(query, true, ExpressionDictFilterMode.OFF, null));
  }

  /// Every entry point of the scan iterator leaves out the null rows, whose stored default value matches the
  /// expression, and returns the non-null rows that match.
  @Test
  public void testNullSkippingScanIterator() {
    List<Integer> expected = new ArrayList<>();
    int numNullRows = 0;
    for (int docId = 0; docId < NUM_ROWS; docId++) {
      Long value = (Long) _rows.get(docId).getValue(BITSET_NO_INDEX);
      if (value == null) {
        numNullRows++;
      } else if ((value & 33) == 0) {
        expected.add(docId);
      }
    }
    assertTrue(numNullRows > 0);
    // The default null value of a LONG column, Long.MIN_VALUE, matches the expression
    assertEquals(Long.MIN_VALUE & 33, 0);

    // next()
    ScanBasedDocIdIterator iterator = newNullSkippingScanIterator();
    List<Integer> actual = new ArrayList<>();
    for (int docId = iterator.next(); docId != Constants.EOF; docId = iterator.next()) {
      actual.add(docId);
    }
    assertEquals(actual, expected);

    // advance() then next()
    iterator = newNullSkippingScanIterator();
    actual.clear();
    for (int docId = iterator.advance(NUM_ROWS / 2); docId != Constants.EOF; docId = iterator.next()) {
      actual.add(docId);
    }
    assertEquals(actual, expected.subList(firstIndexAtLeast(expected, NUM_ROWS / 2), expected.size()));

    // applyAnd() on the even rows
    MutableRoaringBitmap evenDocIds = new MutableRoaringBitmap();
    List<Integer> expectedEven = new ArrayList<>();
    for (int docId = 0; docId < NUM_ROWS; docId += 2) {
      evenDocIds.add(docId);
    }
    for (int docId : expected) {
      if (docId % 2 == 0) {
        expectedEven.add(docId);
      }
    }
    actual.clear();
    newNullSkippingScanIterator().applyAnd(evenDocIds).forEach((int docId) -> actual.add(docId));
    assertEquals(actual, expectedEven);

    // matchDocIds() on every row, more than one batch
    int[] docIds = new int[NUM_ROWS];
    for (int docId = 0; docId < NUM_ROWS; docId++) {
      docIds[docId] = docId;
    }
    int numMatchingDocIds = newNullSkippingScanIterator().matchDocIds(docIds, NUM_ROWS);
    actual.clear();
    for (int i = 0; i < numMatchingDocIds; i++) {
      actual.add(docIds[i]);
    }
    assertEquals(actual, expected);
  }

  private ScanBasedDocIdIterator newNullSkippingScanIterator() {
    FilterPlanNode filterPlanNode =
        new FilterPlanNode(new SegmentContext(_segment), newQueryContext("BITAND(BITSET_NO_INDEX, 33) = 0"));
    BaseFilterOperator filterOperator = filterPlanNode.run();
    assertSame(filterOperator.getClass(), ScanBasedFilterOperator.class);
    return (ScanBasedDocIdIterator) filterOperator.nextBlock().getBlockDocIdSet().iterator();
  }

  private static int firstIndexAtLeast(List<Integer> sortedValues, int value) {
    int index = 0;
    while (index < sortedValues.size() && sortedValues.get(index) < value) {
      index++;
    }
    return index;
  }

  /// An AND of an indexed predicate and a scan on a nullable column, with the AND restriction push-down on and off,
  /// gives the same rows as the per-row path.
  @Test
  public void testSameResultWithAndRestrictionPushdown() {
    String query = "SELECT BITSET_NO_INDEX, COUNT(*) FROM testTable WHERE BITAND(BITSET, 1) = 0 AND "
        + "BITAND(BITSET_NO_INDEX, 33) = 0 GROUP BY BITSET_NO_INDEX ORDER BY BITSET_NO_INDEX LIMIT 1000";
    for (boolean nullHandling : new boolean[]{false, true}) {
      List<List<Object>> expected = getRows(query, options(nullHandling, ExpressionDictFilterMode.OFF, null));
      for (String pushdownMode : List.of("NEVER", "ALWAYS")) {
        for (ExpressionDictFilterMode mode : ExpressionDictFilterMode.values()) {
          Map<String, String> options = options(nullHandling, mode, null);
          options.put(QueryOptionKey.AND_RESTRICTION_PUSHDOWN_MODE, pushdownMode);
          assertEquals(getRows(query, options), expected,
              "nullHandling: " + nullHandling + ", mode: " + mode + ", push-down: " + pushdownMode);
        }
      }
    }
  }

  private Map<String, String> options(boolean nullHandling, ExpressionDictFilterMode mode,
      @Nullable Integer threshold) {
    Map<String, String> options = new HashMap<>();
    options.put("enableNullHandling", Boolean.toString(nullHandling));
    options.put(QueryOptionKey.EXPRESSION_DICT_FILTER_MODE, mode.name().toLowerCase());
    if (threshold != null) {
      options.put(QueryOptionKey.EXPRESSION_DICT_SIZE_THRESHOLD, threshold.toString());
    }
    return options;
  }

  private List<List<Object>> getRows(String query, boolean nullHandling, ExpressionDictFilterMode mode,
      @Nullable Integer threshold) {
    return getRows(query, options(nullHandling, mode, threshold));
  }

  private List<List<Object>> getRows(String query, Map<String, String> options) {
    BrokerResponseNative response = getBrokerResponse(query, options);
    assertTrue(response.getExceptions().isEmpty(), "Query: " + query + ", exceptions: " + response.getExceptions());
    List<List<Object>> rows = new ArrayList<>();
    for (Object[] row : response.getResultTable().getRows()) {
      rows.add(Arrays.asList(row));
    }
    return rows;
  }

  /// Returns the number of matching rows in one segment.
  private long getCount(String predicate, boolean nullHandling, ExpressionDictFilterMode mode) {
    long count = (long) getRows("SELECT COUNT(*) FROM testTable WHERE " + predicate, nullHandling, mode, null)
        .get(0).get(0);
    assertEquals(count % NUM_SEGMENT_COPIES, 0);
    return count / NUM_SEGMENT_COPIES;
  }
}
