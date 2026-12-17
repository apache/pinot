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
package org.apache.pinot.core.query.pruner;

import com.google.common.base.Charsets;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.predicate.EqPredicate;
import org.apache.pinot.core.query.prefetch.DefaultFetchPlanner;
import org.apache.pinot.core.query.prefetch.FetchPlanner;
import org.apache.pinot.core.query.prefetch.FetchPlannerRegistry;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.readers.bloom.GuavaBloomFilterReaderUtils;
import org.apache.pinot.segment.local.segment.index.readers.bloom.OnHeapGuavaBloomFilterReader;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.FetchContext;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.BloomFilterReader;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.config.table.BloomFilterConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryCancelledException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.query.RemoteAccessStats;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class BloomFilterSegmentPrunerTest {
  private static final BloomFilterSegmentPruner PRUNER = new BloomFilterSegmentPruner();
  private static final String UUID_COLUMN = "uuidColumn";
  private static final String UUID_0 = "550e8400-e29b-41d4-a716-446655440000";
  private static final String ABSENT_UUID = "550e8400-e29b-41d4-a716-446655440001";
  private static final String UUID_2 = "550e8400-e29b-41d4-a716-446655440002";
  private static final String UUID_3 = "550e8400-e29b-41d4-a716-446655440003";

  @BeforeClass
  public void setUp() {
    Map<String, Object> properties = new HashMap<>();
    // override default value
    properties.put(ColumnValueSegmentPruner.IN_PREDICATE_THRESHOLD, 5);
    PinotConfiguration configuration = new PinotConfiguration(properties);
    PRUNER.init(configuration);
  }

  @Test
  public void testBloomFilterPruning()
      throws IOException {
    IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0"});

    // all out the bloom filter
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (0.0)"));
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 0.0"));
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 6.0"));
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (6.0)"));
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 0.0 OR column = 6.0"));

    // all in the bloom filter
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 5.0"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (5.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 5.0 OR column = 7.0"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (5.0, 7.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 5.0 AND column = 7.0"));

    // some in the bloom filter with IN/OR
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (0.0, 3.0, 4.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 1.0"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (1.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 21.0"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (21.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column IN (21.0, 30.0)"));
    assertFalse(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 21.0 OR column = 30.0"));
    // 30 out the bloom filter with AND
    assertTrue(runPruner(indexSegment, "SELECT COUNT(*) FROM testTable WHERE column = 21.0 AND column = 30.0"));
  }

  @Test(dataProvider = "uuidBloomFilterCreationModes")
  public void testUuidBloomFilterPruningEndToEnd(boolean noDictionary, boolean multiValue, boolean createOnLoad)
      throws Exception {
    File indexDir = Files.createTempDirectory("uuidBloomFilterSegment").toFile();
    ImmutableSegment segment = null;
    try {
      TableConfig tableConfig = createTableConfig(noDictionary, !createOnLoad);
      Schema schema = createSchema(multiValue);

      List<GenericRow> rows = new ArrayList<>();
      rows.add(row(UUID_0, multiValue));
      rows.add(row(UUID_2, multiValue));

      String segmentName = (noDictionary ? "raw" : "dictionary") + (multiValue ? "Mv" : "Sv") + "UuidSegment";
      SegmentGeneratorConfig generatorConfig = new SegmentGeneratorConfig(tableConfig, schema);
      generatorConfig.setSegmentName(segmentName);
      generatorConfig.setOutDir(indexDir.getAbsolutePath());
      SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
      driver.init(generatorConfig, new GenericRowRecordReader(rows));
      driver.build();

      File segmentDir = new File(indexDir, segmentName);
      if (createOnLoad) {
        segment = ImmutableSegmentLoader.load(segmentDir,
            new IndexLoadingConfig(createTableConfig(noDictionary, true), schema));
      } else {
        segment = ImmutableSegmentLoader.load(segmentDir, ReadMode.mmap);
      }
      assertEquals(segment.getSegmentMetadata().getColumnMetadataFor(UUID_COLUMN).hasDictionary(), !noDictionary);
      assertEquals(segment.getSegmentMetadata().getColumnMetadataFor(UUID_COLUMN).isSingleValue(), !multiValue);
      assertEquals(segment.getDataSource(UUID_COLUMN).getDataSourceMetadata().getDataType(), DataType.UUID);
      assertNotNull(segment.getDataSource(UUID_COLUMN).getBloomFilter());

      assertFalse(runPruner(segment,
          "SELECT COUNT(*) FROM testTable WHERE uuidColumn = '" + UUID_0 + "'"));
      assertFalse(runPruner(segment,
          "SELECT COUNT(*) FROM testTable WHERE uuidColumn = '550E8400-E29B-41D4-A716-446655440000'"));
      assertFalse(runPruner(segment,
          "SELECT COUNT(*) FROM testTable WHERE uuidColumn = '550e8400e29b41d4a716446655440000'"));
      if (multiValue) {
        assertFalse(runPruner(segment,
            "SELECT COUNT(*) FROM testTable WHERE uuidColumn = '" + UUID_3 + "'"));
      }
      assertFalse(runPruner(segment,
          "SELECT COUNT(*) FROM testTable WHERE uuidColumn IN ('" + ABSENT_UUID + "', '" + UUID_2 + "')"));
      assertTrue(runPruner(segment,
          "SELECT COUNT(*) FROM testTable WHERE uuidColumn = '" + ABSENT_UUID + "'"));
    } finally {
      if (segment != null) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(indexDir);
    }
  }

  /// A bloom filter must never prune a segment that holds the queried value, whatever literal form the query uses to
  /// spell it (for example {@code 1} for a stored {@code 1.0}).
  @Test(dataProvider = "literalFormModes")
  public void testBloomFilterKeepsSegmentForEquivalentLiterals(boolean noDictionary, boolean createOnLoad)
      throws Exception {
    File indexDir = Files.createTempDirectory("literalFormsBloomSegment").toFile();
    ImmutableSegment segment = null;
    try {
      segment = buildLiteralFormsSegment(indexDir, noDictionary, createOnLoad, false);
      String[] predicates = {
          "floatCol = 1", "floatCol = 1.0", "floatCol = '1'", "floatCol = 100", "floatCol = 1e2",
          "doubleCol = 1", "doubleCol = 1.0", "doubleCol = '1'", "doubleCol = 100", "doubleCol = 1e2",
          "decimalCol = 1.5", "decimalCol = 1.50", "decimalCol = 1.500", "decimalCol = '1.5'",
          "decimalCol = 100", "decimalCol = 100.0", "decimalCol = 1e2",
          "timestampCol = 1700000000000", "timestampCol = '1700000000000'",
          "timestampCol = '" + new Timestamp(1700000000000L) + "'",
          "boolCol = true", "boolCol = 'true'", "boolCol = 1", "boolCol = '1'", "boolCol = false", "boolCol = 0"
      };
      assertNotPruned(segment, predicates);

      // The filter holds the toString() form of the ingested value on every build path, which is what servers
      // without the normalized lookup hash for the literals 1.5 and 1e2
      BloomFilterReader decimalBloomFilter = segment.getDataSource("decimalCol").getBloomFilter();
      assertTrue(mightContain(decimalBloomFilter, new BigDecimal("1.5").toString()));
      assertTrue(mightContain(decimalBloomFilter, new BigDecimal("1e2").toString()));
    } finally {
      if (segment != null) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(indexDir);
    }
  }

  /// A column that allows trailing zeros keeps e.g. {@code 1.50} in the bloom filter, which a query spelling the value
  /// the same way as a string literal must still match. An unquoted {@code 1.50} is parsed as {@code 1.5} before it
  /// reaches the pruner, and cannot match an unnormalized filter.
  @Test(dataProvider = "literalFormModes")
  public void testBloomFilterKeepsSegmentForTrailingZerosLiteral(boolean noDictionary, boolean createOnLoad)
      throws Exception {
    File indexDir = Files.createTempDirectory("trailingZerosBloomSegment").toFile();
    ImmutableSegment segment = null;
    try {
      segment = buildLiteralFormsSegment(indexDir, noDictionary, createOnLoad, true);
      assertNotPruned(segment, "decimalCol = '1.50'", "decimalCol = 100", "decimalCol = '100'");
      if (createOnLoad) {
        // The filter built on load also holds the stripped form of each value, so another scale of the same number
        // matches as well. A filter built at ingestion with allowTrailingZeros has only the stored form.
        assertNotPruned(segment, "decimalCol = 1.5", "decimalCol = '1.5'", "decimalCol = 1.500", "decimalCol = 100.0",
            "decimalCol = '100.0'", "decimalCol = 1e2", "decimalCol = '1E+2'");
      }
    } finally {
      if (segment != null) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(indexDir);
    }
  }

  /// A raw multi-value BIG_DECIMAL column gets its bloom filter on load too, with every element and both scales of it.
  @Test
  public void testBloomFilterOnLoadForRawMultiValueBigDecimal()
      throws Exception {
    File indexDir = Files.createTempDirectory("multiValueDecimalBloomSegment").toFile();
    ImmutableSegment segment = null;
    try {
      Schema schema = new Schema.SchemaBuilder().addMultiValueDimension("decimalMvCol", DataType.BIG_DECIMAL).build();
      schema.getFieldSpecFor("decimalMvCol").setAllowTrailingZeros(true);
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
          .setNoDictionaryColumns(List.of("decimalMvCol")).build();
      TableConfig bloomTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
          .setNoDictionaryColumns(List.of("decimalMvCol")).build();
      bloomTableConfig.getIndexingConfig()
          .setBloomFilterConfigs(Map.of("decimalMvCol", new BloomFilterConfig(1e-9, 0, false)));

      GenericRow row = new GenericRow();
      row.putValue("decimalMvCol", new Object[]{new BigDecimal("100"), new BigDecimal("1.50")});
      GenericRow row2 = new GenericRow();
      row2.putValue("decimalMvCol", new Object[]{new BigDecimal("2")});
      SegmentGeneratorConfig generatorConfig = new SegmentGeneratorConfig(tableConfig, schema);
      generatorConfig.setSegmentName("multiValueDecimalSegment");
      generatorConfig.setOutDir(indexDir.getAbsolutePath());
      SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
      driver.init(generatorConfig, new GenericRowRecordReader(List.of(row, row2)));
      driver.build();
      segment = ImmutableSegmentLoader.load(new File(indexDir, "multiValueDecimalSegment"),
          new IndexLoadingConfig(bloomTableConfig, schema));

      DataSource dataSource = segment.getDataSource("decimalMvCol");
      assertNull(dataSource.getDictionary(), "the column stays raw");
      assertNotNull(dataSource.getBloomFilter());
      // The second element of the first row, in each of its spellings, and the first element
      assertNotPruned(segment, "decimalMvCol = '1.50'", "decimalMvCol = 1.5", "decimalMvCol = 100",
          "decimalMvCol = 100.0", "decimalMvCol = 2");
      assertTrue(runPruner(segment, "SELECT COUNT(*) FROM testTable WHERE decimalMvCol = 7"));
    } finally {
      if (segment != null) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(indexDir);
    }
  }

  @Test
  public void testBigDecimalBloomFilterMatchesIngestedScientificForm() {
    BloomFilterReader bloomFilter = bloomFilterContaining("1E-7");
    ValueBasedSegmentPruner.ValueCache valueCache = new ValueBasedSegmentPruner.ValueCache();
    EqPredicate predicate = new EqPredicate(ExpressionContext.forIdentifier("decimalCol"), "0.0000001");

    assertTrue(valueCache.get(predicate, DataType.BIG_DECIMAL).mightBeContained(bloomFilter));
  }

  /// Stripping the trailing zeros of this value overflows the scale, so only the original form is checked instead of
  /// failing the query.
  @Test
  public void testBigDecimalBloomFilterFallsBackWhenNormalizationOverflows() {
    String value = "100e2147483647";
    BloomFilterReader bloomFilter = bloomFilterContaining(new BigDecimal(value).toString());
    ValueBasedSegmentPruner.ValueCache valueCache = new ValueBasedSegmentPruner.ValueCache();
    EqPredicate predicate = new EqPredicate(ExpressionContext.forIdentifier("decimalCol"), value);

    assertTrue(valueCache.get(predicate, DataType.BIG_DECIMAL).mightBeContained(bloomFilter));
  }

  private ImmutableSegment buildLiteralFormsSegment(File indexDir, boolean noDictionary, boolean createOnLoad,
      boolean allowTrailingZeros)
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("floatCol", DataType.FLOAT)
        .addSingleValueDimension("doubleCol", DataType.DOUBLE)
        .addSingleValueDimension("decimalCol", DataType.BIG_DECIMAL)
        .addSingleValueDimension("timestampCol", DataType.TIMESTAMP)
        .addSingleValueDimension("boolCol", DataType.BOOLEAN).build();
    schema.getFieldSpecFor("decimalCol").setAllowTrailingZeros(allowTrailingZeros);
    List<String> columns = List.of("floatCol", "doubleCol", "decimalCol", "timestampCol", "boolCol");
    Map<String, BloomFilterConfig> bloomConfigs = new HashMap<>();
    for (String column : columns) {
      bloomConfigs.put(column, new BloomFilterConfig(1e-9, 0, false));
    }
    TableConfig tableConfig = literalFormsTableConfig(noDictionary, columns);
    TableConfig bloomTableConfig = literalFormsTableConfig(noDictionary, columns);
    if (createOnLoad) {
      bloomTableConfig.getIndexingConfig().setBloomFilterConfigs(bloomConfigs);
    } else {
      tableConfig.getIndexingConfig().setBloomFilterConfigs(bloomConfigs);
    }

    GenericRow row = new GenericRow();
    row.putValue("floatCol", 1.0f);
    row.putValue("doubleCol", 1.0d);
    row.putValue("decimalCol", new BigDecimal("1.50"));
    row.putValue("timestampCol", 1700000000000L);
    row.putValue("boolCol", true);
    GenericRow row2 = new GenericRow();
    row2.putValue("floatCol", 100.0f);
    row2.putValue("doubleCol", 100.0d);
    row2.putValue("decimalCol", new BigDecimal("100"));
    row2.putValue("timestampCol", 1700000001000L);
    row2.putValue("boolCol", false);

    SegmentGeneratorConfig generatorConfig = new SegmentGeneratorConfig(tableConfig, schema);
    generatorConfig.setSegmentName("literalFormsSegment");
    generatorConfig.setOutDir(indexDir.getAbsolutePath());
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(generatorConfig, new GenericRowRecordReader(List.of(row, row2)));
    driver.build();
    File segmentDir = new File(indexDir, "literalFormsSegment");
    ImmutableSegment segment =
        createOnLoad ? ImmutableSegmentLoader.load(segmentDir, new IndexLoadingConfig(bloomTableConfig, schema))
            : ImmutableSegmentLoader.load(segmentDir, ReadMode.mmap);
    for (String column : columns) {
      DataSource dataSource = segment.getDataSource(column);
      assertEquals(dataSource.getDictionary() == null, noDictionary, column);
      assertNotNull(dataSource.getBloomFilter(), column);
    }
    return segment;
  }

  private static TableConfig literalFormsTableConfig(boolean noDictionary, List<String> columns) {
    TableConfigBuilder builder = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable");
    if (noDictionary) {
      builder.setNoDictionaryColumns(columns);
    }
    return builder.build();
  }

  private void assertNotPruned(IndexSegment segment, String... predicates) {
    List<String> wronglyPruned = new ArrayList<>();
    for (String predicate : predicates) {
      if (runPruner(segment, "SELECT COUNT(*) FROM testTable WHERE " + predicate)) {
        wronglyPruned.add(predicate);
      }
    }
    assertTrue(wronglyPruned.isEmpty(), "wrongly pruned: " + wronglyPruned);
  }

  private static boolean mightContain(BloomFilterReader bloomFilter, String value) {
    GuavaBloomFilterReaderUtils.Hash128AsLongs hash = GuavaBloomFilterReaderUtils.hashAsLongs(value);
    return bloomFilter.mightContain(hash.getHash1(), hash.getHash2());
  }

  private static BloomFilterReader bloomFilterContaining(String value) {
    BloomFilterReader bloomFilter = mock(BloomFilterReader.class);
    GuavaBloomFilterReaderUtils.Hash128AsLongs hash = GuavaBloomFilterReaderUtils.hashAsLongs(value);
    when(bloomFilter.mightContain(hash.getHash1(), hash.getHash2())).thenReturn(true);
    return bloomFilter;
  }

  @DataProvider(name = "literalFormModes")
  public Object[][] literalFormModes() {
    return new Object[][]{{false, false}, {true, false}, {false, true}, {true, true}};
  }

  @DataProvider(name = "uuidBloomFilterCreationModes")
  public Object[][] uuidBloomFilterCreationModes() {
    return new Object[][]{
        {false, false, false},
        {true, false, false},
        {false, true, false},
        {true, true, false},
        {false, false, true},
        {true, false, true},
        {false, true, true},
        {true, true, true}
    };
  }

  private static TableConfig createTableConfig(boolean noDictionary, boolean enableBloomFilter) {
    TableConfigBuilder builder = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable");
    if (noDictionary) {
      builder.setNoDictionaryColumns(List.of(UUID_COLUMN));
    }
    TableConfig tableConfig = builder.build();
    if (enableBloomFilter) {
      tableConfig.getIndexingConfig().setBloomFilterConfigs(
          Map.of(UUID_COLUMN, new BloomFilterConfig(1e-9, 0, false)));
    }
    return tableConfig;
  }

  private static Schema createSchema(boolean multiValue) {
    Schema.SchemaBuilder builder = new Schema.SchemaBuilder();
    if (multiValue) {
      builder.addMultiValueDimension(UUID_COLUMN, DataType.UUID);
    } else {
      builder.addSingleValueDimension(UUID_COLUMN, DataType.UUID);
    }
    return builder.build();
  }

  private static GenericRow row(String uuid, boolean multiValue) {
    GenericRow row = new GenericRow();
    row.putValue(UUID_COLUMN, multiValue ? new String[]{uuid, UUID_3} : uuid);
    return row;
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testQueryTimeoutOnPruning()
      throws IOException {
    IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0"});
    DataSource dataSource = mock(DataSource.class);
    when(indexSegment.getDataSourceNullable("column")).thenReturn(dataSource);
    runPruner(List.of(indexSegment),
        "SELECT COUNT(*) FROM testTable WHERE column = 5.0 OR column = 0.0", 1);
  }

  @Test
  public void testParallelPrune()
      throws IOException {
    List<IndexSegment> segments = new ArrayList<>();
    for (int i = 0; i < 35; i++) {
      IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0"});
      segments.add(indexSegment);
    }
    assertTrue(
        runPruner(segments, "SELECT COUNT(*) FROM testTable WHERE column = 21.0 AND column = 30.0", 5000).isEmpty());

    IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0", "30.0"});
    segments.add(indexSegment);
    List<IndexSegment> selected =
        runPruner(segments, "SELECT COUNT(*) FROM testTable WHERE column = 21.0 AND column = 30.0", 5000);
    assertEquals(selected.size(), 1);
  }

  @DataProvider
  public Object[][] prefetchExecutionModes() {
    return new Object[][]{
        {1, false, true},
        {1, true, true},
        {12, false, true},
        {12, true, true},
        {12, true, false}
    };
  }

  @Test(dataProvider = "prefetchExecutionModes", timeOut = 10_000)
  public void testPruningPreservesPrefetchLifecycle(int numSegments, boolean useExecutor, boolean enablePrefetch)
      throws Exception {
    List<IndexSegment> segments = new ArrayList<>();
    List<IndexSegment> expected = new ArrayList<>();
    for (int i = 0; i < numSegments; i++) {
      IndexSegment segment = mockIndexSegment(new String[]{i % 2 == 0 ? "1.0" : "2.0"});
      segments.add(segment);
      if (i % 2 == 0) {
        expected.add(segment);
      }
      AtomicBoolean acquired = new AtomicBoolean();
      doAnswer(invocation -> {
        assertFalse(acquired.getAndSet(true));
        return null;
      }).when(segment).acquire(any(FetchContext.class));
      doAnswer(invocation -> {
        // Record a remote access at the release of the acquired bloom filter, like a segment directory does
        if (acquired.getAndSet(false)) {
          invocation.<FetchContext>getArgument(0).getRemoteAccessStats().addRemoteAccesses(1, 10);
        }
        return null;
      }).when(segment).release(any(FetchContext.class));
      DataSource dataSource = segment.getDataSourceNullable("column");
      DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
      when(dataSource.getDataSourceMetadata()).thenAnswer(invocation -> {
        assertEquals(acquired.get(), enablePrefetch, "Prefetched data must be acquired before pruning");
        return metadata;
      });
    }
    QueryContext query = prefetchQuery();
    query.setEnablePrefetch(enablePrefetch);
    query.setMaxExecutionThreads(4);
    ExecutorService executor = Executors.newFixedThreadPool(4);
    try (QueryThreadContext threadContext = QueryThreadContext.openForSseTest()) {
      List<IndexSegment> selected = useExecutor ? PRUNER.prune(segments, query, executor)
          : PRUNER.prune(segments, query);
      assertEquals(selected.size(), expected.size());
      assertEquals(Set.copyOf(selected), Set.copyOf(expected));
      for (IndexSegment segment : segments) {
        if (enablePrefetch) {
          assertReleasedPrefetch(segment, 1);
        } else {
          verify(segment, never()).prefetch(any(FetchContext.class));
          verify(segment, never()).acquire(any(FetchContext.class));
          verify(segment, never()).release(any(FetchContext.class));
        }
      }
      // The remote accesses of the released bloom filters are reported to the query execution
      RemoteAccessStats remoteAccessStats = threadContext.getRemoteAccessStats();
      assertEquals(remoteAccessStats.getNumRemoteAccesses(), enablePrefetch ? numSegments : 0);
      assertEquals(remoteAccessStats.getRemoteAccessBytes(), enablePrefetch ? 10L * numSegments : 0);
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @DataProvider
  public Object[][] pruningFailures() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "pruningFailures", timeOut = 10_000)
  public void testPrefetchReleasedAfterWorkerFailure(boolean interruptWorker)
      throws Exception {
    List<IndexSegment> segments = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      segments.add(mockIndexSegment(new String[]{"1.0"}));
    }
    DataSource dataSource = segments.getFirst().getDataSourceNullable("column");
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    IllegalStateException workerFailure = new IllegalStateException("Cannot read bloom filter metadata");
    when(dataSource.getDataSourceMetadata()).thenAnswer(invocation -> {
      if (interruptWorker) {
        Thread.currentThread().interrupt();
        return metadata;
      }
      throw workerFailure;
    });
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      RuntimeException failure = expectThrows(RuntimeException.class,
          () -> PRUNER.prune(segments, prefetchQuery(), executor));
      if (interruptWorker) {
        assertTrue(ExceptionUtils.indexOfType(failure, QueryCancelledException.class) >= 0);
      } else {
        assertTrue(ExceptionUtils.getThrowableList(failure).contains(workerFailure));
      }
      assertReleasedPrefetch(segments.getFirst(), 1);
      for (int i = 1; i < segments.size(); i++) {
        assertReleasedPrefetch(segments.get(i), 0);
      }
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testPrefetchSkipsSegmentsWithoutPlannedFetch()
      throws Exception {
    // The planner returns null for the local segments (no fetch needed): they are pruned without any fetch call, while
    // the remote segment keeps the lifecycle
    IndexSegment localKept = mockIndexSegment(new String[]{"1.0"});
    IndexSegment localPruned = mockIndexSegment(new String[]{"2.0"});
    IndexSegment remoteKept = mockIndexSegment(new String[]{"1.0"});
    Set<IndexSegment> localSegments = Set.of(localKept, localPruned);
    FetchPlanner defaultPlanner = new DefaultFetchPlanner();
    FetchPlanner fetchPlanner = new FetchPlanner() {
      @Override
      public FetchContext planFetchForPruning(IndexSegment indexSegment, QueryContext queryContext) {
        return localSegments.contains(indexSegment) ? null
            : defaultPlanner.planFetchForPruning(indexSegment, queryContext);
      }

      @Override
      public FetchContext planFetchForProcessing(IndexSegment indexSegment, QueryContext queryContext) {
        return localSegments.contains(indexSegment) ? null
            : defaultPlanner.planFetchForProcessing(indexSegment, queryContext);
      }
    };
    BloomFilterSegmentPruner pruner = new BloomFilterSegmentPruner();
    // The pruner takes the registered planner at init
    try (MockedStatic<FetchPlannerRegistry> registry = mockStatic(FetchPlannerRegistry.class)) {
      registry.when(FetchPlannerRegistry::getPlanner).thenReturn(fetchPlanner);
      pruner.init(new PinotConfiguration());
    }

    assertEquals(pruner.prune(List.of(localKept, localPruned, remoteKept), prefetchQuery()),
        List.of(localKept, remoteKept));
    for (IndexSegment local : localSegments) {
      verify(local, never()).prefetch(any(FetchContext.class));
      verify(local, never()).acquire(any(FetchContext.class));
      verify(local, never()).release(any(FetchContext.class));
    }
    assertReleasedPrefetch(remoteKept, 1);

    // With only local segments, pruning is unchanged and still makes no fetch call
    assertEquals(pruner.prune(List.of(localKept, localPruned), prefetchQuery()), List.of(localKept));
    verify(localKept, never()).prefetch(any(FetchContext.class));
    verify(localPruned, never()).prefetch(any(FetchContext.class));
  }

  private QueryContext prefetchQuery() {
    QueryContext query = QueryContextConverterUtils.getQueryContext(
        "SELECT COUNT(*) FROM testTable WHERE column = 1.0");
    query.setEnablePrefetch(true);
    query.setMaxExecutionThreads(1);
    query.setEndTimeMs(System.currentTimeMillis() + 30_000);
    return query;
  }

  private void assertReleasedPrefetch(IndexSegment segment, int numAcquisitions) {
    ArgumentCaptor<FetchContext> captor = ArgumentCaptor.forClass(FetchContext.class);
    verify(segment).prefetch(captor.capture());
    FetchContext fetchContext = captor.getValue();
    assertFalse(fetchContext.isEmpty());
    verify(segment, times(numAcquisitions)).acquire(same(fetchContext));
    verify(segment, times(numAcquisitions + 1)).release(same(fetchContext));
  }

  @Test
  public void testIsApplicableTo() {
    // EQ and IN (with small number of values) are applicable for bloom filter based pruning.
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE column = 1");
    assertTrue(PRUNER.isApplicableTo(queryContext));
    queryContext = QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE column IN (1, 2)");
    assertTrue(PRUNER.isApplicableTo(queryContext));

    // NOT is not applicable
    queryContext = QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE NOT column = 1");
    assertFalse(PRUNER.isApplicableTo(queryContext));
    // Too many values for IN clause
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT COUNT(*) FROM testTable WHERE column IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)");
    assertFalse(PRUNER.isApplicableTo(queryContext));
    // ... but applicable when the query threshold is negative
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SET inPredicatePruningThreshold=-1; SELECT COUNT(*) FROM testTable WHERE column IN "
            + "(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)");
    assertTrue(PRUNER.isApplicableTo(queryContext));
    // Other predicate types are not applicable
    queryContext = QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM testTable WHERE column LIKE 5");
    assertFalse(PRUNER.isApplicableTo(queryContext));

    // AND with one applicable child filter is applicable
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT COUNT(*) FROM testTable WHERE column NOT IN (1, 2) AND column = 3");
    assertTrue(PRUNER.isApplicableTo(queryContext));

    // OR with one child filter that's not applicable is not applicable
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT COUNT(*) FROM testTable WHERE column = 3 OR column NOT IN (1, 2)");
    assertFalse(PRUNER.isApplicableTo(queryContext));

    // Nested with AND/OR
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT COUNT(*) FROM testTable WHERE column = 3 OR (column NOT IN (1, 2) AND column = 4)");
    assertTrue(PRUNER.isApplicableTo(queryContext));
  }

  @Test
  public void testInPredicatePruningThresholdOverride()
      throws IOException {
    IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0"});

    // Without the option, a large IN list (more than the default threshold of 10) is not pruned even though all
    // values are absent from the bloom filter
    assertFalse(runPruner(indexSegment,
        "SELECT COUNT(*) FROM testTable WHERE column IN "
            + "(30.0, 31.0, 32.0, 33.0, 34.0, 35.0, 36.0, 37.0, 38.0, 39.0, 40.0)"));
    // A negative query threshold always prunes, regardless of the IN clause size
    assertTrue(runPruner(indexSegment,
        "SET inPredicatePruningThreshold=-1; SELECT COUNT(*) FROM testTable WHERE column IN "
            + "(30.0, 31.0, 32.0, 33.0, 34.0, 35.0, 36.0, 37.0, 38.0, 39.0, 40.0)"));
    // A positive query threshold above the clause size also prunes
    assertTrue(runPruner(indexSegment,
        "SET inPredicatePruningThreshold=20; SELECT COUNT(*) FROM testTable WHERE column IN "
            + "(30.0, 31.0, 32.0, 33.0, 34.0, 35.0, 36.0, 37.0, 38.0, 39.0, 40.0)"));
  }

  @Test
  public void testNegativeServerThresholdAlwaysPrunes()
      throws IOException {
    // The server config follows the same convention: a negative `inpredicate.threshold` always prunes
    BloomFilterSegmentPruner pruner = new BloomFilterSegmentPruner();
    pruner.init(new PinotConfiguration(Map.of(ColumnValueSegmentPruner.IN_PREDICATE_THRESHOLD, -1)));

    IndexSegment indexSegment = mockIndexSegment(new String[]{"1.0", "2.0", "3.0", "5.0", "7.0", "21.0"});
    // 11 values, all absent from the bloom filter, pruned without any query option
    assertTrue(runPruner(pruner, indexSegment,
        "SELECT COUNT(*) FROM testTable WHERE column IN "
            + "(30.0, 31.0, 32.0, 33.0, 34.0, 35.0, 36.0, 37.0, 38.0, 39.0, 40.0)"));
  }

  private IndexSegment mockIndexSegment(String[] values)
      throws IOException {
    IndexSegment indexSegment = mock(IndexSegment.class);
    when(indexSegment.getColumnNames()).thenReturn(ImmutableSet.of("column"));
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getTotalDocs()).thenReturn(20);
    when(indexSegment.getSegmentMetadata()).thenReturn(segmentMetadata);

    DataSource dataSource = mock(DataSource.class);
    when(indexSegment.getDataSourceNullable("column")).thenReturn(dataSource);
    // Add support for bloom filter
    DataSourceMetadata dataSourceMetadata = mock(DataSourceMetadata.class);
    BloomFilterReaderBuilder builder = new BloomFilterReaderBuilder();
    for (String v : values) {
      builder.put(v);
    }
    when(dataSourceMetadata.getDataType()).thenReturn(DataType.DOUBLE);
    when(dataSource.getDataSourceMetadata()).thenReturn(dataSourceMetadata);
    when(dataSource.getBloomFilter()).thenReturn(builder.build());

    return indexSegment;
  }

  private boolean runPruner(IndexSegment segment, String query) {
    return runPruner(List.of(segment), query, 5000).isEmpty();
  }

  private boolean runPruner(BloomFilterSegmentPruner pruner, IndexSegment segment, String query) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    queryContext.setEndTimeMs(System.currentTimeMillis() + 5000);
    return pruner.prune(List.of(segment), queryContext, Executors.newCachedThreadPool()).isEmpty();
  }

  private List<IndexSegment> runPruner(List<IndexSegment> segments, String query, long queryTimeout) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    queryContext.setEndTimeMs(System.currentTimeMillis() + queryTimeout);
    return PRUNER.prune(segments, queryContext, Executors.newCachedThreadPool());
  }

  private static class BloomFilterReaderBuilder {
    private BloomFilter<String> _bloomfilter = BloomFilter.create(Funnels.stringFunnel(Charsets.UTF_8), 100, 0.01);
    public BloomFilterReaderBuilder put(String value) {
      _bloomfilter.put(value);
      return this;
    }

    public BloomFilterReader build() throws IOException {
      File file = Files.createTempFile("test", ".bloom").toFile();
      try (FileOutputStream fos = new FileOutputStream(file)) {
        _bloomfilter.writeTo(fos);
        try (PinotDataBuffer pinotDataBuffer = PinotDataBuffer.loadBigEndianFile(file)) {
          // on heap filter should never use the buffer, so we can close it and delete the file
          return new OnHeapGuavaBloomFilterReader(pinotDataBuffer);
        }
      } finally {
        file.delete();
      }
    }
  }
}
