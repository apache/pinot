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
package org.apache.pinot.segment.local.indexsegment.mutable;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.partition.function.ModuloPartitionFunction;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.dedup.DedupContext;
import org.apache.pinot.segment.local.dedup.DedupRecordInfo;
import org.apache.pinot.segment.local.dedup.PartitionDedupMetadataManager;
import org.apache.pinot.segment.local.dedup.TableDedupMetadataManager;
import org.apache.pinot.segment.local.dedup.TableDedupMetadataManagerFactory;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl.IndexingOutcome;
import org.apache.pinot.segment.local.io.writer.impl.DirectMemoryManager;
import org.apache.pinot.segment.local.realtime.converter.RealtimeSegmentConverter;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentConfig;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentStatsHistory;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.MultiColumnRealtimeLuceneTextIndex;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneIndexRefreshManager;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneTextIndex;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneTextIndexSearcherPool;
import org.apache.pinot.segment.local.segment.creator.impl.text.RejectedTextDocumentException;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.upsert.ConcurrentMapPartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.RecordInfo;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManagerFactory;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.local.utils.LuceneIndexTestUtils.FailingAnalyzer;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.segment.spi.index.reader.MultiColumnTextIndexReader;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.stream.StreamMessageMetadata;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.matches;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


/// Fault-injection coverage for issue #16316: a started realtime row is either unpublished or fully repaired.
public class IndexingFailureTest implements PinotBuffersAfterMethodCheckRule {
  private static final String TABLE_NAME = "testTable";
  private static final String INT_COL = "int_col";
  private static final String STRING_COL = "string_col";
  private static final String JSON_COL = "json_col";
  private static final String METRIC_COL = "metric_col";
  private static final String MV_COL = "mv_col";
  private static final String TIME_COL = "ts";
  private static final String PK_COL = "pk";
  private static final String TEXT_COL = "text_col";
  private static final StreamMessageMetadata METADATA = mock(StreamMessageMetadata.class);
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "IndexingFailureTest");
  private static final MultiColumnTextIndexConfig TEXT_INDEX_CONFIG = new MultiColumnTextIndexConfig(List.of(TEXT_COL),
      Map.of(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS, FailingAnalyzer.class.getName()), null);
  // FailingAnalyzer indexes the value as one term, which exceeds the maximum term length of Lucene
  private static final String REJECTED_TEXT = "a".repeat(40_000);
  // FailingAnalyzer reads the text after '|' as an integer payload, so this fails with a NumberFormatException
  private static final String UNANALYZABLE_TEXT = "bad|x";

  private MutableSegmentImpl _mutableSegment;
  private ServerMetrics _serverMetrics;

  @BeforeClass
  public void setUpClass() {
    RealtimeLuceneTextIndexSearcherPool.init(1);
    RealtimeLuceneIndexRefreshManager.init(1, 10);
  }

  @BeforeMethod
  public void setup() {
    Schema schema = defaultSchema();
    _serverMetrics = mock(ServerMetrics.class);
    _mutableSegment = createSegment(schema, Set.of(), Set.of(INT_COL, STRING_COL), _serverMetrics, true);
  }

  private static MutableSegmentImpl createSegment(Schema schema, Set<String> noDictionaryColumns,
      Set<String> invertedIndexColumns, ServerMetrics serverMetrics, boolean continueOnError) {
    return MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, noDictionaryColumns, Set.of(),
        invertedIndexColumns, Map.of(JSON_COL, new JsonIndexConfig()), serverMetrics, continueOnError);
  }

  @AfterMethod
  public void tearDown() {
    if (_mutableSegment != null) {
      _mutableSegment.destroy();
      _mutableSegment = null;
    }
  }

  @Test
  public void testIndexingFailures()
      throws IOException {
    GenericRow goodRow = new GenericRow();
    goodRow.putValue(INT_COL, 0);
    goodRow.putValue(STRING_COL, "a");
    goodRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(goodRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0, 1),
        ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(0, 1),
        ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'", 1),
        ImmutableRoaringBitmap.bitmapOf(0));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
    reset(_serverMetrics);

    GenericRow badRow = new GenericRow();
    badRow.putValue(INT_COL, 0);
    badRow.putValue(STRING_COL, "b");
    badRow.putValue(JSON_COL, "{\"truncatedJson...");
    _mutableSegment.index(badRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 2);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0, 2),
        ImmutableRoaringBitmap.bitmapOf(0, 1));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(1, 2),
        ImmutableRoaringBitmap.bitmapOf(1));
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("-JSON-indexingError"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
    reset(_serverMetrics);

    GenericRow anotherGoodRow = new GenericRow();
    anotherGoodRow.putValue(INT_COL, 2);
    anotherGoodRow.putValue(STRING_COL, "c");
    anotherGoodRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(anotherGoodRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 3);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(1, 3),
        ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(_mutableSegment.getDataSource(STRING_COL).getInvertedIndex().getDocIds(2, 3),
        ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'", 3),
        ImmutableRoaringBitmap.bitmapOf(0, 2));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
    reset(_serverMetrics);

    GenericRow nullStringRow = new GenericRow();
    nullStringRow.putValue(INT_COL, 0);
    nullStringRow.putValue(STRING_COL, null);
    nullStringRow.addNullValueField(STRING_COL);
    nullStringRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(nullStringRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 4);
    assertEquals(_mutableSegment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0, 4),
        ImmutableRoaringBitmap.bitmapOf(0, 1, 3));
    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'", 4),
        ImmutableRoaringBitmap.bitmapOf(0, 2, 3));
    assertTrue(_mutableSegment.getDataSource(STRING_COL).getNullValueVector().isNull(3));
    GenericRow nullResult = _mutableSegment.getRecord(3, new GenericRow());
    assertEquals(nullResult.getValue(STRING_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING);
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("DICTIONARY-indexingError$"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
    verify(_serverMetrics, atLeastOnce()).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
        eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
  }

  @Test
  public void testFailSoftKeepsColumnLengthsAlignedAfterJsonError()
      throws IOException {
    GenericRow badRow = new GenericRow();
    badRow.putValue(INT_COL, 7);
    badRow.putValue(STRING_COL, "bad-json-row");
    badRow.putValue(JSON_COL, "{\"truncatedJson...");
    _mutableSegment.index(badRow, METADATA);

    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
    GenericRow result = _mutableSegment.getRecord(0, new GenericRow());
    assertEquals(result.getValue(INT_COL), 7);
    assertEquals(result.getValue(STRING_COL), "bad-json-row");
    assertEquals(result.getValue(JSON_COL), "{\"truncatedJson...");

    GenericRow goodRow = new GenericRow();
    goodRow.putValue(INT_COL, 8);
    goodRow.putValue(STRING_COL, "ok");
    goodRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(goodRow, METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 2);
    GenericRow goodResult = _mutableSegment.getRecord(1, new GenericRow());
    assertEquals(goodResult.getValue(INT_COL), 8);
    assertEquals(goodResult.getValue(STRING_COL), "ok");

    verify(_serverMetrics, atLeastOnce()).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
        eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
  }

  @Test
  public void testDictionaryFailureIndexesDefaultValue()
      throws IOException {
    GenericRow badRow = new GenericRow();
    badRow.putValue(INT_COL, "not-an-int");
    badRow.putValue(STRING_COL, "a");
    badRow.putValue(JSON_COL, "{\"valid\": \"json\"}");
    _mutableSegment.index(badRow, METADATA);

    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
    GenericRow result = _mutableSegment.getRecord(0, new GenericRow());
    assertEquals(result.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    assertTrue(_mutableSegment.getDataSource(INT_COL).getNullValueVector().isNull(0));
    var metadata = _mutableSegment.getDataSource(INT_COL).getDataSourceMetadata();
    assertEquals(metadata.getMinValue(), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    assertEquals(metadata.getMaxValue(), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("DICTIONARY-indexingError$"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
    verify(_serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
        eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
  }

  @Test
  public void testDictionaryFailureKeepsAggregationKeyConsistent()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addMetric(METRIC_COL, FieldSpec.DataType.LONG)
        .setSchemaName(TABLE_NAME)
        .build();
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(METRIC_COL), Set.of(), Set.of(INT_COL),
            true, false, true);
    try {
      segment.index(badDimensionRow("not-an-int", 1L), METADATA);
      segment.index(badDimensionRow("also-not-an-int", 2L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);

      GenericRow defaultRow = new GenericRow();
      defaultRow.putValue(INT_COL, FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      defaultRow.putValue(METRIC_COL, 4L);
      segment.index(defaultRow, METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);

      GenericRow result = segment.getRecord(0, new GenericRow());
      assertEquals(result.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      assertEquals(result.getValue(METRIC_COL), 7L);
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testNullValueSubstitutionMetersIncompleteRowOnce()
      throws IOException {
    Schema schema = defaultSchema();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    MutableSegmentImpl segment = createSegment(schema, Set.of(STRING_COL), Set.of(INT_COL), serverMetrics, true);
    try {
      segment.index(nullStringRow("{\"valid\": \"json\"}"), METADATA);
      segment.index(nullStringRow("{\"truncatedJson..."), METADATA);

      assertEquals(segment.getNumDocsIndexed(), 2);
      GenericRow result = segment.getRecord(0, new GenericRow());
      assertEquals(result.getValue(STRING_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING);
      assertTrue(segment.getDataSource(STRING_COL).getNullValueVector().isNull(0));
      assertTrue(segment.getDataSource(STRING_COL).getNullValueVector().isNull(1));
      verify(serverMetrics, times(2)).addMeteredTableValue(matches("NULL_VALUE-indexingError$"),
          eq(ServerMeter.INDEXING_FAILURES), eq(1L));
      verify(serverMetrics, times(2)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testContinueOnErrorIsReadFromIngestionConfig() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .setSchemaName(TABLE_NAME)
        .build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setContinueOnError(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIngestionConfig(ingestionConfig)
        .build();

    RealtimeSegmentConfig fromTableConfig = new RealtimeSegmentConfig.Builder(tableConfig, schema).build();
    assertTrue(fromTableConfig.isContinueOnError());

    RealtimeSegmentConfig fromIndexLoadingConfig =
        new RealtimeSegmentConfig.Builder(new IndexLoadingConfig(tableConfig, schema)).build();
    assertTrue(fromIndexLoadingConfig.isContinueOnError());

    TableConfig defaultTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    RealtimeSegmentConfig defaultFromTableConfig =
        new RealtimeSegmentConfig.Builder(defaultTableConfig, schema).build();
    assertFalse(defaultFromTableConfig.isContinueOnError());
    RealtimeSegmentConfig defaultFromIndexLoadingConfig =
        new RealtimeSegmentConfig.Builder(new IndexLoadingConfig(defaultTableConfig, schema)).build();
    assertFalse(defaultFromIndexLoadingConfig.isContinueOnError());
  }

  @Test
  public void testContinueOnErrorFalsePropagatesDictionaryFailure()
      throws IOException {
    Schema schema = defaultSchema();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    MutableSegmentImpl segment = createSegment(schema, Set.of(), Set.of(INT_COL, STRING_COL), serverMetrics, false);
    try {
      expectThrows(Exception.class, () -> segment.index(badDictionaryRow(), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(INT_COL),
          FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      verify(serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));

      segment.index(goodRow(1, "ok"), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 2);
      assertEquals(segment.getRecord(1, new GenericRow()).getValue(INT_COL), 1);
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testContinueOnErrorFalsePropagatesAddNewRowFailure()
      throws IOException {
    Schema schema = defaultSchema();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    MutableSegmentImpl segment = createSegment(schema, Set.of(), Set.of(INT_COL, STRING_COL), serverMetrics, false);
    try {
      // An inverted-index miss can always be sealed, so strict mode publishes the row and then rethrows.
      MutableSegmentImplTestUtils.failNextIndexWrite(segment, STRING_COL, StandardIndexes.inverted());
      expectThrows(Exception.class, () -> segment.index(goodRow(7, "inverted-miss"), METADATA));
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
      assertEquals(segment.getNumDocsIndexed(), 1);
      GenericRow published = segment.getRecord(0, new GenericRow());
      assertEquals(published.getValue(INT_COL), 7);
      assertEquals(published.getValue(STRING_COL), "inverted-miss");
      verify(serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));

      segment.index(goodRow(8, "ok"), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 2);
      GenericRow result = segment.getRecord(1, new GenericRow());
      assertEquals(result.getValue(INT_COL), 8);
      assertEquals(result.getValue(STRING_COL), "ok");
      assertEquals(segment.getDataSource(INT_COL).getInvertedIndex().getDocIds(0, 2),
          ImmutableRoaringBitmap.bitmapOf(0));
      assertEquals(segment.getDataSource(INT_COL).getInvertedIndex().getDocIds(1, 2),
          ImmutableRoaringBitmap.bitmapOf(1));
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testContinueOnErrorFalsePropagatesAggregateMetricsFailure()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addMetric(METRIC_COL, FieldSpec.DataType.LONG)
        .setSchemaName(TABLE_NAME)
        .build();
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(METRIC_COL), Set.of(), Set.of(INT_COL),
            true, false, false);
    try {
      GenericRow first = new GenericRow();
      first.putValue(INT_COL, 1);
      first.putValue(METRIC_COL, 10L);
      segment.index(first, METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);

      GenericRow badRollup = new GenericRow();
      badRollup.putValue(INT_COL, 1);
      badRollup.putValue(METRIC_COL, "not-a-number");
      expectThrows(Exception.class, () -> segment.index(badRollup, METADATA));
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(METRIC_COL), 10L);
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testContinueOnErrorTrueFailSoftOnDictionaryAndJsonErrors()
      throws IOException {
    Schema schema = defaultSchema();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    MutableSegmentImpl segment = createSegment(schema, Set.of(), Set.of(INT_COL, STRING_COL), serverMetrics, true);
    try {
      segment.index(badDictionaryRow(), METADATA);
      segment.index(badJsonRow(), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 2);
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(INT_COL),
          FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      assertEquals(segment.getRecord(1, new GenericRow()).getValue(STRING_COL), "bad-json-row");
      verify(serverMetrics, times(2)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testForwardFailureAfterAnotherColumnIsRepaired()
      throws IOException {
    // 42 is already in the dictionary, so replacing it with the default leaves no unreferenced dictionary value.
    _mutableSegment.index(goodRow(42, "seed"), METADATA);
    _mutableSegment._indexWriteInterceptor = (column, indexType, value, docId) -> {
      if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && Integer.valueOf(42).equals(value)) {
        throw new RuntimeException("injected forward failure");
      }
    };

    GenericRow row = goodRow(42, "kept");
    _mutableSegment.index(row, METADATA);

    assertEquals(_mutableSegment.getNumDocsIndexed(), 2);
    GenericRow result = _mutableSegment.getRecord(1, new GenericRow());
    assertEquals(result.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    assertEquals(result.getValue(STRING_COL), "kept");
    assertEquals(result.getValue(JSON_COL), "{\"valid\": \"json\"}");
    verify(_serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
        eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
  }

  @Test
  public void testSecondaryFailureAfterForwardKeepsCanonicalValue()
      throws IOException {
    _mutableSegment._indexWriteInterceptor = (column, indexType, value, docId) -> {
      if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.inverted())) {
        throw new RuntimeException("injected inverted failure");
      }
    };

    _mutableSegment.index(goodRow(9, "secondary-miss"), METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
    assertEquals(_mutableSegment.getRecord(0, new GenericRow()).getValue(STRING_COL), "secondary-miss");
    Dictionary dictionary = _mutableSegment.getDataSource(STRING_COL).getDictionary();
    int dictId = dictionary.indexOf("secondary-miss");
    assertFalse(invertedDocIds(_mutableSegment.getDataSource(STRING_COL), dictId).contains(0));
    verify(_serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
        eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
  }

  /// Replacing a value that this row added to the dictionary would leave that value with no document, where
  /// dictionary-only plans (DISTINCT, MIN/MAX) and seal-time statistics would still see it. Such a repair is refused.
  @Test
  public void testForwardFailureOnFirstSeenDictionaryValueIsTerminal()
      throws IOException {
    _mutableSegment.index(goodRow(1, "seed"), METADATA);
    _mutableSegment._indexWriteInterceptor = (column, indexType, value, docId) -> {
      if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && Integer.valueOf(42).equals(value)) {
        throw new RuntimeException("injected forward failure");
      }
    };

    // A terminal row rethrows its first error, here the injected forward failure.
    expectThrows(RuntimeException.class, () -> _mutableSegment.index(goodRow(42, "order"), METADATA));
    assertEquals(_mutableSegment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
    assertTrue(_mutableSegment.hasUnrecoverableIndexingFailure());
    assertEquals(_mutableSegment.getNumDocsIndexed(), 1);
  }

  @Test
  public void testForwardFailureDoesNotLeaveOriginalValueInSecondary()
      throws IOException {
    _mutableSegment.index(goodRow(42, "seed"), METADATA);
    _mutableSegment._indexWriteInterceptor = (column, indexType, value, docId) -> {
      if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && Integer.valueOf(42).equals(value)) {
        throw new RuntimeException("injected forward failure");
      }
    };

    _mutableSegment.index(goodRow(42, "order"), METADATA);
    assertEquals(_mutableSegment.getNumDocsIndexed(), 2);
    DataSource dataSource = _mutableSegment.getDataSource(INT_COL);
    Dictionary dictionary = dataSource.getDictionary();
    int originalDictId = dictionary.indexOf(42);
    int defaultDictId = dictionary.indexOf(FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    assertTrue(originalDictId >= 0);
    assertTrue(defaultDictId >= 0);
    assertFalse(invertedDocIds(dataSource, originalDictId).contains(1));
    assertTrue(invertedDocIds(dataSource, defaultDictId).contains(1));
    assertEquals(_mutableSegment.getRecord(1, new GenericRow()).getValue(INT_COL),
        FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
    // Every dictionary value is referenced by some document.
    for (int dictId = 0; dictId < dictionary.length(); dictId++) {
      assertFalse(invertedDocIds(dataSource, dictId).isEmpty(), "unreferenced dictionary id: " + dictId);
    }
  }

  @DataProvider
  public Object[][] dictionaryRepairCases() {
    // {multi-value, failing row value, failure: forward write or partial dictionary insert}
    return new Object[][]{
        {false, 42, true}, {true, new Object[]{42, 43}, true}, {true, new Object[]{42, "not-an-int"}, false}
    };
  }

  @Test(dataProvider = "dictionaryRepairCases")
  public void testRepairOfFirstSeenDictionaryValueIsTerminal(boolean multiValue, Object value,
      boolean failForward)
      throws Exception {
    Schema schema = dictionaryRepairSchema(multiValue);
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COL), false, false, true);
    try {
      segment.index(dictionaryRepairRow(multiValue ? new Object[]{1} : 1, 1000L), METADATA);
      if (failForward) {
        MutableSegmentImplTestUtils.failNextForwardIndexWrite(segment, INT_COL);
      }
      // A terminal row rethrows its first error: the injected forward failure or the dictionary ClassCastException.
      expectThrows(RuntimeException.class, () -> segment.index(dictionaryRepairRow(value, 2000L), METADATA));
      assertTrue(segment.hasUnrecoverableIndexingFailure());
      assertEquals(segment.getNumDocsIndexed(), 1);
    } finally {
      segment.destroy();
    }
  }

  /// When every value of the failed row is already in the dictionary, the repair is kept, and sealing (with the
  /// column sorted where it is single-value) produces exactly the dictionary values the documents hold.
  @Test(dataProvider = "dictionaryRepairCases")
  public void testRepairOfKnownDictionaryValueSeals(boolean multiValue, Object value, boolean failForward)
      throws Exception {
    Schema schema = dictionaryRepairSchema(multiValue);
    TableConfigBuilder tableConfigBuilder = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setInvertedIndexColumns(List.of(INT_COL));
    if (!multiValue) {
      tableConfigBuilder.setSortedColumn(INT_COL);
    }
    TableConfig tableConfig = tableConfigBuilder.build();
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COL), false, false, true);
    File outputDir = new File(FileUtils.getTempDirectory(), "IndexingFailureDictRepair-" + System.nanoTime());
    ImmutableSegment sealed = null;
    try {
      Object seedValue = multiValue ? new Object[]{42, 43} : 42;
      segment.index(dictionaryRepairRow(seedValue, 1000L), METADATA);
      if (failForward) {
        MutableSegmentImplTestUtils.failNextForwardIndexWrite(segment, INT_COL);
      }
      segment.index(dictionaryRepairRow(value, 2000L), METADATA);
      assertFalse(segment.hasUnrecoverableIndexingFailure());
      assertEquals(segment.getNumDocsIndexed(), 2);
      Object defaultValue = multiValue ? new Object[]{Integer.MIN_VALUE} : Integer.MIN_VALUE;
      assertEquals(segment.getRecord(1, new GenericRow()).getValue(INT_COL), defaultValue);

      sealed = sealAndLoad(segment, schema, tableConfig, outputDir);
      assertEquals(sealed.getSegmentMetadata().getTotalDocs(), 2);
      Dictionary dictionary = sealed.getDataSource(INT_COL).getDictionary();
      Set<Integer> dictionaryValues = new HashSet<>();
      for (int dictId = 0; dictId < dictionary.length(); dictId++) {
        dictionaryValues.add(dictionary.getIntValue(dictId));
      }
      assertEquals(dictionaryValues, multiValue ? Set.of(Integer.MIN_VALUE, 42, 43) : Set.of(Integer.MIN_VALUE, 42));
      Set<Object> sealedValues = new HashSet<>();
      for (int docId = 0; docId < 2; docId++) {
        Object sealedValue = sealed.getRecord(docId, new GenericRow()).getValue(INT_COL);
        sealedValues.add(multiValue ? List.of((Object[]) sealedValue) : sealedValue);
      }
      assertEquals(sealedValues, multiValue ? Set.of(List.of(42, 43), List.of(Integer.MIN_VALUE))
          : Set.of(42, Integer.MIN_VALUE));
      if (!multiValue) {
        assertTrue(sealed.getSegmentMetadata().getColumnMetadataFor(INT_COL).isSorted());
        assertEquals(sealed.getRecord(0, new GenericRow()).getValue(INT_COL), Integer.MIN_VALUE);
      }
    } finally {
      if (sealed != null) {
        sealed.destroy();
      }
      segment.destroy();
      FileUtils.deleteQuietly(outputDir);
    }
  }

  private static Schema jsonSealSchema() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(INT_COL, DataType.INT)
        .addSingleValueDimension(STRING_COL, DataType.STRING)
        .addSingleValueDimension(JSON_COL, DataType.JSON)
        .addDateTime(TIME_COL, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
  }

  private static GenericRow mvRow(Object[] values, long ts) {
    GenericRow row = new GenericRow();
    row.putValue(MV_COL, values);
    row.putValue(TIME_COL, ts);
    return row;
  }

  private static Schema dictionaryRepairSchema(boolean multiValue) {
    Schema.SchemaBuilder builder = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COL, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    return (multiValue ? builder.addMultiValueDimension(INT_COL, DataType.INT)
        : builder.addSingleValueDimension(INT_COL, DataType.INT)).build();
  }

  private static GenericRow dictionaryRepairRow(Object value, long ts) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, value);
    row.putValue(TIME_COL, ts);
    return row;
  }

  /// The sealed JSON index re-parses each stored value and skips a bad one only with continueOnError (or
  /// skipInvalidJson). Without either, a row whose JSON the mutable index rejected cannot be sealed, so the segment
  /// goes terminal before publishing it and the rows before it still seal.
  @Test(dataProvider = "booleanValues")
  public void testJsonSecondaryFailureSealability(boolean continueOnError)
      throws Exception {
    Schema schema = jsonSealSchema();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setContinueOnError(continueOnError);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setInvertedIndexColumns(List.of(INT_COL, STRING_COL))
        .setJsonIndexConfigs(Map.of(JSON_COL, new JsonIndexConfig())).setIngestionConfig(ingestionConfig).build();
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COL, STRING_COL), Map.of(JSON_COL, new JsonIndexConfig()), mock(ServerMetrics.class),
        continueOnError);
    File outputDir = new File(FileUtils.getTempDirectory(), "IndexingFailureJsonSeal-" + System.nanoTime());
    ImmutableSegment sealed = null;
    try {
      segment.index(goodRowWithTime(1, "good", 1000L), METADATA);
      if (continueOnError) {
        segment.index(badJsonRowWithTime(2000L), METADATA);
        assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
        assertFalse(segment.hasUnrecoverableIndexingFailure());
      } else {
        expectThrows(Exception.class, () -> segment.index(badJsonRowWithTime(2000L), METADATA));
        assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
        assertTrue(segment.hasUnrecoverableIndexingFailure());
      }
      int numDocs = continueOnError ? 2 : 1;
      assertEquals(segment.getNumDocsIndexed(), numDocs);

      sealed = sealAndLoad(segment, schema, tableConfig, outputDir);
      assertEquals(sealed.getSegmentMetadata().getTotalDocs(), numDocs);
      try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
        ImmutableRoaringBitmap matching =
            sealed.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("valid = 'json'", numDocs);
        assertEquals(matching.getCardinality(), 1);
        assertTrue(matching.contains(0));
      }
      if (continueOnError) {
        assertEquals(sealed.getRecord(1, new GenericRow()).getValue(STRING_COL), "bad-json-row");
      }
    } finally {
      if (sealed != null) {
        sealed.destroy();
      }
      segment.destroy();
      FileUtils.deleteQuietly(outputDir);
    }
  }

  /// A missed inverted-index posting is safe to publish because the sealed inverted index is rebuilt from the forward
  /// values, but seal-time sorting must then not read the mutable postings.
  @Test
  public void testSortedColumnWithMissingInvertedPostingSeals()
      throws Exception {
    Schema schema = jsonSealSchema();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setSortedColumn(INT_COL).setInvertedIndexColumns(List.of(INT_COL))
        .setJsonIndexConfigs(Map.of(JSON_COL, new JsonIndexConfig())).build();
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COL), Map.of(JSON_COL, new JsonIndexConfig()), mock(ServerMetrics.class), true);
    File outputDir = new File(FileUtils.getTempDirectory(), "IndexingFailureSortedSeal-" + System.nanoTime());
    ImmutableSegment sealed = null;
    try {
      segment.index(goodRowWithTime(3, "c", 1000L), METADATA);
      MutableSegmentImplTestUtils.failNextIndexWrite(segment, INT_COL, StandardIndexes.inverted());
      segment.index(goodRowWithTime(1, "a", 2000L), METADATA);
      segment.index(goodRowWithTime(2, "b", 3000L), METADATA);
      assertFalse(segment.hasUnrecoverableIndexingFailure());
      assertEquals(segment.getNumDocsIndexed(), 3);
      assertFalse(invertedDocIds(segment.getDataSource(INT_COL), 1).contains(1), "the posting was not written");

      sealed = sealAndLoad(segment, schema, tableConfig, outputDir);
      assertEquals(sealed.getSegmentMetadata().getTotalDocs(), 3);
      assertTrue(sealed.getSegmentMetadata().getColumnMetadataFor(INT_COL).isSorted());
      for (int docId = 0; docId < 3; docId++) {
        GenericRow row = sealed.getRecord(docId, new GenericRow());
        assertEquals(row.getValue(INT_COL), docId + 1);
        assertEquals(row.getValue(STRING_COL), String.valueOf((char) ('a' + docId)));
      }
    } finally {
      if (sealed != null) {
        sealed.destroy();
      }
      segment.destroy();
      FileUtils.deleteQuietly(outputDir);
    }
  }

  /// The MV row length sizes v2/v3 raw chunks at seal, so it must come from the values the forward index holds, not
  /// from the incoming row that a fallback replaced.
  @Test
  public void testMultiValueRowLengthUsesWrittenValues()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addMultiValueDimension(MV_COL, DataType.STRING)
        .addDateTime(TIME_COL, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    FieldConfig rawV3 = new FieldConfig.Builder(MV_COL).withEncodingType(FieldConfig.EncodingType.RAW)
        .withProperties(Map.of(FieldConfig.RAW_INDEX_WRITER_VERSION, "3")).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setNoDictionaryColumns(List.of(MV_COL)).setFieldConfigList(List.of(rawV3))
        .build();
    // A consuming segment always dictionary-encodes MV STRING columns; the sealed copy is raw.
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(), false, false, true);
    File outputDir = new File(FileUtils.getTempDirectory(), "IndexingFailureMvRowLength-" + System.nanoTime());
    ImmutableSegment sealed = null;
    try {
      segment.index(mvRow(new Object[]{"x"}, 1000L), METADATA);
      MutableSegmentImplTestUtils.failNextForwardIndexWrite(segment, MV_COL);
      segment.index(mvRow(new Object[]{"x"}, 2000L), METADATA);
      assertFalse(segment.hasUnrecoverableIndexingFailure());
      assertEquals(segment.getNumDocsIndexed(), 2);
      Object[] defaultRow = new Object[]{FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING};
      assertEquals(segment.getRecord(1, new GenericRow()).getValue(MV_COL), defaultRow);
      // The written default "null" (4 bytes) is the longest row; the replaced ["x"] is 1 byte.
      assertEquals(segment.getDataSource(MV_COL).getDataSourceMetadata().getMaxRowLengthInBytes(), 4);

      sealed = sealAndLoad(segment, schema, tableConfig, outputDir);
      ColumnMetadata columnMetadata = sealed.getSegmentMetadata().getColumnMetadataFor(MV_COL);
      assertFalse(columnMetadata.hasDictionary());
      assertEquals(columnMetadata.getMaxRowLengthInBytes(), 4);
      assertEquals(sealed.getRecord(0, new GenericRow()).getValue(MV_COL), new Object[]{"x"});
      assertEquals(sealed.getRecord(1, new GenericRow()).getValue(MV_COL), defaultRow);
    } finally {
      if (sealed != null) {
        sealed.destroy();
      }
      segment.destroy();
      FileUtils.deleteQuietly(outputDir);
    }
  }

  @Test
  public void testUnrecoverableForwardRepairMakesSegmentTerminal() {
    _mutableSegment._indexWriteInterceptor = (column, indexType, value, docId) -> {
      if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward())) {
        throw new RuntimeException("forward and fallback both fail");
      }
    };

    expectThrows(Exception.class, () -> _mutableSegment.index(goodRow(1, "x"), METADATA));
    assertEquals(_mutableSegment.getNumDocsIndexed(), 0);
    assertFalse(_mutableSegment.canAddMore());
    expectThrows(IllegalStateException.class, () -> _mutableSegment.index(goodRow(2, "y"), METADATA));
    assertEquals(_mutableSegment.getNumDocsIndexed(), 0);
  }

  @Test
  public void testMultiValueNullAndSpecialIndexesShareForwardCardinality()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addMultiValueDimension(MV_COL, FieldSpec.DataType.STRING)
        .build();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    // INT_COL is raw: a repaired first-seen dictionary value would make the segment terminal instead.
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(INT_COL), Set.of(),
        Set.of(STRING_COL, MV_COL), Map.of(), Map.of(), false, null, true, null, null, null, serverMetrics, true);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward())
            && Integer.valueOf(5).equals(value)) {
          throw new RuntimeException("injected forward failure");
        }
      };
      GenericRow row = new GenericRow();
      row.putValue(INT_COL, 5);
      row.putValue(STRING_COL, null);
      row.addNullValueField(STRING_COL);
      row.putValue(MV_COL, new Object[]{"red", "blue"});
      segment.index(row, METADATA);

      assertEquals(segment.getNumDocsIndexed(), 1);
      GenericRow result = segment.getRecord(0, new GenericRow());
      assertEquals(result.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      assertEquals(result.getValue(STRING_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING);
      assertEquals(result.getValue(MV_COL), new Object[]{"red", "blue"});
      assertTrue(segment.getDataSource(STRING_COL).getNullValueVector().isNull(0));
      verify(serverMetrics, times(1)).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.INCOMPLETE_REALTIME_ROWS_CONSUMED), eq(1L));
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testVectorIndexCardinalityMatchesForward()
      throws Exception {
    RealtimeLuceneTextIndexSearcherPool.init(1);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addMultiValueDimension("embedding", FieldSpec.DataType.FLOAT)
        .build();
    VectorIndexConfig vectorIndexConfig =
        new VectorIndexConfig(false, "HNSW", 4, 1, VectorIndexConfig.VectorDistanceFunction.COSINE,
            Map.of("vectorIndexType", "HNSW", "vectorDimension", "4", "commitDocs", "1"));
    // STRING_COL is raw: a repaired first-seen dictionary value would make the segment terminal instead.
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema,
        Set.of("embedding", STRING_COL), Set.of(), Set.of(), Map.of(), Map.of("embedding", vectorIndexConfig), false,
        null, true, null, null, null, mock(ServerMetrics.class), true);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && "bad".equals(value)) {
          throw new RuntimeException("injected string forward failure");
        }
      };
      GenericRow row = new GenericRow();
      row.putValue(STRING_COL, "bad");
      row.putValue("embedding", new Object[]{0.1f, 0.2f, 0.3f, 0.4f});
      segment.index(row, METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);
      GenericRow result = segment.getRecord(0, new GenericRow());
      assertEquals(result.getValue(STRING_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING);
      assertEquals(((Object[]) result.getValue("embedding")).length, 4);
      assertNotNull(segment.getDataSource("embedding").getVectorIndex());
    } finally {
      segment.destroy();
    }
  }

  /// The sealed vector index has no way to skip a document, so even with continueOnError a vector index failure
  /// leaves the row unpublished and makes the segment terminal.
  @Test
  public void testVectorIndexFailureIsTerminal()
      throws Exception {
    RealtimeLuceneTextIndexSearcherPool.init(1);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addMultiValueDimension("embedding", FieldSpec.DataType.FLOAT)
        .build();
    VectorIndexConfig vectorIndexConfig =
        new VectorIndexConfig(false, "HNSW", 4, 1, VectorIndexConfig.VectorDistanceFunction.COSINE,
            Map.of("vectorIndexType", "HNSW", "vectorDimension", "4", "commitDocs", "1"));
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema,
        Set.of("embedding", STRING_COL), Set.of(), Set.of(), Map.of(), Map.of("embedding", vectorIndexConfig), false,
        null, true, null, null, null, mock(ServerMetrics.class), true);
    try {
      GenericRow row = new GenericRow();
      row.putValue(STRING_COL, "a");
      row.putValue("embedding", new Object[]{0.1f, 0.2f, 0.3f, 0.4f});
      segment.index(row, METADATA);
      MutableSegmentImplTestUtils.failNextIndexWrite(segment, "embedding", StandardIndexes.vector());
      expectThrows(RuntimeException.class, () -> segment.index(row, METADATA));
      assertEquals(segment.getLastIndexingOutcome(), MutableSegmentImpl.IndexingOutcome.REJECTED);
      assertTrue(segment.hasUnrecoverableIndexingFailure());
      assertEquals(segment.getNumDocsIndexed(), 1);
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testMultiColumnTextCardinalityMatchesForward()
      throws Exception {
    RealtimeLuceneTextIndexSearcherPool.init(1);
    RealtimeLuceneIndexRefreshManager.init(1, 10);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addSingleValueDimension("body", FieldSpec.DataType.STRING)
        .build();
    // INT_COL is raw: a repaired first-seen dictionary value would make the segment terminal instead.
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImplWithTextIndex(schema,
        Set.of(INT_COL), Set.of(), new MultiColumnTextIndexConfig(List.of(STRING_COL, "body")),
        mock(ServerMetrics.class), true);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && Integer.valueOf(3).equals(value)) {
          throw new RuntimeException("injected int forward failure");
        }
      };
      GenericRow row = new GenericRow();
      row.putValue(INT_COL, 3);
      row.putValue(STRING_COL, "hello");
      row.putValue("body", "world");
      segment.index(row, METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);
      GenericRow result = segment.getRecord(0, new GenericRow());
      assertEquals(result.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      assertEquals(result.getValue(STRING_COL), "hello");
      assertEquals(result.getValue("body"), "world");
      try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
        assertTrue(waitForTextMatch(segment, STRING_COL, "hello"));
        assertTrue(waitForTextMatch(segment, "body", "world"));
      }
    } finally {
      segment.destroy();
      RealtimeLuceneIndexRefreshManager.getInstance().reset();
    }
  }

  @Test
  public void testFullUpsertMetadataDoesNotPointAtUnpublishedDoc()
      throws Exception {
    Schema schema = upsertSchema();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .build();
    TableUpsertMetadataManager tableUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager upsertMetadataManager = tableUpsertMetadataManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward())) {
          throw new RuntimeException("upsert physical write failed");
        }
      };
      expectThrows(Exception.class, () -> segment.index(upsertRow("pk-1", "sf", 10L), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 0, "unpublished doc must not increment numDocs");
      assertFalse(segment.canAddMore(), "unrecoverable upsert write must terminalize the segment");
      assertFalse(segment.getValidDocIds().getMutableRoaringBitmap().contains(0),
          "validDocIds must not contain the unpublished docId");
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testFullUpsertKeepsPreviousLocationWhenUpdateWriteFails()
      throws Exception {
    Schema schema = upsertSchema();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .build();
    TableUpsertMetadataManager tableUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager upsertMetadataManager = tableUpsertMetadataManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      segment.index(upsertRow("pk-1", "first", 10L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0));
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward())) {
          throw new RuntimeException("upsert physical write failed");
        }
      };
      expectThrows(Exception.class, () -> segment.index(upsertRow("pk-1", "second", 20L), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 1, "failed update must not publish a new doc");
      assertFalse(segment.canAddMore(), "unrecoverable upsert write must terminalize the segment");
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0),
          "previous published location must stay valid");
      assertFalse(segment.getValidDocIds().getMutableRoaringBitmap().contains(1),
          "validDocIds must not contain the unpublished update docId");
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(STRING_COL), "first",
          "existing published row must remain readable after the failed upsert");
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testOooUpsertKeepsPreviousLocationWhenUpdateWriteFails()
      throws Exception {
    Schema schema = upsertSchema();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .build();
    TableUpsertMetadataManager tableUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager upsertMetadataManager = tableUpsertMetadataManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      segment.index(upsertRow("pk-1", "first", 10L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0));
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward())) {
          throw new RuntimeException("ooo upsert physical write failed");
        }
      };
      expectThrows(Exception.class, () -> segment.index(upsertRow("pk-1", "second", 20L), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 1, "failed in-order update must not publish a new doc");
      assertFalse(segment.canAddMore(), "unrecoverable upsert write must terminalize the segment");
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0),
          "previous published location must stay valid when dropOutOfOrderRecord is enabled");
      assertFalse(segment.getValidDocIds().getMutableRoaringBitmap().contains(1));
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(STRING_COL), "first");
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testDroppedOooUpsertStillMetersOutOfOrder()
      throws Exception {
    ServerMetrics.deregister();
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    assertTrue(ServerMetrics.register(serverMetrics));
    Schema schema = upsertSchema();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .build();
    TableUpsertMetadataManager tableUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager upsertMetadataManager = tableUpsertMetadataManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      segment.index(upsertRow("pk-1", "first", 20L), METADATA);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
      segment.index(upsertRow("pk-1", "ooo", 10L), METADATA);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.SKIPPED, "a dropped out-of-order row is a skip");
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0));
      verify(serverMetrics, atLeastOnce()).addMeteredTableValue(eq(TABLE_NAME + "_REALTIME"),
          eq(ServerMeter.UPSERT_OUT_OF_ORDER), eq(1L));
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
      ServerMetrics.deregister();
    }
  }

  /// The drop decision comes from an unlocked peek. If the key's segment goes away before the drop is recorded, the
  /// dropped row must not claim the doc id it never wrote; the next row lands in that doc.
  @Test
  public void testDroppedOooUpsertDoesNotClaimUnwrittenDocWhenKeyIsRemoved()
      throws Exception {
    Schema schema = upsertSchema();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .build();
    UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(tableConfig)
        .setSchema(schema)
        .setTableDataManager(mock(TableDataManager.class))
        .setPrimaryKeyColumns(List.of(PK_COL))
        .setComparisonColumns(List.of(TIME_COL))
        .setDropOutOfOrderRecord(true)
        .build();
    AtomicReference<MutableSegmentImpl> removeOnNextPeek = new AtomicReference<>();
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(TABLE_NAME + "_REALTIME", 0, upsertContext) {
          @Override
          public boolean supportsOutOfOrderRecordCheck() {
            return true;
          }

          @Override
          public boolean isOutOfOrderRecord(RecordInfo recordInfo) {
            boolean outOfOrder = super.isOutOfOrderRecord(recordInfo);
            // Stands in for the Helix thread taking the key's segment offline right after the peek.
            MutableSegmentImpl segmentToRemove = removeOnNextPeek.getAndSet(null);
            if (segmentToRemove != null) {
              removeSegment(segmentToRemove);
            }
            return outOfOrder;
          }
        };
    MutableSegmentImpl oldSegment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      oldSegment.index(upsertRow("A", "a5", 5L), METADATA);
      assertTrue(oldSegment.getValidDocIds().getMutableRoaringBitmap().contains(0));

      removeOnNextPeek.set(oldSegment);
      segment.index(upsertRow("A", "a3", 3L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().isEmpty());

      segment.index(upsertRow("B", "b7", 7L), METADATA);
      segment.index(upsertRow("A", "a6", 6L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 2);
      assertEquals(segment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 1});
      GenericRow reuse = new GenericRow();
      assertEquals(segment.getRecord(0, reuse).getValue(PK_COL), "B");
      assertEquals(reuse.getValue(STRING_COL), "b7");
      reuse.clear();
      assertEquals(segment.getRecord(1, reuse).getValue(PK_COL), "A");
      assertEquals(reuse.getValue(STRING_COL), "a6");
    } finally {
      segment.destroy();
      oldSegment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  /// The consistent-deletes manager counts the segments that hold each key, so TTL cleanup keeps a tombstone while an
  /// older row for its key still exists. The order precheck runs without the key's lock: if a newer tombstone loads
  /// right after it, the row is still written and reaches addRecord() out of order, and its segment must be counted.
  @Test
  public void testRacingTombstoneKeepsConsistentDeletesSegmentCount()
      throws Exception {
    String deleteColumn = "deleted";
    Schema schema = upsertSchema();
    schema.addField(new DimensionFieldSpec(deleteColumn, DataType.BOOLEAN, true));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .build();
    UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(tableConfig)
        .setSchema(schema)
        .setTableDataManager(mock(TableDataManager.class))
        .setPrimaryKeyColumns(List.of(PK_COL))
        .setComparisonColumns(List.of(TIME_COL))
        .setDeleteRecordColumn(deleteColumn)
        .setDeletedKeysTTL(20)
        .setEnableDeletedKeysCompactionConsistency(true)
        .setDropOutOfOrderRecord(true)
        .build();
    AtomicReference<GenericRow> tombstoneOnNextPeek = new AtomicReference<>();
    AtomicReference<MutableSegmentImpl> tombstoneSegmentRef = new AtomicReference<>();
    ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes(TABLE_NAME + "_REALTIME", 0,
            upsertContext) {
          @Override
          public boolean supportsOutOfOrderRecordCheck() {
            // The built-in class opts in only for its exact type; keep the same precheck order here.
            return true;
          }

          @Override
          public boolean isOutOfOrderRecord(RecordInfo recordInfo) {
            boolean outOfOrder = super.isOutOfOrderRecord(recordInfo);
            // Stands in for a newer tombstone loading in another segment right after the unlocked peek.
            GenericRow tombstone = tombstoneOnNextPeek.getAndSet(null);
            if (tombstone != null) {
              try {
                tombstoneSegmentRef.get().index(tombstone, METADATA);
              } catch (IOException e) {
                throw new UncheckedIOException(e);
              }
            }
            return outOfOrder;
          }
        };
    MutableSegmentImpl tombstoneSegment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    tombstoneSegmentRef.set(tombstoneSegment);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, upsertMetadataManager, null);
    try {
      GenericRow tombstone = upsertRow("A", "tombstone", 10L);
      tombstone.putValue(deleteColumn, 1);
      tombstoneOnNextPeek.set(tombstone);
      GenericRow older = upsertRow("A", "a5", 5L);
      older.putValue(deleteColumn, 0);
      segment.index(older, METADATA);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().isEmpty());
      assertTrue(tombstoneSegment.getValidDocIds().getMutableRoaringBitmap().contains(0));

      // Move the largest seen comparison value past the tombstone's TTL.
      GenericRow later = upsertRow("B", "b100", 100L);
      later.putValue(deleteColumn, 0);
      segment.index(later, METADATA);
      upsertMetadataManager.removeExpiredPrimaryKeys();
      assertTrue(tombstoneSegment.getValidDocIds().getMutableRoaringBitmap().contains(0),
          "the tombstone must outlive the older row for its key");
    } finally {
      segment.destroy();
      tombstoneSegment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testPartialUpsertPublishesRepairedRowBeforeMetadata()
      throws Exception {
    Schema schema = upsertSchema();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    upsertConfig.setPartialUpsertStrategies(Map.of(STRING_COL, UpsertConfig.Strategy.OVERWRITE));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .build();
    TableUpsertMetadataManager tableUpsertMetadataManager =
        TableUpsertMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema,
            mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager upsertMetadataManager = tableUpsertMetadataManager.getOrCreatePartitionManager(0);
    // STRING_COL is raw: a repaired first-seen dictionary value would make the segment terminal instead.
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(STRING_COL), Set.of(), Set.of(), Map.of(),
            Map.of(), false, null, true, TIME_COL, upsertMetadataManager, null, mock(ServerMetrics.class), true);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && "sf".equals(value)) {
          throw new RuntimeException("partial upsert forward failure");
        }
      };
      segment.index(upsertRow("pk-1", "sf", 10L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 1);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().contains(0));
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(STRING_COL),
          FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_STRING);
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testDedupDoesNotPublishPartialRow()
      throws Exception {
    Schema schema = upsertSchema();
    DedupConfig dedupConfig = new DedupConfig();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setDedupConfig(dedupConfig)
        .build();
    File tmpDir = new File(FileUtils.getTempDirectory(), "IndexingFailureDedup-" + System.nanoTime());
    FileUtils.forceMkdir(tmpDir);
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getTableDataDir()).thenReturn(tmpDir);
    TableDedupMetadataManager tableDedupMetadataManager =
        TableDedupMetadataManagerFactory.create(new PinotConfiguration(), tableConfig, schema, tableDataManager, null);
    PartitionDedupMetadataManager dedupMetadataManager = tableDedupMetadataManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, null, dedupMetadataManager);
    MutableSegmentImpl retrySegment = null;
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (STRING_COL.equals(column) && indexType.equals(StandardIndexes.forward())) {
          throw new RuntimeException("dedup physical write failed");
        }
      };
      expectThrows(Exception.class, () -> segment.index(upsertRow("pk-1", "sf", 10L), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertFalse(segment.canAddMore());
      assertEquals(dedupMetadataManager.getNumPrimaryKeys(), 0, "failed write must not claim the primary key");

      retrySegment =
          MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, null, dedupMetadataManager);
      retrySegment.index(upsertRow("pk-1", "sf", 10L), METADATA);
      assertEquals(retrySegment.getNumDocsIndexed(), 1, "retry must not be dropped after an unpublished failed write");
      assertEquals(dedupMetadataManager.getNumPrimaryKeys(), 1);
    } finally {
      segment.destroy();
      if (retrySegment != null) {
        retrySegment.destroy();
      }
      dedupMetadataManager.stop();
      dedupMetadataManager.close();
      FileUtils.deleteQuietly(tmpDir);
    }
  }

  @Test
  public void testSealAndReopenAfterRepairedRow()
      throws Exception {
    ServerMetrics.register(mock(ServerMetrics.class));
    File tmpDir = new File(FileUtils.getTempDirectory(), "IndexingFailureSealTest-" + System.nanoTime());
    FileUtils.forceMkdir(tmpDir);
    Schema schema = jsonSealSchema();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL)
        .setInvertedIndexColumns(List.of(INT_COL, STRING_COL))
        .setJsonIndexConfigs(Map.of(JSON_COL, new JsonIndexConfig()))
        .build();
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(INT_COL, STRING_COL), Map.of(JSON_COL, new JsonIndexConfig()), mock(ServerMetrics.class), true);
    ImmutableSegment immutableSegment = null;
    try {
      // The first row puts 7 in the dictionary, so the repaired row leaves no unreferenced dictionary value.
      segment.index(goodRowWithTime(7, "ok", 1000L), METADATA);
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (INT_COL.equals(column) && indexType.equals(StandardIndexes.forward()) && Integer.valueOf(7).equals(value)) {
          throw new RuntimeException("injected forward failure before seal");
        }
      };
      segment.index(goodRowWithTime(7, "repaired", 2000L), METADATA);
      segment._indexWriteInterceptor = null;
      segment.index(goodRowWithTime(3, "later", 3000L), METADATA);
      assertEquals(segment.getNumDocsIndexed(), 3);

      immutableSegment = sealAndLoad(segment, schema, tableConfig, new File(tmpDir, "output"));
      assertEquals(immutableSegment.getSegmentMetadata().getTotalDocs(), 3);
      for (int docId = 0; docId < 3; docId++) {
        GenericRow sealed = immutableSegment.getRecord(docId, new GenericRow());
        assertNotNull(sealed.getValue(INT_COL));
        assertNotNull(sealed.getValue(STRING_COL));
        assertNotNull(sealed.getValue(JSON_COL));
        assertNotNull(sealed.getValue(TIME_COL));
      }
      GenericRow repaired = immutableSegment.getRecord(1, new GenericRow());
      assertEquals(repaired.getValue(INT_COL), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_INT);
      assertEquals(repaired.getValue(STRING_COL), "repaired");

      // Representative query: inverted lookup plus a forward-index scan of every column.
      // Unequal column lengths throw IndexOutOfBoundsException here (issue #16316).
      Dictionary stringDict = immutableSegment.getDataSource(STRING_COL).getDictionary();
      int laterDictId = stringDict.indexOf("later");
      assertTrue(laterDictId >= 0);
      ImmutableRoaringBitmap laterDocs = invertedDocIds(immutableSegment.getDataSource(STRING_COL), laterDictId);
      assertTrue(laterDocs.contains(2));
      assertEquals(laterDocs.getCardinality(), 1);
      for (String column : List.of(INT_COL, STRING_COL, JSON_COL, TIME_COL)) {
        DataSource dataSource = immutableSegment.getDataSource(column);
        @SuppressWarnings("unchecked")
        ForwardIndexReader<ForwardIndexReaderContext> forward =
            (ForwardIndexReader<ForwardIndexReaderContext>) dataSource.getForwardIndex();
        Dictionary dictionary = dataSource.getDictionary();
        ForwardIndexReaderContext context = forward.createContext();
        try {
          for (int docId = 0; docId < 3; docId++) {
            if (forward.isDictionaryEncoded()) {
              int dictId = forward.getDictId(docId, context);
              assertTrue(dictId >= 0 && dictId < dictionary.length());
              assertNotNull(dictionary.get(dictId));
            } else {
              switch (forward.getStoredType()) {
                case INT:
                  forward.getInt(docId, context);
                  break;
                case LONG:
                  forward.getLong(docId, context);
                  break;
                case STRING:
                  assertNotNull(forward.getString(docId, context));
                  break;
                default:
                  fail("Unexpected stored type for column " + column + ": " + forward.getStoredType());
                  break;
              }
            }
          }
        } finally {
          if (context != null) {
            context.close();
          }
        }
      }
    } finally {
      if (immutableSegment != null) {
        immutableSegment.destroy();
      }
      segment.destroy();
      FileUtils.deleteQuietly(tmpDir);
    }
  }

  @Test
  public void testRepairedUpsertRowKeepsMetadataAfterSealing()
      throws Exception {
    String deleteColumn = "deleted";
    Schema schema = upsertSchema();
    schema.addField(new DimensionFieldSpec(deleteColumn, DataType.BOOLEAN, true));
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(deleteColumn);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setUpsertConfig(upsertConfig).setNullHandlingEnabled(true)
        .setNoDictionaryColumns(List.of(STRING_COL)).build();
    UpsertContext context = new UpsertContext.Builder().setTableConfig(tableConfig).setSchema(schema)
        .setTableDataManager(mock(TableDataManager.class)).setPrimaryKeyColumns(List.of(PK_COL))
        .setComparisonColumns(List.of(TIME_COL)).setDeleteRecordColumn(deleteColumn).build();
    File outputDir = new File(FileUtils.getTempDirectory(), "IndexingFailureUpsertSealTest-" + System.nanoTime());
    PartitionUpsertMetadataManager liveManager =
        new ConcurrentMapPartitionUpsertMetadataManager(tableConfig.getTableName(), 0, context);
    PartitionUpsertMetadataManager rebuiltManager =
        new ConcurrentMapPartitionUpsertMetadataManager(tableConfig.getTableName(), 0, context);
    // STRING_COL is raw: a repaired first-seen dictionary value would make the segment terminal instead.
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(STRING_COL),
        Set.of(), Set.of(), Map.of(), Map.of(), false, null, true, TIME_COL, liveManager, null,
        mock(ServerMetrics.class), true);
    ImmutableSegment sealed = null;
    try {
      GenericRow first = upsertRow("A", "original value", 1000L);
      first.putValue(deleteColumn, 0);
      segment.index(first, METADATA);
      MutableSegmentImplTestUtils.failNextForwardIndexWrite(segment, STRING_COL);
      GenericRow repaired = upsertRow("A", "repaired value", 2000L);
      repaired.putValue(deleteColumn, 0);
      segment.index(repaired, METADATA);
      GenericRow deleted = upsertRow("B", "deleted value", 3000L);
      deleted.putValue(deleteColumn, 1);
      segment.index(deleted, METADATA);
      assertEquals(segment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{1, 2});
      assertEquals(segment.getQueryableDocIds().getMutableRoaringBitmap().toArray(), new int[]{1});

      sealed = sealAndLoad(segment, schema, tableConfig, outputDir);
      rebuiltManager.addSegment(sealed);
      assertEquals(sealed.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{1, 2});
      assertEquals(sealed.getQueryableDocIds().getMutableRoaringBitmap().toArray(), new int[]{1});
      GenericRow queryable = sealed.getRecord(1, new GenericRow());
      assertEquals(queryable.getValue(PK_COL), "A");
      assertEquals(queryable.getValue(TIME_COL), 2000L);
      assertEquals(queryable.getValue(STRING_COL), schema.getFieldSpecFor(STRING_COL).getDefaultNullValue());
    } finally {
      if (sealed != null) {
        sealed.destroy();
      }
      segment.destroy();
      liveManager.stop();
      liveManager.close();
      rebuiltManager.stop();
      rebuiltManager.close();
      FileUtils.deleteQuietly(outputDir);
    }
  }

  @Test
  public void testLegacyDedupManagerStillDropsDuplicates()
      throws Exception {
    LegacyDedupMetadataManager manager = new LegacyDedupMetadataManager();
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(upsertSchema(), true, TIME_COL, null, manager);
    try {
      segment.index(upsertRow("A", "first", 10L), METADATA);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
      segment.index(upsertRow("A", "duplicate", 20L), METADATA);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.SKIPPED, "a duplicate is a deliberate skip");
      assertEquals(segment.getNumDocsIndexed(), 1, "legacy duplicate result must be honored before publication");
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(STRING_COL), "first");
      assertEquals(manager.getNumPrimaryKeys(), 1);
    } finally {
      segment.destroy();
    }
  }

  @DataProvider
  public Object[][] booleanValues() {
    return new Object[][]{{true}, {false}};
  }

  @Test(dataProvider = "booleanValues")
  public void testDedupClaimFailureDoesNotPublishCompletedRow(boolean becameDuplicate)
      throws Exception {
    DedupContext context = mock(DedupContext.class);
    when(context.getPrimaryKeyColumns()).thenReturn(List.of(PK_COL));
    PartitionDedupMetadataManager manager = mock(PartitionDedupMetadataManager.class);
    when(manager.getContext()).thenReturn(context);
    when(manager.supportsRecordPresenceCheck()).thenReturn(true);
    RuntimeException failure = new RuntimeException("dedup claim failed after the physical write");
    if (becameDuplicate) {
      when(manager.checkRecordPresentOrUpdate(any(), any())).thenReturn(true);
    } else {
      when(manager.checkRecordPresentOrUpdate(any(), any())).thenThrow(failure);
    }
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(upsertSchema(), true, TIME_COL, null, manager);
    try {
      RuntimeException thrown = expectThrows(RuntimeException.class,
          () -> segment.index(upsertRow("A", "unpublished", 10L), METADATA));
      if (becameDuplicate) {
        assertEquals(thrown.getMessage(), "Dedup key became present during row indexing");
      } else {
        assertSame(thrown, failure);
      }
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
      assertTrue(segment.hasUnrecoverableIndexingFailure());
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testUpsertClaimFailureAfterPhysicalWriteIsTerminal()
      throws Exception {
    Schema schema = upsertSchema();
    PartitionUpsertMetadataManager manager = mockUpsertManager(schema, false, null);
    RuntimeException failure = new RuntimeException("upsert claim failed after the physical write");
    when(manager.addRecord(any(), any())).thenAnswer(invocation -> {
      MutableSegmentImpl segment = invocation.getArgument(0);
      assertEquals(segment.getNumDocsIndexed(), 1, "doc count must precede the bitmap update");
      throw failure;
    });
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, manager, null);
    try {
      assertSame(expectThrows(RuntimeException.class, () -> segment.index(upsertRow("A", "a", 10L), METADATA)),
          failure);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
      assertTrue(segment.hasUnrecoverableIndexingFailure());
    } finally {
      segment.destroy();
    }
  }

  @Test(dataProvider = "booleanValues")
  public void testLegacyUpsertManagerStillControlsOutOfOrderDropAndMark(boolean dropOutOfOrder)
      throws Exception {
    String outOfOrderColumn = "outOfOrder";
    Schema schema = upsertSchema();
    schema.addField(new DimensionFieldSpec(outOfOrderColumn, DataType.BOOLEAN, true));
    PartitionUpsertMetadataManager manager = mockUpsertManager(schema, dropOutOfOrder, outOfOrderColumn);
    when(manager.addRecord(any(), any())).thenReturn(true, false, true);
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, manager, null);
    try {
      GenericRow newer = upsertRow("A", "a10", 10L);
      newer.putDefaultNullValue(outOfOrderColumn, 0);
      segment.index(newer, METADATA);
      GenericRow older = upsertRow("A", "a5", 5L);
      older.putDefaultNullValue(outOfOrderColumn, 0);
      segment.index(older, METADATA);

      int expectedDocs = dropOutOfOrder ? 1 : 2;
      assertEquals(segment.getNumDocsIndexed(), expectedDocs);
      assertEquals(segment.getRecord(0, new GenericRow()).getValue(outOfOrderColumn), 0);
      if (!dropOutOfOrder) {
        GenericRow marked = segment.getRecord(1, new GenericRow());
        assertEquals(marked.getValue(outOfOrderColumn), 1);
        assertFalse(marked.isNullValue(outOfOrderColumn));
      }

      // The legacy contract calls addRecord() first. A failure after that call must prevent both publication of
      // the broken row and subsequent writes to its doc id, even though the plugin cannot roll back its claim.
      MutableSegmentImplTestUtils.failNextForwardIndexWrite(segment, PK_COL);
      expectThrows(IllegalStateException.class, () -> segment.index(upsertRow("B", "b20", 20L), METADATA));
      verify(manager, times(3)).addRecord(any(), any());
      assertEquals(segment.getNumDocsIndexed(), expectedDocs);
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
      assertTrue(segment.hasUnrecoverableIndexingFailure());
      expectThrows(IllegalStateException.class, () -> segment.index(upsertRow("C", "c30", 30L), METADATA));
      verify(manager, times(3)).addRecord(any(), any());
    } finally {
      segment.destroy();
    }
  }

  private static PartitionUpsertMetadataManager mockUpsertManager(Schema schema, boolean dropOutOfOrder,
      @Nullable String outOfOrderColumn) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).build();
    UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(tableConfig).setSchema(schema)
        .setTableDataManager(mock(TableDataManager.class)).setPrimaryKeyColumns(List.of(PK_COL))
        .setComparisonColumns(List.of(TIME_COL)).setDropOutOfOrderRecord(dropOutOfOrder)
        .setOutOfOrderRecordColumn(outOfOrderColumn).build();
    PartitionUpsertMetadataManager manager = mock(PartitionUpsertMetadataManager.class);
    when(manager.getContext()).thenReturn(upsertContext);
    when(manager.isAcceptingRecords()).thenReturn(true);
    when(manager.updateRecord(any(), any())).thenAnswer(invocation -> invocation.getArgument(0));
    return manager;
  }

  @DataProvider
  public Object[][] metadataFields() {
    return new Object[][]{{PK_COL, false}, {TIME_COL, false}, {"deleted", false},
        {PK_COL, true}, {TIME_COL, true}, {"deleted", true}};
  }

  @Test(dataProvider = "metadataFields")
  public void testUpsertMetadataFieldForwardFailureDoesNotPublish(String failedColumn, boolean raw)
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(PK_COL, DataType.STRING)
        .addSingleValueDimension("deleted", DataType.BOOLEAN)
        .addDateTime(TIME_COL, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of(PK_COL)).build();
    UpsertConfig config = new UpsertConfig(UpsertConfig.Mode.FULL);
    config.setDeleteRecordColumn("deleted");
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setUpsertConfig(config).setNullHandlingEnabled(true).build();
    TableUpsertMetadataManager tableManager = TableUpsertMetadataManagerFactory.create(new PinotConfiguration(),
        tableConfig, schema, mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager manager = tableManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema,
        raw ? Set.of(failedColumn) : Set.of(), Set.of(), Set.of(), Map.of(), Map.of(), false, null, true,
        TIME_COL, manager, null, mock(ServerMetrics.class), true);
    MutableSegmentImpl retry = null;
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (failedColumn.equals(column) && indexType.equals(StandardIndexes.forward())
            && !value.equals(schema.getFieldSpecFor(column).getDefaultNullValue())) {
          throw new RuntimeException("metadata field forward failure");
        }
      };
      GenericRow bad = new GenericRow();
      bad.putValue(PK_COL, "A");
      bad.putValue(TIME_COL, 20L);
      bad.putValue("deleted", 1);
      Exception failure = expectThrows(Exception.class, () -> segment.index(bad, METADATA));
      assertEquals(failure.getMessage(), "metadata field forward failure");
      assertEquals(segment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().isEmpty());
      assertFalse(segment.canAddMore(), "metadata fields cannot be repaired under an original metadata claim");
      retry = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, manager, null);
      GenericRow good = new GenericRow();
      good.putValue(PK_COL, "A");
      good.putValue(TIME_COL, 10L);
      good.putValue("deleted", 0);
      retry.index(good, METADATA);
      assertTrue(retry.getValidDocIds().getMutableRoaringBitmap().contains(0));
      assertTrue(retry.getQueryableDocIds().getMutableRoaringBitmap().contains(0));
      assertEquals(retry.getRecord(0, new GenericRow()).getValue(TIME_COL), 10L);
    } finally {
      if (retry != null) {
        retry.destroy();
      }
      segment.destroy();
      manager.stop();
      manager.close();
    }
  }

  @Test
  public void testUpsertComparisonDictionaryFailureDoesNotClaimOriginalVersion()
      throws Exception {
    Schema schema = upsertSchema();
    UpsertConfig config = new UpsertConfig(UpsertConfig.Mode.FULL);
    config.setDropOutOfOrderRecord(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setUpsertConfig(config).setNullHandlingEnabled(true).build();
    TableUpsertMetadataManager tableManager = TableUpsertMetadataManagerFactory.create(new PinotConfiguration(),
        tableConfig, schema, mock(TableDataManager.class), null);
    PartitionUpsertMetadataManager manager = tableManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(), Map.of(), Map.of(), false, null, true, TIME_COL, manager, null, mock(ServerMetrics.class), true);
    MutableSegmentImpl retry = null;
    try {
      GenericRow bad = upsertRow("A", "bad version", 20L);
      bad.putValue(TIME_COL, "20");
      expectThrows(Exception.class, () -> segment.index(bad, METADATA));
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().isEmpty());
      assertFalse(segment.canAddMore());
      retry = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, true, TIME_COL, manager, null);
      retry.index(upsertRow("A", "lower valid version", 10L), METADATA);
      assertEquals(retry.getNumDocsIndexed(), 1);
      assertTrue(retry.getValidDocIds().getMutableRoaringBitmap().contains(0));
    } finally {
      if (retry != null) {
        retry.destroy();
      }
      segment.destroy();
      manager.stop();
      manager.close();
    }
  }

  @DataProvider
  public Object[][] dedupMetadataFields() {
    return new Object[][]{{PK_COL}, {TIME_COL}};
  }

  @Test(dataProvider = "dedupMetadataFields")
  public void testDedupMetadataForwardFailureDoesNotClaimSubstitutedKey(String failedColumn)
      throws Exception {
    Schema schema = upsertSchema();
    DedupConfig config = new DedupConfig();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COL).setDedupConfig(config).build();
    config.setMetadataTTL(20);
    config.setDedupTimeColumn(TIME_COL);
    File tmpDir = new File(FileUtils.getTempDirectory(), "dedup-key-failure-" + System.nanoTime());
    FileUtils.forceMkdir(tmpDir);
    TableDataManager dataManager = mock(TableDataManager.class);
    when(dataManager.getTableDataDir()).thenReturn(tmpDir);
    TableDedupMetadataManager tableManager = TableDedupMetadataManagerFactory.create(new PinotConfiguration(),
        tableConfig, schema, dataManager, null);
    PartitionDedupMetadataManager manager = tableManager.getOrCreatePartitionManager(0);
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(), Map.of(), Map.of(), false, null, false, TIME_COL, null, manager, mock(ServerMetrics.class), true);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (failedColumn.equals(column) && indexType.equals(StandardIndexes.forward())
            && !value.equals(schema.getFieldSpecFor(column).getDefaultNullValue())) {
          throw new RuntimeException("dedup key forward failure");
        }
      };
      expectThrows(Exception.class, () -> segment.index(upsertRow("A", "value", 20L), METADATA));
      assertEquals(segment.getNumDocsIndexed(), 0);
      assertEquals(manager.getNumPrimaryKeys(), 0);
      assertFalse(segment.canAddMore());
    } finally {
      segment.destroy();
      manager.stop();
      manager.close();
      FileUtils.deleteQuietly(tmpDir);
    }
  }

  @Test
  public void testPartitionColumnForwardFailureDoesNotPublishMismatchedMetadata()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(INT_COL, DataType.INT).build();
    PartitionFunction function = new ModuloPartitionFunction(3, null);
    int originalPartition = function.getPartition("42");
    assertFalse(originalPartition == function.getPartition(Integer.toString(Integer.MIN_VALUE)));
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, INT_COL,
        function, originalPartition, false);
    try {
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (indexType.equals(StandardIndexes.forward()) && Integer.valueOf(42).equals(value)) {
          throw new RuntimeException("partition column forward failure");
        }
      };
      GenericRow row = new GenericRow();
      row.putValue(INT_COL, 42);
      expectThrows(Exception.class, () -> segment.index(row, METADATA));
      assertEquals(segment.getNumDocsIndexed(), 0,
          "a substituted partition value must not be published with partitions from the original value");
      assertFalse(segment.canAddMore());
      assertEquals(segment.getDataSource(INT_COL).getDataSourceMetadata().getPartitions(), Set.of(originalPartition));
    } finally {
      segment.destroy();
    }
  }

  @DataProvider
  public Object[][] fallbackDictionaryBounds() {
    return new Object[][]{{false, Integer.MIN_VALUE}, {true, Integer.MIN_VALUE}, {false, 42}, {true, 42},
        {false, 100}, {true, 100}};
  }

  @Test(dataProvider = "fallbackDictionaryBounds")
  public void testForwardFallbackRefreshesDictionaryBounds(boolean multiValue, int defaultValue)
      throws Exception {
    Schema.SchemaBuilder builder = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME);
    Schema schema = (multiValue ? builder.addMultiValueDimension(INT_COL, DataType.INT, defaultValue)
        : builder.addSingleValueDimension(INT_COL, DataType.INT, defaultValue)).build();
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
        Set.of(), false, false, true);
    try {
      GenericRow row = new GenericRow();
      row.putValue(INT_COL, multiValue ? new Object[]{42, 43} : 42);
      // Seed the values first: repairing values this row added to the dictionary would make the segment terminal.
      segment.index(row, METADATA);
      AtomicBoolean failOnce = new AtomicBoolean(true);
      segment._indexWriteInterceptor = (column, indexType, value, docId) -> {
        if (indexType.equals(StandardIndexes.forward()) && failOnce.getAndSet(false)) {
          throw new RuntimeException("forward failure before fallback dictionary insertion");
        }
      };
      segment.index(row, METADATA);
      assertEquals(segment.getNumDocsIndexed(), 2);
      assertEquals(segment.getDataSource(INT_COL).getDataSourceMetadata().getMinValue(), Math.min(42, defaultValue));
      assertEquals(segment.getDataSource(INT_COL).getDataSourceMetadata().getMaxValue(),
          Math.max(multiValue ? 43 : 42, defaultValue));
      assertEquals(segment.getDataSource(INT_COL).getDictionary().getIntValue(
          segment.getDataSource(INT_COL).getDictionary().indexOf(defaultValue)), defaultValue);
    } finally {
      segment.destroy();
    }
  }

  /// Simulates a single-writer plugin compiled against the original dedup interface.
  private static final class LegacyDedupMetadataManager implements PartitionDedupMetadataManager {
    private final Set<PrimaryKey> _keys = new HashSet<>();
    private final DedupContext _context = mock(DedupContext.class);

    private LegacyDedupMetadataManager() {
      when(_context.getPrimaryKeyColumns()).thenReturn(List.of(PK_COL));
    }

    @Override
    public DedupContext getContext() {
      return _context;
    }

    @Override
    public boolean checkRecordPresentOrUpdate(DedupRecordInfo info, IndexSegment segment) {
      return !_keys.add(info.getPrimaryKey());
    }

    @Override
    public long getNumPrimaryKeys() {
      return _keys.size();
    }

    @Override
    public void addSegment(IndexSegment segment) {
    }

    @Override
    public void preloadSegments(IndexLoadingConfig config) {
    }

    @Override
    public boolean isPreloading() {
      return false;
    }

    @Override
    public void preloadSegment(ImmutableSegment segment) {
    }

    @Override
    public void removeSegment(IndexSegment segment) {
    }

    @Override
    public void removeExpiredPrimaryKeys() {
    }

    @Override
    public void stop() {
    }

    @Override
    public void close() {
    }
  }

  private static Schema defaultSchema() {
    return new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addSingleValueDimension(JSON_COL, FieldSpec.DataType.JSON)
        .setSchemaName(TABLE_NAME)
        .build();
  }

  private static Schema upsertSchema() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(PK_COL, FieldSpec.DataType.STRING)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addDateTime(TIME_COL, FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of(PK_COL))
        .build();
  }

  private static GenericRow goodRow(int intValue, String stringValue) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, intValue);
    row.putValue(STRING_COL, stringValue);
    row.putValue(JSON_COL, "{\"valid\": \"json\"}");
    return row;
  }

  private static GenericRow goodRowWithTime(int intValue, String stringValue, long ts) {
    GenericRow row = goodRow(intValue, stringValue);
    row.putValue(TIME_COL, ts);
    return row;
  }

  private static GenericRow badDictionaryRow() {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, "not-an-int");
    row.putValue(STRING_COL, "a");
    row.putValue(JSON_COL, "{\"valid\": \"json\"}");
    return row;
  }

  private static GenericRow badJsonRow() {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 7);
    row.putValue(STRING_COL, "bad-json-row");
    row.putValue(JSON_COL, "{\"truncatedJson...");
    return row;
  }

  private static GenericRow badJsonRowWithTime(long ts) {
    GenericRow row = badJsonRow();
    row.putValue(TIME_COL, ts);
    return row;
  }

  private static GenericRow nullStringRow(String jsonValue) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 1);
    row.putValue(STRING_COL, null);
    row.addNullValueField(STRING_COL);
    row.putValue(JSON_COL, jsonValue);
    return row;
  }

  private static GenericRow badDimensionRow(String badValue, long metricValue) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, badValue);
    row.putValue(METRIC_COL, metricValue);
    return row;
  }

  private static GenericRow upsertRow(String pk, String city, long ts) {
    GenericRow row = new GenericRow();
    row.putValue(PK_COL, pk);
    row.putValue(STRING_COL, city);
    row.putValue(TIME_COL, ts);
    return row;
  }

  /// Seals the consuming segment with the production converter, then loads the result.
  private static ImmutableSegment sealAndLoad(MutableSegmentImpl segment, Schema schema, TableConfig tableConfig,
      File outputDir)
      throws Exception {
    SegmentZKPropsConfig zkProps = new SegmentZKPropsConfig();
    zkProps.setStartOffset("1");
    zkProps.setEndOffset(Integer.toString(segment.getNumDocsIndexed() + 1));
    String segmentName = "testTable__0__0__155555";
    new RealtimeSegmentConverter(segment, zkProps, outputDir.getAbsolutePath(), schema, tableConfig.getTableName(),
        tableConfig, segmentName, true).build(SegmentVersion.v3);
    return ImmutableSegmentLoader.load(new File(outputDir, segmentName), ReadMode.mmap);
  }

  /// Mutable inverted indexes return a generic doc-id container; realtime tests need the roaring bitmap.
  @SuppressWarnings("unchecked")
  private static ImmutableRoaringBitmap invertedDocIds(DataSource dataSource, int dictId) {
    return (ImmutableRoaringBitmap) dataSource.getInvertedIndex()
        .getDocIds(dictId, dataSource.getDataSourceMetadata().getNumDocs());
  }

  private static boolean waitForTextMatch(MutableSegmentImpl segment, String column, String query)
      throws InterruptedException {
    long deadlineMs = System.currentTimeMillis() + 2000;
    while (System.currentTimeMillis() < deadlineMs) {
      if (segment.getMultiColumnTextIndex().getDocIds(column, query, segment.getNumDocsIndexed()).contains(0)) {
        return true;
      }
      Thread.sleep(20);
    }
    return false;
  }

  /// Lucene rejects a document for a term longer than it allows or a non-transient analyzer failure, and the text
  /// index then holds a document without text in its place. So the row is published in both modes, and the doc ids of
  /// the rows after it stay aligned.
  @Test(dataProvider = "booleanValues")
  public void testMultiColumnTextIndexingFailures(boolean continueOnError)
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension(TEXT_COL, FieldSpec.DataType.STRING)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setMultiColumnTextIndexConfig(TEXT_INDEX_CONFIG)
        .build();
    String segmentName = TABLE_NAME + "__0__0__20240601T1818Z";
    MutableSegmentImpl mutableSegment =
        createMultiColumnTextSegment(schema, tableConfig, segmentName, continueOnError);
    try {
      indexText(mutableSegment, "first");
      indexRejectedText(mutableSegment, REJECTED_TEXT, continueOnError);
      indexText(mutableSegment, "third");
      indexRejectedText(mutableSegment, UNANALYZABLE_TEXT, continueOnError);
      indexText(mutableSegment, "fifth");
      assertEquals(mutableSegment.getNumDocsIndexed(), 5);
      verify(_serverMetrics, times(2)).addMeteredTableValue(matches("-MULTI_COLUMN_TEXT-indexingError$"),
          eq(ServerMeter.INDEXING_FAILURES), eq(1L));

      MultiColumnTextIndexReader textIndex = mutableSegment.getDataSource(TEXT_COL).getMultiColumnTextIndex();
      ((MultiColumnRealtimeLuceneTextIndex) textIndex).getSearcherManager().maybeRefreshBlocking();
      assertEquals(textIndex.getSearchableDocCount(), 5);
      assertTextMatches(textIndex);

      File outputDir = new File(TEMP_DIR, "output");
      new RealtimeSegmentConverter(mutableSegment, new SegmentZKPropsConfig(), outputDir.getAbsolutePath(), schema,
          tableConfig.getTableName(), tableConfig, segmentName, false).build(SegmentVersion.v3);
      ImmutableSegment immutableSegment =
          ImmutableSegmentLoader.load(new File(outputDir, segmentName), new IndexLoadingConfig(tableConfig, schema));
      try {
        assertEquals(immutableSegment.getSegmentMetadata().getTotalDocs(), 5);
        assertTextMatches(immutableSegment.getDataSource(TEXT_COL).getMultiColumnTextIndex());
      } finally {
        immutableSegment.destroy();
      }
    } finally {
      mutableSegment.destroy();
      FileUtils.deleteQuietly(TEMP_DIR);
    }
  }

  /// Same as [#testMultiColumnTextIndexingFailures] for a single-column text index, which the sealed segment either
  /// rebuilds from the forward index or takes over from the consuming segment.
  @Test(dataProvider = "booleanValues")
  public void testRejectedTextDocumentSeals(boolean reuseMutableIndex)
      throws Exception {
    Schema schema = textSchema();
    TableConfig tableConfig = textTableConfig(reuseMutableIndex);
    for (boolean continueOnError : new boolean[]{true, false}) {
      String segmentName = TABLE_NAME + "__0__0__20240601T1818Z";
      MutableSegmentImpl mutableSegment = createTextSegment(schema, tableConfig, segmentName, continueOnError);
      try {
        indexText(mutableSegment, "first");
        indexRejectedText(mutableSegment, REJECTED_TEXT, continueOnError);
        indexText(mutableSegment, "third");
        indexRejectedText(mutableSegment, UNANALYZABLE_TEXT, continueOnError);
        indexText(mutableSegment, "fifth");
        assertEquals(mutableSegment.getNumDocsIndexed(), 5);
        verify(_serverMetrics, times(2)).addMeteredTableValue(matches("-TEXT-indexingError$"),
            eq(ServerMeter.INDEXING_FAILURES), eq(1L));
        reset(_serverMetrics);

        TextIndexReader textIndex = mutableSegment.getDataSource(TEXT_COL).getTextIndex();
        ((RealtimeLuceneTextIndex) textIndex).getSearcherManager().maybeRefreshBlocking();
        assertEquals(textIndex.getSearchableDocCount(), 5);
        assertTextMatches(textIndex);

        // Reusing the mutable index takes the segment name from this directory name, which the server sets the same way
        File outputDir = new File(TEMP_DIR, "tmp-" + segmentName + "-" + System.currentTimeMillis());
        new RealtimeSegmentConverter(mutableSegment, new SegmentZKPropsConfig(), outputDir.getAbsolutePath(), schema,
            tableConfig.getTableName(), tableConfig, segmentName, false).build(SegmentVersion.v3);
        ImmutableSegment immutableSegment =
            ImmutableSegmentLoader.load(new File(outputDir, segmentName), new IndexLoadingConfig(tableConfig, schema));
        try {
          assertEquals(immutableSegment.getSegmentMetadata().getTotalDocs(), 5);
          assertTextMatches(immutableSegment.getDataSource(TEXT_COL).getTextIndex());
          assertEquals(immutableSegment.getRecord(1, new GenericRow()).getValue(TEXT_COL), REJECTED_TEXT);
          assertEquals(immutableSegment.getRecord(3, new GenericRow()).getValue(TEXT_COL), UNANALYZABLE_TEXT);
        } finally {
          immutableSegment.destroy();
        }
      } finally {
        mutableSegment.destroy();
        FileUtils.deleteQuietly(TEMP_DIR);
      }
    }
  }

  /// Only a non-transient rejection is safe to seal. A transient analyzer failure (such as an I/O error) is rethrown
  /// by an immutable build, so the consuming segment leaves the row unpublished and becomes terminal.
  @Test(dataProvider = "booleanValues")
  public void testTransientTextAnalyzerFailureIsTerminal(boolean continueOnError)
      throws Exception {
    Schema schema = textSchema();
    TableConfig singleColConfig = textTableConfig(false);
    TableConfig multiColConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setMultiColumnTextIndexConfig(TEXT_INDEX_CONFIG)
        .build();
    for (String badValue : new String[]{"unreadable", "unclosable"}) {
      for (boolean multiColumn : new boolean[]{false, true}) {
        String segmentName = TABLE_NAME + "__0__0__20240601T1818Z";
        MutableSegmentImpl mutableSegment = multiColumn
            ? createMultiColumnTextSegment(schema, multiColConfig, segmentName, continueOnError)
            : createTextSegment(schema, singleColConfig, segmentName, continueOnError);
        try {
          indexText(mutableSegment, "first");
          RuntimeException e = expectThrows(RuntimeException.class, () -> indexText(mutableSegment, badValue));
          assertFalse(e instanceof RejectedTextDocumentException);
          if (!continueOnError) {
            assertTrue(ExceptionUtils.indexOfType(e, IOException.class) >= 0);
          }
          assertEquals(mutableSegment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
          assertTrue(mutableSegment.hasUnrecoverableIndexingFailure());
          assertEquals(mutableSegment.getNumDocsIndexed(), 1);
        } finally {
          mutableSegment.destroy();
          FileUtils.deleteQuietly(TEMP_DIR);
        }
      }
    }
  }

  /// Only a rejected document is known to have one in its place. After any other failure the text index may miss the
  /// row, which would shift the doc ids after it, so the row stays unpublished and the segment becomes terminal.
  @Test
  public void testTextIndexFailureIsTerminal()
      throws Exception {
    MutableSegmentImpl mutableSegment =
        createTextSegment(textSchema(), textTableConfig(false), TABLE_NAME + "__0__0__20240601T1818Z", true);
    try {
      indexText(mutableSegment, "first");
      MutableSegmentImplTestUtils.failNextIndexWrite(mutableSegment, TEXT_COL, StandardIndexes.text());
      expectThrows(RuntimeException.class, () -> indexText(mutableSegment, "second"));
      assertEquals(mutableSegment.getLastIndexingOutcome(), IndexingOutcome.REJECTED);
      assertTrue(mutableSegment.hasUnrecoverableIndexingFailure());
      assertEquals(mutableSegment.getNumDocsIndexed(), 1);
    } finally {
      mutableSegment.destroy();
      FileUtils.deleteQuietly(TEMP_DIR);
    }
  }

  private static void assertTextMatches(TextIndexReader textIndex) {
    assertEquals(textIndex.getDocIds("first", 5), ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(textIndex.getDocIds("third", 5), ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(textIndex.getNumMatchingDocs("third", null, 5), 1);
    assertEquals(textIndex.getDocIds("fifth", 5), ImmutableRoaringBitmap.bitmapOf(4));
    assertEquals(textIndex.getNumMatchingDocs("fifth", null, 5), 1);
  }

  private static void assertTextMatches(MultiColumnTextIndexReader textIndex) {
    assertEquals(textIndex.getDocIds(TEXT_COL, "first", (String) null, 5), ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(textIndex.getDocIds(TEXT_COL, "third", (String) null, 5), ImmutableRoaringBitmap.bitmapOf(2));
    assertEquals(textIndex.getNumMatchingDocs(TEXT_COL, "third", (String) null, 5), 1);
    assertEquals(textIndex.getDocIds(TEXT_COL, "fifth", (String) null, 5), ImmutableRoaringBitmap.bitmapOf(4));
    assertEquals(textIndex.getNumMatchingDocs(TEXT_COL, "fifth", (String) null, 5), 1);
  }

  @Test
  public void testJsonIndexUsesParsedCache()
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 0);
    row.putValue(STRING_COL, "a");
    row.putValue(JSON_COL, "not valid json");
    row.putParsedJsonValue(JSON_COL, JsonUtils.stringToJsonNode("{\"cached\":\"value\"}"));

    _mutableSegment.index(row, METADATA);

    assertEquals(_mutableSegment.getDataSource(JSON_COL).getJsonIndex().getMatchingDocIds("cached = 'value'", 1),
        ImmutableRoaringBitmap.bitmapOf(0));
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
  }

  @Test
  public void testJsonIndexUsesForwardValueForUnsupportedParsedCache()
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(INT_COL, 0);
    row.putValue(STRING_COL, "a");
    row.putValue(JSON_COL, "{\"forward\":\"value\"}");
    // A Float leaf cannot be flattened directly, so the index flattens the forward value instead.
    row.putParsedJsonValue(JSON_COL, Map.of("cached", 0.5f));

    _mutableSegment.index(row, METADATA);

    JsonIndexReader jsonIndex = _mutableSegment.getDataSource(JSON_COL).getJsonIndex();
    assertEquals(jsonIndex.getMatchingDocIds("forward = 'value'", 1), ImmutableRoaringBitmap.bitmapOf(0));
    assertEquals(jsonIndex.getMatchingDocIds("cached = '0.5'", 1), ImmutableRoaringBitmap.bitmapOf());
    verify(_serverMetrics, never()).addMeteredTableValue(matches("indexingError$"), eq(ServerMeter.INDEXING_FAILURES),
        anyLong());
  }

  private static Schema textSchema() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(TEXT_COL, FieldSpec.DataType.STRING)
        .build();
  }

  private static TableConfig textTableConfig(boolean reuseMutableIndex) {
    FieldConfig textFieldConfig = new FieldConfig.Builder(TEXT_COL).withEncodingType(FieldConfig.EncodingType.RAW)
        .withIndexTypes(List.of(FieldConfig.IndexType.TEXT))
        .withProperties(Map.of(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS, FailingAnalyzer.class.getName(),
            FieldConfig.TEXT_INDEX_LUCENE_REUSE_MUTABLE_INDEX, String.valueOf(reuseMutableIndex)))
        .build();
    return new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of(TEXT_COL)).setFieldConfigList(List.of(textFieldConfig)).build();
  }

  private MutableSegmentImpl createTextSegment(Schema schema, TableConfig tableConfig, String segmentName,
      boolean continueOnError) {
    return createTextSegment(new RealtimeSegmentConfig.Builder(tableConfig, schema), schema, tableConfig, segmentName,
        continueOnError);
  }

  private MutableSegmentImpl createMultiColumnTextSegment(Schema schema, TableConfig tableConfig, String segmentName,
      boolean continueOnError) {
    return createTextSegment(new RealtimeSegmentConfig.Builder().setTextIndexConfig(TEXT_INDEX_CONFIG), schema,
        tableConfig, segmentName, continueOnError);
  }

  private MutableSegmentImpl createTextSegment(RealtimeSegmentConfig.Builder configBuilder, Schema schema,
      TableConfig tableConfig, String segmentName, boolean continueOnError) {
    RealtimeSegmentStatsHistory statsHistory = mock(RealtimeSegmentStatsHistory.class);
    when(statsHistory.getEstimatedCardinality(anyString())).thenReturn(200);
    when(statsHistory.getEstimatedAvgColSize(anyString())).thenReturn(32);
    RealtimeSegmentConfig config = configBuilder
        .setTableNameWithType(tableConfig.getTableName())
        .setSegmentName(segmentName)
        .setStreamName(TABLE_NAME)
        .setSchema(schema)
        .setCapacity(100000)
        .setSegmentZKMetadata(new SegmentZKMetadata(segmentName))
        .setMemoryManager(new DirectMemoryManager(segmentName))
        .setStatsHistory(statsHistory)
        .setContinueOnError(continueOnError)
        .setConsumerDir(new File(TEMP_DIR, "consumerDir").getAbsolutePath())
        .build();
    return new MutableSegmentImpl(config, _serverMetrics);
  }

  /// Indexes a value that Lucene rejects and checks that its row is published. With `continueOnError` disabled, the
  /// failure is rethrown after that.
  private static void indexRejectedText(MutableSegmentImpl mutableSegment, String value, boolean continueOnError)
      throws IOException {
    if (continueOnError) {
      indexText(mutableSegment, value);
    } else {
      expectThrows(RejectedTextDocumentException.class, () -> indexText(mutableSegment, value));
    }
    assertEquals(mutableSegment.getLastIndexingOutcome(), IndexingOutcome.PUBLISHED);
    assertFalse(mutableSegment.hasUnrecoverableIndexingFailure());
  }

  private static void indexText(MutableSegmentImpl mutableSegment, String value)
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(TEXT_COL, value);
    mutableSegment.index(row, METADATA);
  }
}
