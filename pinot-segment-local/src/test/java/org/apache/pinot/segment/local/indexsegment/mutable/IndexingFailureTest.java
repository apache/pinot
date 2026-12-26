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
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.io.writer.impl.DirectMemoryManager;
import org.apache.pinot.segment.local.realtime.converter.RealtimeSegmentConverter;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentConfig;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentStatsHistory;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.MultiColumnRealtimeLuceneTextIndex;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneIndexRefreshManager;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneTextIndexSearcherPool;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.utils.LuceneIndexTestUtils.FailingAnalyzer;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.segment.spi.index.reader.MultiColumnTextIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.stream.StreamMessageMetadata;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.matches;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


public class IndexingFailureTest implements PinotBuffersAfterMethodCheckRule {
  private static final String TABLE_NAME = "testTable";
  private static final String INT_COL = "int_col";
  private static final String STRING_COL = "string_col";
  private static final String JSON_COL = "json_col";
  private static final String TEXT_COL = "text_col";
  private static final StreamMessageMetadata METADATA = mock(StreamMessageMetadata.class);
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "IndexingFailureTest");
  private static final MultiColumnTextIndexConfig TEXT_INDEX_CONFIG = new MultiColumnTextIndexConfig(List.of(TEXT_COL),
      Map.of(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS, FailingAnalyzer.class.getName()), null);

  private MutableSegmentImpl _mutableSegment;
  private ServerMetrics _serverMetrics;

  @BeforeClass
  public void setUpClass() {
    RealtimeLuceneTextIndexSearcherPool.init(1);
    RealtimeLuceneIndexRefreshManager.init(1, 10);
  }

  @BeforeMethod
  public void setup() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension(INT_COL, FieldSpec.DataType.INT)
        .addSingleValueDimension(STRING_COL, FieldSpec.DataType.STRING)
        .addSingleValueDimension(JSON_COL, FieldSpec.DataType.JSON)
        .setSchemaName(TABLE_NAME)
        .build();
    _serverMetrics = mock(ServerMetrics.class);
    _mutableSegment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(), Set.of(),
            new HashSet<>(Arrays.asList(INT_COL, STRING_COL)),
            Map.of(JSON_COL, new JsonIndexConfig()), _serverMetrics);
  }

  @AfterMethod
  public void tearDown() {
    _mutableSegment.destroy();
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
    // null string value skipped
    verify(_serverMetrics, times(1)).addMeteredTableValue(matches("DICTIONARY-indexingError$"),
        eq(ServerMeter.INDEXING_FAILURES), eq(1L));
  }

  @Test
  public void testMultiColumnTextIndexingFailures()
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
    MutableSegmentImpl mutableSegment = createMultiColumnTextSegment(schema, tableConfig, segmentName);
    try {
      indexText(mutableSegment, "first");
      // The analyzer indexes the value as one term, which exceeds the maximum term length of Lucene
      indexText(mutableSegment, "a".repeat(40_000));
      indexText(mutableSegment, "third");
      // The analyzer fails to read the payload of this value as an integer
      indexText(mutableSegment, "bad|x");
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

  private MutableSegmentImpl createMultiColumnTextSegment(Schema schema, TableConfig tableConfig, String segmentName) {
    RealtimeSegmentStatsHistory statsHistory = mock(RealtimeSegmentStatsHistory.class);
    when(statsHistory.getEstimatedCardinality(anyString())).thenReturn(200);
    when(statsHistory.getEstimatedAvgColSize(anyString())).thenReturn(32);
    RealtimeSegmentConfig config = new RealtimeSegmentConfig.Builder()
        .setTableNameWithType(tableConfig.getTableName())
        .setSegmentName(segmentName)
        .setStreamName(TABLE_NAME)
        .setSchema(schema)
        .setCapacity(100000)
        .setTextIndexConfig(TEXT_INDEX_CONFIG)
        .setSegmentZKMetadata(new SegmentZKMetadata(segmentName))
        .setMemoryManager(new DirectMemoryManager(segmentName))
        .setStatsHistory(statsHistory)
        .setConsumerDir(new File(TEMP_DIR, "consumerDir").getAbsolutePath())
        .build();
    return new MutableSegmentImpl(config, _serverMetrics);
  }

  private static void indexText(MutableSegmentImpl mutableSegment, String value)
      throws IOException {
    GenericRow row = new GenericRow();
    row.putValue(TEXT_COL, value);
    mutableSegment.index(row, METADATA);
  }
}
