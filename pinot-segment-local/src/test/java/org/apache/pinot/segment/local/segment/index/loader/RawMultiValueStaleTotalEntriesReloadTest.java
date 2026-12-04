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
package org.apache.pinot.segment.local.segment.index.loader;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.store.SegmentLocalFSDirectory;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Column;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.index.reader.RangeIndexReader;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/// Tests reloading a segment whose raw multi-value column records the number of docs as its total number of
/// entries. Realtime segments sealed before the count was fixed carry that value, and a reload must not size a new
/// index from it or leave it behind for the reader of a rewritten forward index.
public class RawMultiValueStaleTotalEntriesReloadTest {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), RawMultiValueStaleTotalEntriesReloadTest.class.getSimpleName());
  private static final String MV_COLUMN = "mvIntCol";
  private static final int[][] VALUES = {{3, 1}, {7}, {2, 9, 4}, {5, 5}, {8, 6, 10, 11}};
  private static final int NUM_VALUES = Arrays.stream(VALUES).mapToInt(values -> values.length).sum();
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName("testSchema")
      .addMultiValueDimension(MV_COLUMN, DataType.INT).build();

  @Test
  public void testAddRangeIndex()
      throws Exception {
    File indexDir = buildSegmentWithStaleTotalEntries("addRangeIndex");
    TableConfig tableConfig =
        tableConfigBuilder().setNoDictionaryColumns(List.of(MV_COLUMN)).setRangeIndexColumns(List.of(MV_COLUMN))
            .build();

    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, new IndexLoadingConfig(tableConfig, SCHEMA));
    try {
      DataSource dataSource = segment.getDataSource(MV_COLUMN);
      assertEquals(dataSource.getDataSourceMetadata().getNumValues(), NUM_VALUES);
      @SuppressWarnings("unchecked")
      RangeIndexReader<ImmutableRoaringBitmap> rangeIndex =
          (RangeIndexReader<ImmutableRoaringBitmap>) dataSource.getRangeIndex();
      assertNotNull(rangeIndex);
      // The values of the last doc are added last, so an index sized by the number of docs cannot hold them
      for (int docId = 0; docId < VALUES.length; docId++) {
        for (int value : VALUES[docId]) {
          assertTrue(rangeCandidates(rangeIndex, value).contains(docId), "Missing doc: " + docId + " for: " + value);
        }
      }
    } finally {
      segment.destroy();
    }
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(MV_COLUMN).getTotalNumberOfEntries(),
        NUM_VALUES);
  }

  @Test
  public void testEnableDictionary()
      throws Exception {
    File indexDir = buildSegmentWithStaleTotalEntries("enableDictionary");
    TableConfig tableConfig = tableConfigBuilder().build();

    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, new IndexLoadingConfig(tableConfig, SCHEMA));
    try {
      DataSource dataSource = segment.getDataSource(MV_COLUMN);
      assertNotNull(dataSource.getDictionary());
      assertEquals(dataSource.getDataSourceMetadata().getNumValues(), NUM_VALUES);
      ForwardIndexReader forwardIndex = dataSource.getForwardIndex();
      assertNotNull(forwardIndex);
      assertTrue(forwardIndex.isDictionaryEncoded());
      try (ForwardIndexReaderContext context = forwardIndex.createContext()) {
        int[] dictIds = new int[dataSource.getDataSourceMetadata().getMaxNumValuesPerMVEntry()];
        for (int docId = 0; docId < VALUES.length; docId++) {
          int numValues = forwardIndex.getDictIdMV(docId, dictIds, context);
          int[] values = new int[numValues];
          dataSource.getDictionary().readIntValues(dictIds, numValues, values);
          assertEquals(values, VALUES[docId], "Wrong values for doc: " + docId);
        }
      }
    } finally {
      segment.destroy();
    }
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(MV_COLUMN).getTotalNumberOfEntries(),
        NUM_VALUES);
  }

  private static TableConfigBuilder tableConfigBuilder() {
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable");
  }

  /// Builds a segment with a raw multi-value column, then overwrites its total number of entries with the number of
  /// docs, the value realtime segments used to record.
  private static File buildSegmentWithStaleTotalEntries(String segmentName)
      throws Exception {
    TableConfig tableConfig = tableConfigBuilder().setNoDictionaryColumns(List.of(MV_COLUMN)).build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, SCHEMA);
    config.setOutDir(TEMP_DIR.getAbsolutePath());
    config.setSegmentName(segmentName);

    List<GenericRow> rows = new ArrayList<>();
    for (int[] docValues : VALUES) {
      GenericRow row = new GenericRow();
      row.putValue(MV_COLUMN, Arrays.stream(docValues).boxed().toArray());
      rows.add(row);
    }
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();

    File indexDir = new File(TEMP_DIR, segmentName);
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    ColumnMetadata columnMetadata = segmentMetadata.getColumnMetadataFor(MV_COLUMN);
    assertFalse(columnMetadata.hasDictionary());
    assertEquals(columnMetadata.getTotalNumberOfEntries(), NUM_VALUES);
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, segmentMetadata, ReadMode.mmap)) {
      SegmentMetadataUtils.updateMetadataProperties(segmentDirectory,
          Map.of(Column.getKeyFor(MV_COLUMN, Column.TOTAL_NUMBER_OF_ENTRIES), String.valueOf(VALUES.length)));
    }
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(MV_COLUMN).getTotalNumberOfEntries(),
        VALUES.length);
    return indexDir;
  }

  /// Docs the range index may match for `value`: its fully matching docs plus the ones left for a forward-index check.
  private static MutableRoaringBitmap rangeCandidates(RangeIndexReader<ImmutableRoaringBitmap> rangeIndex,
      int value) {
    MutableRoaringBitmap candidates = new MutableRoaringBitmap();
    for (ImmutableRoaringBitmap docIds : Arrays.asList(rangeIndex.getMatchingDocIds(value, value),
        rangeIndex.getPartiallyMatchingDocIds(value, value))) {
      if (docIds != null) {
        candidates.or(docIds);
      }
    }
    return candidates;
  }

  @AfterClass
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }
}
