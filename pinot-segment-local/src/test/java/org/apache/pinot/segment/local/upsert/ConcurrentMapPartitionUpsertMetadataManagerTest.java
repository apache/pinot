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
package org.apache.pinot.segment.local.upsert;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.UploadedRealtimeSegmentName;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.EmptyIndexSegment;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImplTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReader;
import org.apache.pinot.segment.local.upsert.ConcurrentMapPartitionUpsertMetadataManager.RecordLocation;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.local.utils.WatermarkUtils;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.BytesUtils;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class ConcurrentMapPartitionUpsertMetadataManagerTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
  private static final List<String> PRIMARY_KEY_COLUMNS = List.of("pk");
  private static final List<String> COMPARISON_COLUMNS = List.of("timeCol");
  private static final String DELETE_RECORD_COLUMN = "deleteCol";
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), "ConcurrentMapPartitionUpsertMetadataManagerTest");
  private static final File SEGMENT_DIR = new File(INDEX_DIR, "segments");

  private static final int MOCK_FALLBACK_BASE_OFFSET = 1000;

  // Schema and TableConfig for creating real segments
  private static final Schema SEGMENT_SCHEMA = new Schema.SchemaBuilder()
      .addSingleValueDimension(PRIMARY_KEY_COLUMNS.get(0), FieldSpec.DataType.INT)
      .addMetric(COMPARISON_COLUMNS.get(0), FieldSpec.DataType.INT)
      .setPrimaryKeyColumns(PRIMARY_KEY_COLUMNS)
      .build();
  private static final TableConfig SEGMENT_TABLE_CONFIG = new TableConfigBuilder(TableType.REALTIME)
      .setTableName(RAW_TABLE_NAME)
      .build();

  private UpsertContext.Builder _contextBuilder;
  private int _segmentCounter = 0;

  @BeforeClass
  public void setUp()
      throws IOException {
    FileUtils.forceMkdir(INDEX_DIR);
    FileUtils.forceMkdir(SEGMENT_DIR);
    ServerMetrics.register(mock(ServerMetrics.class));
  }

  @BeforeMethod
  public void setUpContextBuilder()
      throws IOException {
    // Clean up segment directory between tests
    FileUtils.cleanDirectory(SEGMENT_DIR);
    _segmentCounter = 0;

    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getTableDataDir()).thenReturn(INDEX_DIR);
    _contextBuilder = new UpsertContext.Builder()
        .setTableConfig(mock(TableConfig.class))
        .setSchema(mock(Schema.class))
        .setTableDataManager(tableDataManager)
        .setPrimaryKeyColumns(PRIMARY_KEY_COLUMNS)
        .setComparisonColumns(COMPARISON_COLUMNS);
  }

  @AfterClass
  public void tearDown()
      throws IOException {
    FileUtils.forceDelete(INDEX_DIR);
  }

  @Test
  public void testStartFinishOperation() {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());

    // Start 2 operations
    assertTrue(upsertMetadataManager.startOperation());
    assertTrue(upsertMetadataManager.startOperation());

    // Stop and close the metadata manager
    AtomicBoolean stopped = new AtomicBoolean();
    AtomicBoolean closed = new AtomicBoolean();
    // Avoid early finalization by not using Executors.newSingleThreadExecutor (java <= 20, JDK-8145304)
    ExecutorService executor = Executors.newFixedThreadPool(1);
    executor.submit(() -> {
      upsertMetadataManager.stop();
      stopped.set(true);
      try {
        upsertMetadataManager.close();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      closed.set(true);
    });
    executor.shutdown();

    // Wait for metadata manager to be stopped
    TestUtils.waitForCondition(aVoid -> stopped.get(), 10_000L, "Failed to stop the metadata manager");

    // Metadata manager should block on close because there are 2 pending operations
    assertFalse(closed.get());

    // Starting new operation should fail because the metadata manager is already stopped
    assertFalse(upsertMetadataManager.startOperation());

    // Finish one operation
    upsertMetadataManager.finishOperation();

    // Metadata manager should still block on close because there is still 1 pending operation
    assertFalse(closed.get());

    // Finish the other operation
    upsertMetadataManager.finishOperation();

    // Metadata manager should be closed now
    TestUtils.waitForCondition(aVoid -> closed.get(), 10_000L, "Failed to close the metadata manager");
  }

  @Test
  public void testAddReplaceRemoveSegment()
      throws IOException {
    verifyAddReplaceRemoveSegment(HashFunction.NONE, false);
    verifyAddReplaceRemoveSegment(HashFunction.MD5, false);
    verifyAddReplaceRemoveSegment(HashFunction.MURMUR3, false);
    verifyAddReplaceRemoveSegment(HashFunction.NONE, true);
    verifyAddReplaceRemoveSegment(HashFunction.MD5, true);
    verifyAddReplaceRemoveSegment(HashFunction.MURMUR3, true);
  }

  @Test
  public void testRemoveExpiredPrimaryKeys()
      throws IOException {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    verifyRemoveExpiredPrimaryKeys(new Integer(80), new Integer(120));
    verifyRemoveExpiredPrimaryKeys(new Float(80), new Float(120));
    verifyRemoveExpiredPrimaryKeys(new Double(80), new Double(120));
    verifyRemoveExpiredPrimaryKeys(new Long(80), new Long(120));
  }

  @Test
  public void testAddSegmentOutOfTTL()
      throws IOException {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    verifyAddSegmentOutOfTTL(new Integer(80));
    verifyAddSegmentOutOfTTL(new Float(80));
    verifyAddSegmentOutOfTTL(new Double(80));
    verifyAddSegmentOutOfTTL(new Long(80));
    verifyAddMultipleSegmentsWithOneOutOfTTL();
    verifyAddSegmentOutOfTTLWithRecordDelete();
  }

  @Test
  public void testTTLWithNegativeComparisonValues()
      throws IOException {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, ConcurrentMapPartitionUpsertMetadataManager.RecordLocation> recordLocationMap =
        upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add record to update largestSeenTimestamp, largest seen timestamp: comparisonValue
    ThreadSafeMutableRoaringBitmap validDocIds0 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment0 = mockMutableSegment(1, validDocIds0, null);
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(10), 1, -80, false));
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, -80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), -80);

    // add a segment with segmentEndTime = -200 so it will be skipped since it out-of-TTL
    int numRecords = 4;
    int[] primaryKeys = new int[]{0, 1, 2, 3};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds1, null, primaryKeys1, COMPARISON_COLUMNS, -200, null);

    // load segment1.
    upsertMetadataManager.addSegment(segment1);
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, -80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), -80);

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  /// A consuming segment is offloaded when it goes from CONSUMING to OFFLINE or DROPPED, for example when the table is
  /// disabled or deleted, or when a rebalance moves the consuming segment. With metadata TTL the removal first checks
  /// whether the segment is out of TTL, but a consuming segment has no column metadata to read its max comparison value
  /// from.
  @Test
  public void testOffloadConsumingSegmentWithMetadataTTL()
      throws IOException {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    MutableSegmentImpl segment =
        MutableSegmentImplTestUtils.createMutableSegmentImpl(SEGMENT_SCHEMA, false, null, upsertMetadataManager, null);
    try {
      segment.index(createRow(1, 100), null);
      segment.index(createRow(2, 110), null);
      segment.index(createRow(1, 120), null);
      assertEquals(recordLocationMap.size(), 2);
      checkRecordLocation(recordLocationMap, 1, segment, 2, 120, HashFunction.NONE);
      checkRecordLocation(recordLocationMap, 2, segment, 1, 110, HashFunction.NONE);

      // The records are within TTL, so offloading the segment removes their primary keys
      segment.offload();
      assertTrue(recordLocationMap.isEmpty());
    } finally {
      segment.destroy();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  private static GenericRow createRow(int primaryKey, int comparisonValue) {
    GenericRow row = new GenericRow();
    row.putValue(PRIMARY_KEY_COLUMNS.get(0), primaryKey);
    row.putValue(COMPARISON_COLUMNS.get(0), comparisonValue);
    return row;
  }

  // Watermark must not advance before addSegment inserts rows, or a concurrent sweep can drop the incoming keys.
  @Test
  public void testDoAddSegmentBumpsWatermarkAfterRowInsert()
      throws Exception {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    double[] watermarkDuringAdd = {Double.NaN};
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build()) {
          @Override
          public void addSegment(ImmutableSegmentImpl segment, @Nullable ThreadSafeMutableRoaringBitmap validDocIds,
              @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator) {
            watermarkDuringAdd[0] = getWatermark();
            super.addSegment(segment, validDocIds, queryableDocIds, recordInfoIterator);
          }
        };

    ThreadSafeMutableRoaringBitmap seedValidDocIds = new ThreadSafeMutableRoaringBitmap();
    MutableSegment seedSegment = mockMutableSegment(1, seedValidDocIds, null);
    upsertMetadataManager.addRecord(seedSegment, new RecordInfo(makePrimaryKey(999), 0, 100, false));
    assertEquals(upsertMetadataManager.getWatermark(), 100.0);

    ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment =
        createRealSegment("deferred_bump_segment", new int[]{1, 2, 3}, new int[]{150, 180, 200}, validDocIds);
    upsertMetadataManager.addSegment(segment);

    assertEquals(watermarkDuringAdd[0], 100.0);
    assertEquals(upsertMetadataManager.getWatermark(), 200.0);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testManageWatermark()
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());

    double currentTimeMs = System.currentTimeMillis();
    WatermarkUtils.persistWatermark(currentTimeMs, upsertMetadataManager.getWatermarkFile());
    assertTrue(new File(INDEX_DIR, V1Constants.TTL_WATERMARK_TABLE_PARTITION + 0).exists());

    double watermark = WatermarkUtils.loadWatermark(upsertMetadataManager.getWatermarkFile(), -1);
    assertEquals(watermark, currentTimeMs);

    ImmutableSegmentImpl segment =
        mockImmutableSegmentWithEndTime(1, new ThreadSafeMutableRoaringBitmap(), null, new ArrayList<>(),
            COMPARISON_COLUMNS, new Double(currentTimeMs + 1024), new MutableRoaringBitmap());
    upsertMetadataManager.setWatermark(currentTimeMs + 1024);
    assertEquals(upsertMetadataManager.getWatermark(), currentTimeMs + 1024);

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  @Test
  public void testReplaceSegmentOnReloadRebuildsFromSnapshot()
      throws Exception {
    // Upsert + metadata TTL with snapshots enabled: a reload must rebuild upsert metadata from the validDocIds
    // snapshot (valid docs only), so docs invalidated since the segment was first loaded are not resurrected.
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    String segmentName = "reload_snapshot_segment";
    int[] primaryKeys = new int[]{10, 30, 40};
    int[] timestamps = new int[]{1500, 3500, 4000};

    // Initial load of the segment with 3 valid docs.
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 = createRealSegment(segmentName, primaryKeys, timestamps, validDocIds1);
    upsertMetadataManager.addSegment(segment1);
    assertEquals(recordLocationMap.size(), 3);

    // Reload: a fresh copy of the same segment that carries a validDocIds snapshot marking only docs {0, 2} valid
    // (doc 1 / PK 30 was invalidated). The reload must rebuild from the snapshot, not rescan all docs.
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 = createRealSegment(segmentName, primaryKeys, timestamps, validDocIds2);
    ThreadSafeMutableRoaringBitmap snapshot = new ThreadSafeMutableRoaringBitmap();
    snapshot.add(0);
    snapshot.add(2);
    segment2.persistDocIdsSnapshot(
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, snapshot.getBytesAndCardinality(),
        null);

    upsertMetadataManager.replaceSegment(segment2, segment1);

    // PK 30 (doc 1) is not resurrected; only PK 10 and PK 40 remain, now in the reloaded segment.
    assertEquals(recordLocationMap.size(), 2);
    checkRecordLocation(recordLocationMap, 10, segment2, 0, 1500, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 40, segment2, 2, 4000, HashFunction.NONE);
    assertNull(recordLocationMap.get(HashUtils.hashPrimaryKey(makePrimaryKey(30), HashFunction.NONE)));
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 2);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
    segment1.destroy();
    segment2.destroy();
  }

  @Test
  public void testGetQueryableDocIds() {
    _contextBuilder.setDeleteRecordColumn(DELETE_RECORD_COLUMN);

    boolean[] deleteFlags1 = new boolean[]{false, false, false, true, true, false};
    int[] docIds1 = new int[]{2, 4, 5};
    MutableRoaringBitmap validDocIdsOnDiskBitmap1 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap1.add(docIds1);
    MutableRoaringBitmap queryableDocIds1 = new MutableRoaringBitmap();
    queryableDocIds1.add(new int[]{2, 5});
    verifyGetQueryableDocIds(false, deleteFlags1, validDocIdsOnDiskBitmap1, queryableDocIds1);

    // all records are not deleted
    boolean[] deleteFlags2 = new boolean[]{false, false, false, false, false, false};
    int[] docIds2 = new int[]{2, 4, 5};
    MutableRoaringBitmap validDocIdsOnDiskBitmap2 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap2.add(docIds2);
    MutableRoaringBitmap queryableDocIds2 = new MutableRoaringBitmap();
    queryableDocIds2.add(docIds2);
    verifyGetQueryableDocIds(false, deleteFlags2, validDocIdsOnDiskBitmap2, queryableDocIds2);

    // delete column has null values
    boolean[] deleteFlags3 = new boolean[]{false, false, false, false, false, false};
    int[] docIds3 = new int[]{2, 4, 5};
    MutableRoaringBitmap validDocIdsOnDiskBitmap3 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap3.add(docIds3);
    MutableRoaringBitmap queryableDocIds3 = new MutableRoaringBitmap();
    queryableDocIds3.add(docIds3);
    verifyGetQueryableDocIds(true, deleteFlags3, validDocIdsOnDiskBitmap3, queryableDocIds3);

    // All records are deleted record.
    boolean[] deleteFlags4 = new boolean[]{true, true, true, true, true, true};
    int[] docIds4 = new int[]{2, 4, 5};
    MutableRoaringBitmap validDocIdsOnDiskBitmap4 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap4.add(docIds4);
    MutableRoaringBitmap queryableDocIds4 = new MutableRoaringBitmap();
    verifyGetQueryableDocIds(false, deleteFlags4, validDocIdsOnDiskBitmap4, queryableDocIds4);
  }

  private void verifyAddReplaceRemoveSegment(HashFunction hashFunction, boolean enableSnapshot)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    // Add the first segment
    int numRecords = 6;
    int[] primaryKeys = new int[]{0, 1, 2, 0, 1, 0};
    int[] timestamps = new int[]{100, 100, 100, 80, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 = mockImmutableSegment(1, validDocIds1, null, primaryKeys1);
    List<RecordInfo> recordInfoList1;
    if (enableSnapshot) {
      // get recordInfo from validDocIdsOnDiskBitmap.
      // segment1 snapshot: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
      int[] docIds1 = new int[]{2, 4, 5};
      MutableRoaringBitmap validDocIdsOnDiskBitmap1 = new MutableRoaringBitmap();
      validDocIdsOnDiskBitmap1.add(docIds1);
      recordInfoList1 = getRecordInfoList(validDocIdsOnDiskBitmap1, primaryKeys, timestamps, null);
    } else {
      // get recordInfo by iterating all records.
      recordInfoList1 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    }
    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());
    trackedSegments.add(segment1);
    // segment1: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 0, segment1, 5, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4, 5});

    // Add the second segment
    numRecords = 5;
    primaryKeys = new int[]{0, 1, 2, 3, 0};
    timestamps = new int[]{100, 100, 120, 80, 80};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 =
        mockImmutableSegment(2, validDocIds2, null, getPrimaryKeyList(numRecords, primaryKeys));
    List<RecordInfo> recordInfoList2;
    if (enableSnapshot) {
      // get recordInfo from validDocIdsOnDiskBitmap.
      // segment2 snapshot: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
      // segment1 snapshot: 1 -> {4, 120}
      MutableRoaringBitmap validDocIdsOnDiskBitmap2 = new MutableRoaringBitmap();
      validDocIdsOnDiskBitmap2.add(0, 2, 3);
      recordInfoList2 = getRecordInfoList(validDocIdsOnDiskBitmap2, primaryKeys, timestamps, null);
    } else {
      // get recordInfo by iterating all records.
      recordInfoList2 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    }
    upsertMetadataManager.addSegment(segment2, validDocIds2, null, recordInfoList2.iterator());
    trackedSegments.add(segment2);

    // segment1: 1 -> {4, 120}
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});

    // Add an empty segment
    EmptyIndexSegment emptySegment = mockEmptySegment(3);
    upsertMetadataManager.addSegment(emptySegment);
    // segment1: 1 -> {4, 120}
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});

    // Replace (reload) the first segment
    ThreadSafeMutableRoaringBitmap newValidDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl newSegment1 = mockImmutableSegment(1, newValidDocIds1, null, primaryKeys1);
    upsertMetadataManager.replaceSegment(newSegment1, newValidDocIds1, null, recordInfoList1.iterator(), segment1);
    trackedSegments.add(newSegment1);
    trackedSegments.remove(segment1);
    // original segment1: 1 -> {4, 120} (not in the map)
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});

    // Remove the original segment1
    upsertMetadataManager.removeSegment(segment1);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});

    // Remove the empty segment
    upsertMetadataManager.removeSegment(emptySegment);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});

    // Remove segment2
    upsertMetadataManager.removeSegment(segment2);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80} (not in the map)
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(trackedSegments, Set.of(newSegment1));

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Remove new segment1, should be no-op
    upsertMetadataManager.removeSegment(newSegment1);
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(trackedSegments, Set.of(newSegment1));

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  @Test
  public void testAddReplaceRemoveSegmentWithRecordDelete()
      throws IOException {
    _contextBuilder.setDeleteRecordColumn(DELETE_RECORD_COLUMN);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.NONE, false);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.MD5, false);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.MURMUR3, false);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.NONE, true);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.MD5, true);
    verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction.MURMUR3, true);
  }

  @Test
  public void verifyAddReplaceUploadedSegment1()
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(HashFunction.NONE).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    // Add the first segment
    int numRecords = 6;
    int[] primaryKeys = new int[]{0, 1, 2, 0, 1, 0};
    int[] timestamps = new int[]{100, 100, 100, 80, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(1000L);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithSegmentMetadata(1, validDocIds1, null, primaryKeys1, segmentMetadata, null);
    List<RecordInfo> recordInfoList1;
    // get recordInfo by iterating all records.
    recordInfoList1 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());
    trackedSegments.add(segment1);
    // segment1: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 0, segment1, 5, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4, 5});

    // Add the second segment of uploaded name format with same creation time
    numRecords = 2;
    primaryKeys = new int[]{0, 3};
    timestamps = new int[]{100, 80};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl uploadedSegment2 =
        mockUploadedImmutableSegment("2", validDocIds2, null, getPrimaryKeyList(numRecords, primaryKeys), 1000L);
    List<RecordInfo> recordInfoList2;
    // get recordInfo by iterating all records.
    recordInfoList2 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    upsertMetadataManager.addSegment(uploadedSegment2, validDocIds2, null, recordInfoList2.iterator());
    trackedSegments.add(uploadedSegment2);

    // segment1: 1 -> {4, 120}, 2 -> {2, 100}
    // uploadedSegment2: 0 -> {0, 100}, 3 -> {1, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, uploadedSegment2, 0, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, uploadedSegment2, 1, 80, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});

    // replace uploadedSegment2
    ThreadSafeMutableRoaringBitmap newValidDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl newUploadedSegment2 =
        mockUploadedImmutableSegment("2", newValidDocIds2, null, getPrimaryKeyList(numRecords, primaryKeys), 1020L);
    upsertMetadataManager.replaceSegment(newUploadedSegment2, newValidDocIds2, null, recordInfoList2.iterator(),
        uploadedSegment2);
    trackedSegments.add(newUploadedSegment2);
    trackedSegments.remove(uploadedSegment2);

    // segment1: 1 -> {4, 120}, 2 -> {2, 100}
    // newUploadedSegment2: 0 -> {0, 100}, 3 -> {1, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, newUploadedSegment2, 0, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, newUploadedSegment2, 1, 80, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4});
    assertEquals(newValidDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});

    // add upploadedSegment3 with higher creation time than newUploadedSegment2
    numRecords = 1;
    primaryKeys = new int[]{0};
    timestamps = new int[]{100};
    ThreadSafeMutableRoaringBitmap validDocIds3 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl uploadedSegment3 =
        mockUploadedImmutableSegment("3", validDocIds3, null, getPrimaryKeyList(numRecords, primaryKeys), 1040L);
    List<RecordInfo> recordInfoList3;
    // get recordInfo by iterating all records.
    recordInfoList3 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    upsertMetadataManager.addSegment(uploadedSegment3, validDocIds3, null, recordInfoList3.iterator());

    // segment1: 1 -> {4, 120}, 2 -> {2, 100}
    // newUploadedSegment2: 3 -> {1, 80}
    // uploadedSegment3: 0 -> {0, 100}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, uploadedSegment3, 0, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, newUploadedSegment2, 1, 80, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4});
    assertEquals(newValidDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1});
    assertEquals(validDocIds3.getMutableRoaringBitmap().toArray(), new int[]{0});

    // add uploadedSegment4 with higher creation time than segment 1 and same creation time as uploadedSegment3
    numRecords = 2;
    primaryKeys = new int[]{0, 1};
    timestamps = new int[]{100, 120};
    ThreadSafeMutableRoaringBitmap validDocIds4 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl uploadedSegment4 =
        mockUploadedImmutableSegment("4", validDocIds4, null, getPrimaryKeyList(numRecords, primaryKeys), 1040L);
    List<RecordInfo> recordInfoList4;
    // get recordInfo by iterating all records.
    recordInfoList4 = getRecordInfoList(numRecords, primaryKeys, timestamps, null);
    upsertMetadataManager.addSegment(uploadedSegment4, validDocIds4, null, recordInfoList4.iterator());

    // segment1: 2 -> {2, 100}
    // newUploadedSegment2: 3 -> {1, 80}
    // uploadedSegment3: 0 -> {0, 100}
    // uploadedSegment4: 1 -> {1, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, uploadedSegment3, 0, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, uploadedSegment4, 1, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, newUploadedSegment2, 1, 80, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2});
    assertEquals(newValidDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1});
    assertEquals(validDocIds3.getMutableRoaringBitmap().toArray(), new int[]{0});
    assertEquals(validDocIds4.getMutableRoaringBitmap().toArray(), new int[]{1});

    // remove segments
    upsertMetadataManager.removeSegment(segment1);
    upsertMetadataManager.removeSegment(uploadedSegment2);
    upsertMetadataManager.removeSegment(newUploadedSegment2);
    upsertMetadataManager.removeSegment(uploadedSegment3);
    upsertMetadataManager.removeSegment(uploadedSegment4);

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  private void verifyAddReplaceRemoveSegmentWithRecordDelete(HashFunction hashFunction, boolean enableSnapshot)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).setEnableSnapshot(enableSnapshot).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    // Add the first segment
    int numRecords = 6;
    int[] primaryKeys = new int[]{0, 1, 2, 0, 1, 0};
    int[] timestamps = new int[]{100, 100, 100, 80, 120, 100};
    boolean[] deleteFlags = new boolean[]{false, false, false, true, true, false};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 = mockImmutableSegment(1, validDocIds1, queryableDocIds1, primaryKeys1);
    List<RecordInfo> recordInfoList1;
    if (enableSnapshot) {
      // get recordInfo from validDocIdsOnDiskBitmap.
      // segment1 snapshot: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
      int[] docIds1 = new int[]{2, 4, 5};
      MutableRoaringBitmap validDocIdsOnDiskBitmap1 = new MutableRoaringBitmap();
      validDocIdsOnDiskBitmap1.add(docIds1);
      recordInfoList1 = getRecordInfoList(validDocIdsOnDiskBitmap1, primaryKeys, timestamps, deleteFlags);
    } else {
      // get recordInfo by iterating all records.
      recordInfoList1 = getRecordInfoList(numRecords, primaryKeys, timestamps, deleteFlags);
    }
    upsertMetadataManager.addSegment(segment1, validDocIds1, queryableDocIds1, recordInfoList1.iterator());
    trackedSegments.add(segment1);
    // segment1: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 0, segment1, 5, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4, 5});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 5});

    // Add the second segment
    numRecords = 5;
    primaryKeys = new int[]{0, 1, 2, 3, 0};
    timestamps = new int[]{100, 100, 120, 80, 80};
    deleteFlags = new boolean[]{false, true, true, false, false};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 =
        mockImmutableSegment(2, validDocIds2, queryableDocIds2, getPrimaryKeyList(numRecords, primaryKeys));
    List<RecordInfo> recordInfoList2;
    if (enableSnapshot) {
      // get recordInfo from validDocIdsOnDiskBitmap.
      // segment2 snapshot: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
      // segment1 snapshot: 1 -> {4, 120}
      MutableRoaringBitmap validDocIdsOnDiskBitmap2 = new MutableRoaringBitmap();
      validDocIdsOnDiskBitmap2.add(0, 2, 3);
      recordInfoList2 = getRecordInfoList(validDocIdsOnDiskBitmap2, primaryKeys, timestamps, deleteFlags);
    } else {
      // get recordInfo by iterating all records.
      recordInfoList2 = getRecordInfoList(numRecords, primaryKeys, timestamps, deleteFlags);
    }
    upsertMetadataManager.addSegment(segment2, validDocIds2, queryableDocIds2, recordInfoList2.iterator());
    trackedSegments.add(segment2);

    // segment1: 1 -> {4, 120}
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertTrue(queryableDocIds1.getMutableRoaringBitmap().isEmpty());
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});

    // Add an empty segment
    EmptyIndexSegment emptySegment = mockEmptySegment(3);
    upsertMetadataManager.addSegment(emptySegment);
    // segment1: 1 -> {4, 120}
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertTrue(queryableDocIds1.getMutableRoaringBitmap().isEmpty());
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});

    // Replace (reload) the first segment
    ThreadSafeMutableRoaringBitmap newValidDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap newQueryableDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl newSegment1 = mockImmutableSegment(1, newValidDocIds1, newQueryableDocIds1, primaryKeys1);
    upsertMetadataManager.replaceSegment(newSegment1, newValidDocIds1, newQueryableDocIds1, recordInfoList1.iterator(),
        segment1);
    trackedSegments.add(newSegment1);
    trackedSegments.remove(segment1);

    // original segment1: 1 -> {4, 120} (not in the map)
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertTrue(queryableDocIds1.getMutableRoaringBitmap().isEmpty());
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});
    assertTrue(newQueryableDocIds1.getMutableRoaringBitmap().isEmpty());

    // Remove the original segment1
    upsertMetadataManager.removeSegment(segment1);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertTrue(queryableDocIds1.getMutableRoaringBitmap().isEmpty());
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});
    assertTrue(newQueryableDocIds1.getMutableRoaringBitmap().isEmpty());

    // Remove the empty segment
    upsertMetadataManager.removeSegment(emptySegment);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80}
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 2, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 80, hashFunction);
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});
    assertTrue(newQueryableDocIds1.getMutableRoaringBitmap().isEmpty());

    // Remove segment2
    upsertMetadataManager.removeSegment(segment2);
    // segment2: 0 -> {0, 100}, 2 -> {2, 120}, 3 -> {3, 80} (not in the map)
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 2, 3});
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(trackedSegments, Set.of(newSegment1));
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 3});
    assertTrue(newQueryableDocIds1.getMutableRoaringBitmap().isEmpty());

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Remove new segment1, should be no-op
    upsertMetadataManager.removeSegment(newSegment1);
    // new segment1: 1 -> {4, 120}
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 1, newSegment1, 4, 120, hashFunction);
    assertEquals(newValidDocIds1.getMutableRoaringBitmap().toArray(), new int[]{4});
    assertEquals(trackedSegments, Set.of(newSegment1));
    assertTrue(newQueryableDocIds1.getMutableRoaringBitmap().isEmpty());

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  private List<RecordInfo> getRecordInfoList(int numRecords, int[] primaryKeys, int[] timestamps,
      @Nullable boolean[] deleteRecordFlags) {
    List<RecordInfo> recordInfoList = new ArrayList<>();
    for (int i = 0; i < numRecords; i++) {
      recordInfoList.add(new RecordInfo(makePrimaryKey(primaryKeys[i]), i, new IntWrapper(timestamps[i]),
          deleteRecordFlags != null && deleteRecordFlags[i]));
    }
    return recordInfoList;
  }

  private List<RecordInfo> getRecordInfoListForTTL(int numRecords, int[] primaryKeys, int[] timestamps,
      @Nullable boolean[] deleteRecordFlags) {
    List<RecordInfo> recordInfoList = new ArrayList<>();
    for (int i = 0; i < numRecords; i++) {
      recordInfoList.add(new RecordInfo(makePrimaryKey(primaryKeys[i]), i, new Integer(timestamps[i]),
          deleteRecordFlags != null && deleteRecordFlags[i]));
    }
    return recordInfoList;
  }

  // Helper method for new reversion tests that need Integer comparison values
  private List<RecordInfo> getRecordInfoListWithIntegerComparison(int numRecords, int[] primaryKeys, int[] timestamps,
      @Nullable boolean[] deleteRecordFlags) {
    List<RecordInfo> recordInfoList = new ArrayList<>();
    for (int i = 0; i < numRecords; i++) {
      recordInfoList.add(new RecordInfo(makePrimaryKey(primaryKeys[i]), i, timestamps[i],
          deleteRecordFlags != null && deleteRecordFlags[i]));
    }
    return recordInfoList;
  }

  /// Get recordInfo from validDocIdsOnDiskBitmap (enabledSnapshot = True).
  private List<RecordInfo> getRecordInfoList(MutableRoaringBitmap validDocIdsOnDiskBitmap, int[] primaryKeys,
      int[] timestamps, @Nullable boolean[] deleteRecordFlags) {
    List<RecordInfo> recordInfoList = new ArrayList<>();
    Iterator<Integer> validDocIdsIterator = validDocIdsOnDiskBitmap.iterator();
    validDocIdsIterator.forEachRemaining((docId) -> recordInfoList.add(
        new RecordInfo(makePrimaryKey(primaryKeys[docId]), docId, new IntWrapper(timestamps[docId]),
            deleteRecordFlags != null && deleteRecordFlags[docId])));
    return recordInfoList;
  }

  private List<PrimaryKey> getPrimaryKeyList(int numRecords, int[] primaryKeys) {
    List<PrimaryKey> primaryKeyList = new ArrayList<>();
    for (int i = 0; i < numRecords; i++) {
      primaryKeyList.add(makePrimaryKey(primaryKeys[i]));
    }
    return primaryKeyList;
  }

  private static ImmutableSegmentImpl mockImmutableSegment(int sequenceNumber,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      List<PrimaryKey> primaryKeys) {
    return mockImmutableSegmentWithTimestamps(sequenceNumber, validDocIds, queryableDocIds, primaryKeys, null);
  }

  private static ImmutableSegmentImpl mockImmutableSegmentWithTimestamps(int sequenceNumber,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      List<PrimaryKey> primaryKeys, @Nullable int[] timestamps) {
    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    when(segment.tryAcquireReadLock()).thenReturn(true);
    when(segment.getSegmentName()).thenReturn(getSegmentName(sequenceNumber));
    when(segment.getValidDocIds()).thenReturn(validDocIds);
    when(segment.getQueryableDocIds()).thenReturn(queryableDocIds);

    // Enhanced mocking for RecordInfoReader to work properly
    // Mock primary key column data source
    DataSource primaryKeyDataSource = mock(DataSource.class);
    ForwardIndexReader primaryKeyForwardIndex = mock(ForwardIndexReader.class);
    when(primaryKeyForwardIndex.isSingleValue()).thenReturn(true);
    when(primaryKeyForwardIndex.getStoredType()).thenReturn(DataType.INT);
    when(primaryKeyForwardIndex.createContext()).thenReturn(null);
    when(primaryKeyForwardIndex.getInt(anyInt(), any())).thenAnswer(invocation -> {
      int docId = invocation.getArgument(0);
      if (primaryKeys != null && docId < primaryKeys.size()) {
        return (Integer) primaryKeys.get(docId).getValues()[0];
      }
      return MOCK_FALLBACK_BASE_OFFSET + docId;
    });
    when(primaryKeyDataSource.getForwardIndex()).thenReturn(primaryKeyForwardIndex);
    DataSourceMetadata primaryKeyDataSourceMetadata = mock(DataSourceMetadata.class);
    when(primaryKeyDataSourceMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(PRIMARY_KEY_COLUMNS.get(0), DataType.INT, true));
    when(primaryKeyDataSource.getDataSourceMetadata()).thenReturn(primaryKeyDataSourceMetadata);

    // Mock comparison column data source
    DataSource comparisonDataSource = mock(DataSource.class);
    ForwardIndexReader comparisonForwardIndex = mock(ForwardIndexReader.class);
    when(comparisonForwardIndex.isSingleValue()).thenReturn(true);
    when(comparisonForwardIndex.getStoredType()).thenReturn(DataType.INT);
    when(comparisonForwardIndex.createContext()).thenReturn(null);
    when(comparisonForwardIndex.getInt(anyInt(), any())).thenAnswer(invocation -> {
      int docId = invocation.getArgument(0);
      // Return actual timestamp values if provided, otherwise default values
      if (timestamps != null && docId < timestamps.length) {
        return timestamps[docId];
      }
      return MOCK_FALLBACK_BASE_OFFSET + (docId * 100);
    });
    when(comparisonDataSource.getForwardIndex()).thenReturn(comparisonForwardIndex);
    DataSourceMetadata comparisonDataSourceMetadata = mock(DataSourceMetadata.class);
    when(comparisonDataSourceMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(COMPARISON_COLUMNS.get(0), DataType.INT, true));
    when(comparisonDataSource.getDataSourceMetadata()).thenReturn(comparisonDataSourceMetadata);

    // Set up data source mapping - IMPORTANT: anyString() must be registered FIRST,
    // then specific matchers override it (Mockito uses last matching stub)
    when(segment.getDataSource(anyString())).thenReturn(primaryKeyDataSource); // Default fallback first
    when(segment.getDataSource(eq(PRIMARY_KEY_COLUMNS.get(0)))).thenReturn(primaryKeyDataSource);
    when(segment.getDataSource(eq(COMPARISON_COLUMNS.get(0)))).thenReturn(comparisonDataSource);

    // Mock segment metadata with proper total docs and column metadata
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    long creationTimeMs = System.currentTimeMillis();
    when(segmentMetadata.getIndexCreationTime()).thenReturn(creationTimeMs);
    when(segmentMetadata.getZkCreationTime()).thenReturn(creationTimeMs);
    when(segmentMetadata.getTotalDocs()).thenReturn(primaryKeys != null ? primaryKeys.size() : 0);

    // Mock column metadata for primary key and comparison columns
    TreeMap<String, ColumnMetadata> columnMetadataMap = new TreeMap<>();
    ColumnMetadata primaryKeyColumnMetadata = mock(ColumnMetadata.class);
    when(primaryKeyColumnMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(PRIMARY_KEY_COLUMNS.get(0), DataType.INT, true));
    ColumnMetadata comparisonColumnMetadata = mock(ColumnMetadata.class);
    when(comparisonColumnMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(COMPARISON_COLUMNS.get(0), DataType.INT, true));
    columnMetadataMap.put(PRIMARY_KEY_COLUMNS.get(0), primaryKeyColumnMetadata);
    columnMetadataMap.put(COMPARISON_COLUMNS.get(0), comparisonColumnMetadata);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(columnMetadataMap);
    when(segmentMetadata.getColumnMetadataFor(COMPARISON_COLUMNS.get(0))).thenReturn(comparisonColumnMetadata);

    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);
    return segment;
  }

  /// Creates a real ImmutableSegment with actual data on disk.
  /// This avoids the complexity of mocking data sources for RecordInfoReader.
  ///
  /// @param primaryKeys array of primary key values
  /// @param timestamps array of timestamp/comparison values
  /// @param validDocIds bitmap to track valid doc IDs (will be populated)
  /// @return a real ImmutableSegmentImpl that can be read by RecordInfoReader
  private ImmutableSegmentImpl createRealSegment(int[] primaryKeys, int[] timestamps,
      ThreadSafeMutableRoaringBitmap validDocIds)
      throws Exception {
    return createRealSegment("segment_" + (_segmentCounter++), primaryKeys, timestamps, validDocIds);
  }

  private ImmutableSegmentImpl createRealSegment(String segmentName, int[] primaryKeys, int[] timestamps,
      ThreadSafeMutableRoaringBitmap validDocIds)
      throws Exception {
    File segmentOutputDir = new File(SEGMENT_DIR, segmentName);

    // Create rows with primary key and timestamp data
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < primaryKeys.length; i++) {
      GenericRow row = new GenericRow();
      row.putValue(PRIMARY_KEY_COLUMNS.get(0), primaryKeys[i]);
      row.putValue(COMPARISON_COLUMNS.get(0), timestamps[i]);
      rows.add(row);
      validDocIds.add(i);
    }

    // Configure segment generation
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(SEGMENT_TABLE_CONFIG, SEGMENT_SCHEMA);
    config.setOutDir(segmentOutputDir.getAbsolutePath());
    config.setSegmentName(segmentName);
    config.setTableName(RAW_TABLE_NAME);

    // Build the segment
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();

    // Load and return the segment
    File segmentDir = new File(segmentOutputDir, segmentName);
    ImmutableSegmentImpl segment =
        (ImmutableSegmentImpl) ImmutableSegmentLoader.load(segmentDir, ReadMode.mmap);

    return segment;
  }

  private static ImmutableSegmentImpl mockUploadedImmutableSegment(String suffix,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      List<PrimaryKey> primaryKeys, Long creationTimeMs) {
    if (creationTimeMs == null) {
      creationTimeMs = System.currentTimeMillis();
    }
    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    when(segment.getSegmentName()).thenReturn(getUploadedRealtimeSegmentName(creationTimeMs, suffix));
    when(segment.getValidDocIds()).thenReturn(validDocIds);
    when(segment.getQueryableDocIds()).thenReturn(queryableDocIds);
    DataSource dataSource = mock(DataSource.class);
    when(segment.getDataSource(anyString())).thenReturn(dataSource);
    ForwardIndexReader forwardIndex = mock(ForwardIndexReader.class);
    when(forwardIndex.isSingleValue()).thenReturn(true);
    when(forwardIndex.getStoredType()).thenReturn(DataType.INT);
    when(forwardIndex.getInt(anyInt(), any())).thenAnswer(
        invocation -> primaryKeys.get(invocation.getArgument(0)).getValues()[0]);
    when(dataSource.getForwardIndex()).thenReturn(forwardIndex);
    DataSourceMetadata uploadedDataSourceMetadata = mock(DataSourceMetadata.class);
    when(uploadedDataSourceMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(PRIMARY_KEY_COLUMNS.get(0), DataType.INT, true));
    when(dataSource.getDataSourceMetadata()).thenReturn(uploadedDataSourceMetadata);
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(creationTimeMs);
    when(segmentMetadata.getZkCreationTime()).thenReturn(creationTimeMs);
    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);
    return segment;
  }

  private static ImmutableSegmentImpl mockImmutableSegmentWithEndTime(int sequenceNumber,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      List<PrimaryKey> primaryKeys, List<String> comparisonColumns, Comparable endTime, MutableRoaringBitmap snapshot) {
    ImmutableSegmentImpl segment = mockImmutableSegment(sequenceNumber, validDocIds, queryableDocIds, primaryKeys);
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap() {{
        this.put(comparisonColumns.get(0), columnMetadata);
      }});
    when(segmentMetadata.getColumnMetadataFor(comparisonColumns.get(0))).thenReturn(columnMetadata);
    doReturn(endTime).when(columnMetadata).getMaxValue();
    if (snapshot != null) {
      when(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)).thenReturn(snapshot);
    } else {
      when(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)).thenReturn(
          validDocIds.getMutableRoaringBitmap());
    }
    return segment;
  }

  private static ImmutableSegmentImpl mockImmutableSegmentWithSegmentMetadata(int sequenceNumber,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      List<PrimaryKey> primaryKeys, SegmentMetadataImpl segmentMetadata, MutableRoaringBitmap snapshot) {
    ImmutableSegmentImpl segment = mockImmutableSegment(sequenceNumber, validDocIds, queryableDocIds, primaryKeys);
    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)).thenReturn(snapshot);
    return segment;
  }

  private static EmptyIndexSegment mockEmptySegment(int sequenceNumber) {
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn(getSegmentName(sequenceNumber));
    return new EmptyIndexSegment(segmentMetadata);
  }

  private static MutableSegment mockMutableSegment(int sequenceNumber, ThreadSafeMutableRoaringBitmap validDocIds,
      ThreadSafeMutableRoaringBitmap queryableDocIds) {
    MutableSegment segment = mock(MutableSegment.class);
    when(segment.getSegmentName()).thenReturn(getSegmentName(sequenceNumber));
    when(segment.getQueryableDocIds()).thenReturn(queryableDocIds);
    when(segment.getValidDocIds()).thenReturn(validDocIds);
    return segment;
  }

  private static MutableSegment mockMutableSegmentWithDataSource(int sequenceNumber,
      ThreadSafeMutableRoaringBitmap validDocIds, ThreadSafeMutableRoaringBitmap queryableDocIds,
      int[] primaryKeys) {
    MutableSegment segment = mock(MutableSegment.class);
    when(segment.getSegmentName()).thenReturn(getSegmentName(sequenceNumber));
    when(segment.getQueryableDocIds()).thenReturn(queryableDocIds);
    when(segment.getValidDocIds()).thenReturn(validDocIds);

    DataSource dataSource = mock(DataSource.class);
    ForwardIndexReader forwardIndex = mock(ForwardIndexReader.class);
    when(forwardIndex.isSingleValue()).thenReturn(true);
    when(forwardIndex.getStoredType()).thenReturn(DataType.INT);
    when(forwardIndex.getInt(anyInt(), any())).thenAnswer(invocation -> {
      int docId = invocation.getArgument(0);
      if (primaryKeys != null && docId < primaryKeys.length) {
        return primaryKeys[docId];
      }
      return docId;
    });
    when(dataSource.getForwardIndex()).thenReturn(forwardIndex);
    DataSourceMetadata mutableDataSourceMetadata = mock(DataSourceMetadata.class);
    when(mutableDataSourceMetadata.getFieldSpec()).thenReturn(
        new DimensionFieldSpec(PRIMARY_KEY_COLUMNS.get(0), DataType.INT, true));
    when(dataSource.getDataSourceMetadata()).thenReturn(mutableDataSourceMetadata);

    when(segment.getDataSource(anyString())).thenReturn(dataSource);
    when(segment.getDataSource(PRIMARY_KEY_COLUMNS.get(0))).thenReturn(dataSource);

    return segment;
  }

  private static String getSegmentName(int sequenceNumber) {
    return new LLCSegmentName(RAW_TABLE_NAME, 0, sequenceNumber, System.currentTimeMillis()).toString();
  }

  private static String getUploadedRealtimeSegmentName(long creationTimeMs, String suffix) {
    return new UploadedRealtimeSegmentName(RAW_TABLE_NAME, 0, creationTimeMs, "uploaded", suffix).toString();
  }

  private static PrimaryKey makePrimaryKey(int value) {
    return new PrimaryKey(new Object[]{value});
  }

  private static void checkRecordLocation(Map<Object, RecordLocation> recordLocationMap, int keyValue,
      IndexSegment segment, int docId, int comparisonValue, HashFunction hashFunction) {
    RecordLocation recordLocation =
        recordLocationMap.get(HashUtils.hashPrimaryKey(makePrimaryKey(keyValue), hashFunction));
    assertNotNull(recordLocation);
    assertSame(recordLocation.getSegment(), segment);
    assertEquals(recordLocation.getDocId(), docId);
    // Handle both IntWrapper and Integer comparison values
    Object actualComparisonValue = recordLocation.getComparisonValue();
    if (actualComparisonValue instanceof IntWrapper) {
      assertEquals(((IntWrapper) actualComparisonValue)._value, comparisonValue);
    } else if (actualComparisonValue instanceof Integer) {
      assertEquals(((Integer) actualComparisonValue).intValue(), comparisonValue);
    } else {
      fail("Unexpected comparison value type: " + actualComparisonValue.getClass());
    }
  }

  @Test
  public void testAddRecord()
      throws IOException {
    verifyAddRecord(HashFunction.NONE);
    verifyAddRecord(HashFunction.MD5);
    verifyAddRecord(HashFunction.MURMUR3);
  }

  private void verifyAddRecord(HashFunction hashFunction)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add the first segment
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] timestamps = new int[]{100, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegment(1, validDocIds1, null, getPrimaryKeyList(numRecords, primaryKeys));
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoList(numRecords, primaryKeys, timestamps, null).iterator());

    // Update records from the second segment
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment2 = mockMutableSegment(1, validDocIds2, null);
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 0, new IntWrapper(100), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    // segment2: 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(2), 1, new IntWrapper(120), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});

    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(1), 2, new IntWrapper(100), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});

    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(0), 3, new IntWrapper(100), false));

    // segment1: 1 -> {1, 120}
    // segment2: 0 -> {3, 100}, 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment2, 3, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 3});

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Add record should be no-op
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(0), 4, new IntWrapper(120), false));
    // segment1: 1 -> {1, 120}
    // segment2: 0 -> {3, 100}, 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment2, 3, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 3});

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  @Test
  public void testAddOutOfOrderRecord()
      throws IOException {
    verifyAddOutOfOrderRecord(HashFunction.NONE);
    verifyAddOutOfOrderRecord(HashFunction.MD5);
    verifyAddOutOfOrderRecord(HashFunction.MURMUR3);
  }

  private void verifyAddOutOfOrderRecord(HashFunction hashFunction)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add the first segment
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] timestamps = new int[]{100, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegment(1, validDocIds1, null, getPrimaryKeyList(numRecords, primaryKeys));
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoList(numRecords, primaryKeys, timestamps, null).iterator());

    // Update records from the second segment
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment2 = mockMutableSegment(1, validDocIds2, null);

    // new record, should return false for out of order event
    boolean isOutOfOrderRecord =
        !upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 0, new IntWrapper(100), false));
    assertFalse(isOutOfOrderRecord);

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    // segment2: 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    // send an out-of-order event, should return true for orderness of event
    isOutOfOrderRecord =
        !upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(2), 1, new IntWrapper(80), false));
    assertTrue(isOutOfOrderRecord);

    // ordered event for an existing key
    isOutOfOrderRecord =
        !upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(2), 1, new IntWrapper(150), false));
    assertFalse(isOutOfOrderRecord);

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 3 -> {0, 100}, 2 -> {1, 150}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 150, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});

    // Close the metadata manager
    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testPreloadSegment() {
    verifyPreloadSegment(HashFunction.NONE);
    verifyPreloadSegment(HashFunction.MD5);
    verifyPreloadSegment(HashFunction.MURMUR3);
  }

  private void verifyPreloadSegment(HashFunction hashFunction) {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add the first segment
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] timestamps = new int[]{100, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegment(1, validDocIds1, null, getPrimaryKeyList(numRecords, primaryKeys));
    // Preloading segment adds the segment without checking for upsert.
    upsertMetadataManager.doPreloadSegment(segment1, validDocIds1, null,
        getRecordInfoList(numRecords, primaryKeys, timestamps, null).iterator());

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});

    // Add the 2nd segment
    // segment2: 0 -> {0, 1}, 1 -> {1, 2}
    numRecords = 2;
    primaryKeys = new int[]{0, 1};
    timestamps = new int[]{1, 2};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 =
        mockImmutableSegment(2, validDocIds2, null, getPrimaryKeyList(numRecords, primaryKeys));
    upsertMetadataManager.doPreloadSegment(segment2, validDocIds2, null,
        getRecordInfoList(numRecords, primaryKeys, timestamps, null).iterator());

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    // segment2: 0 -> {0, 1}, 1 -> {1, 2}
    // segment2 was preloaded, so new locations got put in tracking map w/o checking on comparison values.
    checkRecordLocation(recordLocationMap, 0, segment2, 0, 1, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment2, 1, 2, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
  }

  @Test
  public void testPreloadSegmentOutOfTTL() {
    _contextBuilder.setEnableSnapshot(true).setMetadataTTL(30);
    verifyPreloadSegmentOutOfTTL(HashFunction.NONE);
    verifyPreloadSegmentOutOfTTL(HashFunction.MD5);
    verifyPreloadSegmentOutOfTTL(HashFunction.MURMUR3);
  }

  private void verifyPreloadSegmentOutOfTTL(HashFunction hashFunction) {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] docIds = new int[]{0, 1, 2};
    ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
    MutableRoaringBitmap snapshot = new MutableRoaringBitmap();
    snapshot.add(docIds);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds, null, getPrimaryKeyList(numRecords, primaryKeys),
            COMPARISON_COLUMNS, 80, snapshot);

    upsertMetadataManager.setWatermark(60);
    upsertMetadataManager.doPreloadSegment(segment1);
    assertEquals(recordLocationMap.keySet().size(), 3);
    for (int key : primaryKeys) {
      assertTrue(recordLocationMap.containsKey(HashUtils.hashPrimaryKey(makePrimaryKey(key), hashFunction)),
          String.valueOf(key));
    }

    // Bump up the watermark, so that segment2 gets out of TTL and is skipped.
    upsertMetadataManager.setWatermark(120);
    primaryKeys = new int[]{10, 11, 12};
    ImmutableSegmentImpl segment2 =
        mockImmutableSegmentWithEndTime(1, validDocIds, null, getPrimaryKeyList(numRecords, primaryKeys),
            COMPARISON_COLUMNS, 80, snapshot);
    upsertMetadataManager.doPreloadSegment(segment2);
    assertEquals(recordLocationMap.keySet().size(), 3);
    for (int key : primaryKeys) {
      assertFalse(recordLocationMap.containsKey(HashUtils.hashPrimaryKey(makePrimaryKey(key), hashFunction)),
          String.valueOf(key));
    }
  }

  /// Regression test: when preloading an immutable segment whose validDocIds snapshot is empty and the table is
  /// configured with a deleteRecordColumn, doPreloadSegment's fast path must initialize queryableDocIds to an
  /// empty bitmap (not null). Passing null would set \_queryableDocIds = null on the segment, causing subsequent
  /// doTakeSnapshot rounds to skip persisting the queryableDocIds bitmap file and leaving the on-disk snapshot
  /// frozen at its pre-restart contents.
  @Test
  public void testPreloadSegmentEmptyValidDocIdsWithDeleteColumn() {
    _contextBuilder.setEnableSnapshot(true).setDeleteRecordColumn(DELETE_RECORD_COLUMN);
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());

    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    when(segment.getSegmentName()).thenReturn("emptyValidDocIdsSegment");
    when(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)).thenReturn(
        new MutableRoaringBitmap());

    upsertMetadataManager.preloadSegment(segment);

    ArgumentCaptor<ThreadSafeMutableRoaringBitmap> validDocIdsCaptor =
        ArgumentCaptor.forClass(ThreadSafeMutableRoaringBitmap.class);
    ArgumentCaptor<ThreadSafeMutableRoaringBitmap> queryableDocIdsCaptor =
        ArgumentCaptor.forClass(ThreadSafeMutableRoaringBitmap.class);
    verify(segment).enableUpsert(eq(upsertMetadataManager), validDocIdsCaptor.capture(),
        queryableDocIdsCaptor.capture());
    assertNotNull(validDocIdsCaptor.getValue());
    assertTrue(validDocIdsCaptor.getValue().getMutableRoaringBitmap().isEmpty());
    assertNotNull(queryableDocIdsCaptor.getValue(),
        "queryableDocIds must be non-null when deleteRecordColumn is configured");
    assertTrue(queryableDocIdsCaptor.getValue().getMutableRoaringBitmap().isEmpty());
  }

  /// Companion to [#testPreloadSegmentEmptyValidDocIdsWithDeleteColumn]: when deleteRecordColumn is not
  /// configured, the fast path should still pass null for queryableDocIds since queryable tracking is disabled.
  @Test
  public void testPreloadSegmentEmptyValidDocIdsWithoutDeleteColumn() {
    _contextBuilder.setEnableSnapshot(true);
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());

    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    when(segment.getSegmentName()).thenReturn("emptyValidDocIdsSegment");
    when(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)).thenReturn(
        new MutableRoaringBitmap());

    upsertMetadataManager.preloadSegment(segment);

    ArgumentCaptor<ThreadSafeMutableRoaringBitmap> queryableDocIdsCaptor =
        ArgumentCaptor.forClass(ThreadSafeMutableRoaringBitmap.class);
    verify(segment).enableUpsert(eq(upsertMetadataManager), any(ThreadSafeMutableRoaringBitmap.class),
        queryableDocIdsCaptor.capture());
    assertNull(queryableDocIdsCaptor.getValue(),
        "queryableDocIds must be null when deleteRecordColumn is not configured");
  }

  @Test
  public void testAddRecordWithDeleteColumn()
      throws IOException {
    _contextBuilder.setDeleteRecordColumn(DELETE_RECORD_COLUMN);
    verifyAddRecordWithDeleteColumn(HashFunction.NONE);
    verifyAddRecordWithDeleteColumn(HashFunction.MD5);
    verifyAddRecordWithDeleteColumn(HashFunction.MURMUR3);
  }

  private void verifyAddRecordWithDeleteColumn(HashFunction hashFunction)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    // queryableDocIds is same as validDocIds in the absence of delete markers
    // Add the first segment
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] timestamps = new int[]{100, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegment(1, validDocIds1, queryableDocIds1, getPrimaryKeyList(numRecords, primaryKeys));
    upsertMetadataManager.addSegment(segment1, validDocIds1, queryableDocIds1,
        getRecordInfoList(numRecords, primaryKeys, timestamps, null).iterator());

    // Update records from the second segment
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment2 = mockMutableSegment(1, validDocIds2, queryableDocIds2);
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 0, new IntWrapper(100), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    // segment2: 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    // Mark a record with latest value in segment1 as deleted
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(2), 1, new IntWrapper(120), true));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    // Mark a record with latest value in segment2 as deleted
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 2, new IntWrapper(150), true));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {2, 150}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 2, 150, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1, 2});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{});

    // Revive a deleted primary key (by providing a larger comparisonValue)
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 3, new IntWrapper(200), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {3, 200}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 200, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1, 3});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{3});

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Add record should be no-op
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(0), 4, new IntWrapper(120), false));
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {3, 200}
    checkRecordLocation(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocation(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 200, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1, 3});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{3});

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  @Test
  public void testRemoveExpiredDeletedKeys()
      throws IOException {
    _contextBuilder.setDeleteRecordColumn(DELETE_RECORD_COLUMN).setDeletedKeysTTL(20);
    verifyRemoveExpiredDeletedKeys(HashFunction.NONE);
    verifyRemoveExpiredDeletedKeys(HashFunction.MD5);
    verifyRemoveExpiredDeletedKeys(HashFunction.MURMUR3);
  }

  private void verifyRemoveExpiredDeletedKeys(HashFunction hashFunction)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0,
            _contextBuilder.setHashFunction(hashFunction).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add the first segment
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    int numRecords = 3;
    int[] primaryKeys = new int[]{0, 1, 2};
    int[] timestamps = new int[]{100, 120, 100};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegment(1, validDocIds1, queryableDocIds1, getPrimaryKeyList(numRecords, primaryKeys));
    upsertMetadataManager.addSegment(segment1, validDocIds1, queryableDocIds1,
        getRecordInfoListForTTL(numRecords, primaryKeys, timestamps, null).iterator());

    // Update records from the second segment
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment2 = mockMutableSegment(1, validDocIds2, queryableDocIds2);
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 0, new Integer(100), false));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}, 2 -> {2, 100}
    // segment2: 3 -> {0, 100}
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 100, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    // Mark a record with latest value in segment1 as deleted (outside TTL-window)
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(2), 1, new Integer(120), true));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {0, 100}
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 3, segment2, 0, 100, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{0});

    // Mark a record with latest value in segment2 as deleted (within TTL window)
    upsertMetadataManager.addRecord(segment2, new RecordInfo(makePrimaryKey(3), 2, new Integer(150), true));

    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 2 -> {1, 120}, 3 -> {2, 150}
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 2, segment2, 1, 120, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 3, segment2, 2, 150, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{1, 2});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{});

    // delete-key segment2: 2 -> {1, 120}
    upsertMetadataManager.removeExpiredPrimaryKeys();
    // segment1: 0 -> {0, 100}, 1 -> {1, 120}
    // segment2: 3 -> {2, 150}
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, hashFunction);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 120, hashFunction);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{2});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{});

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  private void verifyRemoveExpiredPrimaryKeys(Comparable earlierComparisonValue, Comparable largerComparisonValue)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, ConcurrentMapPartitionUpsertMetadataManager.RecordLocation> recordLocationMap =
        upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add record to update largestSeenTimestamp, largest seen timestamp: earlierComparisonValue
    ThreadSafeMutableRoaringBitmap validDocIds0 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment0 = mockMutableSegment(1, validDocIds0, null);
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(10), 1, earlierComparisonValue, false));
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 80);

    // Add a segment with segmentEndTime = earlierComparisonValue, so it will not be skipped
    int numRecords = 4;
    int[] primaryKeys = new int[]{0, 1, 2, 3};
    Number[] timestamps = new Number[]{100, 100, 120, 80};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds1, null, primaryKeys1, COMPARISON_COLUMNS, earlierComparisonValue,
            null);

    // load segment1.
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListForTTL(numRecords, primaryKeys, timestamps).iterator());
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 3, segment1, 3, 80, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    // The watermark is updated by segment's max comparison value, although segment1 has a few docs with larger
    // comparison values. This segment is created to simplify the tests here and it shouldn't exist in real world env.
    assertEquals(upsertMetadataManager.getWatermark(), 80);

    // Add record to update largestSeenTimestamp, largest seen timestamp: largerComparisonValue
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(10), 0, largerComparisonValue, false));
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 3, segment1, 3, 80, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 0, 120, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 120);

    // records before (largest seen timestamp - TTL) are expired and removed from upsertMetadata.
    upsertMetadataManager.removeExpiredPrimaryKeys();
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 0, 120, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 120);

    // ValidDocIds for out-of-ttl records should not be removed.
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2, 3});

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  private void verifyAddMultipleSegmentsWithOneOutOfTTL()
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, ConcurrentMapPartitionUpsertMetadataManager.RecordLocation> recordLocationMap =
        upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add record to update largestSeenTimestamp, largest seen timestamp: 80
    ThreadSafeMutableRoaringBitmap validDocIds0 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment0 = mockMutableSegment(1, validDocIds0, null);
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(10), 1, new Double(80), false));
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);

    // Add a segment with segmentEndTime = 80, so it will not be skipped
    int numRecords = 4;
    int[] primaryKeys = new int[]{0, 1, 2, 3};
    Number[] timestamps = new Number[]{100, 100, 120, 80};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds1, null, primaryKeys1, COMPARISON_COLUMNS, new Double(80), null);

    // load segment1 with segmentEndTime: 80, largest seen timestamp: 80. the segment will be loaded.
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListForTTL(numRecords, primaryKeys, timestamps).iterator());
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocationForTTL(recordLocationMap, 0, segment1, 0, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 3, segment1, 3, 80, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2, 3});
    assertEquals(upsertMetadataManager.getWatermark(), 80);

    // Add record to update largestSeenTimestamp, largest seen timestamp: 120
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(0), 0, new Double(120), false));
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{1, 2, 3});
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocationForTTL(recordLocationMap, 0, segment0, 0, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 3, segment1, 3, 80, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 120);

    // Add an out-of-ttl segment, verify all the invalid docs should not show up again.
    // Add a segment with segmentEndTime: 80, largest seen timestamp: 120. the segment will be skipped.
    List<PrimaryKey> primaryKeys2 = getPrimaryKeyList(numRecords, new int[]{100, 101, 102, 103});
    int[] docIds2 = new int[]{0, 1};
    MutableRoaringBitmap validDocIdsOnDiskBitmap2 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap2.add(docIds2);
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 =
        mockImmutableSegmentWithEndTime(1, validDocIds2, null, primaryKeys2, COMPARISON_COLUMNS, new Double(80),
            validDocIdsOnDiskBitmap2);
    upsertMetadataManager.addSegment(segment2);
    // out of ttl segment should not be added to recordLocationMap
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocationForTTL(recordLocationMap, 0, segment0, 0, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 1, segment1, 1, 100, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 2, segment1, 2, 120, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 3, segment1, 3, 80, HashFunction.NONE);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 120);

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  private void verifyAddSegmentOutOfTTLWithRecordDelete()
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    // Add the first segment, it will not be skipped
    int numRecords = 6;
    int[] primaryKeys = new int[]{0, 1, 2, 0, 1, 0};
    int[] timestamps = new int[]{100, 100, 100, 80, 120, 100};
    boolean[] deleteFlags = new boolean[]{false, false, false, true, true, false};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);

    int[] docIds1 = new int[]{2, 4, 5};
    MutableRoaringBitmap validDocIdsOnDiskBitmap1 = new MutableRoaringBitmap();
    validDocIdsOnDiskBitmap1.add(docIds1);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds1, queryableDocIds1, primaryKeys1, COMPARISON_COLUMNS,
            new Double(120), validDocIdsOnDiskBitmap1);

    // get recordInfo from validDocIdsOnDiskBitmap.
    // segment1 snapshot: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    List<RecordInfo> recordInfoList1;
    recordInfoList1 = getRecordInfoList(validDocIdsOnDiskBitmap1, primaryKeys, timestamps, deleteFlags);

    upsertMetadataManager.addSegment(segment1, validDocIds1, queryableDocIds1, recordInfoList1.iterator());
    trackedSegments.add(segment1);
    // segment1: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 0, segment1, 5, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4, 5});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 5});

    // Add the second segment, it will be skipped.
    numRecords = 5;
    primaryKeys = new int[]{0, 1, 2, 3, 4};
    timestamps = new int[]{40, 40, 40, 40, 40};
    deleteFlags = new boolean[]{false, false, true, false, true};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableRoaringBitmap validDocIdsOnDiskBitmap2 = new MutableRoaringBitmap();

    int[] docIds2 = new int[]{3, 4};
    validDocIdsOnDiskBitmap2.add(docIds2);
    ImmutableSegmentImpl segment2 =
        mockImmutableSegmentWithEndTime(2, validDocIds2, queryableDocIds2, getPrimaryKeyList(numRecords, primaryKeys),
            COMPARISON_COLUMNS, new Double(40), validDocIdsOnDiskBitmap2);

    // get recordInfo from validDocIdsOnDiskBitmap.
    // segment2 snapshot: 3 -> {3, 40}, 4 -> {4, 40}
    // segment1 snapshot: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    List<RecordInfo> recordInfoList2;
    recordInfoList2 = getRecordInfoList(validDocIdsOnDiskBitmap2, primaryKeys, timestamps, deleteFlags);

    upsertMetadataManager.addSegment(segment2, validDocIds2, queryableDocIds2, recordInfoList2.iterator());
    trackedSegments.add(segment2);

    // segment1: 0 -> {5, 100}, 1 -> {4, 120}, 2 -> {2, 100}
    // segment2: 3 -> {3, 40}, 4 -> {4, 40}
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocation(recordLocationMap, 0, segment1, 5, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 1, segment1, 4, 120, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 2, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, segment2, 3, 40, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 4, segment2, 4, 40, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 4, 5});
    assertEquals(validDocIds2.getMutableRoaringBitmap().toArray(), new int[]{3, 4});
    assertEquals(queryableDocIds1.getMutableRoaringBitmap().toArray(), new int[]{2, 5});
    assertEquals(queryableDocIds2.getMutableRoaringBitmap().toArray(), new int[]{3});

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  public void verifyGetQueryableDocIds(boolean isDeleteColumnNull, boolean[] deleteFlags,
      MutableRoaringBitmap validDocIdsOnDiskBitmap, MutableRoaringBitmap queryableDocIds) {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());

    try (MockedConstruction<PinotSegmentColumnReader> deleteColReader = mockConstruction(PinotSegmentColumnReader.class,
        (mockReader, context) -> {
          for (int i = 0; i < deleteFlags.length; i++) {
            when(mockReader.isNull(i)).thenReturn(isDeleteColumnNull);
            when(mockReader.getValue(i)).thenReturn(deleteFlags[i]);
          }
        })) {

      SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
      ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
      when(segmentMetadata.getTotalDocs()).thenReturn(deleteFlags.length);
      when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap() {{
          this.put(COMPARISON_COLUMNS.get(0), columnMetadata);
        }});
      when(segmentMetadata.getColumnMetadataFor(COMPARISON_COLUMNS.get(0))).thenReturn(columnMetadata);

      ImmutableSegmentImpl segment =
          mockImmutableSegmentWithSegmentMetadata(1, new ThreadSafeMutableRoaringBitmap(), null, null, segmentMetadata,
              validDocIdsOnDiskBitmap);
      assertEquals(upsertMetadataManager.getQueryableDocIds(segment, validDocIdsOnDiskBitmap), queryableDocIds);
    }
  }

  private void verifyAddSegmentOutOfTTL(Comparable comparisonValue)
      throws IOException {
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, _contextBuilder.build());
    Map<Object, ConcurrentMapPartitionUpsertMetadataManager.RecordLocation> recordLocationMap =
        upsertMetadataManager._primaryKeyToRecordLocationMap;

    // Add record to update largestSeenTimestamp, largest seen timestamp: comparisonValue
    ThreadSafeMutableRoaringBitmap validDocIds0 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment segment0 = mockMutableSegment(1, validDocIds0, null);
    upsertMetadataManager.addRecord(segment0, new RecordInfo(makePrimaryKey(10), 1, comparisonValue, false));
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 80);

    // add a segment with segmentEndTime = -1 so it will be skipped since it out-of-TTL
    int numRecords = 4;
    int[] primaryKeys = new int[]{0, 1, 2, 3};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeys1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithEndTime(1, validDocIds1, null, primaryKeys1, COMPARISON_COLUMNS, -1, null);

    // load segment1.
    upsertMetadataManager.addSegment(segment1);
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocationForTTL(recordLocationMap, 10, segment0, 1, 80, HashFunction.NONE);
    assertEquals(upsertMetadataManager.getWatermark(), 80);

    // Stop the metadata manager
    upsertMetadataManager.stop();

    // Close the metadata manager
    upsertMetadataManager.close();
  }

  // Add the following utils function since the Comparison column is a long value for TTL enabled upsert table.
  private List<RecordInfo> getRecordInfoListForTTL(int numRecords, int[] primaryKeys, Number[] timestamps) {
    List<RecordInfo> recordInfoList = new ArrayList<>();
    for (int i = 0; i < numRecords; i++) {
      recordInfoList.add(
          new RecordInfo(makePrimaryKey(primaryKeys[i]), i, new Double(timestamps[i].doubleValue()), false));
    }
    return recordInfoList;
  }

  // Add the following utils function since the Comparison column is a long value for TTL enabled upsert table.
  private static void checkRecordLocationForTTL(Map<Object, RecordLocation> recordLocationMap, int keyValue,
      IndexSegment segment, int docId, Number comparisonValue, HashFunction hashFunction) {
    RecordLocation recordLocation =
        recordLocationMap.get(HashUtils.hashPrimaryKey(makePrimaryKey(keyValue), hashFunction));
    assertNotNull(recordLocation);
    assertSame(recordLocation.getSegment(), segment);
    assertEquals(recordLocation.getDocId(), docId);
    assertEquals(((Number) recordLocation.getComparisonValue()).doubleValue(), comparisonValue.doubleValue());
  }

  @Test
  public void testHashPrimaryKey() {
    PrimaryKey pk = new PrimaryKey(new Object[]{"uuid-1", "uuid-2", "uuid-3"});
    assertEquals(BytesUtils.toHexString(((ByteArray) HashUtils.hashPrimaryKey(pk, HashFunction.MD5)).getBytes()),
        "6ca926be8c2d1d980acf48ba48418e24");
    assertEquals(BytesUtils.toHexString(((ByteArray) HashUtils.hashPrimaryKey(pk, HashFunction.MURMUR3)).getBytes()),
        "e4540494e43b27e312d01f33208c6a4e");
    // reorder
    pk = new PrimaryKey(new Object[]{"uuid-3", "uuid-2", "uuid-1"});
    assertEquals(BytesUtils.toHexString(((ByteArray) HashUtils.hashPrimaryKey(pk, HashFunction.MD5)).getBytes()),
        "fc2159b78d07f803fdfb0b727315a445");
    assertEquals(BytesUtils.toHexString(((ByteArray) HashUtils.hashPrimaryKey(pk, HashFunction.MURMUR3)).getBytes()),
        "37fab5ef0ea39711feabcdc623cb8a4e");
  }

  /// Use a wrapper class to ensure different value has different reference.
  private static class IntWrapper implements Comparable<IntWrapper> {
    final int _value;

    IntWrapper(int value) {
      _value = value;
    }

    @Override
    public int compareTo(IntWrapper o) {
      return Integer.compare(_value, o._value);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof IntWrapper)) {
        return false;
      }
      IntWrapper that = (IntWrapper) o;
      return _value == that._value;
    }

    @Override
    public int hashCode() {
      return _value;
    }
  }

  // Tests for upsert metadata reversion functionality
  @Test
  public void testPartialUpsertSameDocsReplacement() throws IOException {
    // Test partial upserts with old and new segments having same number of docs
    // This test verifies that when all keys are present, no reversion occurs
    PartialUpsertHandler mockPartialUpsertHandler = mock(PartialUpsertHandler.class);
    UpsertContext upsertContext = _contextBuilder.setPartialUpsertHandlerSupplier(() -> mockPartialUpsertHandler)
        .setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    int numRecords1 = 3;
    int[] primaryKeys1 = new int[]{1, 2, 3};
    int[] timestamps1 = new int[]{100, 200, 300};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords1; i++) {
      validDocIds1.add(i);
    }
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords1, primaryKeys1);
    ImmutableSegmentImpl segment1 = mockImmutableSegmentWithTimestamps(1, validDocIds1, null,
        primaryKeysList1, timestamps1);
    List<RecordInfo> recordInfoList1 = getRecordInfoListWithIntegerComparison(numRecords1, primaryKeys1,
        timestamps1, null);

    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 1, segment1, 0, 100, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment1, 1, 200, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, segment1, 2, 300, HashFunction.NONE);

    // Create new segment with same 3 records but updated timestamps
    int numRecords2 = 3;
    int[] primaryKeys2 = new int[]{1, 2, 3};
    int[] timestamps2 = new int[]{150, 250, 350};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords2; i++) {
      validDocIds2.add(i);
    }
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 = mockImmutableSegmentWithTimestamps(1, validDocIds2, null,
        primaryKeysList2, timestamps2);
    List<RecordInfo> recordInfoList2 = getRecordInfoListWithIntegerComparison(numRecords2, primaryKeys2,
        timestamps2, null);

    // Replace segment - should trigger reversion logic but no reversion needed since all keys are present
    upsertMetadataManager.replaceSegment(segment2, segment1);

    // Verify replacement - all records should be in new segment
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 1, segment2, 0, 150, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 250, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, segment2, 2, 350, HashFunction.NONE);

    // New segment should have all docs valid
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 3);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testPartialUpsertOldSegmentTriggerReversion()
      throws IOException {
    // Test partial upserts with consuming (mutable) segment being sealed - revert should be triggered
    // Note: Revert logic only applies when sealing a consuming segment, not for immutable segment replacement
    PartialUpsertHandler mockPartialUpsertHandler = mock(PartialUpsertHandler.class);
    UpsertContext upsertContext = _contextBuilder.setPartialUpsertHandlerSupplier(() -> mockPartialUpsertHandler)
        .setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    // Create a mutable (consuming) segment with 4 records - use mockMutableSegmentWithDataSource
    // to support removeSegment which needs to read primary keys
    int[] mutablePrimaryKeys = new int[]{1, 2, 3, 4};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment mutableSegment = mockMutableSegmentWithDataSource(1, validDocIds1, null, mutablePrimaryKeys);

    // Add records to the mutable segment
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(1), 0, 100, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(2), 1, 200, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(3), 2, 300, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(4), 3, 400, false));

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 4);
    assertEquals(validDocIds1.getMutableRoaringBitmap().getCardinality(), 4);

    int numRecords2 = 2;
    int[] primaryKeys2 = new int[]{1, 3};
    int[] timestamps2 = new int[]{150, 350};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 =
        mockImmutableSegmentWithTimestamps(1, validDocIds2, null, primaryKeysList2, timestamps2);

    // Replace mutable with immutable (consuming segment seal) - revert SHOULD be triggered
    upsertMetadataManager.replaceSegment(segment2, validDocIds2, null,
        getRecordInfoListWithIntegerComparison(numRecords2, primaryKeys2, timestamps2, null).iterator(),
        mutableSegment);

    assertEquals(recordLocationMap.size(), 2);
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 2);
    checkRecordLocation(recordLocationMap, 1, segment2, 0, 150, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, segment2, 1, 350, HashFunction.NONE);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testPartialUpsertOldSegmentLesserDocs() throws IOException {
    // Test partial upserts with old segment having fewer docs than new segment
    PartialUpsertHandler mockPartialUpsertHandler = mock(PartialUpsertHandler.class);
    UpsertContext upsertContext = _contextBuilder.setPartialUpsertHandlerSupplier(() -> mockPartialUpsertHandler)
        .setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    int numRecords1 = 2;
    int[] primaryKeys1 = new int[]{1, 2};
    int[] timestamps1 = new int[]{100, 200};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords1; i++) {
      validDocIds1.add(i);
    }
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords1, primaryKeys1);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithTimestamps(1, validDocIds1, null, primaryKeysList1, timestamps1);
    List<RecordInfo> recordInfoList1 =
        getRecordInfoListWithIntegerComparison(numRecords1, primaryKeys1, timestamps1, null);

    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 2);

    int numRecords2 = 4;
    int[] primaryKeys2 = new int[]{1, 2, 3, 4};
    int[] timestamps2 = new int[]{150, 250, 300, 400};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords2; i++) {
      validDocIds2.add(i);
    }
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 = mockImmutableSegmentWithTimestamps(1, validDocIds2, null,
        primaryKeysList2, timestamps2);
    upsertMetadataManager.replaceSegment(segment2, segment1);

    // Verify state after replacement - all records should be in new segment
    assertEquals(recordLocationMap.size(), 4);
    checkRecordLocation(recordLocationMap, 1, segment2, 0, 150, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 2, segment2, 1, 250, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 3, segment2, 2, 300, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 4, segment2, 3, 400, HashFunction.NONE);

    // New segment should have all docs valid
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 4);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testFullUpsertConsistencyNoneSameDocs() throws IOException {
    // Test full upserts with consistency=NONE and same number of docs
    UpsertContext upsertContext = _contextBuilder
        .setConsistencyMode(UpsertConfig.ConsistencyMode.NONE)
        .setDropOutOfOrderRecord(true)
        .build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    // Create old segment with 3 records
    int numRecords1 = 3;
    int[] primaryKeys1 = new int[]{10, 20, 30};
    int[] timestamps1 = new int[]{1000, 2000, 3000};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords1; i++) {
      validDocIds1.add(i);
    }
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords1, primaryKeys1);
    ImmutableSegmentImpl segment1 = mockImmutableSegmentWithTimestamps(1, validDocIds1, null,
        primaryKeysList1, timestamps1);
    List<RecordInfo> recordInfoList1 = getRecordInfoListWithIntegerComparison(numRecords1, primaryKeys1,
        timestamps1, null);

    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);

    int numRecords2 = 3;
    int[] primaryKeys2 = new int[]{10, 20, 30};
    int[] timestamps2 = new int[]{1500, 2500, 3500};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords2; i++) {
      validDocIds2.add(i);
    }
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 = mockImmutableSegmentWithTimestamps(1, validDocIds2, null,
        primaryKeysList2, timestamps2);
    upsertMetadataManager.replaceSegment(segment2, segment1);
    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 10, segment2, 0, 1500, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, segment2, 1, 2500, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, segment2, 2, 3500, HashFunction.NONE);
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 3);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testFullUpsertConsistencyNoneOldSegmentMoreDocs()
      throws Exception {
    // Test full upserts with consistency=NONE where old segment has more docs
    // Using real segments instead of mocks to avoid complex data source mocking
    UpsertContext upsertContext =
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    String segmentName = "test_segment";

    // Create first real segment with 3 records
    int[] primaryKeys1 = new int[]{10, 30, 40};
    int[] timestamps1 = new int[]{1500, 3500, 4000};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 = createRealSegment(segmentName, primaryKeys1, timestamps1, validDocIds1);

    upsertMetadataManager.addSegment(segment1);

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);

    // Create second real segment with 2 records (subset of first)
    int[] primaryKeys2 = new int[]{10, 30};
    int[] timestamps2 = new int[]{1600, 3600};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment2 = createRealSegment(segmentName, primaryKeys2, timestamps2, validDocIds2);

    // Replace segment - RecordInfoReader will read real data from segment2
    upsertMetadataManager.replaceSegment(segment2, segment1);

    assertEquals(recordLocationMap.size(), 2);
    checkRecordLocation(recordLocationMap, 10, segment2, 0, 1600, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, segment2, 1, 3600, HashFunction.NONE);
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 2);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();

    // Clean up real segments
    segment1.destroy();
    segment2.destroy();
  }

  @Test
  public void testFullUpsertRegularConsistencyMode()
      throws IOException {
    // Test full upserts with regular consistency mode (not NONE) - no reversion should occur
    UpsertContext upsertContext = _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.SNAPSHOT).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    int numRecords1 = 3;
    int[] primaryKeys1 = new int[]{100, 200, 300};
    int[] timestamps1 = new int[]{10000, 20000, 30000};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords1; i++) {
      validDocIds1.add(i);
    }
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords1, primaryKeys1);
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithTimestamps(1, validDocIds1, null, primaryKeysList1, timestamps1);
    List<RecordInfo> recordInfoList1 =
        getRecordInfoListWithIntegerComparison(numRecords1, primaryKeys1, timestamps1, null);

    upsertMetadataManager.addSegment(segment1, validDocIds1, null, recordInfoList1.iterator());

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);
    int numRecords2 = 1;
    int[] primaryKeys2 = new int[]{100};
    int[] timestamps2 = new int[]{15000};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords2; i++) {
      validDocIds2.add(i);
    }
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 =
        mockImmutableSegmentWithTimestamps(1, validDocIds2, null, primaryKeysList2, timestamps2);

    upsertMetadataManager.replaceSegment(segment2, segment1);

    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 100, segment2, 0, 15000, HashFunction.NONE);

    assertEquals(segment1.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 2);
    assertEquals(segment2.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 1);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @DataProvider
  public Object[][] consistencyModes() {
    return new Object[][]{
        {UpsertConfig.ConsistencyMode.NONE}, {UpsertConfig.ConsistencyMode.SYNC},
        {UpsertConfig.ConsistencyMode.SNAPSHOT}
    };
  }

  @Test(dataProvider = "consistencyModes")
  public void testUndoFailedReplaceSegment(UpsertConfig.ConsistencyMode consistencyMode)
      throws IOException {
    FailingReplaceManager upsertMetadataManager =
        new FailingReplaceManager(_contextBuilder.setConsistencyMode(consistencyMode).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    ImmutableSegmentImpl oldSegment = addMockSegment(upsertMetadataManager, 1, new int[]{10, 20, 30},
        new int[]{1000, 2000, 3000});

    // The replacement moves keys 10 and 20, then fails before key 30
    int[] primaryKeys = new int[]{10, 20, 30};
    int[] timestamps = new int[]{1000, 2000, 3000};
    ImmutableSegmentImpl segment = mockReplacement(upsertMetadataManager, primaryKeys, timestamps);
    upsertMetadataManager._failureIndex = 2;
    ImmutableSegmentImpl[] newerSegment = new ImmutableSegmentImpl[1];
    upsertMetadataManager._beforeRecord = index -> {
      if (index == 2) {
        // A newer row for moved key 20. Under NONE, the old segment's row for it is still valid.
        newerSegment[0] = addMockSegment(upsertMetadataManager, 2, new int[]{20}, new int[]{5000});
      }
    };
    SegmentReplaceUndoneException exception = expectThrows(SegmentReplaceUndoneException.class,
        () -> upsertMetadataManager.replaceSegment(segment, oldSegment));
    assertSame(exception.getCause(), upsertMetadataManager._failure);

    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 10, oldSegment, 0, 1000, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, newerSegment[0], 0, 5000, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, oldSegment, 2, 3000, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 2});
    assertEquals(newerSegment[0].getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0});

    // A newer row for a key the replacement had moved leaves exactly one valid row for it
    ImmutableSegmentImpl newestSegment = addMockSegment(upsertMetadataManager, 3, new int[]{10}, new int[]{7000});
    checkRecordLocation(recordLocationMap, 10, newestSegment, 0, 7000, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{2});

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test(dataProvider = "consistencyModes")
  public void testUndoFailedReplaceSegmentAfterKeysLeftMap(UpsertConfig.ConsistencyMode consistencyMode)
      throws IOException {
    FailingReplaceManager upsertMetadataManager = new FailingReplaceManager(
        _contextBuilder.setConsistencyMode(consistencyMode).setEnableSnapshot(true).setMetadataTTL(30).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    ImmutableSegmentImpl oldSegment = addMockSegment(upsertMetadataManager, 1, new int[]{10, 20, 30},
        new int[]{1000, 2000, 2040});
    upsertMetadataManager._largestSeenComparisonValue.set(2040);

    // The new segment holds two rows for key 10, and the second one keeps it
    int[] primaryKeys = new int[]{10, 10, 20, 30};
    int[] timestamps = new int[]{1000, 1000, 2000, 2040};
    ImmutableSegmentImpl segment = mockReplacement(upsertMetadataManager, primaryKeys, timestamps);
    upsertMetadataManager._failureIndex = 3;
    MutableSegment consumingSegment =
        mockMutableSegmentWithDataSource(2, new ThreadSafeMutableRoaringBitmap(), null, new int[]{20});
    upsertMetadataManager._beforeRecord = index -> {
      if (index == 3) {
        // Moved key 20 moves on to a newer consuming row, then the metadata TTL removes keys 10 and 20
        upsertMetadataManager.addRecord(consumingSegment, new RecordInfo(makePrimaryKey(20), 0, 2010, false));
        upsertMetadataManager._largestSeenComparisonValue.set(2045);
        upsertMetadataManager.doRemoveExpiredPrimaryKeys();
      }
    };
    expectThrows(SegmentReplaceUndoneException.class, () -> upsertMetadataManager.replaceSegment(segment, oldSegment));

    // Keys 10 and 20 stay out of the map. The old row of key 10 stays valid, as the metadata TTL keeps rows valid,
    // and key 20 keeps its single valid row in the consuming segment.
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 30, oldSegment, 2, 2040, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 2});
    assertEquals(consumingSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0});

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test(dataProvider = "consistencyModes")
  public void testUndoReplaceSegmentFailedAfterScan(UpsertConfig.ConsistencyMode consistencyMode)
      throws IOException {
    FailingReplaceManager upsertMetadataManager =
        new FailingReplaceManager(_contextBuilder.setConsistencyMode(consistencyMode).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    ImmutableSegmentImpl oldSegment = addMockSegment(upsertMetadataManager, 1, new int[]{10, 20, 30, 40, 50},
        new int[]{1000, 2000, 3000, 4000, 5000});

    // The new segment lacks keys 30, 40 and 50, so the replacement removes them, then fails
    ImmutableSegmentImpl segment =
        mockReplacement(upsertMetadataManager, new int[]{10, 20}, new int[]{1000, 2000});
    upsertMetadataManager._failAfterRemovingSegment = oldSegment;
    // Meanwhile, a segment with an older sequence number adds rows for them as new keys: older than the old row for key
    // 30, newer for key 40, and tied for key 50
    ImmutableSegmentImpl[] otherSegment = new ImmutableSegmentImpl[1];
    upsertMetadataManager._afterRemovingSegment = () -> otherSegment[0] =
        addMockSegment(upsertMetadataManager, 0, new int[]{30, 40, 50}, new int[]{2500, 4500, 5000});
    expectThrows(SegmentReplaceUndoneException.class, () -> upsertMetadataManager.replaceSegment(segment, oldSegment));

    // Each key keeps the row it would have kept had the rows been added with the old rows in the map: the old segment
    // wins the tie for key 50 with its newer sequence number
    assertEquals(recordLocationMap.size(), 5);
    checkRecordLocation(recordLocationMap, 10, oldSegment, 0, 1000, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, oldSegment, 1, 2000, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, oldSegment, 2, 3000, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 40, otherSegment[0], 1, 4500, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 50, oldSegment, 4, 5000, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2, 4});
    assertEquals(otherSegment[0].getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{1});

    // A newer row for key 30 leaves exactly one valid row for it
    ImmutableSegmentImpl newerSegment = addMockSegment(upsertMetadataManager, 3, new int[]{30}, new int[]{6000});
    checkRecordLocation(recordLocationMap, 30, newerSegment, 0, 6000, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 1, 4});

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test(dataProvider = "consistencyModes")
  public void testUndoFailedReplaceOfConsumingSegment(UpsertConfig.ConsistencyMode consistencyMode)
      throws IOException {
    FailingReplaceManager upsertMetadataManager =
        new FailingReplaceManager(_contextBuilder.setConsistencyMode(consistencyMode).build());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    // The mocked consuming segment reads each key as its comparison value
    int[] primaryKeys = new int[]{10, 20, 30};
    MutableSegment oldSegment =
        mockMutableSegmentWithDataSource(1, new ThreadSafeMutableRoaringBitmap(), null, primaryKeys);
    for (int docId = 0; docId < primaryKeys.length; docId++) {
      upsertMetadataManager.addRecord(oldSegment,
          new RecordInfo(makePrimaryKey(primaryKeys[docId]), docId, primaryKeys[docId], false));
    }

    // The commit moves keys 10 and 20, then fails
    ImmutableSegmentImpl segment = mockReplacement(upsertMetadataManager, primaryKeys, primaryKeys);
    upsertMetadataManager._failureIndex = 2;
    expectThrows(SegmentReplaceUndoneException.class, () -> upsertMetadataManager.replaceSegment(segment, oldSegment));

    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 10, oldSegment, 0, 10, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, oldSegment, 1, 20, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, oldSegment, 2, 30, HashFunction.NONE);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});
    assertTrue(segment.getValidDocIds().getMutableRoaringBitmap().isEmpty());

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testFailedReplaceSegmentNotUndone()
      throws IOException {
    // The new segment takes a key from another segment, has a newer row for a key, adds a key, or has other files
    assertFailedReplaceNotUndone(new int[]{10, 50}, new int[]{1000, 200}, 0L);
    assertFailedReplaceNotUndone(new int[]{10, 20}, new int[]{1000, 2500}, 0L);
    assertFailedReplaceNotUndone(new int[]{10, 60}, new int[]{1000, 6000}, 0L);
    assertFailedReplaceNotUndone(new int[]{10, 20}, new int[]{1000, 2000}, 1L);

    // A table that is inconsistent during consumption
    FailingReplaceManager inconsistentManager =
        new FailingReplaceManager(_contextBuilder.setDropOutOfOrderRecord(true).build());
    ImmutableSegmentImpl inconsistentOldSegment =
        addMockSegment(inconsistentManager, 1, new int[]{10, 20}, new int[]{1000, 2000});
    ImmutableSegmentImpl inconsistentSegment =
        mockReplacement(inconsistentManager, new int[]{10, 20}, new int[]{1000, 2000});
    inconsistentManager._failureIndex = 1;
    assertSame(expectThrows(RuntimeException.class,
        () -> inconsistentManager.replaceSegment(inconsistentSegment, inconsistentOldSegment)),
        inconsistentManager._failure);
    checkRecordLocation(inconsistentManager._primaryKeyToRecordLocationMap, 10, inconsistentSegment, 0, 1000,
        HashFunction.NONE);
    inconsistentManager.stop();
    inconsistentManager.close();
  }

  /// Replaces a segment holding keys 10 and 20 with the given records, while another segment holds key 50, and fails
  /// after the records. Checks that the changes stay as they are.
  private void assertFailedReplaceNotUndone(int[] primaryKeys, int[] timestamps, long crc)
      throws IOException {
    FailingReplaceManager upsertMetadataManager = new FailingReplaceManager(_contextBuilder.build());
    ImmutableSegmentImpl oldSegment =
        addMockSegment(upsertMetadataManager, 1, new int[]{10, 20}, new int[]{1000, 2000});
    addMockSegment(upsertMetadataManager, 2, new int[]{50}, new int[]{100});
    // The replacement fails at a third record, after the given ones
    ImmutableSegmentImpl segment = mockReplacement(upsertMetadataManager, Arrays.copyOf(primaryKeys, 3),
        Arrays.copyOf(timestamps, 3));
    when(segment.getSegmentMetadata().getCrc()).thenReturn(crc);
    upsertMetadataManager._failureIndex = 2;
    assertSame(expectThrows(RuntimeException.class, () -> upsertMetadataManager.replaceSegment(segment, oldSegment)),
        upsertMetadataManager._failure);
    checkRecordLocation(upsertMetadataManager._primaryKeyToRecordLocationMap, primaryKeys[1], segment, 1,
        timestamps[1], HashFunction.NONE);
    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testFailedUndoRethrowsReplaceFailure()
      throws IOException {
    FailingReplaceManager upsertMetadataManager = new FailingReplaceManager(_contextBuilder.build());
    ImmutableSegmentImpl oldSegment = addMockSegment(upsertMetadataManager, 1, new int[]{10, 20}, new int[]{1000,
        2000});
    ImmutableSegmentImpl segment =
        mockReplacement(upsertMetadataManager, new int[]{10, 20}, new int[]{1000, 2000});
    upsertMetadataManager._failureIndex = 1;
    RuntimeException undoFailure = new RuntimeException("Failed to undo");
    upsertMetadataManager._undoFailure = undoFailure;
    RuntimeException exception =
        expectThrows(RuntimeException.class, () -> upsertMetadataManager.replaceSegment(segment, oldSegment));
    assertSame(exception, upsertMetadataManager._failure);
    assertEquals(exception.getSuppressed(), new Throwable[]{undoFailure});
    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  private ImmutableSegmentImpl mockReplacement(FailingReplaceManager upsertMetadataManager, int[] primaryKeys,
      int[] timestamps) {
    upsertMetadataManager._recordInfos =
        getRecordInfoListWithIntegerComparison(primaryKeys.length, primaryKeys, timestamps, null);
    return mockImmutableSegmentWithTimestamps(1, new ThreadSafeMutableRoaringBitmap(), null,
        getPrimaryKeyList(primaryKeys.length, primaryKeys), timestamps);
  }

  private ImmutableSegmentImpl addMockSegment(ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager,
      int sequenceNumber, int[] primaryKeys, int[] timestamps) {
    ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment = mockImmutableSegmentWithTimestamps(sequenceNumber, validDocIds, null,
        getPrimaryKeyList(primaryKeys.length, primaryKeys), timestamps);
    upsertMetadataManager.addSegment(segment, validDocIds, null,
        getRecordInfoListWithIntegerComparison(primaryKeys.length, primaryKeys, timestamps, null).iterator());
    return segment;
  }

  /// Replaces a segment from the given records, running [#_beforeRecord] before each of them and failing at
  /// [#_failureIndex], or after removing the given segment's leftover keys and running [#_afterRemovingSegment].
  private static class FailingReplaceManager extends ConcurrentMapPartitionUpsertMetadataManager {
    final RuntimeException _failure = new RuntimeException("Failed to replace segment");

    List<RecordInfo> _recordInfos;
    int _failureIndex = Integer.MAX_VALUE;
    IntConsumer _beforeRecord = index -> {
    };
    IndexSegment _failAfterRemovingSegment;
    Runnable _afterRemovingSegment = () -> {
    };
    RuntimeException _undoFailure;

    FailingReplaceManager(UpsertContext context) {
      super(REALTIME_TABLE_NAME, 0, context);
    }

    @Override
    protected void doReplaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
      Iterator<RecordInfo> recordInfoIterator = new Iterator<>() {
        private int _index;

        @Override
        public boolean hasNext() {
          return _index < _recordInfos.size();
        }

        @Override
        public RecordInfo next() {
          _beforeRecord.accept(_index);
          if (_index == _failureIndex) {
            throw _failure;
          }
          return _recordInfos.get(_index++);
        }
      };
      // The mocked segment ignores enableUpsert(), so pass its own bitmap
      replaceSegment(segment, (ThreadSafeMutableRoaringBitmap) segment.getValidDocIds(), null, recordInfoIterator,
          oldSegment);
    }

    @Override
    protected boolean undoFailedReplaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
      if (_undoFailure != null) {
        throw _undoFailure;
      }
      return super.undoFailedReplaceSegment(segment, oldSegment);
    }

    @Override
    protected double getMaxComparisonValue(ImmutableSegmentImpl segment) {
      return 0;
    }

    @Override
    protected void removeSegment(IndexSegment segment, MutableRoaringBitmap validDocIds) {
      super.removeSegment(segment, validDocIds);
      if (segment == _failAfterRemovingSegment) {
        _afterRemovingSegment.run();
        throw _failure;
      }
    }
  }

  @Test
  public void testRevertOnlyAppliesForConsumingSegmentSeal()
      throws IOException {
    UpsertContext upsertContext =
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    int[] mutablePrimaryKeys = new int[]{10, 20, 30};
    ThreadSafeMutableRoaringBitmap validDocIdsMutable = new ThreadSafeMutableRoaringBitmap();
    MutableSegment mutableSegment = mockMutableSegmentWithDataSource(1, validDocIdsMutable, null, mutablePrimaryKeys);

    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(10), 0, Integer.valueOf(1000), false));
    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(20), 1, Integer.valueOf(2000), false));
    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(30), 2, Integer.valueOf(3000), false));

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);
    assertEquals(validDocIdsMutable.getMutableRoaringBitmap().getCardinality(), 3);

    int numRecords = 2;
    int[] primaryKeys = new int[]{10, 20};
    int[] timestamps = new int[]{1500, 2500};
    ThreadSafeMutableRoaringBitmap validDocIdsImmutable = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeysList = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl immutableSegment = mockImmutableSegmentWithTimestamps(1, validDocIdsImmutable, null,
        primaryKeysList, timestamps);

    // This should trigger the revert logic since old segment is mutable
    upsertMetadataManager.replaceSegment(immutableSegment, validDocIdsImmutable, null,
        getRecordInfoListWithIntegerComparison(numRecords, primaryKeys, timestamps, null).iterator(), mutableSegment);

    // After replacement, the records from immutable segment should be present
    assertEquals(recordLocationMap.size(), 2);
    checkRecordLocation(recordLocationMap, 10, immutableSegment, 0, 1500, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, immutableSegment, 1, 2500, HashFunction.NONE);

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @DataProvider
  public Object[][] metadataRevertFailureCases() {
    return new Object[][]{
        {ConsumingSegmentConsistencyModeListener.Mode.PROTECTED, false},
        {ConsumingSegmentConsistencyModeListener.Mode.PROTECTED, true},
        {ConsumingSegmentConsistencyModeListener.Mode.RESTRICTED, false},
        {ConsumingSegmentConsistencyModeListener.Mode.RESTRICTED, true}
    };
  }

  @Test(dataProvider = "metadataRevertFailureCases")
  public void testProtectedRevertFailuresAreReportedWithoutThrowing(ConsumingSegmentConsistencyModeListener.Mode mode,
      boolean replacement) {
    ConsumingSegmentConsistencyModeListener listener = ConsumingSegmentConsistencyModeListener.getInstance();
    ConsumingSegmentConsistencyModeListener.Mode originalMode = listener.getConsistencyMode();
    ServerMetrics originalMetrics = ServerMetrics.get();
    ServerMetrics metrics = mock(ServerMetrics.class);
    ServerMetrics.deregister();
    ServerMetrics.register(metrics);
    listener.setMode(mode);
    try {
      UpsertContext context = _contextBuilder.setDropOutOfOrderRecord(true).build();
      ConcurrentMapPartitionUpsertMetadataManager manager =
          spy(new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, context));
      MutableSegment segment = mock(MutableSegment.class);
      String segmentName = "testTable__0__1__0";
      when(segment.getSegmentName()).thenReturn(segmentName);
      ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
      validDocIds.add(0);
      when(segment.getValidDocIds()).thenReturn(validDocIds);
      manager._trackedSegments.add(segment);
      RuntimeException failure = new RuntimeException("removal failed");
      doThrow(failure).when(manager).removeSegment(eq(segment), any(MutableRoaringBitmap.class));

      Runnable removeOrReplaceSegment = () -> {
        if (replacement) {
          ImmutableSegmentImpl newSegment = mock(ImmutableSegmentImpl.class);
          when(newSegment.getSegmentName()).thenReturn(segmentName);
          manager.replaceSegment(newSegment, null, null, null, segment);
        } else {
          manager.removeSegment(segment);
        }
      };
      boolean report = mode == ConsumingSegmentConsistencyModeListener.Mode.PROTECTED;
      if (report) {
        removeOrReplaceSegment.run();
        if (!replacement) {
          assertFalse(manager._trackedSegments.contains(segment), "Failed revert must not prevent segment offload");
        }
      } else {
        RuntimeException thrown = expectThrows(RuntimeException.class, removeOrReplaceSegment::run);
        assertSame(thrown, failure, "Preserve the original failure outside protected revert");
      }
      verify(manager).removeSegment(eq(segment), any(MutableRoaringBitmap.class));
      verify(metrics, times(report ? 1 : 0))
          .addMeteredTableValue(REALTIME_TABLE_NAME, ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
      verify(context.getTableDataManager(), never()).addSegmentError(anyString(), any());
    } finally {
      listener.setMode(originalMode);
      ServerMetrics.deregister();
      ServerMetrics.register(originalMetrics);
    }
  }

  @DataProvider
  public Object[][] handledRevertFailureCases() {
    return new Object[][]{
        {"reader"}, {"bitmap"}, {"concurrent"}
    };
  }

  @Test(dataProvider = "handledRevertFailureCases")
  public void testHandledRevertFailuresKeepExistingBehavior(String failure) {
    ConsumingSegmentConsistencyModeListener listener = ConsumingSegmentConsistencyModeListener.getInstance();
    ConsumingSegmentConsistencyModeListener.Mode originalMode = listener.getConsistencyMode();
    ServerMetrics originalMetrics = ServerMetrics.get();
    ServerMetrics metrics = mock(ServerMetrics.class);
    ServerMetrics.deregister();
    ServerMetrics.register(metrics);
    listener.setMode(ConsumingSegmentConsistencyModeListener.Mode.PROTECTED);
    try {
      UpsertContext context = _contextBuilder.setDropOutOfOrderRecord(true).setHashFunction(HashFunction.NONE).build();
      ConcurrentMapPartitionUpsertMetadataManager manager =
          new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, context);
      ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
      validDocIds.add(0);
      MutableSegment segment = mockMutableSegmentWithDataSource(1, validDocIds, null, new int[]{10});
      ImmutableSegmentImpl previousSegment = mock(ImmutableSegmentImpl.class);
      when(previousSegment.getSegmentName()).thenReturn(getSegmentName(0));
      // A live segment: the revert reads its columns, so the destroy guard must let it through
      when(previousSegment.tryAcquireReadLock()).thenReturn(true);
      when(previousSegment.getValidDocIds()).thenReturn(
          failure.equals("bitmap") ? null : new ThreadSafeMutableRoaringBitmap());
      PrimaryKey key = makePrimaryKey(10);
      // "concurrent": the next consuming segment took the key while this segment was being replaced
      MutableSegment nextSegment = mock(MutableSegment.class);
      when(nextSegment.getSegmentName()).thenReturn(getSegmentName(2));
      boolean concurrent = failure.equals("concurrent");
      manager._primaryKeyToRecordLocationMap.put(key,
          concurrent ? new RecordLocation(nextSegment, 0, 300) : new RecordLocation(segment, 0, 200));
      manager._previousKeyToRecordLocationMap.put(key, new RecordLocation(previousSegment, 0, 100));
      manager._trackedSegments.add(segment);
      try (MockedConstruction<UpsertUtils.RecordInfoReader> readers =
          mockConstruction(UpsertUtils.RecordInfoReader.class, (reader, construction) -> {
            if (failure.equals("reader")) {
              when(reader.getRecordInfo(0)).thenThrow(new IllegalStateException("previous reader failed"));
            } else {
              when(reader.getRecordInfo(0)).thenReturn(new RecordInfo(key, 0, 100, false));
            }
          })) {
        // Use the actual backend removal. Existing reader/bitmap fallbacks must finish without throwing.
        manager.removeSegment(segment);
        assertFalse(manager._trackedSegments.contains(segment));
        assertEquals(readers.constructed().size(), failure.equals("bitmap") || concurrent ? 0 : 1);
      }
      if (concurrent) {
        assertSame(manager._primaryKeyToRecordLocationMap.get(key).getSegment(), nextSegment,
            "Keep the key in the next consuming segment");
      } else {
        assertFalse(manager._primaryKeyToRecordLocationMap.containsKey(key),
            "Preserve the existing key-removal fallback");
      }
      assertTrue(manager._previousKeyToRecordLocationMap.isEmpty());
      verify(metrics).addMeteredTableValue(REALTIME_TABLE_NAME, ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
      verify(context.getTableDataManager(), never()).addSegmentError(anyString(), any());
    } finally {
      listener.setMode(originalMode);
      ServerMetrics.deregister();
      ServerMetrics.register(originalMetrics);
    }
  }

  @Test
  public void testProtectedModeRevertsMetadataForConsumingSegmentSeal()
      throws IOException {
    UpsertContext upsertContext =
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    int[] mutablePrimaryKeys = new int[]{10, 20, 30};
    ThreadSafeMutableRoaringBitmap validDocIdsMutable = new ThreadSafeMutableRoaringBitmap();
    MutableSegment mutableSegment = mockMutableSegmentWithDataSource(1, validDocIdsMutable, null, mutablePrimaryKeys);

    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(10), 0, Integer.valueOf(1000), false));
    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(20), 1, Integer.valueOf(2000), false));
    upsertMetadataManager.addRecord(mutableSegment,
        new RecordInfo(makePrimaryKey(30), 2, Integer.valueOf(3000), false));

    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);
    assertEquals(validDocIdsMutable.getMutableRoaringBitmap().getCardinality(), 3);
    trackedSegments.add(mutableSegment);

    int numRecords = 3;
    int[] primaryKeys = new int[]{10, 20, 30};
    int[] timestamps = new int[]{900, 1900, 3500};
    ThreadSafeMutableRoaringBitmap validDocIdsImmutable = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeysList = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl immutableSegment = mockImmutableSegmentWithTimestamps(1, validDocIdsImmutable, null,
        primaryKeysList, timestamps);
    trackedSegments.add(immutableSegment);

    ConsumingSegmentConsistencyModeListener consistencyModeListener =
        ConsumingSegmentConsistencyModeListener.getInstance();
    consistencyModeListener.setMode(ConsumingSegmentConsistencyModeListener.Mode.PROTECTED);
    try {
      upsertMetadataManager.replaceSegment(immutableSegment, validDocIdsImmutable, null,
          getRecordInfoListWithIntegerComparison(numRecords, primaryKeys, timestamps, null).iterator(), mutableSegment);
    } finally {
      consistencyModeListener.reset();
    }

    assertEquals(recordLocationMap.size(), 3);
    checkRecordLocation(recordLocationMap, 10, immutableSegment, 0, 900, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 20, immutableSegment, 1, 1900, HashFunction.NONE);
    checkRecordLocation(recordLocationMap, 30, immutableSegment, 2, 3500, HashFunction.NONE);
    assertTrue(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty());
    assertEquals(validDocIdsImmutable.getMutableRoaringBitmap().toArray(), new int[]{0, 1, 2});

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testRevertDropsKeyWhenPreviousSegmentIsDestroyed()
      throws IOException {
    // dropOutOfOrderRecord turns on _previousKeyToRecordLocationMap tracking
    UpsertContext upsertContext = _contextBuilder.setDropOutOfOrderRecord(true).build();
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;

    int[] primaryKeys = new int[]{10, 20, 30};
    int[] timestamps = new int[]{100, 200, 300};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithTimestamps(1, validDocIds1, null, getPrimaryKeyList(3, primaryKeys), timestamps);
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListWithIntegerComparison(3, primaryKeys, timestamps, null).iterator());

    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment mutableSegment = mockMutableSegmentWithDataSource(2, validDocIds2, null, primaryKeys);
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(10), 0, 150, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(20), 1, 250, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(30), 2, 350, false));
    assertEquals(upsertMetadataManager._previousKeyToRecordLocationMap.size(), 3);
    // segment1 has no valid docs left, so removing it skips metadata cleanup and leaves the previous locations dangling
    assertTrue(validDocIds1.getMutableRoaringBitmap().isEmpty());

    // Previous segment alive: the key is reverted to it
    upsertMetadataManager.revertAndRemoveSegment(mutableSegment, List.of(Map.entry(0, makePrimaryKey(10))).iterator());
    checkRecordLocation(recordLocationMap, 10, segment1, 0, 100, HashFunction.NONE);
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0});

    // Previous segment destroyed: nothing to revert to, the keys are dropped without reading the segment
    doReturn(false).when(segment1).tryAcquireReadLock();
    upsertMetadataManager.revertAndRemoveSegment(mutableSegment,
        List.of(Map.entry(1, makePrimaryKey(20)), Map.entry(2, makePrimaryKey(30))).iterator());
    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 10, segment1, 0, 100, HashFunction.NONE);
    assertTrue(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty());
    assertEquals(validDocIds1.getMutableRoaringBitmap().toArray(), new int[]{0});

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testPartialUpsertSkipsMergeWhenCurrentSegmentIsDestroyed()
      throws IOException {
    PartialUpsertHandler partialUpsertHandler = mock(PartialUpsertHandler.class);
    UpsertContext upsertContext =
        _contextBuilder.setPartialUpsertHandlerSupplier(() -> partialUpsertHandler).build();
    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    int[] primaryKeys = new int[]{1, 2};
    int[] timestamps = new int[]{100, 200};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    ImmutableSegmentImpl segment1 =
        mockImmutableSegmentWithTimestamps(1, validDocIds1, null, getPrimaryKeyList(2, primaryKeys), timestamps);
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListWithIntegerComparison(2, primaryKeys, timestamps, null).iterator());

    // Current segment alive: the previous row is read from it and merged
    GenericRow record1 = new GenericRow();
    upsertMetadataManager.updateRecord(record1, new RecordInfo(makePrimaryKey(1), 0, 150, false));
    verify(partialUpsertHandler).merge(any(), same(record1), any());

    // Current segment destroyed: the previous row must not be read, the record is returned as is
    doReturn(false).when(segment1).tryAcquireReadLock();
    GenericRow record2 = new GenericRow();
    assertSame(upsertMetadataManager.updateRecord(record2, new RecordInfo(makePrimaryKey(2), 1, 250, false)),
        record2);
    // Still exactly one merge in total: none happened for the destroyed segment
    verify(partialUpsertHandler, times(1)).merge(any(), any(), any());

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  @Test
  public void testShouldRevertMetadataOnlyForConsumingSegmentsInProtectedMode()
      throws IOException {
    PartitionUpsertMetadataManager upsertMetadataManager = new ConcurrentMapPartitionUpsertMetadataManager(
        REALTIME_TABLE_NAME, 0,
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build());
    MutableSegment mutableSegment = mock(MutableSegment.class);
    ImmutableSegmentImpl immutableSegment = mock(ImmutableSegmentImpl.class);
    ConsumingSegmentConsistencyModeListener consistencyModeListener =
        ConsumingSegmentConsistencyModeListener.getInstance();
    try {
      // Set the mode explicitly rather than relying on the default, which this test is not about.
      consistencyModeListener.setMode(ConsumingSegmentConsistencyModeListener.Mode.RESTRICTED);
      assertFalse(upsertMetadataManager.shouldRevertMetadataOnInconsistency(mutableSegment));
      consistencyModeListener.setMode(ConsumingSegmentConsistencyModeListener.Mode.PROTECTED);
      assertTrue(upsertMetadataManager.shouldRevertMetadataOnInconsistency(mutableSegment));
      assertFalse(upsertMetadataManager.shouldRevertMetadataOnInconsistency(immutableSegment));
    } finally {
      consistencyModeListener.reset();
      upsertMetadataManager.stop();
      upsertMetadataManager.close();
    }
  }

  @Test
  public void testNoRevertForImmutableSegmentReplacement()
      throws IOException {
    // Test that revert logic is NOT applied when replacing immutable segment with another immutable segment
    UpsertContext upsertContext =
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);

    // Create first immutable segment with 3 records
    int numRecords1 = 3;
    int[] primaryKeys1 = new int[]{10, 20, 30};
    int[] timestamps1 = new int[]{1000, 2000, 3000};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords1; i++) {
      validDocIds1.add(i);
    }
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords1, primaryKeys1);
    ImmutableSegmentImpl segment1 = mockImmutableSegmentWithTimestamps(1, validDocIds1, null,
        primaryKeysList1, timestamps1);

    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListWithIntegerComparison(numRecords1, primaryKeys1, timestamps1, null).iterator());
    Map<Object, RecordLocation> recordLocationMap = upsertMetadataManager._primaryKeyToRecordLocationMap;
    assertEquals(recordLocationMap.size(), 3);

    int numRecords2 = 1;
    int[] primaryKeys2 = new int[]{10};
    int[] timestamps2 = new int[]{1500};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < numRecords2; i++) {
      validDocIds2.add(i);
    }
    List<PrimaryKey> primaryKeysList2 = getPrimaryKeyList(numRecords2, primaryKeys2);
    ImmutableSegmentImpl segment2 = mockImmutableSegmentWithTimestamps(1, validDocIds2, null,
        primaryKeysList2, timestamps2);

    upsertMetadataManager.replaceSegment(segment2, validDocIds2, null,
        getRecordInfoListWithIntegerComparison(numRecords2, primaryKeys2, timestamps2, null).iterator(), segment1);

    assertEquals(recordLocationMap.size(), 1);
    checkRecordLocation(recordLocationMap, 10, segment2, 0, 1500, HashFunction.NONE);
    // Prev key map must be cleared after segment replacement irrespective of mode
    assertTrue(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty());

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }

  /// Verifies that \_previousKeyToRecordLocationMap is cleared after segment commit (replace) and after segment remove,
  /// when not in PROTECTED mode. With PROTECTED mode the same replace assertion is covered by
  /// testProtectedModeRevertsMetadataForConsumingSegmentSeal.
  @Test
  public void testPrevKeyToRecordLocationMapClearedAfterSegmentCommitInNonProtectedMode()
      throws IOException {
    UpsertContext upsertContext =
        _contextBuilder.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE).setDropOutOfOrderRecord(true).build();

    ConcurrentMapPartitionUpsertMetadataManager upsertMetadataManager =
        new ConcurrentMapPartitionUpsertMetadataManager(REALTIME_TABLE_NAME, 0, upsertContext);
    Set<IndexSegment> trackedSegments = upsertMetadataManager._trackedSegments;

    // Add immutable segment, then consuming segment with records (populates _previousKeyToRecordLocationMap)
    int numRecords = 3;
    int[] primaryKeys = new int[]{10, 20, 30};
    int[] timestamps = new int[]{100, 200, 300};
    ThreadSafeMutableRoaringBitmap validDocIds1 = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeysList1 = getPrimaryKeyList(numRecords, primaryKeys);
    ImmutableSegmentImpl segment1 = mockImmutableSegmentWithTimestamps(1, validDocIds1, null, primaryKeysList1,
        timestamps);
    upsertMetadataManager.addSegment(segment1, validDocIds1, null,
        getRecordInfoListWithIntegerComparison(numRecords, primaryKeys, timestamps, null).iterator());
    trackedSegments.add(segment1);

    int[] consumingPrimaryKeys = new int[]{10, 20, 30};
    int[] consumingTimestamps = new int[]{150, 250, 350};
    ThreadSafeMutableRoaringBitmap validDocIds2 = new ThreadSafeMutableRoaringBitmap();
    MutableSegment mutableSegment = mockMutableSegmentWithDataSource(2, validDocIds2, null, consumingPrimaryKeys);
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(10), 0, 150, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(20), 1, 250, false));
    upsertMetadataManager.addRecord(mutableSegment, new RecordInfo(makePrimaryKey(30), 2, 350, false));
    trackedSegments.add(mutableSegment);

    assertFalse(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty(),
        "Prev key map should be populated after consuming segment adds records over immutable");

    // Commit: replace consuming with immutable (no PROTECTED mode)
    int[] newTimestamps = new int[]{150, 250, 350};
    ThreadSafeMutableRoaringBitmap newValidDocIds = new ThreadSafeMutableRoaringBitmap();
    newValidDocIds.add(0);
    newValidDocIds.add(1);
    newValidDocIds.add(2);
    List<PrimaryKey> newPrimaryKeyList = getPrimaryKeyList(3, consumingPrimaryKeys);
    ImmutableSegmentImpl newSegment =
        mockImmutableSegmentWithTimestamps(2, newValidDocIds, null, newPrimaryKeyList, newTimestamps);
    doReturn(mutableSegment.getSegmentName()).when(newSegment).getSegmentName();
    upsertMetadataManager.replaceSegment(newSegment, newValidDocIds, null,
        getRecordInfoListWithIntegerComparison(3, consumingPrimaryKeys, newTimestamps, null).iterator(),
        mutableSegment);
    trackedSegments.remove(mutableSegment);
    trackedSegments.add(newSegment);

    assertTrue(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty(),
        "Prev key map must be cleared after segment commit irrespective of mode");

    // Also verify prev key map is cleared after removeSegment: set up again and remove consuming segment
    int[] primaryKeysB = new int[]{40, 50, 60};
    int[] timestampsB = new int[]{400, 500, 600};
    ThreadSafeMutableRoaringBitmap validDocIds1B = new ThreadSafeMutableRoaringBitmap();
    List<PrimaryKey> primaryKeysList1B = getPrimaryKeyList(3, primaryKeysB);
    ImmutableSegmentImpl segment1B = mockImmutableSegmentWithTimestamps(3, validDocIds1B, null, primaryKeysList1B,
        timestampsB);
    upsertMetadataManager.addSegment(segment1B, validDocIds1B, null,
        getRecordInfoListWithIntegerComparison(3, primaryKeysB, timestampsB, null).iterator());
    trackedSegments.add(segment1B);

    int[] consumingPrimaryKeysB = new int[]{40, 50, 60};
    ThreadSafeMutableRoaringBitmap validDocIds2B = new ThreadSafeMutableRoaringBitmap();
    validDocIds2B.add(0);
    validDocIds2B.add(1);
    validDocIds2B.add(2);
    MutableSegment mutableSegmentB = mockMutableSegmentWithDataSource(4, validDocIds2B, null, consumingPrimaryKeysB);
    upsertMetadataManager.addRecord(mutableSegmentB, new RecordInfo(makePrimaryKey(40), 0, 450, false));
    upsertMetadataManager.addRecord(mutableSegmentB, new RecordInfo(makePrimaryKey(50), 1, 550, false));
    upsertMetadataManager.addRecord(mutableSegmentB, new RecordInfo(makePrimaryKey(60), 2, 650, false));
    trackedSegments.add(mutableSegmentB);

    assertFalse(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty(),
        "Prev key map should be populated after second consuming segment adds records over immutable");

    upsertMetadataManager.removeSegment(mutableSegmentB);
    trackedSegments.remove(mutableSegmentB);

    assertTrue(upsertMetadataManager._previousKeyToRecordLocationMap.isEmpty(),
        "Prev key map must be cleared after segment remove irrespective of mode");

    upsertMetadataManager.stop();
    upsertMetadataManager.close();
  }
}
