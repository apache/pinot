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
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.EmptyIndexSegment;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager.SnapshotPass;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.metadata.EmptyColumnMetadata;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.util.TestUtils;
import org.mockito.MockedStatic;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class BasePartitionUpsertMetadataManagerTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "BasePartitionUpsertMetadataManagerTest");

  @BeforeMethod
  public void setUp()
      throws IOException {
    FileUtils.forceMkdir(TEMP_DIR);
    ServerMetrics.register(mock(ServerMetrics.class));
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.forceDelete(TEMP_DIR);
  }

  @Test
  public void testPreloadSegments()
      throws IOException {
    String realtimeTableName = "testTable_REALTIME";
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    when(upsertContext.isPreloadEnabled()).thenReturn(true);
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tableDataManager);
    IndexLoadingConfig indexLoadingConfig = mock(IndexLoadingConfig.class);
    when(indexLoadingConfig.getTableConfig()).thenReturn(mock(TableConfig.class));

    try (DummyPartitionUpsertMetadataManager upsertMetadataManager = new DummyPartitionUpsertMetadataManager(
        realtimeTableName, 0, upsertContext)) {
      assertTrue(upsertMetadataManager.isPreloading());
      upsertMetadataManager.preloadSegments(indexLoadingConfig);
      assertFalse(upsertMetadataManager.isPreloading());
      upsertMetadataManager.stop();
    }
  }

  @Test
  public void testWatermarkUsesCachedMaximumForDestroyedSegment() {
    UpsertContext context = mock(UpsertContext.class);
    when(context.isSnapshotEnabled()).thenReturn(true);
    when(context.getMetadataTTL()).thenReturn(100.0);
    when(context.getComparisonColumns()).thenReturn(List.of("eventTime"));
    when(context.getTableIndexDir()).thenReturn(TEMP_DIR);
    DummyPartitionUpsertMetadataManager manager =
        new DummyPartitionUpsertMetadataManager("myTable_REALTIME", 0, context);
    manager.updateLargestSeenComparisonValue(1_000.0);

    ImmutableSegmentImpl destroyed = mock(ImmutableSegmentImpl.class);
    SegmentMetadataImpl destroyedMetadata = mock(SegmentMetadataImpl.class);
    ColumnMetadata destroyedColumnMetadata = mock(ColumnMetadata.class);
    when(destroyed.getSegmentMetadata()).thenReturn(destroyedMetadata);
    when(destroyedMetadata.getColumnMetadataFor("eventTime")).thenReturn(destroyedColumnMetadata);
    doReturn(50).when(destroyedColumnMetadata).getMaxValue();
    manager.getMaxComparisonValue(destroyed);
    doThrow(new IllegalStateException("Segment metadata closed")).when(destroyed).getSegmentMetadata();
    manager.trackSegment(destroyed);
    manager.markSegmentAsUpdated(destroyed);

    assertEquals(manager.getWatermarkToPersist(), 150.0);
    verify(destroyed, never()).tryAcquireReadLock();
    verify(destroyed).getSegmentMetadata();
    manager.untrackSegment(destroyed);

    ImmutableSegmentImpl live = mock(ImmutableSegmentImpl.class);
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(live.tryAcquireReadLock()).thenReturn(true);
    when(live.getSegmentMetadata()).thenReturn(metadata);
    when(metadata.getColumnMetadataFor("eventTime")).thenReturn(columnMetadata);
    doReturn(50).when(columnMetadata).getMaxValue();
    manager.trackSegment(live);
    manager.markSegmentAsUpdated(live);

    assertEquals(manager.getWatermarkToPersist(), 150.0);
    verify(live).releaseReadLock();
  }

  @Test
  public void testOutOfMetadataTTLSkipsEmptySegment() {
    UpsertContext context = mock(UpsertContext.class);
    when(context.isSnapshotEnabled()).thenReturn(true);
    when(context.getMetadataTTL()).thenReturn(100.0);
    when(context.getComparisonColumns()).thenReturn(List.of("eventTime"));
    when(context.getTableIndexDir()).thenReturn(TEMP_DIR);
    DummyPartitionUpsertMetadataManager manager =
        new DummyPartitionUpsertMetadataManager("myTable_REALTIME", 0, context);
    manager.updateLargestSeenComparisonValue(1_000.0);

    // A segment whose max comparison value is below the watermark minus TTL is out of TTL
    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(metadata.getColumnMetadataFor("eventTime")).thenReturn(columnMetadata);
    doReturn(50).when(columnMetadata).getMaxValue();
    assertTrue(manager.isOutOfMetadataTTL(segment));

    // The column metadata of an empty segment has no max value, so the TTL check must not read it
    EmptyColumnMetadata emptyColumnMetadata =
        new EmptyColumnMetadata(new DimensionFieldSpec("eventTime", FieldSpec.DataType.LONG, true), null, null);
    assertNull(emptyColumnMetadata.getMaxValue());
    SegmentMetadataImpl emptySegmentMetadata = mock(SegmentMetadataImpl.class);
    when(emptySegmentMetadata.getColumnMetadataFor("eventTime")).thenReturn(emptyColumnMetadata);
    EmptyIndexSegment emptySegment = new EmptyIndexSegment(emptySegmentMetadata);
    assertFalse(manager.isOutOfMetadataTTL(emptySegment));
    verify(emptySegmentMetadata, never()).getColumnMetadataFor(anyString());
  }

  @Test
  public void testUpdatedMarkerIsVisibleBeforeMaximumIsRead()
      throws Exception {
    UpsertContext context = mock(UpsertContext.class);
    when(context.isSnapshotEnabled()).thenReturn(true);
    when(context.getMetadataTTL()).thenReturn(100.0);
    when(context.getComparisonColumns()).thenReturn(List.of("eventTime"));
    when(context.getTableIndexDir()).thenReturn(TEMP_DIR);
    DummyPartitionUpsertMetadataManager manager =
        new DummyPartitionUpsertMetadataManager("myTable_REALTIME", 0, context);
    manager.updateLargestSeenComparisonValue(1_000.0);

    ImmutableSegmentImpl segment = mock(ImmutableSegmentImpl.class);
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    CountDownLatch readStarted = new CountDownLatch(1);
    CountDownLatch releaseRead = new CountDownLatch(1);
    AtomicBoolean firstAcquire = new AtomicBoolean(true);
    AtomicBoolean allowSnapshotRead = new AtomicBoolean(false);
    when(segment.tryAcquireReadLock()).thenAnswer(invocation -> {
      if (firstAcquire.getAndSet(false)) {
        readStarted.countDown();
        assertTrue(releaseRead.await(5, TimeUnit.SECONDS));
        return true;
      }
      return allowSnapshotRead.get();
    });
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(metadata.getColumnMetadataFor("eventTime")).thenReturn(columnMetadata);
    doReturn(50).when(columnMetadata).getMaxValue();
    manager.trackSegment(segment);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> update = executor.submit(() -> manager.markSegmentAsUpdated(segment));
      assertTrue(readStarted.await(5, TimeUnit.SECONDS));
      assertEquals(manager.getWatermarkToPersist(), BasePartitionUpsertMetadataManager.TTL_WATERMARK_NOT_SET);
      allowSnapshotRead.set(true);
      assertEquals(manager.getWatermarkToPersist(), 150.0);
      releaseRead.countDown();
      update.get(5, TimeUnit.SECONDS);
      assertEquals(manager.getWatermarkToPersist(), 150.0);
    } finally {
      releaseRead.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testPersistedSnapshotDiagnosticsRetainCaptureContext()
      throws IOException {
    UpsertContext context = mock(UpsertContext.class);
    when(context.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(context.getTableDataManager()).thenReturn(tableDataManager);
    Lock segmentLock = mock(Lock.class);
    when(tableDataManager.getSegmentLock(anyString())).thenReturn(segmentLock);
    when(segmentLock.tryLock()).thenReturn(true);
    DummyPartitionUpsertMetadataManager manager = new DummyPartitionUpsertMetadataManager("myTable", 0, context);
    setDeleteRecordColumn(manager, "deleted");
    ImmutableSegmentImpl segment = createImmutableSegment("seg", new File(TEMP_DIR, "seg"), new ArrayList<>(), null);
    ThreadSafeMutableRoaringBitmap valid = createDocIds(1, 2, 3);
    segment.enableUpsert(manager, valid, createDocIds(1, 3));
    manager.trackSegment(segment);
    manager.markSegmentAsUpdated(segment);
    manager.addRecord(mock(MutableSegmentImpl.class), mock(RecordInfo.class));

    manager.takeSnapshot("myTable__0__2__0", "100");
    DocIdsSnapshot first = segment.loadDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    DocIdsSnapshot queryable = segment.loadDocIdsSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    assertEquals(first.metadata().snapshotConsumedUpToOffset(), "100");
    assertEquals(queryable.metadata().snapshotConsumedUpToOffset(), "100");
    assertEquals(first.metadata().docIdsType(), DocIdsSnapshot.DocIdsType.VALID_DOC_IDS);
    assertEquals(queryable.metadata().docIdsType(), DocIdsSnapshot.DocIdsType.QUERYABLE_DOC_IDS);
    assertNotEquals(first.metadata().docIdsCrc(), queryable.metadata().docIdsCrc());
    assertEquals(first.docIds(), valid.getMutableRoaringBitmap());

    // An unchanged segment keeps its saved timestamp and trigger, even if a newer consumer triggers a snapshot round.
    manager.takeSnapshot("myTable__0__3__0", "200");
    assertEquals(segment.loadDocIdsSnapshot(
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).metadata(), first.metadata());
    valid.remove(2);
    manager.markSegmentAsUpdated(segment);
    when(segmentLock.tryLock()).thenReturn(false);
    manager.takeSnapshot("myTable__0__3__0", "200");
    assertEquals(segment.loadDocIdsSnapshot(
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).metadata(), first.metadata());

    // Retrying publishes the new bitmap and its own trigger together.
    when(segmentLock.tryLock()).thenReturn(true);
    manager.takeSnapshot("myTable__0__4__0", "300");
    DocIdsSnapshot retried = segment.loadDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    assertEquals(retried.metadata().snapshotConsumedUpToOffset(), "300");
    assertEquals(retried.docIds(), valid.getMutableRoaringBitmap());
    assertNotEquals(retried.metadata().docIdsCrc(), first.metadata().docIdsCrc());

    // Shutdown or explicit snapshots without a consumer must not inherit an earlier startup's offset.
    manager.markSegmentAsUpdated(segment);
    manager.takeSnapshot();
    assertNull(segment.loadDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)
        .metadata().snapshotConsumedUpToOffset());
  }

  @Test
  public void testTakeSnapshotInOrder()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), null);
    upsertMetadataManager.addSegment(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), null);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.addSegment(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), null);
    upsertMetadataManager.addSegment(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segmentsTakenSnapshot.size(), 3);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(segmentsTakenSnapshot.containsAll(Arrays.asList("seg01", "seg02", "seg03")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3, 4, 5});
    assertTrue(segDir03.exists());
    assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{3, 4, 7});
  }

  @Test
  public void testSkipTakeSnapshotUponRaceCondition()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    Map<String, Lock> segmentLocks = new HashMap<>();
    segmentLocks.put("seg01", new ReentrantLock());
    segmentLocks.put("seg02", new ReentrantLock());
    segmentLocks.put("seg03", new ReentrantLock());
    segmentLocks.put("seg04", new ReentrantLock());
    when(tdm.getSegmentLock(anyString())).thenAnswer(invocation -> {
      String segmentName = invocation.getArgument(0);
      return segmentLocks.get(segmentName);
    });
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), null);
    upsertMetadataManager.addSegment(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), null);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.addSegment(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), null);
    upsertMetadataManager.addSegment(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      // seg02 is the only segment with existing snapshot file, so skipping it should skip other segments w/o snapshots.
      Lock seg02Lock = segmentLocks.get("seg02");
      AtomicBoolean seg02Locked = new AtomicBoolean(false);
      ReentrantLock holderLock = new ReentrantLock();
      holderLock.lock();
      executor.submit(() -> {
        seg02Lock.lock();
        seg02Locked.set(true);
        // Block this thread a while to test if snapshots are skipped.
        holderLock.lock();
        seg02Lock.unlock();
      });
      // Make sure the bg thread has acquired the seg02Lock before testing to avoid flakiness.
      TestUtils.waitForCondition(aVoid -> seg02Locked.get(), 1000L, "Failed to acquire seg02Lock in time");
      // Since seg02 is skipped, no snapshots would be taken.
      upsertMetadataManager.doTakeSnapshot();
      assertEquals(segmentsTakenSnapshot.size(), 0);

      // Unblock the bg thread so that it releases the segmentLock.
      holderLock.unlock();
      // Acquire the segmentLock once, in case the bg thread is not running in time and causes flakiness.
      seg02Lock.lock();
      seg02Lock.unlock();
      // Now the segmentLock can be acquired for sure, and snapshots should be taken.
      upsertMetadataManager.doTakeSnapshot();
      assertEquals(segmentsTakenSnapshot.size(), 3);
      assertTrue(segDir01.exists());
      assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{0, 1, 2, 3});
      assertTrue(segDir02.exists());
      assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{0, 1, 2, 3, 4, 5});
      assertTrue(segDir03.exists());
      assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{3, 4, 7});
    } finally {
      executor.shutdownNow();
    }
  }

  @DataProvider
  public Object[][] snapshotFileExists() {
    return new Object[][]{{true}, {false}};
  }

  /// An update that lands after the snapshot reads a segment's bitmap must leave the segment marked, so the next round
  /// persists it again, whether or not the segment had a snapshot file before.
  @Test(dataProvider = "snapshotFileExists")
  public void testUpdateAfterSnapshotReadKeepsSegmentMarked(boolean snapshotFileExists)
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    File segDir = new File(TEMP_DIR, "seg01");
    AtomicReference<ImmutableSegmentImpl> segmentRef = new AtomicReference<>();
    AtomicBoolean updated = new AtomicBoolean();
    // persistDocIdsSnapshot runs after the bitmap is read, so this update is missing from the file it writes
    ImmutableSegmentImpl segment = createImmutableSegment("seg01", segDir, new ArrayList<>(), null, () -> {
      if (updated.compareAndSet(false, true)) {
        upsertMetadataManager.removeDocId(segmentRef.get(), 1);
      }
    });
    segmentRef.set(segment);
    segment.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2), null);
    if (snapshotFileExists) {
      FileUtils.touch(new File(segDir, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    }
    upsertMetadataManager.addSegment(segment);
    assertTrue(upsertMetadataManager._updatedSegmentsSinceLastSnapshot.contains(segment));

    upsertMetadataManager.doTakeSnapshot();
    assertTrue(updated.get());
    assertEquals(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2});
    assertTrue(upsertMetadataManager._updatedSegmentsSinceLastSnapshot.contains(segment));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 2});
    assertFalse(upsertMetadataManager._updatedSegmentsSinceLastSnapshot.contains(segment));
  }

  @DataProvider
  public Object[][] persistFailures() {
    return new Object[][]{
        {true, new IllegalStateException("disk full")}, {false, new IllegalStateException("disk full")},
        {true, new OutOfMemoryError("Java heap space")}, {false, new OutOfMemoryError("Java heap space")}
    };
  }

  /// A failed persist must leave the segment marked, so the next round writes it again. That holds for an Error too,
  /// such as an OutOfMemoryError, which the consumer thread survives.
  @Test(dataProvider = "persistFailures")
  public void testFailedPersistKeepsSegmentMarked(boolean snapshotFileExists, Throwable failure)
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    File segDir = new File(TEMP_DIR, "seg01");
    AtomicBoolean failed = new AtomicBoolean();
    ImmutableSegmentImpl segment = createImmutableSegment("seg01", segDir, new ArrayList<>(), null, () -> {
      if (failed.compareAndSet(false, true)) {
        if (failure instanceof Error error) {
          throw error;
        }
        throw (RuntimeException) failure;
      }
    });
    segment.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2), null);
    if (snapshotFileExists) {
      FileUtils.touch(new File(segDir, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    }
    upsertMetadataManager.addSegment(segment);

    try {
      upsertMetadataManager.doTakeSnapshot();
    } catch (Error e) {
      assertSame(e, failure);
    }
    assertTrue(failed.get());
    assertTrue(upsertMetadataManager._updatedSegmentsSinceLastSnapshot.contains(segment));

    upsertMetadataManager.doTakeSnapshot();
    assertFalse(upsertMetadataManager._updatedSegmentsSinceLastSnapshot.contains(segment));
  }

  @Test
  public void testTakeSnapshotSkipsSegmentWithoutSnapshotOnLockContention()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    Map<String, Lock> segmentLocks = new HashMap<>();
    // A contended segmentLock on a segment without existing snapshot file skips only that segment, and the other
    // segments still take their snapshots.
    Lock seg01Lock = new ReentrantLock() {
      @Override
      public boolean tryLock() {
        return false;
      }
    };
    segmentLocks.put("seg01", seg01Lock);
    segmentLocks.put("seg02", new ReentrantLock());
    segmentLocks.put("seg03", new ReentrantLock());
    when(tdm.getSegmentLock(anyString())).thenAnswer(invocation -> {
      String segmentName = invocation.getArgument(0);
      return segmentLocks.get(segmentName);
    });
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), null);
    upsertMetadataManager.addSegment(seg01);

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), null);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.addSegment(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), null);
    upsertMetadataManager.addSegment(seg03);

    upsertMetadataManager.doTakeSnapshot();
    // seg01 is skipped on lock contention, and the other segments still take their snapshots.
    assertEquals(segmentsTakenSnapshot.size(), 2);
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    assertTrue(segmentsTakenSnapshot.contains("seg03"));
    assertFalse(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3, 4, 5});
    assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{3, 4, 7});
  }

  @Test
  public void testTakeSnapshotInOrderBasedOnUpdates()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), null);
    upsertMetadataManager.addSegment(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), null);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.addSegment(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), null);
    // just track it but not mark it as updated.
    upsertMetadataManager.trackSegment(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segmentsTakenSnapshot.size(), 2);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(segmentsTakenSnapshot.containsAll(Arrays.asList("seg01", "seg02")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3, 4, 5});
    assertTrue(segDir03.exists());
    assertNull(seg03.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
  }

  // Losing segment is the one that lost all comparisons with docs from other segments, thus becomes empty of valid
  // docs. Previously such segment was not tracked for snapshotting, but we should take snapshot of its empty bitmap.
  @Test
  public void testTakeSnapshotWithLosingSegment()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), null);
    // addSegment() would track seg, and mark it as updated for snapshotting.
    upsertMetadataManager.addSegment(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), null);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.addSegment(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), null);
    upsertMetadataManager.addSegment(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segmentsTakenSnapshot.size(), 3);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(segmentsTakenSnapshot.containsAll(Arrays.asList("seg01", "seg02", "seg03")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2, 3, 4, 5});
    assertTrue(segDir03.exists());
    assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{3, 4, 7});
  }

  @Test
  public void testTakeQueryableDocIdsSnapshotInOrder()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    setDeleteRecordColumn(upsertMetadataManager, "__deleted");

    List<String> validDocIdsSegmentsTaken = new ArrayList<>();
    List<String> queryableDocIdsSegmentsTaken = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 =
        createImmutableSegment("seg01", segDir01, validDocIdsSegmentsTaken, queryableDocIdsSegmentsTaken);
    ThreadSafeMutableRoaringBitmap queryableDocIds01 = createDocIds(0, 1, 2); // Some docs excluded due to deletes
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), queryableDocIds01);
    upsertMetadataManager.trackSegment(seg01);
    upsertMetadataManager.markSegmentAsUpdated(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));
    FileUtils.touch(new File(segDir01, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 =
        createImmutableSegment("seg02", segDir02, validDocIdsSegmentsTaken, queryableDocIdsSegmentsTaken);
    ThreadSafeMutableRoaringBitmap queryableDocIds02 = createDocIds(0, 2, 3, 5); // Some docs excluded due to deletes
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), queryableDocIds02);
    upsertMetadataManager.trackSegment(seg02);
    upsertMetadataManager.markSegmentAsUpdated(seg02);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    FileUtils.touch(new File(segDir02, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.markSegmentWithSnapshot(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 =
        createImmutableSegment("seg03", segDir03, validDocIdsSegmentsTaken, queryableDocIdsSegmentsTaken);
    ThreadSafeMutableRoaringBitmap queryableDocIds03 = createDocIds(3, 7); // Some docs excluded due to deletes
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), queryableDocIds03);
    upsertMetadataManager.trackSegment(seg03);
    upsertMetadataManager.markSegmentAsUpdated(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(validDocIdsSegmentsTaken.size(), 3);
    assertEquals(queryableDocIdsSegmentsTaken.size(), 3);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(validDocIdsSegmentsTaken.get(0), "seg02");
    assertEquals(queryableDocIdsSegmentsTaken.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(validDocIdsSegmentsTaken.containsAll(Arrays.asList("seg01", "seg02", "seg03")));
    assertTrue(queryableDocIdsSegmentsTaken.containsAll(Arrays.asList("seg01", "seg02", "seg03")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 2, 3, 5});
    assertTrue(segDir03.exists());
    assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{3, 7});
  }

  /// A segment out of TTL is loaded with its validDocIds snapshot as is, so when syncing is configured, a new snapshot
  /// is made durable before it replaces the previous one, and the replacement after. The queryableDocIds snapshot is
  /// not what a segment is loaded with, and is not synced.
  @Test
  public void testTakeSnapshotSyncsValidDocIdsSnapshotBeforeReplacingIt()
      throws IOException {
    DummyPartitionUpsertMetadataManager upsertMetadataManager = createSnapshotManager(true);
    File segDir = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl segment = createUpdatedSegmentWithSnapshot(upsertMetadataManager, segDir);

    List<File> syncedFiles = new ArrayList<>();
    boolean[] dirSynced = new boolean[1];
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncFile(any(File.class))).thenAnswer(invocation -> {
        // The previous snapshot is still in place while the new one is synced.
        assertEquals(loadValidDocIds(segment), new int[]{0, 1, 2});
        syncedFiles.add(invocation.getArgument(0));
        return invocation.callRealMethod();
      });
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(segDir)).thenAnswer(invocation -> {
        assertEquals(loadValidDocIds(segment), new int[]{0, 1});
        dirSynced[0] = true;
        return invocation.callRealMethod();
      });
      upsertMetadataManager.doTakeSnapshot();
    }
    assertEquals(syncedFiles, List.of(new File(segDir, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp")));
    assertTrue(dirSynced[0]);
    assertEquals(loadValidDocIds(segment), new int[]{0, 1});
  }

  /// If the new validDocIds snapshot cannot be synced, the previous one is kept, and the segment is still tracked as
  /// updated, so the next snapshot round persists the new one.
  @Test
  public void testTakeSnapshotValidDocIdsSyncFailureKeepsPreviousSnapshot()
      throws IOException {
    DummyPartitionUpsertMetadataManager upsertMetadataManager = createSnapshotManager(true);
    File segDir = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl segment = createUpdatedSegmentWithSnapshot(upsertMetadataManager, segDir);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncFile(any(File.class)))
          .thenThrow(new IOException("sync failed"));
      upsertMetadataManager.doTakeSnapshot();
    }
    assertEquals(loadValidDocIds(segment), new int[]{0, 1, 2});

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(loadValidDocIds(segment), new int[]{0, 1});
  }

  @Test
  public void testTakeSnapshotSkipsSyncWhenDisabled()
      throws IOException {
    DummyPartitionUpsertMetadataManager upsertMetadataManager = createSnapshotManager(false);
    File segDir = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl segment = createUpdatedSegmentWithSnapshot(upsertMetadataManager, segDir);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      upsertMetadataManager.doTakeSnapshot();
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncFile(any(File.class)), never());
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(any(File.class)), never());
    }
    assertEquals(loadValidDocIds(segment), new int[]{0, 1});
  }

  /// Creates a manager taking snapshots, of queryableDocIds too, syncing the validDocIds ones if `syncSnapshot` is set.
  private static DummyPartitionUpsertMetadataManager createSnapshotManager(boolean syncSnapshot) {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    when(upsertContext.isSyncValidDocIdsSnapshot()).thenReturn(syncSnapshot);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    setDeleteRecordColumn(upsertMetadataManager, "__deleted");
    return upsertMetadataManager;
  }

  /// Creates a segment with validDocIds snapshot {0, 1, 2} on disk, updated since to validDocIds {0, 1}.
  private static ImmutableSegmentImpl createUpdatedSegmentWithSnapshot(
      DummyPartitionUpsertMetadataManager upsertMetadataManager, File segDir)
      throws IOException {
    ImmutableSegmentImpl segment = createImmutableSegment(segDir.getName(), segDir, new ArrayList<>(), null);
    segment.persistDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME,
        createDocIds(0, 1, 2).getBytesAndCardinality(), null);
    segment.enableUpsert(upsertMetadataManager, createDocIds(0, 1), createDocIds(0));
    upsertMetadataManager.trackSegment(segment);
    upsertMetadataManager.markSegmentAsUpdated(segment);
    upsertMetadataManager.markSegmentWithSnapshot(segment);
    return segment;
  }

  private static int[] loadValidDocIds(ImmutableSegmentImpl segment) {
    return segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray();
  }

  @Test
  public void testSkipTakeQueryableDocIdsSnapshotUponRaceCondition()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    Map<String, Lock> segmentLocks = new HashMap<>();
    segmentLocks.put("seg01", new ReentrantLock());
    segmentLocks.put("seg02", new ReentrantLock());
    segmentLocks.put("seg03", new ReentrantLock());
    segmentLocks.put("seg04", new ReentrantLock());
    when(tdm.getSegmentLock(anyString())).thenAnswer(invocation -> {
      String segmentName = invocation.getArgument(0);
      return segmentLocks.get(segmentName);
    });
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    setDeleteRecordColumn(upsertMetadataManager, "__deleted");

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds01 = createDocIds(0, 1, 2); // Some docs excluded due to deletes
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), queryableDocIds01);
    upsertMetadataManager.trackSegment(seg01);
    upsertMetadataManager.markSegmentAsUpdated(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));
    FileUtils.touch(new File(segDir01, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds02 = createDocIds(0, 2, 3, 5); // Some docs excluded due to deletes
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), queryableDocIds02);
    upsertMetadataManager.trackSegment(seg02);
    upsertMetadataManager.markSegmentAsUpdated(seg02);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    FileUtils.touch(new File(segDir02, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.markSegmentWithSnapshot(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds03 = createDocIds(3, 7); // Some docs excluded due to deletes
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), queryableDocIds03);
    upsertMetadataManager.trackSegment(seg03);
    upsertMetadataManager.markSegmentAsUpdated(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      // seg02 is the only segment with existing snapshot file, so skipping it should skip other segments w/o snapshots.
      Lock seg02Lock = segmentLocks.get("seg02");
      AtomicBoolean seg02Locked = new AtomicBoolean(false);
      ReentrantLock holderLock = new ReentrantLock();
      holderLock.lock();
      executor.submit(() -> {
        seg02Lock.lock();
        seg02Locked.set(true);
        // Block this thread a while to test if snapshots are skipped.
        holderLock.lock();
        seg02Lock.unlock();
      });
      // Make sure the bg thread has acquired the seg02Lock before testing to avoid flakiness.
      TestUtils.waitForCondition(aVoid -> seg02Locked.get(), 1000L, "Failed to acquire seg02Lock in time");
      // Since seg02 is skipped, no snapshots would be taken.
      upsertMetadataManager.doTakeSnapshot();
      assertEquals(segmentsTakenSnapshot.size(), 0);

      // Unblock the bg thread so that it releases the segmentLock.
      holderLock.unlock();
      // Acquire the segmentLock once, in case the bg thread is not running in time and causes flakiness.
      seg02Lock.lock();
      seg02Lock.unlock();
      // Now the segmentLock can be acquired for sure, and snapshots should be taken.
      upsertMetadataManager.doTakeSnapshot();
      assertEquals(segmentsTakenSnapshot.size(), 3);
      assertTrue(segDir01.exists());
      assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{0, 1, 2});
      assertTrue(segDir02.exists());
      assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{0, 2, 3, 5});
      assertTrue(segDir03.exists());
      assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
          new int[]{3, 7});
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testTakeQueryableDocIdsSnapshotInOrderBasedOnUpdates()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    setDeleteRecordColumn(upsertMetadataManager, "__deleted");

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds01 = createDocIds(0, 1, 2); // Some docs excluded due to deletes
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), queryableDocIds01);
    upsertMetadataManager.trackSegment(seg01);
    upsertMetadataManager.markSegmentAsUpdated(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));
    FileUtils.touch(new File(segDir01, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds02 = createDocIds(0, 2, 3, 5); // Some docs excluded due to deletes
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), queryableDocIds02);
    upsertMetadataManager.trackSegment(seg02);
    upsertMetadataManager.markSegmentAsUpdated(seg02);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    FileUtils.touch(new File(segDir02, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.markSegmentWithSnapshot(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds03 = createDocIds(3, 7); // Some docs excluded due to deletes
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), queryableDocIds03);
    // just track it but not mark it as updated.
    upsertMetadataManager.trackSegment(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segmentsTakenSnapshot.size(), 2);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(segmentsTakenSnapshot.containsAll(Arrays.asList("seg01", "seg02")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 2, 3, 5});
    assertTrue(segDir03.exists());
    assertNull(seg03.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
  }

  @Test
  public void testTakeQueryableDocIdsSnapshotWithLosingSegment()
      throws IOException {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenReturn(new ReentrantLock());
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    setDeleteRecordColumn(upsertMetadataManager, "__deleted");

    List<String> segmentsTakenSnapshot = new ArrayList<>();

    File segDir01 = new File(TEMP_DIR, "seg01");
    ImmutableSegmentImpl seg01 = createImmutableSegment("seg01", segDir01, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds01 = createDocIds(0, 1, 2); // Some docs excluded due to deletes
    seg01.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3), queryableDocIds01);
    // addSegment() would track seg, and mark it as updated for snapshotting.
    upsertMetadataManager.trackSegment(seg01);
    upsertMetadataManager.markSegmentAsUpdated(seg01);
    // seg01 has a tmp snapshot file, but no snapshot file
    FileUtils.touch(new File(segDir01, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));
    FileUtils.touch(new File(segDir01, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME + "_tmp"));

    File segDir02 = new File(TEMP_DIR, "seg02");
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", segDir02, segmentsTakenSnapshot, null);
    ThreadSafeMutableRoaringBitmap queryableDocIds02 = createDocIds(0, 2, 3, 5); // Some docs excluded due to deletes
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1, 2, 3, 4, 5), queryableDocIds02);
    upsertMetadataManager.trackSegment(seg02);
    upsertMetadataManager.markSegmentAsUpdated(seg02);
    // seg02 has snapshot file, so its snapshot is taken first.
    FileUtils.touch(new File(segDir02, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    FileUtils.touch(new File(segDir02, V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    upsertMetadataManager.markSegmentWithSnapshot(seg02);

    File segDir03 = new File(TEMP_DIR, "seg03");
    ImmutableSegmentImpl seg03 = createImmutableSegment("seg03", segDir03, segmentsTakenSnapshot, null);
    // seg03 has all documents queryable initially but then loses them due to deletes
    ThreadSafeMutableRoaringBitmap queryableDocIds03 = new ThreadSafeMutableRoaringBitmap(); // Empty due to all deletes
    seg03.enableUpsert(upsertMetadataManager, createDocIds(3, 4, 7), queryableDocIds03);
    upsertMetadataManager.trackSegment(seg03);
    upsertMetadataManager.markSegmentAsUpdated(seg03);

    // The mutable segments will be skipped.
    MutableSegmentImpl seg04 = mock(MutableSegmentImpl.class);
    upsertMetadataManager.addRecord(seg04, mock(RecordInfo.class));

    upsertMetadataManager.doTakeSnapshot();
    assertEquals(segmentsTakenSnapshot.size(), 3);
    // The snapshot of seg02 was taken firstly, as it's the only segment with existing snapshot.
    assertEquals(segmentsTakenSnapshot.get(0), "seg02");
    // Set is used to track segments internally, so we can't assert the order of the other segments deterministically,
    // but all 3 segments should have taken their snapshots.
    assertTrue(segmentsTakenSnapshot.containsAll(Arrays.asList("seg01", "seg02", "seg03")));

    assertEquals(TEMP_DIR.list().length, 3);
    assertTrue(segDir01.exists());
    assertEquals(seg01.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 1, 2});
    assertTrue(segDir02.exists());
    assertEquals(seg02.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{0, 2, 3, 5});
    assertTrue(segDir03.exists());
    // seg03 should have empty queryableDocIds snapshot due to all documents being deleted
    assertEquals(seg03.loadDocIdsFromSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME).toArray(),
        new int[]{});
  }

  @Test
  public void testConsistencyModeSync()
      throws Exception {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.SYNC);
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    CountDownLatch latch = new CountDownLatch(1);
    Map<IndexSegment, ThreadSafeMutableRoaringBitmap> segmentQueryableDocIdsMap = new HashMap<>();
    IndexSegment seg01 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds01 = createThreadSafeMutableRoaringBitmap(10);
    AtomicBoolean called = new AtomicBoolean(false);
    when(seg01.getValidDocIds()).then(invocationOnMock -> {
      called.set(true);
      latch.await();
      return validDocIds01;
    });
    upsertMetadataManager.trackSegmentForUpsertView(seg01);
    segmentQueryableDocIdsMap.put(seg01, validDocIds01);

    IndexSegment seg02 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds02 = createThreadSafeMutableRoaringBitmap(11);
    when(seg02.getValidDocIds()).thenReturn(validDocIds02);
    upsertMetadataManager.trackSegmentForUpsertView(seg02);
    segmentQueryableDocIdsMap.put(seg02, validDocIds02);

    IndexSegment seg03 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds03 = createThreadSafeMutableRoaringBitmap(12);
    when(seg03.getValidDocIds()).thenReturn(validDocIds03);
    upsertMetadataManager.trackSegmentForUpsertView(seg03);
    segmentQueryableDocIdsMap.put(seg03, validDocIds03);

    List<SegmentContext> segmentContexts = new ArrayList<>();
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      // This thread does replaceDocId and takes WLock first.
      executor.submit(() -> {
        RecordInfo recordInfo = new RecordInfo(null, 5, null, false);
        upsertMetadataManager.replaceDocId(seg03, validDocIds03, null, seg01, 0, 12, recordInfo);
      });
      // This thread gets segment contexts, but it's blocked until the first thread finishes replaceDocId.
      long startMs = System.currentTimeMillis();
      Future<Long> future = executor.submit(() -> {
        // Check called flag to let the first thread do replaceDocId, thus get WLock, first.
        while (!called.get()) {
          Thread.sleep(10);
        }
        segmentQueryableDocIdsMap.forEach((k, v) -> segmentContexts.add(new SegmentContext(k)));
        upsertMetadataManager.getUpsertViewManager().setSegmentContexts(segmentContexts, new HashMap<>());
        return System.currentTimeMillis() - startMs;
      });
      // The first thread can only finish after the latch is counted down after 2s.
      // So the 2nd thread getting segment contexts will be blocked for 2s+.
      Thread.sleep(2000);
      latch.countDown();
      long duration = future.get(3, TimeUnit.SECONDS);
      assertTrue(duration >= 2000, duration + " was less than expected");
    } finally {
      executor.shutdownNow();
    }
    assertEquals(segmentContexts.size(), 3);
    for (SegmentContext sc : segmentContexts) {
      ThreadSafeMutableRoaringBitmap validDocIds = segmentQueryableDocIdsMap.get(sc.getIndexSegment());
      assertNotNull(validDocIds);
      // SegmentContext holds a clone of the original queryableDocIds held by the segment object.
      assertNotSame(sc.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      assertEquals(sc.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      // docId=0 in seg01 got invalidated.
      if (sc.getIndexSegment() == seg01) {
        assertFalse(sc.getDocIdsSnapshot().contains(0));
      }
      // docId=12 in seg03 was newly added.
      if (sc.getIndexSegment() == seg03) {
        assertTrue(sc.getDocIdsSnapshot().contains(12));
      }
    }
  }

  @Test
  public void testConsistencyModeSnapshot()
      throws Exception {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.SNAPSHOT);
    when(upsertContext.getUpsertViewRefreshIntervalMs()).thenReturn(5L);
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    CountDownLatch latch = new CountDownLatch(1);
    Map<IndexSegment, ThreadSafeMutableRoaringBitmap> segmentQueryableDocIdsMap = new HashMap<>();
    IndexSegment seg01 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds01 = createThreadSafeMutableRoaringBitmap(10);
    upsertMetadataManager.trackSegmentForUpsertView(seg01);
    segmentQueryableDocIdsMap.put(seg01, validDocIds01);

    IndexSegment seg02 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds02 = createThreadSafeMutableRoaringBitmap(11);
    when(seg02.getValidDocIds()).thenReturn(validDocIds02);
    upsertMetadataManager.trackSegmentForUpsertView(seg02);
    segmentQueryableDocIdsMap.put(seg02, validDocIds02);

    IndexSegment seg03 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds03 = createThreadSafeMutableRoaringBitmap(12);
    when(seg03.getValidDocIds()).thenReturn(validDocIds03);
    upsertMetadataManager.trackSegmentForUpsertView(seg03);
    segmentQueryableDocIdsMap.put(seg03, validDocIds03);

    List<SegmentContext> segmentContexts = new ArrayList<>();
    ExecutorService executor = Executors.newFixedThreadPool(2);

    // Set up the awaiting logic here to not block the trackSegmentForUpsertView methods above, as they refresh the
    // upsert view.
    AtomicBoolean called = new AtomicBoolean(false);
    when(seg01.getValidDocIds()).then(invocationOnMock -> {
      called.set(true);
      latch.await();
      return validDocIds01;
    });
    try {
      // This thread does replaceDocId and takes WLock first, and it'll refresh the upsert view Sleep a bit here to
      // make the upsert view stale before doing the replaceDocId, to force it to refresh the upsert view.
      Thread.sleep(10);
      executor.submit(() -> {
        RecordInfo recordInfo = new RecordInfo(null, 5, null, false);
        upsertMetadataManager.replaceDocId(seg03, validDocIds03, null, seg01, 0, 12, recordInfo);
      });
      // This thread gets segment contexts, but it's blocked until the first thread finishes replaceDocId.
      long startMs = System.currentTimeMillis();
      Future<Long> future = executor.submit(() -> {
        // Check called flag to let the first thread do replaceDocId, thus get WLock, first.
        while (!called.get()) {
          Thread.sleep(10);
        }
        segmentQueryableDocIdsMap.forEach((k, v) -> segmentContexts.add(new SegmentContext(k)));
        // This thread reuses the upsert view refreshed by the first thread above.
        upsertMetadataManager.getUpsertViewManager().setSegmentContexts(segmentContexts, new HashMap<>());
        return System.currentTimeMillis() - startMs;
      });
      // The first thread can only finish after the latch is counted down after 2s.
      // So the 2nd thread getting segment contexts will be blocked for 2s+.
      Thread.sleep(2000);
      latch.countDown();
      long duration = future.get(3, TimeUnit.SECONDS);
      assertTrue(duration >= 2000, duration + " was less than expected");
    } finally {
      executor.shutdownNow();
    }
    assertEquals(segmentContexts.size(), 3);
    assertEquals(upsertMetadataManager.getUpsertViewManager().getSegmentQueryableDocIdsMap().size(), 3);
    assertTrue(upsertMetadataManager.getUpsertViewManager().getUpdatedSegmentsSinceLastRefresh().isEmpty());

    // Get the upsert view again, and the existing bitmap objects should be set in segment contexts.
    // The segmentContexts initialized above holds the same bitmaps objects as from the upsert view.
    List<SegmentContext> reuseSegmentContexts = new ArrayList<>();
    segmentQueryableDocIdsMap.forEach((k, v) -> reuseSegmentContexts.add(new SegmentContext(k)));
    upsertMetadataManager.getUpsertViewManager().setSegmentContexts(reuseSegmentContexts, new HashMap<>());
    for (SegmentContext reuseSC : reuseSegmentContexts) {
      for (SegmentContext sc : segmentContexts) {
        if (reuseSC.getIndexSegment() == sc.getIndexSegment()) {
          assertSame(reuseSC.getDocIdsSnapshot(), sc.getDocIdsSnapshot());
        }
      }
      ThreadSafeMutableRoaringBitmap validDocIds = segmentQueryableDocIdsMap.get(reuseSC.getIndexSegment());
      assertNotNull(validDocIds);
      // The upsert view holds a clone of the original queryableDocIds held by the segment object.
      assertNotSame(reuseSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      assertEquals(reuseSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      // docId=0 in seg01 got invalidated.
      if (reuseSC.getIndexSegment() == seg01) {
        assertFalse(reuseSC.getDocIdsSnapshot().contains(0));
      }
      // docId=12 in seg03 was newly added.
      if (reuseSC.getIndexSegment() == seg03) {
        assertTrue(reuseSC.getDocIdsSnapshot().contains(12));
      }
    }

    // Force refresh the upsert view when getting it, so different bitmap objects should be set in segment contexts.
    upsertMetadataManager.getUpsertViewManager().getUpdatedSegmentsSinceLastRefresh()
        .addAll(Arrays.asList(seg01, seg02, seg03));
    List<SegmentContext> refreshSegmentContexts = new ArrayList<>();
    segmentQueryableDocIdsMap.forEach((k, v) -> refreshSegmentContexts.add(new SegmentContext(k)));
    Map<String, String> queryOptions = new HashMap<>();
    queryOptions.put("upsertViewFreshnessMs", "0");
    upsertMetadataManager.getUpsertViewManager().setSegmentContexts(refreshSegmentContexts, queryOptions);
    for (SegmentContext refreshSC : refreshSegmentContexts) {
      for (SegmentContext sc : segmentContexts) {
        if (refreshSC.getIndexSegment() == sc.getIndexSegment()) {
          assertNotSame(refreshSC.getDocIdsSnapshot(), sc.getDocIdsSnapshot());
        }
      }
      ThreadSafeMutableRoaringBitmap validDocIds = segmentQueryableDocIdsMap.get(refreshSC.getIndexSegment());
      assertNotNull(validDocIds);
      // The upsert view holds a clone of the original queryableDocIds held by the segment object.
      assertNotSame(refreshSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      assertEquals(refreshSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      // docId=0 in seg01 got invalidated.
      if (refreshSC.getIndexSegment() == seg01) {
        assertFalse(refreshSC.getDocIdsSnapshot().contains(0));
      }
      // docId=12 in seg03 was newly added.
      if (refreshSC.getIndexSegment() == seg03) {
        assertTrue(refreshSC.getDocIdsSnapshot().contains(12));
      }
    }
  }

  @Test
  public void testConsistencyModeSnapshotWithUntrackedSegments()
      throws Exception {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.SNAPSHOT);
    when(upsertContext.getUpsertViewRefreshIntervalMs()).thenReturn(3000L);
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    Map<IndexSegment, ThreadSafeMutableRoaringBitmap> segmentQueryableDocIdsMap = new HashMap<>();
    IndexSegment seg01 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds01 = createThreadSafeMutableRoaringBitmap(10);
    when(seg01.getValidDocIds()).thenReturn(validDocIds01);
    upsertMetadataManager.trackSegmentForUpsertView(seg01);
    segmentQueryableDocIdsMap.put(seg01, validDocIds01);

    IndexSegment seg02 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds02 = createThreadSafeMutableRoaringBitmap(11);
    when(seg02.getValidDocIds()).thenReturn(validDocIds02);
    upsertMetadataManager.trackSegmentForUpsertView(seg02);
    segmentQueryableDocIdsMap.put(seg02, validDocIds02);

    IndexSegment seg03 = mock(IndexSegment.class);
    ThreadSafeMutableRoaringBitmap validDocIds03 = createThreadSafeMutableRoaringBitmap(12);
    when(seg03.getValidDocIds()).thenReturn(validDocIds03);
    upsertMetadataManager.trackSegmentForUpsertView(seg03);
    segmentQueryableDocIdsMap.put(seg03, validDocIds03);

    RecordInfo recordInfo = new RecordInfo(null, 5, null, false);
    upsertMetadataManager.replaceDocId(seg03, validDocIds03, null, seg01, 0, 12, recordInfo);

    List<SegmentContext> segmentContexts = new ArrayList<>();
    segmentQueryableDocIdsMap.forEach((k, v) -> segmentContexts.add(new SegmentContext(k)));
    upsertMetadataManager.getUpsertViewManager().setSegmentContexts(segmentContexts, new HashMap<>());
    assertEquals(segmentContexts.size(), 3);
    assertEquals(upsertMetadataManager.getUpsertViewManager().getSegmentQueryableDocIdsMap().size(), 3);

    // We can force to refresh the upsert view by clearing up the current upsert view, even though there are no updated
    // segments tracked in _updatedSegmentsSinceLastRefresh.
    assertEquals(upsertMetadataManager.getUpsertViewManager().getUpdatedSegmentsSinceLastRefresh().size(), 2);
    assertTrue(upsertMetadataManager.getUpsertViewManager().getUpdatedSegmentsSinceLastRefresh().contains(seg01));
    assertTrue(upsertMetadataManager.getUpsertViewManager().getUpdatedSegmentsSinceLastRefresh().contains(seg03));
    upsertMetadataManager.getUpsertViewManager().getSegmentQueryableDocIdsMap().clear();

    List<SegmentContext> refreshSegmentContexts = new ArrayList<>();
    segmentQueryableDocIdsMap.forEach((k, v) -> refreshSegmentContexts.add(new SegmentContext(k)));
    Map<String, String> queryOptions = new HashMap<>();
    queryOptions.put("upsertViewFreshnessMs", "0");
    upsertMetadataManager.getUpsertViewManager().setSegmentContexts(refreshSegmentContexts, queryOptions);
    for (SegmentContext refreshSC : refreshSegmentContexts) {
      for (SegmentContext sc : segmentContexts) {
        if (refreshSC.getIndexSegment() == sc.getIndexSegment()) {
          assertNotSame(refreshSC.getDocIdsSnapshot(), sc.getDocIdsSnapshot());
        }
      }
      ThreadSafeMutableRoaringBitmap validDocIds = segmentQueryableDocIdsMap.get(refreshSC.getIndexSegment());
      assertNotNull(validDocIds);
      // The upsert view holds a clone of the original queryableDocIds held by the segment object.
      assertNotSame(refreshSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      assertEquals(refreshSC.getDocIdsSnapshot(), validDocIds.getMutableRoaringBitmap());
      assertNotNull(refreshSC.getDocIdsSnapshot());
      // docId=0 in seg01 got invalidated.
      if (refreshSC.getIndexSegment() == seg01) {
        assertFalse(refreshSC.getDocIdsSnapshot().contains(0));
      }
      // docId=12 in seg03 was newly added.
      if (refreshSC.getIndexSegment() == seg03) {
        assertTrue(refreshSC.getDocIdsSnapshot().contains(12));
      }
    }
  }

  @Test
  public void testTrackNewlyAddedSegments() {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.getNewSegmentTrackingTimeMs()).thenReturn(0L);
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);

    upsertMetadataManager.trackNewlyAddedSegment("seg1");
    upsertMetadataManager.trackNewlyAddedSegment("seg2");
    assertEquals(upsertMetadataManager.getNewlyAddedSegments().size(), 0);

    when(upsertContext.getNewSegmentTrackingTimeMs()).thenReturn(100L);
    upsertMetadataManager = new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    upsertMetadataManager.trackNewlyAddedSegment("seg1");
    upsertMetadataManager.trackNewlyAddedSegment("seg2");
    assertEquals(upsertMetadataManager.getNewlyAddedSegments().size(), 2);
    // There is 100ms delay before removal of stale segments.
    assertEquals(upsertMetadataManager.getNewlyAddedSegments().size(), 2);
    DummyPartitionUpsertMetadataManager finalUpsertMetadataManager = upsertMetadataManager;
    TestUtils.waitForCondition(aVoid -> finalUpsertMetadataManager.getNewlyAddedSegments().isEmpty(), 300L,
        "Failed to remove stale segments");
  }

  @Test
  public void testResolveComparisonTies() {
    // Build a record info list for testing
    int[] primaryKeys = new int[]{0, 1, 2, 0, 1, 0};
    int[] timestamps = new int[]{0, 0, 0, 0, 0, 0};
    int numRecords = primaryKeys.length;
    List<RecordInfo> recordInfoList = new ArrayList<>();
    for (int docId = 0; docId < numRecords; docId++) {
      recordInfoList.add(new RecordInfo(makePrimaryKey(primaryKeys[docId]), docId, timestamps[docId], false));
    }
    // Resolve comparison ties
    Iterator<RecordInfo> deDuplicatedRecords =
        BasePartitionUpsertMetadataManager.resolveComparisonTies(recordInfoList.iterator(), HashFunction.NONE);
    // Ensure we have only 1 record for each unique primary key
    Map<PrimaryKey, RecordInfo> recordsByPrimaryKeys = new HashMap<>();
    while (deDuplicatedRecords.hasNext()) {
      RecordInfo recordInfo = deDuplicatedRecords.next();
      assertFalse(recordsByPrimaryKeys.containsKey(recordInfo.getPrimaryKey()));
      recordsByPrimaryKeys.put(recordInfo.getPrimaryKey(), recordInfo);
    }
    assertEquals(recordsByPrimaryKeys.size(), 3);
    // Ensure that to resolve ties, we pick the last docId
    assertEquals(recordsByPrimaryKeys.get(makePrimaryKey(0)).getDocId(), 5);
    assertEquals(recordsByPrimaryKeys.get(makePrimaryKey(1)).getDocId(), 4);
    assertEquals(recordsByPrimaryKeys.get(makePrimaryKey(2)).getDocId(), 2);
  }

  private static ThreadSafeMutableRoaringBitmap createThreadSafeMutableRoaringBitmap(int docCnt) {
    ThreadSafeMutableRoaringBitmap bitmap = new ThreadSafeMutableRoaringBitmap();
    for (int i = 0; i < docCnt; i++) {
      bitmap.add(i);
    }
    return bitmap;
  }

  private static ThreadSafeMutableRoaringBitmap createDocIds(int... docIds) {
    MutableRoaringBitmap bitmap = new MutableRoaringBitmap();
    bitmap.add(docIds);
    return new ThreadSafeMutableRoaringBitmap(bitmap);
  }

  @Test
  public void testSnapshotPassComparableAcrossReplicas()
      throws IOException {
    UpsertContext upsertContext = createSnapshotPassContext();
    DummyPartitionUpsertMetadataManager replica1 = new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    DummyPartitionUpsertMetadataManager replica2 = new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    assertNull(replica1.getLastSnapshotPass());

    File replica1Dir = new File(TEMP_DIR, "replica1");
    File replica2Dir = new File(TEMP_DIR, "replica2");
    addSnapshotSegment(replica1, replica1Dir, "seg01");
    addSnapshotSegment(replica1, replica1Dir, "seg02");
    addSnapshotSegment(replica2, replica2Dir, "seg02");
    addSnapshotSegment(replica2, replica2Dir, "seg01");
    replica1.takeSnapshot();
    replica2.takeSnapshot();
    SnapshotPass pass1 = replica1.getLastSnapshotPass();
    SnapshotPass pass2 = replica2.getLastSnapshotPass();
    assertTrue(pass1.consistent());
    assertTrue(pass2.consistent());
    assertEquals(pass1.numSegments(), 2);
    assertEquals(pass2.segmentsCrc(), pass1.segmentsCrc());

    // An upload that reached only one replica so far, e.g. from SRT or FIT, makes the two passes not comparable
    addSnapshotSegment(replica1, replica1Dir, "seg03");
    replica1.takeSnapshot();
    SnapshotPass passWithUpload = replica1.getLastSnapshotPass();
    assertTrue(passWithUpload.consistent());
    assertEquals(passWithUpload.numSegments(), 3);
    assertNotEquals(passWithUpload.segmentsCrc(), pass2.segmentsCrc());

    // A compacted copy uploaded under the same name, applied on one replica only, also makes them not comparable
    DummyPartitionUpsertMetadataManager replica3 = new DummyPartitionUpsertMetadataManager("myTable", 0, upsertContext);
    File replica3Dir = new File(TEMP_DIR, "replica3");
    addSnapshotSegment(replica3, replica3Dir, "seg01");
    ImmutableSegmentImpl compactedSeg02 = addSnapshotSegment(replica3, replica3Dir, "seg02");
    when(compactedSeg02.getSegmentMetadata().getDataCrc()).thenReturn(99L);
    replica3.takeSnapshot();
    SnapshotPass passWithCompaction = replica3.getLastSnapshotPass();
    assertTrue(passWithCompaction.consistent());
    assertEquals(passWithCompaction.numSegments(), 2);
    assertNotEquals(passWithCompaction.segmentsCrc(), pass2.segmentsCrc());
  }

  @Test
  public void testSnapshotPassNotConsistentWhenSegmentOperationOverlaps()
      throws Exception {
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, createSnapshotPassContext());
    File dir = new File(TEMP_DIR, "overlap");
    addSnapshotSegment(upsertMetadataManager, dir, "seg01");

    // An add that starts before the pass and finishes after it changes valid docs the pass may half capture
    CountDownLatch addStarted = new CountDownLatch(1);
    CountDownLatch finishAdd = new CountDownLatch(1);
    upsertMetadataManager.setOnAddOrReplaceSegment(() -> {
      addStarted.countDown();
      try {
        finishAdd.await(10, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", new File(dir, "seg02"), new ArrayList<>(), null);
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1), null);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> addFuture = executor.submit(() -> upsertMetadataManager.addSegment(seg02));
      assertTrue(addStarted.await(10, TimeUnit.SECONDS));
      upsertMetadataManager.takeSnapshot();
      assertFalse(upsertMetadataManager.getLastSnapshotPass().consistent());
      finishAdd.countDown();
      addFuture.get(10, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    // The next pass with nothing overlapping is consistent again
    upsertMetadataManager.setOnAddOrReplaceSegment(null);
    upsertMetadataManager.takeSnapshot();
    SnapshotPass pass = upsertMetadataManager.getLastSnapshotPass();
    assertTrue(pass.consistent());
    assertEquals(pass.numSegments(), 2);
  }

  @Test
  public void testSnapshotPassNotConsistentWithStaleFileOrUnsealedSegment()
      throws IOException {
    DummyPartitionUpsertMetadataManager upsertMetadataManager =
        new DummyPartitionUpsertMetadataManager("myTable", 0, createSnapshotPassContext());
    File dir = new File(TEMP_DIR, "stale");
    addSnapshotSegment(upsertMetadataManager, dir, "seg01");
    // seg02 fails to persist its snapshot once, so its file would lag its valid docs
    AtomicBoolean failPersist = new AtomicBoolean(true);
    ImmutableSegmentImpl seg02 = createImmutableSegment("seg02", new File(dir, "seg02"), new ArrayList<>(), null,
        () -> {
          if (failPersist.getAndSet(false)) {
            throw new IllegalStateException("Failed to persist snapshot");
          }
        });
    seg02.enableUpsert(upsertMetadataManager, createDocIds(0, 1), null);
    upsertMetadataManager.addSegment(seg02);
    upsertMetadataManager.takeSnapshot();
    assertFalse(upsertMetadataManager.getLastSnapshotPass().consistent());
    upsertMetadataManager.takeSnapshot();
    assertTrue(upsertMetadataManager.getLastSnapshotPass().consistent());

    // A consuming segment still waiting to be sealed may not match the committed copy yet
    upsertMetadataManager.addRecord(mock(MutableSegmentImpl.class), mock(RecordInfo.class));
    upsertMetadataManager.takeSnapshot();
    assertFalse(upsertMetadataManager.getLastSnapshotPass().consistent());
  }

  private static UpsertContext createSnapshotPassContext() {
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    // Partial upsert, so takeSnapshot() does not wait for the first consuming segment
    when(upsertContext.getPartialUpsertHandlerSupplier()).thenReturn(() -> mock(PartialUpsertHandler.class));
    TableDataManager tdm = mock(TableDataManager.class);
    when(upsertContext.getTableDataManager()).thenReturn(tdm);
    when(tdm.getSegmentLock(anyString())).thenAnswer(invocation -> new ReentrantLock());
    return upsertContext;
  }

  private static ImmutableSegmentImpl addSnapshotSegment(DummyPartitionUpsertMetadataManager upsertMetadataManager,
      File dir, String segmentName)
      throws IOException {
    ImmutableSegmentImpl segment =
        createImmutableSegment(segmentName, new File(dir, segmentName), new ArrayList<>(), null);
    segment.enableUpsert(upsertMetadataManager, createDocIds(0, 1), null);
    upsertMetadataManager.addSegment(segment);
    return segment;
  }

  private static ImmutableSegmentImpl createImmutableSegment(String segName, File segDir,
      List<String> segmentsTakenSnapshot, @Nullable List<String> queryableDocIdsSegmentsTaken)
      throws IOException {
    return createImmutableSegment(segName, segDir, segmentsTakenSnapshot, queryableDocIdsSegmentsTaken, () -> {
    });
  }

  private static ImmutableSegmentImpl createImmutableSegment(String segName, File segDir,
      List<String> segmentsTakenSnapshot, @Nullable List<String> queryableDocIdsSegmentsTaken, Runnable onPersist)
      throws IOException {
    FileUtils.forceMkdir(segDir);
    SegmentMetadataImpl meta = mock(SegmentMetadataImpl.class);
    when(meta.getName()).thenReturn(segName);
    when(meta.getIndexDir()).thenReturn(segDir);
    return new ImmutableSegmentImpl(mock(SegmentDirectory.class), meta, new HashMap<>(), null) {
      @Override
      public void persistDocIdsSnapshot(String fileName,
          ThreadSafeMutableRoaringBitmap.CardinalityAndBytes docIdsSnapshot, @Nullable DocIdsSnapshot.Metadata metadata,
          boolean sync)
          throws IOException {
        onPersist.run();
        if (V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME.equals(fileName)) {
          segmentsTakenSnapshot.add(segName);
        } else if (V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME.equals(fileName)
            && queryableDocIdsSegmentsTaken != null) {
          queryableDocIdsSegmentsTaken.add(segName);
        }
        super.persistDocIdsSnapshot(fileName, docIdsSnapshot, metadata, sync);
      }
    };
  }

  private static PrimaryKey makePrimaryKey(int value) {
    return new PrimaryKey(new Object[]{value});
  }

  private static void setDeleteRecordColumn(BasePartitionUpsertMetadataManager manager, String deleteRecordColumn) {
    try {
      Field field = BasePartitionUpsertMetadataManager.class.getDeclaredField("_deleteRecordColumn");
      field.setAccessible(true);
      field.set(manager, deleteRecordColumn);
    } catch (Exception e) {
      throw new RuntimeException("Failed to set _deleteRecordColumn via reflection", e);
    }
  }

  private static class DummyPartitionUpsertMetadataManager extends BasePartitionUpsertMetadataManager {

    private volatile Runnable _onAddOrReplaceSegment;

    protected DummyPartitionUpsertMetadataManager(String tableNameWithType, int partitionId, UpsertContext context) {
      super(tableNameWithType, partitionId, context);
    }

    public void setOnAddOrReplaceSegment(@Nullable Runnable onAddOrReplaceSegment) {
      _onAddOrReplaceSegment = onAddOrReplaceSegment;
    }

    public void trackSegment(IndexSegment seg) {
      _trackedSegments.add(seg);
    }

    public void markSegmentAsUpdated(ImmutableSegmentImpl seg) {
      trackUpdatedSegmentsSinceLastSnapshot(seg);
    }

    public void markSegmentWithSnapshot(ImmutableSegmentImpl seg) {
      _segmentsWithSnapshot.add(seg);
    }

    @Override
    protected long getNumPrimaryKeys() {
      return 0;
    }

    @Override
    protected void doAddOrReplaceSegment(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
        @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator,
        @Nullable IndexSegment oldSegment, @Nullable MutableRoaringBitmap validDocIdsForOldSegment) {
      Runnable onAddOrReplaceSegment = _onAddOrReplaceSegment;
      if (onAddOrReplaceSegment != null) {
        onAddOrReplaceSegment.run();
      }
    }

    @Override
    protected boolean doAddRecord(MutableSegment segment, RecordInfo recordInfo) {
      return false;
    }

    @Override
    protected void removeSegment(IndexSegment segment, MutableRoaringBitmap validDocIds) {
    }

    @Override
    protected GenericRow doUpdateRecord(GenericRow record, RecordInfo recordInfo) {
      return null;
    }

    @Override
    protected void revertAndRemoveSegment(IndexSegment segment,
        Iterator<Map.Entry<Integer, PrimaryKey>> primaryKeyIterator) {
    }

    @Override
    protected void removeSegment(IndexSegment segment, Iterator<PrimaryKey> primaryKeyIterator) {
    }

    @Override
    protected void doRemoveExpiredPrimaryKeys() {
    }

    @Override
    protected int getPrevKeyToRecordLocationSize() {
      return 0;
    }

    @Override
    protected void clearPrevKeyToRecordLocation() {
    }
  }
}
