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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.utils.WatermarkUtils;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Restarts a full upsert partition with metadata TTL and snapshots enabled, using real segments, snapshot files and
/// TTL watermark file. Only the [TableDataManager] is mocked, to make segmentLock contended for chosen segments.
///
/// segA (ts=100) has pk 1, 2, 3 and the newer segB (ts=290) has pk 1, 2, so the expected valid docs are segA={2} and
/// segB={0,1}. With TTL=30, segA is out of TTL against the largest seen comparison value 290. When the snapshot pass
/// misses segA, its snapshot on disk is stale or missing, and segA must not be treated as out of TTL after a restart,
/// otherwise it is added with the stale snapshot or with all docs valid, i.e. with duplicate primary keys.
public class UpsertSnapshotRestartTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "UpsertSnapshotRestartTest");
  private static final File SEGMENTS_DIR = new File(TEMP_DIR, "segments");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final String OFFLINE_TABLE_NAME = "testTable_OFFLINE";
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
      .addSingleValueDimension("pk", FieldSpec.DataType.INT).addMetric("ts", FieldSpec.DataType.INT)
      .setPrimaryKeyColumns(List.of("pk")).build();
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).build();
  private static final double METADATA_TTL = 30;

  private final Set<String> _contendedSegments = ConcurrentHashMap.newKeySet();
  private TableDataManager _tableDataManager;

  @BeforeMethod
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(TEMP_DIR);
    FileUtils.forceMkdir(TEMP_DIR);
    ServerMetrics.register(mock(ServerMetrics.class));
    _contendedSegments.clear();
    _tableDataManager = mock(TableDataManager.class);
    when(_tableDataManager.getTableDataDir()).thenReturn(TEMP_DIR);
    ConcurrentHashMap<String, ReentrantLock> segmentLocks = new ConcurrentHashMap<>();
    when(_tableDataManager.getSegmentLock(anyString())).thenAnswer(
        invocation -> segmentLocks.computeIfAbsent(invocation.getArgument(0), this::newSegmentLock));
    buildSegment("segA", new int[]{1, 2, 3}, 100);
    buildSegment("segB", new int[]{1, 2}, 290);
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  @DataProvider
  public static Object[][] restartModes() {
    // Whether to preload the segments with snapshot on restart, and whether to add segB before segA
    return new Object[][]{{false, false}, {false, true}, {true, false}, {true, true}};
  }

  @Test(dataProvider = "restartModes")
  public void testRestartWithoutMissedSnapshot(boolean preload, boolean addSegBFirst)
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    manager.takeSnapshot();
    assertEquals(persistedWatermark(manager), 290.0);
    close(manager, segA, segB);

    assertEquals(restart(preload, addSegBFirst), "{2} | {0,1}");
  }

  /// segA never got a snapshot, e.g. its segmentLock was held by a reload whenever the snapshot was taken.
  @Test(dataProvider = "restartModes")
  public void testRestartWithMissingSnapshot(boolean preload, boolean addSegBFirst)
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    _contendedSegments.add("segA");
    manager.takeSnapshot();
    assertFalse(hasSnapshot("segA"));
    assertTrue(hasSnapshot("segB"));
    // Capped to keep segA within TTL: 100 >= 130 - 30
    assertEquals(persistedWatermark(manager), 130.0);
    close(manager, segA, segB);

    assertEquals(restart(preload, addSegBFirst), "{2} | {0,1}");
  }

  /// segA got a snapshot while all its docs were valid, then missed the snapshot after segB invalidated 2 of them.
  @Test(dataProvider = "restartModes")
  public void testRestartWithStaleSnapshot(boolean preload, boolean addSegBFirst)
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    manager.takeSnapshot();
    assertEquals(loadSnapshot("segA"), "{0,1,2}");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    _contendedSegments.add("segA");
    manager.takeSnapshot();
    assertEquals(loadSnapshot("segA"), "{0,1,2}");
    // segB is not snapshotted either as the loop for segments without snapshot is skipped
    assertFalse(hasSnapshot("segB"));
    assertEquals(persistedWatermark(manager), 130.0);
    close(manager, segA, segB);

    assertEquals(restart(preload, addSegBFirst), "{2} | {0,1}");
  }

  @Test
  public void testWatermarkAdvancesOnceMissedSnapshotIsTaken()
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    _contendedSegments.add("segA");
    manager.takeSnapshot();
    assertEquals(persistedWatermark(manager), 130.0);
    // The watermark in memory is not capped, so the expired primary keys are still removed as before
    assertEquals(manager.getWatermark(), 290.0);

    _contendedSegments.clear();
    manager.takeSnapshot();
    assertEquals(loadSnapshot("segA"), "{2}");
    assertEquals(persistedWatermark(manager), 290.0);
    close(manager, segA, segB);
  }

  /// The just committed segment can miss its snapshot because its segmentLock is still held by the thread replacing the
  /// consuming segment. It is within TTL, so it should not hold back the persisted watermark.
  @Test
  public void testMissedSnapshotWithinTtlDoesNotCapWatermark()
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    _contendedSegments.add("segB");
    manager.takeSnapshot();
    assertTrue(hasSnapshot("segA"));
    assertFalse(hasSnapshot("segB"));
    assertEquals(persistedWatermark(manager), 290.0);
    close(manager, segA, segB);

    for (Object[] restartMode : restartModes()) {
      assertEquals(restart((boolean) restartMode[0], (boolean) restartMode[1]), "{2} | {0,1}");
    }
  }

  /// Stopping the metadata manager does not take a snapshot. Rows consumed into the consuming segment are not
  /// committed, and are consumed again after a restart, so the snapshots must not include the doc invalidated by them.
  /// Otherwise pk 1 would be invisible after a restart until the consuming segment catches up again.
  @Test
  public void testStopDoesNotSnapshotUncommittedUpdates()
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    manager.takeSnapshot();
    MutableSegment consumingSegment = mock(MutableSegment.class);
    when(consumingSegment.getSegmentName()).thenReturn("segC");
    when(consumingSegment.getValidDocIds()).thenReturn(new ThreadSafeMutableRoaringBitmap());
    manager.addRecord(consumingSegment, new RecordInfo(new PrimaryKey(new Object[]{1}), 0, 200, false));
    assertEquals(segA.getValidDocIds().getMutableRoaringBitmap().toString(), "{1,2}");
    manager.stop();
    manager.close();
    segA.destroy();
    assertEquals(loadSnapshot("segA"), "{0,1,2}");

    manager = newManager();
    segA = load("segA");
    manager.preloadSegment(segA);
    assertEquals(segA.getValidDocIds().getMutableRoaringBitmap().toString(), "{0,1,2}");
    manager.stop();
    manager.close();
    segA.destroy();
  }

  /// A full upsert REALTIME table skips snapshots until it gets its first consuming segment.
  @Test
  public void testRealtimeSkipsSnapshotBeforeFirstConsumingSegment()
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(REALTIME_TABLE_NAME, false);
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    manager.takeSnapshot();
    assertFalse(hasSnapshot("segA"));
    assertFalse(hasSnapshot("segB"));
    close(manager, segA, segB);
  }

  /// An OFFLINE table never gets a consuming segment, so it takes snapshots and persists the TTL watermark without one.
  @Test
  public void testOfflineTakesSnapshotWithoutConsumingSegment()
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(OFFLINE_TABLE_NAME, false);
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    manager.takeSnapshot();
    assertEquals(loadSnapshot("segA"), "{2}");
    assertEquals(loadSnapshot("segB"), "{0,1}");
    assertEquals(persistedWatermark(manager), 290.0);
    close(manager, segA, segB);
  }

  /// The snapshot is taken before removing the expired primary keys, as on a REALTIME commit. pk 3 only exists in segA,
  /// which is out of TTL, so it is removed. After a restart, segA is skipped as out of TTL and gets its valid docs from
  /// the snapshot, so its primary keys are not added back.
  @Test(dataProvider = "restartModes")
  public void testOfflineRestartAfterTtlCleanup(boolean preload, boolean addSegBFirst)
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(OFFLINE_TABLE_NAME, false);
    ImmutableSegmentImpl segA = addSegment(manager, "segA");
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    manager.takeSnapshot();
    manager.removeExpiredPrimaryKeys();
    assertEquals(manager.getNumPrimaryKeys(), 2);
    close(manager, segA, segB);

    manager = newManager(OFFLINE_TABLE_NAME, false);
    assertEquals(persistedWatermark(manager), 290.0);
    segA = load("segA");
    segB = load("segB");
    List<ImmutableSegmentImpl> segments = addSegBFirst ? List.of(segB, segA) : List.of(segA, segB);
    for (ImmutableSegmentImpl segment : segments) {
      if (preload) {
        manager.preloadSegment(segment);
      } else {
        manager.addSegment(segment);
      }
    }
    assertEquals(validDocIds(segA) + " | " + validDocIds(segB), "{2} | {0,1}");
    assertEquals(manager.getNumPrimaryKeys(), 2);
    close(manager, segA, segB);
  }

  /// A backfill uploaded after the snapshot persisted the TTL watermark is out of TTL and has no snapshot. On an
  /// OFFLINE table it's added through the regular flow, so its row of pk 1 loses to the newer one in segB. A REALTIME
  /// table still skips it with all docs valid.
  @Test(dataProvider = "backfillCases")
  public void testBackfillOutOfTtlWithoutSnapshot(String tableNameWithType, String expectedValidDocIds)
      throws Exception {
    buildSegment("backfill", new int[]{1}, 100);
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(tableNameWithType, true);
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    manager.takeSnapshot();
    assertEquals(persistedWatermark(manager), 290.0);
    ImmutableSegmentImpl backfill = addSegment(manager, "backfill");
    assertEquals(validDocIds(backfill) + " | " + validDocIds(segB), expectedValidDocIds);
    close(manager, segB, backfill);
  }

  @DataProvider
  public static Object[][] backfillCases() {
    // Valid docs of the backfill and segB
    return new Object[][]{{OFFLINE_TABLE_NAME, "{} | {0,1}"}, {REALTIME_TABLE_NAME, "ALL | {0,1}"}};
  }

  /// Removing the expired primary keys forgets them, so an older row of a forgotten key loaded afterwards is valid
  /// again, next to the newer row. OfflineTableDataManager thus removes them only once all the segments assigned to the
  /// server are loaded, e.g. not while a rebalance or a bulk upload loads the newer segment before the older one.
  @Test(dataProvider = "removeBeforeOlderLoadsCases")
  public void testRemovingExpiredKeysBeforeOlderSegmentLoads(boolean removeBeforeOlderLoads,
      String expectedValidDocIds)
      throws Exception {
    buildSegment("newer", new int[]{7}, 250);
    buildSegment("older", new int[]{7}, 200);
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(OFFLINE_TABLE_NAME, true);
    // pk 7 is out of TTL against the largest seen comparison value 290
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    ImmutableSegmentImpl newer = addSegment(manager, "newer");
    if (removeBeforeOlderLoads) {
      manager.removeExpiredPrimaryKeys();
    }
    ImmutableSegmentImpl older = addSegment(manager, "older");
    manager.removeExpiredPrimaryKeys();
    assertEquals(validDocIds(newer) + " | " + validDocIds(older), expectedValidDocIds);
    close(manager, segB, newer, older);
  }

  @DataProvider
  public static Object[][] removeBeforeOlderLoadsCases() {
    // Valid docs of the newer and the older segment. Removing before the older segment loads makes both rows of pk 7
    // valid.
    return new Object[][]{{true, "{0} | {0}"}, {false, "{0} | {}"}};
  }

  /// A reload rebuilds the upsert metadata from the validDocIds snapshot when TTL is enabled, so the row of a key
  /// removed as out of TTL that is not valid in the reloaded segment stays not valid. Without the snapshot, the reload
  /// would scan all docs and make it valid again, next to the newer row.
  @Test(dataProvider = "reloadCases")
  public void testOfflineReloadUsesSnapshotAfterRemovingExpiredKeys(boolean withSnapshot, String expectedValidDocIds)
      throws Exception {
    buildSegment("newer", new int[]{7}, 250);
    buildSegment("older", new int[]{7}, 200);
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager(OFFLINE_TABLE_NAME, true);
    ImmutableSegmentImpl segB = addSegment(manager, "segB");
    ImmutableSegmentImpl older = addSegment(manager, "older");
    ImmutableSegmentImpl newer = addSegment(manager, "newer");
    manager.takeSnapshot();
    // pk 7 is out of TTL against the largest seen comparison value 290
    manager.removeExpiredPrimaryKeys();
    if (!withSnapshot) {
      older.deleteSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    }
    ImmutableSegmentImpl reloaded = load("older");
    manager.replaceSegment(reloaded, older);
    assertEquals(validDocIds(newer) + " | " + validDocIds(reloaded), expectedValidDocIds);
    close(manager, segB, newer, older, reloaded);
  }

  @DataProvider
  public static Object[][] reloadCases() {
    // Valid docs of the newer and the reloaded older segment. Without the snapshot, the reload makes pk 7 valid again.
    return new Object[][]{{true, "{0} | {}"}, {false, "{0} | {0}"}};
  }

  private ReentrantLock newSegmentLock(String segmentName) {
    return new ReentrantLock() {
      @Override
      public boolean tryLock() {
        return !_contendedSegments.contains(segmentName) && super.tryLock();
      }
    };
  }

  private ConcurrentMapPartitionUpsertMetadataManager newManager() {
    return newManager(REALTIME_TABLE_NAME, true);
  }

  private ConcurrentMapPartitionUpsertMetadataManager newManager(String tableNameWithType,
      boolean gotFirstConsumingSegment) {
    UpsertContext context = new UpsertContext.Builder().setTableConfig(TABLE_CONFIG).setSchema(SCHEMA)
        .setTableDataManager(_tableDataManager).setPrimaryKeyColumns(List.of("pk"))
        .setComparisonColumns(List.of("ts")).setEnableSnapshot(true).setMetadataTTL(METADATA_TTL)
        .setTableIndexDir(TEMP_DIR).build();
    ConcurrentMapPartitionUpsertMetadataManager manager =
        new ConcurrentMapPartitionUpsertMetadataManager(tableNameWithType, 0, context);
    manager._gotFirstConsumingSegment = gotFirstConsumingSegment;
    return manager;
  }

  private static void buildSegment(String segmentName, int[] primaryKeys, int timestamp)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>();
    for (int primaryKey : primaryKeys) {
      GenericRow row = new GenericRow();
      row.putValue("pk", primaryKey);
      row.putValue("ts", timestamp);
      rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    config.setOutDir(SEGMENTS_DIR.getAbsolutePath());
    config.setSegmentName(segmentName);
    config.setTableName(RAW_TABLE_NAME);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
  }

  private static ImmutableSegmentImpl load(String segmentName)
      throws Exception {
    return (ImmutableSegmentImpl) ImmutableSegmentLoader.load(new File(SEGMENTS_DIR, segmentName), ReadMode.mmap);
  }

  private static ImmutableSegmentImpl addSegment(ConcurrentMapPartitionUpsertMetadataManager manager,
      String segmentName)
      throws Exception {
    ImmutableSegmentImpl segment = load(segmentName);
    manager.addSegment(segment);
    return segment;
  }

  private static boolean hasSnapshot(String segmentName)
      throws Exception {
    ImmutableSegmentImpl segment = load(segmentName);
    try {
      return segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME) != null;
    } finally {
      segment.destroy();
    }
  }

  private static String loadSnapshot(String segmentName)
      throws Exception {
    ImmutableSegmentImpl segment = load(segmentName);
    try {
      return String.valueOf(segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
    } finally {
      segment.destroy();
    }
  }

  private static double persistedWatermark(ConcurrentMapPartitionUpsertMetadataManager manager) {
    double watermark = WatermarkUtils.loadWatermark(manager.getWatermarkFile(), BasePartitionUpsertMetadataManager
        .TTL_WATERMARK_NOT_SET);
    assertEquals(manager.getPersistedWatermark(), watermark, "persisted watermark in memory and on disk differ");
    return watermark;
  }

  private static void close(ConcurrentMapPartitionUpsertMetadataManager manager, ImmutableSegmentImpl... segments)
      throws Exception {
    manager.stop();
    manager.close();
    for (ImmutableSegmentImpl segment : segments) {
      segment.destroy();
    }
  }

  /// Loads the segments into a new metadata manager as a server restart does: preloads the segments with snapshot
  /// first if preload is enabled, then adds the remaining segments. Returns the valid docs as "segA | segB", where
  /// "ALL" means no validDocIds, i.e. all docs are returned by queries.
  private String restart(boolean preload, boolean addSegBFirst)
      throws Exception {
    ConcurrentMapPartitionUpsertMetadataManager manager = newManager();
    // The persisted watermark is loaded from the watermark file on restart
    persistedWatermark(manager);
    ImmutableSegmentImpl segA = load("segA");
    ImmutableSegmentImpl segB = load("segB");
    List<ImmutableSegmentImpl> segments = addSegBFirst ? List.of(segB, segA) : List.of(segA, segB);
    List<ImmutableSegmentImpl> segmentsToAdd = new ArrayList<>();
    for (ImmutableSegmentImpl segment : segments) {
      if (preload && segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME) != null) {
        manager.preloadSegment(segment);
      } else {
        segmentsToAdd.add(segment);
      }
    }
    for (ImmutableSegmentImpl segment : segmentsToAdd) {
      manager.addSegment(segment);
    }
    String validDocIds = validDocIds(segA) + " | " + validDocIds(segB);
    close(manager, segA, segB);
    return validDocIds;
  }

  private static String validDocIds(ImmutableSegmentImpl segment) {
    ThreadSafeMutableRoaringBitmap validDocIds = segment.getValidDocIds();
    return validDocIds != null ? validDocIds.getMutableRoaringBitmap().toString() : "ALL";
  }
}
