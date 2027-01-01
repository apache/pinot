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
package org.apache.pinot.plugin.minion.tasks.upsertcompaction;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import javax.ws.rs.NotFoundException;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.MinionMeter;
import org.apache.pinot.common.metrics.MinionMetrics;
import org.apache.pinot.common.restlet.resources.ValidDocIdsBitmapResponse;
import org.apache.pinot.common.restlet.resources.ValidDocIdsType;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.common.utils.ServiceStatus;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.controller.util.ServerSegmentMetadataReader;
import org.apache.pinot.core.common.MinionConstants;
import org.apache.pinot.core.common.MinionConstants.UpsertCompactionTask;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.minion.MinionContext;
import org.apache.pinot.minion.event.MinionEventObserver;
import org.apache.pinot.plugin.minion.tasks.MinionTaskTestUtils;
import org.apache.pinot.plugin.minion.tasks.MinionTaskUtils;
import org.apache.pinot.plugin.minion.tasks.SegmentConversionResult;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Segment.Realtime;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.OngoingStubbing;
import org.roaringbitmap.RoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class UpsertCompactionTaskExecutorTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String CLUSTER_NAME = "testCluster";
  private static final String TASK_TYPE = UpsertCompactionTask.TASK_TYPE;
  private static final long EXPECTED_CRC = 1000L;
  private static final long DATA_CRC = 5000L;
  private static final String PK_COLUMN = "pk";
  private static final String METRIC_COLUMN = "m";
  private static final String SEGMENT_ZK_METADATA_PATH =
      ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, SEGMENT_NAME);

  private MinionMetrics _minionMetrics;
  private MinionMetrics _previousMinionMetrics;
  private HelixManager _previousHelixManager;
  private ZkHelixPropertyStore<ZNRecord> _previousPropertyStore;
  private MinionEventObserver _eventObserver;
  private File _tempDir;
  private File _indexDir;
  private File _workingDir;

  @BeforeMethod
  public void setUp()
      throws Exception {
    _minionMetrics = mock(MinionMetrics.class);
    _previousMinionMetrics = MinionTaskTestUtils.setMinionMetrics(_minionMetrics);
    _previousHelixManager = MinionContext.getInstance().getHelixManager();
    _previousPropertyStore = MinionContext.getInstance().getHelixPropertyStore();
    _eventObserver = mock(MinionEventObserver.class);

    _tempDir = new File(FileUtils.getTempDirectory(), "UpsertCompactionTaskExecutorTest-" + System.nanoTime());
    _indexDir = new File(_tempDir, "indexDir");
    _workingDir = new File(_tempDir, "workingDir");
    assertTrue(_indexDir.mkdirs());
    assertTrue(_workingDir.mkdirs());
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown()
      throws Exception {
    if (_minionMetrics != null) {
      MinionTaskTestUtils.setMinionMetrics(_previousMinionMetrics);
    }
    MinionContext.getInstance().setHelixManager(_previousHelixManager);
    MinionContext.getInstance().setHelixPropertyStore(_previousPropertyStore);
    FileUtils.deleteQuietly(_tempDir);
  }

  @Test
  public void testGetServers() {
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    Map<String, String> map = new HashMap<>();
    map.put("server1", SegmentStateModel.ONLINE);
    externalViewSegmentAssignment.put(SEGMENT_NAME, map);
    HelixAdmin clusterManagementTool = mock(HelixAdmin.class);
    MinionContext minionContext = MinionContext.getInstance();
    when(clusterManagementTool.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);
    HelixManager helixManager = mock(HelixManager.class);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(helixManager.getClusterManagmentTool()).thenReturn(clusterManagementTool);
    minionContext.setHelixManager(helixManager);

    List<String> servers = MinionTaskUtils.getServers(SEGMENT_NAME, REALTIME_TABLE_NAME,
        helixManager.getClusterManagmentTool(), helixManager.getClusterName());

    assertEquals(servers.get(0), "server1");

    // verify exception thrown with OFFLINE server
    map.put("server1", SegmentStateModel.OFFLINE);
    assertThrows(IllegalStateException.class,
        () -> MinionTaskUtils.getServers(SEGMENT_NAME, REALTIME_TABLE_NAME,
            helixManager.getClusterManagmentTool(), helixManager.getClusterName()));
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // segment start/end offset, segment ZK metadata start/end offset, expected start/end offset
        // The full selection policy is covered by SegmentMetadataUtilsTest, these rebuild a segment for each source
        // The stream offsets in the segment ZK metadata are preferred over the ones recorded in the original segment
        {"100", "200", "300", "400", "300", "400"},
        // Offsets are opaque strings which can contain commas
        {null, null, "p0,100", "p0,200", "p0,100", "p0,200"},
        // The stream offsets recorded in the original segment are kept when the segment ZK metadata has none
        {"p0,100", "p0,200", null, null, "p0,100", "p0,200"},
        // or only one of them
        {"100", "200", "300", null, "100", "200"},
        // A segment without stream offsets stays without them
        {null, null, null, null, null, null}
    };
  }

  /// The compacted segment keeps the segment name, so it must keep the stream start/end offsets of the original
  /// segment. Without them the deep store copy of an LLC segment can no longer be uploaded as a new segment.
  @Test(dataProvider = "streamOffsets")
  public void testConvertKeepsStreamOffsets(@Nullable String segmentStartOffset, @Nullable String segmentEndOffset,
      @Nullable String zkStartOffset, @Nullable String zkEndOffset, @Nullable String expectedStartOffset,
      @Nullable String expectedEndOffset)
      throws Exception {
    File tempDir = new File(FileUtils.getTempDirectory(), "UpsertCompactionTaskExecutorTest");
    FileUtils.deleteDirectory(tempDir);
    try {
      String d1 = "d1";
      TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
          .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
          .build();
      Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
          .addSingleValueDimension(d1, FieldSpec.DataType.INT)
          .setPrimaryKeyColumns(List.of(d1))
          .build();

      // Build a segment with LLC segment name. The stream start/end offsets are recorded in the segment metadata when
      // they are given, the way a committed realtime segment looks like.
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 5, 0L).getSegmentName();
      int numRows = 10;
      List<GenericRow> rows = new ArrayList<>(numRows);
      for (int i = 0; i < numRows; i++) {
        GenericRow row = new GenericRow();
        row.putValue(d1, i);
        rows.add(row);
      }
      File originalSegmentDir = new File(tempDir, "originalSegment");
      SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
      config.setOutDir(originalSegmentDir.getPath());
      config.setSegmentName(segmentName);
      if (segmentStartOffset != null || segmentEndOffset != null) {
        SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
        segmentZKPropsConfig.setStartOffset(segmentStartOffset);
        segmentZKPropsConfig.setEndOffset(segmentEndOffset);
        config.setSegmentZKPropsConfig(segmentZKPropsConfig);
      }
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
      driver.build();
      File originalIndexDir = new File(originalSegmentDir, segmentName);
      SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(originalIndexDir);
      Assert.assertEquals(originalSegmentMetadata.getStartOffset(), segmentStartOffset);
      Assert.assertEquals(originalSegmentMetadata.getEndOffset(), segmentEndOffset);

      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      segmentZKMetadata.setStartOffset(zkStartOffset);
      segmentZKMetadata.setEndOffset(zkEndOffset);
      String segmentZKMetadataPath =
          ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, segmentName);

      @SuppressWarnings("unchecked")
      ZkHelixPropertyStore<ZNRecord> helixPropertyStore = Mockito.mock(ZkHelixPropertyStore.class);
      Mockito.when(helixPropertyStore.get("/CONFIGS/TABLE/" + REALTIME_TABLE_NAME, null, AccessOption.PERSISTENT))
          .thenReturn(TableConfigSerDeUtils.toZNRecord(tableConfig));
      Mockito.when(helixPropertyStore.get("/SCHEMAS/" + RAW_TABLE_NAME, null, AccessOption.PERSISTENT))
          .thenReturn(SchemaSerDeUtils.toZNRecord(schema));
      Mockito.when(helixPropertyStore.get(segmentZKMetadataPath, null, AccessOption.PERSISTENT))
          .thenReturn(segmentZKMetadata.toZNRecord());
      MinionContext.getInstance().setHelixPropertyStore(helixPropertyStore);

      // Only the first half of the docs are still valid
      int numValidDocs = numRows / 2;
      RoaringBitmap validDocIds = RoaringBitmap.bitmapOfRange(0, numValidDocs);

      UpsertCompactionTaskExecutor executor = new UpsertCompactionTaskExecutor();
      executor.setMinionEventObserver(MinionTaskTestUtils.getMinionProgressObserver());
      PinotTaskConfig pinotTaskConfig = new PinotTaskConfig(MinionConstants.UpsertCompactionTask.TASK_TYPE,
          Map.of(MinionConstants.TABLE_NAME_KEY, REALTIME_TABLE_NAME, MinionConstants.SEGMENT_NAME_KEY, segmentName,
              MinionConstants.ORIGINAL_SEGMENT_CRC_KEY, String.valueOf(originalSegmentMetadata.getCrc())));

      File compactedIndexDir;
      try (MockedStatic<MinionTaskUtils> minionTaskUtils = Mockito.mockStatic(MinionTaskUtils.class)) {
        minionTaskUtils.when(() -> MinionTaskUtils.getValidDocIdsType(Mockito.any(), Mockito.anyMap(), Mockito.any()))
            .thenCallRealMethod();
        // Valid doc ids are fetched from the servers over HTTP, so stub them
        minionTaskUtils.when(
            () -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(Mockito.eq(REALTIME_TABLE_NAME),
                Mockito.eq(segmentName), Mockito.anyString(), Mockito.any(), Mockito.anyLong(),
                Mockito.anyLong())).thenReturn(validDocIds);
        compactedIndexDir =
            executor.convert(pinotTaskConfig, originalIndexDir, new File(tempDir, "compactedSegment")).getFile();
      }

      SegmentMetadataImpl compactedSegmentMetadata = new SegmentMetadataImpl(compactedIndexDir);
      Assert.assertEquals(compactedSegmentMetadata.getName(), segmentName);
      Assert.assertEquals(compactedSegmentMetadata.getTotalDocs(), numValidDocs);
      Assert.assertEquals(compactedSegmentMetadata.getStartOffset(), expectedStartOffset);
      Assert.assertEquals(compactedSegmentMetadata.getEndOffset(), expectedEndOffset);

      // Older versions read the offsets as plain strings, and must get them in full as well
      PropertiesConfiguration compactedProperties = SegmentMetadataUtils.getPropertiesConfiguration(compactedIndexDir);
      Assert.assertEquals(compactedProperties.getString(Realtime.START_OFFSET, null), expectedStartOffset);
      Assert.assertEquals(compactedProperties.getString(Realtime.END_OFFSET, null), expectedEndOffset);

      // The segment ZK metadata is read once for the stream offsets
      Mockito.verify(helixPropertyStore).get(segmentZKMetadataPath, null, AccessOption.PERSISTENT);
    } finally {
      FileUtils.deleteDirectory(tempDir);
    }
  }

  @Test
  public void testValidateDownloadedSegmentCrcMatch() {
    TestableExecutor executor = newExecutor();
    executor.validateDownloadedSegmentCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, EXPECTED_CRC, DATA_CRC,
        false, true);
    // Equal segment CRCs need no ZK read.
    assertEquals(executor._zkDataCrcReads, 0);
    verifyNoInteractions(_minionMetrics);
  }

  @DataProvider
  public Object[][] mismatchedDataCrcs() {
    // {data CRC in ZK, data CRC of the downloaded copy}; Long.MIN_VALUE is how an absent on-disk data CRC is reported.
    return new Object[][]{{-1L, DATA_CRC}, {DATA_CRC, 7777L}, {DATA_CRC, Long.MIN_VALUE}};
  }

  @Test(dataProvider = "mismatchedDataCrcs")
  public void testValidateDownloadedSegmentCrcMismatchThrowsAndMeters(long zkDataCrc, long downloadedDataCrc) {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = zkDataCrc;
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> executor.validateDownloadedSegmentCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L,
            downloadedDataCrc, false, true));
    assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
    verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
    verifyNoMoreInteractions(_minionMetrics);
  }

  @Test
  public void testValidateDownloadedSegmentCrcDataCrcFallback() {
    // Segment CRCs differ but ZK and the downloaded copy report the same data CRC (index-only drift).
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = DATA_CRC;
    executor.validateDownloadedSegmentCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, DATA_CRC, false,
        true);
    assertEquals(executor._zkDataCrcReads, 1);
    verifyNoInteractions(_minionMetrics);
  }

  @Test
  public void testValidateDownloadedSegmentCrcNoDataCrcFallbackForNullableColumns() {
    // The data CRCs match, but they don't cover null value vectors, so they can't vouch for the downloaded copy.
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = DATA_CRC;
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> executor.validateDownloadedSegmentCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, DATA_CRC,
            false, false));
    assertTrue(e.getMessage().contains("nullable columns"), e.getMessage());
    assertEquals(executor._zkDataCrcReads, 0);
    verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
    verifyNoMoreInteractions(_minionMetrics);
  }

  @Test
  public void testValidateDownloadedSegmentCrcIgnoreMismatch() {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = -1;
    executor.validateDownloadedSegmentCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, DATA_CRC, true,
        false);
    assertEquals(executor._zkDataCrcReads, 0);
    verifyNoInteractions(_minionMetrics);
  }

  @Test
  public void testGetZkDataCrcOnlyForTheGeneratedSegmentVersionWithUseDataCrc() {
    UpsertCompactionTaskExecutor executor = new UpsertCompactionTaskExecutor();
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    segmentZKMetadata.setCrc(EXPECTED_CRC);
    segmentZKMetadata.setDataCrc(DATA_CRC);
    segmentZKMetadata.setUseDataCrc(true);
    try (MockedStatic<ZKMetadataProvider> zk = mockStatic(ZKMetadataProvider.class)) {
      zk.when(() -> ZKMetadataProvider.getSegmentZKMetadata(any(), eq(REALTIME_TABLE_NAME), eq(SEGMENT_NAME)))
          .thenReturn(segmentZKMetadata);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), DATA_CRC);
      // The segment was replaced after the task was generated: its data CRC must not vouch for the old version.
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC + 1), -1L);

      // Uploaded or refreshed segments don't use the data CRC.
      segmentZKMetadata.setUseDataCrc(false);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), -1L);
      segmentZKMetadata.setUseDataCrc(true);

      segmentZKMetadata.setDataCrc(-1);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), -1L);

      zk.when(() -> ZKMetadataProvider.getSegmentZKMetadata(any(), eq(REALTIME_TABLE_NAME), eq(SEGMENT_NAME)))
          .thenReturn(null);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), -1L);
    }
  }

  @Test
  public void testHasNullableColumn() {
    TableConfig tableConfig = createUpsertTableConfig();
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(PK_COLUMN, FieldSpec.DataType.INT)
        .addMetric(METRIC_COLUMN, FieldSpec.DataType.INT)
        .build();
    assertFalse(UpsertCompactionTaskExecutor.hasNullableColumn(tableConfig, schema));
    tableConfig.getIndexingConfig().setNullHandlingEnabled(true);
    assertTrue(UpsertCompactionTaskExecutor.hasNullableColumn(tableConfig, schema));

    // Column-based null handling ignores the table level flag, and a column is nullable unless marked notNull.
    schema.setEnableColumnBasedNullHandling(true);
    assertTrue(UpsertCompactionTaskExecutor.hasNullableColumn(tableConfig, schema));
    schema.getFieldSpecFor(PK_COLUMN).setNotNull(true);
    schema.getFieldSpecFor(METRIC_COLUMN).setNotNull(true);
    assertFalse(UpsertCompactionTaskExecutor.hasNullableColumn(tableConfig, schema));
    schema.getFieldSpecFor(METRIC_COLUMN).setNotNull(false);
    tableConfig.getIndexingConfig().setNullHandlingEnabled(false);
    assertTrue(UpsertCompactionTaskExecutor.hasNullableColumn(tableConfig, schema));
  }

  @Test
  public void testConvertEmptyValidDocIdsSkipsWithMeter()
      throws Exception {
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      stubValidDocIdsFetch(mocked).thenReturn(new RoaringBitmap());

      SegmentConversionResult result = executor.convert(task, _indexDir, _workingDir);
      assertNull(result.getFile());
      assertEquals(result.getSegmentName(), SEGMENT_NAME);
      assertFalse(_indexDir.exists());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_EMPTY_VALID_DOC_IDS_SKIPPED, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("validDocIds is empty"));
    }
  }

  @Test
  public void testConvertDownloadedSegmentCrcMismatchThrows()
      throws Exception {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = -1;
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(9999L);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      IllegalStateException e = expectThrows(IllegalStateException.class,
          () -> executor.convert(createTaskConfig(false), _indexDir, _workingDir));
      assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(anyString(), anyString(), anyString(),
          any(), anyLong(), anyLong()), never());
    }
  }

  @Test
  public void testConvertIgnoreCrcMismatchProceedsToValidDocIdsFetch()
      throws Exception {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = -1;
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(9999L);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      stubValidDocIdsFetch(mocked).thenReturn(new RoaringBitmap());

      SegmentConversionResult result = executor.convert(createTaskConfig(true), _indexDir, _workingDir);
      assertNull(result.getFile());
      assertEquals(executor._zkDataCrcReads, 0);
      // The replicas are still checked against the generator (ZK) CRC, not the CRC of the downloaded copy.
      mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(eq(REALTIME_TABLE_NAME),
          eq(SEGMENT_NAME), eq(ValidDocIdsType.SNAPSHOT.name()), any(), eq(EXPECTED_CRC), eq(DATA_CRC)));
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_EMPTY_VALID_DOC_IDS_SKIPPED, 1L);
      verifyNoMoreInteractions(_minionMetrics);
    }
  }

  /// Pins the `ignoreCrcMismatch` contract: when the downloaded copy differs from ZK, a replica that matches the
  /// generator (ZK) CRC is accepted, as before this change.
  @Test
  public void testConvertIgnoreCrcMismatchUsesGeneratorCrcForServerCheck()
      throws Exception {
    long downloadedCrc = 2000L;
    setUpReplicas("server1");
    TestableExecutor executor = newExecutor();
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(downloadedCrc);
        MockedConstruction<ServerSegmentMetadataReader> readers =
            mockReplicaResponses(bitmapResponse("server1", EXPECTED_CRC, new RoaringBitmap()))) {
      SegmentConversionResult result = executor.convert(createTaskConfig(true), _indexDir, _workingDir);
      assertNull(result.getFile());
      assertEquals(readers.constructed().size(), 1);
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_EMPTY_VALID_DOC_IDS_SKIPPED, 1L);
      verifyNoMoreInteractions(_minionMetrics);
    }
  }

  @Test
  public void testConvertMetersAndRethrowsWhenNoOnlineServer()
      throws Exception {
    HelixAdmin admin = mock(HelixAdmin.class);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    externalView.getRecord().getMapFields().put(SEGMENT_NAME, Map.of("server1", SegmentStateModel.OFFLINE));
    when(admin.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);
    HelixManager helixManager = mock(HelixManager.class);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(helixManager.getClusterManagmentTool()).thenReturn(admin);
    MinionContext.getInstance().setHelixManager(helixManager);

    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC)) {
      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertTrue(e.getMessage().contains("Failed to find any ONLINE servers"), e.getMessage());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("Failed to find any ONLINE servers"));
    }
  }

  @Test
  public void testConvertMetersAndRethrowsNotFoundFromServer()
      throws Exception {
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    NotFoundException notFound = new NotFoundException("Unable to retrieve validDocIds bitmap for segment");
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      stubValidDocIdsFetch(mocked).thenThrow(notFound);

      NotFoundException e = expectThrows(NotFoundException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertSame(e, notFound);
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains(notFound.getMessage()));
    }
  }

  /// A server can leave the cluster between the external view lookup and the instance config read, outside the HTTP
  /// fetch that maps its failures to [IllegalStateException].
  @Test
  public void testConvertMetersAndRethrowsInstanceConfigFailure()
      throws Exception {
    HelixAdmin admin = setUpReplicas("server1");
    HelixException helixException = new HelixException("Instance server1 does not exist in cluster " + CLUSTER_NAME);
    when(admin.getInstanceConfig(CLUSTER_NAME, "server1")).thenThrow(helixException);
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC)) {
      HelixException e = expectThrows(HelixException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertSame(e, helixException);
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("Failed to get validDocIds"));
    }
  }

  @Test
  public void testConvertMetersAndRethrowsCorruptBitmap()
      throws Exception {
    setUpReplicas("server1");
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    ValidDocIdsBitmapResponse corrupt = new ValidDocIdsBitmapResponse(SEGMENT_NAME, Long.toString(EXPECTED_CRC), null,
        ValidDocIdsType.SNAPSHOT, new byte[]{1, 2, 3}, "server1", ServiceStatus.Status.GOOD);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC);
        MockedConstruction<ServerSegmentMetadataReader> readers = mockReplicaResponses(corrupt)) {
      // Not an IllegalStateException: before, such failures skipped the meter and the progress message.
      RuntimeException e = expectThrows(RuntimeException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertFalse(e instanceof IllegalStateException, e.toString());
      assertEquals(readers.constructed().size(), 1);
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("Failed to get validDocIds"));
    }
  }

  /// Two copies of a segment that differ only in which value of a nullable column is null share their data CRC,
  /// which covers only forward indexes and dictionaries. Even with `useDataCrc` set in ZK, the downloaded copy must be
  /// rejected before any replica is asked for its validDocIds, or the surviving doc would keep the wrong null bit.
  @Test
  public void testConvertRejectsCopyDifferingOnlyInNullPositions()
      throws Exception {
    TableConfig tableConfig = createRealSegmentTableConfig(true, null);
    Schema schema = createRealSegmentSchema();
    // The metric's default null value is 0, so a null metric is stored as 0 in the forward index and dictionary.
    File zkCopy = buildSegment(tableConfig, schema, "zkCopy", row(0, null), row(1, 0));
    File downloadedCopy = buildSegment(tableConfig, schema, "downloadedCopy", row(0, 0), row(1, null));
    SegmentMetadataImpl zkCopyMetadata = new SegmentMetadataImpl(zkCopy);
    SegmentMetadataImpl downloadedMetadata = new SegmentMetadataImpl(downloadedCopy);
    assertEquals(downloadedMetadata.getDataCrc(), zkCopyMetadata.getDataCrc());
    assertNotEquals(downloadedMetadata.getCrc(), zkCopyMetadata.getCrc());

    ZkHelixPropertyStore<ZNRecord> propertyStore = mockPropertyStore(tableConfig, schema, zkCopyMetadata, true);
    UpsertCompactionTaskExecutor executor = new UpsertCompactionTaskExecutor();
    executor.setMinionEventObserver(_eventObserver);
    // The fetch is not stubbed: stubbing it records a call of its own, which never() would count.
    try (MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      IllegalStateException e = expectThrows(IllegalStateException.class,
          () -> executor.convert(createTaskConfig(false, zkCopyMetadata.getCrc()), downloadedCopy, _workingDir));
      assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
      mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(anyString(), anyString(), anyString(),
          any(), anyLong(), anyLong()), never());
    }
    verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
    verifyNoMoreInteractions(_minionMetrics);
    // The data CRC is never consulted, so the segment ZK metadata is not even read.
    verify(propertyStore, never()).get(eq(SEGMENT_ZK_METADATA_PATH), any(), anyInt());
    assertFalse(new File(_workingDir, SEGMENT_NAME).exists());
  }

  @DataProvider
  public Object[][] useDataCrc() {
    return new Object[][]{{true}, {false}};
  }

  /// Control for [#testConvertRejectsCopyDifferingOnlyInNullPositions]: without nullable columns, a downloaded copy
  /// that differs only in an extra bloom filter is accepted on the data CRC, but only when ZK sets `useDataCrc`.
  @Test(dataProvider = "useDataCrc")
  public void testConvertDataCrcFallbackForNonNullableTable(boolean useDataCrc)
      throws Exception {
    TableConfig tableConfig = createRealSegmentTableConfig(false, null);
    Schema schema = createRealSegmentSchema();
    File zkCopy = buildSegment(tableConfig, schema, "zkCopy", row(0, 10), row(1, 20));
    File downloadedCopy = buildSegment(createRealSegmentTableConfig(false, List.of(PK_COLUMN)), schema,
        "downloadedCopy", row(0, 10), row(1, 20));
    SegmentMetadataImpl zkCopyMetadata = new SegmentMetadataImpl(zkCopy);
    SegmentMetadataImpl downloadedMetadata = new SegmentMetadataImpl(downloadedCopy);
    assertEquals(downloadedMetadata.getDataCrc(), zkCopyMetadata.getDataCrc());
    assertNotEquals(downloadedMetadata.getCrc(), zkCopyMetadata.getCrc());

    mockPropertyStore(tableConfig, schema, zkCopyMetadata, useDataCrc);
    UpsertCompactionTaskExecutor executor = new UpsertCompactionTaskExecutor();
    executor.setMinionEventObserver(_eventObserver);
    PinotTaskConfig task = createTaskConfig(false, zkCopyMetadata.getCrc());
    try (MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      if (useDataCrc) {
        stubValidDocIdsFetch(mocked).thenReturn(RoaringBitmap.bitmapOf(0));
        File compacted = executor.convert(task, downloadedCopy, _workingDir).getFile();
        assertEquals(new SegmentMetadataImpl(compacted).getTotalDocs(), 1);
        mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(eq(REALTIME_TABLE_NAME),
            eq(SEGMENT_NAME), anyString(), any(), eq(zkCopyMetadata.getCrc()), eq(downloadedMetadata.getDataCrc())));
        verify(_minionMetrics, never()).addMeteredTableValue(anyString(),
            eq(MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH), anyLong());
      } else {
        IllegalStateException e = expectThrows(IllegalStateException.class,
            () -> executor.convert(task, downloadedCopy, _workingDir));
        assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
        mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(anyString(), anyString(), anyString(),
            any(), anyLong(), anyLong()), never());
        verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
            MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
        verifyNoMoreInteractions(_minionMetrics);
      }
    }
  }

  @Test
  public void testConvertLeavesNoOutputWhenReplicasDisagree()
      throws Exception {
    setUpReplicas("server1", "server2");
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC);
        MockedConstruction<ServerSegmentMetadataReader> readers =
            mockReplicaResponses(bitmapResponse("server1", EXPECTED_CRC, RoaringBitmap.bitmapOf(0, 1)),
                bitmapResponse("server2", EXPECTED_CRC, RoaringBitmap.bitmapOf(0, 2)))) {
      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertTrue(e.getMessage().contains("No consensus"), e.getMessage());
      assertEquals(readers.constructed().size(), 2);
      assertFalse(new File(_workingDir, SEGMENT_NAME).exists());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("No consensus"));
    }
  }

  private TestableExecutor newExecutor() {
    TestableExecutor executor = new TestableExecutor();
    executor.setMinionEventObserver(_eventObserver);
    return executor;
  }

  private static PinotTaskConfig createTaskConfig(boolean ignoreCrcMismatch) {
    return createTaskConfig(ignoreCrcMismatch, EXPECTED_CRC);
  }

  private static PinotTaskConfig createTaskConfig(boolean ignoreCrcMismatch, long expectedCrc) {
    Map<String, String> configs = new HashMap<>();
    configs.put(MinionConstants.TABLE_NAME_KEY, REALTIME_TABLE_NAME);
    configs.put(MinionConstants.SEGMENT_NAME_KEY, SEGMENT_NAME);
    configs.put(MinionConstants.ORIGINAL_SEGMENT_CRC_KEY, String.valueOf(expectedCrc));
    configs.put(UpsertCompactionTask.IGNORE_CRC_MISMATCH_KEY, String.valueOf(ignoreCrcMismatch));
    configs.put(UpsertCompactionTask.VALID_DOC_IDS_TYPE, ValidDocIdsType.SNAPSHOT.name());
    return new PinotTaskConfig(TASK_TYPE, configs);
  }

  private static TableConfig createUpsertTableConfig() {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    return new TableConfigBuilder(TableType.REALTIME).setTableName("testTable").setUpsertConfig(upsertConfig).build();
  }

  private static TableConfig createRealSegmentTableConfig(boolean nullHandlingEnabled,
      @Nullable List<String> bloomFilterColumns) {
    return new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL)).setNullHandlingEnabled(nullHandlingEnabled)
        .setBloomFilterColumns(bloomFilterColumns).build();
  }

  private static Schema createRealSegmentSchema() {
    return new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(PK_COLUMN, FieldSpec.DataType.INT)
        .addMetric(METRIC_COLUMN, FieldSpec.DataType.INT)
        .setPrimaryKeyColumns(List.of(PK_COLUMN))
        .build();
  }

  private static GenericRow row(int pk, @Nullable Integer metric) {
    GenericRow row = new GenericRow();
    row.putValue(PK_COLUMN, pk);
    row.putValue(METRIC_COLUMN, metric);
    return row;
  }

  /// Builds a copy of [#SEGMENT_NAME] under `_tempDir/copyName` and returns its index directory.
  private File buildSegment(TableConfig tableConfig, Schema schema, String copyName, GenericRow... rows)
      throws Exception {
    File outDir = new File(_tempDir, copyName);
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(outDir.getPath());
    config.setSegmentName(SEGMENT_NAME);
    SegmentIndexCreationDriver driver =
        new SegmentIndexCreationDriver(config, new GenericRowRecordReader(List.of(rows)));
    driver.build();
    return new File(outDir, SEGMENT_NAME);
  }

  /// Serves the table config, the schema and the segment ZK metadata of the copy the task was generated for.
  @SuppressWarnings("unchecked")
  private static ZkHelixPropertyStore<ZNRecord> mockPropertyStore(TableConfig tableConfig, Schema schema,
      SegmentMetadataImpl zkCopyMetadata, boolean useDataCrc)
      throws Exception {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    segmentZKMetadata.setCrc(zkCopyMetadata.getCrc());
    segmentZKMetadata.setDataCrc(zkCopyMetadata.getDataCrc());
    segmentZKMetadata.setUseDataCrc(useDataCrc);
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    when(propertyStore.get("/CONFIGS/TABLE/" + REALTIME_TABLE_NAME, null, AccessOption.PERSISTENT))
        .thenReturn(TableConfigSerDeUtils.toZNRecord(tableConfig));
    when(propertyStore.get("/SCHEMAS/" + RAW_TABLE_NAME, null, AccessOption.PERSISTENT))
        .thenReturn(SchemaSerDeUtils.toZNRecord(schema));
    when(propertyStore.get(SEGMENT_ZK_METADATA_PATH, null, AccessOption.PERSISTENT))
        .thenReturn(segmentZKMetadata.toZNRecord());
    MinionContext.getInstance().setHelixPropertyStore(propertyStore);
    return propertyStore;
  }

  /// The downloaded copy reports the given segment CRC and [#DATA_CRC] as its data CRC.
  private static MockedConstruction<SegmentMetadataImpl> mockSegmentMetadata(long segmentCrc) {
    return mockConstruction(SegmentMetadataImpl.class, (metadata, context) -> {
      when(metadata.getCrc()).thenReturn(segmentCrc);
      when(metadata.getDataCrc()).thenReturn(DATA_CRC);
    });
  }

  private static OngoingStubbing<RoaringBitmap> stubValidDocIdsFetch(MockedStatic<MinionTaskUtils> mocked) {
    return mocked.when(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(anyString(), anyString(),
        anyString(), any(), anyLong(), anyLong()));
  }

  /// Registers the given ONLINE replicas of the segment with the minion's Helix view, and returns its Helix admin.
  private static HelixAdmin setUpReplicas(String... servers) {
    HelixAdmin admin = mock(HelixAdmin.class);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    Map<String, String> assignment = new HashMap<>();
    for (String server : servers) {
      assignment.put(server, SegmentStateModel.ONLINE);
      InstanceConfig instanceConfig = new InstanceConfig(server);
      instanceConfig.setHostName("localhost");
      instanceConfig.getRecord().setIntField(Helix.Instance.ADMIN_PORT_KEY, 8097);
      when(admin.getInstanceConfig(CLUSTER_NAME, server)).thenReturn(instanceConfig);
    }
    externalView.getRecord().getMapFields().put(SEGMENT_NAME, assignment);
    when(admin.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);
    HelixManager helixManager = mock(HelixManager.class);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(helixManager.getClusterManagmentTool()).thenReturn(admin);
    MinionContext.getInstance().setHelixManager(helixManager);
    return admin;
  }

  /// Each bitmap fetch returns the next response, in call order (production creates one reader per replica).
  private static MockedConstruction<ServerSegmentMetadataReader> mockReplicaResponses(
      ValidDocIdsBitmapResponse... responses) {
    AtomicInteger calls = new AtomicInteger();
    return mockConstruction(ServerSegmentMetadataReader.class,
        (reader, context) -> when(reader.getValidDocIdsBitmapFromServer(anyString(), anyString(), anyString(),
            anyString(), anyInt())).thenAnswer(invocation -> responses[calls.getAndIncrement()]));
  }

  private static ValidDocIdsBitmapResponse bitmapResponse(String server, long segmentCrc, RoaringBitmap bitmap) {
    return new ValidDocIdsBitmapResponse(SEGMENT_NAME, Long.toString(segmentCrc), null, ValidDocIdsType.SNAPSHOT,
        RoaringBitmapUtils.serialize(bitmap), server, ServiceStatus.Status.GOOD);
  }

  /// Stubs the table config, the schema and the ZK data CRC lookup so convert() runs without a Helix property store.
  private static class TestableExecutor extends UpsertCompactionTaskExecutor {
    long _zkDataCrc = -1;
    int _zkDataCrcReads;

    @Override
    protected TableConfig getTableConfig(String tableNameWithType) {
      return createUpsertTableConfig();
    }

    @Override
    protected Schema getSchema(String tableName) {
      return createRealSegmentSchema();
    }

    @Override
    long getZkDataCrc(String tableNameWithType, String segmentName, long expectedSegmentCrc) {
      _zkDataCrcReads++;
      return _zkDataCrc;
    }
  }
}
