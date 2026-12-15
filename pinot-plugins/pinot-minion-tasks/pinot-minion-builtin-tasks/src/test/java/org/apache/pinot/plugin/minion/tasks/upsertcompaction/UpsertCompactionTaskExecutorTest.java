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
import org.apache.pinot.spi.config.table.TableTaskConfig;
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
                Mockito.eq(segmentName), Mockito.anyString(), Mockito.any(), Mockito.anyLong(), Mockito.anyLong(),
                Mockito.anyString())).thenReturn(validDocIds);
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
  public void testValidateDeepStoreCrcMatch() {
    TestableExecutor executor = newExecutor();
    executor.validateDeepStoreCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, EXPECTED_CRC, DATA_CRC, false);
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
  public void testValidateDeepStoreCrcMismatchThrowsAndMeters(long zkDataCrc, long deepstoreDataCrc) {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = zkDataCrc;
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> executor.validateDeepStoreCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, deepstoreDataCrc,
            false));
    assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
    verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        MinionMeter.UPSERT_COMPACTION_DEEPSTORE_CRC_MISMATCH, 1L);
    verifyNoMoreInteractions(_minionMetrics);
  }

  @Test
  public void testValidateDeepStoreCrcDataCrcFallback() {
    // Segment CRCs differ but ZK and the downloaded copy report the same data CRC (index-only drift).
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = DATA_CRC;
    executor.validateDeepStoreCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, DATA_CRC, false);
    assertEquals(executor._zkDataCrcReads, 1);
    verifyNoInteractions(_minionMetrics);
  }

  @Test
  public void testValidateDeepStoreCrcIgnoreMismatch() {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = -1;
    executor.validateDeepStoreCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC, 9999L, DATA_CRC, true);
    assertEquals(executor._zkDataCrcReads, 0);
    verifyNoInteractions(_minionMetrics);
  }

  @Test
  public void testGetZkDataCrcOnlyForTheGeneratedSegmentVersion() {
    UpsertCompactionTaskExecutor executor = new UpsertCompactionTaskExecutor();
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    segmentZKMetadata.setCrc(EXPECTED_CRC);
    segmentZKMetadata.setDataCrc(DATA_CRC);
    try (MockedStatic<ZKMetadataProvider> zk = mockStatic(ZKMetadataProvider.class)) {
      zk.when(() -> ZKMetadataProvider.getSegmentZKMetadata(any(), eq(REALTIME_TABLE_NAME), eq(SEGMENT_NAME)))
          .thenReturn(segmentZKMetadata);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), DATA_CRC);
      // The segment was replaced after the task was generated: its data CRC must not vouch for the old version.
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC + 1), -1L);

      segmentZKMetadata.setDataCrc(-1);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), -1L);

      zk.when(() -> ZKMetadataProvider.getSegmentZKMetadata(any(), eq(REALTIME_TABLE_NAME), eq(SEGMENT_NAME)))
          .thenReturn(null);
      assertEquals(executor.getZkDataCrc(REALTIME_TABLE_NAME, SEGMENT_NAME, EXPECTED_CRC), -1L);
    }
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
  public void testConvertDeepStoreCrcMismatchThrows()
      throws Exception {
    TestableExecutor executor = newExecutor();
    executor._zkDataCrc = -1;
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(9999L);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      IllegalStateException e = expectThrows(IllegalStateException.class,
          () -> executor.convert(createTaskConfig(false), _indexDir, _workingDir));
      assertTrue(e.getMessage().contains("Crc mismatched"), e.getMessage());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_DEEPSTORE_CRC_MISMATCH, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      mocked.verify(() -> MinionTaskUtils.getValidDocIdFromServerMatchingCrc(anyString(), anyString(), anyString(),
          any(), anyLong(), anyLong(), anyString()), never());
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
          eq(SEGMENT_NAME), eq(ValidDocIdsType.SNAPSHOT.name()), any(), eq(EXPECTED_CRC), eq(DATA_CRC), eq("EQUAL")));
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
  public void testConvertMetersWhenNoValidDocIdsFromServers()
      throws Exception {
    TestableExecutor executor = newExecutor();
    PinotTaskConfig task = createTaskConfig(false);
    try (MockedConstruction<SegmentMetadataImpl> ignored = mockSegmentMetadata(EXPECTED_CRC);
        MockedStatic<MinionTaskUtils> mocked = mockStatic(MinionTaskUtils.class, CALLS_REAL_METHODS)) {
      stubValidDocIdsFetch(mocked).thenReturn(null);

      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> executor.convert(task, _indexDir, _workingDir));
      assertTrue(e.getMessage().contains("No validDocIds found from all servers"), e.getMessage());
      verify(_minionMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
          MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES, 1L);
      verifyNoMoreInteractions(_minionMetrics);
      verify(_eventObserver).notifyProgress(eq(task), contains("No validDocIds found from all servers"));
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
    Map<String, String> configs = new HashMap<>();
    configs.put(MinionConstants.TABLE_NAME_KEY, REALTIME_TABLE_NAME);
    configs.put(MinionConstants.SEGMENT_NAME_KEY, SEGMENT_NAME);
    configs.put(MinionConstants.ORIGINAL_SEGMENT_CRC_KEY, String.valueOf(EXPECTED_CRC));
    configs.put(UpsertCompactionTask.IGNORE_CRC_MISMATCH_KEY, String.valueOf(ignoreCrcMismatch));
    configs.put(UpsertCompactionTask.VALID_DOC_IDS_TYPE, ValidDocIdsType.SNAPSHOT.name());
    return new PinotTaskConfig(TASK_TYPE, configs);
  }

  private static TableConfig createUpsertTableConfig() {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    Map<String, Map<String, String>> taskTypeConfigs =
        Map.of(TASK_TYPE, Map.of(UpsertCompactionTask.VALID_DOC_IDS_CONSENSUS_MODE_KEY, "EQUAL"));
    return new TableConfigBuilder(TableType.REALTIME).setTableName("testTable").setUpsertConfig(upsertConfig)
        .setTaskConfig(new TableTaskConfig(taskTypeConfigs)).build();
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
        anyString(), any(), anyLong(), anyLong(), anyString()));
  }

  /// Registers the given ONLINE replicas of the segment with the minion's Helix view.
  private static void setUpReplicas(String... servers) {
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

  /// Stubs the table config and the ZK data CRC lookup so convert() runs without a Helix property store.
  private static class TestableExecutor extends UpsertCompactionTaskExecutor {
    long _zkDataCrc = -1;
    int _zkDataCrcReads;

    @Override
    protected TableConfig getTableConfig(String tableNameWithType) {
      return createUpsertTableConfig();
    }

    @Override
    long getZkDataCrc(String tableNameWithType, String segmentName, long expectedSegmentCrc) {
      _zkDataCrcReads++;
      return _zkDataCrc;
    }
  }
}
