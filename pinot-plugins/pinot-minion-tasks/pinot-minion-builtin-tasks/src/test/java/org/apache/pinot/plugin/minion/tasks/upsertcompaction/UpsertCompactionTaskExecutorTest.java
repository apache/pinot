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
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixManager;
import org.apache.helix.model.ExternalView;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.core.common.MinionConstants;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.minion.MinionContext;
import org.apache.pinot.plugin.minion.tasks.MinionTaskTestUtils;
import org.apache.pinot.plugin.minion.tasks.MinionTaskUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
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
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.roaringbitmap.RoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


public class UpsertCompactionTaskExecutorTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String CLUSTER_NAME = "testCluster";

  @Test
  public void testGetServers() {
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    Map<String, Map<String, String>> externalViewSegmentAssignment = externalView.getRecord().getMapFields();
    Map<String, String> map = new HashMap<>();
    map.put("server1", SegmentStateModel.ONLINE);
    externalViewSegmentAssignment.put(SEGMENT_NAME, map);
    HelixAdmin clusterManagementTool = Mockito.mock(HelixAdmin.class);
    MinionContext minionContext = MinionContext.getInstance();
    Mockito.when(clusterManagementTool.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME))
        .thenReturn(externalView);
    HelixManager helixManager = Mockito.mock(HelixManager.class);
    Mockito.when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    Mockito.when(helixManager.getClusterManagmentTool()).thenReturn(clusterManagementTool);
    minionContext.setHelixManager(helixManager);

    List<String> servers = MinionTaskUtils.getServers(SEGMENT_NAME, REALTIME_TABLE_NAME,
        helixManager.getClusterManagmentTool(), helixManager.getClusterName());

    Assert.assertEquals(servers.get(0), "server1");

    // verify exception thrown with OFFLINE server
    map.put("server1", SegmentStateModel.OFFLINE);
    Assert.assertThrows(IllegalStateException.class,
        () -> MinionTaskUtils.getServers(SEGMENT_NAME, REALTIME_TABLE_NAME,
            helixManager.getClusterManagmentTool(), helixManager.getClusterName()));
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // segment start/end offset, segment ZK metadata start/end offset, expected start/end offset
        // The stream offsets in the segment ZK metadata are preferred over the ones recorded in the original segment
        {"100", "200", "300", "400", "300", "400"},
        // They also bring the offsets back to a segment that lost them in an earlier rewrite
        {null, null, "300", "400", "300", "400"},
        // Offsets are opaque strings which can contain commas
        {null, null, "p0,100", "p0,200", "p0,100", "p0,200"},
        // A segment with only one of the offsets gets both from the segment ZK metadata, never one from each
        {"100", null, "300", "400", "300", "400"},
        {null, "200", "300", "400", "300", "400"},
        // The stream offsets recorded in the original segment are kept when the segment ZK metadata has none
        {"100", "200", null, null, "100", "200"},
        {"p0,100", "p0,200", null, null, "p0,100", "p0,200"},
        // Half of the offsets are not usable, and the two halves are never put together
        {"100", "200", "300", null, "100", "200"},
        {null, null, "300", null, null, null},
        {"100", null, null, "400", null, null},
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
      SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
      driver.init(config, new GenericRowRecordReader(rows));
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
}
