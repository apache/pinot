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
package org.apache.pinot.plugin.minion.tasks.purge;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.MinionMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.core.common.MinionConstants;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.minion.MinionContext;
import org.apache.pinot.plugin.minion.tasks.MinionTaskTestUtils;
import org.apache.pinot.plugin.minion.tasks.SegmentConversionResult;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;


/// This task only tests the basic functionality of [PurgeTaskExecutor#convert(PinotTaskConfig, File, File)].
/// Random test for segment purger is covered in SegmentPurgerTest.
public class PurgeTaskExecutorTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "PurgeTaskExecutorTest");
  private static final File ORIGINAL_SEGMENT_DIR = new File(TEMP_DIR, "originalSegment");
  private static final File PURGED_SEGMENT_DIR = new File(TEMP_DIR, "purgedSegment");

  private static final int NUM_ROWS = 5;
  private static final String TABLE_NAME = "testTable";
  // Table whose record purger does not purge any record
  private static final String NOTHING_TO_PURGE_TABLE_NAME = "nothingToPurgeTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String D1 = "d1";

  private Schema _schema;
  private ZkHelixPropertyStore<ZNRecord> _helixPropertyStore;
  private File _originalIndexDir;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
    MinionMetrics.register(Mockito.mock(MinionMetrics.class));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    _schema = new Schema.SchemaBuilder().addSingleValueDimension(D1, FieldSpec.DataType.INT).build();
    _originalIndexDir = buildSegment(tableConfig, ORIGINAL_SEGMENT_DIR, SEGMENT_NAME, null, null);

    MinionContext minionContext = MinionContext.getInstance();
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> helixPropertyStore = Mockito.mock(ZkHelixPropertyStore.class);
    _helixPropertyStore = helixPropertyStore;
    Mockito.when(helixPropertyStore.get("/CONFIGS/TABLE/testTable_OFFLINE", null, AccessOption.PERSISTENT))
        .thenReturn(TableConfigSerDeUtils.toZNRecord(tableConfig));
    Mockito.when(helixPropertyStore.get("/SCHEMAS/testTable", null, AccessOption.PERSISTENT))
        .thenReturn(SchemaSerDeUtils.toZNRecord(_schema));
    minionContext.setHelixPropertyStore(helixPropertyStore);
    minionContext.setRecordPurgerFactory(rawTableName -> {
      if (rawTableName.equals(TABLE_NAME)) {
        return row -> row.getValue(D1).equals(0);
      } else if (rawTableName.equals(NOTHING_TO_PURGE_TABLE_NAME)) {
        return row -> false;
      } else {
        return null;
      }
    });
    minionContext.setRecordModifierFactory(rawTableName -> {
      if (rawTableName.equals(TABLE_NAME)) {
        return row -> {
          row.putValue(D1, Integer.MAX_VALUE);
          return true;
        };
      } else {
        return null;
      }
    });
  }

  @Test
  public void testConvert()
      throws Exception {
    PurgeTaskExecutor purgeTaskExecutor = new PurgeTaskExecutor();
    purgeTaskExecutor.setMinionEventObserver(MinionTaskTestUtils.getMinionProgressObserver());
    PinotTaskConfig pinotTaskConfig = new PinotTaskConfig(MinionConstants.PurgeTask.TASK_TYPE, Collections
        .singletonMap(MinionConstants.TABLE_NAME_KEY, TableNameBuilder.OFFLINE.tableNameWithType(TABLE_NAME)));
    File purgedIndexDir = purgeTaskExecutor.convert(pinotTaskConfig, _originalIndexDir, PURGED_SEGMENT_DIR).getFile();

    try (PinotSegmentRecordReader pinotSegmentRecordReader = new PinotSegmentRecordReader(purgedIndexDir)) {
      int numRecordsRemaining = 0;
      int numRecordsModified = 0;

      GenericRow row = new GenericRow();
      while (pinotSegmentRecordReader.hasNext()) {
        row = pinotSegmentRecordReader.next(row);
        numRecordsRemaining++;
        if (row.getValue(D1).equals(Integer.MAX_VALUE)) {
          numRecordsModified++;
        }
      }

      Assert.assertEquals(numRecordsRemaining, NUM_ROWS - 1);
      Assert.assertEquals(numRecordsModified, NUM_ROWS - 1);
    }

    // Only real-time segments have stream offsets, so an offline table costs no segment ZK metadata read
    Mockito.verify(_helixPropertyStore, Mockito.never())
        .get(Mockito.startsWith("/SEGMENTS/testTable_OFFLINE/"), Mockito.any(), Mockito.anyInt());
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // testCase, sequence number of the segment, segment start/end offset, expected start/end offset
        // A segment that lost its stream offsets in an earlier rewrite gets back the ones in the segment ZK metadata
        {"zkOffsets", 5, null, null},
        // The stream offsets in the segment ZK metadata are preferred over the ones recorded in the segment
        {"zkOffsetsPreferred", 6, "300", "400"}
    };
  }

  /// The purged segment keeps the segment name, so it must have the stream start/end offsets kept in the segment ZK
  /// metadata. Without them the deep store copy of an LLC segment can no longer be uploaded as a new segment.
  @Test(dataProvider = "streamOffsets")
  public void testConvertKeepsStreamOffsetsInSegmentZKMetadata(String testCase, int sequenceNumber,
      @Nullable String segmentStartOffset, @Nullable String segmentEndOffset)
      throws Exception {
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(TABLE_NAME);
    String segmentName = new LLCSegmentName(TABLE_NAME, 0, sequenceNumber, 0L).getSegmentName();
    String zkStartOffset = "100";
    String zkEndOffset = "200";
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    File originalIndexDir =
        buildSegment(tableConfig, new File(TEMP_DIR, "originalRealtimeSegment-" + testCase), segmentName,
            segmentStartOffset, segmentEndOffset);
    SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(originalIndexDir);
    Assert.assertEquals(originalSegmentMetadata.getStartOffset(), segmentStartOffset);
    Assert.assertEquals(originalSegmentMetadata.getEndOffset(), segmentEndOffset);
    String segmentZKMetadataPath =
        mockRealtimeTable(tableConfig, _schema, realtimeTableName, segmentName, zkStartOffset, zkEndOffset);

    PurgeTaskExecutor purgeTaskExecutor = new PurgeTaskExecutor();
    purgeTaskExecutor.setMinionEventObserver(MinionTaskTestUtils.getMinionProgressObserver());
    PinotTaskConfig pinotTaskConfig = new PinotTaskConfig(MinionConstants.PurgeTask.TASK_TYPE,
        Map.of(MinionConstants.TABLE_NAME_KEY, realtimeTableName, MinionConstants.SEGMENT_NAME_KEY, segmentName));
    File purgedIndexDir = purgeTaskExecutor.convert(pinotTaskConfig, originalIndexDir,
        new File(TEMP_DIR, "purgedRealtimeSegment-" + testCase)).getFile();

    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    Assert.assertEquals(purgedSegmentMetadata.getName(), segmentName);
    Assert.assertEquals(purgedSegmentMetadata.getTotalDocs(), NUM_ROWS - 1);
    Assert.assertEquals(purgedSegmentMetadata.getStartOffset(), zkStartOffset);
    Assert.assertEquals(purgedSegmentMetadata.getEndOffset(), zkEndOffset);
    Mockito.verify(_helixPropertyStore).get(segmentZKMetadataPath, null, AccessOption.PERSISTENT);
  }

  /// The segment ZK metadata is only read for the stream start/end offsets of a segment that gets rebuilt. A periodic
  /// purge that finds nothing to purge leaves the segment as is, so it must not cost a segment ZK metadata read.
  @Test
  public void testConvertDoesNotReadSegmentZKMetadataWhenNothingToPurge()
      throws Exception {
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(NOTHING_TO_PURGE_TABLE_NAME);
    String segmentName = new LLCSegmentName(NOTHING_TO_PURGE_TABLE_NAME, 0, 5, 0L).getSegmentName();
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(NOTHING_TO_PURGE_TABLE_NAME).build();
    File originalIndexDir =
        buildSegment(tableConfig, new File(TEMP_DIR, "originalNothingToPurgeSegment"), segmentName, null, null);
    SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(originalIndexDir);
    Assert.assertNull(originalSegmentMetadata.getStartOffset());
    Assert.assertNull(originalSegmentMetadata.getEndOffset());
    String segmentZKMetadataPath =
        mockRealtimeTable(tableConfig, _schema, realtimeTableName, segmentName, "100", "200");

    PurgeTaskExecutor purgeTaskExecutor = new PurgeTaskExecutor();
    purgeTaskExecutor.setMinionEventObserver(MinionTaskTestUtils.getMinionProgressObserver());
    PinotTaskConfig pinotTaskConfig = new PinotTaskConfig(MinionConstants.PurgeTask.TASK_TYPE,
        Map.of(MinionConstants.TABLE_NAME_KEY, realtimeTableName, MinionConstants.SEGMENT_NAME_KEY, segmentName));
    SegmentConversionResult result =
        purgeTaskExecutor.convert(pinotTaskConfig, originalIndexDir, new File(TEMP_DIR, "purgedNothingToPurgeSegment"));

    // The original segment is returned as is
    Assert.assertEquals(result.getFile(), originalIndexDir);
    Assert.assertEquals((int) result.getCustomProperty(PurgeTaskExecutor.NUM_RECORDS_PURGED_KEY), 0);
    Mockito.verify(_helixPropertyStore, Mockito.never()).get(segmentZKMetadataPath, null, AccessOption.PERSISTENT);
  }

  /// Puts the table config, the schema and the segment ZK metadata of a real-time table into the property store of the
  /// minion, with the given stream start/end offsets in the segment ZK metadata. Returns the path of the segment ZK
  /// metadata in the property store.
  private String mockRealtimeTable(TableConfig tableConfig, Schema schema, String realtimeTableName,
      String segmentName, String startOffset, String endOffset)
      throws Exception {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
    segmentZKMetadata.setStartOffset(startOffset);
    segmentZKMetadata.setEndOffset(endOffset);
    String segmentZKMetadataPath =
        ZKMetadataProvider.constructPropertyStorePathForSegment(realtimeTableName, segmentName);
    Mockito.when(_helixPropertyStore.get("/CONFIGS/TABLE/" + realtimeTableName, null, AccessOption.PERSISTENT))
        .thenReturn(TableConfigSerDeUtils.toZNRecord(tableConfig));
    Mockito.when(_helixPropertyStore.get("/SCHEMAS/" + TableNameBuilder.extractRawTableName(realtimeTableName), null,
        AccessOption.PERSISTENT)).thenReturn(SchemaSerDeUtils.toZNRecord(schema));
    Mockito.when(_helixPropertyStore.get(segmentZKMetadataPath, null, AccessOption.PERSISTENT))
        .thenReturn(segmentZKMetadata.toZNRecord());
    return segmentZKMetadataPath;
  }

  /// Builds a segment with [#NUM_ROWS] rows and returns its index directory. The stream start/end offsets are
  /// recorded in the segment metadata when they are given, the way a committed realtime segment looks like.
  private File buildSegment(TableConfig tableConfig, File outputDir, String segmentName,
      @Nullable String startOffset, @Nullable String endOffset)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      row.putValue(D1, i);
      rows.add(row);
    }
    GenericRowRecordReader genericRowRecordReader = new GenericRowRecordReader(rows);

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, _schema);
    config.setInstanceType(InstanceType.MINION);
    config.setOutDir(outputDir.getPath());
    config.setSegmentName(segmentName);
    if (startOffset != null || endOffset != null) {
      SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
      segmentZKPropsConfig.setStartOffset(startOffset);
      segmentZKPropsConfig.setEndOffset(endOffset);
      config.setSegmentZKPropsConfig(segmentZKPropsConfig);
    }
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, genericRowRecordReader);
    driver.build();
    return new File(outputDir, segmentName);
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
  }
}
