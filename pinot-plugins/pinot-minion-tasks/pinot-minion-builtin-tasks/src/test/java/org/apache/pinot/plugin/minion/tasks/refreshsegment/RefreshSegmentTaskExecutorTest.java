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
package org.apache.pinot.plugin.minion.tasks.refreshsegment;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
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
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Segment.Realtime;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests the segment metadata that [RefreshSegmentTaskExecutor#convert(PinotTaskConfig, File, File)] must carry over
/// from the original segment when it rebuilds a segment.
public class RefreshSegmentTaskExecutorTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "RefreshSegmentTaskExecutorTest");

  private static final int NUM_ROWS = 5;
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
  private static final String SEGMENT_NAME = new LLCSegmentName(RAW_TABLE_NAME, 0, 5, 0L).getSegmentName();
  private static final String SEGMENT_ZK_METADATA_PATH =
      ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, SEGMENT_NAME);
  private static final String D1 = "d1";
  private static final String D2 = "d2";

  private TableConfig _tableConfig;
  private Schema _segmentSchema;
  private Schema _tableSchema;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);

    _tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).build();
    _segmentSchema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(D1, FieldSpec.DataType.INT)
        .build();
    // The table schema has a column that the segments do not have, so that the segments need to be refreshed
    _tableSchema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(D1, FieldSpec.DataType.INT)
        .addSingleValueDimension(D2, FieldSpec.DataType.INT)
        .build();
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // testCase, segment start/end offset, segment ZK metadata start/end offset, expected start/end offset
        // The stream offsets in the segment ZK metadata are preferred over the ones recorded in the original segment
        {"zkOffsetsPreferred", "100", "200", "300", "400", "300", "400"},
        // They also bring the offsets back to a segment that lost them in an earlier rewrite
        {"zkOffsets", null, null, "300", "400", "300", "400"},
        // Offsets are opaque strings which can contain commas
        {"zkOffsetsWithCommas", null, null, "p0,100", "p0,200", "p0,100", "p0,200"},
        // Backslashes, along with commas as long as no backslash is followed by another one or by a comma
        {"zkOffsetsWithBackslashes", null, null, "{\"k\":\"a\\\"b\",\"c\":1}", "a\\b,c\\",
            "{\"k\":\"a\\\"b\",\"c\":1}", "a\\b,c\\"},
        // A segment with only one of the offsets gets both from the segment ZK metadata, never one from each
        {"segmentStartOffsetOnly", "100", null, "300", "400", "300", "400"},
        {"segmentEndOffsetOnly", null, "200", "300", "400", "300", "400"},
        // The stream offsets recorded in the original segment are kept when the segment ZK metadata has none
        {"segmentOffsets", "100", "200", null, null, "100", "200"},
        {"segmentOffsetsWithCommas", "p0,100", "p0,200", null, null, "p0,100", "p0,200"},
        // Half of the offsets are not usable, and the two halves are never put together
        {"zkOffsetsIncompleteSegmentOffsetsKept", "100", "200", "300", null, "100", "200"},
        {"zkOffsetsIncomplete", null, null, "300", null, null, null},
        {"segmentAndZKOffsetsIncomplete", "100", null, null, "400", null, null},
        // A segment without stream offsets stays without them
        {"noOffsets", null, null, null, null, null, null}
    };
  }

  /// The refreshed segment keeps the segment name, so it must keep the stream start/end offsets of the original
  /// segment. Without them the deep store copy of an LLC segment can no longer be uploaded as a new segment.
  @Test(dataProvider = "streamOffsets")
  public void testConvertKeepsStreamOffsets(String testCase, @Nullable String segmentStartOffset,
      @Nullable String segmentEndOffset, @Nullable String zkStartOffset, @Nullable String zkEndOffset,
      @Nullable String expectedStartOffset, @Nullable String expectedEndOffset)
      throws Exception {
    File originalIndexDir =
        buildSegment(new File(TEMP_DIR, "originalSegment-" + testCase), segmentStartOffset, segmentEndOffset);
    SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(originalIndexDir);
    assertEquals(originalSegmentMetadata.getStartOffset(), segmentStartOffset);
    assertEquals(originalSegmentMetadata.getEndOffset(), segmentEndOffset);

    convertAndVerifyStreamOffsets(testCase, originalIndexDir, zkStartOffset, zkEndOffset, expectedStartOffset,
        expectedEndOffset);
  }

  /// The stream offsets recorded in the original segment are kept when there is no segment ZK metadata at all.
  @Test
  public void testConvertKeepsStreamOffsetsWithoutSegmentZKMetadata()
      throws Exception {
    String testCase = "noSegmentZKMetadata";
    File originalIndexDir = buildSegment(new File(TEMP_DIR, "originalSegment-" + testCase), "100", "200");
    convertAndVerifyStreamOffsets(testCase, originalIndexDir, null, "100", "200");
  }

  @DataProvider(name = "streamOffsetsNotPreserved")
  public Object[][] streamOffsetsNotPreserved() {
    return new Object[][]{
        // testCase, segment start/end offset, segment ZK metadata start/end offset
        // Older versions interpolate variables when they read an offset
        {"zkOffsetsWithVariable", "100", "200", "p0,${segment.name},100", "p0,${segment.name},200"},
        {"segmentOffsetsWithVariable", "${segment.name}", "200", null, null},
        // Leading and trailing whitespace is trimmed when an offset is read
        {"zkStartOffsetWithWhitespace", "100", "200", " 300", "400"},
        {"zkEndOffsetWithWhitespace", "100", "200", "300", "400 "},
        // Backslash escapes in an offset with a comma are processed again each time the segment metadata is loaded
        {"zkOffsetsWithEscapedBackslash", "100", "200", "{\"k\":\"a\\\\b\",\"c\":1}", "{\"k\":\"a\\\\b\",\"c\":2}"},
        {"zkOffsetsWithBackslashBeforeComma", "100", "200", "p0\\,300", "p0\\,400"}
    };
  }

  /// A segment whose stream offsets would not be read back exactly from the rebuilt segment must not be rebuilt, as
  /// uploading the rebuilt segment would change the offsets in the segment ZK metadata.
  @Test(dataProvider = "streamOffsetsNotPreserved")
  public void testConvertFailsWhenStreamOffsetsAreNotPreserved(String testCase, @Nullable String segmentStartOffset,
      @Nullable String segmentEndOffset, @Nullable String zkStartOffset, @Nullable String zkEndOffset)
      throws Exception {
    File originalIndexDir =
        buildSegment(new File(TEMP_DIR, "originalSegment-" + testCase), segmentStartOffset, segmentEndOffset);
    mockHelixPropertyStore(newSegmentZKMetadata(zkStartOffset, zkEndOffset));

    IllegalStateException exception =
        expectThrows(IllegalStateException.class, () -> convert(testCase, originalIndexDir));
    assertTrue(exception.getMessage().contains(SEGMENT_NAME), exception.getMessage());
  }

  @DataProvider(name = "streamOffsetsSplitIntoList")
  public Object[][] streamOffsetsSplitIntoList() {
    return new Object[][]{
        // testCase, start/end offset, whether the segment ZK metadata has them, expected start/end offset
        // The offsets recorded in the segment are put back together when they are the ones to keep
        {"segmentOffsetsSplitIntoList", "p0,100", "p0,200", false, "p0,100", "p0,200"},
        // The whitespace next to a comma is lost in such a segment, but not in the segment ZK metadata
        {"segmentOffsetsSplitIntoListLossy", "{p0=100, p1=110}", "{p0=200, p1=210}", false, "{p0=100,p1=110}",
            "{p0=200,p1=210}"},
        {"zkOffsetsPreferredOverSplitIntoListLossy", "{p0=100, p1=110}", "{p0=200, p1=210}", true, "{p0=100, p1=110}",
            "{p0=200, p1=210}"}
    };
  }

  /// Segments used to be written with a stream offset split into a list on its commas, where reading it as a plain
  /// string returns only the part before the first comma. The refreshed segment must get the offsets in full, or the
  /// cut offsets would replace the ones in the segment ZK metadata when it is uploaded.
  @Test(dataProvider = "streamOffsetsSplitIntoList")
  public void testConvertKeepsStreamOffsetsSplitIntoList(String testCase, String startOffset, String endOffset,
      boolean zkHasStreamOffsets, String expectedStartOffset, String expectedEndOffset)
      throws Exception {
    File originalIndexDir = buildSegment(new File(TEMP_DIR, "originalSegment-" + testCase), startOffset, endOffset);
    // Set the offsets as is, the way they used to be written
    PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(originalIndexDir);
    properties.setProperty(Realtime.START_OFFSET, startOffset);
    properties.setProperty(Realtime.END_OFFSET, endOffset);
    SegmentMetadataUtils.savePropertiesConfiguration(properties, originalIndexDir);
    properties = SegmentMetadataUtils.getPropertiesConfiguration(originalIndexDir);
    assertEquals(properties.getString(Realtime.START_OFFSET), startOffset.substring(0, startOffset.indexOf(',')));
    assertEquals(properties.getString(Realtime.END_OFFSET), endOffset.substring(0, endOffset.indexOf(',')));

    convertAndVerifyStreamOffsets(testCase, originalIndexDir, zkHasStreamOffsets ? startOffset : null,
        zkHasStreamOffsets ? endOffset : null, expectedStartOffset, expectedEndOffset);
  }

  /// Refreshes the given segment with the given stream start/end offsets in the segment ZK metadata, then verifies
  /// the stream start/end offsets of the refreshed segment.
  private void convertAndVerifyStreamOffsets(String testCase, File originalIndexDir, @Nullable String zkStartOffset,
      @Nullable String zkEndOffset, @Nullable String expectedStartOffset, @Nullable String expectedEndOffset)
      throws Exception {
    convertAndVerifyStreamOffsets(testCase, originalIndexDir, newSegmentZKMetadata(zkStartOffset, zkEndOffset),
        expectedStartOffset, expectedEndOffset);
  }

  /// Refreshes the given segment with the given segment ZK metadata, or none, then verifies the stream start/end
  /// offsets of the refreshed segment.
  private void convertAndVerifyStreamOffsets(String testCase, File originalIndexDir,
      @Nullable SegmentZKMetadata segmentZKMetadata, @Nullable String expectedStartOffset,
      @Nullable String expectedEndOffset)
      throws Exception {
    ZkHelixPropertyStore<ZNRecord> helixPropertyStore = mockHelixPropertyStore(segmentZKMetadata);
    File refreshedIndexDir = convert(testCase, originalIndexDir);

    // The segment got the new column, so it was rebuilt
    SegmentMetadataImpl refreshedSegmentMetadata = new SegmentMetadataImpl(refreshedIndexDir);
    assertEquals(refreshedSegmentMetadata.getName(), SEGMENT_NAME);
    assertEquals(refreshedSegmentMetadata.getTotalDocs(), NUM_ROWS);
    assertNotNull(refreshedSegmentMetadata.getColumnMetadataFor(D2));

    assertEquals(refreshedSegmentMetadata.getStartOffset(), expectedStartOffset);
    assertEquals(refreshedSegmentMetadata.getEndOffset(), expectedEndOffset);

    // Older versions read the offsets as plain strings, and must get them in full as well
    PropertiesConfiguration refreshedProperties = SegmentMetadataUtils.getPropertiesConfiguration(refreshedIndexDir);
    assertEquals(refreshedProperties.getString(Realtime.START_OFFSET, null), expectedStartOffset);
    assertEquals(refreshedProperties.getString(Realtime.END_OFFSET, null), expectedEndOffset);

    // The segment ZK metadata is read once for the stream offsets
    Mockito.verify(helixPropertyStore).get(SEGMENT_ZK_METADATA_PATH, null, AccessOption.PERSISTENT);
  }

  /// Refreshes the given segment, and returns the index directory of the refreshed segment.
  private File convert(String testCase, File originalIndexDir)
      throws Exception {
    RefreshSegmentTaskExecutor executor = new RefreshSegmentTaskExecutor();
    executor.setMinionEventObserver(MinionTaskTestUtils.getMinionProgressObserver());
    PinotTaskConfig pinotTaskConfig = new PinotTaskConfig(MinionConstants.RefreshSegmentTask.TASK_TYPE,
        Map.of(MinionConstants.TABLE_NAME_KEY, REALTIME_TABLE_NAME, MinionConstants.SEGMENT_NAME_KEY, SEGMENT_NAME));
    return executor.convert(pinotTaskConfig, originalIndexDir, new File(TEMP_DIR, "refreshedSegment-" + testCase))
        .getFile();
  }

  private static SegmentZKMetadata newSegmentZKMetadata(@Nullable String startOffset, @Nullable String endOffset) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    segmentZKMetadata.setStartOffset(startOffset);
    segmentZKMetadata.setEndOffset(endOffset);
    return segmentZKMetadata;
  }

  /// Builds a segment with LLC segment name and only column [#D1]. The stream start/end offsets are recorded in the
  /// segment metadata when they are given, the way a committed realtime segment looks like.
  private File buildSegment(File outputDir, @Nullable String startOffset, @Nullable String endOffset)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      row.putValue(D1, i);
      rows.add(row);
    }

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(_tableConfig, _segmentSchema);
    config.setOutDir(outputDir.getPath());
    config.setSegmentName(SEGMENT_NAME);
    if (startOffset != null || endOffset != null) {
      SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
      segmentZKPropsConfig.setStartOffset(startOffset);
      segmentZKPropsConfig.setEndOffset(endOffset);
      config.setSegmentZKPropsConfig(segmentZKPropsConfig);
    }
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
    return new File(outputDir, SEGMENT_NAME);
  }

  /// Sets up the property store of the minion with the table config, the table schema and the given segment ZK
  /// metadata, or none.
  private ZkHelixPropertyStore<ZNRecord> mockHelixPropertyStore(@Nullable SegmentZKMetadata segmentZKMetadata)
      throws Exception {
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> helixPropertyStore = Mockito.mock(ZkHelixPropertyStore.class);
    Mockito.when(helixPropertyStore.get("/CONFIGS/TABLE/" + REALTIME_TABLE_NAME, null, AccessOption.PERSISTENT))
        .thenReturn(TableConfigSerDeUtils.toZNRecord(_tableConfig));
    Mockito.when(helixPropertyStore.get("/SCHEMAS/" + RAW_TABLE_NAME, null, AccessOption.PERSISTENT))
        .thenReturn(SchemaSerDeUtils.toZNRecord(_tableSchema));
    Mockito.when(helixPropertyStore.get(SEGMENT_ZK_METADATA_PATH, null, AccessOption.PERSISTENT))
        .thenReturn(segmentZKMetadata != null ? segmentZKMetadata.toZNRecord() : null);
    MinionContext.getInstance().setHelixPropertyStore(helixPropertyStore);
    return helixPropertyStore;
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
  }
}
