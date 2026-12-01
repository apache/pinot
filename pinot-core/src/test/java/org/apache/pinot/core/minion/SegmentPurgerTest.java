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
package org.apache.pinot.core.minion;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorCustomConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderContext;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class SegmentPurgerTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "SegmentPurgerTest");
  private static final File ORIGINAL_SEGMENT_DIR = new File(TEMP_DIR, "originalSegment");
  private static final File PURGED_SEGMENT_DIR = new File(TEMP_DIR, "purgedSegment");
  private static final Random RANDOM = new Random();

  private static final int NUM_ROWS = 10000;
  private static final String TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String LLC_SEGMENT_NAME = new LLCSegmentName(TABLE_NAME, 0, 5, 0L).getSegmentName();
  private static final String D1 = "d1";
  private static final String D2 = "d2";

  private TableConfig _tableConfig;
  private Schema _schema;
  private File _originalIndexDir;
  private int _expectedNumRecordsPurged;
  private int _expectedNumRecordsModified;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);

    _tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of(D1))
        .build();
    _schema = new Schema.SchemaBuilder().addSingleValueDimension(D1, FieldSpec.DataType.INT)
        .addSingleValueDimension(D2, FieldSpec.DataType.INT)
        .build();

    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      int value1 = RANDOM.nextInt(100);
      int value2 = RANDOM.nextInt(100);
      if (value1 == 0) {
        _expectedNumRecordsPurged++;
      } else if (value2 == 0) {
        _expectedNumRecordsModified++;
      }
      row.putValue(D1, value1);
      row.putValue(D2, value2);
      rows.add(row);
    }
    GenericRowRecordReader genericRowRecordReader = new GenericRowRecordReader(rows);

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(_tableConfig, _schema);
    config.setInstanceType(InstanceType.MINION);
    config.setOutDir(ORIGINAL_SEGMENT_DIR.getPath());
    config.setSegmentName(SEGMENT_NAME);

    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, genericRowRecordReader);
    driver.build();
    _originalIndexDir = new File(ORIGINAL_SEGMENT_DIR, SEGMENT_NAME);
  }

  @Test
  public void testPurgeSegment()
      throws Exception {
    // Purge records with d1 = 0
    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);

    // Modify records with d2 = 0 to d2 = Integer.MAX_VALUE
    SegmentPurger.RecordModifier recordModifier = row -> {
      if (row.getValue(D2).equals(0)) {
        row.putValue(D2, Integer.MAX_VALUE);
        return true;
      } else {
        return false;
      }
    };

    SegmentPurger segmentPurger =
        new SegmentPurger(_originalIndexDir, PURGED_SEGMENT_DIR, _tableConfig, _schema, recordPurger, recordModifier,
            null);
    File purgedIndexDir = segmentPurger.purgeSegment();

    // Check the purge/modify counter in segment purger
    assertEquals(segmentPurger.getNumRecordsPurged(), _expectedNumRecordsPurged);
    assertEquals(segmentPurger.getNumRecordsModified(), _expectedNumRecordsModified);

    // Check crc and index creation time
    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(_originalIndexDir);
    assertNotEquals(purgedSegmentMetadata.getCrc(), originalSegmentMetadata.getCrc());
    assertEquals(purgedSegmentMetadata.getIndexCreationTime(), originalSegmentMetadata.getIndexCreationTime());

    // A segment without stream offsets stays without them
    assertNull(purgedSegmentMetadata.getStartOffset());
    assertNull(purgedSegmentMetadata.getEndOffset());

    try (PinotSegmentRecordReader pinotSegmentRecordReader = new PinotSegmentRecordReader(purgedIndexDir)) {
      int numRecordsRemaining = 0;
      int numRecordsModified = 0;

      GenericRow row = new GenericRow();
      while (pinotSegmentRecordReader.hasNext()) {
        row = pinotSegmentRecordReader.next(row);

        // Purged segment should not have any record with d1 = 0 or d2 = 0
        assertNotEquals(row.getValue(D1), 0);
        assertNotEquals(row.getValue(D2), 0);

        numRecordsRemaining++;
        if (row.getValue(D2).equals(Integer.MAX_VALUE)) {
          numRecordsModified++;
        }
      }

      assertEquals(numRecordsRemaining, NUM_ROWS - _expectedNumRecordsPurged);
      assertEquals(numRecordsModified, _expectedNumRecordsModified);
    }

    // Check inverted index
    try (SegmentDirectory segmentDirectory = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader()
        .load(purgedIndexDir.toURI(), new SegmentDirectoryLoaderContext.Builder().setTableConfig(_tableConfig)
            .setSegmentName(purgedSegmentMetadata.getName())
            .build()); SegmentDirectory.Reader reader = segmentDirectory.createReader()) {
      assertTrue(reader.hasIndexFor(D1, StandardIndexes.inverted()));
      assertFalse(reader.hasIndexFor(D2, StandardIndexes.inverted()));
    }
  }

  @Test
  public void testSegmentPurgerWithCustomSegmentGeneratorConfig() {
    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);

    SegmentPurger segmentPurger =
        new SegmentPurger(_originalIndexDir, PURGED_SEGMENT_DIR, _tableConfig, _schema, recordPurger, null, null);
    segmentPurger.initSegmentGeneratorConfig("currentSegmentName");
    assertEquals(segmentPurger.getSegmentGeneratorConfig().getSegmentName(), "currentSegmentName");

    String newSegmentName = "myTable_segment_001";
    SegmentGeneratorCustomConfigs segmentGeneratorCustomConfigs = new SegmentGeneratorCustomConfigs();
    segmentGeneratorCustomConfigs.setSegmentName(newSegmentName);

    // test with custom segment generator configs
    SegmentPurger segmentPurger2 =
        new SegmentPurger(_originalIndexDir, PURGED_SEGMENT_DIR, _tableConfig, _schema, recordPurger, null,
            segmentGeneratorCustomConfigs);
    segmentPurger2.initSegmentGeneratorConfig("currentSegmentName");
    assertEquals(segmentPurger2.getSegmentGeneratorConfig().getSegmentName(), newSegmentName);
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // Kafka offsets are numbers
        {"kafka", "100", "200"},
        // Kinesis offsets are JSON strings
        {"kinesis", "{\"shardId-000000000000\":\"49590338271490256608559692538361571095921575989136588898\"}",
            "{\"shardId-000000000000\":\"49590338271490256608559692540925702759324208523137515618\"}"}
    };
  }

  @Test(dataProvider = "streamOffsets")
  public void testPurgeSegmentKeepsStreamOffsets(String streamType, String startOffset, String endOffset)
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-" + streamType), startOffset,
            endOffset);
    SegmentMetadataImpl originalSegmentMetadata = new SegmentMetadataImpl(originalIndexDir);
    assertEquals(originalSegmentMetadata.getStartOffset(), startOffset);
    assertEquals(originalSegmentMetadata.getEndOffset(), endOffset);

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-" + streamType), _tableConfig, _schema,
            recordPurger, null, null);
    File purgedIndexDir = segmentPurger.purgeSegment();
    assertEquals(segmentPurger.getNumRecordsPurged(), 1);

    // The purged segment keeps the segment name, so it must keep the stream offsets of the original segment
    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), LLC_SEGMENT_NAME);
    assertEquals(purgedSegmentMetadata.getTotalDocs(), originalSegmentMetadata.getTotalDocs() - 1);
    assertEquals(purgedSegmentMetadata.getStartOffset(), startOffset);
    assertEquals(purgedSegmentMetadata.getEndOffset(), endOffset);
  }

  @DataProvider(name = "fallbackStreamOffsets")
  public Object[][] fallbackStreamOffsets() {
    return new Object[][]{
        // testCase, segment start/end offset, fallback start/end offset, expected start/end offset
        // A segment that lost its stream offsets in an earlier rewrite gets the fallback ones
        {"fallbackUsed", null, null, "300", "400", "300", "400"},
        // The stream offsets recorded in the segment are preferred over the fallback ones
        {"segmentPreferred", "100", "200", "300", "400", "100", "200"},
        // Half of the offsets are not usable
        {"fallbackIncomplete", null, null, "300", null, null, null}
    };
  }

  @Test(dataProvider = "fallbackStreamOffsets")
  public void testPurgeSegmentWithFallbackStreamOffsets(String testCase, String segmentStartOffset,
      String segmentEndOffset, String fallbackStartOffset, String fallbackEndOffset, String expectedStartOffset,
      String expectedEndOffset)
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-" + testCase), segmentStartOffset,
            segmentEndOffset);
    SegmentZKPropsConfig fallbackStreamOffsets = new SegmentZKPropsConfig();
    fallbackStreamOffsets.setStartOffset(fallbackStartOffset);
    fallbackStreamOffsets.setEndOffset(fallbackEndOffset);

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-" + testCase), _tableConfig, _schema,
            recordPurger, null, null, fallbackStreamOffsets);
    File purgedIndexDir = segmentPurger.purgeSegment();
    assertEquals(segmentPurger.getNumRecordsPurged(), 1);

    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), LLC_SEGMENT_NAME);
    assertEquals(purgedSegmentMetadata.getStartOffset(), expectedStartOffset);
    assertEquals(purgedSegmentMetadata.getEndOffset(), expectedEndOffset);
  }

  @DataProvider(name = "segmentHasStreamOffsets")
  public Object[][] segmentHasStreamOffsets() {
    return new Object[][]{{true}, {false}};
  }

  @Test(dataProvider = "segmentHasStreamOffsets")
  public void testPurgeSegmentDoesNotCarryStreamOffsetsToRenamedSegment(boolean segmentHasStreamOffsets)
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegmentToRename-" + segmentHasStreamOffsets),
            segmentHasStreamOffsets ? "100" : null, segmentHasStreamOffsets ? "200" : null);
    SegmentZKPropsConfig fallbackStreamOffsets = new SegmentZKPropsConfig();
    fallbackStreamOffsets.setStartOffset("300");
    fallbackStreamOffsets.setEndOffset("400");

    String newSegmentName = "renamedSegment";
    SegmentGeneratorCustomConfigs segmentGeneratorCustomConfigs = new SegmentGeneratorCustomConfigs();
    segmentGeneratorCustomConfigs.setSegmentName(newSegmentName);

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedRenamedSegment-" + segmentHasStreamOffsets),
            _tableConfig, _schema, recordPurger, null, segmentGeneratorCustomConfigs, fallbackStreamOffsets);
    File purgedIndexDir = segmentPurger.purgeSegment();

    // The renamed segment is a different segment, so it inherits neither the stream offsets recorded in the original
    // segment nor the fallback ones
    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), newSegmentName);
    assertNull(purgedSegmentMetadata.getStartOffset());
    assertNull(purgedSegmentMetadata.getEndOffset());
  }

  /// Builds a segment with LLC segment name. The stream start/end offsets are recorded in the segment metadata when
  /// they are given, the way a committed realtime segment looks like.
  private File buildLLCSegmentWithStreamOffsets(File outputDir, @Nullable String startOffset,
      @Nullable String endOffset)
      throws Exception {
    int numRows = 10;
    List<GenericRow> rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      GenericRow row = new GenericRow();
      row.putValue(D1, i);
      row.putValue(D2, i);
      rows.add(row);
    }

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(_tableConfig, _schema);
    config.setOutDir(outputDir.getPath());
    config.setSegmentName(LLC_SEGMENT_NAME);
    if (startOffset != null && endOffset != null) {
      SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
      segmentZKPropsConfig.setStartOffset(startOffset);
      segmentZKPropsConfig.setEndOffset(endOffset);
      config.setSegmentZKPropsConfig(segmentZKPropsConfig);
    }

    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
    return new File(outputDir, LLC_SEGMENT_NAME);
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
  }
}
