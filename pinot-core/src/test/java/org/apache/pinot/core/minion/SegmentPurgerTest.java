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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Segment.Realtime;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorCustomConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderContext;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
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
import static org.testng.Assert.expectThrows;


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
            "{\"shardId-000000000000\":\"49590338271490256608559692540925702759324208523137515618\"}"},
        // The offsets of a custom stream are opaque strings which can contain commas
        {"commas", "p0,100", "p0,200"}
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

    purgeAndVerifyStreamOffsets(streamType, originalIndexDir, startOffset, endOffset);
  }

  /// Segments used to be written with a stream offset split into a list on its commas, where reading it as a plain
  /// string returns only the part before the first comma. The purged segment must get the offsets in full, or the cut
  /// offsets would replace the ones in the segment ZK metadata when it is uploaded.
  @Test
  public void testPurgeSegmentKeepsStreamOffsetsSplitIntoList()
      throws Exception {
    String testCase = "commasSplitIntoList";
    String startOffset = "p0,100";
    String endOffset = "p0,200";
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-" + testCase), startOffset, endOffset);
    // Set the offsets as is, the way they used to be written
    PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(originalIndexDir);
    properties.setProperty(Realtime.START_OFFSET, startOffset);
    properties.setProperty(Realtime.END_OFFSET, endOffset);
    SegmentMetadataUtils.savePropertiesConfiguration(properties, originalIndexDir);
    properties = SegmentMetadataUtils.getPropertiesConfiguration(originalIndexDir);
    assertEquals(properties.getString(Realtime.START_OFFSET), "p0");
    assertEquals(properties.getString(Realtime.END_OFFSET), "p0");

    purgeAndVerifyStreamOffsets(testCase, originalIndexDir, startOffset, endOffset);
  }

  /// Purges one record from the given segment without supplying any stream offsets, then verifies that the purged
  /// segment keeps the segment name and has the given stream start/end offsets.
  private void purgeAndVerifyStreamOffsets(String testCase, File originalIndexDir, String expectedStartOffset,
      String expectedEndOffset)
      throws Exception {
    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-" + testCase), _tableConfig, _schema,
            recordPurger, null, null);
    File purgedIndexDir = segmentPurger.purgeSegment();
    assertEquals(segmentPurger.getNumRecordsPurged(), 1);

    // The purged segment keeps the segment name, so it must keep the stream offsets of the original segment
    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), LLC_SEGMENT_NAME);
    assertEquals(purgedSegmentMetadata.getTotalDocs(), new SegmentMetadataImpl(originalIndexDir).getTotalDocs() - 1);
    assertEquals(purgedSegmentMetadata.getStartOffset(), expectedStartOffset);
    assertEquals(purgedSegmentMetadata.getEndOffset(), expectedEndOffset);

    // Older versions read the offsets as plain strings, and must get them in full as well
    PropertiesConfiguration purgedProperties = SegmentMetadataUtils.getPropertiesConfiguration(purgedIndexDir);
    assertEquals(purgedProperties.getString(Realtime.START_OFFSET), expectedStartOffset);
    assertEquals(purgedProperties.getString(Realtime.END_OFFSET), expectedEndOffset);
  }

  @DataProvider(name = "suppliedStreamOffsets")
  public Object[][] suppliedStreamOffsets() {
    return new Object[][]{
        // testCase, segment start/end offset, supplied start/end offset, expected start/end offset
        // The supplied stream offsets are preferred over the ones recorded in the original segment
        {"suppliedPreferred", "100", "200", "300", "400", "300", "400"},
        // They also bring the offsets back to a segment that lost them in an earlier rewrite
        {"suppliedUsed", null, null, "300", "400", "300", "400"},
        {"suppliedWithCommasUsed", null, null, "p0,100", "p0,200", "p0,100", "p0,200"},
        // A segment with only one of the offsets gets both of the supplied ones, never one from each
        {"segmentStartOffsetOnly", "100", null, "300", "400", "300", "400"},
        {"segmentEndOffsetOnly", null, "200", "300", "400", "300", "400"},
        // Half of the offsets are not usable, and the two halves are never put together
        {"suppliedIncompleteSegmentKept", "100", "200", "300", null, "100", "200"},
        {"suppliedIncomplete", null, null, "300", null, null, null},
        {"segmentAndSuppliedIncomplete", "100", null, null, "400", null, null}
    };
  }

  @Test(dataProvider = "suppliedStreamOffsets")
  public void testPurgeSegmentWithSuppliedStreamOffsets(String testCase, @Nullable String segmentStartOffset,
      @Nullable String segmentEndOffset, @Nullable String suppliedStartOffset, @Nullable String suppliedEndOffset,
      @Nullable String expectedStartOffset, @Nullable String expectedEndOffset)
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-" + testCase), segmentStartOffset,
            segmentEndOffset);
    SegmentZKPropsConfig suppliedStreamOffsets = new SegmentZKPropsConfig();
    suppliedStreamOffsets.setStartOffset(suppliedStartOffset);
    suppliedStreamOffsets.setEndOffset(suppliedEndOffset);
    AtomicInteger numStreamOffsetsLookups = new AtomicInteger();
    Supplier<SegmentZKPropsConfig> streamOffsetsSupplier = () -> {
      numStreamOffsetsLookups.getAndIncrement();
      return suppliedStreamOffsets;
    };

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-" + testCase), _tableConfig, _schema,
            recordPurger, null, null, streamOffsetsSupplier);
    File purgedIndexDir = segmentPurger.purgeSegment();
    assertEquals(segmentPurger.getNumRecordsPurged(), 1);
    assertEquals(numStreamOffsetsLookups.get(), 1);

    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), LLC_SEGMENT_NAME);
    assertEquals(purgedSegmentMetadata.getStartOffset(), expectedStartOffset);
    assertEquals(purgedSegmentMetadata.getEndOffset(), expectedEndOffset);
  }

  @DataProvider(name = "streamOffsetsNotPreserved")
  public Object[][] streamOffsetsNotPreserved() {
    return new Object[][]{
        // testCase, segment start/end offset, supplied start/end offset
        // Older versions interpolate variables when they read an offset
        {"suppliedOffsetsWithVariable", "100", "200", "p0,${segment.name},100", "p0,${segment.name},200"},
        {"segmentOffsetsWithVariable", "100", "${segment.name}", null, null},
        // Leading and trailing whitespace is trimmed when an offset is read
        {"suppliedOffsetsWithWhitespace", "100", "200", " 300", "400 "},
        // Backslash escapes in an offset with a comma are processed again each time the segment metadata is loaded
        {"suppliedOffsetsWithBackslashBeforeComma", "100", "200", "p0\\,300", "p0\\,400"}
    };
  }

  /// A segment whose stream offsets would not be read back exactly from the purged segment must not be purged, as
  /// uploading the purged segment would change the offsets in the segment ZK metadata.
  @Test(dataProvider = "streamOffsetsNotPreserved")
  public void testPurgeSegmentFailsWhenStreamOffsetsAreNotPreserved(String testCase,
      @Nullable String segmentStartOffset, @Nullable String segmentEndOffset, @Nullable String suppliedStartOffset,
      @Nullable String suppliedEndOffset)
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-" + testCase), segmentStartOffset,
            segmentEndOffset);
    SegmentZKPropsConfig suppliedStreamOffsets = new SegmentZKPropsConfig();
    suppliedStreamOffsets.setStartOffset(suppliedStartOffset);
    suppliedStreamOffsets.setEndOffset(suppliedEndOffset);

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-" + testCase), _tableConfig, _schema,
            recordPurger, null, null, () -> suppliedStreamOffsets);
    IllegalStateException exception = expectThrows(IllegalStateException.class, segmentPurger::purgeSegment);
    assertTrue(exception.getMessage().contains(LLC_SEGMENT_NAME), exception.getMessage());
  }

  /// When no stream offsets are supplied, the ones recorded in the original segment are kept, and a segment without
  /// stream offsets stays without them.
  @Test(dataProvider = "segmentHasStreamOffsets")
  public void testPurgeSegmentWhenNoStreamOffsetsSupplied(boolean segmentHasStreamOffsets)
      throws Exception {
    String startOffset = segmentHasStreamOffsets ? "100" : null;
    String endOffset = segmentHasStreamOffsets ? "200" : null;
    File originalIndexDir = buildLLCSegmentWithStreamOffsets(
        new File(TEMP_DIR, "originalLLCSegment-noneSupplied-" + segmentHasStreamOffsets), startOffset, endOffset);

    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger = new SegmentPurger(originalIndexDir,
        new File(TEMP_DIR, "purgedLLCSegment-noneSupplied-" + segmentHasStreamOffsets), _tableConfig, _schema,
        recordPurger, null, null, () -> null);
    File purgedIndexDir = segmentPurger.purgeSegment();
    assertEquals(segmentPurger.getNumRecordsPurged(), 1);

    SegmentMetadataImpl purgedSegmentMetadata = new SegmentMetadataImpl(purgedIndexDir);
    assertEquals(purgedSegmentMetadata.getName(), LLC_SEGMENT_NAME);
    assertEquals(purgedSegmentMetadata.getStartOffset(), startOffset);
    assertEquals(purgedSegmentMetadata.getEndOffset(), endOffset);
  }

  /// The stream offsets can be expensive to look up, so they are not asked for when the segment has nothing to purge
  /// and is left as is.
  @Test
  public void testPurgeSegmentDoesNotLookUpStreamOffsetsWhenNothingToPurge()
      throws Exception {
    File originalIndexDir =
        buildLLCSegmentWithStreamOffsets(new File(TEMP_DIR, "originalLLCSegment-nothingToPurge"), null, null);

    Supplier<SegmentZKPropsConfig> streamOffsetsSupplier = () -> {
      throw new AssertionError("Should not ask for the stream offsets");
    };
    SegmentPurger.RecordPurger recordPurger = row -> false;
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedLLCSegment-nothingToPurge"), _tableConfig,
            _schema, recordPurger, null, null, streamOffsetsSupplier);
    assertNull(segmentPurger.purgeSegment());
    assertEquals(segmentPurger.getNumRecordsPurged(), 0);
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

    String newSegmentName = "renamedSegment";
    SegmentGeneratorCustomConfigs segmentGeneratorCustomConfigs = new SegmentGeneratorCustomConfigs();
    segmentGeneratorCustomConfigs.setSegmentName(newSegmentName);

    Supplier<SegmentZKPropsConfig> streamOffsetsSupplier = () -> {
      throw new AssertionError("Should not ask for the stream offsets");
    };
    SegmentPurger.RecordPurger recordPurger = row -> row.getValue(D1).equals(0);
    SegmentPurger segmentPurger =
        new SegmentPurger(originalIndexDir, new File(TEMP_DIR, "purgedRenamedSegment-" + segmentHasStreamOffsets),
            _tableConfig, _schema, recordPurger, null, segmentGeneratorCustomConfigs, streamOffsetsSupplier);
    File purgedIndexDir = segmentPurger.purgeSegment();

    // The renamed segment is a different segment, so it inherits neither the stream offsets recorded in the original
    // segment nor the ones the caller could supply, which are not even asked for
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
    if (startOffset != null || endOffset != null) {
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
