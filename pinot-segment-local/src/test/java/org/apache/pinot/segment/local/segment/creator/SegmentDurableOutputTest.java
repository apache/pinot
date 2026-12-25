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
package org.apache.pinot.segment.local.segment.creator;

import java.io.File;
import java.io.IOException;
import java.io.SyncFailedException;
import java.util.ArrayList;
import java.util.List;
import org.apache.pinot.common.utils.FileUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Verifies that the segment build syncs the finished segment once, before it replaces an earlier output, when
/// [SegmentGeneratorConfig]'s durable output is enabled (the default), and skips it when a caller turns it off.
public class SegmentDurableOutputTest {
  private static final String TABLE_NAME = "durableOutputTable";
  private static final String SEGMENT_NAME = "durableOutputSegment";
  private static final File TEMP_DIR =
      new File(org.apache.commons.io.FileUtils.getTempDirectory(), "SegmentDurableOutputTest");

  @BeforeMethod
  public void setUp()
      throws Exception {
    org.apache.commons.io.FileUtils.deleteDirectory(TEMP_DIR);
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    org.apache.commons.io.FileUtils.deleteDirectory(TEMP_DIR);
  }

  @Test
  public void testDurableOutputIsOnByDefault() {
    assertTrue(newConfig().isDurableOutput());
  }

  @Test
  public void testBuildSyncsSegmentBeforeMovingIt()
      throws Exception {
    SegmentGeneratorConfig config = newConfig();
    File segmentDir = new File(TEMP_DIR, SEGMENT_NAME);

    try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
      build(config);

      // The finished segment is synced once, after the v3 conversion and before it is moved to the output dir, and
      // its entry in the output dir is synced after the move.
      fileUtils.verify(() -> FileUtils.syncDirectoryRecursively(argThat(SegmentDurableOutputTest::isBuildTempDir)));
      fileUtils.verify(() -> FileUtils.syncDirectory(TEMP_DIR));
    }
    assertTrue(new File(segmentDir, "v3/" + V1Constants.SEGMENT_CREATION_META).exists());
  }

  @Test
  public void testBuildFailsWhenSyncFailsAndKeepsEarlierOutput()
      throws Exception {
    SegmentGeneratorConfig config = newConfig();
    File segmentDir = new File(TEMP_DIR, SEGMENT_NAME);
    File earlierOutput = new File(segmentDir, "earlier-output");
    org.apache.commons.io.FileUtils.touch(earlierOutput);

    try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
      fileUtils.when(() -> FileUtils.syncDirectoryRecursively(argThat(SegmentDurableOutputTest::isBuildTempDir)))
          .thenThrow(new IOException("sync failed"));
      // A segment that could not be made durable must not be reported as built, nor replace an earlier output.
      SyncFailedException e = expectThrows(SyncFailedException.class, () -> build(config));
      assertEquals(e.getCause().getMessage(), "sync failed");
    }
    assertTrue(earlierOutput.exists());
    // Only the earlier output is left: the build's temp dir is deleted.
    assertEquals(TEMP_DIR.list(), new String[]{SEGMENT_NAME});
  }

  @Test
  public void testBuildSkipsSyncWhenDurableOutputDisabled()
      throws Exception {
    SegmentGeneratorConfig config = newConfig();
    config.setDurableOutput(false);

    try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
      build(config);

      fileUtils.verify(() -> FileUtils.syncDirectoryRecursively(any(File.class)), Mockito.never());
      fileUtils.verify(() -> FileUtils.syncDirectory(any(File.class)), Mockito.never());
      fileUtils.verify(() -> FileUtils.syncFile(any(File.class)), Mockito.never());
    }
    assertTrue(new File(TEMP_DIR, SEGMENT_NAME).isDirectory());
  }

  /// The temp dir the build creates the segment in, before moving it to the output dir.
  private static boolean isBuildTempDir(File dir) {
    return dir != null && TEMP_DIR.equals(dir.getParentFile()) && dir.getName().startsWith("tmp-");
  }

  private static SegmentGeneratorConfig newConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("dim", DataType.STRING)
        .addMetric("met", DataType.LONG)
        .build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(TEMP_DIR.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    return config;
  }

  private static void build(SegmentGeneratorConfig config)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      GenericRow row = new GenericRow();
      row.putValue("dim", "value_" + (i % 10));
      row.putValue("met", (long) i);
      rows.add(row);
    }
    new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
  }
}
