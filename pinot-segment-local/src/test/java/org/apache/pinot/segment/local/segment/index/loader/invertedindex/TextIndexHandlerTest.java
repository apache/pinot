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
package org.apache.pinot.segment.local.segment.index.loader.invertedindex;

import java.io.File;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class TextIndexHandlerTest {
  private static final String COLUMN_NAME = "strCol";

  @DataProvider(name = "segmentVersions")
  public static Object[][] segmentVersions() {
    return new Object[][]{{SegmentVersion.v1}, {SegmentVersion.v3}};
  }

  /// A segment served from a [SegmentDirectory] that is not backed by a local directory has no index dir. The
  /// handler must not probe the file system for legacy native text index sidecar files in that case: those files
  /// only exist inside an on-disk segment directory, so the answer is simply that there are none.
  @Test(dataProvider = "segmentVersions")
  public void testNeedUpdateIndicesWithoutLocalIndexDir(SegmentVersion segmentVersion) {
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn("testSegment");
    when(segmentMetadata.getTotalDocs()).thenReturn(10);
    when(segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Set.of(COLUMN_NAME)));
    when(segmentMetadata.getVersion()).thenReturn(segmentVersion);
    // No local directory backing this segment
    when(segmentMetadata.getIndexDir()).thenReturn(null);

    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    when(segmentDirectory.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segmentDirectory.getColumnsWithIndex(StandardIndexes.text())).thenReturn(Set.of());

    SegmentDirectory.Reader segmentReader = mock(SegmentDirectory.Reader.class);
    when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    Schema schema =
        new Schema.SchemaBuilder().addSingleValueDimension(COLUMN_NAME, DataType.STRING).build();
    TextIndexHandler handler = new TextIndexHandler(segmentDirectory, Map.of(), tableConfig, schema);

    // No text index is configured and none exists, so there is nothing to update
    assertFalse(handler.needUpdateIndices(segmentReader));
  }

  /// An interrupted rebuild can leave only the build marker, after the original forward index is gone. When the
  /// segment directory cannot be listed, the marker must still be found by name, so that recovery refuses to rebuild
  /// the text index from values the forward index handler would regenerate without their order and duplicates.
  @Test
  public void testRecoveryFindsBuildMarkerWhenDirectoryCannotBeListed()
      throws Exception {
    File tempDir = Files.createTempDirectory("TextIndexHandlerTest").toFile();
    try {
      FileUtils.touch(new File(tempDir, COLUMN_NAME + ".text.inprogress"));
      File indexDir = new UnlistableDirectory(tempDir);
      assertNull(indexDir.list());

      SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
      when(segmentMetadata.getName()).thenReturn("testSegment");
      when(segmentMetadata.getTotalDocs()).thenReturn(10);
      when(segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Set.of(COLUMN_NAME)));
      when(segmentMetadata.getVersion()).thenReturn(SegmentVersion.v1);
      when(segmentMetadata.getIndexDir()).thenReturn(indexDir);

      SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
      when(segmentDirectory.getSegmentMetadata()).thenReturn(segmentMetadata);
      // The text index was removed before the build was interrupted
      when(segmentDirectory.getColumnsWithIndex(StandardIndexes.text())).thenReturn(Set.of());

      // The original forward index is gone as well: the reader has no index for the column
      SegmentDirectory.Reader segmentReader = mock(SegmentDirectory.Reader.class);
      when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);

      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
      Schema schema = new Schema.SchemaBuilder().addMultiValueDimension(COLUMN_NAME, DataType.STRING).build();
      FieldIndexConfigs textConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.text(), new TextIndexConfigBuilder().build()).build();
      TextIndexHandler handler =
          new TextIndexHandler(segmentDirectory, Map.of(COLUMN_NAME, textConfigs), tableConfig, schema);

      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> handler.validateRecoverySources(segmentReader));
      assertTrue(e.getMessage().contains("Original forward index must be retained"), e.getMessage());
    } finally {
      FileUtils.deleteQuietly(tempDir);
    }
  }

  /// A directory that can be searched by name but not listed, as when listing it hits an I/O error.
  private static class UnlistableDirectory extends File {
    UnlistableDirectory(File dir) {
      super(dir.getPath());
    }

    @Override
    public String[] list() {
      return null;
    }
  }
}
