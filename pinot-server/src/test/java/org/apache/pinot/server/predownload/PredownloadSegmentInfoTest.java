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
package org.apache.pinot.server.predownload;

import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.nio.file.Files;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.apache.pinot.server.predownload.PredownloadTestUtil.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


public class PredownloadSegmentInfoTest {

  private PredownloadSegmentInfo _predownloadSegmentInfo;

  @BeforeClass
  public void setUp() {
    _predownloadSegmentInfo = new PredownloadSegmentInfo(TABLE_NAME, SEGMENT_NAME);
  }

  @Test
  public void testSegmentInfo() {
    assertThat(_predownloadSegmentInfo.getSegmentName()).isEqualTo(SEGMENT_NAME);
    assertThat(_predownloadSegmentInfo.getTableNameWithType()).isEqualTo(TABLE_NAME);
  }

  @Test
  public void testUpdateSegmentInfo() {
    SegmentZKMetadata metadata = createSegmentZKMetadata();
    _predownloadSegmentInfo.updateSegmentInfo(metadata);
    assertThat(_predownloadSegmentInfo.getCrc()).isEqualTo(CRC);
    assertThat(_predownloadSegmentInfo.getCrypterName()).isEqualTo(CRYPTER_NAME);
    assertThat(_predownloadSegmentInfo.getDownloadUrl()).isEqualTo(DOWNLOAD_URL);

    metadata.setDownloadUrl("");
    _predownloadSegmentInfo.updateSegmentInfo(metadata);
    assertThat(_predownloadSegmentInfo.canBeDownloaded()).isFalse();
  }

  @Test
  public void testInitSegmentDirectory() {
    assertThat(_predownloadSegmentInfo.initSegmentDirectory(null, null)).isNull();
  }

  @Test
  public void testGetSegmentDataDir() {
    assertThatThrownBy(() -> _predownloadSegmentInfo.getSegmentDataDir(null, false))
        .isInstanceOf(PredownloadException.class);
    SegmentZKMetadata metadata = createSegmentZKMetadata();
    _predownloadSegmentInfo.updateSegmentInfo(metadata);
    assertThatThrownBy(() -> _predownloadSegmentInfo.getSegmentDataDir(null, true))
        .isInstanceOf(PredownloadException.class);
  }

  @Test
  public void testUpdateSegmentInfoFromLocalFile()
      throws Exception {
    PredownloadSegmentInfo segmentInfo = new PredownloadSegmentInfo(TABLE_NAME, SEGMENT_NAME);
    segmentInfo.updateSegmentInfo(createSegmentZKMetadata());

    File tempDir = Files.createTempDirectory("predownload-seg-test-").toFile();
    try {
      // Non-existent path — logs warning and returns without updating fields
      File missingSegDir = new File(tempDir, "missing");
      segmentInfo.updateSegmentInfoFromLocal(missingSegDir);
      assertThat(segmentInfo.getLocalCrc()).isNull();
      assertThat(segmentInfo.getLocalSizeBytes()).isEqualTo(0);

      // Regular file (not a directory) — logs warning and returns without updating fields
      File regularFile = new File(tempDir, "not-a-dir");
      assertThat(regularFile.createNewFile()).isTrue();
      segmentInfo.updateSegmentInfoFromLocal(regularFile);
      assertThat(segmentInfo.getLocalCrc()).isNull();
      assertThat(segmentInfo.getLocalSizeBytes()).isEqualTo(0);

      // Segment directory exists but has no creation.meta — fields stay at defaults
      File segDir = new File(tempDir, SEGMENT_NAME);
      assertThat(segDir.mkdirs()).isTrue();
      segmentInfo.updateSegmentInfoFromLocal(segDir);
      assertThat(segmentInfo.getLocalCrc()).isNull();
      assertThat(segmentInfo.getLocalSizeBytes()).isEqualTo(0);

      // creation.meta present with matching CRC — fields populated, isDownloaded true
      File creationMeta = new File(segDir, "creation.meta");
      try (DataOutputStream dos = new DataOutputStream(new FileOutputStream(creationMeta))) {
        dos.writeLong(CRC);
        dos.writeLong(System.currentTimeMillis());
      }
      org.apache.commons.io.FileUtils.writeByteArrayToFile(new File(segDir, "columns.psf"), new byte[]{1, 2, 3});
      segmentInfo.updateSegmentInfoFromLocal(segDir);
      assertThat(segmentInfo.getLocalCrc()).isEqualTo(String.valueOf(CRC));
      assertThat(segmentInfo.getLocalSizeBytes()).isPositive();
      assertThat(segmentInfo.isDownloaded()).isTrue();

      // creation.meta present with different CRC — localCrc set, isDownloaded false
      try (DataOutputStream dos = new DataOutputStream(new FileOutputStream(creationMeta))) {
        dos.writeLong(CRC + 1);
        dos.writeLong(System.currentTimeMillis());
      }
      segmentInfo.updateSegmentInfoFromLocal(segDir);
      assertThat(segmentInfo.getLocalCrc()).isEqualTo(String.valueOf(CRC + 1));
      assertThat(segmentInfo.isDownloaded()).isFalse();
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(tempDir);
    }
  }
}
