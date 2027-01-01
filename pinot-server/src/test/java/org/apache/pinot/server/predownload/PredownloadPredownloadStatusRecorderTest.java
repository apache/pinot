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

import java.io.File;
import java.io.IOException;
import org.apache.commons.io.FileUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.apache.pinot.server.predownload.PredownloadTestUtil.CLUSTER_NAME;
import static org.apache.pinot.server.predownload.PredownloadTestUtil.INSTANCE_ID;
import static org.apache.pinot.server.predownload.PredownloadTestUtil.SEGMENT_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;


public class PredownloadPredownloadStatusRecorderTest {

  private File _temporaryFolder;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _temporaryFolder = new File(FileUtils.getTempDirectory(), getClass().getName());
    FileUtils.deleteQuietly(_temporaryFolder);
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    if (_temporaryFolder != null && _temporaryFolder.exists()) {
      try {
        FileUtils.deleteDirectory(_temporaryFolder);
        System.out.println("Temporary folder deleted: " + _temporaryFolder.getAbsolutePath());
      } catch (IOException e) {
        System.err.println("Failed to delete temporary folder: " + e.getMessage());
      }
    }
  }

  @Test
  public void testPredownloadComplete()
      throws Exception {
    PredownloadStatusRecorder.registerMetrics(mock(PredownloadMetrics.class));
    File testFolder = new File(_temporaryFolder, "test");
    testFolder.mkdir();
    PredownloadStatusRecorder.setStatusRecordFolder(testFolder.getAbsolutePath());

    try {
      ExitHelper.setExitAction(status -> {
        throw new ExitException(status);
      });
      trySucceed(testFolder);
      tryRetriableFailure(testFolder);
      tryNonRetriableFailure(testFolder);
    } finally {
      ExitHelper.resetExitAction();
    }
  }

  private void trySucceed(File testFolder) {
    assertExits(PredownloadCompletionReason.NO_SEGMENT_TO_PREDOWNLOAD);
    assertStatusFiles(testFolder, 1, "SUCCESS");

    assertExits(PredownloadCompletionReason.ALL_SEGMENTS_DOWNLOADED);
    assertStatusFiles(testFolder, 1, "SUCCESS");
  }

  private void tryRetriableFailure(File testFolder)
      throws InterruptedException {
    assertExits(PredownloadCompletionReason.CANNOT_CONNECT_TO_DEEPSTORE);
    assertStatusFiles(testFolder, 1, "FAILURE");
    // rename to ensure the second test case won't create a file with exact same name
    testFolder.listFiles()[0].renameTo(new File(testFolder, "FAILURE_12345"));

    assertExits(PredownloadCompletionReason.SOME_SEGMENTS_DOWNLOAD_FAILED);
    assertStatusFiles(testFolder, 2, "FAILURE");
  }

  private void tryNonRetriableFailure(File testFolder) {
    assertExits(PredownloadCompletionReason.INSTANCE_NON_EXISTENT);
    assertStatusFiles(testFolder, 1, "NONRETRIABLEFAILURE");

    assertExits(PredownloadCompletionReason.INSTANCE_NOT_ALIVE);
    assertStatusFiles(testFolder, 1, "NONRETRIABLEFAILURE");
  }

  private static void assertExits(PredownloadCompletionReason reason) {
    assertThatThrownBy(
        () -> PredownloadStatusRecorder.predownloadComplete(reason, CLUSTER_NAME, INSTANCE_ID, SEGMENT_NAME),
        "%s must call System.exit", reason)
        .isInstanceOf(ExitException.class);
  }

  private static void assertStatusFiles(File testFolder, int expectedCount, String expectedPrefix) {
    assertThat(testFolder.listFiles()).hasSize(expectedCount).allSatisfy(file -> {
      assertThat(file).isFile();
      assertThat(file.getName()).startsWith(expectedPrefix);
    });
  }
}

class ExitException extends RuntimeException {
  private final int _status;

  public ExitException(int status) {
    _status = status;
  }

  public int getStatus() {
    return _status;
  }
}
