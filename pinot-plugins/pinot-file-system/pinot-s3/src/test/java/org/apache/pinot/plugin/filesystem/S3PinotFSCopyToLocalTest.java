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
package org.apache.pinot.plugin.filesystem;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.commons.io.FileUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.exception.RetryableException;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests for [S3PinotFS#copyToLocalFile(URI, File)] with a mocked [S3Client], so they run without Docker. They cover
/// downloading over an existing local file, retries of the response transformer, and cleanup of the temporary file.
public class S3PinotFSCopyToLocalTest {
  private static final URI SRC_URI = URI.create("s3://test-bucket/table_REALTIME/segment_0.tar.gz");

  private S3Client _s3Client;
  private S3PinotFS _s3PinotFS;
  private Path _tempDir;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _s3Client = mock(S3Client.class);
    _s3PinotFS = new S3PinotFS();
    _s3PinotFS.init(_s3Client);
    _tempDir = Files.createTempDirectory("s3-copy-to-local-test");
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(_tempDir.toFile());
  }

  @Test
  public void testOverwritesExistingFile()
      throws Exception {
    byte[] payload = "fresh-segment-payload".getBytes(StandardCharsets.UTF_8);
    mockGetObject(payload);
    Path dstPath = _tempDir.resolve("segment_0.tar.gz");
    Files.writeString(dstPath, "stale-partial-data-from-previous-failed-attempt");

    _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile());

    assertEquals(Files.readAllBytes(dstPath), payload);
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testOverwritesEmptyExistingFile()
      throws Exception {
    byte[] payload = "segment-content".getBytes(StandardCharsets.UTF_8);
    mockGetObject(payload);
    // E.g. a destination created up front with File.createTempFile()
    Path dstPath = Files.createTempFile(_tempDir, "precreated-", ".tar.gz");

    _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile());

    assertEquals(Files.readAllBytes(dstPath), payload);
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testEmptyObjectOverwritesExistingFile()
      throws Exception {
    mockGetObject(new byte[0]);
    Path dstPath = _tempDir.resolve("empty.tar.gz");
    Files.writeString(dstPath, "non-empty-previous-content");

    _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile());

    assertEquals(Files.readAllBytes(dstPath), new byte[0]);
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testTransientReadFailureIsRetryableAndRetryStartsOver()
      throws Exception {
    byte[] partialBytes = "partial-prefix-that-is-longer-than-the-payload".getBytes(StandardCharsets.UTF_8);
    byte[] payload = "clean-retry-payload".getBytes(StandardCharsets.UTF_8);
    AtomicInteger numAttempts = new AtomicInteger();
    // Simulate the SDK retrying the request after a connection reset in the middle of the response
    when(_s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class))).thenAnswer(invocation -> {
      ResponseTransformer<GetObjectResponse, ?> transformer = invocation.getArgument(1);
      GetObjectResponse response = GetObjectResponse.builder().build();
      InputStream failingStream = new InputStream() {
        private int _pos = 0;

        @Override
        public int read()
            throws IOException {
          if (_pos < partialBytes.length) {
            return partialBytes[_pos++] & 0xFF;
          }
          throw new IOException("Connection reset");
        }
      };
      numAttempts.incrementAndGet();
      expectThrows(RetryableException.class,
          () -> transformer.transform(response, AbortableInputStream.create(failingStream)));
      numAttempts.incrementAndGet();
      return transformer.transform(response, AbortableInputStream.create(new ByteArrayInputStream(payload)));
    });
    Path dstPath = _tempDir.resolve("segment_retry.tar.gz");

    _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile());

    assertEquals(numAttempts.get(), 2);
    assertEquals(Files.readAllBytes(dstPath), payload);
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testFailedDownloadKeepsExistingFileAndCleansUp()
      throws Exception {
    when(_s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class))).thenThrow(
        NoSuchKeyException.builder().message("Missing key").build());

    Path existingDstPath = _tempDir.resolve("existing.tar.gz");
    byte[] originalBytes = "original-segment".getBytes(StandardCharsets.UTF_8);
    Files.write(existingDstPath, originalBytes);
    expectThrows(NoSuchKeyException.class, () -> _s3PinotFS.copyToLocalFile(SRC_URI, existingDstPath.toFile()));
    assertEquals(Files.readAllBytes(existingDstPath), originalBytes);
    assertNoTempFiles(_tempDir);

    Path missingDstPath = _tempDir.resolve("missing.tar.gz");
    expectThrows(NoSuchKeyException.class, () -> _s3PinotFS.copyToLocalFile(SRC_URI, missingDstPath.toFile()));
    assertFalse(Files.exists(missingDstPath));
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testFailedReadKeepsExistingFileAndCleansUp()
      throws Exception {
    when(_s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class))).thenAnswer(invocation -> {
      ResponseTransformer<GetObjectResponse, ?> transformer = invocation.getArgument(1);
      InputStream failingStream = new InputStream() {
        @Override
        public int read()
            throws IOException {
          throw new IOException("Connection reset");
        }
      };
      // Simulate the SDK giving up after the retries
      return transformer.transform(GetObjectResponse.builder().build(), AbortableInputStream.create(failingStream));
    });
    Path dstPath = _tempDir.resolve("existing.tar.gz");
    byte[] originalBytes = "original-segment".getBytes(StandardCharsets.UTF_8);
    Files.write(dstPath, originalBytes);

    expectThrows(RetryableException.class, () -> _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile()));

    assertEquals(Files.readAllBytes(dstPath), originalBytes);
    assertNoTempFiles(_tempDir);
  }

  @Test
  public void testRejectsDirectoryDestinationBeforeCallingS3()
      throws IOException {
    Path dirPath = Files.createDirectory(_tempDir.resolve("destination-dir"));

    expectThrows(IOException.class, () -> _s3PinotFS.copyToLocalFile(SRC_URI, dirPath.toFile()));

    verifyNoInteractions(_s3Client);
    assertTrue(Files.isDirectory(dirPath));
  }

  @Test
  public void testCreatesMissingParentDirectories()
      throws Exception {
    byte[] payload = "nested-payload".getBytes(StandardCharsets.UTF_8);
    mockGetObject(payload);
    Path nestedDir = _tempDir.resolve("a").resolve("b").resolve("c");
    Path dstPath = nestedDir.resolve("segment.tar.gz");

    _s3PinotFS.copyToLocalFile(SRC_URI, dstPath.toFile());

    assertEquals(Files.readAllBytes(dstPath), payload);
    assertNoTempFiles(nestedDir);
  }

  @Test
  public void testRelativeDestinationFile()
      throws Exception {
    byte[] payload = "relative-payload".getBytes(StandardCharsets.UTF_8);
    mockGetObject(payload);
    File relativeFile = new File("s3-copy-to-local-test-" + System.nanoTime() + ".tmp");
    assertNull(relativeFile.getParentFile());
    try {
      _s3PinotFS.copyToLocalFile(SRC_URI, relativeFile);
      assertEquals(Files.readAllBytes(relativeFile.toPath()), payload);
    } finally {
      Files.deleteIfExists(relativeFile.toPath());
    }
  }

  private void mockGetObject(byte[] payload) {
    when(_s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class))).thenAnswer(invocation -> {
      ResponseTransformer<GetObjectResponse, ?> transformer = invocation.getArgument(1);
      return transformer.transform(GetObjectResponse.builder().build(),
          AbortableInputStream.create(new ByteArrayInputStream(payload)));
    });
  }

  private static void assertNoTempFiles(Path dir)
      throws IOException {
    try (Stream<Path> entries = Files.list(dir)) {
      List<Path> tempFiles = entries.filter(p -> p.getFileName().toString().startsWith(".s3-download-")).toList();
      assertTrue(tempFiles.isEmpty(), "Found leftover temporary files: " + tempFiles);
    }
  }
}
