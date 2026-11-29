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
package org.apache.pinot.common.utils;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;


public class FileUtilsTest {
  private static final boolean IS_WINDOWS =
      System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");

  @Test
  public void testSyncFile()
      throws IOException {
    Path path = Files.createTempFile("FileUtilsTest", null);
    try {
      Files.writeString(path, "content");
      FileUtils.syncFile(path.toFile());
      assertEquals(Files.readString(path), "content");
    } finally {
      Files.deleteIfExists(path);
    }
  }

  @Test
  public void testSyncDirectory()
      throws IOException {
    Path dir = Files.createTempDirectory("FileUtilsTest");
    try {
      Files.createFile(dir.resolve("child"));
      FileUtils.syncDirectory(dir.toFile());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(dir.toFile());
    }
  }

  @Test
  public void testSyncDirectoryMissing() {
    if (IS_WINDOWS) {
      // Directory sync failures are ignored on Windows.
      return;
    }
    File missing = new File(System.getProperty("java.io.tmpdir"), "FileUtilsTest-missing-" + System.nanoTime());
    try {
      FileUtils.syncDirectory(missing);
      fail("Expected IOException for a missing directory");
    } catch (IOException e) {
      // Expected
    }
  }

  @Test
  public void testSyncDirectoryRecursively()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      Files.writeString(root.resolve("top"), "top");
      Path nested = Files.createDirectories(root.resolve("a").resolve("b"));
      Files.writeString(nested.resolve("leaf"), "leaf");
      Files.createDirectories(root.resolve("empty"));

      FileUtils.syncDirectoryRecursively(root.toFile());

      // Syncing must not change contents or structure.
      assertEquals(Files.readString(root.resolve("top")), "top");
      assertEquals(Files.readString(nested.resolve("leaf")), "leaf");
      assertTrue(Files.isDirectory(root.resolve("empty")));
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testSyncDirectoryRecursivelyMissing() {
    File missing = new File(System.getProperty("java.io.tmpdir"), "FileUtilsTest-missing-" + System.nanoTime());
    try {
      FileUtils.syncDirectoryRecursively(missing);
      fail("Expected IOException for a missing directory");
    } catch (IOException e) {
      // Expected
    }
  }
}
