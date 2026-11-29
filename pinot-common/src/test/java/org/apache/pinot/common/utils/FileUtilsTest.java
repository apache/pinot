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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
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
  public void testSyncDirectoryRecursivelySyncsEveryEntryBottomUpAndSkipsSymlinks()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    Path outside = Files.createTempFile("FileUtilsTest-outside", null);
    try {
      Path top = Files.writeString(root.resolve("top"), "top");
      Path a = Files.createDirectory(root.resolve("a"));
      Path b = Files.createDirectory(a.resolve("b"));
      Path leaf = Files.writeString(b.resolve("leaf"), "leaf");
      Path empty = Files.createDirectory(root.resolve("empty"));
      Path link = root.resolve("link");
      boolean hasLink;
      try {
        Files.createSymbolicLink(link, outside);
        hasLink = true;
      } catch (IOException | UnsupportedOperationException e) {
        // Creating symlinks needs extra privileges on some platforms (e.g. Windows); the rest still applies.
        hasLink = false;
      }

      // Record every file and directory sync, in order, while still running the real syncs.
      List<Path> syncedFiles = new ArrayList<>();
      List<Path> syncOrder = new ArrayList<>();
      try (MockedStatic<FileUtils> fileUtils = mockStatic(FileUtils.class, CALLS_REAL_METHODS)) {
        fileUtils.when(() -> FileUtils.syncFile(any(File.class))).thenAnswer(invocation -> {
          Path path = invocation.<File>getArgument(0).toPath();
          syncedFiles.add(path);
          syncOrder.add(path);
          return invocation.callRealMethod();
        });
        fileUtils.when(() -> FileUtils.syncDirectory(any(File.class))).thenAnswer(invocation -> {
          syncOrder.add(invocation.<File>getArgument(0).toPath());
          return invocation.callRealMethod();
        });
        FileUtils.syncDirectoryRecursively(root.toFile());
      }

      // Every regular file is synced; the symlink and its target outside the tree are not.
      assertEquals(new HashSet<>(syncedFiles), Set.of(top, leaf));
      if (hasLink) {
        assertFalse(syncOrder.contains(link));
        assertFalse(syncOrder.contains(outside));
      }

      // Every directory is synced exactly once, after every entry inside it, and the root last.
      List<Path> dirs = List.of(root, a, b, empty);
      for (Path dir : dirs) {
        assertEquals(syncOrder.stream().filter(dir::equals).count(), 1L, "Directory synced once: " + dir);
      }
      for (Path entry : syncOrder) {
        if (!entry.equals(root)) {
          assertTrue(syncOrder.indexOf(entry) < syncOrder.indexOf(entry.getParent()),
              "Entry: " + entry + " must be synced before its parent directory");
        }
      }
      assertEquals(syncOrder.get(syncOrder.size() - 1), root);
      assertEquals(syncOrder.size(), 6);
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
      Files.deleteIfExists(outside);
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
