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
import java.io.SyncFailedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import org.apache.pinot.spi.utils.CommonConstants;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class FileUtilsTest {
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
  public void testSyncDirectoryFailureIsNotFatal() {
    // A directory that can't be synced (here, because it doesn't exist) is logged and skipped, not thrown.
    File missing = new File(System.getProperty("java.io.tmpdir"), "FileUtilsTest-missing-" + System.nanoTime());
    FileUtils.syncDirectory(missing);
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
  public void testSyncDirectoryRecursivelySkipsVanishedFile()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File kept = Files.writeString(root.resolve("kept"), "kept").toFile();
      File vanished = Files.writeString(root.resolve("vanished"), "vanished").toFile();

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        // A file renamed or deleted by a concurrent writer after its directory was listed is skipped.
        fileUtils.when(() -> FileUtils.syncFile(vanished)).thenThrow(new NoSuchFileException(vanished.getPath()));
        FileUtils.syncDirectoryRecursively(root.toFile());
        fileUtils.verify(() -> FileUtils.syncFile(kept));
        fileUtils.verify(() -> FileUtils.syncDirectory(root.toFile()));
      }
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

  @Test
  public void testMoveDirectoryDurablySyncsBeforeReplacing()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        // On the same filesystem, the source is synced in place while the destination is still the old one.
        boolean[] synced = new boolean[1];
        fileUtils.when(() -> FileUtils.syncDirectoryRecursively(srcDir)).thenAnswer(invocation -> {
          assertEquals(readFile(destDir), "old");
          synced[0] = true;
          return invocation.callRealMethod();
        });
        FileUtils.moveDirectoryDurably(srcDir, destDir, true);
        assertTrue(synced[0]);
        fileUtils.verify(() -> FileUtils.syncDirectory(root.toFile()));
      }
      assertEquals(readFile(destDir), "new");
      assertFalse(srcDir.exists());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testMoveDirectoryDurablySyncFailureChangesNothing()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        fileUtils.when(() -> FileUtils.syncDirectoryRecursively(srcDir)).thenThrow(new IOException("sync failed"));
        SyncFailedException e =
            expectThrows(SyncFailedException.class, () -> FileUtils.moveDirectoryDurably(srcDir, destDir, true));
        assertEquals(e.getCause().getMessage(), "sync failed");
      }
      assertEquals(readFile(srcDir), "new");
      assertEquals(readFile(destDir), "old");
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testMoveDirectoryDurablyAcrossFileSystemsSyncsCopyBeforeDeletingSource()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");
      File copyDir = new File(root.toFile(), "dest" + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        // Across filesystems, the copy is synced while the source and the old destination are still there.
        boolean[] synced = new boolean[1];
        fileUtils.when(() -> FileUtils.syncDirectoryRecursively(copyDir)).thenAnswer(invocation -> {
          assertEquals(readFile(srcDir), "new");
          assertEquals(readFile(destDir), "old");
          synced[0] = true;
          return invocation.callRealMethod();
        });
        FileUtils.syncAndMoveDirectory(srcDir, destDir, false);
        assertTrue(synced[0]);
      }
      assertEquals(readFile(destDir), "new");
      assertFalse(srcDir.exists());
      assertFalse(copyDir.exists());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testMoveDirectoryDurablyAcrossFileSystemsSyncFailureChangesNothing()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");
      File copyDir = new File(root.toFile(), "dest" + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        fileUtils.when(() -> FileUtils.syncDirectoryRecursively(copyDir)).thenThrow(new IOException("sync failed"));
        expectThrows(SyncFailedException.class, () -> FileUtils.syncAndMoveDirectory(srcDir, destDir, false));
      }
      // The source may be the only copy: it is kept, and the copy is deleted.
      assertEquals(readFile(srcDir), "new");
      assertEquals(readFile(destDir), "old");
      assertFalse(copyDir.exists());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testMoveDirectoryDurablyAcrossFileSystemsCopyFailureChangesNothing()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");
      File copyDir = new File(root.toFile(), "dest" + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);

      try (MockedStatic<org.apache.commons.io.FileUtils> commonsFileUtils =
          Mockito.mockStatic(org.apache.commons.io.FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        // The copy fails part way, e.g. because the destination runs out of space.
        commonsFileUtils.when(() -> org.apache.commons.io.FileUtils.copyDirectory(srcDir, copyDir))
            .thenAnswer(invocation -> {
              invocation.callRealMethod();
              throw new IOException("copy failed");
            });
        IOException e = expectThrows(IOException.class, () -> FileUtils.syncAndMoveDirectory(srcDir, destDir, false));
        assertEquals(e.getMessage(), "copy failed");
      }
      // The source may be the only copy: it is kept, and the partial copy is deleted.
      assertEquals(readFile(srcDir), "new");
      assertEquals(readFile(destDir), "old");
      assertFalse(copyDir.exists());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  @Test
  public void testMoveDirectoryWithoutSync()
      throws IOException {
    Path root = Files.createTempDirectory("FileUtilsTest");
    try {
      File srcDir = createDirWithFile(root, "src", "new");
      File destDir = createDirWithFile(root, "dest", "old");

      try (MockedStatic<FileUtils> fileUtils = Mockito.mockStatic(FileUtils.class, Mockito.CALLS_REAL_METHODS)) {
        FileUtils.moveDirectoryDurably(srcDir, destDir, false);
        fileUtils.verify(() -> FileUtils.syncDirectoryRecursively(Mockito.any(File.class)), Mockito.never());
        fileUtils.verify(() -> FileUtils.syncDirectory(Mockito.any(File.class)), Mockito.never());
      }
      assertEquals(readFile(destDir), "new");
      assertFalse(srcDir.exists());
    } finally {
      org.apache.commons.io.FileUtils.deleteQuietly(root.toFile());
    }
  }

  private static File createDirWithFile(Path root, String name, String content)
      throws IOException {
    Path dir = Files.createDirectories(root.resolve(name));
    Files.writeString(dir.resolve("file"), content);
    return dir.toFile();
  }

  private static String readFile(File dir)
      throws IOException {
    return Files.readString(dir.toPath().resolve("file"));
  }
}
