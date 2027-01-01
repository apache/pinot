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

import com.google.common.annotations.VisibleForTesting;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.SyncFailedException;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.Locale;
import javax.annotation.Nullable;
import org.apache.pinot.spi.utils.CommonConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class FileUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(FileUtils.class);
  private static final boolean IS_WINDOWS =
      System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("windows");

  private FileUtils() {
  }

  /// Deletes the destination file if it exists then calls org.apache.commons moveFile.
  /// @param srcFile
  /// @param destFile
  public static void moveFileWithOverwrite(File srcFile, File destFile)
      throws IOException {
    if (destFile.exists()) {
      org.apache.commons.io.FileUtils.deleteQuietly(destFile);
    }
    org.apache.commons.io.FileUtils.moveFile(srcFile, destFile);
  }

  /// Transfers bytes from the source file to the destination file. This method can handle transfer size larger than 2G.
  ///
  /// @param src Source file channel
  /// @param position Position in source file
  /// @param count Number of bytes to transfer
  /// @param dest Destination file channel
  /// @throws IOException
  public static void transferBytes(FileChannel src, long position, long count, FileChannel dest)
      throws IOException {
    long numBytesTransferred;
    while ((numBytesTransferred = src.transferTo(position, count, dest)) < count) {
      position += numBytesTransferred;
      count -= numBytesTransferred;
    }
  }

  /// Close a collection of [Closeable] resources
  /// This is a utility method to help release multiple [Closeable]
  /// resources in a safe manner without leaking.
  /// As an example if we have a list of Closeable resources,
  /// then the following code is prone to leaking 1 or more
  /// subsequent resources if an exception is thrown while
  /// closing one of them.
  ///
  /// for (closeable_resource : resources) {
  ///   closeable_resource.close()
  /// }
  ///
  /// The helper methods provided here do this safely
  /// while keeping track of exception(s) raised during
  /// close() of each resource and still continuing to close
  /// subsequent resources.
  /// @param closeables collection of resources to close
  /// @throws IOException
  public static void close(Iterable<? extends Closeable> closeables)
      throws IOException {
    IOException topLevelException = null;

    for (Closeable closeable : closeables) {
      try {
        if (closeable != null) {
          closeable.close();
        }
      } catch (IOException e) {
        topLevelException = ExceptionUtils.suppress(e, topLevelException);
      }
    }

    if (topLevelException != null) {
      throw topLevelException;
    }
  }

  /// Another version of [FileUtils#close(Iterable)] which allows
  /// to pass variable number of closeable resources when the caller
  /// doesn't already have them in a collection.
  /// @param closeables one or more resources to close
  /// @throws IOException
  public static void close(Closeable... closeables)
      throws IOException {
    close(Arrays.asList(closeables));
  }

  /// Forces a regular file's contents and metadata to durable storage.
  ///
  /// This flushes the file's dirty pages in the OS page cache rather than a particular buffer, so on platforms with a
  /// unified page cache (Linux, macOS, Windows) it also covers changes made through memory mappings of the file,
  /// including mappings that have already been unmapped. Java's [FileChannel#force] contract does not guarantee this
  /// on every platform.
  /// @param file the regular file to sync
  /// @throws IOException if the file cannot be opened or synced
  public static void syncFile(File file)
      throws IOException {
    try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE)) {
      channel.force(true);
    }
  }

  /// Forces a directory's entries to durable storage, so that files and sub-directories created, renamed or deleted in
  /// it survive a crash.
  ///
  /// Syncing a file makes its contents durable but not its name; the name lives in the parent directory. Java has no
  /// dedicated API for this, so the directory is opened read-only and forced.
  ///
  /// A failure is logged and otherwise ignored, as Lucene and PostgreSQL do: some filesystems (e.g. network and FUSE
  /// mounts) don't support fsync on a directory, and a failed directory sync only risks an entry not surviving a crash,
  /// not the contents of the files, which [#syncFile] makes durable and still fails on. Windows does not allow opening
  /// a directory this way at all, and NTFS journals directory changes, so failures there are not logged.
  /// @param dir the directory to sync
  public static void syncDirectory(File dir) {
    try (FileChannel channel = FileChannel.open(dir.toPath(), StandardOpenOption.READ)) {
      channel.force(true);
    } catch (IOException e) {
      if (!IS_WINDOWS) {
        LOGGER.warn("Failed to fsync directory: {}, continuing", dir, e);
      }
    }
  }

  /// Makes a whole directory tree durable: syncs every file, then every directory bottom-up, so each directory is
  /// synced after the entries it contains.
  ///
  /// An entry that disappears after its directory was listed (e.g. a file renamed or deleted by a concurrent writer,
  /// such as an upsert validDocIds snapshot) has nothing left to sync and is skipped. A missing root still fails.
  /// @param dir the root of the tree to sync
  /// @throws IOException if any file cannot be synced or the tree cannot be walked; the walk stops at the first failure
  public static void syncDirectoryRecursively(File dir)
      throws IOException {
    Path root = dir.toPath();
    Files.walkFileTree(root, new SimpleFileVisitor<>() {
      @Override
      public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
          throws IOException {
        try {
          syncFile(file.toFile());
        } catch (NoSuchFileException e) {
          // Removed after its directory was listed: nothing to sync
        }
        return FileVisitResult.CONTINUE;
      }

      @Override
      public FileVisitResult visitFileFailed(Path file, IOException exc)
          throws IOException {
        if (exc instanceof NoSuchFileException && !file.equals(root)) {
          // Removed after its directory was listed: nothing to sync
          return FileVisitResult.CONTINUE;
        }
        throw exc;
      }

      @Override
      public FileVisitResult postVisitDirectory(Path directory, @Nullable IOException exc)
          throws IOException {
        if (exc != null) {
          if (exc instanceof NoSuchFileException && !directory.equals(root)) {
            // Removed while it was being walked: nothing to sync
            return FileVisitResult.CONTINUE;
          }
          throw exc;
        }
        syncDirectory(directory.toFile());
        return FileVisitResult.CONTINUE;
      }
    });
  }

  /// Concatenates the folderDir and filename and validates that the resulting file path is still within the folderDir.
  /// @param folderDir the parent directory
  /// @param filename the filename to concatenate to the parent directory
  /// @param msg the error message if the resulting file path is not within the parent directory
  /// @param args the error message arguments
  /// @return File object representing the concatenated file path
  /// @throws IllegalArgumentException if the resulting file path is not within the parent directory
  /// @throws IOException if the resulting file path is invalid
  /// Moves `srcDir` to `destDir`, replacing `destDir` if it exists. With `sync` set, the moved directory is made
  /// durable before `destDir` is replaced, so a failure or crash never leaves `destDir` replaced by a directory that is
  /// not durable:
  /// - When `srcDir` is on the same filesystem as `destDir`, it is synced in place, then renamed to `destDir`.
  /// - Otherwise it is copied next to `destDir`, to `destDir`'s name with the segment temporary directory suffix,
  ///   which the server's segment failure recovery deletes. The copy is synced and renamed to `destDir`, and `srcDir`
  ///   is only deleted afterwards.
  ///
  /// After the rename, `destDir`'s parent is synced to make the rename durable.
  ///
  /// Without `sync`, `destDir` is deleted and `srcDir` moved to it, with nothing synced.
  /// @throws SyncFailedException if the moved directory cannot be synced. Nothing is changed then: `srcDir` and
  ///                             `destDir` are as they were, and the copy, if one was made, is deleted.
  /// @throws IOException if the directory cannot be copied (the partial copy is then deleted), `destDir` cannot be
  ///                     deleted or the rename fails
  public static void moveDirectoryDurably(File srcDir, File destDir, boolean sync)
      throws IOException {
    if (!sync) {
      org.apache.commons.io.FileUtils.deleteDirectory(destDir);
      org.apache.commons.io.FileUtils.moveDirectory(srcDir, destDir);
      return;
    }
    File parentDir = destDir.getParentFile();
    org.apache.commons.io.FileUtils.forceMkdir(parentDir);
    boolean sameFileStore = Files.getFileStore(srcDir.toPath()).equals(Files.getFileStore(parentDir.toPath()));
    syncAndMoveDirectory(srcDir, destDir, sameFileStore);
  }

  /// The synced move of [#moveDirectoryDurably], with whether `srcDir` is on the same filesystem as `destDir` given.
  @VisibleForTesting
  static void syncAndMoveDirectory(File srcDir, File destDir, boolean sameFileStore)
      throws IOException {
    File parentDir = destDir.getParentFile();
    File movedDir = srcDir;
    if (!sameFileStore) {
      movedDir = new File(parentDir, destDir.getName() + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);
      org.apache.commons.io.FileUtils.deleteDirectory(movedDir);
      try {
        org.apache.commons.io.FileUtils.copyDirectory(srcDir, movedDir);
      } catch (IOException e) {
        // E.g. the destination ran out of space: do not leave the partial copy behind.
        org.apache.commons.io.FileUtils.deleteQuietly(movedDir);
        throw e;
      }
    }
    try {
      syncDirectoryRecursively(movedDir);
    } catch (IOException e) {
      if (movedDir != srcDir) {
        org.apache.commons.io.FileUtils.deleteQuietly(movedDir);
      }
      SyncFailedException syncFailedException = new SyncFailedException("Failed to sync directory: " + movedDir);
      syncFailedException.initCause(e);
      throw syncFailedException;
    }
    org.apache.commons.io.FileUtils.deleteDirectory(destDir);
    if (!movedDir.renameTo(destDir)) {
      throw new IOException("Failed to rename directory: " + movedDir + " to: " + destDir);
    }
    syncDirectory(parentDir);
    if (movedDir != srcDir) {
      org.apache.commons.io.FileUtils.deleteDirectory(srcDir);
    }
  }

  public static File concatAndValidateFile(File folderDir, String filename, String msg, Object... args)
      throws IllegalArgumentException, IOException {
    File filePath = new File(folderDir, filename);
    if (!filePath.getCanonicalPath().startsWith(folderDir.getCanonicalPath() + File.separator)) {
      throw new IllegalArgumentException(String.format(msg, args));
    }

    return filePath;
  }

  public static void ensureDirectoryExists(Path path)
      throws IllegalArgumentException {
    if (!Files.exists(path)) {
      try {
        Files.createDirectories(path);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  /// Returns the total size in bytes of the regular files under `dir`, or `0` if `dir` does not exist. Symbolic links
  /// are not followed.
  ///
  /// Use this for a directory that another thread may be writing to while it is measured. It walks with the `File`
  /// API, whose `listFiles()` and `length()` report a concurrently deleted entry as `null` / `0` instead of throwing,
  /// so a delete racing with the walk cannot fail the whole computation. The trade-off is that an unreadable directory
  /// is also counted as `0`. For a directory nothing else is writing to, prefer
  /// `org.apache.commons.io.FileUtils#sizeOfDirectory` so that a genuine I/O error surfaces.
  public static long sizeOfDirectory(File dir) {
    long size = 0;
    File[] files = dir.listFiles();
    if (files != null) {
      for (File file : files) {
        if (Files.isSymbolicLink(file.toPath())) {
          continue;
        }
        size += file.isDirectory() ? sizeOfDirectory(file) : file.length();
      }
    }
    return size;
  }
}
