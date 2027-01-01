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
package org.apache.pinot.segment.local.segment.index.loader.defaultcolumn;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Collection;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Marks a local segment directory while the default column handler replaces existing derived columns in place.
///
/// The replacement publishes the new indexes of one column after another and saves the new segment metadata at the
/// end. A V3 segment also keeps the replaced entries in `columns.psf` and `index_map` until the segment writer closes.
/// If the process dies in between, the directory holds a mix that nothing local can sort out: on V1 the new values sit
/// next to the old transform provenance, and on V3 the new provenance sits next to duplicate `index_map` keys. The
/// marker is written before the first destructive step and cleared by `SegmentPreProcessor` once the segment writer
/// has closed. A directory that still has it is not trusted: preprocessing fails, so the server falls back to a fresh
/// copy from the deep store or a peer. A reload is covered by the backup it takes before preprocessing.
///
/// The marker is local to the server and is never part of an uploaded segment. Servers without this class ignore it,
/// which is the behavior before it was added.
///
/// Thread-safety: stateless, but a marker must only be written or cleared by the thread that holds the segment writer.
public final class DefaultColumnPublishMarker {
  private static final Logger LOGGER = LoggerFactory.getLogger(DefaultColumnPublishMarker.class);

  public static final String FILE_NAME = "default_columns.inprogress";
  private static final String TEMP_FILE_NAME = FILE_NAME + ".tmp";

  private DefaultColumnPublishMarker() {
  }

  /// Returns the marker file of the segment in the given index directory, next to its `metadata.properties`.
  public static File getFile(File indexDir) {
    return new File(SegmentDirectoryPaths.findSegmentDirectory(indexDir), FILE_NAME);
  }

  /// Returns whether the segment in the given index directory has an unfinished default column publish. An unknown or
  /// missing index directory, as for a segment that is not stored locally, has none.
  public static boolean exists(@Nullable File indexDir) {
    return indexDir != null && indexDir.isDirectory() && getFile(indexDir).exists();
  }

  /// Throws if the segment in the given index directory has an unfinished default column publish, so that the caller
  /// fails the load and the segment is downloaded again instead of served from a partly published directory.
  public static void checkNotPresent(@Nullable File indexDir, String segmentName) {
    if (exists(indexDir)) {
      throw new IllegalStateException(String.format(
          "Segment: %s has an unfinished default column update (found: %s). The local copy cannot be trusted and must "
              + "be downloaded again", segmentName, getFile(indexDir)));
    }
  }

  /// Durably writes the marker listing the given columns. The content is only for troubleshooting: the presence of
  /// the marker is what matters. The marker is written to a temporary file and synced, then moved into place, so that
  /// it is either complete or absent.
  static void write(File indexDir, Collection<String> columns)
      throws IOException {
    File segmentDir = SegmentDirectoryPaths.findSegmentDirectory(indexDir);
    Path temp = new File(segmentDir, TEMP_FILE_NAME).toPath();
    Path marker = new File(segmentDir, FILE_NAME).toPath();
    try {
      try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
          StandardOpenOption.TRUNCATE_EXISTING)) {
        channel.write(StandardCharsets.UTF_8.encode(String.join("\n", new TreeSet<>(columns)) + "\n"));
        channel.force(true);
      }
      try {
        Files.move(temp, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(temp, marker, StandardCopyOption.REPLACE_EXISTING);
      }
    } finally {
      Files.deleteIfExists(temp);
    }
    syncDirectory(segmentDir.toPath());
  }

  /// Removes the marker once the published columns and their metadata are complete on disk. For a V3 segment that is
  /// after the segment writer has closed and compacted `columns.psf` and `index_map`.
  public static void clear(File indexDir)
      throws IOException {
    if (Files.deleteIfExists(getFile(indexDir).toPath())) {
      LOGGER.info("Cleared the default column update marker of segment: {}", indexDir.getName());
    }
  }

  /// Syncs the directory entry of the marker. Not every platform can open a directory for syncing; a missed sync only
  /// weakens the guarantee against power loss, not against a process crash.
  private static void syncDirectory(Path dir) {
    try (FileChannel channel = FileChannel.open(dir, StandardOpenOption.READ)) {
      channel.force(true);
    } catch (IOException e) {
      LOGGER.debug("Could not sync directory: {}", dir, e);
    }
  }
}
