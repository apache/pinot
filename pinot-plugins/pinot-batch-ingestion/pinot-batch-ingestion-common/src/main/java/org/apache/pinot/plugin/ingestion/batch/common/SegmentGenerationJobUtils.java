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
package org.apache.pinot.plugin.ingestion.batch.common;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.segment.generation.SegmentGenerationUtils;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.ingestion.batch.spec.SegmentNameGeneratorSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@SuppressWarnings("serial")
public class SegmentGenerationJobUtils implements Serializable {
  private SegmentGenerationJobUtils() {
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentGenerationJobUtils.class);

  // Key used to pass the serialized SegmentGenerationJobSpec through a distributed job framework
  public static final String SEGMENT_GENERATION_JOB_SPEC = "segmentGenerationJobSpec";

  // Field names in the executionFrameworkSpec/extraConfigs section shared across ingestion frameworks
  public static final String DEPENDENCY_JAR_DIR = "dependencyJarDir";
  public static final String STAGING_DIR = "stagingDir";
  /// Optional extraConfigs key controlling the number of parallel staging to deep-store copy threads.
  /// Default is [#DEFAULT_STAGING_COPY_PARALLELISM], which keeps the copy serial, so parallel moves are opt-in.
  /// Cap is [#MAX_STAGING_COPY_PARALLELISM].
  public static final String STAGING_COPY_PARALLELISM = "stagingCopyParallelism";
  public static final int DEFAULT_STAGING_COPY_PARALLELISM = 1;
  public static final int MAX_STAGING_COPY_PARALLELISM = 64;

  /// Always use local directory sequence id unless explicitly config: "use.global.directory.sequence.id".
  public static boolean useGlobalDirectorySequenceId(SegmentNameGeneratorSpec spec) {
    if (spec == null || spec.getConfigs() == null) {
      return false;
    }
    String useGlobalDirectorySequenceId =
        spec.getConfigs().get(SegmentGenerationTaskRunner.USE_GLOBAL_DIRECTORY_SEQUENCE_ID);
    if (useGlobalDirectorySequenceId == null) {
      String useLocalDirectorySequenceId =
          spec.getConfigs().get(SegmentGenerationTaskRunner.DEPRECATED_USE_LOCAL_DIRECTORY_SEQUENCE_ID);
      if (useLocalDirectorySequenceId != null) {
        return !Boolean.parseBoolean(useLocalDirectorySequenceId);
      }
    }
    return Boolean.parseBoolean(useGlobalDirectorySequenceId);
  }

  public static void createSegmentMetadataTarGz(File localSegmentDir, File localMetadataTarFile)
      throws Exception {
    List<File> metadataFiles = new ArrayList<>();
    Files.walkFileTree(localSegmentDir.toPath(), new SimpleFileVisitor<Path>() {
      @Override
      public FileVisitResult visitFile(Path file, java.nio.file.attribute.BasicFileAttributes attrs) {
        if (file.getFileName().toString().equals(V1Constants.MetadataKeys.METADATA_FILE_NAME)
            || file.getFileName().toString().equals(V1Constants.SEGMENT_CREATION_META)) {
          metadataFiles.add(file.toFile());
        }
        return FileVisitResult.CONTINUE;
      }
    });
    LOGGER.info("Tarring metadata files from: [{}] to: {}", metadataFiles, localMetadataTarFile);
    TarCompressionUtils.createCompressedTarFile(metadataFiles.toArray(new File[0]), localMetadataTarFile);
  }

  public static void moveLocalTarFileToRemote(File localMetadataTarFile, URI outputMetadataTarURI, boolean overwrite)
      throws Exception {
    LOGGER.info("Trying to move metadata tar file from: [{}] to [{}]", localMetadataTarFile, outputMetadataTarURI);
    PinotFS outputPinotFS = PinotFSFactory.create(outputMetadataTarURI.getScheme());
    if (!overwrite && outputPinotFS.exists(outputMetadataTarURI)) {
      LOGGER.warn("Not overwrite existing output metadata tar file: {}", outputPinotFS.exists(outputMetadataTarURI));
    } else {
      outputPinotFS.copyFromLocalFile(localMetadataTarFile, outputMetadataTarURI);
    }
    FileUtils.deleteQuietly(localMetadataTarFile);
  }

  /// Move all files from the <sourceDir> to the <destDir>, but don't delete existing contents of destDir.
  /// If <overwrite> is true, and the source file exists in the destination directory, then replace it, otherwise
  /// log a warning and continue. We assume that source and destination directories are on the same filesystem,
  /// so that move() can be used.
  /// Uses [#DEFAULT_STAGING_COPY_PARALLELISM] workers, so files are moved one at a time on the calling thread.
  ///
  /// The shared [PinotFS] instance must support concurrent `move` of distinct paths (true for
  /// `LocalPinotFS` and typical remote implementations).
  ///
  /// @param fs filesystem used for both source and destination
  /// @param sourceDir source directory URI
  /// @param destDir destination directory URI
  /// @param overwrite whether to overwrite existing destination files
  /// @throws IOException on listing or move failure
  /// @throws URISyntaxException on URI construction failure
  public static void moveFiles(PinotFS fs, URI sourceDir, URI destDir, boolean overwrite)
      throws IOException, URISyntaxException {
    moveFiles(fs, sourceDir, destDir, overwrite, DEFAULT_STAGING_COPY_PARALLELISM);
  }

  /// Move the contents of `sourceDir` to `destDir` using up to `parallelism` threads, preserving the relative
  /// layout under `sourceDir`.
  ///
  /// Entries come from a recursive listing of `sourceDir`, and an entry that is moved takes everything under it
  /// along. With `overwrite`, each top-level entry is moved as a whole, so a staged directory replaces the destination
  /// directory and files that an earlier run left there (for example a segment archive written with another
  /// compression codec) do not survive next to the new ones. Without `overwrite`, an entry whose destination already
  /// exists is skipped and the entries under it are considered on their own, so new files are merged into existing
  /// directories and existing files are kept. On a filesystem whose listing contains no directories, such as S3, every
  /// file is its own move either way.
  ///
  /// `parallelism` is clamped to at most [#MAX_STAGING_COPY_PARALLELISM] and to the number of entries to
  /// move, so direct callers of this overload cannot exceed the cap that
  /// [#getStagingCopyParallelism] enforces. Moves to S3 stay serial for now, see [#resolveEffectiveParallelism].
  ///
  /// With an effective parallelism of 1, entries are moved one at a time on the calling thread and the first failure
  /// is thrown right away, so the remaining entries are not moved. The interrupt status is not checked in that case.
  ///
  /// With more workers, each worker takes the next entry in path order until none is left. After the first failure
  /// the workers stop taking entries, the moves already running finish, and the failure of the first failed entry in
  /// path order is thrown with the other failures attached as suppressed exceptions. It is wrapped in an
  /// [IOException] unless it already is one or is an [Error]. A move that has started is never interrupted, because
  /// with `overwrite` it may already have deleted the old destination. If the calling thread is interrupted, the
  /// workers stop taking entries too: this method waits for the running moves, restores the interrupt status and
  /// throws an [IOException] caused by the [InterruptedException]. A caller that is already interrupted gets that
  /// exception before any worker starts.
  ///
  /// Entries that were not moved stay in `sourceDir`, which then holds the only copy of every failed replacement, and
  /// this method never returns while a worker is still inside [PinotFS#move].
  ///
  /// @param fs filesystem used for both source and destination (must be safe for concurrent move of
  ///     distinct paths)
  /// @param sourceDir source directory URI
  /// @param destDir destination directory URI
  /// @param overwrite whether to overwrite existing destination files
  /// @param parallelism number of concurrent move workers; values <= 1 run serially
  /// @throws IOException on listing or move failure
  /// @throws URISyntaxException on URI construction failure
  public static void moveFiles(PinotFS fs, URI sourceDir, URI destDir, boolean overwrite, int parallelism)
      throws IOException, URISyntaxException {
    List<MoveUnit> moveUnits = listMoveUnits(fs, sourceDir, destDir, overwrite);
    if (moveUnits.isEmpty()) {
      return;
    }
    int effectiveParallelism = resolveEffectiveParallelism(destDir, parallelism, moveUnits.size());
    LOGGER.info("Moving {} entries from [{}] to [{}] with parallelism {}", moveUnits.size(), sourceDir, destDir,
        effectiveParallelism);
    if (effectiveParallelism == 1) {
      for (MoveUnit moveUnit : moveUnits) {
        move(fs, moveUnit, overwrite);
      }
      return;
    }

    if (Thread.currentThread().isInterrupted()) {
      throw new IOException("Interrupted before moving files from " + sourceDir + " to " + destDir,
          new InterruptedException());
    }
    moveInParallel(fs, moveUnits, overwrite, effectiveParallelism, sourceDir, destDir);
  }

  private static void moveInParallel(PinotFS fs, List<MoveUnit> moveUnits, boolean overwrite, int parallelism,
      URI sourceDir, URI destDir)
      throws IOException {
    AtomicInteger nextIndex = new AtomicInteger();
    AtomicBoolean stop = new AtomicBoolean();
    ConcurrentSkipListMap<Integer, Throwable> failures = new ConcurrentSkipListMap<>();
    Runnable worker = () -> {
      while (true) {
        int index = nextIndex.getAndIncrement();
        // Checked after taking an entry, right before its move starts, so the window in which a failure or an
        // interrupt elsewhere can still be missed is as small as possible.
        if (index >= moveUnits.size() || stop.get()) {
          return;
        }
        try {
          move(fs, moveUnits.get(index), overwrite);
        } catch (Throwable t) {
          stop.set(true);
          failures.put(index, t);
        }
      }
    };
    AtomicInteger threadIndex = new AtomicInteger();
    ExecutorService executor = Executors.newFixedThreadPool(parallelism, r -> {
      Thread t = new Thread(r, "pinot-staging-copy-" + threadIndex.getAndIncrement());
      t.setDaemon(true);
      return t;
    });
    Throwable submitFailure = null;
    try {
      for (int i = 0; i < parallelism; i++) {
        executor.execute(worker);
      }
    } catch (RuntimeException | Error e) {
      // For example no native thread could be created. The workers that did start still have to finish.
      stop.set(true);
      submitFailure = e;
    }
    // An orderly shutdown: no worker is interrupted, so a move that started always finishes.
    executor.shutdown();
    InterruptedException interruption = awaitWorkers(executor, stop);

    if (submitFailure == null && interruption == null && failures.isEmpty()) {
      return;
    }
    Iterator<Throwable> moveFailures = failures.values().iterator();
    Throwable failure;
    if (submitFailure != null) {
      failure = submitFailure;
      if (interruption != null) {
        failure.addSuppressed(interruption);
      }
    } else if (interruption != null) {
      failure = new IOException("Interrupted while moving files from " + sourceDir + " to " + destDir, interruption);
    } else {
      Throwable firstFailure = moveFailures.next();
      failure = firstFailure instanceof IOException || firstFailure instanceof Error ? firstFailure
          : new IOException("Failed to move files from " + sourceDir + " to " + destDir, firstFailure);
    }
    moveFailures.forEachRemaining(failure::addSuppressed);
    Throwables.throwIfUnchecked(failure);
    throw (IOException) failure;
  }

  /// Waits until every worker has returned. An interrupt sets `stop`, so no new move starts, but the wait goes on
  /// for the moves already running, so none of them is cut short by the caller's staging cleanup or by the JVM exiting
  /// (the workers are daemon threads). Returns the first interrupt, with the interrupt status restored, or `null` if
  /// there was none.
  @Nullable
  private static InterruptedException awaitWorkers(ExecutorService executor, AtomicBoolean stop) {
    InterruptedException interruption = null;
    while (true) {
      try {
        if (executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS)) {
          break;
        }
      } catch (InterruptedException e) {
        stop.set(true);
        if (interruption == null) {
          interruption = e;
        }
      }
    }
    if (interruption != null) {
      Thread.currentThread().interrupt();
    }
    return interruption;
  }

  /// Returns how many workers move `numMoveUnits` entries to `destDir` when `requested` were asked for: at least 1,
  /// and at most [#MAX_STAGING_COPY_PARALLELISM] and `numMoveUnits`.
  ///
  /// Moves to an `s3` or `s3a` destination always get 1 worker for now. `S3PinotFS` shares one client between
  /// threads, and a 401/403 makes the failing thread replace and close that client while other threads may still
  /// have requests in flight on it. Remove this once `S3PinotFS` retires a client only after its requests finish.
  @VisibleForTesting
  static int resolveEffectiveParallelism(URI destDir, int requested, int numMoveUnits) {
    int parallelism = Math.max(1, Math.min(Math.min(requested, MAX_STAGING_COPY_PARALLELISM), numMoveUnits));
    String scheme = destDir.getScheme();
    if (parallelism > 1 && ("s3".equalsIgnoreCase(scheme) || "s3a".equalsIgnoreCase(scheme))) {
      LOGGER.warn("Moving files to [{}] with parallelism 1 instead of {}: parallel moves are disabled for S3 until "
          + "S3PinotFS can refresh its client while other requests are in flight", destDir, parallelism);
      return 1;
    }
    return parallelism;
  }

  /// Resolve staging-copy parallelism from job `executionFrameworkSpec.extraConfigs`.
  /// Missing/invalid/non-positive values fall back to [#DEFAULT_STAGING_COPY_PARALLELISM].
  /// Values above [#MAX_STAGING_COPY_PARALLELISM] are capped.
  public static int getStagingCopyParallelism(Map<String, String> extraConfigs) {
    if (extraConfigs == null) {
      return DEFAULT_STAGING_COPY_PARALLELISM;
    }
    String value = extraConfigs.get(STAGING_COPY_PARALLELISM);
    if (value == null || value.isEmpty()) {
      return DEFAULT_STAGING_COPY_PARALLELISM;
    }
    try {
      int parallelism = Integer.parseInt(value.trim());
      if (parallelism < 1) {
        LOGGER.warn("Invalid {}={}, using default {}", STAGING_COPY_PARALLELISM, value,
            DEFAULT_STAGING_COPY_PARALLELISM);
        return DEFAULT_STAGING_COPY_PARALLELISM;
      }
      if (parallelism > MAX_STAGING_COPY_PARALLELISM) {
        LOGGER.warn("Capping {}={} to max {}", STAGING_COPY_PARALLELISM, parallelism, MAX_STAGING_COPY_PARALLELISM);
        return MAX_STAGING_COPY_PARALLELISM;
      }
      return parallelism;
    } catch (NumberFormatException e) {
      LOGGER.warn("Invalid {}={}, using default {}", STAGING_COPY_PARALLELISM, value, DEFAULT_STAGING_COPY_PARALLELISM);
      return DEFAULT_STAGING_COPY_PARALLELISM;
    }
  }

  /// Lists the entries to move, sorted by path, which puts every directory before the entries under it whatever order
  /// the filesystem lists them in. An entry that is already being moved, or that is under one, is left out, because
  /// moving the outer entry takes it along.
  private static List<MoveUnit> listMoveUnits(PinotFS fs, URI sourceDir, URI destDir, boolean overwrite)
      throws IOException, URISyntaxException {
    List<URI> sourceUris = new ArrayList<>();
    for (String sourcePath : fs.listFiles(sourceDir, true)) {
      sourceUris.add(SegmentGenerationUtils.getFileURI(sourcePath, sourceDir));
    }
    sourceUris.sort((left, right) -> getNormalizedPath(left).compareTo(getNormalizedPath(right)));
    List<MoveUnit> moveUnits = new ArrayList<>();
    Set<String> movedPaths = new HashSet<>();
    for (URI sourceUri : sourceUris) {
      String sourcePath = getNormalizedPath(sourceUri);
      if (isAlreadyMoved(sourcePath, movedPaths)) {
        continue;
      }
      String sourceName = SegmentGenerationUtils.getFileName(sourceUri);
      URI destUri = SegmentGenerationUtils.getRelativeOutputPath(sourceDir, sourceUri, destDir).resolve(sourceName);
      if (!overwrite && fs.exists(destUri)) {
        // A directory is not moved as a whole here: the entries under it are checked one by one.
        LOGGER.warn("Can't overwrite existing output path: {}", destUri);
        continue;
      }
      movedPaths.add(sourcePath);
      moveUnits.add(new MoveUnit(sourceUri, destUri));
    }
    return moveUnits;
  }

  private static String getNormalizedPath(URI uri) {
    String path = uri.getPath();
    return path.length() > 1 && path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
  }

  private static boolean isAlreadyMoved(String path, Set<String> movedPaths) {
    if (movedPaths.contains(path)) {
      return true;
    }
    for (int slash = path.lastIndexOf('/'); slash > 0; slash = path.lastIndexOf('/', slash - 1)) {
      if (movedPaths.contains(path.substring(0, slash))) {
        return true;
      }
    }
    return false;
  }

  private static void move(PinotFS fs, MoveUnit moveUnit, boolean overwrite)
      throws IOException {
    // The exists() check in listMoveUnits is only a cheap short-circuit; passing the flag down lets PinotFS.move
    // reject a destination that showed up in between, which parallel moves make more likely.
    if (!fs.move(moveUnit._source, moveUnit._destination, overwrite)) {
      if (!overwrite && fs.exists(moveUnit._destination)) {
        LOGGER.warn("Can't overwrite existing output path: {}", moveUnit._destination);
        return;
      }
      throw new IOException("Failed to move " + moveUnit._source + " to " + moveUnit._destination);
    }
  }

  /// A staged file or directory and where it goes.
  private static final class MoveUnit {
    final URI _source;
    final URI _destination;

    MoveUnit(URI source, URI destination) {
      _source = source;
      _destination = destination;
    }
  }
}
