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

import com.google.common.util.concurrent.Uninterruptibles;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.utils.SegmentPushUtils;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.ingestion.batch.spec.PushJobSpec;
import org.apache.pinot.spi.ingestion.batch.spec.SegmentNameGeneratorSpec;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class SegmentGenerationJobUtilsTest {
  private File _tempDir;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _tempDir = new File(FileUtils.getTempDirectory(), "SegmentGenerationJobUtilsTest-" + UUID.randomUUID());
    FileUtils.forceMkdir(_tempDir);
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(_tempDir);
  }

  @Test
  public void testUseGlobalDirectorySequenceId() {
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(null));
    SegmentNameGeneratorSpec spec = new SegmentNameGeneratorSpec();
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(new HashMap<>());
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("use.global.directory.sequence.id", "false"));
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("use.global.directory.sequence.id", "FALSE"));
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("use.global.directory.sequence.id", "True"));
    assertTrue(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("local.directory.sequence.id", "true"));
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("local.directory.sequence.id", "TRUE"));
    assertFalse(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
    spec.setConfigs(Map.of("local.directory.sequence.id", "False"));
    assertTrue(SegmentGenerationJobUtils.useGlobalDirectorySequenceId(spec));
  }

  @Test
  public void testGetStagingCopyParallelism() {
    // Parallel moves are opt-in.
    assertEquals(SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM, 1);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(null),
        SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(Map.of()),
        SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(
        Map.of(SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "4")), 4);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(
            Map.of(SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "0")),
        SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(
            Map.of(SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "-1")),
        SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(
            Map.of(SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "not-a-number")),
        SegmentGenerationJobUtils.DEFAULT_STAGING_COPY_PARALLELISM);
    assertEquals(SegmentGenerationJobUtils.getStagingCopyParallelism(
        Map.of(SegmentGenerationJobUtils.STAGING_COPY_PARALLELISM, "999")), 64);
  }

  @Test
  public void testResolveEffectiveParallelism() {
    // Parallel moves stay off for S3 until S3PinotFS can refresh its client safely.
    for (String destDir : List.of("s3://bucket/output", "s3a://bucket/output", "S3://bucket/output")) {
      assertEquals(SegmentGenerationJobUtils.resolveEffectiveParallelism(URI.create(destDir), 8, 100), 1, destDir);
    }
    for (String destDir : List.of("file:/tmp/output", "hdfs://namenode/output", "gs://bucket/output")) {
      URI destDirUri = URI.create(destDir);
      assertEquals(SegmentGenerationJobUtils.resolveEffectiveParallelism(destDirUri, 8, 100), 8, destDir);
      assertEquals(SegmentGenerationJobUtils.resolveEffectiveParallelism(destDirUri, 8, 3), 3, destDir);
      assertEquals(SegmentGenerationJobUtils.resolveEffectiveParallelism(destDirUri, 1000, 100),
          SegmentGenerationJobUtils.MAX_STAGING_COPY_PARALLELISM, destDir);
      assertEquals(SegmentGenerationJobUtils.resolveEffectiveParallelism(destDirUri, 0, 100), 1, destDir);
    }
  }

  @Test
  public void testMoveFilesParallelismOnePreservesRelativeLayout()
      throws Exception {
    runMoveAndAssertLayout(1);
  }

  @Test
  public void testMoveFilesParallelismFourPreservesRelativeLayout()
      throws Exception {
    runMoveAndAssertLayout(4);
  }

  @Test
  public void testMoveFilesOverwriteFalseSkipsExisting()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);
    FileUtils.forceMkdir(destDir);
    FileUtils.writeStringToFile(new File(sourceDir, "seg.tar.gz"), "new", StandardCharsets.UTF_8);
    FileUtils.writeStringToFile(new File(destDir, "seg.tar.gz"), "old", StandardCharsets.UTF_8);

    LocalPinotFS fs = new LocalPinotFS();
    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), false, 2);

    assertEquals(FileUtils.readFileToString(new File(destDir, "seg.tar.gz"), StandardCharsets.UTF_8), "old");
    // Source left in place when destination was not overwritten
    assertTrue(new File(sourceDir, "seg.tar.gz").exists());
  }

  @Test
  public void testMoveFilesOverwriteTrueReplacesExisting()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);
    FileUtils.forceMkdir(destDir);
    FileUtils.writeStringToFile(new File(sourceDir, "seg.tar.gz"), "new", StandardCharsets.UTF_8);
    FileUtils.writeStringToFile(new File(destDir, "seg.tar.gz"), "old", StandardCharsets.UTF_8);

    LocalPinotFS fs = new LocalPinotFS();
    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 2);

    assertEquals(FileUtils.readFileToString(new File(destDir, "seg.tar.gz"), StandardCharsets.UTF_8), "new");
    assertFalse(new File(sourceDir, "seg.tar.gz").exists());
  }

  @Test
  public void testMoveFilesAggregatesConcurrentFailures()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(destDir);
    writeFile(new File(sourceDir, "ok.tar.gz"), "ok");
    for (String fileName : List.of("bad-one.tar.gz", "bad-two.tar.gz")) {
      writeFile(new File(sourceDir, fileName), "bad");
    }
    // Every move starts before any of them fails, so all three are attempted.
    CountDownLatch allMovesStarted = new CountDownLatch(3);
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        allMovesStarted.countDown();
        if (!Uninterruptibles.awaitUninterruptibly(allMovesStarted, 10, TimeUnit.SECONDS)) {
          throw new IOException("Moves did not overlap");
        }
        String fileName = new File(srcUri).getName();
        if (fileName.startsWith("bad-")) {
          throw new IOException(fileName);
        }
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    IOException failure = expectThrows(IOException.class,
        () -> SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 3));

    // The first failure in path order is thrown, and the other one is attached.
    assertEquals(failure.getMessage(), "bad-one.tar.gz");
    assertEquals(failure.getSuppressed().length, 1);
    assertEquals(failure.getSuppressed()[0].getMessage(), "bad-two.tar.gz");
    assertEquals(readFile(new File(destDir, "ok.tar.gz")), "ok");
  }

  @Test
  public void testMoveFilesStopsStartingOverwritesAfterFailure()
      throws Exception {
    assertFailureStopsLaterOverwrites(2);
  }

  @Test
  public void testMoveFilesSeriallyStopsAtFirstFailure()
      throws Exception {
    assertFailureStopsLaterOverwrites(1);
  }

  @Test
  public void testMoveFilesClampsExtremeParallelismValues()
      throws Exception {
    runMoveAndAssertLayout(0);
    runMoveAndAssertLayout(-3);
    runMoveAndAssertLayout(Integer.MAX_VALUE);
  }

  @Test
  public void testMoveFilesOverlapsMovesWithinParallelismCap()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);
    FileUtils.forceMkdir(destDir);
    int fileCount = SegmentGenerationJobUtils.MAX_STAGING_COPY_PARALLELISM + 16;
    for (int i = 0; i < fileCount; i++) {
      FileUtils.writeStringToFile(new File(sourceDir, "seg-" + i + ".tar.gz"), "c" + i, StandardCharsets.UTF_8);
    }
    AtomicInteger activeMoves = new AtomicInteger();
    AtomicInteger maxActiveMoves = new AtomicInteger();
    Set<Thread> workerThreads = ConcurrentHashMap.newKeySet();
    CountDownLatch firstTwoMoves = new CountDownLatch(2);
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        workerThreads.add(Thread.currentThread());
        int active = activeMoves.incrementAndGet();
        maxActiveMoves.accumulateAndGet(active, Math::max);
        firstTwoMoves.countDown();
        try {
          if (!Uninterruptibles.awaitUninterruptibly(firstTwoMoves, 10, TimeUnit.SECONDS)) {
            throw new IOException("Two moves did not overlap");
          }
          return super.move(srcUri, dstUri, overwrite);
        } finally {
          activeMoves.decrementAndGet();
        }
      }
    };

    // A direct caller of the overload must not be able to bypass the MAX_STAGING_COPY_PARALLELISM cap.
    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, Integer.MAX_VALUE);

    assertEquals(destDir.list().length, fileCount);
    assertTrue(maxActiveMoves.get() >= 2, "Two moves must overlap");
    assertTrue(maxActiveMoves.get() <= SegmentGenerationJobUtils.MAX_STAGING_COPY_PARALLELISM,
        "Observed " + maxActiveMoves.get() + " simultaneous moves");
    assertTrue(workerThreads.size() <= SegmentGenerationJobUtils.MAX_STAGING_COPY_PARALLELISM,
        "Used " + workerThreads.size() + " workers");
  }

  @Test
  public void testMoveFilesPassesOverwriteFlagToFileSystem()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);
    FileUtils.writeStringToFile(new File(sourceDir, "seg.tar.gz"), "new", StandardCharsets.UTF_8);
    List<Boolean> observedOverwriteFlags = new CopyOnWriteArrayList<>();
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        observedOverwriteFlags.add(overwrite);
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), false, 2);

    // The caller's flag has to reach PinotFS.move, which re-checks the destination itself.
    assertEquals(observedOverwriteFlags.size(), 1);
    assertFalse(observedOverwriteFlags.get(0));
    assertEquals(FileUtils.readFileToString(new File(destDir, "seg.tar.gz"), StandardCharsets.UTF_8), "new");
  }

  @Test
  public void testMoveFilesFalseMoveResultSkipsOnlyWhenDestinationExistsAndNoOverwrite()
      throws Exception {
    // A concurrent writer created the destination between the exists() pre-check and move().
    moveWithFalseResult(true);

    assertEquals(FileUtils.readFileToString(new File(_tempDir, "dest/seg.tar.gz"), StandardCharsets.UTF_8), "other");
    assertTrue(new File(_tempDir, "src/seg.tar.gz").exists());
  }

  @Test
  public void testMoveFilesFalseMoveResultFailsWithoutDestination()
      throws Exception {
    expectThrows(IOException.class, () -> moveWithFalseResult(false));
    assertTrue(new File(_tempDir, "src/seg.tar.gz").exists());
    assertFalse(new File(_tempDir, "dest/seg.tar.gz").exists());
  }

  @Test
  public void testMoveFilesFalseMoveResultFailsWhenOverwritePartiallyCompletes()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    File sourceFile = new File(sourceDir, "seg.tar.gz");
    File destFile = new File(destDir, "seg.tar.gz");
    FileUtils.writeStringToFile(sourceFile, "replacement", StandardCharsets.UTF_8);
    FileUtils.writeStringToFile(destFile, "old", StandardCharsets.UTF_8);
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean doMove(URI srcUri, URI dstUri)
          throws IOException {
        assertFalse(new File(dstUri).exists(), "Overwrite removed the old file before attempting the move");
        FileUtils.writeStringToFile(new File(dstUri), "partial", StandardCharsets.UTF_8);
        return false;
      }
    };

    IOException failure = expectThrows(IOException.class,
        () -> SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 1));
    assertTrue(failure.getMessage().contains("seg.tar.gz"));
    assertEquals(FileUtils.readFileToString(sourceFile, StandardCharsets.UTF_8), "replacement");
    assertEquals(FileUtils.readFileToString(destFile, StandardCharsets.UTF_8), "partial");
  }

  @Test
  public void testMoveFilesPropagatesListingFailure() {
    IOException listingFailure = new IOException("Cannot list staging directory");
    PinotFS fs = new LocalPinotFS() {
      @Override
      public String[] listFiles(URI fileUri, boolean recursive)
          throws IOException {
        throw listingFailure;
      }
    };

    assertSame(expectThrows(IOException.class,
        () -> SegmentGenerationJobUtils.moveFiles(fs, new File(_tempDir, "src").toURI(),
            new File(_tempDir, "dest").toURI(), true, 2)), listingFailure);
  }

  @Test
  public void testMoveFilesReturnsNormallyForEmptyStaging()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);

    SegmentGenerationJobUtils.moveFiles(new LocalPinotFS(), sourceDir.toURI(), destDir.toURI(), true, 2);

    assertFalse(destDir.exists());
  }

  @Test
  public void testMoveFilesMovesEmptyDirectories()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(new File(sourceDir, "empty-directory"));

    SegmentGenerationJobUtils.moveFiles(new LocalPinotFS(), sourceDir.toURI(), destDir.toURI(), true, 2);

    assertTrue(new File(destDir, "empty-directory").isDirectory());
    assertFalse(new File(sourceDir, "empty-directory").exists());
  }

  @Test
  public void testMoveFilesSeriallyReplacesRegeneratedDirectory()
      throws Exception {
    assertRerunReplacesRegeneratedDirectory(1);
  }

  @Test
  public void testMoveFilesInParallelReplacesRegeneratedDirectory()
      throws Exception {
    assertRerunReplacesRegeneratedDirectory(4);
  }

  @Test
  public void testMoveFilesWithoutOverwriteMergesIntoExistingDirectories()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    writeFile(new File(destDir, "day/seg-0.tar.gz"), "old");
    writeFile(new File(sourceDir, "day/seg-0.tar.gz"), "new");
    writeFile(new File(sourceDir, "day/seg-1.tar.gz"), "new");
    writeFile(new File(sourceDir, "new-day/seg-0.tar.gz"), "new");

    SegmentGenerationJobUtils.moveFiles(new LocalPinotFS(), sourceDir.toURI(), destDir.toURI(), false, 2);

    assertEquals(readFile(new File(destDir, "day/seg-0.tar.gz")), "old");
    assertEquals(readFile(new File(destDir, "day/seg-1.tar.gz")), "new");
    assertEquals(readFile(new File(destDir, "new-day/seg-0.tar.gz")), "new");
    // The file that was not overwritten stays in staging.
    assertTrue(new File(sourceDir, "day/seg-0.tar.gz").exists());
    assertFalse(new File(sourceDir, "day/seg-1.tar.gz").exists());
    assertFalse(new File(sourceDir, "new-day").exists());
  }

  @Test
  public void testMoveFilesWithoutDirectoryListingMovesFileByFile()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    writeRegeneratedPartitions(sourceDir, destDir);
    List<String> movedSources = new CopyOnWriteArrayList<>();
    PinotFS fs = new LocalPinotFS() {
      @Override
      public String[] listFiles(URI fileUri, boolean recursive)
          throws IOException {
        // Like S3, list objects only.
        return Arrays.stream(super.listFiles(fileUri, recursive)).filter(path -> new File(path).isFile())
            .toArray(String[]::new);
      }

      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        movedSources.add(sourceDir.toURI().relativize(srcUri).getPath());
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 2);

    // Every file is its own move, so the old archive is left next to the new one.
    assertEquals(movedSources.size(), 2);
    assertEquals(Set.copyOf(movedSources), Set.of("day-1/seg.tar.zst", "day-2/seg.tar.zst"));
    for (String partition : List.of("day-1", "day-2")) {
      assertEquals(Set.of(new File(destDir, partition).list()),
          Set.of("seg.tar.gz", "seg.metadata.tar.gz", "seg.tar.zst"));
    }
  }

  @Test
  public void testMoveFilesHandlesUnorderedListingWithDuplicates()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    writeRegeneratedPartitions(sourceDir, destDir);
    List<String> movedSources = new CopyOnWriteArrayList<>();
    PinotFS fs = new LocalPinotFS() {
      @Override
      public String[] listFiles(URI fileUri, boolean recursive)
          throws IOException {
        // Children before their directory, and every entry twice.
        List<String> listing = new ArrayList<>(Arrays.asList(super.listFiles(fileUri, recursive)));
        Collections.reverse(listing);
        listing.addAll(List.copyOf(listing));
        return listing.toArray(new String[0]);
      }

      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        movedSources.add(sourceDir.toURI().relativize(srcUri).getPath());
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 2);

    // Each partition directory is moved once, as a whole.
    assertEquals(movedSources.size(), 2);
    assertEquals(Set.copyOf(movedSources), Set.of("day-1", "day-2"));
    for (String partition : List.of("day-1", "day-2")) {
      assertEquals(Set.of(new File(destDir, partition).list()), Set.of("seg.tar.zst"));
    }
  }

  @Test
  public void testMoveFilesAlreadyInterruptedStartsNoMove()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(destDir);
    for (int i = 0; i < 8; i++) {
      writeFile(new File(sourceDir, "seg-" + i + ".tar.gz"), "c" + i);
    }
    AtomicInteger moveCalls = new AtomicInteger();
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        moveCalls.incrementAndGet();
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    Thread.currentThread().interrupt();
    IOException failure;
    try {
      failure = expectThrows(IOException.class,
          () -> SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, 4));
    } finally {
      // Thread.interrupted() also clears the flag so it cannot leak into the next test.
      assertTrue(Thread.interrupted(), "Interrupt status must be kept");
    }
    assertTrue(failure.getMessage().contains("Interrupted"), failure.getMessage());
    assertTrue(failure.getCause() instanceof InterruptedException, String.valueOf(failure.getCause()));
    assertEquals(moveCalls.get(), 0);
    assertEquals(destDir.list().length, 0);
    assertEquals(sourceDir.list().length, 8);
  }

  @Test
  public void testMoveFilesInterruptedWaitsForInFlightMoves()
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    int fileCount = 4;
    int parallelism = 2;
    for (int i = 0; i < fileCount; i++) {
      String name = "seg-" + i + ".tar.gz";
      writeFile(new File(sourceDir, name), "new");
      writeFile(new File(destDir, name), "old");
    }
    CountDownLatch movesStarted = new CountDownLatch(parallelism);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch driverReturned = new CountDownLatch(1);
    AtomicInteger movesEntered = new AtomicInteger();
    AtomicInteger interruptedWorkers = new AtomicInteger();
    AtomicBoolean oldDestinationPresent = new AtomicBoolean();
    AtomicBoolean movedAfterReturn = new AtomicBoolean();
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean doMove(URI srcUri, URI dstUri)
          throws IOException {
        // BasePinotFS has already deleted the old destination, so aborting here would lose both copies.
        if (new File(dstUri).exists()) {
          oldDestinationPresent.set(true);
        }
        movesEntered.incrementAndGet();
        movesStarted.countDown();
        try {
          if (!release.await(10, TimeUnit.SECONDS)) {
            throw new IOException("Timed out waiting for the test to release the move");
          }
        } catch (InterruptedException e) {
          // Like an HDFS or S3 client call, give up when interrupted.
          interruptedWorkers.incrementAndGet();
          throw new IOException("aborted", e);
        }
        if (driverReturned.getCount() == 0) {
          movedAfterReturn.set(true);
        }
        return super.doMove(srcUri, dstUri);
      }
    };
    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicBoolean interruptRestored = new AtomicBoolean();
    Thread driver = new Thread(() -> {
      try {
        SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, parallelism);
      } catch (Throwable t) {
        failure.set(t);
      } finally {
        interruptRestored.set(Thread.currentThread().isInterrupted());
        driverReturned.countDown();
      }
    }, "staging-copy-test-driver");
    driver.setDaemon(true);
    driver.start();

    try {
      assertTrue(movesStarted.await(5, TimeUnit.SECONDS), "Expected two in-flight overwrites");
      driver.interrupt();
      // Wait until the driver has taken the interrupt and gone back to waiting, so that it has stopped the workers
      // from taking more entries before they are released.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while ((driver.isInterrupted() || driver.getState() != Thread.State.TIMED_WAITING)
          && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      assertFalse(driver.isInterrupted(), "The driver should have handled the interrupt");
      // The runners clean up staging as soon as moveFiles returns, so it has to wait for the running moves.
      assertFalse(driverReturned.await(1, TimeUnit.SECONDS), "moveFiles must wait for in-flight overwrites");
    } finally {
      release.countDown();
      driver.join(TimeUnit.SECONDS.toMillis(5));
    }

    assertFalse(driver.isAlive(), "The driver should finish once the workers have returned");
    assertEquals(interruptedWorkers.get(), 0, "In-flight moves must not be interrupted");
    assertFalse(oldDestinationPresent.get());
    assertFalse(movedAfterReturn.get());
    assertEquals(movesEntered.get(), parallelism, "No queued move may start after the interrupt");
    assertTrue(failure.get() instanceof IOException, String.valueOf(failure.get()));
    assertTrue(failure.get().getCause() instanceof InterruptedException, String.valueOf(failure.get().getCause()));
    assertTrue(interruptRestored.get(), "Interrupt status must be restored");
    for (int i = 0; i < fileCount; i++) {
      String name = "seg-" + i + ".tar.gz";
      if (i < parallelism) {
        assertEquals(readFile(new File(destDir, name)), "new");
        assertFalse(new File(sourceDir, name).exists());
      } else {
        assertEquals(readFile(new File(destDir, name)), "old");
        assertEquals(readFile(new File(sourceDir, name)), "new");
      }
    }
  }

  /// Every move deletes the old destination and then fails, like a remote copy that breaks halfway.
  private void assertFailureStopsLaterOverwrites(int parallelism)
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    int fileCount = 6;
    for (int i = 0; i < fileCount; i++) {
      String name = "seg-" + i + ".tar.gz";
      writeFile(new File(sourceDir, name), "new");
      writeFile(new File(destDir, name), "old");
    }
    AtomicInteger doMoveCalls = new AtomicInteger();
    // Hold each worker until all of them are inside a move, so none can fail before the others have started.
    CountDownLatch allWorkersMoving = new CountDownLatch(parallelism);
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean doMove(URI srcUri, URI dstUri)
          throws IOException {
        doMoveCalls.incrementAndGet();
        allWorkersMoving.countDown();
        if (!Uninterruptibles.awaitUninterruptibly(allWorkersMoving, 10, TimeUnit.SECONDS)) {
          throw new IOException("Moves did not overlap");
        }
        throw new IOException("Failed to move " + new File(srcUri).getName());
      }
    };

    IOException failure = expectThrows(IOException.class,
        () -> SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, parallelism));

    assertEquals(doMoveCalls.get(), parallelism, "No overwrite may start after a failure");
    assertEquals(failure.getMessage(), "Failed to move seg-0.tar.gz");
    assertEquals(failure.getSuppressed().length, parallelism - 1);
    for (int i = 0; i < fileCount; i++) {
      String name = "seg-" + i + ".tar.gz";
      // Every replacement stays staged, which is the only copy left for the failed overwrites.
      assertEquals(readFile(new File(sourceDir, name)), "new");
      if (i < parallelism) {
        assertFalse(new File(destDir, name).exists(), name);
      } else {
        assertEquals(readFile(new File(destDir, name)), "old");
      }
    }
  }

  private void assertRerunReplacesRegeneratedDirectory(int parallelism)
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    writeRegeneratedPartitions(sourceDir, destDir);
    Set<Thread> movingThreads = ConcurrentHashMap.newKeySet();
    LocalPinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        movingThreads.add(Thread.currentThread());
        return super.move(srcUri, dstUri, overwrite);
      }
    };

    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, parallelism);

    // Each partition directory is one move, so with more than one worker they run on worker threads.
    assertEquals(movingThreads.contains(Thread.currentThread()), parallelism == 1);
    for (String partition : List.of("day-1", "day-2")) {
      assertEquals(Set.of(new File(destDir, partition).list()), Set.of("seg.tar.zst"));
      assertEquals(readFile(new File(destDir, partition + "/seg.tar.zst")), "new");
      assertFalse(new File(sourceDir, partition).exists());
    }
    assertEquals(readFile(new File(destDir, "other.tar.gz")), "other");
    // The push job lists the regular files under the output directory, and must find one archive per partition.
    String[] outputFiles = Arrays.stream(fs.listFiles(destDir.toURI(), true)).filter(path -> new File(path).isFile())
        .toArray(String[]::new);
    Set<String> pushedFiles = new HashSet<>();
    for (String pushedPath : SegmentPushUtils.getSegmentUriToTarPathMap(destDir.toURI(), new PushJobSpec(),
        outputFiles).values()) {
      pushedFiles.add(destDir.toURI().relativize(new File(pushedPath).toURI()).getPath());
    }
    assertEquals(pushedFiles, Set.of("day-1/seg.tar.zst", "day-2/seg.tar.zst", "other.tar.gz"));
  }

  /// An earlier run wrote gzip archives to `destDir`, and this run regenerated two partitions with zstd.
  private static void writeRegeneratedPartitions(File sourceDir, File destDir)
      throws IOException {
    for (String partition : List.of("day-1", "day-2")) {
      writeFile(new File(destDir, partition + "/seg.tar.gz"), "old");
      writeFile(new File(destDir, partition + "/seg.metadata.tar.gz"), "old");
      writeFile(new File(sourceDir, partition + "/seg.tar.zst"), "new");
    }
    writeFile(new File(destDir, "other.tar.gz"), "other");
  }

  private static void writeFile(File file, String content)
      throws IOException {
    FileUtils.writeStringToFile(file, content, StandardCharsets.UTF_8);
  }

  private static String readFile(File file)
      throws IOException {
    return FileUtils.readFileToString(file, StandardCharsets.UTF_8);
  }

  private void moveWithFalseResult(boolean destinationAppears)
      throws Exception {
    File sourceDir = new File(_tempDir, "src");
    File destDir = new File(_tempDir, "dest");
    FileUtils.forceMkdir(sourceDir);
    FileUtils.forceMkdir(destDir);
    FileUtils.writeStringToFile(new File(sourceDir, "seg.tar.gz"), "new", StandardCharsets.UTF_8);
    PinotFS fs = new LocalPinotFS() {
      @Override
      public boolean move(URI srcUri, URI dstUri, boolean overwrite)
          throws IOException {
        if (destinationAppears) {
          FileUtils.writeStringToFile(new File(dstUri), "other", StandardCharsets.UTF_8);
        }
        return false;
      }
    };

    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), false, 1);
  }

  private void runMoveAndAssertLayout(int parallelism)
      throws Exception {
    File sourceDir = new File(_tempDir, "src-" + parallelism);
    File destDir = new File(_tempDir, "dest-" + parallelism);
    FileUtils.forceMkdir(new File(sourceDir, "part-a"));
    FileUtils.forceMkdir(new File(sourceDir, "part-b/nested"));
    Set<String> expectedRelativePaths = new HashSet<>();
    for (int i = 0; i < 8; i++) {
      String relative;
      if (i < 4) {
        relative = "part-a/seg-" + i + ".tar.gz";
      } else {
        relative = "part-b/nested/seg-" + i + ".tar.gz";
      }
      FileUtils.writeStringToFile(new File(sourceDir, relative), "content-" + i, StandardCharsets.UTF_8);
      if (i < 4) {
        FileUtils.writeStringToFile(new File(destDir, relative), "old", StandardCharsets.UTF_8);
      }
      expectedRelativePaths.add(relative);
    }

    LocalPinotFS fs = new LocalPinotFS();
    SegmentGenerationJobUtils.moveFiles(fs, sourceDir.toURI(), destDir.toURI(), true, parallelism);

    for (String relative : expectedRelativePaths) {
      File destFile = new File(destDir, relative);
      assertTrue(destFile.exists(), "Missing dest file: " + relative);
      int start = relative.lastIndexOf("seg-") + 4;
      int end = relative.indexOf('.', start);
      String expectedContent = "content-" + relative.substring(start, end);
      assertEquals(FileUtils.readFileToString(destFile, StandardCharsets.UTF_8), expectedContent);
      assertFalse(new File(sourceDir, relative).exists(), "Source should be moved: " + relative);
    }
  }
}
