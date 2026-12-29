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
package org.apache.pinot.segment.local.indexsegment.immutable;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.column.ColumnIndexContainer;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests for the lifecycle hooks of [ImmutableSegmentImpl] and for copying its files out.
public class ImmutableSegmentImplTest {
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName("test")
      .addSingleValueDimension("intCol", DataType.INT)
      .addSingleValueDimension("stringCol", DataType.STRING)
      .build();
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName("test").build();
  private static final int NUM_ROWS = 10;

  @Test
  public void testColumnNamesKeepSchemaNamesForOpenStruct() {
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    ColumnMetadata child = mock(ColumnMetadata.class);
    when(child.isMaterializedChild()).thenReturn(true);
    when(child.getParentColumn()).thenReturn("event");
    when(metadata.getColumnMetadataFor("event$key")).thenReturn(child);
    Schema schema = new Schema();
    schema.addField(new ComplexFieldSpec("event", DataType.OPEN_STRUCT, true, Map.of()));
    schema.addField(new DimensionFieldSpec("event$key", DataType.INT, true));
    when(metadata.getSchema()).thenReturn(schema);
    when(metadata.getAllColumns()).thenReturn(schema.getColumnNames());

    ImmutableSegmentImpl segment = new ImmutableSegmentImpl(mock(SegmentDirectory.class), metadata,
        Map.of("event$key", mock(ColumnIndexContainer.class)), null);
    assertEquals(segment.getColumnNames(), Set.of("event", "event$key"));
  }

  /// The hook must reach the directory at most once per segment instance: the same segment can be registered more than
  /// once (e.g. an upsert replacement with a consistency mode other than NONE registers it through a
  /// DuoSegmentDataManager and then directly), and implementations are not required to be idempotent.
  @Test
  public void testOnSegmentAddedNotifiesDirectoryAtMostOnce()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    ImmutableSegmentImpl segment = createSegment(segmentDirectory);

    segment.onSegmentAdded();
    segment.onSegmentAdded();
    segment.onSegmentAdded();

    verify(segmentDirectory, times(1)).onSegmentAdded();
  }

  /// The hook fires after the segment is already serving, so a directory failure must not propagate out of it.
  @Test
  public void testOnSegmentAddedIsBestEffort()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    doThrow(new RuntimeException("boom")).when(segmentDirectory).onSegmentAdded();
    ImmutableSegmentImpl segment = createSegment(segmentDirectory);

    // Must not throw.
    segment.onSegmentAdded();

    verify(segmentDirectory).onSegmentAdded();
  }

  /// A failed attempt consumes the single notification: the directory was already told, and retry semantics are the
  /// implementation's business, not the caller's.
  @Test
  public void testFailedOnSegmentAddedIsNotRetried()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    doThrow(new RuntimeException("boom")).when(segmentDirectory).onSegmentAdded();
    ImmutableSegmentImpl segment = createSegment(segmentDirectory);

    segment.onSegmentAdded();
    segment.onSegmentAdded();

    verify(segmentDirectory, times(1)).onSegmentAdded();
  }

  @Test
  public void testDestroyMarksSegmentDestroyedBeforeClosingIndexes()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    ColumnIndexContainer indexContainer = mock(ColumnIndexContainer.class);
    ImmutableSegmentImpl segment = createSegment(segmentDirectory, Map.of("col", indexContainer));
    // Readers that see the flag skip the segment, so it must be set before any index is closed
    doAnswer(invocation -> {
      assertTrue(segment.isDestroyed());
      assertFalse(segment.tryAcquireReadLock());
      return null;
    }).when(indexContainer).close();

    segment.destroy();

    verify(indexContainer).close();
    verify(segmentDirectory).close();
  }

  @Test
  public void testDestroyWaitsForReadLock()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    ColumnIndexContainer indexContainer = mock(ColumnIndexContainer.class);
    ImmutableSegmentImpl segment = createSegment(segmentDirectory, Map.of("col", indexContainer));
    assertTrue(segment.tryAcquireReadLock());

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> destroyer = executor.submit(segment::destroy);
      try {
        // A reader holds the read lock: destroy must not close anything
        assertThrows(TimeoutException.class, () -> destroyer.get(500, TimeUnit.MILLISECONDS));
        assertFalse(segment.isDestroyed());
        verify(indexContainer, never()).close();
      } finally {
        // destroy() blocks in a non-interruptible write lock, so shutdownNow() cannot free it: a failed assertion
        // above would strand the executor thread without this release.
        segment.releaseReadLock();
      }
      destroyer.get(10, TimeUnit.SECONDS);
      assertTrue(segment.isDestroyed());
      assertFalse(segment.tryAcquireReadLock());
      verify(indexContainer).close();
      verify(segmentDirectory).close();
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testDestroyDoesNotWaitOnAnotherSegmentsReader()
      throws Exception {
    // The guard is per segment, so a reader pinning one segment must not hold up destroy of an unrelated one. Under
    // a lock shared across the partition this times out.
    ImmutableSegmentImpl reading = createSegment(mock(SegmentDirectory.class));
    SegmentDirectory destroyedDirectory = mock(SegmentDirectory.class);
    ImmutableSegmentImpl destroyed = createSegment(destroyedDirectory);
    assertTrue(reading.tryAcquireReadLock());

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(destroyed::destroy).get(10, TimeUnit.SECONDS);
      assertTrue(destroyed.isDestroyed());
      verify(destroyedDirectory).close();
      assertFalse(reading.isDestroyed());
    } finally {
      reading.releaseReadLock();
      executor.shutdownNow();
    }
  }

  /// The copy must be a complete segment that loads with the same data, must leave the source untouched, and must skip
  /// the incomplete mapped metadata files that a reload does not copy either.
  @Test
  public void testCopyToCopiesLoadedSegment()
      throws Exception {
    File tempDir = Files.createTempDirectory("immutable-segment-copy-to").toFile();
    try {
      File indexDir = buildSegment(tempDir);
      File incompleteMetadataFile = new File(indexDir, ".segment_metadata.123.tmp");
      assertTrue(incompleteMetadataFile.createNewFile());
      Set<String> sourceFiles = listRelativeFiles(indexDir);

      IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(TABLE_CONFIG, SCHEMA);
      ImmutableSegmentImpl segment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(indexDir, indexLoadingConfig);
      File copyDir = new File(tempDir, "copy");
      try {
        segment.copyTo(copyDir);
      } finally {
        segment.destroy();
      }

      assertEquals(listRelativeFiles(indexDir), sourceFiles);
      Set<String> expectedCopiedFiles = new HashSet<>(sourceFiles);
      expectedCopiedFiles.remove(incompleteMetadataFile.getName());
      assertEquals(listRelativeFiles(copyDir), expectedCopiedFiles);

      ImmutableSegment copy = ImmutableSegmentLoader.load(copyDir, indexLoadingConfig);
      try {
        assertEquals(copy.getSegmentMetadata().getName(), "seg");
        assertEquals(copy.getSegmentMetadata().getTotalDocs(), NUM_ROWS);
        for (int docId = 0; docId < NUM_ROWS; docId++) {
          assertEquals(copy.getValue(docId, "intCol"), docId);
          assertEquals(copy.getValue(docId, "stringCol"), "value" + docId);
        }
      } finally {
        copy.destroy();
      }
    } finally {
      FileUtils.deleteQuietly(tempDir);
    }
  }

  @Test
  public void testCopyToRejectsDestroyedSegment()
      throws Exception {
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    ImmutableSegmentImpl segment = createSegment(segmentDirectory);
    segment.destroy();

    assertThrows(IllegalStateException.class, () -> segment.copyTo(new File("unused")));
    verify(segmentDirectory, never()).copyTo(any());
  }

  /// An existing destination is rejected before copying, so a stale segment already there cannot pass for the copy.
  @Test
  public void testCopyToRejectsExistingDestination()
      throws Exception {
    File dest = Files.createTempDirectory("immutable-segment-copy-to").toFile();
    try {
      SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
      ImmutableSegmentImpl segment = createSegment(segmentDirectory);

      assertThrows(IllegalArgumentException.class, () -> segment.copyTo(dest));
      verify(segmentDirectory, never()).copyTo(any());
    } finally {
      FileUtils.deleteQuietly(dest);
    }
  }

  /// [SegmentDirectory#copyTo(File)] returns normally without copying when the segment's files are gone or copying is
  /// not supported. The copy must fail instead of returning as if it succeeded.
  @Test
  public void testCopyToFailsWhenNoSegmentIsCopied()
      throws Exception {
    File tempDir = Files.createTempDirectory("immutable-segment-copy-to").toFile();
    try {
      // Nothing copied at all.
      SegmentDirectory noOpSegmentDirectory = mock(SegmentDirectory.class);
      ImmutableSegmentImpl segment = createSegment(noOpSegmentDirectory);
      File dest = new File(tempDir, "noOp");
      assertThrows(IllegalStateException.class, () -> segment.copyTo(dest));
      verify(noOpSegmentDirectory).copyTo(dest);

      // A directory without segment metadata.
      SegmentDirectory emptySegmentDirectory = mock(SegmentDirectory.class);
      doAnswer(invocation -> {
        File copyDest = invocation.getArgument(0);
        assertTrue(copyDest.mkdirs());
        return null;
      }).when(emptySegmentDirectory).copyTo(any());
      ImmutableSegmentImpl emptySegment = createSegment(emptySegmentDirectory);
      File emptyDest = new File(tempDir, "empty");
      assertThrows(IllegalStateException.class, () -> emptySegment.copyTo(emptyDest));
      // A failed copy removes what it wrote, so the same destination can be used again
      assertFalse(emptyDest.exists());
    } finally {
      FileUtils.deleteQuietly(tempDir);
    }
  }

  /// A copy whose CRC differs from the loaded segment's is another version of the segment (e.g. one left in a backup
  /// directory), so it must be rejected and removed.
  @Test
  public void testCopyToRejectsAnotherVersionOfTheSegment()
      throws Exception {
    File tempDir = Files.createTempDirectory("immutable-segment-copy-to").toFile();
    try {
      File indexDir = buildSegment(tempDir);
      long crc = new SegmentMetadataImpl(indexDir).getCrc();
      SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
      doAnswer(invocation -> {
        FileUtils.copyDirectory(indexDir, invocation.getArgument(0));
        return null;
      }).when(segmentDirectory).copyTo(any());
      ImmutableSegmentImpl segment = createSegment(segmentDirectory);
      when(segment.getSegmentMetadata().getCrc()).thenReturn(crc + 1);
      File dest = new File(tempDir, "copy");

      assertThrows(IllegalStateException.class, () -> segment.copyTo(dest));
      assertFalse(dest.exists());
    } finally {
      FileUtils.deleteQuietly(tempDir);
    }
  }

  /// destroy() closes the segment directory, so it must wait for a copy in progress even when the caller holds no
  /// reference to the segment.
  @Test
  public void testDestroyWaitsForCopy()
      throws Exception {
    CountDownLatch copyStarted = new CountDownLatch(1);
    CountDownLatch finishCopy = new CountDownLatch(1);
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    doAnswer(invocation -> {
      copyStarted.countDown();
      assertTrue(finishCopy.await(10, TimeUnit.SECONDS));
      return null;
    }).when(segmentDirectory).copyTo(any());
    ImmutableSegmentImpl segment = createSegment(segmentDirectory);

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> copier = executor.submit(() -> {
        segment.copyTo(new File("unused"));
        return null;
      });
      assertTrue(copyStarted.await(10, TimeUnit.SECONDS));
      Future<?> destroyer = executor.submit(segment::destroy);
      try {
        assertThrows(TimeoutException.class, () -> destroyer.get(500, TimeUnit.MILLISECONDS));
        assertFalse(segment.isDestroyed());
        verify(segmentDirectory, never()).close();
      } finally {
        // destroy() blocks in a non-interruptible write lock: let the copy finish so a failed assertion above does not
        // strand the executor threads
        finishCopy.countDown();
      }
      // The mocked copy writes nothing, so the copy itself fails its check
      ExecutionException copyFailure =
          expectThrows(ExecutionException.class, () -> copier.get(10, TimeUnit.SECONDS));
      assertTrue(copyFailure.getCause() instanceof IllegalStateException);
      destroyer.get(10, TimeUnit.SECONDS);
      assertTrue(segment.isDestroyed());
      verify(segmentDirectory).close();
    } finally {
      executor.shutdownNow();
    }
  }

  /// Builds a segment named `seg` with [#NUM_ROWS] rows under `outDir`, and returns its index directory.
  private static File buildSegment(File outDir)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < NUM_ROWS; i++) {
      GenericRow row = new GenericRow();
      row.putValue("intCol", i);
      row.putValue("stringCol", "value" + i);
      rows.add(row);
    }
    SegmentGeneratorConfig generatorConfig = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    generatorConfig.setOutDir(outDir.getAbsolutePath());
    generatorConfig.setSegmentName("seg");
    new SegmentIndexCreationDriver(generatorConfig, new GenericRowRecordReader(rows)).build();
    return new File(outDir, "seg");
  }

  private static Set<String> listRelativeFiles(File dir) {
    Set<String> files = new HashSet<>();
    for (File file : FileUtils.listFiles(dir, null, true)) {
      files.add(dir.toPath().relativize(file.toPath()).toString());
    }
    return files;
  }

  private static ImmutableSegmentImpl createSegment(SegmentDirectory segmentDirectory) {
    return createSegment(segmentDirectory, Map.of());
  }

  private static ImmutableSegmentImpl createSegment(SegmentDirectory segmentDirectory,
      Map<String, ColumnIndexContainer> columnIndexContainerMap) {
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn("seg");
    for (String column : columnIndexContainerMap.keySet()) {
      ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
      when(columnMetadata.getFieldSpec()).thenReturn(mock(FieldSpec.class));
      when(segmentMetadata.getColumnMetadataFor(column)).thenReturn(columnMetadata);
    }
    return new ImmutableSegmentImpl(segmentDirectory, segmentMetadata, columnIndexContainerMap, null);
  }
}
