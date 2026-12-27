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
package org.apache.pinot.segment.local.segment.index.vector;

import java.io.File;
import java.nio.ByteOrder;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.segment.creator.impl.vector.HnswVectorIndexCreator;
import org.apache.pinot.segment.local.segment.creator.impl.vector.lucene99.HnswVectorIndexCombined;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.reader.VectorIndexReader;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.expectThrows;


public class VectorIndexTypeTest {

  @Test
  public void testReaderFactoryReturnsNullWhenConfiguredBackendArtifactIsMissing()
      throws Exception {
    File indexDir = new File(FileUtils.getTempDirectory(), "vector-index-type-test-" + System.nanoTime());
    FileUtils.deleteQuietly(indexDir);
    try {
      Assert.assertTrue(indexDir.mkdirs());
      FileUtils.touch(new File(indexDir, "embedding" + V1Constants.Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION));

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      Mockito.when(segmentDirectory.getPath()).thenReturn(indexDir.toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      VectorIndexConfig vectorIndexConfig = new VectorIndexConfig(false, "IVF_PQ", 4, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN,
          Map.of("nlist", "2", "pqM", "2", "pqNbits", "4", "trainSampleSize", "8"));
      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), vectorIndexConfig).build();

      Assert.assertNull(StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata));
    } finally {
      FileUtils.deleteQuietly(indexDir);
    }
  }

  @Test
  public void testReaderFactoryReturnsNullWhenVectorIndexIsDisabled()
      throws Exception {
    File indexDir = new File(FileUtils.getTempDirectory(), "vector-index-type-disabled-test-" + System.nanoTime());
    FileUtils.deleteQuietly(indexDir);
    try {
      Assert.assertTrue(indexDir.mkdirs());
      FileUtils.touch(new File(indexDir, "embedding" + V1Constants.Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION));

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      Mockito.when(segmentDirectory.getPath()).thenReturn(indexDir.toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), VectorIndexConfig.DISABLED).build();

      Assert.assertNull(StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata));
    } finally {
      FileUtils.deleteQuietly(indexDir);
    }
  }

  /// Regression: with `storeInSegmentFile=true` but no consolidated entry in columns.psf (e.g.
  /// a legacy sidecar that the handler has not yet absorbed), the IVF reader factory must fall back
  /// to the on-disk sidecar and return a usable reader — mirroring the HNSW fallback — rather than
  /// returning null and silently disabling the index (forcing an exact scan).
  @Test
  public void testReaderFactoryFallsBackToSidecarWhenStoreInSegmentFileButNoConsolidatedEntry()
      throws Exception {
    File indexDir = new File(FileUtils.getTempDirectory(), "vector-index-type-fallback-test-" + System.nanoTime());
    FileUtils.deleteQuietly(indexDir);
    try {
      Assert.assertTrue(indexDir.mkdirs());
      int dimension = 4;
      // Build a real IVF_FLAT sidecar at embedding.vector.ivfflat.index in the segment dir.
      Map<String, String> creatorProps = new HashMap<>();
      creatorProps.put("vectorIndexType", "IVF_FLAT");
      creatorProps.put("vectorDimension", String.valueOf(dimension));
      creatorProps.put("vectorDistanceFunction", "EUCLIDEAN");
      creatorProps.put("nlist", "2");
      creatorProps.put("trainingSeed", "42");
      VectorIndexConfig creatorConfig = new VectorIndexConfig(false, "IVF_FLAT", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, creatorProps);
      try (IvfFlatVectorIndexCreator creator = new IvfFlatVectorIndexCreator("embedding", indexDir, creatorConfig)) {
        for (int i = 0; i < 8; i++) {
          creator.add(new float[] {i, i + 1, i + 2, i + 3});
        }
        creator.seal();
      }
      Assert.assertTrue(
          new File(indexDir, "embedding" + V1Constants.Indexes.VECTOR_IVF_FLAT_INDEX_FILE_EXTENSION).exists(),
          "test setup: IVF_FLAT sidecar must exist");

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      Mockito.when(segmentDirectory.getPath()).thenReturn(indexDir.toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);
      // No consolidated typed entry yet: getConsolidatedVectorEntry sees the store's "absent" signal
      // and returns null, which must trigger the sidecar fallback (not a null reader).
      Mockito.when(segmentReader.getIndexFor("embedding", StandardIndexes.vector()))
          .thenThrow(new RuntimeException("Could not find index for column: embedding, type: vector"));

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      Map<String, String> props = new HashMap<>(creatorProps);
      props.put(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "true");
      VectorIndexConfig storeInSegmentFileConfig = new VectorIndexConfig(false, "IVF_FLAT", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, props);
      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), storeInSegmentFileConfig).build();

      VectorIndexReader reader = StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata);
      Assert.assertNotNull(reader, "IVF reader must fall back to the on-disk sidecar, not return null");
      // The reader owns the sidecar mmap (ownsBuffer=true) and must close without error.
      reader.close();
    } finally {
      FileUtils.deleteQuietly(indexDir);
    }
  }

  /// Rolling-upgrade safety: with `storeInSegmentFile=true` and the legacy HNSW Lucene
  /// directory still on disk (a not-yet-migrated V3 segment, or a V1/V2 segment backed by
  /// `FilePerIndexDirectory`), the reader factory must use the directory directly WITHOUT
  /// probing the consolidated entry. On `FilePerIndexDirectory` the probe resolves the
  /// directory itself and fails to map it (`IllegalArgumentException: ... must be a regular file`), which used to kill
  /// the segment load before the legacy fallback could run.
  @Test
  public void testReaderFactoryUsesLegacyHnswDirectoryWithoutProbingConsolidatedEntry()
      throws Exception {
    File indexDir = new File(FileUtils.getTempDirectory(), "vector-index-type-hnsw-legacy-" + System.nanoTime());
    FileUtils.deleteQuietly(indexDir);
    try {
      Assert.assertTrue(indexDir.mkdirs());
      int dimension = 4;
      int numDocs = 8;
      // Build a real legacy HNSW index (storeInSegmentFile=false => Lucene directory on disk).
      Map<String, String> creatorProps = new HashMap<>();
      creatorProps.put("commit", "true");
      creatorProps.put("useCompoundFile", "false");
      VectorIndexConfig creatorConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, creatorProps);
      try (HnswVectorIndexCreator creator = new HnswVectorIndexCreator("embedding", indexDir, creatorConfig)) {
        for (int i = 0; i < numDocs; i++) {
          creator.add(new float[] {i, i + 1, i + 2, i + 3});
        }
        creator.seal();
      }
      File hnswDir = new File(indexDir, "embedding" + V1Constants.Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION);
      Assert.assertTrue(hnswDir.isDirectory(), "test setup: legacy HNSW Lucene directory must exist");

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      Mockito.when(segmentDirectory.getPath()).thenReturn(indexDir.toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);
      // Mirror FilePerIndexDirectory on a V1/V2 segment: getIndexFor resolves the Lucene DIRECTORY
      // and mapForReads rejects it. If the factory probes the consolidated entry, this propagates
      // and fails the load — the legacy-directory-first gate must prevent the call entirely.
      Mockito.when(segmentReader.getIndexFor("embedding", StandardIndexes.vector()))
          .thenThrow(new IllegalArgumentException("File: " + hnswDir + " must be a regular file"));

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getTotalDocs()).thenReturn(numDocs);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      Map<String, String> readerProps = new HashMap<>(creatorProps);
      readerProps.put(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "true");
      VectorIndexConfig readerConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, readerProps);
      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), readerConfig).build();

      VectorIndexReader reader = StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata);
      Assert.assertNotNull(reader, "legacy HNSW directory must be readable with storeInSegmentFile=true");
      reader.close();
      // The consolidated-entry probe must never have run while the legacy directory exists.
      Mockito.verify(segmentReader, Mockito.never()).getIndexFor("embedding", StandardIndexes.vector());
    } finally {
      FileUtils.deleteQuietly(indexDir);
    }
  }

  /// V3-layout sibling of the legacy-directory-first test: a not-yet-migrated V3 segment keeps its
  /// Lucene directory under the `v3/` subdirectory. The gate's lookup
  /// (`SegmentDirectoryPaths.findVectorIndexIndexFile`) must find it there and skip the
  /// consolidated-entry probe the same way.
  @Test
  public void testReaderFactoryUsesLegacyHnswDirectoryInV3LayoutWithoutProbing()
      throws Exception {
    File indexDir = new File(FileUtils.getTempDirectory(), "vector-index-type-hnsw-v3-legacy-" + System.nanoTime());
    FileUtils.deleteQuietly(indexDir);
    try {
      File v3Dir = new File(indexDir, SegmentDirectoryPaths.V3_SUBDIRECTORY_NAME);
      Assert.assertTrue(v3Dir.mkdirs());
      int dimension = 4;
      int numDocs = 8;
      Map<String, String> creatorProps = new HashMap<>();
      creatorProps.put("commit", "true");
      creatorProps.put("useCompoundFile", "false");
      VectorIndexConfig creatorConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, creatorProps);
      try (HnswVectorIndexCreator creator = new HnswVectorIndexCreator("embedding", v3Dir, creatorConfig)) {
        for (int i = 0; i < numDocs; i++) {
          creator.add(new float[] {i, i + 1, i + 2, i + 3});
        }
        creator.seal();
      }
      Assert.assertTrue(
          new File(v3Dir, "embedding" + V1Constants.Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION).isDirectory(),
          "test setup: legacy HNSW directory must exist under v3/");

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      Mockito.when(segmentDirectory.getPath()).thenReturn(indexDir.toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getTotalDocs()).thenReturn(numDocs);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      Map<String, String> readerProps = new HashMap<>(creatorProps);
      readerProps.put(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "true");
      VectorIndexConfig readerConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, readerProps);
      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), readerConfig).build();

      VectorIndexReader reader = StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata);
      Assert.assertNotNull(reader, "v3-layout legacy HNSW directory must be readable with storeInSegmentFile=true");
      reader.close();
      Mockito.verify(segmentReader, Mockito.never()).getIndexFor("embedding", StandardIndexes.vector());
    } finally {
      FileUtils.deleteQuietly(indexDir);
    }
  }

  /// Regression: when the segment directory path is not a local filesystem directory (e.g. a
  /// `SegmentDirectory` backed by remote storage), the legacy-directory probe must be skipped
  /// — `SegmentDirectoryPaths.findFormatFile` rejects non-directory paths with
  /// `IllegalArgumentException`, which used to fail the whole segment load. The factory must
  /// go straight to the consolidated columns.psf entry and return a working reader.
  @Test
  public void testReaderFactoryLoadsConsolidatedHnswWhenSegmentDirectoryIsNotLocal()
      throws Exception {
    File buildDir = new File(FileUtils.getTempDirectory(), "vector-index-type-nonlocal-" + System.nanoTime());
    FileUtils.deleteQuietly(buildDir);
    PinotDataBuffer buffer = null;
    try {
      Assert.assertTrue(buildDir.mkdirs());
      int dimension = 4;
      int numDocs = 8;
      // Build a legacy HNSW directory, then pack it into a combined buffer standing in for the
      // consolidated columns.psf entry.
      Map<String, String> creatorProps = new HashMap<>();
      creatorProps.put("commit", "true");
      creatorProps.put("useCompoundFile", "false");
      VectorIndexConfig creatorConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, creatorProps);
      try (HnswVectorIndexCreator creator = new HnswVectorIndexCreator("embedding", buildDir, creatorConfig)) {
        for (int i = 0; i < numDocs; i++) {
          creator.add(new float[] {i, i + 1, i + 2, i + 3});
        }
        creator.seal();
      }
      File hnswDir = new File(buildDir, "embedding" + V1Constants.Indexes.VECTOR_V912_HNSW_INDEX_FILE_EXTENSION);
      File combinedFile =
          new File(buildDir, "embedding" + V1Constants.Indexes.VECTOR_HNSW_COMBINED_INDEX_FILE_EXTENSION);
      HnswVectorIndexCombined.combineHnswIndexFiles(hnswDir, combinedFile.getAbsolutePath(), null, null);
      // BIG_ENDIAN mirrors how columns.psf entries are mapped in production.
      buffer = PinotDataBuffer.mapFile(combinedFile, /* readOnly */ true, 0, combinedFile.length(),
          ByteOrder.BIG_ENDIAN, "vector-index-type-nonlocal-test");

      SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
      SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
      // A path that exists nowhere on the local filesystem, as getPath() yields for remote-backed
      // segment directories.
      Mockito.when(segmentDirectory.getPath())
          .thenReturn(new File("/segments/vectorTest/nonexistent-" + System.nanoTime()).toPath());
      Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
      Mockito.when(segmentReader.getIndexFor("embedding", StandardIndexes.vector())).thenReturn(buffer);

      ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
      Mockito.when(metadata.getColumnName()).thenReturn("embedding");
      Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
      Mockito.when(metadata.getTotalDocs()).thenReturn(numDocs);
      Mockito.when(metadata.getFieldSpec())
          .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

      Map<String, String> readerProps = new HashMap<>(creatorProps);
      readerProps.put(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "true");
      VectorIndexConfig readerConfig = new VectorIndexConfig(false, "HNSW", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, readerProps);
      FieldIndexConfigs fieldIndexConfigs =
          new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), readerConfig).build();

      VectorIndexReader reader = StandardIndexes.vector().getReaderFactory()
          .createIndexReader(segmentReader, fieldIndexConfigs, metadata);
      Assert.assertNotNull(reader,
          "consolidated HNSW entry must load when the segment directory is not a local path");
      // The buffer is owned by the segment directory; closing the reader must not close it.
      reader.close();
    } finally {
      if (buffer != null) {
        buffer.close();
      }
      FileUtils.deleteQuietly(buildDir);
    }
  }

  @DataProvider
  public Object[][] otherBackends() {
    return new Object[][]{{"IVF_PQ"}, {"HNSW"}};
  }

  /// A read-only load with a changed config (`RefreshSegmentTask` opens the old segment with the new table config) can
  /// find only the old backend's consolidated entry: an IVF_FLAT payload under an IVF_PQ or HNSW config with
  /// `storeInSegmentFile=false`. The reader factory must not build a reader on it (the reader fails on the magic); it
  /// returns none, so the refresh can rebuild the index.
  @Test(dataProvider = "otherBackends")
  public void testReaderFactorySkipsConsolidatedEntryOfAnotherBackend(String configuredBackend)
      throws Exception {
    File tempDir = new File(FileUtils.getTempDirectory(), "vector-index-type-backend-mismatch-" + System.nanoTime());
    File payloadDir = new File(tempDir, "payload");
    File segmentDir = new File(tempDir, "segment");
    try {
      Assert.assertTrue(payloadDir.mkdirs());
      Assert.assertTrue(segmentDir.mkdirs());
      int dimension = 4;
      Map<String, String> creatorProps = new HashMap<>();
      creatorProps.put("vectorIndexType", "IVF_FLAT");
      creatorProps.put("vectorDimension", String.valueOf(dimension));
      creatorProps.put("vectorDistanceFunction", "EUCLIDEAN");
      creatorProps.put("nlist", "2");
      creatorProps.put("trainingSeed", "42");
      VectorIndexConfig creatorConfig = new VectorIndexConfig(false, "IVF_FLAT", dimension, 1,
          VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, creatorProps);
      try (IvfFlatVectorIndexCreator creator = new IvfFlatVectorIndexCreator("embedding", payloadDir, creatorConfig)) {
        for (int i = 0; i < 8; i++) {
          creator.add(new float[]{i, i + 1, i + 2, i + 3});
        }
        creator.seal();
      }
      File ivfFlatPayload =
          new File(payloadDir, "embedding" + V1Constants.Indexes.VECTOR_IVF_FLAT_INDEX_FILE_EXTENSION);
      Assert.assertTrue(ivfFlatPayload.exists(), "test setup: IVF_FLAT payload must exist");

      try (PinotDataBuffer consolidatedEntry = PinotDataBuffer.mapReadOnlyBigEndianFile(ivfFlatPayload)) {
        // The segment's only vector artifact is the IVF_FLAT entry in columns.psf; no sidecar of the configured
        // backend exists.
        SegmentDirectory segmentDirectory = Mockito.mock(SegmentDirectory.class);
        SegmentDirectory.Reader segmentReader = Mockito.mock(SegmentDirectory.Reader.class);
        Mockito.when(segmentDirectory.getPath()).thenReturn(segmentDir.toPath());
        Mockito.when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);
        Mockito.when(segmentReader.hasIndexFor("embedding", StandardIndexes.vector())).thenReturn(true);
        Mockito.when(segmentReader.getIndexFor("embedding", StandardIndexes.vector())).thenReturn(consolidatedEntry);

        ColumnMetadata metadata = Mockito.mock(ColumnMetadata.class);
        Mockito.when(metadata.getColumnName()).thenReturn("embedding");
        Mockito.when(metadata.getDataType()).thenReturn(FieldSpec.DataType.FLOAT);
        Mockito.when(metadata.getTotalDocs()).thenReturn(8);
        Mockito.when(metadata.getFieldSpec())
            .thenReturn(new DimensionFieldSpec("embedding", FieldSpec.DataType.FLOAT, false));

        Map<String, String> props = new HashMap<>();
        props.put("nlist", "2");
        props.put(VectorIndexConfig.STORE_IN_SEGMENT_FILE, "false");
        VectorIndexConfig newConfig = new VectorIndexConfig(false, configuredBackend, dimension, 1,
            VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, props);
        FieldIndexConfigs fieldIndexConfigs =
            new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), newConfig).build();

        Assert.assertNull(StandardIndexes.vector().getReaderFactory()
            .createIndexReader(segmentReader, fieldIndexConfigs, metadata));
      }
    } finally {
      FileUtils.deleteQuietly(tempDir);
    }
  }

  @DataProvider
  public Object[][] invalidConsolidatedHeaders() {
    return new Object[][]{{"HNSW", true, 16}, {"HNSW", false, 1}, {"IVF_FLAT", true, 16}, {"IVF_FLAT", false, 1}};
  }

  @Test(dataProvider = "invalidConsolidatedHeaders")
  public void testReaderFactoryRejectsInvalidConsolidatedHeader(String backend, boolean storeInSegmentFile,
      int headerSize)
      throws Exception {
    File segmentPath = new File(FileUtils.getTempDirectory(), "vector-index-type-corrupt-" + System.nanoTime());
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    SegmentDirectory.Reader segmentReader = mock(SegmentDirectory.Reader.class);
    when(segmentDirectory.getPath()).thenReturn(segmentPath.toPath());
    when(segmentReader.toSegmentDirectory()).thenReturn(segmentDirectory);

    ColumnMetadata metadata = mock(ColumnMetadata.class);
    when(metadata.getColumnName()).thenReturn("embedding");
    when(metadata.getDataType()).thenReturn(DataType.FLOAT);
    when(metadata.getFieldSpec()).thenReturn(new DimensionFieldSpec("embedding", DataType.FLOAT, false));

    VectorIndexConfig config = new VectorIndexConfig(false, backend, 4, 1,
        VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN,
        Map.of(VectorIndexConfig.STORE_IN_SEGMENT_FILE, Boolean.toString(storeInSegmentFile)));
    FieldIndexConfigs fieldIndexConfigs =
        new FieldIndexConfigs.Builder().add(StandardIndexes.vector(), config).build();

    try (PinotDataBuffer buffer =
        PinotDataBuffer.allocateDirect(headerSize, ByteOrder.BIG_ENDIAN, "invalid-vector-header")) {
      buffer.readFrom(0, new byte[headerSize]);
      when(segmentReader.getIndexFor("embedding", StandardIndexes.vector())).thenReturn(buffer);
      expectThrows(RuntimeException.class,
          () -> StandardIndexes.vector().getReaderFactory().createIndexReader(segmentReader, fieldIndexConfigs,
              metadata));
    }
  }
}
