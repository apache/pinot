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
package org.apache.pinot.segment.local.segment.index.loader;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.defaultcolumn.DefaultColumnPublishMarker;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.store.SegmentLocalFSDirectory;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.index.startree.StarTreeV2;
import org.apache.pinot.segment.spi.index.startree.StarTreeV2Metadata;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoader;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Reload must rebuild star-trees when an UPDATE_*_TRANSFORM_FUNCTION changes values of a star-tree column, remove
/// stale trees when dynamic creation is disabled, and leave legacy columns without provenance untouched.
public class DerivedColumnStarTreeReloadTest {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), DerivedColumnStarTreeReloadTest.class.getSimpleName());
  private static final String TABLE = "testTable";
  private static final String SEGMENT = "testSegment";
  private static final String DIM = "dim";
  private static final String SRC = "src";
  private static final String DERIVED = "derived";
  private static final String ORIGINAL_TRANSFORM = "plus(src, 1)";
  private static final String UPDATED_TRANSFORM = "plus(src, 2)";
  private static final String SUM_DERIVED = "sum__derived";

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  @AfterClass
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  @Test
  public void testStarTreeRebuiltWhenDerivedTransformChanges()
      throws Exception {
    File indexDir = buildBaseSegment("updateValues");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);

    ColumnMetadata derivedAfterAdd = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED);
    assertEquals(derivedAfterAdd.getTransformFunction(), ORIGINAL_TRANSFORM);
    assertEquals(derivedAfterAdd.getMinValue(), 11);
    assertEquals(derivedAfterAdd.getMaxValue(), 31);
    assertEquals(readStarTreeGrandTotal(indexDir), 63L);

    preprocess(indexDir, tableConfig(UPDATED_TRANSFORM, true), schema);

    ColumnMetadata derivedAfterUpdate = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED);
    assertEquals(derivedAfterUpdate.getTransformFunction(), UPDATED_TRANSFORM);
    assertEquals(derivedAfterUpdate.getTransformFunctionProvenanceVersion(), 1);
    assertEquals(derivedAfterUpdate.getMinValue(), 12);
    assertEquals(derivedAfterUpdate.getMaxValue(), 32);
    assertEquals(readStarTreeGrandTotal(indexDir), 66L);
  }

  @Test
  public void testStarTreeNotRebuiltForLegacyColumnWithoutProvenance()
      throws Exception {
    File indexDir = buildBaseSegment("backfillNoRebuild");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);
    long sumBeforeReload = readStarTreeGrandTotal(indexDir);
    byte[] starTreeBefore = FileUtils.readFileToByteArray(findStarTreeIndex(indexDir));

    removeTransformFunctionFromMetadata(indexDir, DERIVED);
    processLegacySegment(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);

    ColumnMetadata legacy = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED);
    assertNull(legacy.getTransformFunction());
    assertEquals(legacy.getTransformFunctionProvenanceVersion(), ColumnMetadata.UNAVAILABLE);
    assertEquals(legacy.getMinValue(), 11);
    assertEquals(legacy.getMaxValue(), 31);
    assertEquals(readStarTreeGrandTotal(indexDir), sumBeforeReload);
    assertEquals(FileUtils.readFileToByteArray(findStarTreeIndex(indexDir)), starTreeBefore);
  }

  @Test
  public void testStaleStarTreeRemovedWhenDynamicCreationIsDisabled()
      throws Exception {
    File indexDir = buildBaseSegment("disabledDynamicCreation");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);
    assertEquals(readStarTreeGrandTotal(indexDir), 63L);

    preprocess(indexDir, tableConfig(UPDATED_TRANSFORM, false), schema);

    ColumnMetadata derived = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED);
    assertEquals(derived.getTransformFunction(), UPDATED_TRANSFORM);
    assertEquals(derived.getMinValue(), 12);
    assertEquals(derived.getMaxValue(), 32);
    File v3 = new File(indexDir, "v3");
    assertFalse(new File(indexDir, "star_tree_index").exists());
    assertFalse(new File(v3, "star_tree_index").exists());
    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, ReadMode.mmap);
    try {
      assertTrue(segment.getStarTrees() == null || segment.getStarTrees().isEmpty());
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testToleratedBuildFailurePreservesTheExistingStarTree()
      throws Exception {
    File indexDir = buildBaseSegment("failureBeforeRewrite");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);
    byte[] originalTree = FileUtils.readFileToByteArray(findStarTreeIndex(indexDir));

    preprocess(indexDir, tableConfig("concat('invalid', src)", false), schema);
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED).getTransformFunction(),
        ORIGINAL_TRANSFORM);
    assertEquals(FileUtils.readFileToByteArray(findStarTreeIndex(indexDir)), originalTree);
    assertEquals(readStarTreeGrandTotal(indexDir), 63L);

    preprocess(indexDir, tableConfig(UPDATED_TRANSFORM, true), schema);
    assertEquals(readStarTreeGrandTotal(indexDir), 66L);
  }

  /// A failure between the column rewrite and the star-tree rebuild, like a crash there, must not leave a tree over the
  /// old values: the tree is deleted before the rewrite, so the next load builds it from the new ones.
  @Test
  public void testStarTreeRebuiltAfterFailureFollowingColumnRewrite()
      throws Exception {
    File indexDir = buildBaseSegment("failureAfterRewrite");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);
    assertEquals(readStarTreeGrandTotal(indexDir), 63L);

    // A second star-tree over a column the segment does not have fails the star-tree build, which runs after the
    // column rewrite. The preprocessor logs and skips a failed star-tree build instead of failing the load, so
    // process() completes with the column rewritten and no tree over the old values.
    TableConfig failingConfig = tableConfig(UPDATED_TRANSFORM, true);
    List<StarTreeIndexConfig> starTreeConfigs =
        new ArrayList<>(failingConfig.getIndexingConfig().getStarTreeIndexConfigs());
    starTreeConfigs.add(new StarTreeIndexConfig(List.of("missingColumn"), null, List.of("COUNT__*"), null, 1000));
    failingConfig.getIndexingConfig().setStarTreeIndexConfigs(starTreeConfigs);
    preprocess(indexDir, failingConfig, schema);
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED).getTransformFunction(),
        UPDATED_TRANSFORM);
    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, ReadMode.mmap);
    try {
      assertTrue(segment.getStarTrees() == null || segment.getStarTrees().isEmpty());
    } finally {
      segment.destroy();
    }

    preprocess(indexDir, tableConfig(UPDATED_TRANSFORM, true), schema);
    assertEquals(readStarTreeGrandTotal(indexDir), 66L);
  }

  /// On a first load (restart or download) there is no reload backup. A failure while publishing the replacement column
  /// fails the load so the directory is not served, and still leaves no star-tree over the old values because the tree
  /// is removed on disk before any column is replaced. The partly published directory is marked, so a retry refuses it
  /// and the server downloads a fresh copy instead.
  @Test
  public void testFirstLoadFailureAfterInvalidationLeavesNoStaleIndex()
      throws Exception {
    File indexDir = buildBaseSegment("firstLoadFailure");
    Schema schema = schemaWithDerived();
    preprocess(indexDir, tableConfig(ORIGINAL_TRANSFORM, true), schema);
    assertEquals(readStarTreeGrandTotal(indexDir), 63L);

    // Fail while publishing the staged forward index of the derived column, after the star-tree was invalidated.
    IOException publishFailure = new IOException("Injected failure publishing the replacement forward index");
    SegmentDirectoryLoader realLoader = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader();
    SegmentDirectoryLoader failingLoader = (uri, context) -> {
      SegmentDirectory directory = spy(realLoader.load(uri, context));
      doAnswer(invocation -> {
        SegmentDirectory.Writer writer = spy((SegmentDirectory.Writer) invocation.callRealMethod());
        doThrow(publishFailure).when(writer).newIndexFor(eq(DERIVED), eq(StandardIndexes.forward()), anyLong());
        return writer;
      }).when(directory).createWriter();
      return directory;
    };
    IndexLoadingConfig updatedConfig = new IndexLoadingConfig(tableConfig(UPDATED_TRANSFORM, true), schema);
    try (MockedStatic<SegmentDirectoryLoaderRegistry> registry =
        mockStatic(SegmentDirectoryLoaderRegistry.class, CALLS_REAL_METHODS)) {
      registry.when(SegmentDirectoryLoaderRegistry::getDefaultSegmentDirectoryLoader).thenReturn(failingLoader);
      assertSame(expectThrows(IOException.class, () -> ImmutableSegmentLoader.load(indexDir, updatedConfig)),
          publishFailure);
    }

    assertFalse(new File(indexDir, "star_tree_index").exists());
    assertFalse(new File(new File(indexDir, "v3"), "star_tree_index").exists());
    List<StarTreeV2Metadata> starTreeMetadata = new SegmentMetadataImpl(indexDir).getStarTreeV2MetadataList();
    assertTrue(starTreeMetadata == null || starTreeMetadata.isEmpty());
    // The staging directory is cleaned up as well.
    File[] stagingDirs = indexDir.listFiles((dir, name) -> name.startsWith("default-column-"));
    assertNotNull(stagingDirs);
    assertEquals(stagingDirs.length, 0);

    // The partly published directory is not reused on a retry.
    assertTrue(DefaultColumnPublishMarker.exists(indexDir));
    expectThrows(IllegalStateException.class, () -> preprocess(indexDir, tableConfig(UPDATED_TRANSFORM, true), schema));
  }

  private static File buildBaseSegment(String dirName)
      throws Exception {
    File outDir = new File(TEMP_DIR, dirName);
    FileUtils.deleteQuietly(outDir);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE)
        .addSingleValueDimension(DIM, DataType.STRING)
        .addMetric(SRC, DataType.INT)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE).build();
    List<GenericRow> rows = new ArrayList<>();
    rows.add(row("A", 10));
    rows.add(row("A", 20));
    rows.add(row("B", 30));
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(outDir.getAbsolutePath());
    config.setSegmentName(SEGMENT);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return new File(outDir, SEGMENT);
  }

  private static GenericRow row(String dim, int src) {
    GenericRow row = new GenericRow();
    row.putValue(DIM, dim);
    row.putValue(SRC, src);
    return row;
  }

  private static Schema schemaWithDerived() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE)
        .addSingleValueDimension(DIM, DataType.STRING)
        .addMetric(SRC, DataType.INT)
        .addMetric(DERIVED, DataType.INT)
        .build();
  }

  private static TableConfig tableConfig(String transformFunction, boolean withStarTree) {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig(DERIVED, transformFunction)));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE)
        .setIngestionConfig(ingestionConfig)
        .build();
    if (withStarTree) {
      tableConfig.getIndexingConfig().setEnableDynamicStarTreeCreation(true);
      tableConfig.getIndexingConfig().setStarTreeIndexConfigs(List.of(
          new StarTreeIndexConfig(List.of(DIM), null, List.of("SUM__" + DERIVED), null, 1000)));
    }
    return tableConfig;
  }

  private static void preprocess(File indexDir, TableConfig tableConfig, Schema schema)
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
        SegmentPreProcessor processor = new SegmentPreProcessor(segmentDirectory,
            new IndexLoadingConfig(tableConfig, schema))) {
      assertTrue(processor.needProcess());
      processor.process();
    }
  }

  private static void processLegacySegment(File indexDir, TableConfig tableConfig, Schema schema)
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
        SegmentPreProcessor processor = new SegmentPreProcessor(segmentDirectory,
            new IndexLoadingConfig(tableConfig, schema))) {
      assertFalse(processor.needProcess());
      processor.process();
    }
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static long readStarTreeGrandTotal(File indexDir)
      throws Exception {
    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, ReadMode.mmap);
    try {
      List<StarTreeV2> starTrees = segment.getStarTrees();
      assertNotNull(starTrees);
      assertEquals(starTrees.size(), 1);
      StarTreeV2 tree = starTrees.get(0);
      ForwardIndexReader aggReader = tree.getDataSource(SUM_DERIVED).getForwardIndex();
      int aggDocId = tree.getStarTree().getRoot().getAggregatedDocId();
      try (ForwardIndexReaderContext aggCtx = aggReader.createContext()) {
        return Math.round(aggReader.getDouble(aggDocId, aggCtx));
      }
    } finally {
      segment.destroy();
    }
  }

  private static File findStarTreeIndex(File indexDir) {
    File v3 = new File(indexDir, "v3");
    File inV3 = new File(v3, "star_tree_index");
    if (inV3.exists()) {
      return inV3;
    }
    File inRoot = new File(indexDir, "star_tree_index");
    assertTrue(inRoot.exists() || inV3.exists(), "star_tree_index not found under " + indexDir);
    return inRoot.exists() ? inRoot : inV3;
  }

  private static void removeTransformFunctionFromMetadata(File indexDir, String column)
      throws Exception {
    PropertiesConfiguration segmentProperties = SegmentMetadataUtils.getPropertiesConfiguration(indexDir);
    segmentProperties.clearProperty(V1Constants.MetadataKeys.Column.getKeyFor(column,
        V1Constants.MetadataKeys.Column.TRANSFORM_FUNCTION_BASE64));
    segmentProperties.clearProperty(V1Constants.MetadataKeys.Column.getKeyFor(column,
        V1Constants.MetadataKeys.Column.TRANSFORM_FUNCTION_PROVENANCE_VERSION));
    SegmentMetadataUtils.savePropertiesConfiguration(segmentProperties, indexDir);
  }
}
