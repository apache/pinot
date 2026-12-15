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
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.recordtransformer.TransformProvenanceUtils;
import org.apache.pinot.segment.local.segment.creator.SegmentTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.BaseSegmentCreator;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.loader.SegmentPreProcessor;
import org.apache.pinot.segment.local.segment.index.loader.defaultcolumn.BaseDefaultColumnHandler.DefaultColumnAction;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.local.segment.store.SegmentLocalFSDirectory;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class DefaultColumnHandlerTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), DefaultColumnHandlerTest.class.getSimpleName());
  private static final File INDEX_DIR = new File(TEMP_DIR, SEGMENT_NAME);
  private static final String AVRO_DATA = "data/test_data-mv.avro";
  private static final String DERIVED_COLUMN = "derivedColumn";
  private static final String SOURCE_COLUMN = "column1";
  private static final String ORIGINAL_TRANSFORM_FUNCTION = "plus(column1, 1)";
  private static final String UPDATED_TRANSFORM_FUNCTION = "plus(column1, 2)";
  private static final String CHAINED_COLUMN = "chainedColumn";
  private static final String CHAINED_TRANSFORM_FUNCTION = "plus(derivedColumn, 1)";

  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();

  private Schema _schema;
  private SegmentDirectory _segmentDirectory;
  private SegmentDirectory.Writer _writer;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(TEMP_DIR);

    URL resourceUrl = getClass().getClassLoader().getResource(AVRO_DATA);
    assertNotNull(resourceUrl);
    File avroFile = new File(resourceUrl.getFile());
    _schema = SegmentTestUtils.extractSchemaFromAvroWithoutTime(avroFile);
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, _schema);
    config.setInputFilePath(avroFile.getAbsolutePath());
    config.setOutDir(TEMP_DIR.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config);
    driver.build();
  }

  @AfterClass
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  @Test
  public void testComputeDefaultColumnActionMap()
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(INDEX_DIR, ReadMode.mmap);
        SegmentDirectory.Writer writer = segmentDirectory.createWriter()) {
      _segmentDirectory = segmentDirectory;
      _writer = writer;

      // Same schema
      testComputeDefaultColumnActionMap(Map.of());

      // Add single-value dimension in the schema
      _schema.addField(new DimensionFieldSpec("column11", DataType.INT, true));
      testComputeDefaultColumnActionMap(Map.of("column11", DefaultColumnAction.ADD_DIMENSION));
      _schema.removeField("column11");

      // Add multi-value dimension in the schema
      _schema.addField(new DimensionFieldSpec("column11", DataType.INT, false));
      testComputeDefaultColumnActionMap(Map.of("column11", DefaultColumnAction.ADD_DIMENSION));
      _schema.removeField("column11");

      // Add metric in the schema
      _schema.addField(new MetricFieldSpec("column11", DataType.INT));
      testComputeDefaultColumnActionMap(Map.of("column11", DefaultColumnAction.ADD_METRIC));
      _schema.removeField("column11");

      // Add date-time in the schema
      _schema.addField(new DateTimeFieldSpec("column11", DataType.INT, "EPOCH|HOURS", "1:HOURS"));
      testComputeDefaultColumnActionMap(Map.of("column11", DefaultColumnAction.ADD_DATE_TIME));
      _schema.removeField("column11");

      // Do not remove non-autogenerated column in the segmentMetadata
      _schema.removeField("column2");
      testComputeDefaultColumnActionMap(Map.of());

      // Do not update non-autogenerated column in the schema
      _schema.addField(new DimensionFieldSpec("column2", DataType.STRING, true));
      testComputeDefaultColumnActionMap(Map.of());
    }
  }

  @Test
  public void testSegmentGenerationPersistsTransformFunction()
      throws Exception {
    File segmentGenerationTempDir = new File(TEMP_DIR, "segmentGenerationWithTransform");
    File indexDir = buildSegmentWithDerivedColumn(segmentGenerationTempDir, ORIGINAL_TRANSFORM_FUNCTION);

    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
        ORIGINAL_TRANSFORM_FUNCTION);
    assertEquals(segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN).getTransformFunctionProvenanceVersion(),
        TransformProvenanceUtils.CURRENT_VERSION);
  }

  /// Legacy segments carry no provenance marker. Reloading them must neither regenerate values nor invent provenance,
  /// because the expression that produced their stored values is unknowable.
  @Test
  public void testLegacyDerivedColumnWithoutProvenanceIsUntouched()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("legacyDerivedTransform", schema);
    removeTransformFunctionFromMetadata(indexDir, DERIVED_COLUMN);

    SegmentMetadataImpl legacySegmentMetadata = new SegmentMetadataImpl(indexDir);
    ColumnMetadata legacyDerivedColumnMetadata = legacySegmentMetadata.getColumnMetadataFor(DERIVED_COLUMN);
    assertNull(legacyDerivedColumnMetadata.getTransformFunction());
    Comparable<?> legacyMinValue = legacyDerivedColumnMetadata.getMinValue();
    Comparable<?> legacyMaxValue = legacyDerivedColumnMetadata.getMaxValue();
    ColumnMetadata sourceColumnMetadata = legacySegmentMetadata.getColumnMetadataFor(SOURCE_COLUMN);

    TableConfig tableConfig = getTableConfigWithTransformFunction(UPDATED_TRANSFORM_FUNCTION);
    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, schema), Map.of());
    updateDefaultColumns(indexDir, tableConfig, schema);

    ColumnMetadata derivedColumnMetadata = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN);
    assertNull(derivedColumnMetadata.getTransformFunction());
    assertEquals(derivedColumnMetadata.getTransformFunctionProvenanceVersion(), ColumnMetadata.UNAVAILABLE);
    assertEquals(derivedColumnMetadata.getMinValue(), legacyMinValue);
    assertEquals(derivedColumnMetadata.getMaxValue(), legacyMaxValue);
    assertNotNull(sourceColumnMetadata);
  }

  /// With `segment.metadata.mmap.enabled`, a serving segment holds mapped metadata and the only-if-needed reload check
  /// runs against it. The mapped sidecar must carry provenance, or a changed transform reads as a legacy column there.
  @Test
  public void testMappedServingMetadataDetectsTransformChange()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("mappedServingTransform", schema);
    ColumnMetadata eager = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN);
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    PinotConfiguration config = new PinotConfiguration();
    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true);
    when(instanceConfig.getConfig()).thenReturn(config);
    TableConfig originalTableConfig = getTableConfigWithTransformFunction(ORIGINAL_TRANSFORM_FUNCTION);
    ImmutableSegmentImpl segment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(indexDir,
        new IndexLoadingConfig(instanceConfig, originalTableConfig, schema), false);
    try {
      SegmentMetadataImpl segmentMetadata = (SegmentMetadataImpl) segment.getSegmentMetadata();
      assertTrue(segmentMetadata.isMapped());
      ColumnMetadata mapped = segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN);
      assertEquals(mapped.getTransformFunction(), eager.getTransformFunction());
      assertEquals(mapped.getTransformFunctionProvenanceVersion(), eager.getTransformFunctionProvenanceVersion());
      assertEquals(mapped.getTransformFunctionFingerprint(), eager.getTransformFunctionFingerprint());

      assertFalse(segment.isReloadNeeded(new IndexLoadingConfig(instanceConfig, originalTableConfig, schema)));
      assertTrue(segment.isReloadNeeded(new IndexLoadingConfig(instanceConfig,
          getTableConfigWithTransformFunction(UPDATED_TRANSFORM_FUNCTION), schema)));
    } finally {
      segment.destroy();
    }
  }

  /// Removing the transform function from the table config is a real change: the derived column is regenerated with
  /// default values, which is what a freshly built segment would contain for that config.
  @Test
  public void testRemovingTransformFunctionFromConfigRegeneratesDefaultValues()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("removedDerivedTransform", schema);
    TableConfig tableConfig = getTableConfigWithTransformFunction(null);

    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, schema),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    updateDefaultColumns(indexDir, tableConfig, schema);

    ColumnMetadata derivedColumnMetadata = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN);
    assertNull(derivedColumnMetadata.getTransformFunction());
    assertEquals(derivedColumnMetadata.getTransformFunctionProvenanceVersion(),
        TransformProvenanceUtils.CURRENT_VERSION);
    Object defaultNullValue = schema.getFieldSpecFor(DERIVED_COLUMN).getDefaultNullValue();
    assertEquals(derivedColumnMetadata.getMinValue(), defaultNullValue);
    assertEquals(derivedColumnMetadata.getMaxValue(), defaultNullValue);
    // The stale transform function must be gone from the metadata, otherwise every reload would rebuild the column.
    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, schema), Map.of());

    // Provenance survives the no-transform state, so adding A again regenerates instead of being mistaken for legacy.
    TableConfig restoredTableConfig = getTableConfigWithTransformFunction(ORIGINAL_TRANSFORM_FUNCTION);
    assertEquals(computeDefaultColumnActionMap(indexDir, restoredTableConfig, schema),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    updateDefaultColumns(indexDir, restoredTableConfig, schema);
    ColumnMetadata restored = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN);
    assertEquals(restored.getTransformFunction(), ORIGINAL_TRANSFORM_FUNCTION);
    assertEquals(restored.getTransformFunctionProvenanceVersion(), 1);
  }

  @Test
  public void testTransformFunctionRoundTripsThroughBase64Metadata()
      throws Exception {
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("transformRoundTrip", getSchemaWithDerivedColumn());
    for (String transformFunction : List.of("Groovy({x + '😀'}, x)", "Groovy({x + '${value}'}, x)",
        "Groovy({column1 + ',' + column2.replace('\\\\', ' ')}, column1, column2)")) {
      PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(indexDir);
      BaseSegmentCreator.addTransformFunction(properties, DERIVED_COLUMN, transformFunction);
      SegmentMetadataUtils.savePropertiesConfiguration(properties, indexDir);
      ColumnMetadata metadata = new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN);
      assertEquals(metadata.getTransformFunction(), transformFunction);
      assertEquals(metadata.getTransformFunctionProvenanceVersion(), 1);
    }
  }

  /// A valid Unicode expression must survive ordinary segment generation, not only a direct metadata write.
  @Test
  public void testSegmentGenerationPersistsUnicodeTransformFunction()
      throws Exception {
    String transformFunction = "Groovy({column1 + '😀'.length()}, column1)";
    File indexDir = buildSegmentWithDerivedColumn(new File(TEMP_DIR, "unicodeTransform"), transformFunction);

    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
        transformFunction);
    // The emoji is one UTF-16 surrogate pair, so the expression adds 2.
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
  }

  @Test
  public void testMissingDerivedColumnArgumentPersistsTransformFunction()
      throws Exception {
    File segmentGenerationTempDir = new File(TEMP_DIR, "missingArgumentDerivedTransform");
    FileUtils.deleteQuietly(segmentGenerationTempDir);
    File indexDir =
        buildSegment(segmentGenerationTempDir, TABLE_CONFIG, Schema.fromString(_schema.toSingleLineJsonString()));
    String transformFunction = "plus(missingColumn, 1)";

    Schema schema = getSchemaWithDerivedColumn();
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
        SegmentDirectory.Writer writer = segmentDirectory.createWriter()) {
      DefaultColumnHandler defaultColumnHandler =
          new V3DefaultColumnHandler(indexDir, segmentDirectory.getSegmentMetadata(),
              new IndexLoadingConfig(getTableConfigWithTransformFunction(transformFunction), schema), writer);
      defaultColumnHandler.updateDefaultColumns();
    }

    SegmentMetadataImpl updatedSegmentMetadata = new SegmentMetadataImpl(indexDir);
    ColumnMetadata derivedColumnMetadata = updatedSegmentMetadata.getColumnMetadataFor(DERIVED_COLUMN);
    assertEquals(derivedColumnMetadata.getTransformFunction(), transformFunction);
    // Default-column updates cannot certify dependency closure, even when they persist a direct expression.
    assertEquals(derivedColumnMetadata.getTransformFunctionProvenanceVersion(), 1);
    assertNull(derivedColumnMetadata.getTransformFunctionFingerprint());
  }

  @Test
  public void testComputeDefaultColumnActionMapForTransformFunction() {
    assertEquals(computeDefaultColumnActionMap(ORIGINAL_TRANSFORM_FUNCTION, UPDATED_TRANSFORM_FUNCTION),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    assertEquals(computeDefaultColumnActionMap(ORIGINAL_TRANSFORM_FUNCTION, ORIGINAL_TRANSFORM_FUNCTION), Map.of());
    // A known no-transform state differs from a configured expression.
    assertEquals(computeDefaultColumnActionMap(null, UPDATED_TRANSFORM_FUNCTION),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    assertEquals(computeDefaultColumnActionMap(ORIGINAL_TRANSFORM_FUNCTION, null),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    assertEquals(computeDefaultColumnActionMap(null, null), Map.of());
    // Without provenance, the same apparent null expression belongs to a legacy segment and must stay untouched.
    assertEquals(computeDefaultColumnActionMap(null, UPDATED_TRANSFORM_FUNCTION, true, ColumnMetadata.UNAVAILABLE),
        Map.of());
  }

  @Test
  public void testTransformFunctionIsIgnoredForNonAutoGeneratedColumn() {
    assertEquals(computeDefaultColumnActionMap(ORIGINAL_TRANSFORM_FUNCTION, UPDATED_TRANSFORM_FUNCTION, false),
        Map.of());
    assertEquals(computeDefaultColumnActionMap(null, UPDATED_TRANSFORM_FUNCTION, false), Map.of());
  }

  @Test
  public void testPendingTransformValueChanges() {
    BaseDefaultColumnHandler updateHandler = newHandlerForTransformMetadata(ORIGINAL_TRANSFORM_FUNCTION,
        UPDATED_TRANSFORM_FUNCTION, true, 1);
    assertTrue(updateHandler.needUpdateDefaultColumns());
    assertEquals(updateHandler.getColumnsWithPendingTransformValueChanges(), Set.of(DERIVED_COLUMN));

    BaseDefaultColumnHandler legacyHandler =
        newHandlerForTransformMetadata(null, UPDATED_TRANSFORM_FUNCTION, true, ColumnMetadata.UNAVAILABLE);
    assertFalse(legacyHandler.needUpdateDefaultColumns());
    assertEquals(legacyHandler.getColumnsWithPendingTransformValueChanges(), Set.of());

    // An added column has no values to invalidate yet.
    BaseDefaultColumnHandler addHandler = newHandlerForMissingColumn(UPDATED_TRANSFORM_FUNCTION);
    assertTrue(addHandler.needUpdateDefaultColumns());
    assertEquals(addHandler.getColumnsWithPendingTransformValueChanges(), Set.of());
  }

  @Test
  public void testTransformChangeDetectedAlongsideStructuralUpdate() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(DERIVED_COLUMN, DataType.LONG)
        .build();
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(columnMetadata.getColumnName()).thenReturn(DERIVED_COLUMN);
    when(columnMetadata.isAutoGenerated()).thenReturn(true);
    when(columnMetadata.getFieldSpec()).thenReturn(new DimensionFieldSpec(DERIVED_COLUMN, DataType.INT, true));
    when(columnMetadata.getTransformFunction()).thenReturn(ORIGINAL_TRANSFORM_FUNCTION);
    when(columnMetadata.getTransformFunctionProvenanceVersion()).thenReturn(1);
    TreeMap<String, ColumnMetadata> columnMetadataMap = new TreeMap<>();
    columnMetadataMap.put(DERIVED_COLUMN, columnMetadata);

    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN)).thenReturn(columnMetadata);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(columnMetadataMap);
    BaseDefaultColumnHandler handler = new V3DefaultColumnHandler(new File("."), segmentMetadata,
        new IndexLoadingConfig(getTableConfigWithTransformFunction(UPDATED_TRANSFORM_FUNCTION), schema),
        mock(SegmentDirectory.Writer.class));

    // The data type change takes the single action slot, but the values still change with the new expression.
    assertEquals(handler.computeDefaultColumnActionMap(),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_DATA_TYPE));
    assertEquals(handler.getColumnsWithPendingTransformValueChanges(), Set.of(DERIVED_COLUMN));
  }

  /// A derived column reading another auto-generated derived column is added on a plain reload, from the stored
  /// values of its argument.
  @Test
  public void testChainedDerivedColumnIsAddedOnReload()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("chainedDerivedAdd", schema);
    schema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
    TableConfig tableConfig = getTableConfigWithTransformFunctions(
        Map.of(DERIVED_COLUMN, ORIGINAL_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));

    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, schema),
        Map.of(CHAINED_COLUMN, DefaultColumnAction.ADD_DIMENSION));
    updateDefaultColumns(indexDir, tableConfig, schema);

    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 2);
  }

  /// When the argument's own transform changes in the reload that adds the dependent, the dependent is built from
  /// the argument's new values.
  @Test
  public void testChainedDerivedColumnUsesUpdatedArgument()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("chainedDerivedUpdate", schema);
    schema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
    TableConfig tableConfig = getTableConfigWithTransformFunctions(
        Map.of(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));

    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, schema),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION, CHAINED_COLUMN,
            DefaultColumnAction.ADD_DIMENSION));
    updateDefaultColumns(indexDir, tableConfig, schema);

    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);
  }

  @Test
  public void testReloadRebuildsExistingDiamondOfDependentColumns()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    String secondBranch = "secondBranch";
    String result = "dependentResult";
    for (String column : List.of(CHAINED_COLUMN, secondBranch)) {
      schema.addField(new DimensionFieldSpec(column, DataType.INT, true));
    }
    schema.addField(new DimensionFieldSpec(result, DataType.LONG, true));
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("existingDerivedDiamond", schema);
    Map<String, String> transforms = new TreeMap<>(Map.of(DERIVED_COLUMN, ORIGINAL_TRANSFORM_FUNCTION,
        CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION, secondBranch, "plus(derivedColumn, 2)",
        result, "plus(secondBranch, chainedColumn)"));
    updateDefaultColumns(indexDir, getTableConfigWithTransformFunctions(transforms), schema);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 2);
    assertValuesOffsetFromSource(indexDir, secondBranch, 3);

    transforms.put(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION);
    TableConfig changed = getTableConfigWithTransformFunctions(transforms);
    assertEquals(computeDefaultColumnActionMap(indexDir, changed, schema).keySet(),
        Set.of(DERIVED_COLUMN, CHAINED_COLUMN, secondBranch, result));
    updateDefaultColumns(indexDir, changed, schema);
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);
    assertValuesOffsetFromSource(indexDir, secondBranch, 4);
    SegmentMetadataImpl metadata = new SegmentMetadataImpl(indexDir);
    long sourceMin = ((Number) metadata.getColumnMetadataFor(SOURCE_COLUMN).getMinValue()).longValue();
    assertEquals(metadata.getColumnMetadataFor(result).getMinValue(), 2 * sourceMin + 7);
    assertEquals(computeDefaultColumnActionMap(indexDir, changed, schema), Map.of());
  }

  @Test
  public void testReloadKeepsOldValuesWhenDependentRequiresNonPersistedIntermediate()
      throws Exception {
    String intermediate = "derivedIntermediate";
    Schema originalSchema = getSchemaWithDerivedColumn();
    originalSchema.addField(new DimensionFieldSpec(intermediate, DataType.INT, true));
    originalSchema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("missingIntermediate", originalSchema);
    Map<String, String> transforms = new TreeMap<>(Map.of(DERIVED_COLUMN, ORIGINAL_TRANSFORM_FUNCTION,
        intermediate, CHAINED_TRANSFORM_FUNCTION, CHAINED_COLUMN, "plus(derivedIntermediate, 1)"));
    TableConfig original = getTableConfigWithTransformFunctions(transforms);
    updateDefaultColumns(indexDir, original, originalSchema);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);

    Schema reloadSchema = getSchemaWithDerivedColumn();
    reloadSchema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
    transforms.put(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION);
    TableConfig changed = getTableConfigWithTransformFunctions(transforms);
    // A reload that would remove the intermediate cannot replace its dependent either.
    updateDefaultColumns(indexDir, changed, reloadSchema);
    assertNotNull(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(intermediate));
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);

    updateDefaultColumns(indexDir, original, reloadSchema);
    assertNull(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(intermediate));
    assertEquals(computeDefaultColumnActionMap(indexDir, changed, reloadSchema).keySet(),
        Set.of(DERIVED_COLUMN, CHAINED_COLUMN));
    updateDefaultColumns(indexDir, changed, reloadSchema);
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);

    updateDefaultColumns(indexDir, changed, originalSchema);
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
    assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 4);
  }

  @Test
  public void testFailedReplacementPreservesExistingColumnChain()
      throws Exception {
    for (SegmentVersion version : List.of(SegmentVersion.v1, SegmentVersion.v3)) {
      Schema schema = getSchemaWithDerivedColumn();
      File indexDir = buildSegment(new File(TEMP_DIR, "failedDerivedUpdate_" + version), TABLE_CONFIG,
          Schema.fromString(_schema.toSingleLineJsonString()), version);
      schema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
      TableConfig original = getTableConfigWithTransformFunctions(
          Map.of(DERIVED_COLUMN, ORIGINAL_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));
      updateDefaultColumns(indexDir, original, schema);

      // The input can be staged successfully before conversion of its dependent fails.
      TableConfig invalid = getTableConfigWithTransformFunctions(
          Map.of(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION, CHAINED_COLUMN, "concat('bad', derivedColumn)"));
      updateDefaultColumns(indexDir, invalid, schema);
      assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
      assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 2);
      assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(CHAINED_COLUMN).getTransformFunction(),
          CHAINED_TRANSFORM_FUNCTION);

      try (SegmentDirectory directory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
          SegmentDirectory.Writer writer = directory.createWriter()) {
        IndexLoadingConfig strictConfig = new IndexLoadingConfig(invalid, schema);
        strictConfig.setErrorOnColumnBuildFailure(true);
        DefaultColumnHandler handler = DefaultColumnHandlerFactory.getDefaultColumnHandler(indexDir,
            directory.getSegmentMetadata(), strictConfig, writer, directory);
        assertThrows(NumberFormatException.class, handler::updateDefaultColumns);
      }
      assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
      assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 2);

      TableConfig corrected = getTableConfigWithTransformFunctions(
          Map.of(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));
      updateDefaultColumns(indexDir, corrected, schema);
      assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
      assertValuesOffsetFromSource(indexDir, CHAINED_COLUMN, 3);
    }
  }

  /// A crash after the first replaced column is published, but before the new metadata is saved, leaves the
  /// directory marked. On V1 the new values then sit under the old provenance, so once the config is reverted the
  /// directory would look current and serve them. The marker makes preprocessing refuse it instead.
  @Test
  public void testCrashWhilePublishingLeavesMarkerThatRejectsDirectory()
      throws Exception {
    for (SegmentVersion version : List.of(SegmentVersion.v1, SegmentVersion.v3)) {
      Schema schema = getSchemaWithDerivedColumn();
      File indexDir = buildSegment(new File(TEMP_DIR, "crashWhilePublishing_" + version), TABLE_CONFIG,
          Schema.fromString(_schema.toSingleLineJsonString()), version);
      schema.addField(new DimensionFieldSpec(CHAINED_COLUMN, DataType.INT, true));
      TableConfig original = getTableConfigWithTransformFunctions(
          Map.of(DERIVED_COLUMN, ORIGINAL_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));
      updateDefaultColumns(indexDir, original, schema);
      assertFalse(DefaultColumnPublishMarker.exists(indexDir));

      TableConfig updated = getTableConfigWithTransformFunctions(
          Map.of(DERIVED_COLUMN, UPDATED_TRANSFORM_FUNCTION, CHAINED_COLUMN, CHAINED_TRANSFORM_FUNCTION));
      // A crash closes nothing, so the writer stays open until the end of the test.
      SegmentDirectory directory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
      SegmentDirectory.Writer writer = directory.createWriter();
      try {
        BaseDefaultColumnHandler handler = crashAfterFirstPublish(version, indexDir, directory, writer,
            new IndexLoadingConfig(updated, schema));
        assertThrows(SimulatedCrash.class, handler::updateDefaultColumns);

        assertTrue(DefaultColumnPublishMarker.exists(indexDir));
        SegmentMetadataImpl metadata = new SegmentMetadataImpl(indexDir);
        assertEquals(metadata.getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
            ORIGINAL_TRANSFORM_FUNCTION);
        assertEquals(metadata.getColumnMetadataFor(CHAINED_COLUMN).getTransformFunction(),
            CHAINED_TRANSFORM_FUNCTION);
        if (version == SegmentVersion.v1) {
          // The replacement is already in place, under the provenance of the original expression
          assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
        }
        // Reverting the config makes the original provenance current again
        assertPreprocessingRejected(indexDir, original, schema);
        assertPreprocessingRejected(indexDir, updated, schema);
      } finally {
        writer.close();
        directory.close();
      }
    }
  }

  /// A V3 segment keeps the replaced entries in `columns.psf` and `index_map` until the segment writer closes, which
  /// happens after the new metadata is saved. A crash in between leaves duplicate `index_map` keys whose first
  /// entries, the replaced ones, are what a load reads: the old values under the new provenance, which looks current.
  @Test
  public void testV3CrashBeforeWriterCloseLeavesMarkerThatRejectsDirectory()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("v3CrashBeforeWriterClose", schema);
    TableConfig updated = getTableConfigWithTransformFunction(UPDATED_TRANSFORM_FUNCTION);
    SegmentDirectory directory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
    SegmentDirectory.Writer writer = directory.createWriter();
    try {
      DefaultColumnHandlerFactory.getDefaultColumnHandler(indexDir, directory.getSegmentMetadata(),
          new IndexLoadingConfig(updated, schema), writer, directory).updateDefaultColumns();
      // The process dies here, before the writer closes

      assertTrue(DefaultColumnPublishMarker.exists(indexDir));
      assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
          UPDATED_TRANSFORM_FUNCTION);
      assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 1);
      assertPreprocessingRejected(indexDir, updated, schema);
    } finally {
      writer.close();
      directory.close();
    }
  }

  /// Preprocessing clears the marker once the replaced columns are complete on disk.
  @Test
  public void testPreprocessingClearsMarkerAfterReplacingColumns()
      throws Exception {
    for (SegmentVersion version : List.of(SegmentVersion.v1, SegmentVersion.v3)) {
      Schema schema = getSchemaWithDerivedColumn();
      File indexDir = buildSegment(new File(TEMP_DIR, "markerCleared_" + version), TABLE_CONFIG,
          Schema.fromString(_schema.toSingleLineJsonString()), version);
      updateDefaultColumns(indexDir, getTableConfigWithTransformFunction(ORIGINAL_TRANSFORM_FUNCTION), schema);

      TableConfig updated = getTableConfigWithTransformFunction(UPDATED_TRANSFORM_FUNCTION);
      try (SegmentPreProcessor processor = new SegmentPreProcessor(
          new SegmentLocalFSDirectory(indexDir, ReadMode.mmap), new IndexLoadingConfig(updated, schema))) {
        assertTrue(processor.needProcess());
        processor.process();
      }
      assertFalse(DefaultColumnPublishMarker.exists(indexDir));
      assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
          UPDATED_TRANSFORM_FUNCTION);
      assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
      try (SegmentPreProcessor processor = new SegmentPreProcessor(
          new SegmentLocalFSDirectory(indexDir, ReadMode.mmap), new IndexLoadingConfig(updated, schema))) {
        assertFalse(processor.needProcess());
      }
    }
  }

  /// Provenance and derivation use the same lookup, so a changed schema-level transform function rebuilds the column
  /// from the new expression rather than from default values.
  @Test
  @SuppressWarnings("deprecation") // Exercises the deprecated schema-level transform, which provenance still honors.
  public void testSchemaTransformFunctionChangeRebuildsFromExpression()
      throws Exception {
    Schema schema = getSchemaWithDerivedColumn();
    File indexDir = buildSegmentWithAutoGeneratedDerivedColumn("schemaTransformChange", schema);
    Schema updatedSchema = getSchemaWithDerivedColumn();
    updatedSchema.getFieldSpecFor(DERIVED_COLUMN).setTransformFunction(UPDATED_TRANSFORM_FUNCTION);
    TableConfig tableConfig = getTableConfigWithTransformFunction(null);

    assertEquals(computeDefaultColumnActionMap(indexDir, tableConfig, updatedSchema),
        Map.of(DERIVED_COLUMN, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION));
    updateDefaultColumns(indexDir, tableConfig, updatedSchema);

    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
        UPDATED_TRANSFORM_FUNCTION);
    assertValuesOffsetFromSource(indexDir, DERIVED_COLUMN, 2);
  }

  private void testComputeDefaultColumnActionMap(Map<String, DefaultColumnAction> expected) {
    BaseDefaultColumnHandler defaultColumnHandler =
        new V3DefaultColumnHandler(INDEX_DIR, _segmentDirectory.getSegmentMetadata(),
            new IndexLoadingConfig(TABLE_CONFIG, _schema), _writer);
    assertEquals(defaultColumnHandler.computeDefaultColumnActionMap(), expected);
  }

  private static Map<String, DefaultColumnAction> computeDefaultColumnActionMap(String transformFunctionInMetadata,
      String transformFunctionInTableConfig) {
    return computeDefaultColumnActionMap(transformFunctionInMetadata, transformFunctionInTableConfig, true);
  }

  private static Map<String, DefaultColumnAction> computeDefaultColumnActionMap(String transformFunctionInMetadata,
      String transformFunctionInTableConfig, boolean autoGenerated) {
    int version = transformFunctionInMetadata == null ? TransformProvenanceUtils.CURRENT_VERSION : 1;
    return computeDefaultColumnActionMap(transformFunctionInMetadata, transformFunctionInTableConfig, autoGenerated,
        version);
  }

  private static Map<String, DefaultColumnAction> computeDefaultColumnActionMap(String transformFunctionInMetadata,
      String transformFunctionInTableConfig, boolean autoGenerated, int transformFunctionProvenanceVersion) {
    return newHandlerForTransformMetadata(transformFunctionInMetadata, transformFunctionInTableConfig, autoGenerated,
        transformFunctionProvenanceVersion).computeDefaultColumnActionMap();
  }

  private static BaseDefaultColumnHandler newHandlerForTransformMetadata(String transformFunctionInMetadata,
      String transformFunctionInTableConfig, boolean autoGenerated, int transformFunctionProvenanceVersion) {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(DERIVED_COLUMN, DataType.INT)
        .build();
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(columnMetadata.getColumnName()).thenReturn(DERIVED_COLUMN);
    when(columnMetadata.isAutoGenerated()).thenReturn(autoGenerated);
    when(columnMetadata.getFieldSpec()).thenReturn(schema.getFieldSpecFor(DERIVED_COLUMN));
    when(columnMetadata.getTransformFunction()).thenReturn(transformFunctionInMetadata);
    when(columnMetadata.getTransformFunctionProvenanceVersion()).thenReturn(transformFunctionProvenanceVersion);
    TreeMap<String, ColumnMetadata> columnMetadataMap = new TreeMap<>();
    columnMetadataMap.put(DERIVED_COLUMN, columnMetadata);

    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN)).thenReturn(columnMetadata);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(columnMetadataMap);
    return new V3DefaultColumnHandler(new File("."), segmentMetadata,
        new IndexLoadingConfig(getTableConfigWithTransformFunction(transformFunctionInTableConfig), schema),
        mock(SegmentDirectory.Writer.class));
  }

  private static BaseDefaultColumnHandler newHandlerForMissingColumn(String transformFunctionInTableConfig) {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(DERIVED_COLUMN, DataType.INT)
        .build();
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getColumnMetadataFor(DERIVED_COLUMN)).thenReturn(null);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap<>());
    return new V3DefaultColumnHandler(new File("."), segmentMetadata,
        new IndexLoadingConfig(getTableConfigWithTransformFunction(transformFunctionInTableConfig), schema),
        mock(SegmentDirectory.Writer.class));
  }

  /// Builds a segment without the derived column, then materializes it through the default column handler so that it
  /// is marked as auto-generated in the segment metadata, the way a reload after a schema change would.
  private File buildSegmentWithAutoGeneratedDerivedColumn(String tempDirName, Schema schema)
      throws Exception {
    File indexDir = buildSegment(new File(TEMP_DIR, tempDirName), TABLE_CONFIG,
        Schema.fromString(_schema.toSingleLineJsonString()));
    updateDefaultColumns(indexDir, getTableConfigWithTransformFunction(ORIGINAL_TRANSFORM_FUNCTION), schema);
    assertEquals(new SegmentMetadataImpl(indexDir).getColumnMetadataFor(DERIVED_COLUMN).getTransformFunction(),
        ORIGINAL_TRANSFORM_FUNCTION);
    return indexDir;
  }

  private static Map<String, DefaultColumnAction> computeDefaultColumnActionMap(File indexDir, TableConfig tableConfig,
      Schema schema)
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
        SegmentDirectory.Writer writer = segmentDirectory.createWriter()) {
      return ((BaseDefaultColumnHandler) DefaultColumnHandlerFactory.getDefaultColumnHandler(indexDir,
          segmentDirectory.getSegmentMetadata(), new IndexLoadingConfig(tableConfig, schema), writer))
          .computeDefaultColumnActionMap();
    }
  }

  /// Updates the default columns the way [SegmentPreProcessor] does, clearing the marker once the writer has closed.
  private static void updateDefaultColumns(File indexDir, TableConfig tableConfig, Schema schema)
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(indexDir, ReadMode.mmap);
        SegmentDirectory.Writer writer = segmentDirectory.createWriter()) {
      DefaultColumnHandlerFactory.getDefaultColumnHandler(indexDir, segmentDirectory.getSegmentMetadata(),
          new IndexLoadingConfig(tableConfig, schema), writer).updateDefaultColumns();
    }
    DefaultColumnPublishMarker.clear(indexDir);
  }

  /// Returns a handler for the segment version that dies right after it has published the first replaced column.
  private static BaseDefaultColumnHandler crashAfterFirstPublish(SegmentVersion version, File indexDir,
      SegmentDirectory directory, SegmentDirectory.Writer writer, IndexLoadingConfig indexLoadingConfig) {
    if (version == SegmentVersion.v1) {
      return new V1DefaultColumnHandler(indexDir, directory.getSegmentMetadata(), indexLoadingConfig, writer,
          directory) {
        @Override
        protected void publishColumnIndices(String column, File columnIndexDir)
            throws IOException {
          super.publishColumnIndices(column, columnIndexDir);
          throw new SimulatedCrash();
        }
      };
    }
    return new V3DefaultColumnHandler(indexDir, directory.getSegmentMetadata(), indexLoadingConfig, writer,
        directory) {
      @Override
      protected void publishColumnIndices(String column, File columnIndexDir)
          throws IOException {
        super.publishColumnIndices(column, columnIndexDir);
        throw new SimulatedCrash();
      }
    };
  }

  /// Asserts that preprocessing refuses the directory, which makes a server fall back to a fresh copy.
  private static void assertPreprocessingRejected(File indexDir, TableConfig tableConfig, Schema schema)
      throws Exception {
    try (SegmentPreProcessor processor = new SegmentPreProcessor(new SegmentLocalFSDirectory(indexDir, ReadMode.mmap),
        new IndexLoadingConfig(tableConfig, schema))) {
      assertThrows(IllegalStateException.class, processor::needProcess);
      assertThrows(IllegalStateException.class, processor::process);
    }
  }

  /// Stands in for the process dying, which runs no recovery.
  private static final class SimulatedCrash extends RuntimeException {
  }

  private static TableConfig getTableConfigWithTransformFunction(@Nullable String transformFunction) {
    return getTableConfigWithTransformFunctions(
        transformFunction != null ? Map.of(DERIVED_COLUMN, transformFunction) : Map.of());
  }

  private static TableConfig getTableConfigWithTransformFunctions(Map<String, String> transformFunctionByColumn) {
    List<TransformConfig> transformConfigs = new ArrayList<>();
    for (Map.Entry<String, String> entry : new TreeMap<>(transformFunctionByColumn).entrySet()) {
      transformConfigs.add(new TransformConfig(entry.getKey(), entry.getValue()));
    }
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(transformConfigs);
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setIngestionConfig(ingestionConfig)
        .build();
  }

  /// Asserts `column == column1 + offset` on every row.
  private static void assertValuesOffsetFromSource(File indexDir, String column, int offset)
      throws Exception {
    try (PinotSegmentRecordReader recordReader = new PinotSegmentRecordReader()) {
      recordReader.init(indexDir, null, null, false, null);
      GenericRow row = new GenericRow();
      while (recordReader.hasNext()) {
        recordReader.next(row);
        assertEquals(((Number) row.getValue(column)).longValue(),
            ((Number) row.getValue(SOURCE_COLUMN)).longValue() + offset);
        row.clear();
      }
    }
  }

  private Schema getSchemaWithDerivedColumn()
      throws Exception {
    Schema schema = Schema.fromString(_schema.toSingleLineJsonString());
    schema.addField(new DimensionFieldSpec(DERIVED_COLUMN, DataType.INT, true));
    return schema;
  }

  private File buildSegmentWithDerivedColumn(File segmentGenerationTempDir, String transformFunction)
      throws Exception {
    return buildSegment(segmentGenerationTempDir, getTableConfigWithTransformFunction(transformFunction),
        getSchemaWithDerivedColumn());
  }

  private File buildSegment(File segmentGenerationTempDir, TableConfig tableConfig, Schema schema)
      throws Exception {
    return buildSegment(segmentGenerationTempDir, tableConfig, schema, SegmentVersion.v3);
  }

  private File buildSegment(File segmentGenerationTempDir, TableConfig tableConfig, Schema schema,
      SegmentVersion version)
      throws Exception {
    FileUtils.deleteQuietly(segmentGenerationTempDir);

    URL resourceUrl = getClass().getClassLoader().getResource(AVRO_DATA);
    assertNotNull(resourceUrl);
    File avroFile = new File(resourceUrl.getFile());
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setSegmentVersion(version);
    config.setInputFilePath(avroFile.getAbsolutePath());
    config.setOutDir(segmentGenerationTempDir.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config);
    driver.build();
    return new File(segmentGenerationTempDir, SEGMENT_NAME);
  }

  private static void removeTransformFunctionFromMetadata(File indexDir, String column)
      throws Exception {
    PropertiesConfiguration segmentProperties = SegmentMetadataUtils.getPropertiesConfiguration(indexDir);
    segmentProperties.clearProperty(
        V1Constants.MetadataKeys.Column.getKeyFor(column, V1Constants.MetadataKeys.Column.TRANSFORM_FUNCTION_BASE64));
    segmentProperties.clearProperty(V1Constants.MetadataKeys.Column.getKeyFor(column,
        V1Constants.MetadataKeys.Column.TRANSFORM_FUNCTION_PROVENANCE_VERSION));
    SegmentMetadataUtils.savePropertiesConfiguration(segmentProperties, indexDir);
  }
}
