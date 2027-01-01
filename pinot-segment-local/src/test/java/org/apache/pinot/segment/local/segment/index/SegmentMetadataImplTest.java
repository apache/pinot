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
package org.apache.pinot.segment.local.segment.index;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.SegmentTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.converter.SegmentV1V2ToV3FormatConverter;
import org.apache.pinot.segment.local.segment.index.datasource.ImmutableDataSource;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.store.SegmentLocalFSDirectory;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Column;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.IndexPlugin;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.column.ColumnIndexContainer;
import org.apache.pinot.segment.spi.index.metadata.ColumnMetadataImpl;
import org.apache.pinot.segment.spi.index.metadata.MappedColumnMetadata;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.memory.PinotBufferFactory;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.store.ColumnIndexUtils;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.OpenStructIndexConfig;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.OpenStructNaming;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class SegmentMetadataImplTest {
  private static final String AVRO_DATA = "data/test_data-mv.avro";
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "SegmentMetadataImplTest");
  private File _avroFile;
  private File _segmentDirectory;

  @BeforeMethod
  public void setUp()
      throws Exception {
    final String filePath =
        TestUtils.getFileFromResourceUrl(SegmentMetadataImplTest.class.getClassLoader().getResource(AVRO_DATA));
    _avroFile = new File(filePath);

    // intentionally changed this to TimeUnit.Hours to make it non-default for testing
    final SegmentGeneratorConfig config = SegmentTestUtils
        .getSegmentGenSpecWithSchemAndProjectedColumns(_avroFile, INDEX_DIR, "daysSinceEpoch", TimeUnit.HOURS,
            "testTable");
    config.setSegmentNamePostfix("1");
    config.setCustomProperties(Map.of("custom.k1", "v1", "custom.k2", "v2"));
    final SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config);
    driver.build();
    _segmentDirectory = new File(INDEX_DIR, driver.getSegmentName());
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(_segmentDirectory);
  }

  @Test
  public void testToJson()
      throws IOException, ConfigurationException {
    SegmentMetadataImpl metadata = new SegmentMetadataImpl(_segmentDirectory);
    Assert.assertNotNull(metadata);

    JsonNode jsonMeta = metadata.toJson(null);
    assertEquals(jsonMeta.get("segmentName").asText(), metadata.getName());
    Assert.assertEquals(jsonMeta.get("crc").asLong(), metadata.getCrc());
    Assert.assertTrue(jsonMeta.get("creatorName").isNull());
    assertEquals(jsonMeta.get("creationTimeMillis").asLong(), metadata.getIndexCreationTime());
    assertEquals(jsonMeta.get("timeColumn").asText(), metadata.getTimeColumn());
    assertEquals(jsonMeta.get("timeUnit").asText(), metadata.getTimeUnit().name());
    assertEquals(jsonMeta.get("startTimeMillis").asLong(), metadata.getTimeInterval().getStartMillis());
    assertEquals(jsonMeta.get("endTimeMillis").asLong(), metadata.getTimeInterval().getEndMillis());
    assertEquals(jsonMeta.get("totalDocs").asInt(), metadata.getTotalDocs());
    assertEquals(jsonMeta.get("custom").get("k1").asText(), metadata.getCustomMap().get("k1"));
    assertEquals(jsonMeta.get("custom").get("k2").asText(), metadata.getCustomMap().get("k2"));

    JsonNode jsonColumnsMeta = jsonMeta.get("columns");
    int numColumns = jsonColumnsMeta.size();
    assertEquals(numColumns, metadata.getAllColumns().size());
    for (int i = 0; i < numColumns; i++) {
      JsonNode jsonColumnMeta = jsonColumnsMeta.get(i);
      ColumnMetadata columnMeta = metadata.getColumnMetadataFor(jsonColumnMeta.get("columnName").asText());
      Assert.assertNotNull(columnMeta);
      assertEquals(jsonColumnMeta.get("cardinality").asInt(), columnMeta.getCardinality());
      assertEquals(jsonColumnMeta.get("bitsPerElement").asInt(), columnMeta.getBitsPerElement());
      assertEquals(jsonColumnMeta.get("sorted").asBoolean(), columnMeta.isSorted());
      assertEquals(jsonColumnMeta.get("hasDictionary").asBoolean(), columnMeta.hasDictionary());
    }
  }

  /// Index sizes come from the local `index_map`, so a segment loaded through the stream constructor (tiered
  /// storage, no index directory) reports none while the rest of the metadata matches the directory load.
  @Test
  public void testIndexSizesOnlyFromIndexDir()
      throws Exception {
    // The fixture builds a v1 segment; index sizes exist only in the v3 index_map.
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    SegmentMetadataImpl fromDir = new SegmentMetadataImpl(_segmentDirectory);
    assertEquals(fromDir.getVersion(), SegmentVersion.v3);
    SegmentMetadataImpl fromStreams;
    try (FileInputStream metadataProperties =
        new FileInputStream(SegmentDirectoryPaths.findMetadataFile(_segmentDirectory));
        FileInputStream creationMeta =
            new FileInputStream(SegmentDirectoryPaths.findCreationMetaFile(_segmentDirectory))) {
      fromStreams = new SegmentMetadataImpl(metadataProperties, creationMeta);
    }

    assertEquals(fromStreams.getColumnMetadataMap().keySet(), fromDir.getColumnMetadataMap().keySet());
    assertEquals(fromStreams.getTotalDocs(), fromDir.getTotalDocs());
    assertEquals(fromStreams.getSchema(), fromDir.getSchema());
    assertSame(fromStreams.getTimeColumn(), fromDir.getTimeColumn());
    for (Map.Entry<String, ColumnMetadata> entry : fromDir.getColumnMetadataMap().entrySet()) {
      ColumnMetadata dirColumn = entry.getValue();
      assertTrue(dirColumn.getNumIndexes() > 0, entry.getKey());
      long forwardSize = dirColumn.getIndexSizeFor(StandardIndexes.forward());
      assertTrue(forwardSize > 0, entry.getKey());
      assertEquals(((ColumnMetadataImpl) dirColumn).getIndexSizeMap().get(StandardIndexes.forward()),
          (Long) forwardSize, entry.getKey());
      ColumnMetadata streamColumn = fromStreams.getColumnMetadataMap().get(entry.getKey());
      assertEquals(streamColumn.getNumIndexes(), 0, entry.getKey());
      assertEquals(streamColumn.getIndexSizeFor(StandardIndexes.forward()), ColumnMetadata.UNAVAILABLE,
          entry.getKey());
      assertTrue(((ColumnMetadataImpl) streamColumn).getIndexSizeMap().isEmpty(), entry.getKey());
    }
  }

  @Test
  public void testServingLoadFallsBackOrMappingIsDisabled()
      throws Exception {
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    PinotConfiguration config = new PinotConfiguration();
    when(instanceConfig.getConfig()).thenReturn(config);
    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true);

    File sidecar = new File(_segmentDirectory, "segment_metadata.bin");
    assertTrue(sidecar.mkdir());
    Files.writeString(new File(sidecar, "blocker").toPath(), "keep directory non-empty");
    try {
      ImmutableSegment segment =
          ImmutableSegmentLoader.load(_segmentDirectory, new IndexLoadingConfig(instanceConfig, null, null), false);
      try {
        assertFalse(((SegmentMetadataImpl) segment.getSegmentMetadata()).isMapped());
        assertTrue(segment.getColumnNames().contains("daysSinceEpoch"));
      } finally {
        segment.destroy();
      }
    } finally {
      FileUtils.deleteQuietly(sidecar);
    }

    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, false);
    ImmutableSegment disabled =
        ImmutableSegmentLoader.load(_segmentDirectory, new IndexLoadingConfig(instanceConfig, null, null), false);
    try {
      assertFalse(((SegmentMetadataImpl) disabled.getSegmentMetadata()).isMapped());
      assertFalse(sidecar.exists());
    } finally {
      disabled.destroy();
    }

    ImmutableSegment reader = ImmutableSegmentLoader.load(_segmentDirectory, ReadMode.mmap);
    try {
      assertFalse(((SegmentMetadataImpl) reader.getSegmentMetadata()).isMapped());
      assertFalse(sidecar.exists());
    } finally {
      reader.destroy();
    }

    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true);
    ImmutableSegment segment =
        ImmutableSegmentLoader.load(_segmentDirectory, new IndexLoadingConfig(instanceConfig, null, null), false);
    try {
      assertTrue(((SegmentMetadataImpl) segment.getSegmentMetadata()).isMapped());
    } finally {
      segment.destroy();
    }

    IndexLoadingConfig heapConfig = new IndexLoadingConfig(instanceConfig, null, null);
    heapConfig.setReadMode(ReadMode.heap);
    long mappings = PinotDataBuffer.getMmapBufferCount();
    ImmutableSegment heap = ImmutableSegmentLoader.load(_segmentDirectory, heapConfig, false);
    try {
      assertTrue(((SegmentMetadataImpl) heap.getSegmentMetadata()).isMapped());
      assertEquals(PinotDataBuffer.getMmapBufferCount(), mappings);
    } finally {
      heap.destroy();
    }
  }

  @Test
  public void testServingLoadFallsBackWhenMetadataMappingFails()
      throws Exception {
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    PinotConfiguration config = new PinotConfiguration();
    when(instanceConfig.getConfig()).thenReturn(config);
    config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true);
    PinotBufferFactory delegate = PinotDataBuffer.getFactory();
    PinotDataBuffer.useFactory(new PinotBufferFactory() {
      @Override
      public PinotDataBuffer allocateDirect(long size, ByteOrder byteOrder) {
        return delegate.allocateDirect(size, byteOrder);
      }

      @Override
      public PinotDataBuffer mapFile(File file, boolean readOnly, long offset, long size, ByteOrder byteOrder)
          throws IOException {
        if (file.getName().equals("segment_metadata.bin")) {
          throw new RuntimeException("metadata mapping failed");
        }
        return delegate.mapFile(file, readOnly, offset, size, byteOrder);
      }
    });
    try {
      ImmutableSegment segment =
          ImmutableSegmentLoader.load(_segmentDirectory, new IndexLoadingConfig(instanceConfig, null, null), false);
      try {
        assertFalse(((SegmentMetadataImpl) segment.getSegmentMetadata()).isMapped());
        assertTrue(segment.getColumnNames().contains("daysSinceEpoch"));
      } finally {
        segment.destroy();
      }
    } finally {
      PinotDataBuffer.useFactory(delegate);
    }
  }

  @Test
  public void testMappedColumnReadsAfterClose()
      throws Exception {
    for (ReadMode readMode : List.of(ReadMode.mmap, ReadMode.heap)) {
      SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory, readMode);
      ColumnMetadata column = mapped.getColumnMetadataFor("daysSinceEpoch");
      mapped.close();
      expectThrows(IllegalStateException.class, column::getCardinality);
      expectThrows(IllegalStateException.class, column::getParentColumn);
      // Min/max reads skip the store monitor, but they still reject reads that start after close.
      MappedColumnMetadata mappedColumn = (MappedColumnMetadata) column;
      assertTrue(mappedColumn.isFixedWidth());
      expectThrows(IllegalStateException.class, column::getMinValue);
      expectThrows(IllegalStateException.class, column::getMaxValue);
      expectThrows(IllegalStateException.class, () -> mappedColumn.isOutsideFixedWidthRange(0, true, 0, true));
      expectThrows(IllegalStateException.class, () -> mappedColumn.isOutsideFixedWidthRange(List.of(0)));
    }
  }

  @DataProvider
  public Object[][] transformProvenance() {
    return new Object[][]{
        {"Groovy({x + '😀'.length()}, x)", 2, Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32])},
        {"plus(x, 1)", 1, null},
        {null, 1, null},
        {null, 2, null},
        {null, 999, null},
        {null, ColumnMetadata.UNAVAILABLE, null}
    };
  }

  @Test(dataProvider = "transformProvenance")
  public void testDetachedMappedMetadataPreservesServingColumnsAfterClose(@Nullable String transformFunction,
      int provenanceVersion, @Nullable String fingerprint)
      throws Exception {
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    SegmentMetadataImpl eager = new SegmentMetadataImpl(_segmentDirectory);
    String removedColumn = eager.getPhysicalColumnNames().stream()
        .filter(column -> !column.equals(eager.getTimeColumn())).findFirst().orElseThrow();
    String retainedColumn = eager.getPhysicalColumnNames().stream()
        .filter(column -> !column.equals(removedColumn)).findFirst().orElseThrow();
    setTransformProvenance(retainedColumn, transformFunction, provenanceVersion, fingerprint);
    SegmentMetadataImpl detached;
    int retainedCardinality;
    Map<IndexType<?, ?, ?>, Long> retainedIndexSizes;
    long retainedCrc;
    long retainedCreationTime;
    String virtualColumn = "virtualMetadataTest";
    File movedDirectory = new File(INDEX_DIR, _segmentDirectory.getName() + "-moved");
    try {
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
        ColumnMetadata retainedMetadata = mapped.getColumnMetadataFor(retainedColumn);
        assertTransformProvenance(retainedMetadata, transformFunction, provenanceVersion, fingerprint);
        retainedCardinality = retainedMetadata.getCardinality();
        retainedIndexSizes = ((MappedColumnMetadata) retainedMetadata).getIndexSizeMap();
        assertFalse(retainedIndexSizes.isEmpty());
        retainedCrc = mapped.getCrc();
        retainedCreationTime = mapped.getIndexCreationTime();
        mapped.removeColumn(removedColumn);
        DimensionFieldSpec virtualField = new DimensionFieldSpec(virtualColumn, FieldSpec.DataType.STRING, true);
        virtualField.setVirtualColumnProvider("test");
        ColumnMetadataImpl virtualMetadata = new ColumnMetadataImpl.Builder().setFieldSpec(virtualField)
            .setTotalDocs(mapped.getTotalDocs()).setCardinality(1).build();
        mapped.addVirtualColumnMetadata(virtualColumn, virtualMetadata);
        mapped.setZkCreationTime(42L);
        mapped.setZkPushTime(43L);
        Files.move(_segmentDirectory.toPath(), movedDirectory.toPath());
        detached = mapped.detachedCopy();
        assertNotSame(detached, mapped);
      }
      assertFalse(detached.isMapped());
      assertFalse(detached.getAllColumns().contains(removedColumn));
      assertNull(detached.getColumnMetadataFor(removedColumn));
      assertTrue(detached.getAllColumns().contains(virtualColumn));
      assertNotNull(detached.getSchema().getFieldSpecFor(virtualColumn));
      assertEquals(detached.getColumnMetadataFor(virtualColumn).getCardinality(), 1);
      assertEquals(detached.getColumnMetadataFor(retainedColumn).getCardinality(), retainedCardinality);
      assertTransformProvenance(detached.getColumnMetadataFor(retainedColumn), transformFunction, provenanceVersion,
          fingerprint);
      assertEquals(((ColumnMetadataImpl) detached.getColumnMetadataFor(retainedColumn)).getIndexSizeMap(),
          retainedIndexSizes);
      assertEquals(detached.getCrc(), retainedCrc);
      assertEquals(detached.getIndexCreationTime(), retainedCreationTime);
      assertEquals(detached.getZkCreationTime(), 42L);
      assertEquals(detached.getZkPushTime(), 43L);
    } finally {
      if (movedDirectory.exists()) {
        Files.move(movedDirectory.toPath(), _segmentDirectory.toPath());
      }
    }
  }

  @Test(dataProvider = "transformProvenance")
  public void testMappedMetadataPreservesProvenanceAcrossVersionRebuild(@Nullable String transformFunction,
      int provenanceVersion, @Nullable String fingerprint)
      throws Exception {
    String column = "daysSinceEpoch";
    setTransformProvenance(column, transformFunction, provenanceVersion, fingerprint);
    File properties = SegmentDirectoryPaths.findMetadataFile(_segmentDirectory);
    byte[] canonicalMetadata = Files.readAllBytes(properties.toPath());
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertTransformProvenance(mapped.getColumnMetadataFor(column), transformFunction, provenanceVersion, fingerprint);
    }

    File sidecar = new File(_segmentDirectory, "segment_metadata.bin");
    byte[] unsupportedVersion = Files.readAllBytes(sidecar.toPath());
    ByteBuffer header = ByteBuffer.wrap(unsupportedVersion).order(ByteOrder.BIG_ENDIAN);
    header.putInt(4, 2);
    header.putInt(40, sidecarCrc(unsupportedVersion));
    Files.write(sidecar.toPath(), unsupportedVersion);
    // Rebuild from canonical properties without losing the distinction between known absence and legacy provenance.
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertTransformProvenance(mapped.getColumnMetadataFor(column), transformFunction, provenanceVersion, fingerprint);
    }
    assertEquals(ByteBuffer.wrap(Files.readAllBytes(sidecar.toPath())).order(ByteOrder.BIG_ENDIAN).getInt(4), 3);
    assertEquals(Files.readAllBytes(properties.toPath()), canonicalMetadata);
  }

  /// The segment metadata JSON shows which expression generated a column, but not the provenance version or
  /// fingerprint, which are internal reload bookkeeping. Columns without a transform function report a null expression.
  @Test
  public void testColumnMetadataJsonExposesOnlyTransformFunction()
      throws Exception {
    String column = "daysSinceEpoch";
    String transformFunction = "Groovy({x + '😀'.length()}, x)";
    String fingerprint = Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[32]);
    setTransformProvenance(column, transformFunction, Column.DEPENDENCY_AWARE_TRANSFORM_PROVENANCE_VERSION,
        fingerprint);

    assertColumnJsonExposesOnlyTransformFunction(new SegmentMetadataImpl(_segmentDirectory), column, transformFunction);
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertColumnJsonExposesOnlyTransformFunction(mapped, column, transformFunction);
    }
  }

  private static void assertColumnJsonExposesOnlyTransformFunction(SegmentMetadataImpl metadata, String trackedColumn,
      String transformFunction) {
    assertEquals(metadata.getColumnMetadataFor(trackedColumn).getTransformFunctionProvenanceVersion(),
        Column.DEPENDENCY_AWARE_TRANSFORM_PROVENANCE_VERSION);
    JsonNode columns = metadata.toJson(null).get("columns");
    assertEquals(columns.size(), metadata.getAllColumns().size());
    boolean foundTrackedColumn = false;
    for (JsonNode columnJson : columns) {
      assertFalse(columnJson.has("transformFunctionProvenanceVersion"), columnJson.toString());
      assertFalse(columnJson.has("transformFunctionFingerprint"), columnJson.toString());
      assertTrue(columnJson.has("transformFunction"), columnJson.toString());
      if (columnJson.get("columnName").asText().equals(trackedColumn)) {
        assertEquals(columnJson.get("transformFunction").asText(), transformFunction);
        foundTrackedColumn = true;
      } else {
        assertTrue(columnJson.get("transformFunction").isNull(), columnJson.toString());
      }
    }
    assertTrue(foundTrackedColumn);
  }

  private void setTransformProvenance(String column, @Nullable String transformFunction, int provenanceVersion,
      @Nullable String fingerprint)
      throws Exception {
    File properties = SegmentDirectoryPaths.findMetadataFile(_segmentDirectory);
    PropertiesConfiguration config = CommonsConfigurationUtils.fromFile(properties);
    for (String key : List.of(Column.TRANSFORM_FUNCTION_BASE64, Column.TRANSFORM_FUNCTION_PROVENANCE_VERSION,
        Column.TRANSFORM_FUNCTION_FINGERPRINT)) {
      config.clearProperty(Column.getKeyFor(column, key));
    }
    if (transformFunction != null) {
      config.setProperty(Column.getKeyFor(column, Column.TRANSFORM_FUNCTION_BASE64),
          Base64.getEncoder().encodeToString(transformFunction.getBytes(StandardCharsets.UTF_8)));
    }
    if (provenanceVersion != ColumnMetadata.UNAVAILABLE) {
      config.setProperty(Column.getKeyFor(column, Column.TRANSFORM_FUNCTION_PROVENANCE_VERSION), provenanceVersion);
    }
    if (fingerprint != null) {
      config.setProperty(Column.getKeyFor(column, Column.TRANSFORM_FUNCTION_FINGERPRINT), fingerprint);
    }
    CommonsConfigurationUtils.saveToFile(config, properties);
  }

  private static void assertTransformProvenance(ColumnMetadata metadata, @Nullable String transformFunction,
      int provenanceVersion, @Nullable String fingerprint) {
    assertEquals(metadata.getTransformFunction(), transformFunction);
    assertEquals(metadata.getTransformFunctionProvenanceVersion(), provenanceVersion);
    assertEquals(metadata.getTransformFunctionFingerprint(), fingerprint);
  }

  @Test
  public void testMappedColumnRangeComparison()
      throws Exception {
    File segmentDir = Files.createTempDirectory("mapped-column-range").toFile();
    try {
      Files.writeString(new File(segmentDir, "metadata.properties").toPath(), """
          segment.name = mappedBounds
          segment.table.name = testTable
          segment.total.docs = 2
          segment.version = v1
          segment.dimension.column.names = ints,longs,doubles,floats,strings,uuids
          column.ints.columnType = DIMENSION
          column.ints.cardinality = 2
          column.ints.dataType = INT
          column.ints.maxValue = -7
          column.longs.columnType = DIMENSION
          column.longs.cardinality = 2
          column.longs.dataType = LONG
          column.longs.minValue = 9007199254740993
          column.longs.maxValue = 9007199254740994
          column.doubles.columnType = DIMENSION
          column.doubles.cardinality = 2
          column.doubles.dataType = DOUBLE
          column.doubles.minValue = -0.0
          column.doubles.maxValue = -0.0
          column.floats.columnType = DIMENSION
          column.floats.cardinality = 2
          column.floats.dataType = FLOAT
          column.floats.minValue = Infinity
          column.floats.maxValue = NaN
          column.strings.columnType = DIMENSION
          column.strings.cardinality = 2
          column.strings.dataType = STRING
          column.strings.minValue = beta
          column.strings.maxValue = beta
          column.uuids.columnType = DIMENSION
          column.uuids.cardinality = 2
          column.uuids.dataType = UUID
          column.uuids.minValue = 00000000000000000000000000000001
          column.uuids.maxValue = 00000000000000000000000000000001
          """);
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
        assertTrue(mapped.isMapped());
        assertTrue(((MappedColumnMetadata) mapped.getColumnMetadataFor("ints")).isFixedWidth());
        assertTrue(((MappedColumnMetadata) mapped.getColumnMetadataFor("doubles")).isFixedWidth());
        assertFalse(((MappedColumnMetadata) mapped.getColumnMetadataFor("strings")).isFixedWidth());
        assertFalse(((MappedColumnMetadata) mapped.getColumnMetadataFor("uuids")).isFixedWidth());
        DataSourceMetadata ints = getDataSourceMetadata(mapped, "ints");
        assertFalse(ints.isOutsideMinMaxRange(null, false, Integer.MIN_VALUE, true));
        assertFalse(ints.isOutsideMinMaxRange(-7, true, null, false));
        assertTrue(ints.isOutsideMinMaxRange(-7, false, null, false));
        assertTrue(ints.isOutsideMinMaxRange(List.of()));
        assertTrue(ints.isOutsideMinMaxRange(List.of(-6, 0)));
        assertFalse(ints.isOutsideMinMaxRange(List.of(-6, Integer.MIN_VALUE)));
        assertNull(ints.getMinValue());

        DataSourceMetadata longs = getDataSourceMetadata(mapped, "longs");
        long min = 9_007_199_254_740_993L;
        assertTrue(longs.isOutsideMinMaxRange(null, false, min - 1, true));
        assertTrue(longs.isOutsideMinMaxRange(null, false, min, false));
        assertFalse(longs.isOutsideMinMaxRange(null, false, min, true));
        assertTrue(longs.isOutsideMinMaxRange(min + 1, false, null, false));
        assertFalse(longs.isOutsideMinMaxRange(min + 1, true, null, false));
        assertTrue(longs.isOutsideMinMaxRange(List.of(min - 1, min + 2)));
        assertFalse(longs.isOutsideMinMaxRange(List.of(min - 1, min + 1)));
        Comparable<?> minimum = longs.getMinValue();
        assertEquals(minimum, Long.valueOf(min));
        assertEquals(longs.getMaxValue(), Long.valueOf(min + 1));
        assertNotSame(longs.getMinValue(), minimum);

        DataSourceMetadata doubles = getDataSourceMetadata(mapped, "doubles");
        assertTrue(doubles.isOutsideMinMaxRange(0.0d, true, 0.0d, true));
        assertFalse(doubles.isOutsideMinMaxRange(-0.0d, true, -0.0d, true));
        assertTrue(doubles.isOutsideMinMaxRange(List.of(0.0d)));
        assertFalse(doubles.isOutsideMinMaxRange(List.of(-0.0d)));
        assertEquals(doubles.getMinValue(), Double.valueOf(-0.0d));
        DataSourceMetadata floats = getDataSourceMetadata(mapped, "floats");
        assertTrue(floats.isOutsideMinMaxRange(null, false, Float.MAX_VALUE, true));
        assertFalse(floats.isOutsideMinMaxRange(Float.NaN, true, null, false));
        assertTrue(floats.isOutsideMinMaxRange(Float.NaN, false, null, false));
        assertTrue(floats.isOutsideMinMaxRange(List.of(Float.MAX_VALUE)));
        assertFalse(floats.isOutsideMinMaxRange(List.of(Float.POSITIVE_INFINITY)));
        assertFalse(floats.isOutsideMinMaxRange(List.of(Float.NaN)));

        DataSourceMetadata strings = getDataSourceMetadata(mapped, "strings");
        assertTrue(strings.isOutsideMinMaxRange(null, false, "beta", false));
        assertFalse(strings.isOutsideMinMaxRange("beta", true, "beta", true));
        assertTrue(strings.isOutsideMinMaxRange(List.of("alpha", "gamma")));
        assertFalse(strings.isOutsideMinMaxRange(List.of("alpha", "beta")));

        DataSourceMetadata uuids = getDataSourceMetadata(mapped, "uuids");
        Comparable<?> uuid = DataType.UUID.convertInternal("00000000-0000-0000-0000-000000000001");
        assertTrue(uuids.isOutsideMinMaxRange(null, false, uuid, false));
        assertFalse(uuids.isOutsideMinMaxRange(uuid, true, uuid, true));
        assertSame(uuids.getMinValue(), uuids.getMinValue());
      }
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  private static DataSourceMetadata getDataSourceMetadata(SegmentMetadataImpl metadata, String column) {
    return new ImmutableDataSource(metadata.getColumnMetadataFor(column), ColumnIndexContainer.Empty.INSTANCE)
        .getDataSourceMetadata();
  }

  @Test
  public void testMappedMetadataRoundTripAndRebuild()
      throws Exception {
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    File properties = SegmentDirectoryPaths.findMetadataFile(_segmentDirectory);
    Files.writeString(properties.toPath(), "\ncustom.escaped = alpha\\,beta\n", StandardCharsets.UTF_8,
        StandardOpenOption.APPEND);
    SegmentMetadataImpl eager = new SegmentMetadataImpl(_segmentDirectory);
    long mappings = PinotDataBuffer.getMmapBufferCount();
    File sidecar = new File(_segmentDirectory, "segment_metadata.bin");
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertTrue(mapped.isMapped());
      assertTrue(sidecar.isFile());
      assertEquals(mapped.getName(), eager.getName());
      assertEquals(mapped.getTotalDocs(), eager.getTotalDocs());
      assertEquals(mapped.getVersion(), eager.getVersion());
      assertEquals(mapped.getTimeColumn(), eager.getTimeColumn());
      assertEquals(mapped.getCustomMap(), eager.getCustomMap());
      assertEquals(mapped.getPhysicalColumnNames(), eager.getSchema().getPhysicalColumnNames());
      assertEquals(mapped.getAllColumns(), mapped.getSchema().getColumnNames());
      assertEquals(mapped.toJson(null), eager.toJson(null));
      for (String column : mapped.getPhysicalColumnNames()) {
        ColumnMetadata expected = eager.getColumnMetadataFor(column);
        ColumnMetadata actual = mapped.getColumnMetadataFor(column);
        assertTrue(actual instanceof MappedColumnMetadata);
        assertSame(mapped.getColumnMetadataFor(column), actual);
        assertEquals(actual.getFieldSpec(), expected.getFieldSpec(), column);
        assertEquals(actual.getCardinality(), expected.getCardinality(), column);
        assertEquals(actual.getMinValue(), expected.getMinValue(), column);
        assertEquals(actual.getMaxValue(), expected.getMaxValue(), column);
        assertEquals(actual.getNumIndexes(), expected.getNumIndexes(), column);
        assertEquals(((MappedColumnMetadata) actual).getIndexSizeMap(),
            ((ColumnMetadataImpl) expected).getIndexSizeMap(), column);
      }
      Set<String> columns = mapped.getAllColumns();
      assertSame(mapped.getAllColumns(), columns);
      String physicalColumn = mapped.getPhysicalColumnNames().stream()
          .filter(column -> !column.equals(mapped.getTimeColumn())).findFirst().orElseThrow();
      String virtualColumn = "virtualMetadataTest";
      mapped.addVirtualColumnMetadata(virtualColumn, mapped.getColumnMetadataFor(physicalColumn));
      assertTrue(mapped.getAllColumns().contains(virtualColumn));
      assertFalse(columns.contains(virtualColumn));
      mapped.removeColumn(virtualColumn);
      assertFalse(mapped.getAllColumns().contains(virtualColumn));
      mapped.removeColumn(physicalColumn);
      assertFalse(mapped.getAllColumns().contains(physicalColumn));
      assertTrue(columns.contains(physicalColumn));
    }
    assertEquals(PinotDataBuffer.getMmapBufferCount(), mappings);
    long directBuffers = PinotDataBuffer.getDirectBufferCount();
    try (SegmentMetadataImpl heap = SegmentMetadataImpl.loadMapped(_segmentDirectory, ReadMode.heap)) {
      assertEquals(heap.toJson(null), eager.toJson(null));
      assertEquals(PinotDataBuffer.getMmapBufferCount(), mappings);
      assertEquals(PinotDataBuffer.getDirectBufferCount(), directBuffers + 1);
    }
    assertEquals(PinotDataBuffer.getDirectBufferCount(), directBuffers);

    byte[] sidecarBytes = Files.readAllBytes(sidecar.toPath());
    assertEquals(ByteBuffer.wrap(sidecarBytes).order(ByteOrder.BIG_ENDIAN).getInt(40), sidecarCrc(sidecarBytes));

    // An invalid sidecar is regenerated from canonical metadata.properties.
    Files.write(sidecar.toPath(), new byte[]{1, 2, 3});
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertEquals(mapped.getTotalDocs(), eager.getTotalDocs());
    }
    // A source-only update invalidates a valid sidecar as well.
    Files.writeString(properties.toPath(), "\ncustom.mappedRefresh = yes\n", StandardCharsets.UTF_8,
        StandardOpenOption.APPEND);
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertEquals(mapped.getCustomMap().get("mappedRefresh"), "yes");
    }
    // A zero-sized local v3 index is still present; a root-only map does not supply eager or mapped index sizes.
    File indexMap = new File(new File(_segmentDirectory, "v3"), V1Constants.INDEX_MAP_FILE_NAME);
    PropertiesConfiguration indexConfig = CommonsConfigurationUtils.fromFile(indexMap);
    String sizeKey = CommonsConfigurationUtils.getKeys(indexConfig).stream()
        .filter(key -> ColumnIndexUtils.MAP_KEY_NAME_SIZE.equals(
            ColumnIndexUtils.parseIndexMapKeys(key, _segmentDirectory.getPath())[2])).findFirst().orElseThrow();
    String[] parsedKey = ColumnIndexUtils.parseIndexMapKeys(sizeKey, _segmentDirectory.getPath());
    indexConfig.setProperty(sizeKey, 0);
    CommonsConfigurationUtils.saveToFile(indexConfig, indexMap);
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      ColumnMetadata zeroSizedColumn = mapped.getColumnMetadataFor(parsedKey[0]);
      assertEquals(zeroSizedColumn.getIndexSizeFor(IndexService.getInstance().get(parsedKey[1])), 0L);
    }
    IndexService originalIndexService = IndexService.getInstance();
    Set<IndexPlugin<?>> plugins = new HashSet<>();
    for (IndexType<?, ?, ?> type : originalIndexService.getAllIndexes()) {
      if (!type.getId().equals(parsedKey[1])) {
        IndexPlugin<IndexType<?, ?, ?>> plugin = () -> type;
        plugins.add(plugin);
      }
    }
    try {
      IndexService.setInstance(new IndexService(plugins));
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
        assertEquals(mapped.getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
            originalIndexService.get(parsedKey[1])), ColumnMetadata.UNAVAILABLE);
      }
    } finally {
      IndexService.setInstance(originalIndexService);
    }
    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertEquals(mapped.getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
          originalIndexService.get(parsedKey[1])), 0L);
    }
    File staging = new File(INDEX_DIR, "mapped-staging");
    try {
      FileUtils.forceMkdir(staging);
      FileUtils.copyFile(properties, new File(staging, properties.getName()));
      File creationMeta = SegmentDirectoryPaths.findCreationMetaFile(_segmentDirectory);
      FileUtils.copyFile(creationMeta, new File(staging, creationMeta.getName()));
      indexConfig.setProperty(sizeKey, 123);
      CommonsConfigurationUtils.saveToFile(indexConfig, new File(staging, V1Constants.INDEX_MAP_FILE_NAME));
      SegmentMetadataImpl stagedEager = new SegmentMetadataImpl(staging);
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(staging)) {
        assertEquals(stagedEager.getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
            IndexService.getInstance().get(parsedKey[1])), ColumnMetadata.UNAVAILABLE);
        assertEquals(mapped.getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
            IndexService.getInstance().get(parsedKey[1])),
            ColumnMetadata.UNAVAILABLE);
      }
    } finally {
      FileUtils.deleteQuietly(staging);
    }
    assertEquals(PinotDataBuffer.getMmapBufferCount(), mappings);
  }

  @Test
  public void testMappedMetadataSubclass()
      throws Exception {
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    SegmentMetadataImpl eager = new SegmentMetadataImpl(_segmentDirectory);
    long mappings = PinotDataBuffer.getMmapBufferCount();
    try (MetadataOnlySegmentMetadata mapped = new MetadataOnlySegmentMetadata(_segmentDirectory)) {
      assertTrue(mapped.isMapped());
      assertNull(mapped.getIndexDir());
      assertEquals(mapped.getName(), eager.getName());
      assertEquals(mapped.getTotalDocs(), eager.getTotalDocs());
      assertEquals(mapped.getPhysicalColumnNames(), eager.getSchema().getPhysicalColumnNames());
      for (String column : mapped.getPhysicalColumnNames()) {
        ColumnMetadata actual = mapped.getColumnMetadataFor(column);
        assertTrue(actual instanceof MappedColumnMetadata, column);
        assertEquals(((MappedColumnMetadata) actual).getIndexSizeMap(),
            ((ColumnMetadataImpl) eager.getColumnMetadataFor(column)).getIndexSizeMap(), column);
      }
      SegmentMetadataImpl detached = mapped.detachedCopy();
      assertFalse(detached.isMapped());
      assertFalse(detached instanceof MetadataOnlySegmentMetadata);
      assertNull(detached.getIndexDir());
      assertEquals(detached.getTotalDocs(), eager.getTotalDocs());
    }
    assertEquals(PinotDataBuffer.getMmapBufferCount(), mappings);
  }

  @Test
  public void testServingLoadSwitchesAnySegmentDirectoryToMappedMetadata()
      throws Exception {
    InstanceDataManagerConfig instanceConfig = mock(InstanceDataManagerConfig.class);
    PinotConfiguration config = new PinotConfiguration();
    when(instanceConfig.getConfig()).thenReturn(config);
    for (boolean enabled : new boolean[]{true, false}) {
      config.setProperty(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, enabled);
      // Not a SegmentLocalFSDirectory: the switch is part of the SegmentDirectory contract.
      SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
      when(segmentDirectory.getSegmentMetadata()).thenReturn(
          new SegmentMetadataImpl("testTable", "emptySegment", new Schema(), System.currentTimeMillis()));
      ImmutableSegmentLoader.load(segmentDirectory, new IndexLoadingConfig(instanceConfig, null, null)).destroy();
      verify(segmentDirectory, times(enabled ? 1 : 0)).loadMappedMetadata();
    }
  }

  @Test
  public void testMappedMetadataIgnoresStaleEagerSnapshot()
      throws Exception {
    File properties = SegmentDirectoryPaths.findMetadataFile(_segmentDirectory);
    Files.writeString(properties.toPath(), "\ncustom.snapshotReuse = abc\n", StandardCharsets.UTF_8,
        StandardOpenOption.APPEND);
    SegmentMetadataImpl.EagerSnapshot snapshot = SegmentMetadataImpl.loadEagerSnapshot(_segmentDirectory);
    assertEquals(snapshot.getMetadata().getCustomMap().get("snapshotReuse"), "abc");
    String oldProperties = Files.readString(properties.toPath());
    Files.writeString(properties.toPath(), oldProperties.replace("custom.snapshotReuse = abc",
        "custom.snapshotReuse = xyz"));
    assertEquals(Files.size(properties.toPath()), oldProperties.getBytes(StandardCharsets.UTF_8).length);

    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory, ReadMode.mmap, snapshot)) {
      assertEquals(mapped.getCustomMap().get("snapshotReuse"), "xyz");
    }
  }

  @Test
  public void testMappedMetadataIgnoresStaleIndexMapSnapshot()
      throws Exception {
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    File indexMap = new File(new File(_segmentDirectory, "v3"), V1Constants.INDEX_MAP_FILE_NAME);
    PropertiesConfiguration indexConfig = CommonsConfigurationUtils.fromFile(indexMap);
    String sizeKey = CommonsConfigurationUtils.getKeys(indexConfig).stream()
        .filter(key -> ColumnIndexUtils.MAP_KEY_NAME_SIZE.equals(
            ColumnIndexUtils.parseIndexMapKeys(key, _segmentDirectory.getPath())[2])).findFirst().orElseThrow();
    String[] parsedKey = ColumnIndexUtils.parseIndexMapKeys(sizeKey, _segmentDirectory.getPath());
    indexConfig.setProperty(sizeKey, 111);
    CommonsConfigurationUtils.saveToFile(indexConfig, indexMap);
    SegmentMetadataImpl.EagerSnapshot snapshot = SegmentMetadataImpl.loadEagerSnapshot(_segmentDirectory);
    assertEquals(snapshot.getMetadata().getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
        IndexService.getInstance().get(parsedKey[1])), 111L);
    long oldSize = Files.size(indexMap.toPath());
    indexConfig.setProperty(sizeKey, 222);
    CommonsConfigurationUtils.saveToFile(indexConfig, indexMap);
    assertEquals(Files.size(indexMap.toPath()), oldSize);

    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory, ReadMode.mmap, snapshot)) {
      assertEquals(mapped.getColumnMetadataFor(parsedKey[0]).getIndexSizeFor(
          IndexService.getInstance().get(parsedKey[1])), 222L);
    }
  }

  @Test
  public void testReloadMetadataDropsEagerSnapshot()
      throws Exception {
    File properties = SegmentDirectoryPaths.findMetadataFile(_segmentDirectory);
    SegmentMetadataImpl.EagerSnapshot snapshot = SegmentMetadataImpl.loadEagerSnapshot(_segmentDirectory);
    try (SegmentLocalFSDirectory directory = new SegmentLocalFSDirectory(_segmentDirectory, snapshot, ReadMode.mmap,
        null)) {
      Files.writeString(properties.toPath(), "\ncustom.reloadedSnapshot = yes\n", StandardCharsets.UTF_8,
          StandardOpenOption.APPEND);
      directory.reloadMetadata();
      directory.loadMappedMetadata();
      assertEquals(directory.getSegmentMetadata().getCustomMap().get("reloadedSnapshot"), "yes");
    }
  }

  @Test
  public void testMappedMetadataRebuildsChecksumValidInvalidFieldSpec()
      throws Exception {
    new SegmentV1V2ToV3FormatConverter().convert(_segmentDirectory);
    File sidecar = new File(_segmentDirectory, "segment_metadata.bin");
    try (SegmentMetadataImpl ignored = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertTrue(ignored.isMapped());
    }
    byte[] bytes = Files.readAllBytes(sidecar.toPath());
    ByteBuffer header = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
    int fieldSpecOffset = header.getInt(header.getInt(56) + 8);
    assertEquals(bytes[fieldSpecOffset], (byte) '{');
    bytes[fieldSpecOffset] = '!';
    header.putInt(40, sidecarCrc(bytes));
    Files.write(sidecar.toPath(), bytes);

    try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(_segmentDirectory)) {
      assertTrue(mapped.isMapped());
    }
    assertEquals(Files.readAllBytes(sidecar.toPath())[fieldSpecOffset], (byte) '{');
  }

  @Test
  public void testMappedLegacyTimeFieldSpecAndVersionRebuild()
      throws Exception {
    File segmentDir = Files.createTempDirectory("mapped-legacy-time").toFile();
    try {
      Files.writeString(new File(segmentDir, "metadata.properties").toPath(),
          "segment.name = legacyTime\n"
              + "segment.table.name = testTable\n"
              + "segment.total.docs = 0\n"
              + "segment.version = v1\n"
              + "segment.time.column.name = timestamp\n"
              + "segment.time.unit = MILLISECONDS\n"
              + "segment.complex.column.names = parent\n"
              + "column.timestamp.columnType = TIME\n"
              + "column.timestamp.dataType = LONG\n"
              + "column.parent.columnType = COMPLEX\n"
              + "column.parent.dataType = OPEN_STRUCT\n"
              + "column.parent.complexChildFieldNames = ts\n"
              + "column.parent$$ts.columnType = TIME\n"
              + "column.parent$$ts.dataType = LONG\n");
      SegmentMetadataImpl eager = new SegmentMetadataImpl(segmentDir);
      ComplexFieldSpec parent = (ComplexFieldSpec) eager.getColumnMetadataFor("parent").getFieldSpec();
      assertEquals(parent.getChildFieldSpec("ts").getFieldType(), FieldSpec.FieldType.TIME);
      File sidecar = new File(segmentDir, "segment_metadata.bin");
      for (int i = 0; i < 2; i++) {
        try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
          assertEquals(mapped.getColumnMetadataFor("timestamp").getFieldSpec().getFieldType(),
              FieldSpec.FieldType.TIME);
          assertEquals(mapped.getSchema(), eager.getSchema());
        }
      }
      // An unsupported sidecar version, such as a version 2 file without transform provenance, must rebuild from
      // canonical metadata.
      byte[] unsupportedVersion = Files.readAllBytes(sidecar.toPath());
      ByteBuffer header = ByteBuffer.wrap(unsupportedVersion).order(ByteOrder.BIG_ENDIAN);
      header.putInt(4, 2);
      header.putInt(40, sidecarCrc(unsupportedVersion));
      Files.write(sidecar.toPath(), unsupportedVersion);
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
        assertEquals(mapped.getSchema(), eager.getSchema());
      }
      assertEquals(ByteBuffer.wrap(Files.readAllBytes(sidecar.toPath())).order(ByteOrder.BIG_ENDIAN).getInt(4), 3);
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  @Test
  public void testMappedDecimalDefaultNullValuesPreservePrecision()
      throws Exception {
    File segmentDir = Files.createTempDirectory("mapped-decimal-defaults").toFile();
    try {
      Files.writeString(new File(segmentDir, "metadata.properties").toPath(),
          "segment.name = decimalDefaults\n"
              + "segment.table.name = testTable\n"
              + "segment.total.docs = 0\n"
              + "segment.version = v1\n"
              + "segment.dimension.column.names = scaled, precise\n"
              + "column.scaled.columnType = DIMENSION\n"
              + "column.scaled.dataType = BIG_DECIMAL\n"
              + "column.scaled.defaultNullValue = 1.10\n"
              + "column.precise.columnType = DIMENSION\n"
              + "column.precise.dataType = BIG_DECIMAL\n"
              + "column.precise.defaultNullValue = 12345678901234567890.123456789\n");
      SegmentMetadataImpl eager = new SegmentMetadataImpl(segmentDir);
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
        for (String column : List.of("scaled", "precise")) {
          FieldSpec expected = eager.getColumnMetadataFor(column).getFieldSpec();
          FieldSpec actual = mapped.getColumnMetadataFor(column).getFieldSpec();
          assertEquals(actual, expected);
          assertEquals(actual.getDefaultNullValueString(), expected.getDefaultNullValueString());
        }
        assertEquals(mapped.getColumnMetadataFor("scaled").getFieldSpec().getDefaultNullValueString(), "1.10");
        assertEquals(mapped.getColumnMetadataFor("precise").getFieldSpec().getDefaultNullValueString(),
            "12345678901234567890.123456789");
      }
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  @Test
  public void testMappedTimestampDefaultNullValuesPreserveInstantAcrossTimeZones()
      throws Exception {
    File segmentDir = Files.createTempDirectory("mapped-timestamp-defaults").toFile();
    TimeZone originalTimeZone = TimeZone.getDefault();
    long defaultValue = 1730622600000L; // 2024-11-03 01:30 in the first hour of the Los Angeles DST overlap.
    try {
      Files.writeString(new File(segmentDir, "metadata.properties").toPath(),
          "segment.name = timestampDefaults\n"
              + "segment.table.name = testTable\n"
              + "segment.total.docs = 0\n"
              + "segment.version = v1\n"
              + "segment.dimension.column.names = timestamp\n"
              + "segment.complex.column.names = parent\n"
              + "column.timestamp.columnType = DIMENSION\n"
              + "column.timestamp.dataType = TIMESTAMP\n"
              + "column.timestamp.defaultNullValue = " + defaultValue + "\n"
              + "column.parent.columnType = COMPLEX\n"
              + "column.parent.dataType = OPEN_STRUCT\n"
              + "column.parent.complexChildFieldNames = ts\n"
              + "column.parent$$ts.columnType = DIMENSION\n"
              + "column.parent$$ts.dataType = TIMESTAMP\n"
              + "column.parent$$ts.defaultNullValue = " + defaultValue + "\n");
      TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));
      SegmentMetadataImpl eager = new SegmentMetadataImpl(segmentDir);
      for (String timeZone : List.of("America/Los_Angeles", "UTC")) {
        TimeZone.setDefault(TimeZone.getTimeZone(timeZone));
        try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
          FieldSpec timestamp = mapped.getColumnMetadataFor("timestamp").getFieldSpec();
          FieldSpec child = ((ComplexFieldSpec) mapped.getColumnMetadataFor("parent").getFieldSpec())
              .getChildFieldSpec("ts");
          assertEquals(timestamp.getDefaultNullValue(), defaultValue);
          assertEquals(child.getDefaultNullValue(), defaultValue);
          assertEquals(mapped.getSchema(), eager.getSchema());
        }
      }
    } finally {
      TimeZone.setDefault(originalTimeZone);
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  private static int sidecarCrc(byte[] bytes) {
    byte[] withZeroedSlot = Arrays.copyOf(bytes, bytes.length);
    ByteBuffer.wrap(withZeroedSlot).order(ByteOrder.BIG_ENDIAN).putInt(40, 0);
    CRC32C crc = new CRC32C();
    crc.update(withZeroedSlot, 0, withZeroedSlot.length);
    return (int) crc.getValue();
  }

  /// A server holds one column-metadata graph per loaded segment, so the per-column strings and default null values
  /// are shared: two loads of the same metadata alias one interned column name (as the map key, the FieldSpec name and
  /// the Schema entry) and hold the static FieldSpec default constant rather than a box parsed from the literal the
  /// segment creator wrote, while the specs stay equal to the schema the segment was built from.
  @Test
  public void testColumnStringsAndDefaultsSharedAcrossLoads()
      throws Exception {
    SegmentMetadataImpl first = new SegmentMetadataImpl(_segmentDirectory);
    SegmentMetadataImpl second = new SegmentMetadataImpl(_segmentDirectory);
    assertEquals(first.getTimeColumn(), "daysSinceEpoch");
    assertSame(first.getTimeColumn(), second.getTimeColumn());
    assertSame(first.getTimeColumn(), first.getColumnMetadataMap().ceilingKey(first.getTimeColumn()));
    assertEquals(first.getColumnMetadataMap().keySet(), second.getColumnMetadataMap().keySet());
    assertSame(first.getColumnMetadataMap().firstKey(), second.getColumnMetadataMap().firstKey());
    assertSame(first.getSchema().getDimensionNames().get(0), second.getSchema().getDimensionNames().get(0));
    Iterator<String> secondKeys = second.getColumnMetadataMap().keySet().iterator();
    for (String column : first.getColumnMetadataMap().keySet()) {
      assertSame(column, secondKeys.next());
      FieldSpec fieldSpec = first.getColumnMetadataFor(column).getFieldSpec();
      assertSame(fieldSpec.getName(), column, column);
      assertSame(fieldSpec.getName(), second.getColumnMetadataFor(column).getFieldSpec().getName(), column);
      assertSame(first.getSchema().getFieldSpecFor(column).getName(), column, column);
      assertSame(fieldSpec.getDefaultNullValue(),
          FieldSpec.getDefaultNullValue(fieldSpec.getFieldType(), fieldSpec.getDataType(), null), column);
    }
    Schema inputSchema = SegmentTestUtils.extractSchemaFromAvroWithoutTime(_avroFile);
    for (FieldSpec inputFieldSpec : inputSchema.getAllFieldSpecs()) {
      assertEquals(first.getSchema().getFieldSpecFor(inputFieldSpec.getName()), inputFieldSpec);
    }
  }

  /// OPEN_STRUCT children carry an explicit column name and a parent column in `metadata.properties`; both come back
  /// as the interned instances, so the child's parent name is the very String that keys the parent column.
  @Test
  public void testOpenStructChildStringsShared()
      throws Exception {
    String parent = "metrics";
    File segmentDir = buildOpenStructSegment(parent);
    try {
      SegmentMetadataImpl first = new SegmentMetadataImpl(segmentDir);
      SegmentMetadataImpl second = new SegmentMetadataImpl(segmentDir);
      assertNull(first.getTimeColumn());
      assertNull(second.getTimeColumn());
      String parentKey = first.getColumnMetadataMap().ceilingKey(parent);
      assertEquals(parentKey, parent);
      assertSame(parentKey, second.getColumnMetadataMap().ceilingKey(parent));
      String child = OpenStructNaming.materializedColumnName(parent, "cpu");
      ColumnMetadataImpl firstChild = (ColumnMetadataImpl) first.getColumnMetadataFor(child);
      ColumnMetadataImpl secondChild = (ColumnMetadataImpl) second.getColumnMetadataFor(child);
      assertEquals(firstChild.getParentColumn(), parent);
      assertSame(firstChild.getParentColumn(), parentKey);
      assertSame(firstChild.getParentColumn(), secondChild.getParentColumn());
      assertSame(firstChild.getFieldSpec().getName(), secondChild.getFieldSpec().getName());
      assertSame(firstChild.getFieldSpec().getDefaultNullValue(), FieldSpec.DEFAULT_DIMENSION_NULL_VALUE_OF_DOUBLE);
      ComplexFieldSpec firstParent = (ComplexFieldSpec) first.getColumnMetadataFor(parent).getFieldSpec();
      ComplexFieldSpec secondParent = (ComplexFieldSpec) second.getColumnMetadataFor(parent).getFieldSpec();
      assertEquals(firstParent.getChildFieldSpecs().keySet(), Set.of("views", "cpu", "host"));
      for (Map.Entry<String, FieldSpec> entry : firstParent.getChildFieldSpecs().entrySet()) {
        FieldSpec childSpec = entry.getValue();
        assertSame(childSpec.getName(), entry.getKey());
        assertSame(childSpec.getName(), secondParent.getChildFieldSpec(entry.getKey()).getName());
        assertSame(childSpec.getDefaultNullValue(),
            FieldSpec.getDefaultNullValue(childSpec.getFieldType(), childSpec.getDataType(), null));
      }
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  /// Every segment of a table parses the same column definitions, so the FieldSpecs are interned: two loads alias one
  /// instance per column, in the column metadata and in the segment Schema alike, while the Schema object itself stays
  /// per segment and the specs stay equal to the schema the segment was built from.
  @Test
  public void testFieldSpecsSharedAcrossLoads()
      throws Exception {
    SegmentMetadataImpl first = new SegmentMetadataImpl(_segmentDirectory);
    SegmentMetadataImpl second = new SegmentMetadataImpl(_segmentDirectory);
    assertEquals(first.getSchema(), second.getSchema());
    assertNotSame(first.getSchema(), second.getSchema());
    for (String column : first.getColumnMetadataMap().keySet()) {
      FieldSpec fieldSpec = first.getColumnMetadataFor(column).getFieldSpec();
      assertSame(second.getColumnMetadataFor(column).getFieldSpec(), fieldSpec, column);
      assertSame(first.getSchema().getFieldSpecFor(column), fieldSpec, column);
      assertSame(second.getSchema().getFieldSpecFor(column), fieldSpec, column);
    }
    SegmentMetadataImpl reloaded = new SegmentMetadataImpl(_segmentDirectory);
    for (String column : second.getColumnMetadataMap().keySet()) {
      assertSame(reloaded.getColumnMetadataFor(column).getFieldSpec(),
          second.getColumnMetadataFor(column).getFieldSpec(), column);
    }
    Schema inputSchema = SegmentTestUtils.extractSchemaFromAvroWithoutTime(_avroFile);
    for (FieldSpec inputFieldSpec : inputSchema.getAllFieldSpecs()) {
      assertEquals(first.getSchema().getFieldSpecFor(inputFieldSpec.getName()), inputFieldSpec);
    }

    // Only the specs are shared: removing a column from one segment's schema leaves the other segment intact.
    String column = first.getColumnMetadataMap().firstKey();
    first.getSchema().removeField(column);
    assertNull(first.getSchema().getFieldSpecFor(column));
    assertNotNull(second.getSchema().getFieldSpecFor(column));
    assertSame(second.getSchema().getFieldSpecFor(column), second.getColumnMetadataFor(column).getFieldSpec());
  }

  /// A COMPLEX parent retains its own child map, but its children and the materialized child columns are interned.
  @Test
  public void testOpenStructChildSpecsSharedButParentIsNot()
      throws Exception {
    String parent = "metrics";
    File segmentDir = buildOpenStructSegment(parent);
    try {
      SegmentMetadataImpl first = new SegmentMetadataImpl(segmentDir);
      SegmentMetadataImpl second = new SegmentMetadataImpl(segmentDir);
      ComplexFieldSpec firstParent = (ComplexFieldSpec) first.getColumnMetadataFor(parent).getFieldSpec();
      ComplexFieldSpec secondParent = (ComplexFieldSpec) second.getColumnMetadataFor(parent).getFieldSpec();
      assertNotSame(secondParent, firstParent);
      assertEquals(secondParent.getChildFieldSpecs(), firstParent.getChildFieldSpecs());
      for (Map.Entry<String, FieldSpec> entry : firstParent.getChildFieldSpecs().entrySet()) {
        assertSame(secondParent.getChildFieldSpec(entry.getKey()), entry.getValue(), entry.getKey());
      }
      String child = OpenStructNaming.materializedColumnName(parent, "cpu");
      assertSame(second.getColumnMetadataFor(child).getFieldSpec(), first.getColumnMetadataFor(child).getFieldSpec());
      assertSame(second.getColumnMetadataFor("dim").getFieldSpec(), first.getColumnMetadataFor("dim").getFieldSpec());
      try (SegmentMetadataImpl mapped = SegmentMetadataImpl.loadMapped(segmentDir)) {
        assertEquals(mapped.toJson(null), first.toJson(null));
        ColumnMetadata eagerParent = first.getColumnMetadataFor(parent);
        ColumnMetadata mappedParent = mapped.getColumnMetadataFor(parent);
        assertEquals(mappedParent.getFieldSpec(), eagerParent.getFieldSpec());
        assertEquals(mappedParent.getSparseKeys(), eagerParent.getSparseKeys());
        assertEquals(mappedParent.getSparseMultiValueKeys(), eagerParent.getSparseMultiValueKeys());
        assertEquals(mappedParent.getSparseKeyTypes(), eagerParent.getSparseKeyTypes());
        ColumnMetadata mappedChild = mapped.getColumnMetadataFor(child);
        assertEquals(mappedChild.getFieldSpec(), first.getColumnMetadataFor(child).getFieldSpec());
        assertEquals(mappedChild.isMaterializedChild(), first.getColumnMetadataFor(child).isMaterializedChild());
        assertEquals(mappedChild.getParentColumn(), first.getColumnMetadataFor(child).getParentColumn());
      }
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  @DataProvider(name = "streamOffsets")
  public Object[][] streamOffsets() {
    return new Object[][]{
        // testCase, start offset, end offset
        // Kafka offsets are numbers
        {"kafka", "100", "200"},
        // Kinesis offsets are JSON strings
        {"kinesis", "{\"shardId-000000000000\":\"100\"}", "{\"shardId-000000000000\":\"200\"}"},
        // The offsets of a custom stream are opaque strings which can contain commas, with or without whitespace
        {"commas", "p0,100", "p0,200"},
        {"commasAndWhitespace", "{p0=100, p1=110}", "{p0=200, p1=210}"},
        {"commasOnly", ",", ",,"},
        // Backslashes, along with commas as long as no backslash is followed by another one or by a comma
        {"escapedQuote", "{\"k\":\"a\\\"b\",\"c\":1}", "{\"k\":\"a\\\"b\",\"c\":2}"},
        {"backslashes", "a\\b,c\\", "\\\\"},
        // A `${` without a later `}` is not a variable reference
        {"unclosedVariable", "p0,100${open", "}${"},
        // Only one of the offsets
        {"startOffsetOnly", "100", null},
        {"endOffsetOnly", null, "200"}
    };
  }

  /// A stream offset is an opaque string, which must be read back the way it was given when the segment was built.
  @Test(dataProvider = "streamOffsets")
  public void testStreamOffsets(String testCase, @Nullable String startOffset, @Nullable String endOffset)
      throws Exception {
    File segmentDir = buildSegmentWithStreamOffsets(testCase, startOffset, endOffset);
    try {
      SegmentMetadataImpl metadata = new SegmentMetadataImpl(segmentDir);
      assertEquals(metadata.getStartOffset(), startOffset);
      assertEquals(metadata.getEndOffset(), endOffset);

      // Older versions read the offsets as plain strings, and must get them in full as well
      PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(segmentDir);
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET, null), startOffset);
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET, null), endOffset);

      // So a rewrite keeps them
      for (String offset : new String[]{startOffset, endOffset}) {
        if (offset != null) {
          assertTrue(SegmentMetadataUtils.isStreamOffsetPreserved(offset), offset);
        }
      }
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  @DataProvider(name = "streamOffsetsNotPreserved")
  public Object[][] streamOffsetsNotPreserved() {
    return new Object[][]{
        // testCase, offset
        {"variable", "p0,${segment.name},100"},
        {"leadingWhitespace", " 100"},
        {"trailingWhitespace", "100 "},
        {"escapedBackslash", "{\"k\":\"a\\\\b\",\"c\":1}"},
        {"backslashBeforeComma", "p0\\,100"},
        {"supplementaryCharacter", "p0\uD83D\uDE00"}
    };
  }

  /// A stream offset which a segment build does not keep exactly for every version is not kept by a rewrite either,
  /// see [SegmentMetadataUtils#isStreamOffsetPreserved].
  @Test(dataProvider = "streamOffsetsNotPreserved")
  public void testStreamOffsetsNotPreserved(String testCase, String offset)
      throws Exception {
    File segmentDir = buildSegmentWithStreamOffsets(testCase, offset, offset);
    try {
      SegmentMetadataImpl metadata = new SegmentMetadataImpl(segmentDir);
      PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(segmentDir);
      String oldVersionStartOffset =
          properties.getString(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET, null);
      assertTrue(!offset.equals(metadata.getStartOffset()) || !offset.equals(oldVersionStartOffset),
          metadata.getStartOffset() + " / " + oldVersionStartOffset);
      assertFalse(SegmentMetadataUtils.isStreamOffsetPreserved(offset));
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  /// A stream offset is read as it is stored, while reading it as a plain string, the way older versions do,
  /// interpolates variables in it. A rewrite does not keep such an offset, see
  /// [SegmentMetadataUtils#isStreamOffsetPreserved].
  @Test
  public void testStreamOffsetsNotInterpolated()
      throws Exception {
    String startOffset = "p0,${segment.name},100";
    String endOffset = "${segment.name}";
    File segmentDir = buildSegmentWithStreamOffsets("notInterpolated", startOffset, endOffset);
    try {
      SegmentMetadataImpl metadata = new SegmentMetadataImpl(segmentDir);
      assertEquals(metadata.getStartOffset(), startOffset);
      assertEquals(metadata.getEndOffset(), endOffset);

      PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(segmentDir);
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET),
          "p0,streamOffsetsSegment,100");
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET), "streamOffsetsSegment");
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  /// Segments used to be written with a stream offset split into a list on its commas, where reading it as a plain
  /// string returns only the part before the first comma. The offsets of such a segment must be put back together.
  @Test
  public void testStreamOffsetsSplitIntoList()
      throws Exception {
    String startOffset = "p0,100";
    String endOffset = "p0,200,";
    File segmentDir = buildSegmentWithStreamOffsets("splitIntoList", startOffset, endOffset);
    try {
      // Set the offsets as is, the way they used to be written
      PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(segmentDir);
      properties.setProperty(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET, startOffset);
      properties.setProperty(V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET, endOffset);
      SegmentMetadataUtils.savePropertiesConfiguration(properties, segmentDir);
      properties = SegmentMetadataUtils.getPropertiesConfiguration(segmentDir);
      assertEquals(properties.getList(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET), List.of("p0", "100"));
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET), "p0");
      assertEquals(properties.getList(V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET),
          List.of("p0", "200", ""));
      assertEquals(properties.getString(V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET), "p0");

      SegmentMetadataImpl metadata = new SegmentMetadataImpl(segmentDir);
      assertEquals(metadata.getStartOffset(), startOffset);
      assertEquals(metadata.getEndOffset(), endOffset);
    } finally {
      FileUtils.deleteQuietly(segmentDir);
    }
  }

  /// Builds a small segment that records the given stream start/end offsets, the way a committed realtime segment
  /// does.
  private static File buildSegmentWithStreamOffsets(String testCase, @Nullable String startOffset,
      @Nullable String endOffset)
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testStreamOffsets")
        .addSingleValueDimension("dim", FieldSpec.DataType.INT)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("testStreamOffsets").build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(new File(INDEX_DIR, "streamOffsets-" + testCase).getAbsolutePath());
    config.setSegmentName("streamOffsetsSegment");
    SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
    segmentZKPropsConfig.setStartOffset(startOffset);
    segmentZKPropsConfig.setEndOffset(endOffset);
    config.setSegmentZKPropsConfig(segmentZKPropsConfig);
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      GenericRow row = new GenericRow();
      row.putValue("dim", i);
      rows.add(row);
    }
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return driver.getOutputDirectory();
  }

  private static File buildOpenStructSegment(String parent)
      throws Exception {
    Map<String, FieldSpec> children = new HashMap<>();
    children.put("views", new DimensionFieldSpec("views", FieldSpec.DataType.LONG, true));
    children.put("cpu", new DimensionFieldSpec("cpu", FieldSpec.DataType.DOUBLE, true));
    children.put("host", new DimensionFieldSpec("host", FieldSpec.DataType.STRING, true));
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testOpenStruct")
        .addField(new ComplexFieldSpec(parent, FieldSpec.DataType.OPEN_STRUCT, true, children))
        .addSingleValueDimension("dim", FieldSpec.DataType.STRING)
        .build();
    OpenStructIndexConfig openStructConfig =
        new OpenStructIndexConfig(false, null, 3, Set.of("views", "cpu", "host"), 0.5, List.of(), null);
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("open_struct", JsonUtils.objectToJsonNode(openStructConfig));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testOpenStruct")
        .setFieldConfigList(List.of(new FieldConfig.Builder(parent).withIndexes(indexes).build())).build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(new File(INDEX_DIR, "openStruct").getAbsolutePath());
    config.setSegmentName("openStructSegment");
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      GenericRow row = new GenericRow();
      Map<String, Object> metrics = new HashMap<>();
      metrics.put("views", (long) i);
      metrics.put("cpu", i * 0.5);
      metrics.put("host", "host-" + i);
      row.putValue(parent, metrics);
      row.putValue("dim", "val-" + i);
      rows.add(row);
    }
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return driver.getOutputDirectory();
  }

  /// Reports no index directory, as metadata staged apart from a segment's index files would.
  private static final class MetadataOnlySegmentMetadata extends SegmentMetadataImpl {
    MetadataOnlySegmentMetadata(File metadataDir)
        throws IOException, ConfigurationException {
      super(metadataDir, ReadMode.mmap, null);
    }

    @Override
    public File getIndexDir() {
      return null;
    }
  }
}
