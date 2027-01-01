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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.loader.SegmentPreProcessor;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.store.SegmentLocalFSDirectory;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottler;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Column;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// A MAP column that preprocessing added to a segment records its default in the segment metadata. Preprocessing
/// compares it with the default in the schema and rebuilds the column when they differ, so the default must read back
/// as written, or every load rebuilds the column.
public class MapColumnDefaultValueTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), MapColumnDefaultValueTest.class.getSimpleName());
  private static final File INDEX_DIR = new File(TEMP_DIR, SEGMENT_NAME);
  private static final String ID_COLUMN = "id";
  private static final String MAP_COLUMN = "attrs";
  // Adds the MAP column to a segment built without it, with rows that don't depend on its default
  private static final TableConfig TABLE_CONFIG = createTableConfig();
  private static final SegmentOperationsThrottlerSet THROTTLER =
      new SegmentOperationsThrottlerSet(new SegmentOperationsThrottler(1, 2, true),
          new SegmentOperationsThrottler(1, 2, true), new SegmentOperationsThrottler(1, 2, true),
          new SegmentOperationsThrottler(1, 2, true));

  private static TableConfig createTableConfig() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig(MAP_COLUMN, "jsonStringToMap('{}')")));
    return new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of(MAP_COLUMN))
        .build();
  }

  @DataProvider(name = "segmentVersions")
  public Object[][] segmentVersions() {
    return new Object[][]{{SegmentVersion.v1}, {SegmentVersion.v3}};
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  /// The metadata file splits values on commas, escapes backslashes, interpolates variables, and cannot hold surrogate
  /// characters, which an emoji is made of. None of them may change the default or keep it from being recorded.
  @Test(dataProvider = "segmentVersions")
  public void testDefaultValueReadsBackAsWritten(SegmentVersion segmentVersion)
      throws Exception {
    for (Map<String, Object> defaultValue : List.<Map<String, Object>>of(
        Map.of("k1", "a,b", "k2", "back\\slash \"quote\" x\\,y ${notAVariable}"),
        Map.of("k", "\uD83D\uDE00, caf\u00E9"), Map.of("\uD83D\uDE00", "emoji key"))) {
      buildSegmentWithoutMapColumn(segmentVersion);
      Schema schema = createSchema(DataType.STRING, defaultValue);
      assertTrue(processIfNeeded(schema));
      assertEquals(getMapFieldSpecInMetadata().getDefaultNullValue(), defaultValue);
      assertFalse(processIfNeeded(schema), "Rebuilt again for default: " + defaultValue);
    }
  }

  /// Each change of the default, back to the empty map included, or of the value type must rebuild the column once.
  @Test(dataProvider = "segmentVersions")
  public void testChangedDefaultOrValueTypeRebuildsOnce(SegmentVersion segmentVersion)
      throws Exception {
    buildSegmentWithoutMapColumn(segmentVersion);
    for (Schema schema : List.of(createSchema(DataType.STRING, Map.of("k", "v1")),
        createSchema(DataType.STRING, Map.of("k", "v2")), createSchema(DataType.STRING, null),
        createSchema(DataType.INT, null))) {
      assertTrue(processIfNeeded(schema));
      assertEquals(getMapFieldSpecInMetadata(), schema.getFieldSpecFor(MAP_COLUMN));
      assertFalse(processIfNeeded(schema));
    }
  }

  /// Earlier releases wrote the default unescaped. It reads back when the list delimiter only split it. A backslash
  /// before a comma is lost, which leaves invalid JSON: the column is rebuilt once, which writes the default escaped.
  @Test(dataProvider = "segmentVersions")
  public void testUnescapedDefaultValueFromEarlierRelease(SegmentVersion segmentVersion)
      throws Exception {
    buildSegmentWithoutMapColumn(segmentVersion);
    Schema schema = createSchema(DataType.STRING, Map.of("k1", "a,b", "k2", "c"));
    assertTrue(processIfNeeded(schema));
    writeUnescapedDefaultValue(schema);
    assertFalse(processIfNeeded(schema));

    schema = createSchema(DataType.STRING, Map.of("k", "x\\,y"));
    assertTrue(processIfNeeded(schema));
    writeUnescapedDefaultValue(schema);
    assertTrue(processIfNeeded(schema));
    assertFalse(processIfNeeded(schema));
  }

  private static void buildSegmentWithoutMapColumn(SegmentVersion segmentVersion)
      throws Exception {
    FileUtils.deleteQuietly(TEMP_DIR);
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      GenericRow row = new GenericRow();
      row.putValue(ID_COLUMN, i);
      rows.add(row);
    }
    SegmentGeneratorConfig config =
        new SegmentGeneratorConfig(new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build(),
            new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
                .addSingleValueDimension(ID_COLUMN, DataType.INT)
                .build());
    config.setOutDir(TEMP_DIR.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    config.setSegmentVersion(segmentVersion);
    new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
  }

  private static Schema createSchema(DataType valueType, @Nullable Map<String, Object> defaultValue) {
    ComplexFieldSpec mapFieldSpec = new ComplexFieldSpec(MAP_COLUMN, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD, new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, valueType, true)));
    mapFieldSpec.setDefaultNullValue(defaultValue);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(ID_COLUMN, DataType.INT)
        .build();
    schema.addField(mapFieldSpec);
    return schema;
  }

  /// Loads the segment for preprocessing afresh, as a server does, and returns whether there was anything to do.
  private static boolean processIfNeeded(Schema schema)
      throws Exception {
    try (SegmentDirectory segmentDirectory = new SegmentLocalFSDirectory(INDEX_DIR, ReadMode.mmap);
        SegmentPreProcessor processor =
            new SegmentPreProcessor(segmentDirectory, new IndexLoadingConfig(TABLE_CONFIG, schema))) {
      if (!processor.needProcess()) {
        return false;
      }
      processor.process(THROTTLER);
      return true;
    }
  }

  private static FieldSpec getMapFieldSpecInMetadata()
      throws Exception {
    return new SegmentMetadataImpl(INDEX_DIR).getColumnMetadataFor(MAP_COLUMN).getFieldSpec();
  }

  private static void writeUnescapedDefaultValue(Schema schema)
      throws Exception {
    PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(INDEX_DIR);
    properties.setProperty(Column.getKeyFor(MAP_COLUMN, Column.DEFAULT_NULL_VALUE),
        schema.getFieldSpecFor(MAP_COLUMN).getDefaultNullValueString());
    SegmentMetadataUtils.savePropertiesConfiguration(properties, INDEX_DIR);
  }
}
