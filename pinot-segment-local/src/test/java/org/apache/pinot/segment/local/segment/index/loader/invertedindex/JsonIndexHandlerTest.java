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
package org.apache.pinot.segment.local.segment.index.loader.invertedindex;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Unit tests for [JsonIndexHandler].
///
/// Covers:
/// - needUpdateIndices returns true when a column is dropped from the JSON index config
/// - updateIndices removes the on-disk index when a column is dropped from config
/// - needUpdateIndices returns true when a new column is added to the config
/// - needUpdateIndices returns false when the index is already present and matches config
/// - needUpdateIndices returns false when column metadata is absent (column not in segment)
/// - an index added to a MAP column of an existing segment answers like one built with the segment
public class JsonIndexHandlerTest {
  private static final String COLUMN = "details";
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), JsonIndexHandlerTest.class.getSimpleName());

  /// FieldIndexConfigs that explicitly has no JSON index — used for the "column removed" tests.
  private static final FieldIndexConfigs NO_JSON = new FieldIndexConfigs.Builder().build();

  @Test
  public void testNeedUpdateReturnsTrueWhenColumnRemovedFromConfig()
      throws Exception {
    // Column has a JSON index on disk but the new config has no JSON index for it.
    SegmentDirectory segmentDirectory = mockSegmentDirectory(COLUMN);
    SegmentDirectory.Reader reader = mockReader(segmentDirectory);

    JsonIndexHandler handler = new JsonIndexHandler(segmentDirectory, Map.of(COLUMN, NO_JSON),
        mock(TableConfig.class), mock(Schema.class));

    assertTrue(handler.needUpdateIndices(reader),
        "Rebuild expected to remove index when column is dropped from JSON index config");
  }

  @Test
  public void testUpdateIndicesRemovesIndexWhenColumnDroppedFromConfig()
      throws Exception {
    SegmentDirectory segmentDirectory = mockSegmentDirectory(COLUMN);
    SegmentDirectory.Writer writer = mock(SegmentDirectory.Writer.class);
    when(writer.toSegmentDirectory()).thenReturn(segmentDirectory);

    JsonIndexHandler handler = new JsonIndexHandler(segmentDirectory, Map.of(COLUMN, NO_JSON),
        mock(TableConfig.class), mock(Schema.class));
    handler.updateIndices(writer);

    verify(writer).removeIndex(COLUMN, StandardIndexes.json());
  }

  @Test
  public void testNeedUpdateReturnsTrueWhenNewColumnAdded()
      throws Exception {
    // Column is in config but has no existing JSON index — metadata present.
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn("testSegment");
    when(segmentMetadata.getTotalDocs()).thenReturn(1);
    when(segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Set.of(COLUMN)));
    when(segmentMetadata.getColumnMetadataFor(COLUMN)).thenReturn(mock(ColumnMetadata.class));

    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    when(segmentDirectory.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segmentDirectory.getColumnsWithIndex(StandardIndexes.json())).thenReturn(Set.of());

    SegmentDirectory.Reader reader = mock(SegmentDirectory.Reader.class);
    when(reader.toSegmentDirectory()).thenReturn(segmentDirectory);

    assertTrue(createHandler(segmentDirectory).needUpdateIndices(reader),
        "New JSON index expected for column added to config with metadata present");
  }

  @Test
  public void testNeedUpdateReturnsFalseWhenColumnMetadataAbsent()
      throws Exception {
    // Column is in config but getColumnMetadataFor returns null — not yet in segment.
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn("testSegment");
    when(segmentMetadata.getTotalDocs()).thenReturn(1);
    when(segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Set.of(COLUMN)));
    when(segmentMetadata.getColumnMetadataFor(COLUMN)).thenReturn(null);

    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    when(segmentDirectory.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segmentDirectory.getColumnsWithIndex(StandardIndexes.json())).thenReturn(Set.of());

    SegmentDirectory.Reader reader = mock(SegmentDirectory.Reader.class);
    when(reader.toSegmentDirectory()).thenReturn(segmentDirectory);

    assertFalse(createHandler(segmentDirectory).needUpdateIndices(reader),
        "No update expected when column metadata is absent");
  }

  @Test
  public void testNeedUpdateReturnsFalseWhenIndexUpToDate()
      throws Exception {
    // Column has a JSON index and is still in config — nothing to do.
    SegmentDirectory segmentDirectory = mockSegmentDirectory(COLUMN);
    SegmentDirectory.Reader reader = mockReader(segmentDirectory);

    assertFalse(createHandler(segmentDirectory).needUpdateIndices(reader),
        "No update expected when JSON index is present and matches config");
  }

  @DataProvider(name = "versionAndSkipInvalidJson")
  public Object[][] versionAndSkipInvalidJson() {
    return new Object[][]{
        {SegmentVersion.v1, false}, {SegmentVersion.v1, true}, {SegmentVersion.v3, false}, {SegmentVersion.v3, true}
    };
  }

  /// A MAP column is stored as serialized frames, and the handler read them as strings. The bytes are not JSON, so the
  /// segment failed to load, or with `skipInvalidJson` the index silently matched nothing.
  @Test(dataProvider = "versionAndSkipInvalidJson")
  public void testIndexAddedToMapColumnAnswersLikeOneBuiltWithTheSegment(SegmentVersion segmentVersion,
      boolean skipInvalidJson)
      throws Exception {
    for (DataType valueType : List.of(DataType.STRING, DataType.INT)) {
      boolean isString = valueType == DataType.STRING;
      List<Map<String, Object>> values = isString
          ? List.of(Map.of("k", "a,\"b\""), Map.of(), Map.of("k", "a,\"b\"", "other", "x"), Map.of("k", "c"))
          : List.of(Map.of("k", 1), Map.of(), Map.of("k", 1, "other", 2), Map.of("k", 3));
      String filter = isString ? "\"$.k\" = 'a,\"b\"'" : "\"$.k\" = 1";
      TableConfig withIndex = createMapTableConfig(skipInvalidJson);
      TableConfig withoutIndex = createMapTableConfig(null);
      Schema schema = createMapSchema(valueType);

      File builtWithIndex = buildMapSegment("withIndex", withIndex, schema, segmentVersion, values);
      assertEquals(getMatchingDocIds(builtWithIndex, withIndex, schema, filter), new int[]{0, 2});

      File builtWithoutIndex = buildMapSegment("withoutIndex", withoutIndex, schema, segmentVersion, values);
      ImmutableSegment segment =
          ImmutableSegmentLoader.load(builtWithoutIndex, new IndexLoadingConfig(withoutIndex, schema));
      try {
        assertNull(segment.getDataSource(COLUMN).getJsonIndex());
      } finally {
        segment.destroy();
      }
      assertEquals(getMatchingDocIds(builtWithoutIndex, withIndex, schema, filter), new int[]{0, 2});
    }
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  /// `skipInvalidJson` is `null` for a table config without a JSON index.
  private static TableConfig createMapTableConfig(@Nullable Boolean skipInvalidJson) {
    FieldConfig.Builder builder = new FieldConfig.Builder(COLUMN).withEncodingType(FieldConfig.EncodingType.RAW);
    if (skipInvalidJson != null) {
      JsonIndexConfig jsonIndexConfig = new JsonIndexConfig();
      jsonIndexConfig.setSkipInvalidJson(skipInvalidJson);
      builder.withIndexes(JsonUtils.newObjectNode()
          .set(StandardIndexes.json().getPrettyName(), JsonUtils.objectToJsonNode(jsonIndexConfig)));
    }
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable")
        .setFieldConfigList(List.of(builder.build()))
        .build();
  }

  private static Schema createMapSchema(DataType valueType) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testTable").build();
    schema.addField(new ComplexFieldSpec(COLUMN, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD, new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, valueType, true))));
    return schema;
  }

  private static File buildMapSegment(String segmentName, TableConfig tableConfig, Schema schema,
      SegmentVersion segmentVersion, List<Map<String, Object>> values)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(values.size());
    for (Map<String, Object> value : values) {
      GenericRow row = new GenericRow();
      row.putValue(COLUMN, value);
      rows.add(row);
    }
    File indexDir = new File(TEMP_DIR, segmentName);
    FileUtils.deleteQuietly(indexDir);
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(TEMP_DIR.getAbsolutePath());
    config.setSegmentName(segmentName);
    config.setSegmentVersion(segmentVersion);
    new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
    return indexDir;
  }

  /// Loads the segment, which adds the JSON index when the config has one and the segment does not, and filters on it.
  private static int[] getMatchingDocIds(File indexDir, TableConfig tableConfig, Schema schema, String filter)
      throws Exception {
    ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, new IndexLoadingConfig(tableConfig, schema));
    try {
      JsonIndexReader jsonIndex = segment.getDataSource(COLUMN).getJsonIndex();
      assertNotNull(jsonIndex);
      return jsonIndex.getMatchingDocIds(filter).toArray();
    } finally {
      segment.destroy();
    }
  }

  private static JsonIndexHandler createHandler(SegmentDirectory segmentDirectory) {
    FieldIndexConfigs fieldIndexConfigs =
        new FieldIndexConfigs.Builder().add(StandardIndexes.json(), new JsonIndexConfig()).build();
    return new JsonIndexHandler(segmentDirectory, Map.of(COLUMN, fieldIndexConfigs),
        mock(TableConfig.class), mock(Schema.class));
  }

  private static SegmentDirectory mockSegmentDirectory(String column) {
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn("testSegment");
    when(segmentMetadata.getTotalDocs()).thenReturn(1);
    when(segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Set.of(column)));

    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    when(segmentDirectory.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segmentDirectory.getColumnsWithIndex(StandardIndexes.json())).thenReturn(Set.of(column));
    return segmentDirectory;
  }

  private static SegmentDirectory.Reader mockReader(SegmentDirectory segmentDirectory) {
    SegmentDirectory.Reader reader = mock(SegmentDirectory.Reader.class);
    when(reader.toSegmentDirectory()).thenReturn(segmentDirectory);
    return reader;
  }
}
