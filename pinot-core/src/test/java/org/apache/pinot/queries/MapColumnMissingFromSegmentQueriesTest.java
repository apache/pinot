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
package org.apache.pinot.queries;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.operator.query.SelectionOnlyOperator;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImplTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/// Queries a MAP column that the table schema has but a segment was built without. Until the segment is reloaded, the
/// server reads the column as a virtual one holding the column's default map; once preprocessing adds the column, as a
/// stored one. A segment that was already consuming when the column was added also reads it as a virtual one. All must
/// answer as a MAP column whose every row is the default map.
public class MapColumnMissingFromSegmentQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), MapColumnMissingFromSegmentQueriesTest.class.getSimpleName());
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String ID_COLUMN = "id";
  private static final String MAP_COLUMN = "attrs";
  private static final int NUM_DOCS = 3;
  // BaseQueriesTest reduces the same segment's response from two servers, so every row comes back twice
  private static final int NUM_SERVERS = 2;
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
  private static final Schema SCHEMA_WITHOUT_MAP =
      new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME).addSingleValueDimension(ID_COLUMN, DataType.INT).build();

  private enum SegmentState {
    /// Loaded without the column, which queries then read as a virtual column
    NOT_RELOADED,
    /// Loaded with the MAP schema, so preprocessing adds the column to it first
    RELOADED,
    /// Consuming since before the column was added, so it also reads it as a virtual column
    CONSUMING
  }

  private Schema _schema;
  private IndexSegment _indexSegment;

  private static Schema createSchemaWithMap(Map<String, Object> defaultValue) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(ID_COLUMN, DataType.INT)
        .build();
    ComplexFieldSpec mapFieldSpec = new ComplexFieldSpec(MAP_COLUMN, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD,
            new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, DataType.STRING, true)));
    if (!defaultValue.isEmpty()) {
      mapFieldSpec.setDefaultNullValue(defaultValue);
    }
    schema.addField(mapFieldSpec);
    return schema;
  }

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _indexSegment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return List.of(_indexSegment);
  }

  @Override
  protected Schema getSchema() {
    return _schema;
  }

  /// Every segment state, with the column's default left empty and set to a map. The map holds a comma and an emoji,
  /// the characters that segment metadata treats specially.
  @DataProvider(name = "segmentStateAndDefault")
  public Object[][] segmentStateAndDefault() {
    List<Object[]> cases = new ArrayList<>();
    for (SegmentState segmentState : SegmentState.values()) {
      cases.add(new Object[]{segmentState, Map.of()});
      cases.add(new Object[]{segmentState, Map.of("k", "v", "other", "a,b\uD83D\uDE00")});
    }
    return cases.toArray(new Object[0][]);
  }

  @Test(dataProvider = "segmentStateAndDefault")
  public void testSelectMapColumn(SegmentState segmentState, Map<String, Object> defaultValue)
      throws Exception {
    loadSegment(segmentState, defaultValue);

    // Sorted on another column: the map is fetched with the rows that make the cut
    List<Object[]> expectedRows = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; id++) {
      for (int server = 0; server < NUM_SERVERS; server++) {
        expectedRows.add(new Object[]{id, defaultValue});
      }
    }
    ResultTable resultTable = getResultTable("SELECT id, attrs FROM testTable ORDER BY id LIMIT 10");
    assertEquals(resultTable.getDataSchema().getColumnDataType(1), ColumnDataType.MAP);
    assertRows(resultTable, expectedRows);

    // Selection only: the map is fetched with every row
    resultTable = getResultTable("SELECT attrs FROM testTable LIMIT 10");
    assertEquals(resultTable.getDataSchema().getColumnDataType(0), ColumnDataType.MAP);
    assertRows(resultTable, Collections.nCopies(NUM_DOCS * NUM_SERVERS, new Object[]{defaultValue}));

    // A single segment's operator reads the column the same way
    SelectionOnlyOperator operator = getOperator("SELECT attrs FROM testTable LIMIT 10");
    assertEquals(operator.nextBlock().getRows().size(), NUM_DOCS);
  }

  @Test(dataProvider = "segmentStateAndDefault")
  public void testMapKeyLookup(SegmentState segmentState, Map<String, Object> defaultValue)
      throws Exception {
    loadSegment(segmentState, defaultValue);

    // An absent key reads the value field's default, as an absent key of a stored MAP column does
    String expectedValue = (String) defaultValue.getOrDefault("k", "null");
    List<Object[]> expectedRows = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; id++) {
      for (int server = 0; server < NUM_SERVERS; server++) {
        expectedRows.add(new Object[]{id, expectedValue});
      }
    }
    assertRows(getResultTable("SELECT id, attrs['k'] FROM testTable ORDER BY id LIMIT 10"), expectedRows);
    assertRows(getResultTable("SELECT COUNT(*) FROM testTable WHERE attrs['k'] = '" + expectedValue + "'"),
        List.<Object[]>of(new Object[]{(long) NUM_DOCS * NUM_SERVERS}));
    assertRows(getResultTable("SELECT COUNT(*) FROM testTable WHERE attrs['k'] = 'somethingElse'"),
        List.<Object[]>of(new Object[]{0L}));
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    if (_indexSegment != null) {
      _indexSegment.destroy();
      _indexSegment = null;
    }
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  private void loadSegment(SegmentState segmentState, Map<String, Object> defaultValue)
      throws Exception {
    _schema = createSchemaWithMap(defaultValue);
    List<GenericRow> rows = new ArrayList<>(NUM_DOCS);
    for (int id = 0; id < NUM_DOCS; id++) {
      GenericRow row = new GenericRow();
      row.putValue(ID_COLUMN, id);
      rows.add(row);
    }
    _indexSegment = segmentState == SegmentState.CONSUMING
        ? createConsumingSegment(rows)
        : createImmutableSegment(rows, segmentState == SegmentState.RELOADED ? _schema : SCHEMA_WITHOUT_MAP);
    // Each case must take its own path: a stored column, or one the segment does not hold
    assertEquals(_indexSegment.getPhysicalColumnNames().contains(MAP_COLUMN), segmentState == SegmentState.RELOADED);
  }

  private static IndexSegment createConsumingSegment(List<GenericRow> rows)
      throws Exception {
    MutableSegmentImpl segment = MutableSegmentImplTestUtils.createMutableSegmentImpl(SCHEMA_WITHOUT_MAP);
    for (GenericRow row : rows) {
      segment.index(row, null);
    }
    return segment;
  }

  private static IndexSegment createImmutableSegment(List<GenericRow> rows, Schema loadSchema)
      throws Exception {
    FileUtils.deleteDirectory(INDEX_DIR);
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA_WITHOUT_MAP);
    config.setOutDir(INDEX_DIR.getPath());
    config.setSegmentName(SEGMENT_NAME);
    new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
    return ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME),
        new IndexLoadingConfig(TABLE_CONFIG, loadSchema));
  }

  private ResultTable getResultTable(String query) {
    BrokerResponseNative brokerResponse = getBrokerResponse(query);
    assertTrue(brokerResponse.getExceptions().isEmpty(), query + ": " + brokerResponse.getExceptions());
    ResultTable resultTable = brokerResponse.getResultTable();
    assertNotNull(resultTable, query);
    return resultTable;
  }

  private static void assertRows(ResultTable resultTable, List<Object[]> expectedRows) {
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), expectedRows.size());
    for (int i = 0; i < rows.size(); i++) {
      assertEquals(rows.get(i), expectedRows.get(i), "row " + i);
    }
  }
}
