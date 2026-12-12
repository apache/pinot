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
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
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
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Queries a MAP column that the table schema has but a segment was built without. Until the segment is reloaded, the
/// server reads the column as a virtual one holding the column's default (empty) map; once preprocessing adds the
/// column, as a stored one. Both must answer as a MAP column whose every row is the empty map.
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
  private static final Schema SCHEMA_WITH_MAP = createSchemaWithMap();

  private IndexSegment _indexSegment;

  private static Schema createSchemaWithMap() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(ID_COLUMN, DataType.INT)
        .build();
    schema.addField(new ComplexFieldSpec(MAP_COLUMN, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD,
            new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, DataType.STRING, true))));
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
    return SCHEMA_WITH_MAP;
  }

  /// `false`: the segment is loaded without the column, which queries then read as a virtual column. `true`: it is
  /// loaded with the MAP schema, so preprocessing adds the column to it first.
  @DataProvider(name = "columnAdded")
  public Object[][] columnAdded() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "columnAdded")
  public void testSelectMapColumn(boolean columnAdded)
      throws Exception {
    loadSegment(columnAdded);

    // Sorted on another column: the map is fetched with the rows that make the cut
    List<Object[]> expectedRows = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; id++) {
      for (int server = 0; server < NUM_SERVERS; server++) {
        expectedRows.add(new Object[]{id, Map.of()});
      }
    }
    ResultTable resultTable = getResultTable("SELECT id, attrs FROM testTable ORDER BY id LIMIT 10");
    assertEquals(resultTable.getDataSchema().getColumnDataType(1), ColumnDataType.MAP);
    assertRows(resultTable, expectedRows);

    // Selection only: the map is fetched with every row
    resultTable = getResultTable("SELECT attrs FROM testTable LIMIT 10");
    assertEquals(resultTable.getDataSchema().getColumnDataType(0), ColumnDataType.MAP);
    assertRows(resultTable, Collections.nCopies(NUM_DOCS * NUM_SERVERS, new Object[]{Map.of()}));

    // A single segment's operator reads the column the same way
    SelectionOnlyOperator operator = getOperator("SELECT attrs FROM testTable LIMIT 10");
    assertEquals(operator.nextBlock().getRows().size(), NUM_DOCS);
  }

  @Test(dataProvider = "columnAdded")
  public void testMapKeyLookup(boolean columnAdded)
      throws Exception {
    loadSegment(columnAdded);

    // An absent key reads the value field's default, as an absent key of a stored MAP column does
    List<Object[]> expectedRows = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; id++) {
      for (int server = 0; server < NUM_SERVERS; server++) {
        expectedRows.add(new Object[]{id, "null"});
      }
    }
    assertRows(getResultTable("SELECT id, attrs['k'] FROM testTable ORDER BY id LIMIT 10"), expectedRows);
    assertRows(getResultTable("SELECT COUNT(*) FROM testTable WHERE attrs['k'] = 'null'"),
        List.<Object[]>of(new Object[]{(long) NUM_DOCS * NUM_SERVERS}));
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

  private void loadSegment(boolean columnAdded)
      throws Exception {
    FileUtils.deleteDirectory(INDEX_DIR);
    List<GenericRow> rows = new ArrayList<>(NUM_DOCS);
    for (int id = 0; id < NUM_DOCS; id++) {
      GenericRow row = new GenericRow();
      row.putValue(ID_COLUMN, id);
      rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA_WITHOUT_MAP);
    config.setOutDir(INDEX_DIR.getPath());
    config.setSegmentName(SEGMENT_NAME);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();

    Schema loadSchema = columnAdded ? SCHEMA_WITH_MAP : SCHEMA_WITHOUT_MAP;
    _indexSegment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME),
        new IndexLoadingConfig(TABLE_CONFIG, loadSchema));
    // Each case must take its own path: a stored column, or one the segment does not hold
    if (columnAdded) {
      assertNotNull(_indexSegment.getSegmentMetadata().getColumnMetadataFor(MAP_COLUMN));
    } else {
      assertNull(_indexSegment.getSegmentMetadata().getColumnMetadataFor(MAP_COLUMN));
    }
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
