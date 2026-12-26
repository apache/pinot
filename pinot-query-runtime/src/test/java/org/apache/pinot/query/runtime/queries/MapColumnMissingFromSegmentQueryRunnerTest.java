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
package org.apache.pinot.query.runtime.queries;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.core.routing.MockRoutingManagerFactory;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryServerEnclosure;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


/// Runs multi-stage queries over MAP columns that the table schema has but the segment was built without, i.e. before
/// the segment is reloaded. The leaf stage reads such a column as a virtual one holding the column's default map, and
/// must be able to send it to the next stage.
public class MapColumnMissingFromSegmentQueryRunnerTest extends QueryRunnerTestBase {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), "MapColumnMissingFromSegmentQueryRunnerTest-" + UUID.randomUUID());
  private static final String TABLE_NAME = "tbl";
  private static final String OFFLINE_TABLE_NAME = TABLE_NAME + "_OFFLINE";
  private static final String SEGMENT_NAME = "segment";
  private static final String EMPTY_DEFAULT_COLUMN = "emptyDefault";
  private static final String NON_EMPTY_DEFAULT_COLUMN = "nonEmptyDefault";
  private static final String VALUE_WITH_EMOJI = "a,b\uD83D\uDE00";
  private static final Map<String, Object> NON_EMPTY_DEFAULT = Map.of("k", "v", "other", VALUE_WITH_EMOJI);
  private static final int NUM_ROWS = 3;

  private ImmutableSegment _segment;

  @BeforeClass
  public void setUp()
      throws Exception {
    _segment = buildSegmentWithoutMapColumns();

    Schema schema = createSchemaWithoutMapColumns();
    schema.addField(createMapFieldSpec(EMPTY_DEFAULT_COLUMN, Map.of()));
    schema.addField(createMapFieldSpec(NON_EMPTY_DEFAULT_COLUMN, NON_EMPTY_DEFAULT));
    MockInstanceDataManagerFactory instanceDataManagerFactory = new MockInstanceDataManagerFactory("server");
    instanceDataManagerFactory.registerTable(schema, OFFLINE_TABLE_NAME);
    instanceDataManagerFactory.addSegment(OFFLINE_TABLE_NAME, _segment);

    _reducerHostname = "localhost";
    _reducerPort = QueryTestUtils.getAvailablePort();
    _mailboxService = new MailboxService(_reducerHostname, _reducerPort, InstanceType.BROKER, new PinotConfiguration(
        Map.of(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, _reducerHostname,
            MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, _reducerPort)));
    _mailboxService.start();

    QueryServerEnclosure server = new QueryServerEnclosure(instanceDataManagerFactory);
    server.start();
    int port = server.getPort();
    _servers.put(new QueryServerInstance("Server_localhost_" + port, "localhost", port, port), server);

    MockRoutingManagerFactory routingManagerFactory = new MockRoutingManagerFactory(port);
    routingManagerFactory.registerTable(schema, OFFLINE_TABLE_NAME);
    routingManagerFactory.registerSegment(port, OFFLINE_TABLE_NAME, SEGMENT_NAME);
    _queryEnvironment = new QueryEnvironment(QueryEnvironment.configBuilder()
        .requestId(-1L)
        .database(CommonConstants.DEFAULT_DATABASE)
        .tableCache(routingManagerFactory.buildTableCache())
        .workerManager(new WorkerManager("Broker_localhost", "localhost", _reducerPort,
            routingManagerFactory.buildRoutingManager(Map.of())))
        .build());
  }

  private static Schema createSchemaWithoutMapColumns() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("id", DataType.INT).build();
  }

  private static ComplexFieldSpec createMapFieldSpec(String column, Map<String, Object> defaultValue) {
    ComplexFieldSpec fieldSpec = new ComplexFieldSpec(column, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD,
            new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, DataType.STRING, true)));
    if (!defaultValue.isEmpty()) {
      fieldSpec.setDefaultNullValue(defaultValue);
    }
    return fieldSpec;
  }

  private static ImmutableSegment buildSegmentWithoutMapColumns()
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    for (int id = 0; id < NUM_ROWS; id++) {
      GenericRow row = new GenericRow();
      row.putValue("id", id);
      rows.add(row);
    }
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, createSchemaWithoutMapColumns());
    config.setOutDir(INDEX_DIR.getPath());
    config.setSegmentName(SEGMENT_NAME);
    new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
    ImmutableSegment segment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.mmap);
    assertNull(segment.getSegmentMetadata().getColumnMetadataFor(EMPTY_DEFAULT_COLUMN));
    assertNull(segment.getSegmentMetadata().getColumnMetadataFor(NON_EMPTY_DEFAULT_COLUMN));
    return segment;
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    for (QueryServerEnclosure server : _servers.values()) {
      server.shutDown();
    }
    _mailboxService.shutdown();
    _segment.destroy();
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  @Test
  public void testSelectMapColumns() {
    assertRows("SELECT id, emptyDefault, nonEmptyDefault FROM tbl ORDER BY id",
        List.of(new Object[]{0, Map.of(), NON_EMPTY_DEFAULT}, new Object[]{1, Map.of(), NON_EMPTY_DEFAULT},
            new Object[]{2, Map.of(), NON_EMPTY_DEFAULT}));
    assertRows("SELECT nonEmptyDefault FROM tbl", Collections.nCopies(NUM_ROWS, new Object[]{NON_EMPTY_DEFAULT}));
  }

  /// A key absent from the default reads the value field's default, as an absent key of a stored MAP column does.
  @Test
  public void testMapKeyLookup() {
    assertRows("SELECT id, emptyDefault['k'], nonEmptyDefault['k'] FROM tbl ORDER BY id",
        List.of(new Object[]{0, "null", "v"}, new Object[]{1, "null", "v"}, new Object[]{2, "null", "v"}));
    assertRows("SELECT COUNT(*) FROM tbl WHERE nonEmptyDefault['k'] = 'v'",
        Collections.singletonList(new Object[]{(long) NUM_ROWS}));
    assertRows("SELECT COUNT(*) FROM tbl WHERE emptyDefault['k'] = 'v'",
        Collections.singletonList(new Object[]{0L}));
    assertRows("SELECT nonEmptyDefault['other'], COUNT(*) FROM tbl GROUP BY nonEmptyDefault['other']",
        Collections.singletonList(new Object[]{VALUE_WITH_EMOJI, (long) NUM_ROWS}));
  }

  private void assertRows(String query, List<Object[]> expectedRows) {
    ResultTable resultTable = queryRunner("SET enableNullHandling=false; " + query, false).getResultTable();
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), expectedRows.size(), query);
    for (int i = 0; i < rows.size(); i++) {
      assertEquals(rows.get(i), expectedRows.get(i), query + ", row " + i);
    }
  }
}
