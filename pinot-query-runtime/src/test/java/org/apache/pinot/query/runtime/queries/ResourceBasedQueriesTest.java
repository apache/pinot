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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.Maps;
import java.io.BufferedReader;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixManager;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.core.data.manager.offline.DimensionTableDataManager;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.QueryServerEnclosure;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.runtime.MultiStageStatsTreeBuilder;
import org.apache.pinot.query.runtime.operator.LeafOperator;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottler;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.DimensionTableConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.assertj.core.api.Assertions;
import org.mockito.ArgumentMatchers;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


public class ResourceBasedQueriesTest extends QueryRunnerTestBase {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Pattern TABLE_NAME_REPLACE_PATTERN = Pattern.compile("\\{([\\w\\d]+)\\}");
  private static final String QUERY_TEST_RESOURCE_FOLDER = "queries";
  private static final String FILE_FILTER_PROPERTY = "pinot.fileFilter";
  private static final String IGNORE_FILTER_PROPERTY = "pinot.runIgnored";
  private static final int DEFAULT_NUM_PARTITIONS = 4;

  private final Map<String, Set<String>> _tableToSegmentMap = new HashMap<>();
  private boolean _isRunIgnored;
  private TimeZone _currentSystemTimeZone;

  // For real dimension table uses
  private static final SegmentOperationsThrottlerSet SEGMENT_OPERATIONS_THROTTLER =
      new SegmentOperationsThrottlerSet(new SegmentOperationsThrottler(1, 2, true),
          new SegmentOperationsThrottler(1, 2, true), new SegmentOperationsThrottler(1, 2, true),
          new SegmentOperationsThrottler(1, 2, true));
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), ResourceBasedQueriesTest.class.getName());

  @BeforeClass
  public void setUp()
      throws Exception {
    // Save the original default timezone
    _currentSystemTimeZone = TimeZone.getDefault();

    String runIgnoredProp = System.getProperty(IGNORE_FILTER_PROPERTY);
    _isRunIgnored = runIgnoredProp != null;

    // Change the default timezone
    TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));

    // Setting up mock server factories.
    // All test data are loaded upfront b/c the mock server and brokers needs to be in sync.
    MockInstanceDataManagerFactory factory1 = new MockInstanceDataManagerFactory("server1");
    MockInstanceDataManagerFactory factory2 = new MockInstanceDataManagerFactory("server2");
    // Setting up H2 for validation
    setH2Connection();

    // Scan through all the test cases.
    Map<String, Pair<String, List<List<String>>>> partitionedSegmentsMap = new HashMap<>();
    for (Map.Entry<String, QueryTestCase> testCaseEntry : getTestCases().entrySet()) {
      String testCaseName = testCaseEntry.getKey();
      QueryTestCase testCase = testCaseEntry.getValue();
      if (testCase._ignored) {
        continue;
      }

      // table will be registered on both servers.
      Map<String, Schema> schemaMap = new HashMap<>();
      for (Map.Entry<String, QueryTestCase.Table> entry : testCase._tables.entrySet()) {
        boolean allowEmptySegment = !testCase._extraProps.isNoEmptySegment();
        String tableName = testCaseName + "_" + entry.getKey();
        // Testing only OFFLINE table b/c Hybrid table test is a special case to test separately.
        String offlineTableName = TableNameBuilder.forType(TableType.OFFLINE).tableNameWithType(tableName);
        QueryTestCase.Table table = entry.getValue();
        Schema schema = constructSchema(tableName, table._schema);
        schema.setEnableColumnBasedNullHandling(testCase._extraProps.isEnableColumnBasedNullHandling());
        if (table._primaryKeyColumns != null && !table._primaryKeyColumns.isEmpty()) {
          schema.setPrimaryKeyColumns(table._primaryKeyColumns);
        }
        schemaMap.put(tableName, schema);
        // H2 keeps the schema and rows of the test case; the servers and the planner get the ones of toPinotSchema
        Schema pinotSchema = toPinotSchema(schema);
        factory1.registerTable(pinotSchema, offlineTableName);
        factory2.registerTable(pinotSchema, offlineTableName);
        List<QueryTestCase.ColumnAndType> columnAndTypes = table._schema;
        List<GenericRow> genericRows = toRow(columnAndTypes, table._inputs);
        if (table._replicated) {
          List<GenericRow> pinotRows = new ArrayList<>(genericRows.size());
          for (GenericRow row : genericRows) {
            pinotRows.add(toPinotRow(row));
          }
          ImmutableSegment segment = addSegmentReplicated(factory1, factory2, offlineTableName, pinotRows);
          if (table._isDimTable) {
            if (table._isActualDimTableNeeded) {
              registerRealDimensionTable(offlineTableName, pinotSchema, table, segment, table._disablePreload);
            } else {
              registerMockDimensionTable(offlineTableName, pinotSchema, segment);
            }
          }
          continue;
        }
        // generate segments and dump into server1 and server2
        List<String> partitionColumns = table._partitionColumns;
        int numPartitions = table._partitionCount == null ? DEFAULT_NUM_PARTITIONS : table._partitionCount;
        String partitionColumn = null;
        List<List<String>> partitionIdToSegmentsMap = null;
        if (partitionColumns != null && partitionColumns.size() == 1) {
          partitionColumn = partitionColumns.get(0);
          partitionIdToSegmentsMap = new ArrayList<>();
          for (int i = 0; i < numPartitions; i++) {
            partitionIdToSegmentsMap.add(new ArrayList<>());
          }
        }

        List<List<GenericRow>> partitionIdToRowsMap = new ArrayList<>();
        for (int i = 0; i < numPartitions; i++) {
          partitionIdToRowsMap.add(new ArrayList<>());
        }

        int numRows = genericRows.size();
        for (int i = 0; i < numRows; i++) {
          GenericRow row = genericRows.get(i);
          if (row == SEGMENT_BREAKER_ROW) {
            addSegments(factory1, factory2, offlineTableName, allowEmptySegment, partitionIdToRowsMap,
                partitionIdToSegmentsMap, numPartitions);
          } else {
            int partitionId;
            if (partitionColumns == null) {
              // Round-robin when there is no partition column
              partitionId = i % numPartitions;
            } else {
              int hashCode = 0;
              for (String field : partitionColumns) {
                hashCode += row.getValue(field).hashCode();
              }
              partitionId = (hashCode & Integer.MAX_VALUE) % numPartitions;
            }
            partitionIdToRowsMap.get(partitionId).add(toPinotRow(row));
          }
        }
        addSegments(factory1, factory2, offlineTableName, allowEmptySegment, partitionIdToRowsMap,
            partitionIdToSegmentsMap, numPartitions);

        if (partitionColumn != null) {
          partitionedSegmentsMap.put(offlineTableName,
              Pair.of(toPhysicalColumnName(partitionColumn), partitionIdToSegmentsMap));
        }
      }

      boolean anyHaveOutput = testCase._queries.stream().anyMatch(q -> q._outputs != null);

      if (anyHaveOutput) {
        boolean allHaveOutput = testCase._queries.stream().allMatch(q -> q._outputs != null);
        if (!allHaveOutput) {
          throw new IllegalArgumentException("Cannot support one test where some queries require H2 and others don't");
        }
      }

      if (!anyHaveOutput) {
        // Add all test cases without explicit output to the tables on H2
        for (Map.Entry<String, Schema> e : schemaMap.entrySet()) {
          String tableName = e.getKey();
          Schema schema = e.getValue();
          addTableToH2(tableName, schema);
          addDataToH2(tableName, schema, toH2Rows(factory1.buildTableRowsMap().get(tableName)));
          addDataToH2(tableName, schema, toH2Rows(factory2.buildTableRowsMap().get(tableName)));
        }
      }
    }

    Map<String, List<String>> tableToSegmentMap1 = factory1.buildTableSegmentNameMap();
    Map<String, List<String>> tableToSegmentMap2 = factory2.buildTableSegmentNameMap();
    for (Map.Entry<String, List<String>> entry : tableToSegmentMap1.entrySet()) {
      _tableToSegmentMap.put(entry.getKey(), new HashSet<>(entry.getValue()));
    }
    for (Map.Entry<String, List<String>> entry : tableToSegmentMap2.entrySet()) {
      if (_tableToSegmentMap.containsKey(entry.getKey())) {
        _tableToSegmentMap.get(entry.getKey()).addAll(entry.getValue());
      } else {
        _tableToSegmentMap.put(entry.getKey(), new HashSet<>(entry.getValue()));
      }
    }

    _reducerHostname = "localhost";
    _reducerPort = QueryTestUtils.getAvailablePort();
    Map<String, Object> reducerConfig = new HashMap<>();
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, _reducerHostname);
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, _reducerPort);
    // The broker id of the test planner, so that the reducer checks that every stream it receives is meant for it
    _mailboxService = new MailboxService(_reducerHostname, _reducerPort, InstanceType.BROKER,
        new PinotConfiguration(reducerConfig), null, null, "Broker_localhost");
    _mailboxService.start();

    QueryServerEnclosure server1 = new QueryServerEnclosure(factory1);
    QueryServerEnclosure server2 = new QueryServerEnclosure(factory2);
    server1.start();
    server2.start();
    // this doesn't test the QueryServer functionality so the server port can be the same as the mailbox port.
    // this is only use for test identifier purpose.
    int port1 = server1.getPort();
    int port2 = server2.getPort();
    _servers.put(new QueryServerInstance("Server_localhost_" + port1, "localhost", port1, port1), server1);
    _servers.put(new QueryServerInstance("Server_localhost_" + port2, "localhost", port2, port2), server2);

    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(_reducerPort, server1.getPort(), server2.getPort(),
        factory1.getRegisteredSchemaMap(), factory1.buildTableSegmentNameMap(), factory2.buildTableSegmentNameMap(),
        partitionedSegmentsMap);
  }

  /// Returns the schema the servers and the planner use for a table of the test case, whose schema H2 uses.
  protected Schema toPinotSchema(Schema schema) {
    return schema;
  }

  /// Returns the physical column name, in the schema of [#toPinotSchema], of a column of the test case.
  protected String toPhysicalColumnName(String columnName) {
    return columnName;
  }

  /// Returns the row the servers hold for a row of the test case.
  protected GenericRow toPinotRow(GenericRow row) {
    return row;
  }

  /// Returns the row of the test case for a row the servers hold.
  protected GenericRow toH2Row(GenericRow row) {
    return row;
  }

  @Nullable
  private List<GenericRow> toH2Rows(@Nullable List<GenericRow> rows) {
    if (rows == null) {
      return null;
    }
    List<GenericRow> h2Rows = new ArrayList<>(rows.size());
    for (GenericRow row : rows) {
      h2Rows.add(toH2Row(row));
    }
    return h2Rows;
  }

  private void addSegments(MockInstanceDataManagerFactory factory1, MockInstanceDataManagerFactory factory2,
      String offlineTableName, boolean allowEmptySegment, List<List<GenericRow>> partitionIdToRowsMap,
      @Nullable List<List<String>> partitionIdToSegmentsMap, int numPartitions) {
    for (int i = 0; i < numPartitions; i++) {
      MockInstanceDataManagerFactory factory = i < (numPartitions / 2) ? factory1 : factory2;
      List<GenericRow> rows = partitionIdToRowsMap.get(i);
      if (allowEmptySegment || !rows.isEmpty()) {
        ImmutableSegment segment = factory.addSegment(offlineTableName, rows);
        if (partitionIdToSegmentsMap != null) {
          partitionIdToSegmentsMap.get(i).add(segment.getSegmentName());
        }
        rows.clear();
      }
    }
  }

  private ImmutableSegment addSegmentReplicated(MockInstanceDataManagerFactory factory1,
      MockInstanceDataManagerFactory factory2, String offlineTableName, List<GenericRow> rows) {
    ImmutableSegment segment = factory1.addSegment(offlineTableName, rows);
    factory2.addSegment(offlineTableName, segment);
    return segment;
  }

  /// Registers a mock DimensionTableDataManager for lookup join testing.
  /// The mock stores all rows in a HashMap keyed by primary key, supporting lookupValues(), containsKey() and
  /// getPrimaryKeyColumns().
  ///
  /// The map is built from the segment with [PinotSegmentRecordReader], which is how a real
  /// [DimensionTableDataManager] builds its own. Reading the segment is what keeps every value in the representation
  /// that the column is stored in, for every data type, without this method holding a copy of the conversion rules.
  /// The rows of the test case cannot be used directly: they hold the values that the JSON parser produced, where an
  /// `Integer` stands where the query supplies a `Long`, and [PrimaryKey] compares values with equals, so the lookup
  /// would miss for reasons that have nothing to do with the code under test.
  private void registerMockDimensionTable(String offlineTableName, Schema schema, ImmutableSegment segment) {
    List<String> primaryKeyColumns = schema.getPrimaryKeyColumns();
    if (primaryKeyColumns == null || primaryKeyColumns.isEmpty()) {
      throw new IllegalStateException(
          "isDimTable=true requires primaryKeyColumns to be set for table: " + offlineTableName);
    }
    // Build an in-memory lookup map: PrimaryKey -> column name to stored value
    List<String> columns = new ArrayList<>(schema.getColumnNames());
    Map<PrimaryKey, Map<String, Object>> lookupMap = new HashMap<>();
    try (PinotSegmentRecordReader recordReader = new PinotSegmentRecordReader()) {
      recordReader.init(segment);
      int[] primaryKeyIndexes = recordReader.getIndexesForColumns(primaryKeyColumns);
      int[] columnIndexes = recordReader.getIndexesForColumns(columns);
      int numDocs = segment.getSegmentMetadata().getTotalDocs();
      for (int docId = 0; docId < numDocs; docId++) {
        Object[] values = recordReader.getRecordValues(docId, columnIndexes);
        Map<String, Object> row = Maps.newHashMapWithExpectedSize(columns.size());
        for (int i = 0; i < columns.size(); i++) {
          row.put(columns.get(i), values[i]);
        }
        Object[] o = recordReader.getRecordValues(docId, primaryKeyIndexes);
        lookupMap.put(new PrimaryKey(o), row);
      }
    } catch (Exception e) {
      throw new RuntimeException("Failed to build the mock dimension table for: " + offlineTableName, e);
    }
    // Create and register a mock DimensionTableDataManager
    DimensionTableDataManager mockDimManager = mock(DimensionTableDataManager.class);
    when(mockDimManager.getPrimaryKeyColumns()).thenReturn(primaryKeyColumns);
    when(mockDimManager.containsKey(ArgumentMatchers.any(PrimaryKey.class))).thenAnswer(invocation -> {
      PrimaryKey pk = invocation.getArgument(0);
      return lookupMap.containsKey(pk);
    });
    when(mockDimManager.lookupValues(ArgumentMatchers.any(PrimaryKey.class),
        ArgumentMatchers.any(String[].class))).thenAnswer(invocation -> {
          PrimaryKey pk = invocation.getArgument(0);
          String[] lookupColumns = invocation.getArgument(1);
          Map<String, Object> row = lookupMap.get(pk);
          if (row == null) {
            return null;
          }
          Object[] values = new Object[lookupColumns.length];
          for (int i = 0; i < lookupColumns.length; i++) {
            values[i] = row.get(lookupColumns[i]);
          }
          return values;
        });
    DimensionTableDataManager.registerDimensionTable(offlineTableName, mockDimManager);
  }

  private void registerRealDimensionTable(String offlineTableName, Schema schema, QueryTestCase.Table table,
      ImmutableSegment segment, boolean disablePreload)
      throws Exception {
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TableNameBuilder.extractRawTableName(offlineTableName))
            .setDimensionTableConfig(new DimensionTableConfig(disablePreload, false))
            .build();

    ZkHelixPropertyStore<ZNRecord> propertyStoreMock = mock(ZkHelixPropertyStore.class);
    HelixManager helixManager = mock(HelixManager.class);
    when(propertyStoreMock.get("/CONFIGS/TABLE/" + offlineTableName, null, AccessOption.PERSISTENT)).thenReturn(
        TableConfigSerDeUtils.toZNRecord(tableConfig));
    when(propertyStoreMock.get("/SCHEMAS/" + schema.getSchemaName(), null, AccessOption.PERSISTENT)).thenReturn(
        SchemaSerDeUtils.toZNRecord(schema));
    when(helixManager.getHelixPropertyStore()).thenReturn(propertyStoreMock);

    InstanceDataManagerConfig instanceDataManagerConfig = mock(InstanceDataManagerConfig.class);
    when(instanceDataManagerConfig.getInstanceDataDir()).thenReturn(TEMP_DIR.getAbsolutePath());

    DimensionTableDataManager tableDataManager = DimensionTableDataManager.createInstanceByTableName(offlineTableName);
    tableDataManager.init(instanceDataManagerConfig, helixManager, new SegmentLocks(), tableConfig, schema,
        new SegmentReloadSemaphore(1), Executors.newSingleThreadExecutor(), null, null, SEGMENT_OPERATIONS_THROTTLER,
        false, mock(ServerReloadJobStatusCache.class));
    tableDataManager.start();
    tableDataManager.addSegment(segment, null);   // <-- triggers the real createFastLookupDimensionTable()
    DimensionTableDataManager.registerDimensionTable(offlineTableName, tableDataManager);
  }

  @AfterClass
  public void tearDown() {
    // Restore the original default timezone
    TimeZone.setDefault(_currentSystemTimeZone);
    for (QueryServerEnclosure server : _servers.values()) {
      server.shutDown();
    }
    _mailboxService.shutdown();
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  // TODO: name the test using testCaseName for testng reports
  @Test(dataProvider = "testResourceQueryTestCaseProviderInputOnly")
  public void testQueryTestCasesWithH2(String testCaseName, boolean isIgnored, String sql, String h2Sql,
      @Nullable String expectErrorMsg, boolean keepOutputRowOrder, boolean ignoreV2Optimizer, boolean ignoreLiteMode)
      throws Exception {
    // query pinot
    runQuery(sql, expectErrorMsg, false).ifPresent(queryResult -> {
      try {
        Assert.assertNull(queryResult.getProcessingException(), "Expected no exception");
        compareRowEquals(queryResult.getResultTable(), queryH2(h2Sql), keepOutputRowOrder);
      } catch (Exception e) {
        Assert.fail(e.getMessage(), e);
      }
    });
  }

  // TODO: name the test using testCaseName for testng reports
  @Test(dataProvider = "testResourceQueryTestCaseProviderInputOnly")
  public void testQueryTestCasesWithH2WithNewOptimizer(String testCaseName, boolean isIgnored, String sql, String h2Sql,
      String expect, boolean keepOutputRowOrder, boolean ignoreV2Optimizer, boolean ignoreLiteMode)
      throws Exception {
    // query pinot
    if (ignoreV2Optimizer) {
      throw new SkipException(
          "Ignoring query for test-case with v2 optimizer, testCase: " + testCaseName + ", SQL: " + sql);
    }
    sql = String.format("SET usePhysicalOptimizer=true; %s", sql);
    runQuery(sql, expect, false).ifPresent(queryResult -> {
      try {
        compareRowEquals(queryResult.getResultTable(), queryH2(h2Sql), keepOutputRowOrder);
      } catch (Exception e) {
        Assert.fail(e.getMessage(), e);
      }
    });
  }

  @Test(dataProvider = "testResourceQueryTestCaseProviderBoth")
  public void testQueryTestCasesWithOutput(String testCaseName, boolean isIgnored, String sql, String h2Sql,
      List<Object[]> expectedRows, String expect, boolean keepOutputRowOrder, boolean ignoreV2Optimizer,
      boolean ignoreLiteMode)
      throws Exception {
    runQuery(sql, expect, false).ifPresent(
        queryResult -> compareRowEquals(queryResult.getResultTable(), expectedRows, keepOutputRowOrder));
  }

  @Test(dataProvider = "testResourceQueryTestCaseProviderBoth")
  public void testQueryTestCasesWithNewOptimizerWithOutput(String testCaseName, boolean isIgnored, String sql,
      String h2Sql, List<Object[]> expectedRows, String expect, boolean keepOutputRowOrder, boolean ignoreV2Optimizer,
      boolean ignoreLiteMode)
      throws Exception {
    if (ignoreV2Optimizer) {
      throw new SkipException(
          "Ignoring query for test-case with v2 optimizer, testCase: " + testCaseName + ", SQL: " + sql);
    }
    final String finalSql = String.format("SET usePhysicalOptimizer=true; %s", sql);
    runQuery(finalSql, expect, false).ifPresent(
        queryResult -> compareRowEquals(queryResult.getResultTable(), expectedRows, keepOutputRowOrder));
  }

  @Test(dataProvider = "testResourceQueryTestCaseProviderBoth")
  public void testQueryTestCasesWithLiteModeWithOutput(String testCaseName, boolean isIgnored, String sql, String h2Sql,
      List<Object[]> expectedRows, String expect, boolean keepOutputRowOrder, boolean ignoreV2Optimizer,
      boolean ignoreLiteMode)
      throws Exception {
    if (ignoreV2Optimizer || ignoreLiteMode) {
      throw new SkipException(
          "Ignoring query for test-case with lite mode, testCase: " + testCaseName + ", SQL: " + sql);
    }
    final String finalSql = String.format("SET usePhysicalOptimizer=true; SET useLiteMode=true; %s", sql);
    runQuery(finalSql, expect, false).ifPresent(
        queryResult -> compareRowEquals(queryResult.getResultTable(), expectedRows, keepOutputRowOrder));
  }

  private Map<String, JsonNode> tableToStats(String sql, QueryDispatcher.QueryResult queryResult) {

    Map<Integer, DispatchablePlanFragment> planNodes = planQuery(sql).getQueryPlan().getQueryStageMap();

    MultiStageStatsTreeBuilder multiStageStatsTreeBuilder =
        new MultiStageStatsTreeBuilder(planNodes, queryResult.getQueryStats());
    ObjectNode jsonNodes = multiStageStatsTreeBuilder.jsonStatsByStage(1);

    Map<String, JsonNode> map = new HashMap<>();
    tableToStatsRec(map, jsonNodes);
    return map;
  }

  private void tableToStatsRec(Map<String, JsonNode> map, ObjectNode node) {
    JsonNode type = node.get("type");
    if (type == null || !type.equals("LEAF")) {
      return;
    }
    String tableName = node.get("table").asText();
    JsonNode old = map.put(tableName, node);
    if (old != null) {
      throw new RuntimeException("Found at least two leaf stages for table " + tableName);
    }
    JsonNode children = node.get("children");
    if (children != null) {
      for (JsonNode child : children) {
        tableToStatsRec(map, (ObjectNode) child);
      }
    }
  }

  @Test(dataProvider = "testResourceQueryTestCaseProviderWithMetadata")
  public void testQueryTestCasesWithMetadata(String testCaseName, boolean isIgnored, String sql, String h2Sql,
      String expect, int numSegments)
      throws Exception {
    runQuery(sql, expect, true).ifPresent(queryResult -> {
      BrokerResponseNativeV2 brokerResponseNative = new BrokerResponseNativeV2();
      for (MultiStageQueryStats.StageStats.Closed stageStats : queryResult.getQueryStats()) {
        stageStats.forEach((type, stats) -> type.mergeInto(brokerResponseNative, stats));
      }

      Assert.assertEquals(brokerResponseNative.getNumSegmentsQueried(), numSegments);

      Map<String, JsonNode> tableToStats = tableToStats(sql, queryResult);
      for (Map.Entry<String, JsonNode> entry : tableToStats.entrySet()) {
        String tableName = entry.getKey();
        TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableName);
        if (tableType == null) {
          tableName = TableNameBuilder.OFFLINE.tableNameWithType(tableName);
        }

        Assert.assertNotNull(_tableToSegmentMap.get(tableName));
        String statName = LeafOperator.StatKey.NUM_SEGMENTS_QUERIED.getStatName();
        int numSegmentsQueried = entry.getValue().get(statName).asInt();
        Assert.assertEquals(numSegmentsQueried, _tableToSegmentMap.get(tableName).size());
      }
    });
  }

  private Optional<QueryDispatcher.QueryResult> runQuery(String sql, @Nullable String expectedErrorMsg, boolean trace)
      throws Exception {
    try {
      // query pinot
      QueryDispatcher.QueryResult queryResult = queryRunner(sql, trace);
      if (expectedErrorMsg == null) {
        Assert.assertTrue(queryResult.getProcessingException() == null,
            "Unexpected exception: " + JsonUtils.objectToPrettyString(queryResult.getProcessingException()));
      } else {
        Assert.assertTrue(queryResult.getProcessingException() != null,
            "Expected error with message '" + expectedErrorMsg + "'. But instead no error was thrown.");
        Pattern pattern = Pattern.compile(expectedErrorMsg, Pattern.DOTALL);
        Assertions.assertThat(queryResult.getProcessingException().getMessage()).matches(pattern);
        return Optional.empty();
      }
      Assert.assertNull(expectedErrorMsg,
          "Expected error with message '" + expectedErrorMsg + "'. But instead rows were returned: "
              + JsonUtils.objectToPrettyString(queryResult.getResultTable()));
      Assert.assertNotNull(queryResult.getResultTable(),
          "Result table is null: " + JsonUtils.objectToPrettyString(queryResult));
      return Optional.of(queryResult);
    } catch (Exception e) {
      if (expectedErrorMsg == null) {
        throw e;
      } else {
        Pattern pattern = Pattern.compile(expectedErrorMsg, Pattern.DOTALL);
        Assert.assertTrue(pattern.matcher(e.getMessage()).matches(),
            String.format("Caught exception '%s', but it did not match the expected pattern '%s'.", e.getMessage(),
                expectedErrorMsg));
      }
    }

    return Optional.empty();
  }

  @DataProvider
  protected Object[][] testResourceQueryTestCaseProviderBoth()
      throws Exception {
    Map<String, QueryTestCase> testCaseMap = getTestCases();
    List<Object[]> providerContent = new ArrayList<>();
    for (Map.Entry<String, QueryTestCase> testCaseEntry : testCaseMap.entrySet()) {
      String testCaseName = testCaseEntry.getKey();
      if (testCaseEntry.getValue()._ignored) {
        continue;
      }

      List<QueryTestCase.Query> queryCases = testCaseEntry.getValue()._queries;
      for (QueryTestCase.Query queryCase : queryCases) {
        if (queryCase._ignored && !_isRunIgnored) {
          continue;
        }

        if (queryCase._outputs != null) {
          String sql = replaceTableName(testCaseName, queryCase._sql);
          String h2Sql = queryCase._h2Sql != null ? replaceTableName(testCaseName, queryCase._h2Sql)
              : replaceTableName(testCaseName, queryCase._sql);
          List<List<Object>> orgRows = queryCase._outputs;
          List<Object[]> expectedRows = new ArrayList<>(orgRows.size());
          for (List<Object> objs : orgRows) {
            expectedRows.add(objs.toArray());
          }
          Object[] testEntry = new Object[]{
              testCaseName, queryCase._ignored, sql, h2Sql, expectedRows, queryCase._expectedException,
              queryCase._keepOutputRowOrder, queryCase._ignoreV2Optimizer, queryCase._ignoreLiteMode
          };
          providerContent.add(testEntry);
        }
      }
    }
    return providerContent.toArray(new Object[][]{});
  }

  @DataProvider
  protected Object[][] testResourceQueryTestCaseProviderWithMetadata()
      throws Exception {
    Map<String, QueryTestCase> testCaseMap = getTestCases();
    List<Object[]> providerContent = new ArrayList<>();
    Set<String> validTestCases = new HashSet<>();
    validTestCases.add("metadata_test");

    for (Map.Entry<String, QueryTestCase> testCaseEntry : testCaseMap.entrySet()) {
      String testCaseName = testCaseEntry.getKey();
      if (!validTestCases.contains(testCaseName)) {
        continue;
      }

      if (testCaseEntry.getValue()._ignored) {
        continue;
      }

      List<QueryTestCase.Query> queryCases = testCaseEntry.getValue()._queries;
      for (QueryTestCase.Query queryCase : queryCases) {

        if (queryCase._ignored && !_isRunIgnored) {
          continue;
        }

        if (queryCase._outputs == null) {
          String sql = replaceTableName(testCaseName, queryCase._sql);
          String h2Sql = queryCase._h2Sql != null ? replaceTableName(testCaseName, queryCase._h2Sql)
              : replaceTableName(testCaseName, queryCase._sql);

          int segmentCount = 0;
          if (queryCase._expectedNumSegments != null) {
            segmentCount = queryCase._expectedNumSegments;
          } else {
            throw new RuntimeException("Unable to test metadata without expected num segments configuration!");
          }

          Object[] testEntry = new Object[]{
              testCaseName, queryCase._ignored, sql, h2Sql, queryCase._expectedException, segmentCount
          };
          providerContent.add(testEntry);
        }
      }
    }
    return providerContent.toArray(new Object[][]{});
  }

  @DataProvider
  protected Object[][] testResourceQueryTestCaseProviderInputOnly()
      throws Exception {
    Map<String, QueryTestCase> testCaseMap = getTestCases();
    List<Object[]> providerContent = new ArrayList<>();
    for (Map.Entry<String, QueryTestCase> testCaseEntry : testCaseMap.entrySet()) {
      if (testCaseEntry.getValue()._ignored) {
        continue;
      }

      String testCaseName = testCaseEntry.getKey();
      List<QueryTestCase.Query> queryCases = testCaseEntry.getValue()._queries;
      for (QueryTestCase.Query queryCase : queryCases) {
        if (queryCase._ignored && !_isRunIgnored) {
          continue;
        }
        if (queryCase._outputs == null) {
          String sql = replaceTableName(testCaseName, queryCase._sql);
          String h2Sql = queryCase._h2Sql != null ? replaceTableName(testCaseName, queryCase._h2Sql)
              : replaceTableName(testCaseName, queryCase._sql);
          Object[] testEntry = new Object[]{
              testCaseName, queryCase._ignored, sql, h2Sql, queryCase._expectedException,
              queryCase._keepOutputRowOrder, queryCase._ignoreV2Optimizer, queryCase._ignoreLiteMode
          };
          providerContent.add(testEntry);
        }
      }
    }
    return providerContent.toArray(new Object[][]{});
  }

  private static String replaceTableName(String testCaseName, String sql) {
    Matcher matcher = TABLE_NAME_REPLACE_PATTERN.matcher(sql);
    return matcher.replaceAll(testCaseName + "_$1");
  }

  // TODO: cache this test case generator
  private Map<String, QueryTestCase> getTestCases()
      throws Exception {
    Map<String, QueryTestCase> testCaseMap = new HashMap<>();
    ClassLoader classLoader = ResourceBasedQueriesTest.class.getClassLoader();
    // Get all test files.
    List<String> testFilenames = new ArrayList<>();
    try (InputStream in = classLoader.getResourceAsStream(QUERY_TEST_RESOURCE_FOLDER);
        BufferedReader br = new BufferedReader(new InputStreamReader(in))) {
      String resource;
      while ((resource = br.readLine()) != null) {
        testFilenames.add(resource);
      }
    }

    // get filter if set
    String fileFilterProp = System.getProperty(FILE_FILTER_PROPERTY);

    // Load each test file.
    for (String testCaseName : testFilenames) {
      if (fileFilterProp != null && !testCaseName.toLowerCase().contains(fileFilterProp.toLowerCase())) {
        continue;
      }

      String testCaseFile = QUERY_TEST_RESOURCE_FOLDER + File.separator + testCaseName;
      URL testFileUrl = classLoader.getResource(testCaseFile);
      // This test only supports local resource loading (e.g. must be a file), not support JAR test loading.
      if (testFileUrl != null && new File(testFileUrl.getFile()).exists()) {
        Map<String, QueryTestCase> testCases =
            MAPPER.readValue(new File(testFileUrl.getFile()), new TypeReference<Map<String, QueryTestCase>>() {
            });
        {
          HashSet<String> hashSet = new HashSet<>(testCaseMap.keySet());
          hashSet.retainAll(testCases.keySet());

          if (!hashSet.isEmpty()) {
            throw new IllegalArgumentException("testCase already exist for the following names: " + hashSet);
          }
        }
        testCaseMap.putAll(testCases);
      }
    }
    return testCaseMap;
  }
}
