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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.FunctionUtils;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.QueryServerEnclosure;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.runtime.MultiStageStatsTreeBuilder;
import org.apache.pinot.query.runtime.operator.MultiStageOperator;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.assertj.core.api.Assertions;
import org.intellij.lang.annotations.Language;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;


/// all special tests that doesn't fit into [org.apache.pinot.query.runtime.queries.ResourceBasedQueriesTest]
/// pattern goes here.
public class QueryRunnerTest extends QueryRunnerTestBase {
  //@formatter:off
  public static final Object[][] ROWS = new Object[][]{
      new Object[]{"foo", "foo", 1},
      new Object[]{"bar", "bar", 42},
      new Object[]{"alice", "alice", 1},
      new Object[]{"bob", "foo", 42},
      new Object[]{"charlie", "bar", 1}
  };
  //@formatter:on
  public static final Schema.SchemaBuilder SCHEMA_BUILDER;

  static {
    SCHEMA_BUILDER = new Schema.SchemaBuilder().addSingleValueDimension("col1", FieldSpec.DataType.STRING, "")
        .addSingleValueDimension("col2", FieldSpec.DataType.STRING, "")
        .addDateTime("ts", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS")
        .addMetric("col3", FieldSpec.DataType.INT, 0)
        .setSchemaName("defaultSchemaName")
        .setEnableColumnBasedNullHandling(true);
  }

  public static List<GenericRow> buildRows(String tableName) {
    List<GenericRow> rows = new ArrayList<>(ROWS.length);
    for (int i = 0; i < ROWS.length; i++) {
      GenericRow row = new GenericRow();
      row.putValue("col1", ROWS[i][0]);
      row.putValue("col2", ROWS[i][1]);
      row.putValue("col3", ROWS[i][2]);
      row.putValue("ts",
          TableType.OFFLINE.equals(TableNameBuilder.getTableTypeFromTableName(tableName)) ? System.currentTimeMillis()
              - TimeUnit.DAYS.toMillis(2) : System.currentTimeMillis());
      rows.add(row);
    }
    return rows;
  }

  protected Map<String, Object> getConfiguration() {
    return Map.of();
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    MockInstanceDataManagerFactory factory1 = new MockInstanceDataManagerFactory("server1");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("a").build(), "a_REALTIME");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("b").build(), "b_REALTIME");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("fact").build(), "fact_OFFLINE");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("c").build(), "c_OFFLINE");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("d").build(), "d");
    factory1.registerTable(SCHEMA_BUILDER.setSchemaName("tbl-escape-naming").build(), "tbl-escape-naming_OFFLINE");
    factory1.addSegment("a_REALTIME", buildRows("a_REALTIME"));
    factory1.addSegment("a_REALTIME", buildRows("a_REALTIME"));
    factory1.addSegment("b_REALTIME", buildRows("b_REALTIME"));
    factory1.addSegment("c_OFFLINE", buildRows("c_OFFLINE"));
    factory1.addSegment("d_OFFLINE", buildRows("d_OFFLINE"));
    factory1.addSegment("tbl-escape-naming_OFFLINE", buildRows("tbl-escape-naming_OFFLINE"));
    for (int segment = 0; segment < 7; segment++) {
      // A distinct group per segment makes both lost and duplicated segments visible in the query result.
      GenericRow row = new GenericRow();
      row.putValue("col1", "segment-" + segment);
      row.putValue("col2", "foo");
      row.putValue("col3", segment % 2 == 0 ? 1 : 42);
      row.putValue("ts", TimeUnit.DAYS.toMillis(19_000));
      factory1.addSegment("fact_OFFLINE", List.of(row));
    }

    MockInstanceDataManagerFactory factory2 = new MockInstanceDataManagerFactory("server2");
    factory2.registerTable(SCHEMA_BUILDER.setSchemaName("a").build(), "a_REALTIME");
    factory2.registerTable(SCHEMA_BUILDER.setSchemaName("c").build(), "c_OFFLINE");
    factory2.registerTable(SCHEMA_BUILDER.setSchemaName("d").build(), "d");
    factory2.addSegment("a_REALTIME", buildRows("a_REALTIME"));
    factory2.addSegment("c_OFFLINE", buildRows("c_OFFLINE"));
    factory2.addSegment("c_OFFLINE", buildRows("c_OFFLINE"));
    factory2.addSegment("d_OFFLINE", buildRows("d_OFFLINE"));
    factory2.addSegment("d_REALTIME", buildRows("d_REALTIME"));

    // Setting up H2 for validation
    setH2Connection();
    Schema schema = SCHEMA_BUILDER.build();
    for (String tableName : List.of("a", "b", "c", "d", "fact")) {
      addTableToH2(tableName, schema);
      addDataToH2(tableName, schema, factory1.buildTableRowsMap().get(tableName));
      addDataToH2(tableName, schema, factory2.buildTableRowsMap().get(tableName));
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

    QueryServerEnclosure server1 = new QueryServerEnclosure(factory1, getConfiguration());
    server1.start();
    // Start server1 to ensure the next server will have a different port.
    QueryServerEnclosure server2 = new QueryServerEnclosure(factory2, getConfiguration());
    server2.start();
    // this doesn't test the QueryServer functionality so the server port can be the same as the mailbox port.
    // this is only use for test identifier purpose.
    int port1 = server1.getPort();
    int port2 = server2.getPort();
    _servers.put(new QueryServerInstance("Server_localhost_" + port1, "localhost", port1, port1), server1);
    _servers.put(new QueryServerInstance("Server_localhost_" + port2, "localhost", port2, port2), server2);

    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(_reducerPort, server1.getPort(), server2.getPort(),
        factory1.getRegisteredSchemaMap(), factory1.buildTableSegmentNameMap(), factory2.buildTableSegmentNameMap(),
        null);
  }

  @AfterClass
  public void tearDown() {
    for (QueryServerEnclosure server : _servers.values()) {
      server.shutDown();
    }
    _mailboxService.shutdown();
  }

  @Test
  public void testFusedBroadcastJoinsAcrossServers()
      throws Exception {
    // Both dimensions have duplicate join keys. COUNT and SUM detect missing or doubled probe rows.
    String sql = "SELECT /*+ joinOptions(left_distribution_type='random',right_distribution_type='broadcast') */ "
        + "b.col3, c.col3, COUNT(*), SUM(a.col3) FROM a JOIN b ON a.col2=b.col2 JOIN c ON a.col3=c.col3 "
        + "GROUP BY b.col3, c.col3";
    String fused = "SET fuseBroadcastJoins=true; " + sql;
    assertEquals(planQuery(fused).getQueryPlan().getQueryStages().size(),
        planQuery(sql).getQueryPlan().getQueryStages().size() - 1);
    QueryDispatcher.QueryResult result = queryRunner(fused, false);
    assertNull(result.getProcessingException());
    compareRowEquals(result.getResultTable(), queryH2(sql));
  }

  @Test
  public void testOfflineLeafFanoutWithBroadcastJoins()
      throws Exception {
    String sql = "SELECT /*+ joinOptions(left_distribution_type='random',right_distribution_type='broadcast') */ "
        + "f.col1, COUNT(*), SUM(f.col3) FROM fact f JOIN b ON f.col2=b.col2 JOIN c ON f.col3=c.col3 "
        + "GROUP BY f.col1";
    List<Object[]> expected = queryH2(sql);
    assertEquals(expected.size(), 7);
    for (int requestedWorkers : List.of(1, 4, 16)) {
      for (boolean fusion : List.of(false, true)) {
        String query = "SET leafStageWorkersPerServer=" + requestedWorkers + "; SET fuseBroadcastJoins=" + fusion
            + "; " + sql;
        QueryDispatcher.QueryResult result = queryRunner(query, true);
        assertNull(result.getProcessingException());
        compareRowEquals(result.getResultTable(), expected);

        // The send's parallelism is the sum reported by the workers that actually ran this leaf stage.
        JsonNode sendStats = result.getQueryStats().stream()
            .filter(stage -> stage != null && !stage.isEmpty()
                && stage.getOperatorType(0) == MultiStageOperator.Type.LEAF)
            .filter(stage -> "fact".equals(
                TableNameBuilder.extractRawTableName(stage.getOperatorStats(0).asJson().path("table").asText())))
            .findFirst().orElseThrow().getLastOperatorStats().asJson();
        assertEquals(sendStats.path("parallelism").asInt(), Math.min(requestedWorkers, 7), query);
      }
    }
  }

  /// The self stats of a node are the node's own value minus its children's. A mailbox send reports its stats from
  /// inside the getNextBlock() call whose time it is still spending, so unless that call is accounted first it
  /// reports less than the input whose call it contains and the subtraction goes negative. A query whose filter
  /// matches nothing makes the end-of-stream block the only block a stage handles, which is when the whole of the
  /// send's time would be missing.
  ///
  /// The time stats have millisecond resolution, and a node that reports 0 has no self stat to check. With a filter
  /// that the server resolves by pruning segments, the whole query often reports 0 everywhere and the test fails.
  /// So the filter sleeps a few milliseconds on every row it reads: it still matches nothing, but the leaf takes
  /// measurable time, and so do the operators that wait for it. The sleep argument is a column, so the planner cannot
  /// fold the filter into a constant. `sleep` only sleeps when assertions are enabled, so the test needs them.
  @Test
  public void testSelfStatsAreNotNegative() {
    if (!FunctionUtils.isAssertEnabled()) {
      throw new SkipException("sleep() only sleeps when assertions are enabled");
    }
    @Language("sql")
    String sql = "SELECT col1, COUNT(*) FROM a WHERE sleep(LENGTH(col1)) < 0 GROUP BY col1";
    QueryDispatcher.QueryResult queryResult = queryRunner(sql, true);
    Map<Integer, DispatchablePlanFragment> planNodes = planQuery(sql).getQueryPlan().getQueryStageMap();
    ObjectNode statsTree =
        new MultiStageStatsTreeBuilder(planNodes, queryResult.getQueryStats()).jsonStatsByStage(1);

    int checked = assertSelfStatsAreNotNegative(statsTree);
    Assert.assertTrue(checked > 0, "expected some self stats to check, got: " + statsTree);
  }

  /// Asserts that no self stat in the tree is negative, and returns how many were checked.
  private static int assertSelfStatsAreNotNegative(JsonNode node) {
    int checked = 0;
    for (String statName : List.of("selfExecutionTimeMs", "selfClockTimeMs", "selfAllocatedMB", "selfGcTimeMs")) {
      JsonNode stat = node.get(statName);
      if (stat != null) {
        Assert.assertTrue(stat.asLong() >= 0,
            statName + " is " + stat.asLong() + ", which means this node reported less than its children, for node "
                + node);
        checked++;
      }
    }
    for (JsonNode child : node.path("children")) {
      checked += assertSelfStatsAreNotNegative(child);
    }
    return checked;
  }

  /// Runs a shuffling query over the two-server setup and checks the per-worker stats reported by every stage.
  /// This is the only place these stats are exercised end to end, through real multi-worker stages and the
  /// cross-server merge of their stat maps.
  @Test
  public void testPerWorkerStats() {
    ObjectNode statsTree = statsTreeOf("SELECT col1, COUNT(*) FROM a GROUP BY col1");

    // Idle workers are reported rather than active ones, so a query where every worker did something must not
    // report any: their absence is the healthy signal.
    Assert.assertNull(findFieldOwner(statsTree, "nonActiveWorkers"),
        "expected no idle worker in a query where every worker contributes, got: " + statsTree);

    // Assertions comparing a single worker's stats against the stage totals collapse to identities on a
    // single-worker stage, so require a stage that actually ran on several workers, otherwise this test would keep
    // passing if the cross-worker merge broke.
    int multiWorkerSends = assertSendStats(statsTree);
    Assert.assertTrue(multiWorkerSends > 0,
        "expected a multi-worker send reporting maxEmittedRows and maxClockTimeMs, got: " + statsTree);
  }

  /// Each operator decides for itself which workers it was idle on, so a query whose filter matches nothing
  /// separates them: the leaf operators were handed segments and are not idle, while everything above them sent
  /// and received nothing and is idle on every worker.
  @Test
  public void testPerWorkerStatsWhenNothingMatches() {
    ObjectNode statsTree = statsTreeOf("SELECT col1, COUNT(*) FROM a WHERE col1 = 'no-such-value' GROUP BY col1");

    // StatMap drops zero-valued keys, so an absent field means zero throughout.
    ObjectNode leaf = findNodeOfType(statsTree, "LEAF");
    Assert.assertNotNull(leaf, "expected a LEAF node in " + statsTree);
    Assert.assertNull(leaf.get("nonActiveWorkers"),
        "expected workers with segments assigned not to be idle even though they emitted nothing: " + leaf);

    ObjectNode leafStageSend = findSendAboveLeaf(statsTree);
    Assert.assertNotNull(leafStageSend, "expected a leaf stage in " + statsTree);
    Assert.assertEquals(leafStageSend.path("emittedRows").asLong(0), 0L, "expected the leaf stage to send nothing");
    Assert.assertEquals(leafStageSend.path("nonActiveWorkers").asLong(0),
        leafStageSend.path("parallelism").asLong(0),
        "expected every worker of a send that sent nothing to be idle: " + leafStageSend);

    ObjectNode receive = findNodeOfType(statsTree, "MAILBOX_RECEIVE");
    Assert.assertNotNull(receive, "expected a MAILBOX_RECEIVE node in " + statsTree);
    Assert.assertEquals(receive.path("nonActiveWorkers").asLong(0), receive.path("parallelism").asLong(0),
        "expected every worker of a receive that got no row to be idle: " + receive);
  }

  private ObjectNode statsTreeOf(@Language("sql") String sql) {
    QueryDispatcher.QueryResult queryResult = queryRunner(sql, true);
    Map<Integer, DispatchablePlanFragment> planNodes = planQuery(sql).getQueryPlan().getQueryStageMap();
    return new MultiStageStatsTreeBuilder(planNodes, queryResult.getQueryStats()).jsonStatsByStage(1);
  }

  @Nullable
  private static ObjectNode findNodeOfType(JsonNode node, String type) {
    if (type.equals(node.path("type").asText())) {
      return (ObjectNode) node;
    }
    for (JsonNode child : node.path("children")) {
      ObjectNode found = findNodeOfType(child, type);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  /// Returns the first node in the tree carrying `field`, or null if none does.
  @Nullable
  private static ObjectNode findFieldOwner(JsonNode node, String field) {
    if (node.get(field) != null) {
      return (ObjectNode) node;
    }
    for (JsonNode child : node.path("children")) {
      ObjectNode found = findFieldOwner(child, field);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  /// Returns the MAILBOX_SEND node of the leaf stage, that is, the one holding the LEAF operator.
  @Nullable
  private static ObjectNode findSendAboveLeaf(JsonNode node) {
    for (JsonNode child : node.path("children")) {
      if ("MAILBOX_SEND".equals(node.path("type").asText()) && "LEAF".equals(child.path("type").asText())) {
        return (ObjectNode) node;
      }
      ObjectNode found = findSendAboveLeaf(child);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  /// Asserts the per-worker invariants on every send node reporting them, and returns how many of those ran on
  /// more than one worker.
  private static int assertSendStats(JsonNode node) {
    int multiWorker = 0;
    JsonNode maxEmittedRows = node.get("maxEmittedRows");
    if (maxEmittedRows != null) {
      long max = maxEmittedRows.asLong();
      long emitted = node.path("emittedRows").asLong(0);
      long parallelism = node.path("parallelism").asLong(0);
      String ctx = " for node " + node;

      // Both are counts over one worker while emittedRows is the sum over all of them, so neither can exceed it.
      // This is what catches a merge function summing where it should take an extremum.
      Assert.assertTrue(max <= emitted, "maxEmittedRows " + max + " exceeds emittedRows " + emitted + ctx);

      long maxClockTimeMs = node.path("maxClockTimeMs").asLong(0);
      long executionTimeMs = node.path("executionTimeMs").asLong(0);
      Assert.assertTrue(maxClockTimeMs <= executionTimeMs,
          "maxClockTimeMs " + maxClockTimeMs + " exceeds the summed executionTimeMs " + executionTimeMs + ctx);
      Assert.assertTrue(maxClockTimeMs >= node.path("clockTimeMs").asLong(0),
          "maxClockTimeMs " + maxClockTimeMs + " is below the average clockTimeMs" + ctx);

      if (parallelism > 1) {
        multiWorker++;
      }
    }
    for (JsonNode child : node.path("children")) {
      multiWorker += assertSendStats(child);
    }
    return multiWorker;
  }

  /// Test compares with expected row count only.
  @Test(dataProvider = "testDataWithSqlToFinalRowCount")
  public void testSqlWithFinalRowCountChecker(String sql, int expectedRows) {
    ResultTable resultTable = queryRunner(sql, false).getResultTable();
    Assert.assertEquals(resultTable.getRows().size(), expectedRows);
  }

  @Test
  public void testJsonExtractScalarFoldedBooleanArrayConsumer() {
    for (boolean nullHandlingEnabled : new boolean[]{false, true}) {
      assertSingleColumnValue("SET enableNullHandling=" + nullHandlingEnabled
          + "; SELECT arraySum(jsonExtractScalar('{\"v\":[true,false]}', '$.v', 'BOOLEAN_ARRAY')) FROM a", 1D, 15);
    }
  }

  @Test
  public void testJsonExtractScalarPathEvaluationFailure() {
    for (boolean nullHandlingEnabled : new boolean[]{false, true}) {
      String options = "SET enableNullHandling=" + nullHandlingEnabled + "; ";
      assertSingleColumnValue(options
          + "SELECT jsonExtractScalar('{\"v\":[]}', '$.v.avg()', 'DOUBLE', 7) FROM a", 7D, 15);
      assertSingleColumnValue(options
          + "SELECT jsonExtractScalar(REPLACE(col1, col1, '{\"v\":[]}'), '$.v.avg()', 'DOUBLE', 7) FROM a", 7D, 15);
      // Both join inputs are needed, so this extract executes as a scalar in an intermediate stage.
      assertSingleColumnValue(options + "SELECT jsonExtractScalar(REPLACE(CONCAT(a.col1, b.col1), "
          + "CONCAT(a.col1, b.col1), '{\"v\":[]}'), '$.v.avg()', 'DOUBLE', 7) "
          + "FROM a JOIN b ON a.col1 = b.col1", 7D, 15);
    }
  }

  @Test
  public void testJsonExtractScalarLiteralDefaultParity() {
    for (String booleanDefault : new String[]{"true", "false"}) {
      assertSingleColumnValue(
          "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', " + booleanDefault + ") FROM a",
          booleanDefault, 15);
      assertSingleColumnValue(
          "SELECT jsonExtractScalar('{\"v\":[null]}', '$.v', 'STRING_ARRAY', " + booleanDefault + ") FROM a",
          new String[]{booleanDefault}, 15);
      assertSingleColumnValue(
          "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', " + booleanDefault
              + ") FROM a JOIN b ON a.col1 = b.col1", booleanDefault, 15);
    }
    String timestamp = "TIMESTAMP '2018-01-01 11:12:53'";
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', " + timestamp + ") FROM a LIMIT 1",
        "2018-01-01 11:12:53", 1);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', DATE '2024-02-29') FROM a LIMIT 1",
        "2024-02-29", 1);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', TIME '11:12:53') FROM a LIMIT 1",
        "11:12:53", 1);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', "
            + "UUID '123e4567-e89b-12d3-a456-426614174000') FROM a LIMIT 1",
        "123e4567-e89b-12d3-a456-426614174000", 1);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'LONG', 9007199254740993.0) FROM a LIMIT 1",
        9007199254740992L, 1);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar('{}', '$.missing', 'STRING', 92233720368547758071) FROM a LIMIT 1",
        "-9", 1);

    // A dynamic path keeps the scalar call above the join. Its default must retain the same SQL-literal spelling used
    // by the single-stage transform rather than becoming epoch-millis text during Rex conversion.
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', " + timestamp
            + ") FROM a JOIN b ON a.col1 = b.col1",
        "2018-01-01 11:12:53", 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', DATE '2024-02-29') "
            + "FROM a JOIN b ON a.col1 = b.col1",
        "2024-02-29", 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', TIME '11:12:53') "
            + "FROM a JOIN b ON a.col1 = b.col1",
        "11:12:53", 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', "
            + "UUID '123e4567-e89b-12d3-a456-426614174000') FROM a JOIN b ON a.col1 = b.col1",
        "123e4567-e89b-12d3-a456-426614174000", 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'BOOLEAN', " + timestamp
            + ") FROM a JOIN b ON a.col1 = b.col1",
        false, 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'LONG', 9007199254740993.0) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        9007199254740992L, 15);
    assertSingleColumnValue(
        "SELECT jsonExtractScalar(a.col1, b.col2, 'STRING', 92233720368547758071) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        "-9", 15);

    for (String function : new String[]{
        "jsonExtractScalar", "jsonExtractScalarFast", "jsonExtractScalarFirstMatch", "jsonExtractScalarFory"
    }) {
      assertSingleColumnValue(
          "SELECT " + function + "(col1, '$.missing', 'STRING', " + timestamp + ") FROM a",
          "2018-01-01 11:12:53", 15);
      assertSingleColumnValue(
          "SELECT " + function + "(col1, '$.missing', 'TIMESTAMP', " + timestamp + ") FROM a",
          "2018-01-01 11:12:53.0", 15);
      assertSingleColumnValue(
          "SELECT " + function + "(col1, '$.missing', 'LONG', 9007199254740993.0) FROM a",
          9007199254740992L, 15);
    }
  }

  @Test
  public void testJsonExtractScalarNullInputWithNonNullDefault() {
    String literalInputQuery =
        "SELECT jsonExtractScalar(CAST(NULL AS VARCHAR), '$.missing', 'INT', 7) FROM a";
    assertSingleColumnValue("SET enableNullHandling=true; " + literalInputQuery, null, 15);
    assertSingleColumnValue("SET enableNullHandling=false; " + literalInputQuery, 7, 15);

    // The path depends on both join inputs, which keeps jsonExtractScalar above the join and exercises FunctionOperand.
    String joinedInputQuery = "SELECT jsonExtractScalar(CAST(NULL AS VARCHAR), "
        + "REPLACE(CONCAT(a.col1, b.col1), CONCAT(a.col1, b.col1), '$.missing'), 'INT', 7) "
        + "FROM a JOIN b ON a.col1 = b.col1";
    assertSingleColumnValue("SET enableNullHandling=true; " + joinedInputQuery, null, 15);
    assertSingleColumnValue("SET enableNullHandling=false; " + joinedInputQuery, 7, 15);

    String joinedInputWithoutDefault = "SELECT jsonExtractScalar(CAST(NULL AS VARCHAR), "
        + "REPLACE(CONCAT(a.col1, b.col1), CONCAT(a.col1, b.col1), '$.missing'), 'INT') "
        + "FROM a JOIN b ON a.col1 = b.col1";
    assertSingleColumnValue("SET enableNullHandling=true; " + joinedInputWithoutDefault, null, 15);
    assertQueryFails("SET enableNullHandling=false; " + joinedInputWithoutDefault, "Cannot resolve JSON path");
  }

  @Test
  public void testJsonExtractScalarUnresolvedArrayWithNullDefault() {
    // Taking the path from the joined table forces intermediate-stage scalar evaluation. Match the leaf transform's
    // explicit SQL NULL behavior under both null-handling modes.
    assertSingleColumnValue(
        "SET enableNullHandling=true; SELECT jsonExtractScalar(a.col1, b.col2, 'INT_ARRAY', NULL) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        null, 15);
    assertSingleColumnValue(
        "SET enableNullHandling=false; SELECT jsonExtractScalar(a.col1, b.col2, 'INT_ARRAY', NULL) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        new int[0], 15);
    assertSingleColumnValue(
        "SET enableNullHandling=true; SELECT jsonExtractScalar(col1, '$.missing', 'INT_ARRAY', NULL) FROM a",
        null, 15);
    assertSingleColumnValue(
        "SET enableNullHandling=false; SELECT jsonExtractScalar(col1, '$.missing', 'INT_ARRAY', NULL) FROM a",
        new int[0], 15);

    assertSingleColumnValue(
        "SET enableNullHandling=true; SELECT jsonExtractScalar(a.col1, b.col2, 'INT', NULL) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        null, 15);
    assertSingleColumnValue(
        "SET enableNullHandling=false; SELECT jsonExtractScalar(a.col1, b.col2, 'INT', NULL) "
            + "FROM a JOIN b ON a.col1 = b.col1",
        0, 15);
  }

  @Test
  public void testJsonExtractScalarResolvedNonArrayWithNullDefault() {
    // The JSON expression uses both join inputs, so these calls cannot be evaluated on either leaf.
    assertSingleColumnValue(
        "SET enableNullHandling=true; SELECT jsonExtractScalar("
            + "CONCAT(CONCAT(CONCAT('{\"v\":42,\"a\":\"', a.col1), "
            + "CONCAT('\",\"b\":\"', b.col1)), '\"}'), "
            + "'$.v', 'INT_ARRAY', NULL) FROM a JOIN b ON a.col1 = b.col1",
        new int[0], 15);
    assertSingleColumnValue(
        "SET enableNullHandling=true; SELECT jsonExtractScalar("
            + "CONCAT(CONCAT(CONCAT('{\"v\":{\"x\":1},\"a\":\"', a.col1), "
            + "CONCAT('\",\"b\":\"', b.col1)), '\"}'), "
            + "'$.v', 'INT_ARRAY', NULL) FROM a JOIN b ON a.col1 = b.col1",
        new int[0], 15);
  }

  /// Runs each expression on the leaf stage (`col3`) and, if `checkIntermediateStage`, through the join in an
  /// intermediate stage (`a.col3 * b.col3`, also 1). A scale-zero decimal operand keeps decimal semantics in the
  /// enclosing arithmetic and does not narrow a `REAL` result. A fractional decimal operand runs as `DOUBLE`.
  @Test(dataProvider = "arithmeticDecimalOperandSql")
  public void testArithmeticFunctionDecimalOperand(String expression, String expectedValue,
      @Nullable ColumnDataType expectedType, boolean checkIntermediateStage) {
    List<String> sqls = new ArrayList<>();
    sqls.add("SELECT " + String.format(expression, "col3") + " FROM a WHERE col3 = 1");
    if (checkIntermediateStage) {
      sqls.add("SELECT " + String.format(expression, "a.col3 * b.col3")
          + " FROM a JOIN b ON a.col1 = b.col1 WHERE a.col3 = 1");
    }
    for (String sql : sqls) {
      QueryDispatcher.QueryResult queryResult = queryRunner(sql, false);
      assertNull(queryResult.getProcessingException(), "Query failed: " + queryResult.getProcessingException());
      ResultTable resultTable = queryResult.getResultTable();
      assertNotNull(resultTable, "Query returned no result table: " + sql);
      assertEquals(resultTable.getRows().size(), 9, sql);
      if (expectedType != null) {
        assertEquals(resultTable.getDataSchema().getColumnDataType(0), expectedType, sql);
      }
      for (Object[] row : resultTable.getRows()) {
        assertEquals(new BigDecimal(row[0].toString()).compareTo(new BigDecimal(expectedValue)), 0,
            sql + " returned " + row[0]);
      }
    }
  }

  /// `greatest` above an aggregate runs in a downstream stage, which reads the aggregate result from the stage before
  /// it. With the literal `1.0` (`DECIMAL(2, 1)`), the result is typed and runs as `DOUBLE`, also inside a cast.
  @Test
  public void testGreatestOfAggregateWithDecimalLiteral() {
    // SUM(col3) over table a is 3 segments x (1 + 42 + 1 + 42 + 1) = 261.
    for (String sql : new String[]{
        "SELECT greatest(CAST(SUM(col3) AS DOUBLE), 1.0) FROM a",
        "SELECT CAST(greatest(CAST(SUM(col3) AS DOUBLE), 1.0) AS DOUBLE) FROM a"
    }) {
      QueryDispatcher.QueryResult queryResult = queryRunner(sql, false);
      assertNull(queryResult.getProcessingException(), "Query failed: " + queryResult.getProcessingException());
      ResultTable resultTable = queryResult.getResultTable();
      assertNotNull(resultTable, "Query returned no result table: " + sql);
      assertEquals(resultTable.getDataSchema().getColumnDataType(0), ColumnDataType.DOUBLE, sql);
      assertEquals(resultTable.getRows().size(), 1, sql);
      assertEquals(resultTable.getRows().get(0)[0], 261D, sql);
    }
  }

  @DataProvider(name = "arithmeticDecimalOperandSql")
  public Object[][] arithmeticDecimalOperandSql() {
    return new Object[][]{
        // Scale-zero decimal: the division is not an integer division and the addition does not overflow INT.
        {"greatest(%s, CAST(3 AS DECIMAL(5, 0))) / 2", "1.5", null, true},
        {"greatest(%s, CAST(2147483647 AS DECIMAL(10, 0))) + 1", "2147483648", null, true},
        // Scale-zero decimal with REAL: the leaf does not round the result to a float. The intermediate stage runs
        // (FLOAT, INT) and (FLOAT, LONG) with the FLOAT implementation, which rounds these values. So it is not
        // checked.
        {"greatest(CAST(%s AS REAL), CAST(16777217 AS DECIMAL(20, 0)))", "16777217", null, false},
        {"greatest(CAST(%s AS REAL), CAST(16777217 AS DECIMAL(8, 0)))", "16777217", null, false},
        {"least(CAST(%s AS REAL), CAST(-16777217 AS DECIMAL(20, 0)))", "-16777217", null, false},
        // Fractional decimal: runs and is typed as DOUBLE.
        {"greatest(CAST(%s AS DOUBLE), 1.5)", "1.5", ColumnDataType.DOUBLE, true},
        {"least(%s, 0.5)", "0.5", ColumnDataType.DOUBLE, true},
        {"greatest(%s, 1.5) / 2", "0.75", ColumnDataType.DOUBLE, true},
        {"greatest(CAST(%s AS REAL), 16777217.5)", "16777217.5", ColumnDataType.DOUBLE, true},
        {"moduloOrZero(%s, 2.5)", "1", ColumnDataType.DOUBLE, true},
        {"negate(%s * 1.5)", "-1.5", ColumnDataType.DOUBLE, true}
    };
  }

  private void assertSingleColumnValue(String sql, Object expectedValue, int expectedRows) {
    QueryDispatcher.QueryResult queryResult = queryRunner(sql, false);
    assertNull(queryResult.getProcessingException(), "Query failed: " + queryResult.getProcessingException());
    ResultTable resultTable = queryResult.getResultTable();
    assertNotNull(resultTable, "Query returned no result table: " + sql);
    assertEquals(resultTable.getRows().size(), expectedRows);
    for (Object[] row : resultTable.getRows()) {
      assertEquals(row.length, 1);
      assertEquals(row[0], expectedValue, sql);
    }
  }

  /// Test automatically compares against H2.
  ///
  /// @deprecated do not add to this test set. this class will be broken down and clean up.
  ///   add your test to the appropriate files in [org.apache.pinot.query.runtime.queries] instead.
  @Test(dataProvider = "testSql")
  public void testSqlWithH2Checker(String sql)
      throws Exception {
    ResultTable resultTable = queryRunner(sql, false).getResultTable();
    // query H2 for data
    List<Object[]> expectedRows = queryH2(sql);
    compareRowEquals(resultTable, expectedRows);
  }

  /// Test compares against its desired exceptions.
  @Test(dataProvider = "testDataWithSqlExecutionExceptions")
  public void testSqlWithExceptionMsgChecker(String sql, @Language("regexp") String expectedError) {
    assertQueryFails(sql, expectedError);
  }

  private void assertQueryFails(String sql, String expectedError) {
    try {
      // query pinot
      QueryDispatcher.QueryResult queryResult = queryRunner(sql, false);
      if (queryResult.getProcessingException() != null) {
        throw new RuntimeException(queryResult.getProcessingException().getMessage());
      }
      ResultTable resultTable = queryResult.getResultTable();
      Assert.fail("Expected error with message '" + expectedError + "'. But instead rows were returned: "
          + JsonUtils.objectToPrettyString(resultTable));
    } catch (Exception e) {
      String exceptionMessage = e.getMessage();
      Assertions.assertThat(exceptionMessage)
          .withFailMessage("Exception should contain: " + expectedError + ", but found: " + exceptionMessage)
          .contains(expectedError);
    }
  }

  /// RLS filters are stamped onto the leaf's query options, which is also the only place the planner records that the
  /// leaf must finalize its aggregates (`is_partitioned_by_group_by_keys` makes the aggregate `AggType.DIRECT`, so no
  /// stage above it can finalize anything). Stamping must merge, not replace: dropping the flag makes the leaf emit a
  /// raw `IntOpenHashSet` into a column typed `INT`. Table b lives on a single server, so one row per group.
  @Test
  public void testDirectAggregateWithRowLevelSecurityFilter() {
    String sql = "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true') */ col1, DISTINCTCOUNT(col3) FROM b "
        + "GROUP BY col1 ORDER BY col1";
    Map<String, String> rlsFilters = Map.of(RlsUtils.buildRlsFilterKey("b"), "col3 > 1");
    QueryDispatcher.QueryResult queryResult = queryRunner(sql, false, rlsFilters);
    Assert.assertNull(queryResult.getProcessingException(), "Query failed: " + queryResult.getProcessingException());
    // The RLS filter keeps only the two rows with col3 = 42.
    compareRowEquals(queryResult.getResultTable(), List.of(new Object[]{"bar", 1}, new Object[]{"bob", 1}), true);
  }

  /// The leaf stage applies the RLS filter before the user filter. The user expression is a number on the rows that
  /// the RLS filter allows (`col3 = 42`: bar and bob) and throws on every other row, so the query fails if the leaf
  /// evaluates it on a hidden row.
  @Test
  public void testUserFilterDoesNotRunOnRowsHiddenByRowLevelSecurity() {
    String sql = "SELECT col1 FROM b WHERE CAST(REPLACE(REPLACE(col1, 'bar', '1'), 'bob', '2') AS INT) > 0 "
        + "ORDER BY col1";
    Map<String, String> rlsFilters = Map.of(RlsUtils.buildRlsFilterKey("b"), "col3 > 1");
    QueryDispatcher.QueryResult queryResult = queryRunner(sql, false, rlsFilters);
    Assert.assertNull(queryResult.getProcessingException(), "Query failed: " + queryResult.getProcessingException());
    compareRowEquals(queryResult.getResultTable(), List.of(new Object[]{"bar"}, new Object[]{"bob"}), true);
  }

  @DataProvider(name = "testDataWithSqlToFinalRowCount")
  protected Object[][] provideTestSqlAndRowCount() {
    //@formatter:off
    return new Object[][]{
        // special hint test, the table is not actually partitioned by col1, thus this hint gives wrong result. but
        // b/c in order to test whether this hint produces the proper optimized plan, we are making this assumption
        new Object[]{
            "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true') */ col1, COUNT(*) FROM a GROUP BY 1 "
                + "ORDER BY 2",
            10
        },

        // special hint test, we want to try if dynamic broadcast works for just any random table */
        new Object[]{
            "SELECT /*+ joinOptions(join_strategy='dynamic_broadcast') */ col1 FROM a WHERE a.col1 IN "
                + "(SELECT b.col2 FROM b WHERE b.col3 < 10) AND a.col3 > 0",
            9
        },

        // using join clause
        new Object[]{"SELECT * FROM a JOIN b USING (col1)", 15},

        // cannot compare with H2 w/o an ORDER BY because ordering is indeterminate
        new Object[]{"SELECT * FROM a LIMIT 2", 2},

        // test dateTrunc
        //   - on leaf stage
        new Object[]{"SELECT dateTrunc('DAY', ts) FROM a LIMIT 10", 10},
        new Object[]{"SELECT dateTrunc('DAY', CAST(col3 AS BIGINT)) FROM a LIMIT 10", 10},
        //   - on intermediate stage
        new Object[]{"SELECT dateTrunc('DAY', a.ts + b.ts) FROM a JOIN b ON a.col1 = b.col1 AND a.col2 = b.col2", 15},
        new Object[]{"SELECT dateTrunc('DAY', CAST(MAX(a.col3) AS BIGINT)) FROM a", 1},

        // ScalarFunction
        // test function can be used in predicate/leaf/intermediate stage (using regexpLike)
        new Object[]{"SELECT a.col1, b.col1 FROM a JOIN b ON a.col3 = b.col3 WHERE regexpLikeVar(a.col2, b.col1)", 9},
        new Object[]{"SELECT a.col1, b.col1 FROM a JOIN b ON a.col3 = b.col3 WHERE regexp_like_var(a.col2, b.col1)", 9},
        new Object[]{"SELECT regexpLikeVar(a.col1, b.col1) FROM a JOIN b ON a.col3 = b.col3", 39},
        new Object[]{"SELECT regexp_like_var(a.col1, b.col1) FROM a JOIN b ON a.col3 = b.col3", 39},

        // test function with @ScalarFunction annotation and alias works (using round_decimal)
        new Object[]{"SELECT roundDecimal(col3) FROM a", 15},
        new Object[]{"SELECT round_decimal(col3) FROM a", 15},
        new Object[]{"SELECT col1, roundDecimal(COUNT(*)) FROM a GROUP BY col1", 5},
        new Object[]{"SELECT col1, round_decimal(COUNT(*)) FROM a GROUP BY col1", 5},

        // test json_extract_scalar resolves on the intermediate stage. Taking the jsonPath from the joined table
        // keeps the call above the join, so it can only be answered by the scalar function. col1 is not JSON, so
        // every row falls back to the default value and the query is a pure row-count check.
        new Object[]{"SELECT json_extract_scalar(a.col1, b.col2, 'INT', 0) FROM a JOIN b ON a.col1 = b.col1", 15},
        new Object[]{"SELECT jsonExtractScalar(a.col1, '$.x', 'INT', 0) FROM a JOIN b ON a.col1 = b.col1", 15},
        // Empty all-literal arrays stay as runtime calls because Calcite cannot represent a typed empty array literal.
        // Execute every supported array storage family to guard result serialization.
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'INT_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'LONG_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'FLOAT_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'DOUBLE_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'BOOLEAN_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'TIMESTAMP_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'STRING_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', '$.missing', 'BIG_DECIMAL_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{\"v\":[true,false]}', '$.v', 'BOOLEAN_ARRAY') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{\"v\":[1.25,2.5]}', '$.v', 'BIG_DECIMAL_ARRAY') FROM a", 15},
        // nullableParameters on the four-argument scalar must preserve the three-argument overload's null-path
        // short-circuit instead of attempting to compile a null JSONPath.
        new Object[]{"SELECT jsonExtractScalar('{}', CAST(NULL AS VARCHAR), 'INT') FROM a", 15},
        new Object[]{"SELECT jsonExtractScalar('{}', CAST(NULL AS VARCHAR), 'INT', 7) FROM a", 15},

        // test queries with special query options attached
        //   - when leaf limit is set, each server returns multiStageLeafLimit number of rows only.
        new Object[]{"SET multiStageLeafLimit = 1; SELECT * FROM a", 2},

        // test groups limit in both leaf and intermediate stage
        new Object[]{"SET numGroupsLimit = 1; SELECT col1, COUNT(*) FROM a GROUP BY col1", 1},
        new Object[]{"SET numGroupsLimit = 2; SELECT col1, COUNT(*) FROM a GROUP BY col1", 2},
        new Object[]{
            "SET numGroupsLimit = 1; "
                + "SELECT a.col2, b.col2, COUNT(*) FROM a JOIN b USING (col1) GROUP BY a.col2, b.col2",
            1
        },
        new Object[]{
            "SET numGroupsLimit = 2; "
                + "SELECT a.col2, b.col2, COUNT(*) FROM a JOIN b USING (col1) GROUP BY a.col2, b.col2",
            2
        },
        new Object[]{
            "SET numGroupsLimit = 2; "
                + "SELECT /*+ aggOptions(num_groups_limit='1') */ col1, COUNT(*) FROM a GROUP BY col1",
            1
        },
        new Object[]{
            "SET numGroupsLimit = 1; "
                + "SELECT /*+ aggOptions(num_groups_limit='5') */ col1, COUNT(*) FROM a GROUP BY col1",
            5
        },
        new Object[]{
            "SET numGroupsLimit = 1; SET errorOnNumGroupsLimit = true; "
                + "SELECT /*+ aggOptions(num_groups_limit='100') */ col1, COUNT(*) FROM a GROUP BY col1",
            5
        },
        new Object[]{
            "SET numGroupsLimit = 1; "
                + "SELECT /*+ aggOptions(num_groups_limit='100', error_on_num_groups_limit='true') */ "
                + "col1, COUNT(*) FROM a GROUP BY col1",
            5
        },
        new Object[]{
            "SET numGroupsLimit = 2; "
                + "SELECT /*+ aggOptions(num_groups_limit='1') */ a.col2, b.col2, COUNT(*) FROM a JOIN b USING (col1) "
                + "GROUP BY a.col2, b.col2",
            1
        },
        new Object[]{"SELECT * FROM default.\"tbl-escape-naming\"", 5},
        new Object[]{"SELECT * FROM \"default\".\"tbl-escape-naming\"", 5}
    };
    //@formatter:on
  }

  @DataProvider(name = "testDataWithSqlExecutionExceptions")
  protected Iterator<Object[]> provideTestSqlWithExecutionException() {
    List<Object[]> testCases = new ArrayList<>();
    // Missing index
    testCases.add(new Object[]{"SELECT col1 FROM a WHERE textMatch(col1, 'f') LIMIT 10", "without text index"});

    // The leaf stops at 2 groups per segment and the hash exchange spreads those 2 groups across the 2 intermediate
    // workers (1 each, staying under the limit), so only the leaf can detect that groups were dropped.
    testCases.add(new Object[]{
        "SET numGroupsLimit = 2; SET errorOnNumGroupsLimit = true; SELECT col1, COUNT(*) FROM a GROUP BY col1",
        "NUM_GROUPS_LIMIT has been reached at: LeafOperator"
    });
    // The num_groups_limit hint overrides numGroupsLimit in the leaf stage too.
    testCases.add(new Object[]{
        "SET numGroupsLimit = 100; SET errorOnNumGroupsLimit = true; "
            + "SELECT /*+ aggOptions(num_groups_limit='2') */ col1, COUNT(*) FROM a GROUP BY col1",
        "The leaf stage stops at 2 groups per segment"
    });
    // Direct leaf aggregate (no intermediate stage) also applies the num_groups_limit hint.
    testCases.add(new Object[]{
        "SELECT /*+ aggOptions(is_partitioned_by_group_by_keys='true', num_groups_limit='1', "
            + "error_on_num_groups_limit='true') */ col1, COUNT(*) FROM a GROUP BY col1",
        "NUM_GROUPS_LIMIT has been reached at: LeafOperator"
    });
    testCases.add(new Object[]{"SELECT col1, textMatch(col1, 'f') FROM a LIMIT 10", "without text index"});

    // Query hint with dynamic broadcast pipeline breaker should return error upstream
    testCases.add(new Object[]{
        "SELECT /*+ joinOptions(join_strategy='dynamic_broadcast') */ col1 FROM a WHERE a.col1 IN "
            + "(SELECT b.col2 FROM b WHERE textMatch(col1, 'f')) AND a.col3 > 0",
        "without text index"
    });

    // Timeout exception should occur with this option:
    // - During submission: "Error occurred during stage submission: Timeout"
    // - During execution on receiver side: "Timed out on stage 0 waiting for data from child stage 1"
    // - During execution on sender side: "Received 1 error from stage 1 on serverId: Timing out on: HASH_JOIN"
    testCases.add(new Object[]{
        "SET timeoutMs = 1; SELECT * FROM a JOIN b ON a.col1 = b.col1 JOIN c ON a.col1 = c.col1",
        "Tim"
    });

    // Function with incorrect argument signature should throw runtime exception when casting string to numeric
    testCases.add(new Object[]{"SELECT least(a.col2, b.col3) FROM a JOIN b ON a.col1 = b.col1", "For input string:"});

    // Scalar function that doesn't have a valid use should throw an exception on the leaf stage
    //   - predicate only functions:
    testCases.add(new Object[]{"SELECT * FROM a WHERE textMatch(col1, 'f')", "without text index"});
    testCases.add(new Object[]{"SELECT * FROM a WHERE text_match(col1, 'f')", "without text index"});

    //  - transform only functions
    testCases.add(new Object[]{"SELECT jsonExtractKey(col1, 'path') FROM a", "was expecting (JSON String"});
    testCases.add(new Object[]{"SELECT json_extract_key(col1, 'path') FROM a", "was expecting (JSON String"});

    //  - PlaceholderScalarFunction registered will throw on intermediate stage, but works on leaf stage.
    //    - checked "Illegal Json Path" as col1 is not actually a json string, but the call is correctly triggered.
    testCases.add(
        new Object[]{"SELECT CAST(jsonExtractScalar(col1, 'path', 'INT') AS INT) FROM a", "Cannot resolve JSON path"});
    //    - a constant-foldable jsonPath must be folded by PinotEvaluateLiteralRule and then applied like a literal.
    //      Reaching "Cannot resolve JSON path" (rather than ParserUtils' "single-quoted literal values") is what
    //      proves the fold happened, so this pins the reason jsonPath does not require a literal in
    //      TransformFunctionType#jsonExtractScalarOperandTypeChecker.
    testCases.add(new Object[]{
        "SELECT CAST(jsonExtractScalar(col1, CONCAT('pa', 'th'), 'INT') AS INT) FROM a", "Cannot resolve JSON path"});
    //    - the flip side: a jsonPath that cannot fold to a literal is still rejected, on the leaf stage rather than
    //      during validation. Covers all four variants, which share the operand type checker.
    for (String jsonExtractScalar : new String[]{
        "jsonExtractScalar", "jsonExtractScalarFast", "jsonExtractScalarFirstMatch", "jsonExtractScalarFory"
    }) {
      testCases.add(new Object[]{
          "SELECT " + jsonExtractScalar + "(col1, col2, 'INT') FROM a",
          "Expect the 2nd and 3rd arguments of transform function: " + jsonExtractScalar
              + "(jsonFieldName, 'jsonPath', 'resultsType', ['defaultValue']) to be single-quoted literal values"
      });
    }

    // Positive int keys (only included ones that will be parsed for this query)
    for (String key : new String[]{
        QueryOptionKey.MAX_EXECUTION_THREADS,
        QueryOptionKey.NUM_GROUPS_LIMIT,
        QueryOptionKey.MAX_INITIAL_RESULT_HOLDER_CAPACITY,
        QueryOptionKey.MAX_STREAMING_PENDING_BLOCKS,
        QueryOptionKey.MAX_ROWS_IN_JOIN
    }) {
      for (String value : new String[]{"-10000000000", "-2147483648", "-1", "0", "2147483648", "10000000000"}) {
        testCases.add(new Object[]{
            "set " + key + " = " + value + "; SELECT col1, count(*) FROM a GROUP BY col1",
            key + " must be a number between 1 and 2^31-1, got: " + value
        });
      }
    }

    return testCases.iterator();
  }
}
