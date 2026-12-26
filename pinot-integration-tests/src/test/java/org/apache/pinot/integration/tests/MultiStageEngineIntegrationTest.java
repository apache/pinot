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
package org.apache.pinot.integration.tests;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.model.HelixConfigScope;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.builder.HelixConfigScopeBuilder;
import org.apache.pinot.broker.requesthandler.BrokerRequestHandlerDelegate;
import org.apache.pinot.common.proto.Mailbox;
import org.apache.pinot.common.proto.PinotMailboxGrpc;
import org.apache.pinot.common.proto.PinotQueryWorkerGrpc;
import org.apache.pinot.common.proto.Worker;
import org.apache.pinot.controller.api.resources.PinotQueryResource.MultiStageQueryValidationRequest;
import org.apache.pinot.query.grpc.ReceiverIdentity;
import org.apache.pinot.query.mailbox.channel.ChannelUtils;
import org.apache.pinot.query.planner.validation.ArrayToMvValidationVisitor;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.FileFormat;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.util.TestUtils;
import org.assertj.core.api.Assertions;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.common.function.scalar.StringFunctions.*;
import static org.apache.pinot.integration.tests.ClusterIntegrationTestUtils.getBrokerQueryApiUrl;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class MultiStageEngineIntegrationTest extends BaseClusterIntegrationTestSet {
  private static final String SCHEMA_FILE_NAME = "On_Time_On_Time_Performance_2014_100k_subset_nonulls.schema";
  private static final String DEFAULT_DATABASE_NAME = CommonConstants.DEFAULT_DATABASE;
  private static final String DATABASE_NAME = "db1";
  private static final String TABLE_NAME_WITH_DATABASE = DATABASE_NAME + "." + DEFAULT_TABLE_NAME;
  private String _tableName = DEFAULT_TABLE_NAME;

  private static final String DIM_TABLE_DATA_PATH = "dimDayOfWeek_data.csv";
  private static final String DIM_TABLE_SCHEMA_PATH = "dimDayOfWeek_schema.json";
  private static final String DIM_TABLE_TABLE_CONFIG_PATH = "dimDayOfWeek_config.json";
  private static final Integer DIM_NUMBER_OF_RECORDS = 7;
  private static final String DIM_TABLE = "daysOfWeek";

  @Override
  protected String getSchemaFileName() {
    return SCHEMA_FILE_NAME;
  }

  @Override
  protected TableConfig createOfflineTableConfig() {
    // Enable the TimeSegmentPruner so that useBrokerPruning can eliminate segments based on time
    // filters. Without this, the broker has no pruner registered and cannot determine that
    // DaysSinceEpoch < 0 matches zero segments — which is required for the short-circuit tests.
    TableConfig tableConfig = super.createOfflineTableConfig();
    tableConfig.setRoutingConfig(new RoutingConfig(null, List.of("time"), null, null));
    return tableConfig;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);

    // Start the Pinot cluster
    startZk();
    startController();

    // Set the multi-stage max server query threads for the cluster, so that we can test the query queueing logic
    // in the MultiStageBrokerRequestHandler
    HelixConfigScope scope =
        new HelixConfigScopeBuilder(HelixConfigScope.ConfigScopeProperty.CLUSTER).forCluster(getHelixClusterName())
            .build();
    _helixManager.getConfigAccessor()
        .set(scope, CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_ENGINE_MAX_SERVER_QUERY_THREADS, "30");

    startBroker();
    startServer();
    setupTenants();

    // Create and upload the schema and table config
    Schema schema = createSchema();
    addSchema(schema);
    TableConfig tableConfig = createOfflineTableConfig();
    addTableConfig(tableConfig);

    // Unpack the Avro files
    List<File> avroFiles = unpackAvroData(_tempDir);

    // Create and upload segments
    ClusterIntegrationTestUtils.buildSegmentsFromAvro(avroFiles, tableConfig, schema, 0, _segmentDir, _tarDir);
    uploadSegments(getTableName(), _tarDir);

    // Set up the H2 connection
    setUpH2Connection(avroFiles);

    // Initialize the query generator
    setUpQueryGenerator(avroFiles);

    // Wait for all documents loaded
    waitForAllDocsLoaded(600_000L);

    setupTableWithNonDefaultDatabase(avroFiles);
    setupDimensionTable();
  }

  @Override
  protected Map<String, String> getExtraQueryProperties() {
    // Increase timeout for this test since it keeps failing in CI.
    Map<String, String> timeoutProperties = new HashMap<>();
    timeoutProperties.put("brokerReadTimeoutMs", "120000");
    timeoutProperties.put("brokerConnectTimeoutMs", "60000");
    timeoutProperties.put("brokerHandshakeTimeoutMs", "60000");
    return timeoutProperties;
  }

  private void setupTableWithNonDefaultDatabase(List<File> avroFiles)
      throws Exception {
    _tableName = TABLE_NAME_WITH_DATABASE;
    String defaultCol = "ActualElapsedTime";
    String customCol = "ActualElapsedTime_2";
    Schema schema = createSchema();
    schema.addField(new MetricFieldSpec(customCol, FieldSpec.DataType.INT));
    addSchema(schema);
    TableConfig tableConfig = createOfflineTableConfig();
    assert tableConfig.getIndexingConfig().getNoDictionaryColumns() != null;
    List<String> noDicCols = new ArrayList<>(DEFAULT_NO_DICTIONARY_COLUMNS);
    noDicCols.add(customCol);
    tableConfig.getIndexingConfig().setNoDictionaryColumns(noDicCols);
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig(customCol, defaultCol)));
    tableConfig.setIngestionConfig(ingestionConfig);
    addTableConfig(tableConfig);

    // Create and upload segments to 'db1.mytable'
    TestUtils.ensureDirectoriesExistAndEmpty(_segmentDir, _tarDir);
    ClusterIntegrationTestUtils.buildSegmentsFromAvro(avroFiles, tableConfig, schema, 0, _segmentDir, _tarDir);
    uploadSegments(getTableName(), _tarDir);

    // Wait for all documents loaded
    waitForAllDocsLoaded(600_000L);
    _tableName = DEFAULT_TABLE_NAME;
  }

  protected void setupTenants()
      throws IOException {
  }

  @BeforeMethod
  @Override
  public void resetMultiStage() {
    setUseMultiStageQueryEngine(true);
  }

  @Test
  @Override
  public void testHardcodedQueries()
      throws Exception {
    super.testHardcodedQueries();
  }

  @Test
  public void testSingleValueQuery()
      throws Exception {
    String query = "select sum(ActualElapsedTime) from mytable WHERE ActualElapsedTime > "
        + "(select avg(ActualElapsedTime) as avg_profit from mytable)";
    JsonNode jsonNode = postQuery(query);
    long joinResult = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();

    // The query of `SELECT avg(ActualElapsedTime) FROM mytable` is -1412.435033969449
    query = "select sum(ActualElapsedTime) as profit from mytable WHERE ActualElapsedTime > -1412.435033969449";
    jsonNode = postQuery(query);
    long expectedResult = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();
    assertEquals(joinResult, expectedResult);
  }

  @Test
  public void testAllLeafStagesEmptyBrokerResponses()
      throws Exception {
    String table = "mytable";
    assertAllLeafStagesEmptyRows("SELECT AirlineID, Carrier FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(), "LONG", "STRING");
    assertAllLeafStagesEmptyRows("SELECT COUNT(*) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(List.<Object>of(0)), "LONG");
    assertAllLeafStagesEmptyRows("SELECT SUM(ActualElapsedTime) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList((Object) null)), "LONG");
    assertAllLeafStagesEmptyRows("SELECT COUNT(*) + 1 FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(List.<Object>of(1)), "LONG");
    assertAllLeafStagesEmptyRows(
        "SELECT COALESCE(SUM(ActualElapsedTime), 0) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(List.<Object>of(0)), "LONG");
    assertAllLeafStagesEmptyRows("SELECT COUNT(*) FROM " + table + " WHERE DaysSinceEpoch < 0 HAVING COUNT(*) > 0",
        List.of(), "LONG");
    assertAllLeafStagesEmptyRows(
        "SELECT AirlineID, COUNT(*) FROM " + table + " WHERE DaysSinceEpoch < 0 GROUP BY AirlineID",
        List.of(), "LONG", "LONG");
    // MIN/MAX return null on empty input (not +/-INFINITY)
    assertAllLeafStagesEmptyRows("SELECT MIN(ActualElapsedTime) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList((Object) null)), "INT");
    assertAllLeafStagesEmptyRows("SELECT MAX(ActualElapsedTime) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList((Object) null)), "INT");
    // AVG returns null on empty input
    assertAllLeafStagesEmptyRows("SELECT AVG(ActualElapsedTime) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList((Object) null)), "DOUBLE");
    // Multi-aggregate row alignment
    assertAllLeafStagesEmptyRows(
        "SELECT MIN(ActualElapsedTime), MAX(ActualElapsedTime), AVG(ActualElapsedTime), COUNT(*)"
            + " FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList(null, null, null, 0L)), "INT", "INT", "DOUBLE", "LONG");
    // HAVING with IS NULL
    assertAllLeafStagesEmptyRows(
        "SELECT SUM(ActualElapsedTime) FROM " + table
            + " WHERE DaysSinceEpoch < 0 HAVING SUM(ActualElapsedTime) IS NULL",
        List.of(Arrays.asList((Object) null)), "LONG");
    // Window function over empty input
    assertAllLeafStagesEmptyRows(
        "SELECT SUM(ActualElapsedTime) OVER () FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(), "LONG");
  }

  @Test
  public void testAllLeafStagesEmptyBrokerResponsesWithPhysicalOptimizer()
      throws Exception {
    // Same short-circuit behavior must hold under the multi-stage physical optimizer, which previously failed with
    // "No routing entry for offline or realtime type" when a leaf stage had no routable segments.
    String table = "mytable";
    String prefix = "SET useBrokerPruning = 'true'; SET usePhysicalOptimizer = 'true'; ";
    assertAllLeafStagesEmptyRows(prefix, "SELECT AirlineID, Carrier FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(), "LONG", "STRING");
    assertAllLeafStagesEmptyRows(prefix, "SELECT COUNT(*) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(List.<Object>of(0)), "LONG");
    assertAllLeafStagesEmptyRows(prefix, "SELECT SUM(ActualElapsedTime) FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(Arrays.asList((Object) null)), "LONG");
    assertAllLeafStagesEmptyRows(prefix, "SELECT COUNT(*) + 1 FROM " + table + " WHERE DaysSinceEpoch < 0",
        List.of(List.<Object>of(1)), "LONG");
    assertAllLeafStagesEmptyRows(prefix,
        "SELECT AirlineID, COUNT(*) FROM " + table + " WHERE DaysSinceEpoch < 0 GROUP BY AirlineID",
        List.of(), "LONG", "LONG");
  }

  /// The mailbox and query servers of a running cluster reject requests that say they are meant for another instance.
  /// Shows that the instance ids reach the receivers of a real server and broker, and that the check is on by default.
  /// The other tests of this class show that the requests of real plans, which carry the ids, are accepted.
  @Test
  public void testReceiversRejectRequestsForAnotherInstance()
      throws Exception {
    String otherInstanceId = "Server_other-host_8098";
    String serverInstanceId = _serverStarters.get(0).getInstanceId();
    InstanceConfig serverConfig = _helixAdmin.getInstanceConfig(getHelixClusterName(), serverInstanceId);
    // Every instance of the test cluster runs on this host
    String host = "localhost";

    // Stage plan request (the cancel of an unknown query, which is harmless when accepted)
    int queryServerPort = serverConfig.getRecord()
        .getIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_SERVICE_PORT_KEY, -1);
    ManagedChannel queryServerChannel = ManagedChannelBuilder.forAddress(host, queryServerPort).usePlaintext().build();
    try {
      Metadata headers = new Metadata();
      ReceiverIdentity.addTargetInstanceIdHash(headers, QueryServerInstance.hashInstanceId(otherInstanceId));
      StatusRuntimeException e = expectThrows(StatusRuntimeException.class, () -> cancel(queryServerChannel, headers));
      assertMisroutedTo(e, serverInstanceId);

      Metadata ownHeaders = new Metadata();
      ReceiverIdentity.addTargetInstanceIdHash(ownHeaders, QueryServerInstance.hashInstanceId(serverInstanceId));
      cancel(queryServerChannel, ownHeaders);
    } finally {
      queryServerChannel.shutdownNow();
    }

    // Mailbox streams, to the server and to the broker
    int serverMailboxPort = serverConfig.getRecord()
        .getIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY, -1);
    assertMailboxStreamRejected(host, serverMailboxPort, otherInstanceId, serverInstanceId);
    String brokerInstanceId = _brokerStarters.get(0).getInstanceId();
    InstanceConfig brokerConfig = _helixAdmin.getInstanceConfig(getHelixClusterName(), brokerInstanceId);
    int brokerMailboxPort = brokerConfig.getRecord()
        .getIntField(CommonConstants.Helix.Instance.MULTI_STAGE_QUERY_ENGINE_MAILBOX_PORT_KEY, -1);
    assertMailboxStreamRejected(host, brokerMailboxPort, otherInstanceId, brokerInstanceId);
  }

  private static void cancel(ManagedChannel channel, Metadata headers) {
    PinotQueryWorkerGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
        .withDeadlineAfter(10, TimeUnit.SECONDS).cancel(Worker.CancelRequest.newBuilder().setRequestId(-1).build());
  }

  private static void assertMailboxStreamRejected(String host, int port, String targetInstanceId,
      String receiverInstanceId)
      throws Exception {
    ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
    try {
      Metadata headers = new Metadata();
      headers.put(ChannelUtils.MAILBOX_ID_METADATA_KEY, "-1|1|0|0|0");
      ReceiverIdentity.addTargetInstanceIdHash(headers, QueryServerInstance.hashInstanceId(targetInstanceId));
      CompletableFuture<Throwable> error = new CompletableFuture<>();
      StreamObserver<Mailbox.MailboxContent> stream = PinotMailboxGrpc.newStub(channel)
          .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
          .withDeadlineAfter(10, TimeUnit.SECONDS)
          .open(new StreamObserver<>() {
            @Override
            public void onNext(Mailbox.MailboxStatus value) {
            }

            @Override
            public void onError(Throwable t) {
              error.complete(t);
            }

            @Override
            public void onCompleted() {
              error.complete(null);
            }
          });
      stream.onNext(Mailbox.MailboxContent.newBuilder().setMailboxId("-1|1|0|0|0").setWaitForMore(true).build());
      Throwable t = error.get(10, TimeUnit.SECONDS);
      assertNotNull(t, "The mailbox server at " + host + ":" + port + " accepted a stream for another instance");
      assertMisroutedTo(t, receiverInstanceId);
    } finally {
      channel.shutdownNow();
    }
  }

  /// Asserts that `t` is the rejection of a request by the instance with the given id.
  private static void assertMisroutedTo(Throwable t, String receiverInstanceId) {
    String misroutedTo = ReceiverIdentity.getMisroutedTo(t);
    assertNotNull(misroutedTo, "Not a rejection of a request meant for another instance: " + t);
    assertTrue(misroutedTo.startsWith(receiverInstanceId + " "), misroutedTo);
  }

  /// The proto segment list encoding ships disabled, so a query uses the legacy JSON encoding until an operator turns
  /// it on in cluster config, which has to take effect without restarting the broker. Both encodings must return
  /// identical results, for queries with one and with several leaf stages.
  @Test
  public void testProtoSegmentListEncodingIsTransparent()
      throws Exception {
    QueryDispatcher dispatcher = ((BrokerRequestHandlerDelegate) _brokerStarters.get(0).getBrokerRequestHandler())
        .getMultiStageBrokerRequestHandler().getQueryDispatcher();
    assertFalse(dispatcher.isEnableProtoSegmentList(), "The proto segment list encoding must ship disabled");

    String table = getTableName();
    List<String> queries = List.of(
        "SELECT COUNT(*) FROM " + table,
        "SELECT Carrier, COUNT(*), MAX(ArrDelay) FROM " + table + " WHERE DaysSinceEpoch > 16312 "
            + "GROUP BY Carrier ORDER BY Carrier",
        "SELECT COUNT(*) FROM " + table + " a JOIN (SELECT DISTINCT Carrier FROM " + table + ") b "
            + "ON a.Carrier = b.Carrier");

    Map<String, JsonNode> legacyRows = new HashMap<>();
    for (String query : queries) {
      JsonNode response = postQuery(query);
      assertTrue(response.get("exceptions").isEmpty(), "Unexpected exceptions with the legacy encoding: " + response);
      legacyRows.put(query, response.get("resultTable").get("rows"));
    }

    HelixConfigScope scope =
        new HelixConfigScopeBuilder(HelixConfigScope.ConfigScopeProperty.CLUSTER).forCluster(getHelixClusterName())
            .build();
    try {
      // What an operator does once every server has been upgraded.
      _helixManager.getConfigAccessor()
          .set(scope, CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST, "true");
      TestUtils.waitForCondition(aVoid -> dispatcher.isEnableProtoSegmentList(), 10_000L,
          "Enabling the proto segment list encoding in cluster config did not reach the broker");

      for (String query : queries) {
        JsonNode response = postQuery(query);
        assertTrue(response.get("exceptions").isEmpty(),
            "Unexpected exceptions with the proto encoding: " + response);
        assertEquals(response.get("resultTable").get("rows"), legacyRows.get(query),
            "The segment list encoding changed the result of: " + query);
      }
    } finally {
      _helixManager.getConfigAccessor()
          .set(scope, CommonConstants.Broker.CONFIG_OF_MSE_ENABLE_PROTO_SEGMENT_LIST, "false");
      TestUtils.waitForCondition(aVoid -> !dispatcher.isEnableProtoSegmentList(), 10_000L,
          "Disabling the proto segment list encoding in cluster config did not reach the broker");
    }
  }

  @Test
  public void testPartiallyEmptyWithPhysicalOptimizerFailsFast()
      throws Exception {
    // Combining an empty/fully-pruned table with a non-empty table is not yet supported by the physical optimizer.
    // It must fail fast with a clear, actionable error rather than silently drop rows.
    String table = "mytable";
    String expectedError = "combine an empty or fully-pruned table with a non-empty table";
    // The empty branch (all segments pruned) contributes zero rows, so the union counts only the non-empty branch.
    String unionQuery = "SELECT COUNT(*) FROM (SELECT AirlineID FROM " + table + " WHERE DaysSinceEpoch < 0 "
        + "UNION ALL SELECT AirlineID FROM " + table + ") u";

    JsonNode overUnion = postQuery("SET useBrokerPruning = 'true'; SET usePhysicalOptimizer = 'true'; " + unionQuery);
    assertFalse(overUnion.get("exceptions").isEmpty(), "Expected a partially-empty error: " + overUnion);
    assertTrue(overUnion.get("exceptions").toString().contains(expectedError),
        "Expected a clear partially-empty error, got: " + overUnion.get("exceptions"));

    // The suggested fallback (legacy engine) must answer the same query correctly: the empty branch adds nothing, so
    // the union count equals the total row count of the non-empty table.
    long total = postQuery("SELECT COUNT(*) FROM " + table).get("resultTable").get("rows").get(0).get(0).asLong();
    assertTrue(total > 0, "Sanity: mytable should be non-empty");
    JsonNode fallback = postQuery("SET useBrokerPruning = 'true'; SET usePhysicalOptimizer = 'false'; " + unionQuery);
    assertTrue(fallback.get("exceptions").isEmpty(), "Fallback should not error: " + fallback);
    assertEquals(fallback.get("resultTable").get("rows").get(0).get(0).asLong(), total);
  }

  @Test
  public void testReplicatedLeavesThatCanProduceRowsDoNotShortCircuit()
      throws Exception {
    assertDoesNotShortCircuitRows("SELECT d.dayId FROM " + DIM_TABLE
            + " d LEFT JOIN (SELECT DayOfWeek FROM mytable WHERE DaysSinceEpoch < 0) f "
            + "ON d.dayId = f.DayOfWeek ORDER BY d.dayId",
        DIM_NUMBER_OF_RECORDS);
    assertDoesNotShortCircuitRows("SELECT d.dayId FROM (SELECT DayOfWeek FROM mytable WHERE DaysSinceEpoch < 0) f "
            + "RIGHT JOIN " + DIM_TABLE + " d ON f.DayOfWeek = d.dayId ORDER BY d.dayId",
        DIM_NUMBER_OF_RECORDS);
    assertDoesNotShortCircuitRows("SELECT d.dayId FROM (SELECT DayOfWeek FROM mytable WHERE DaysSinceEpoch < 0) f "
            + "FULL JOIN " + DIM_TABLE + " d ON f.DayOfWeek = d.dayId ORDER BY d.dayId",
        DIM_NUMBER_OF_RECORDS);
    assertDoesNotShortCircuitSingleLong("SELECT COUNT(*) FROM "
            + "(SELECT DayOfWeek FROM mytable WHERE DaysSinceEpoch < 0) f LEFT JOIN " + DIM_TABLE
            + " d ON f.DayOfWeek = d.dayId",
        0);
    assertDoesNotShortCircuitSingleLong("SELECT COUNT(*) FROM (SELECT dayId FROM " + DIM_TABLE
            + " UNION ALL SELECT DayOfWeek FROM mytable WHERE DaysSinceEpoch < 0) u",
        DIM_NUMBER_OF_RECORDS);
  }

  private JsonNode assertAllLeafStagesEmptyRows(String query, List<List<Object>> expectedRows, String... expectedTypes)
      throws Exception {
    return assertAllLeafStagesEmptyRows("SET useBrokerPruning = 'true'; ", query, expectedRows, expectedTypes);
  }

  private JsonNode assertAllLeafStagesEmptyRows(String setPrefix, String query, List<List<Object>> expectedRows,
      String... expectedTypes)
      throws Exception {
    JsonNode response = postQuery(setPrefix + query);
    assertTrue(response.get("exceptions").isEmpty(), "Unexpected exceptions for query: " + query);
    assertEquals(response.get("numServersQueried").asInt(), 0, "Query should not dispatch to servers: " + query);
    assertEquals(response.get("numServersResponded").asInt(), 0, "Query should not dispatch to servers: " + query);

    JsonNode resultTable = response.get("resultTable");
    JsonNode rows = resultTable.get("rows");
    assertEquals(rows.size(), expectedRows.size(), "Unexpected row count for query: " + query);
    for (int rowId = 0; rowId < expectedRows.size(); rowId++) {
      List<Object> expectedRow = expectedRows.get(rowId);
      JsonNode actualRow = rows.get(rowId);
      assertEquals(actualRow.size(), expectedRow.size(), "Unexpected column count for query: " + query);
      for (int colId = 0; colId < expectedRow.size(); colId++) {
        Object expectedValue = expectedRow.get(colId);
        if (expectedValue == null) {
          assertTrue(actualRow.get(colId).isNull(), "Expected null for query: " + query);
        } else if (expectedValue instanceof Number) {
          assertEquals(actualRow.get(colId).asLong(), ((Number) expectedValue).longValue(),
              "Unexpected numeric value for query: " + query);
        } else {
          assertEquals(actualRow.get(colId).asText(), expectedValue, "Unexpected value for query: " + query);
        }
      }
    }

    JsonNode columnDataTypes = resultTable.get("dataSchema").get("columnDataTypes");
    assertEquals(columnDataTypes.size(), expectedTypes.length, "Unexpected schema width for query: " + query);
    for (int i = 0; i < expectedTypes.length; i++) {
      assertEquals(columnDataTypes.get(i).asText(), expectedTypes[i], "Unexpected type for query: " + query);
    }
    return response;
  }

  private void assertDoesNotShortCircuitRows(String query, int expectedRowCount)
      throws Exception {
    JsonNode response = postQuery("SET useBrokerPruning = 'true'; " + query);
    assertTrue(response.get("exceptions").isEmpty(), "Unexpected exceptions for query: " + query);
    assertTrue(response.get("numServersQueried").asInt() > 0, "Query should dispatch to servers: " + query);
    assertEquals(response.get("resultTable").get("rows").size(), expectedRowCount,
        "Unexpected row count for query: " + query);
  }

  private void assertDoesNotShortCircuitSingleLong(String query, long expectedValue)
      throws Exception {
    JsonNode response = postQuery("SET useBrokerPruning = 'true'; " + query);
    assertTrue(response.get("exceptions").isEmpty(), "Unexpected exceptions for query: " + query);
    assertTrue(response.get("numServersQueried").asInt() > 0, "Query should dispatch to servers: " + query);
    JsonNode rows = response.get("resultTable").get("rows");
    assertEquals(rows.size(), 1, "Unexpected row count for query: " + query);
    assertEquals(rows.get(0).get(0).asLong(), expectedValue, "Unexpected value for query: " + query);
  }

  @Test
  @Override
  public void testGeneratedQueries()
      throws Exception {
    super.testGeneratedQueries(false, true);
    super.testGeneratedQueries(true, true);
  }

  // This query was failing in https://github.com/apache/pinot/issues/14375
  @Test
  public void testIssue14375()
      throws Exception {
    String query = "SELECT \"DivArrDelay\", \"Cancelled\", \"DestAirportID\" "
        + "FROM mytable "
        + "WHERE \"OriginStateName\" BETWEEN 'Montana' AND 'South Dakota' "
        + "AND \"OriginAirportID\" BETWEEN 13127 AND 12945 "
        + "OR \"DistanceGroup\" = 4 "
        + "ORDER BY \"Month\", \"LateAircraftDelay\", \"TailNum\" "
        + "LIMIT 10000";
    String h2Query = "SELECT `DivArrDelay`, `Cancelled`, `DestAirportID` "
        + "FROM mytable "
        + "WHERE `OriginStateName` BETWEEN 'Montana' AND 'South Dakota' "
        + "AND `OriginAirportID` BETWEEN 13127 AND 12945 "
        + "OR `DistanceGroup` = 4 "
        + "ORDER BY `Month`, `LateAircraftDelay`, `TailNum` "
        + "LIMIT 10000";

    testQuery(query, h2Query);
  }

  @Test
  public void testQueryOptions()
      throws Exception {
    String pinotQuery = "SET multistageLeafLimit = 1; SELECT * FROM mytable;";
    String h2Query = "SELECT * FROM mytable limit 1";
    testQueryWithMatchingRowCount(pinotQuery, h2Query);
  }

  @Test
  public void testMultiValueColumnSelectionQuery()
      throws Exception {
    String pinotQuery =
        "SELECT DivAirportIDs, DivAirports FROM mytable WHERE DATE_TIME_CONVERT(DaysSinceEpoch, '1:DAYS:EPOCH', "
            + "'1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd''T''HH:mm:ss.SSS''Z''', '1:DAYS') = '2014-09-05T00:00:00.000Z'";
    String h2Query =
        "SELECT DivAirportIDs[1], DivAirports[1] FROM mytable WHERE DaysSinceEpoch = 16318 LIMIT 10000";
    testQueryWithMatchingRowCount(pinotQuery, h2Query);
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testDistinctCountQueries(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String[] numericResultFunctions = new String[]{
        "distinctCount", "distinctCountBitmap", "distinctCountHLL", "segmentPartitionedDistinctCount",
        "distinctCountSmartHLL", "distinctCountULL", "distinctCountSmartULL", "distinctCountThetaSketch",
        "distinctSum", "distinctAvg"
    };

    double[] expectedNumericResults = new double[]{
        364, 364, 355, 364, 364, 364, 364, 364, 5915969, 16252.662087912087
    };
    Assert.assertEquals(numericResultFunctions.length, expectedNumericResults.length);

    for (int i = 0; i < numericResultFunctions.length; i++) {
      String pinotQuery = "SELECT " + numericResultFunctions[i] + "(DaysSinceEpoch) FROM mytable";
      JsonNode jsonNode = postQuery(pinotQuery);
      Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble(), expectedNumericResults[i]);
    }

    String[] binaryResultFunctions = new String[]{
        "distinctCountRawHLL", "distinctCountRawThetaSketch"
    };
    int[] expectedBinarySizeResults = new int[]{
        360,
        3904
    };
    for (int i = 0; i < binaryResultFunctions.length; i++) {
      String pinotQuery = "SELECT " + binaryResultFunctions[i] + "(DaysSinceEpoch) FROM mytable";
      JsonNode jsonNode = postQuery(pinotQuery);
      Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asText().length(),
          expectedBinarySizeResults[i]);
    }
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testMultiValueColumnAggregationQuery(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);

    String[] multiValueFunctions = new String[]{
        "sumMV", "countMV", "minMV", "maxMV", "avgMV", "minMaxRangeMV", "distinctCountMV", "distinctCountBitmapMV",
        "distinctCountHLLMV", "distinctSumMV", "distinctAvgMV"
    };
    double[] expectedResults = new double[]{
        -5.421344202E9, 577725, -9999.0, 16271.0, -9383.95292223809, 26270.0, 312, 312, 328, 3954484.0,
        12674.628205128205
    };

    Assert.assertEquals(multiValueFunctions.length, expectedResults.length);

    for (int i = 0; i < multiValueFunctions.length; i++) {
      String pinotQuery = String.format("SELECT %s(DivAirportIDs) FROM mytable", multiValueFunctions[i]);
      JsonNode jsonNode = postQuery(pinotQuery);
      Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble(), expectedResults[i]);
    }

    String pinotQuery = "SELECT percentileMV(DivAirportIDs, 99) FROM mytable";
    JsonNode jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble(), 13433.0);

    pinotQuery = "SELECT percentileEstMV(DivAirportIDs, 99) FROM mytable";
    jsonNode = postQuery(pinotQuery);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() > 13000);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() < 14000);

    pinotQuery = "SELECT percentileTDigestMV(DivAirportIDs, 99) FROM mytable";
    jsonNode = postQuery(pinotQuery);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() > 13000);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() < 14000);

    pinotQuery = "SELECT percentileKLLMV(DivAirportIDs, 99) FROM mytable";
    jsonNode = postQuery(pinotQuery);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() > 10000);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() < 17000);

    pinotQuery = "SELECT percentileKLLMV(DivAirportIDs, 99, 100) FROM mytable";
    jsonNode = postQuery(pinotQuery);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() > 10000);
    Assert.assertTrue(jsonNode.get("resultTable").get("rows").get(0).get(0).asDouble() < 17000);
  }

  @Test
  void testDual()
      throws Exception {
    setUseMultiStageQueryEngine(true);
    JsonNode queryResponse = postQuery("SELECT 1");
    Assert.assertTrue(queryResponse.get("exceptions").isEmpty());
    Assert.assertEquals(queryResponse.get("numRowsResultSet").asInt(), 1);
  }

  /// This test is added because SSE engine supports it and is used in production.
  /// Make sure that the difference in support is well-documented.
  @Test
  void testDualWithNotExistsTableMSE()
      throws Exception {
    setUseMultiStageQueryEngine(true);

    assertQuery("SELECT 1 from notExistsTable")
        .firstException()
        .hasErrorCode(QueryErrorCode.TABLE_DOES_NOT_EXIST);
  }

  @Test
  public void testTimeFunc()
      throws Exception {
    String sqlQuery = "SELECT toDateTime(now(), 'yyyy-MM-dd z'), toDateTime(ago('PT1H'), 'yyyy-MM-dd z') FROM mytable";
    JsonNode response = postQuery(sqlQuery);
    String todayStr = response.get("resultTable").get("rows").get(0).get(0).asText();
    String expectedTodayStr =
        Instant.now().atZone(ZoneId.of("UTC")).format(DateTimeFormatter.ofPattern("yyyy-MM-dd z"));
    assertEquals(todayStr, expectedTodayStr);

    String oneHourAgoTodayStr = response.get("resultTable").get("rows").get(0).get(1).asText();
    String expectedOneHourAgoTodayStr = Instant.now().minus(Duration.parse("PT1H")).atZone(ZoneId.of("UTC"))
        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd z"));
    assertEquals(oneHourAgoTodayStr, expectedOneHourAgoTodayStr);
  }

  @Test
  public void testUnsupportedUdfOnIntermediateStage()
      throws Exception {
    String sqlQuery = "SET timeoutMs=10000;\n" // In older versions we timeout in this case, but we should fail fast now
        + "WITH fakeTable AS (\n" // this table is used to make sure the call is made on an intermediate stage
        + "  SELECT \n"
        + "    t1.DaysSinceEpoch + t2.DaysSinceEpoch as DaysSinceEpoch"
        + "  FROM (select * from mytable limit 1) AS t1 \n"
        + "  CROSS JOIN (select * from mytable limit 1) AS t2 \n"
        + ")\n"
        + "SELECT \n"
        // arrayMax is not supported on intermediate stages. Broker doesn't know that, so this produces an error
        // when the query is received on the server
        + "  arrayMax(ARRAY[DaysSinceEpoch]) \n"
        + "FROM fakeTable \n";
    JsonNode response = postQuery(sqlQuery);
    Assertions.assertThat(response.get("exceptions"))
        .describedAs("Expected exception for unsupported projection")
        .isNotEmpty();
    Assertions.assertThat(response.get("exceptions").get(0).get("message").asText())
        .describedAs("Expected exception message for unsupported projection")
        .contains("Unsupported function: ARRAYMAX");
  }

  @Test
  public void testRegexpReplace()
      throws Exception {
    // Correctness tests of regexpReplace.

    // Test replace all.
    String sqlQuery = "SELECT regexpReplace('CA', 'C', 'TEST')";
    JsonNode response = postQuery(sqlQuery);
    String result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "TESTA");

    sqlQuery = "SELECT regexpReplace('foobarbaz', 'b', 'X')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "fooXarXaz");

    sqlQuery = "SELECT regexpReplace('foobarbaz', 'b', 'XY')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "fooXYarXYaz");

    sqlQuery = "SELECT regexpReplace('Argentina', '(.)', '$1 ')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "A r g e n t i n a ");

    sqlQuery = "SELECT regexpReplace('Pinot is  blazing  fast', '( ){2,}', ' ')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "Pinot is blazing fast");

    sqlQuery = "SELECT regexpReplace('healthy, wealthy, and wise','\\w+thy', 'something')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, something, and wise");

    sqlQuery = "SELECT regexpReplace('11234567898','(\\d)(\\d{3})(\\d{3})(\\d{4})', '$1-($2) $3-$4')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "1-(123) 456-7898");

    // Test replace starting at index.

    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 4)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, something, something and wise");

    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 1)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "hsomething, something, something and wise");

    // Test occurrence
    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 0, 2)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, something and wise");

    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 0, 0)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, wealthy, stealthy and wise");

    // Test flags
    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 0, 0, 'i')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, wealthy, stealthy and wise");

    // Negative test. Pattern match not found.
    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+tHy', 'something')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Negative test. Pattern match not found.
    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 3, 21, 'i')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Negative test - incorrect flag
    sqlQuery = "SELECT regexpReplace('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 3, 12, 'xyz')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Test in select clause with column values
    sqlQuery = "SELECT regexpReplace(DestCityName, ' ', '', 0, -1, 'i') from mytable where OriginState = 'CA'";
    response = postQuery(sqlQuery);
    JsonNode rows = response.get("resultTable").get("rows");
    for (int i = 0; i < rows.size(); i++) {
      JsonNode row = rows.get(i);
      assertFalse(row.get(0).asText().contains(" "));
    }

    // Test in where clause
    sqlQuery = "SELECT count(*) from mytable where regexpReplace(OriginState, '[VC]A', 'TEST') = 'TEST'";
    response = postQuery(sqlQuery);
    int count1 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    sqlQuery = "SELECT count(*) from mytable where OriginState='CA' or OriginState='VA'";
    response = postQuery(sqlQuery);
    int count2 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    assertEquals(count1, count2);

    // Test nested transform
    sqlQuery =
        "SELECT count(*) from mytable where contains(regexpReplace(OriginState, '(C)(A)', '$1TEST$2'), 'CTESTA')";
    response = postQuery(sqlQuery);
    count1 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    sqlQuery = "SELECT count(*) from mytable where OriginState='CA'";
    response = postQuery(sqlQuery);
    count2 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    assertEquals(count1, count2);
  }

  @Test
  public void testRegexpReplaceVar()
      throws Exception {
    // Correctness tests of regexpReplaceVar.

    // Test replace all.
    String sqlQuery = "SELECT regexpReplaceVar('CA', 'C', 'TEST')";
    JsonNode response = postQuery(sqlQuery);
    String result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "TESTA");

    sqlQuery = "SELECT regexpReplaceVar('foobarbaz', 'b', 'X')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "fooXarXaz");

    sqlQuery = "SELECT regexpReplaceVar('foobarbaz', 'b', 'XY')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "fooXYarXYaz");

    sqlQuery = "SELECT regexpReplaceVar('Argentina', '(.)', '$1 ')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "A r g e n t i n a ");

    sqlQuery = "SELECT regexpReplaceVar('Pinot is  blazing  fast', '( ){2,}', ' ')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "Pinot is blazing fast");

    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, and wise','\\w+thy', 'something')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, something, and wise");

    sqlQuery = "SELECT regexpReplaceVar('11234567898','(\\d)(\\d{3})(\\d{3})(\\d{4})', '$1-($2) $3-$4')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "1-(123) 456-7898");

    // Test replace starting at index.

    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 4)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, something, something and wise");

    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 1)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "hsomething, something, something and wise");

    // Test occurrence
    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 0, 2)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, something and wise");

    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+thy', 'something', 0, 0)";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, wealthy, stealthy and wise");

    // Test flags
    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 0, 0, 'i')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "something, wealthy, stealthy and wise");

    // Negative test. Pattern match not found.
    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+tHy', 'something')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Negative test. Pattern match not found.
    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 3, 21, 'i')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Negative test - incorrect flag
    sqlQuery = "SELECT regexpReplaceVar('healthy, wealthy, stealthy and wise','\\w+tHy', 'something', 3, 12, 'xyz')";
    response = postQuery(sqlQuery);
    result = response.get("resultTable").get("rows").get(0).get(0).asText();
    assertEquals(result, "healthy, wealthy, stealthy and wise");

    // Test in select clause with column values
    sqlQuery = "SELECT regexpReplaceVar(DestCityName, ' ', '', 0, -1, 'i') from mytable where OriginState = 'CA'";
    response = postQuery(sqlQuery);
    JsonNode rows = response.get("resultTable").get("rows");
    for (int i = 0; i < rows.size(); i++) {
      JsonNode row = rows.get(i);
      assertFalse(row.get(0).asText().contains(" "));
    }

    // Test in where clause
    sqlQuery = "SELECT count(*) from mytable where regexpReplaceVar(OriginState, '[VC]A', 'TEST') = 'TEST'";
    response = postQuery(sqlQuery);
    int count1 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    sqlQuery = "SELECT count(*) from mytable where OriginState='CA' or OriginState='VA'";
    response = postQuery(sqlQuery);
    int count2 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    assertEquals(count1, count2);

    // Test nested transform
    sqlQuery =
        "SELECT count(*) from mytable where contains(regexpReplaceVar(OriginState, '(C)(A)', '$1TEST$2'), 'CTESTA')";
    response = postQuery(sqlQuery);
    count1 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    sqlQuery = "SELECT count(*) from mytable where OriginState='CA'";
    response = postQuery(sqlQuery);
    count2 = response.get("resultTable").get("rows").get(0).get(0).asInt();
    assertEquals(count1, count2);
  }

  @Test
  public void testUrlFunc()
      throws Exception {
    String sqlQuery = "SELECT encodeUrl('key1=value 1&key2=value@!$2&key3=value%3'), "
        + "decodeUrl('key1%3Dvalue+1%26key2%3Dvalue%40%21%242%26key3%3Dvalue%253') FROM mytable";
    JsonNode response = postQuery(sqlQuery);
    String encodedString = response.get("resultTable").get("rows").get(0).get(0).asText();
    String expectedUrlStr = encodeUrl("key1=value 1&key2=value@!$2&key3=value%3");
    assertEquals(encodedString, expectedUrlStr);

    String decodedString = response.get("resultTable").get("rows").get(0).get(1).asText();
    expectedUrlStr = decodeUrl("key1%3Dvalue+1%26key2%3Dvalue%40%21%242%26key3%3Dvalue%253");
    assertEquals(decodedString, expectedUrlStr);
  }

  @Test
  public void testBase64Func()
      throws Exception {

    // string literal
    String sqlQuery = "SELECT toBase64(toUtf8('hello!')), " + "fromUtf8(fromBase64('aGVsbG8h')) FROM mytable";
    JsonNode response = postQuery(sqlQuery);
    JsonNode resultTable = response.get("resultTable");
    JsonNode dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"STRING\",\"STRING\"]");
    JsonNode rows = response.get("resultTable").get("rows");

    String encodedString = rows.get(0).get(0).asText();
    String expectedEncodedStr = toBase64(toUtf8("hello!"));
    assertEquals(encodedString, expectedEncodedStr);
    String decodedString = rows.get(0).get(1).asText();
    String expectedDecodedStr = fromUtf8(fromBase64("aGVsbG8h"));
    assertEquals(decodedString, expectedDecodedStr);

    // long string literal encode
    sqlQuery =
        "SELECT toBase64(toUtf8('this is a long string that will encode to more than 76 characters using base64')) "
            + "FROM mytable";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    encodedString = rows.get(0).get(0).asText();
    assertEquals(encodedString,
        toBase64(toUtf8("this is a long string that will encode to more than 76 characters using base64")));

    // long string literal decode
    sqlQuery = "SELECT fromUtf8(fromBase64"
        + "('dGhpcyBpcyBhIGxvbmcgc3RyaW5nIHRoYXQgd2lsbCBlbmNvZGUgdG8gbW9yZSB0aGFuIDc2IGNoYXJhY3RlcnMgdXNpbmcgYmFzZTY0"
        + "')) FROM mytable";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    decodedString = rows.get(0).get(0).asText();
    assertEquals(decodedString, fromUtf8(fromBase64(
        "dGhpcyBpcyBhIGxvbmcgc3RyaW5nIHRoYXQgd2lsbCBlbmNvZGUgdG8gbW9yZSB0aGFuIDc2IGNoYXJhY3RlcnMgdXNpbmcgYmFzZTY0")));

    // non-string literal
    sqlQuery = "SELECT toBase64(toUtf8(123)), fromUtf8(fromBase64(toBase64(toUtf8(123)))), 123 FROM mytable";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    encodedString = rows.get(0).get(0).asText();
    decodedString = rows.get(0).get(1).asText();
    String originalCol = rows.get(0).get(2).asText();
    assertEquals(decodedString, originalCol);
    assertEquals(encodedString, toBase64(toUtf8("123")));

    // identifier
    sqlQuery = "SELECT Carrier, toBase64(toUtf8(Carrier)), fromUtf8(fromBase64(toBase64(toUtf8(Carrier)))), "
        + "fromBase64(toBase64(toUtf8(Carrier))) FROM mytable LIMIT 100";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"STRING\",\"STRING\",\"STRING\",\"BYTES\"]");
    rows = response.get("resultTable").get("rows");
    assertEquals(rows.size(), 100);
    for (int i = 0; i < 100; i++) {
      String original = rows.get(0).asText();
      String encoded = rows.get(1).asText();
      String decoded = rows.get(2).asText();
      assertEquals(original, decoded);
      assertEquals(encoded, toBase64(toUtf8(original)));
      assertEquals(decoded, fromUtf8(fromBase64(toBase64(toUtf8(original)))));
    }

    // invalid argument
    sqlQuery = "SELECT toBase64('hello!') FROM mytable";
    response = postQuery(sqlQuery);
    int expectedStatusCode = useMultiStageQueryEngine() ? QueryErrorCode.QUERY_PLANNING.getId()
        : QueryErrorCode.SQL_PARSING.getId();
    Assert.assertEquals(response.get("exceptions").get(0).get("errorCode").asInt(), expectedStatusCode);

    // invalid argument
    sqlQuery = "SELECT fromBase64('hello!') FROM mytable";
    try (QueryAssert.QueryErrorAssert.Soft assertion = assertQuery(sqlQuery).softFirstException()) {
      assertion.hasErrorCode(QueryErrorCode.QUERY_PLANNING);
      assertion.containsMessage("Illegal base64 character");
    }

    // string literal used in a filter
    sqlQuery = "SELECT * FROM mytable WHERE fromUtf8(fromBase64('aGVsbG8h')) != Carrier AND "
        + "toBase64(toUtf8('hello!')) != Carrier LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);

    // non-string literal used in a filter
    sqlQuery = "SELECT * FROM mytable WHERE fromUtf8(fromBase64(toBase64(toUtf8(AirlineID)))) != Carrier LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);

    // string identifier used in a filter
    sqlQuery = "SELECT * FROM mytable WHERE fromUtf8(fromBase64(toBase64(toUtf8(Carrier)))) = Carrier LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);

    // non-string identifier used in a filter
    sqlQuery = "SELECT fromUtf8(fromBase64(toBase64(toUtf8(AirlineID)))), AirlineID FROM mytable WHERE "
        + "fromUtf8(fromBase64(toBase64(toUtf8(AirlineID)))) = AirlineID LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"STRING\",\"LONG\"]");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);

    // string identifier used in group by order by
    sqlQuery = "SELECT Carrier as originalCol, toBase64(toUtf8(Carrier)) as encoded, "
        + "fromUtf8(fromBase64(toBase64(toUtf8(Carrier)))) as decoded FROM mytable "
        + "GROUP BY Carrier, toBase64(toUtf8(Carrier)), fromUtf8(fromBase64(toBase64(toUtf8(Carrier)))) "
        + "ORDER BY toBase64(toUtf8(Carrier)) LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"STRING\",\"STRING\",\"STRING\"]");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);
    for (int i = 0; i < 10; i++) {
      String original = rows.get(0).asText();
      String encoded = rows.get(1).asText();
      String decoded = rows.get(2).asText();
      assertEquals(original, decoded);
      assertEquals(encoded, toBase64(toUtf8(original)));
      assertEquals(decoded, fromUtf8(fromBase64(toBase64(toUtf8(original)))));
    }

    // non-string identifier used in group by order by
    sqlQuery = "SELECT AirlineID as originalCol, toBase64(toUtf8(CAST(AirlineID AS VARCHAR))) as encoded, "
        + "fromUtf8(fromBase64(toBase64(toUtf8(CAST(AirlineID AS VARCHAR))))) as decoded FROM mytable "
        + "GROUP BY AirlineID, toBase64(toUtf8(CAST(AirlineID AS VARCHAR))), "
        + "fromUtf8(fromBase64(toBase64(toUtf8(CAST(AirlineID AS VARCHAR))))) "
        + "ORDER BY fromUtf8(fromBase64(toBase64(toUtf8(CAST(AirlineID AS VARCHAR))))) LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"LONG\",\"STRING\",\"STRING\"]");
    rows = resultTable.get("rows");
    assertEquals(rows.size(), 10);
    for (int i = 0; i < 10; i++) {
      String original = rows.get(0).asText();
      String encoded = rows.get(1).asText();
      String decoded = rows.get(2).asText();
      assertEquals(original, decoded);
      assertEquals(encoded, toBase64(toUtf8(original)));
      assertEquals(decoded, fromUtf8(fromBase64(toBase64(toUtf8(original)))));
    }

    // Test select with group by order by limit
    sqlQuery = "SELECT toBase64(toUtf8(AirlineID)) "
        + "FROM mytable "
        + "GROUP BY toBase64(toUtf8(AirlineID)) "
        + "ORDER BY toBase64(toUtf8(AirlineID)) DESC "
        + "LIMIT 10";
    response = postQuery(sqlQuery);
    resultTable = response.get("resultTable");
    dataSchema = resultTable.get("dataSchema");
    assertEquals(dataSchema.get("columnDataTypes").toString(), "[\"STRING\"]");
    rows = response.get("resultTable").get("rows");
    assertEquals(rows.get(0).get(0).asText(), "MjExNzE=");
    assertEquals(rows.get(1).get(0).asText(), "MjAzOTg=");
    assertEquals(rows.get(2).get(0).asText(), "MjAzNjY=");
    assertEquals(rows.get(3).get(0).asText(), "MjAzNTU=");
    assertEquals(rows.get(4).get(0).asText(), "MjAzMDQ=");
    assertEquals(rows.get(5).get(0).asText(), "MjA0Mzc=");
    assertEquals(rows.get(6).get(0).asText(), "MjA0MzY=");
    assertEquals(rows.get(7).get(0).asText(), "MjA0MDk=");
    assertEquals(rows.get(8).get(0).asText(), "MTkzOTM=");
    assertEquals(rows.get(9).get(0).asText(), "MTk5Nzc=");
  }

  @Test
  public void testLiteralOnlyFunc()
      throws Exception {
    long queryStartTimeMs = System.currentTimeMillis();
    String sqlQuery =
        "SELECT 1, cast(now() as bigint) as currentTs, ago('PT1H') as oneHourAgoTs, 'abc', "
            + "toDateTime(now(), 'yyyy-MM-dd z') as today, cast(now() as bigint), ago('PT1H'), "
            + "encodeUrl('key1=value 1&key2=value@!$2&key3=value%3') as encodedUrl, "
            + "decodeUrl('key1%3Dvalue+1%26key2%3Dvalue%40%21%242%26key3%3Dvalue%253') as decodedUrl, "
            + "toBase64(toUtf8('hello!')) as toBase64, fromUtf8(fromBase64('aGVsbG8h')) as fromBase64";
    JsonNode response = postQuery(sqlQuery);
    long queryEndTimeMs = System.currentTimeMillis();

    JsonNode resultTable = response.get("resultTable");
    JsonNode dataSchema = resultTable.get("dataSchema");
    JsonNode columnDataTypes = dataSchema.get("columnDataTypes");
    assertEquals(columnDataTypes.get(0).asText(), "INT");
    assertEquals(columnDataTypes.get(1).asText(), "LONG");
    assertEquals(columnDataTypes.get(2).asText(), "LONG");
    assertEquals(columnDataTypes.get(3).asText(), "STRING");
    assertEquals(columnDataTypes.get(4).asText(), "STRING");
    assertEquals(columnDataTypes.get(5).asText(), "LONG");
    assertEquals(columnDataTypes.get(6).asText(), "LONG");
    assertEquals(columnDataTypes.get(7).asText(), "STRING");
    assertEquals(columnDataTypes.get(8).asText(), "STRING");
    assertEquals(columnDataTypes.get(9).asText(), "STRING");
    assertEquals(columnDataTypes.get(10).asText(), "STRING");

    JsonNode results = resultTable.get("rows").get(0);
    assertEquals(results.get(0).asInt(), 1);
    long nowResult = results.get(1).asLong();
    // now() returns millisecond-precision epoch millis, consistent with the single-stage engine (issue #18881)
    assertTrue(nowResult >= queryStartTimeMs);
    assertTrue(nowResult <= queryEndTimeMs);
    long oneHourAgoResult = results.get(2).asLong();
    assertTrue(oneHourAgoResult >= queryStartTimeMs - TimeUnit.HOURS.toMillis(1));
    assertTrue(oneHourAgoResult <= queryEndTimeMs - TimeUnit.HOURS.toMillis(1));
    assertEquals(results.get(3).asText(), "abc");
    String queryStartTimeDay = Instant.ofEpochMilli(queryStartTimeMs).atZone(ZoneId.of("UTC"))
        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd z"));
    String queryEndTimeDay = Instant.ofEpochMilli(queryEndTimeMs).atZone(ZoneId.of("UTC"))
        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd z"));
    String dateTimeResult = results.get(4).asText();
    assertTrue(dateTimeResult.equals(queryStartTimeDay) || dateTimeResult.equals(queryEndTimeDay));
    nowResult = results.get(5).asLong();
    assertTrue(nowResult >= queryStartTimeMs);
    assertTrue(nowResult <= queryEndTimeMs);
    oneHourAgoResult = results.get(6).asLong();
    assertTrue(oneHourAgoResult >= queryStartTimeMs - TimeUnit.HOURS.toMillis(1));
    assertTrue(oneHourAgoResult <= queryEndTimeMs - TimeUnit.HOURS.toMillis(1));
    assertEquals(results.get(7).asText(), "key1%3Dvalue+1%26key2%3Dvalue%40%21%242%26key3%3Dvalue%253");
    assertEquals(results.get(8).asText(), "key1=value 1&key2=value@!$2&key3=value%3");
    assertEquals(results.get(9).asText(), "aGVsbG8h");
    assertEquals(results.get(10).asText(), "hello!");
  }

  /// The hint that a leaf-only `GROUP BY ARRAY_TO_MV(col)` uses to plan the MV aggregate: with it, the plain aggregate
  /// runs above the leaf stage, so the planner plans the MV aggregate, which ignores the hint and runs inside the leaf
  /// stage. Without a hint, the query keeps the plain leaf aggregate.
  @DataProvider(name = "mvAggregateHint")
  public Object[][] mvAggregateHint() {
    return new Object[][]{{""}, {"/*+ aggOptions(is_skip_leaf_stage_group_by='true') */ "}};
  }

  @Test(dataProvider = "mvAggregateHint")
  public void testMultiValueColumnGroupBy(String hint)
      throws Exception {
    String pinotQuery =
        "SELECT " + hint + "count(*), ARRAY_TO_MV(RandomAirports) FROM mytable GROUP BY ARRAY_TO_MV(RandomAirports)";
    JsonNode jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 154);
  }

  /// A leaf-stage `GROUP BY ARRAY_TO_MV(col)` returns the same groups and counts as the single-stage
  /// `GROUP BY col`, with the plain aggregate and with the MV aggregate.
  @Test(dataProvider = "mvAggregateHint")
  public void testMultiValueColumnGroupByMatchesSingleStageEngine(String hint)
      throws Exception {
    JsonNode singleStage = postQuery("SELECT RandomAirports, count(*) FROM mytable GROUP BY RandomAirports LIMIT 1000",
        getBrokerQueryApiUrl(getBrokerBaseApiUrl(), false), null, getExtraQueryProperties());
    assertNoError(singleStage);
    JsonNode multiStage = postQuery(
        "SELECT " + hint + "ARRAY_TO_MV(RandomAirports), count(*) FROM mytable GROUP BY ARRAY_TO_MV(RandomAirports)");
    assertNoError(multiStage);
    List<List<String>> expectedRows = sortedRows(singleStage.get("resultTable").get("rows"));
    assertEquals(expectedRows.size(), 154);
    assertEquals(sortedRows(multiStage.get("resultTable").get("rows")), expectedRows);
  }

  @Test
  public void incorrectMultiValueColumnGroupBy()
      throws Exception {
    String pinotQuery = "SELECT count(*) FROM mytable "
        + "GROUP BY RandomAirports";
    JsonNode jsonNode = postQuery(pinotQuery);
    DocumentContext docContext = JsonPath.parse(jsonNode.toString());
    List<String> messages = docContext.read("$.exceptions[*].message");
    Assertions.assertThat(messages)
        .anySatisfy(message ->
            Assertions.assertThat(message).contains("Use ARRAY_TO_MV() to group by multi-value column"));
  }

  @Test(dataProvider = "mvAggregateHint")
  public void testVariadicFunction(String hint)
      throws Exception {
    String sqlQuery = "SELECT " + hint + "ARRAY_TO_MV(VALUE_IN(RandomAirports, 'MFR', 'SUN', 'GTR')) as airport, "
        + "count(*) FROM mytable WHERE ARRAY_TO_MV(RandomAirports) IN ('MFR', 'SUN', 'GTR') GROUP BY airport";
    JsonNode jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "STRING");
    assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(1).asText(), "LONG");
    assertEquals(jsonNode.get("numRowsResultSet").asInt(), 3);
  }

  @Test(dataProvider = "polymorphicScalarComparisonFunctionsDataProvider")
  public void testPolymorphicScalarComparisonFunctions(String type, String literal, String lesserLiteral,
      Object expectedValue)
      throws Exception {

    // Queries written this way will trigger the PinotEvaluateLiteralRule which will call the scalar comparison function
    // on the literals. Simpler queries like SELECT ... WHERE 'test' = 'test' will not trigger the optimization rule
    // because the filter will be removed by Calcite in the SQL to Rel conversion phase even before the optimization
    // rules are fired.
    String sqlQueryPrefix = "WITH data as (SELECT " + literal + " as \"foo\" FROM mytable) "
        + "SELECT * FROM data ";

    // Test equals
    JsonNode result = postQuery(sqlQueryPrefix + "WHERE \"foo\" = " + literal);
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);

    // Test not equals
    result = postQuery(sqlQueryPrefix + "WHERE \"foo\" != " + lesserLiteral);
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);

    // Test greater than
    result = postQuery(sqlQueryPrefix + "WHERE \"foo\" > " + lesserLiteral);
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);

    // Test greater than or equals
    result = postQuery(sqlQueryPrefix + "WHERE \"foo\" >= " + lesserLiteral);
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);

    // Test less than
    result = postQuery(sqlQueryPrefix + "WHERE " + lesserLiteral + " < \"foo\"");
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);

    // Test less than or equals
    result = postQuery(sqlQueryPrefix + "WHERE " + lesserLiteral + " <= \"foo\"");
    assertNoError(result);
    checkSingleColumnSameValueResult(result, DEFAULT_COUNT_STAR_RESULT, type, expectedValue);
  }

  @Test
  public void testPolymorphicScalarComparisonFunctionsDifferentType()
      throws Exception {
    // Don't support comparison for literals with different types
    String sqlQueryPrefix = "WITH data as (SELECT 1 as \"foo\" FROM mytable) "
        + "SELECT * FROM data WHERE \"foo\" ";

    JsonNode jsonNode = postQuery(sqlQueryPrefix + "= 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());

    jsonNode = postQuery(sqlQueryPrefix + "!= 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());

    jsonNode = postQuery(sqlQueryPrefix + "> 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());

    jsonNode = postQuery(sqlQueryPrefix + ">= 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());

    jsonNode = postQuery(sqlQueryPrefix + "< 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());

    jsonNode = postQuery(sqlQueryPrefix + "<= 'test'");
    assertFalse(jsonNode.get("exceptions").isEmpty());
  }

  /// Helper method to verify the result of a query that is assumed to return a single column with the same value for
  /// all the rows. Only the first row value is checked.
  private void checkSingleColumnSameValueResult(JsonNode result, long expectedRows, String type,
      Object expectedValue) {
    assertEquals(result.get("resultTable").get("dataSchema").get("columnDataTypes").size(), 1);
    assertEquals(result.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), type);
    assertEquals(result.get("numRowsResultSet").asLong(), expectedRows);
    assertEquals(result.get("resultTable").get("rows").get(0).get(0).asText(), expectedValue);
  }

  @DataProvider(name = "polymorphicScalarComparisonFunctionsDataProvider")
  Object[][] polymorphicScalarComparisonFunctionsDataProvider() {
    List<Object[]> inputs = new ArrayList<>();

    inputs.add(new Object[]{"STRING", "'test'", "'abc'", "test"});
    inputs.add(new Object[]{"INT", "1", "0", "1"});
    inputs.add(new Object[]{"LONG", "12345678999", "12345678998", "12345678999"});
    inputs.add(new Object[]{"FLOAT", "CAST(1.234 AS FLOAT)", "CAST(1.23 AS FLOAT)", "1.234"});
    inputs.add(new Object[]{"DOUBLE", "1.234", "1.23", "1.234"});
    inputs.add(new Object[]{"BOOLEAN", "CAST(true AS BOOLEAN)", "CAST(FALSE AS BOOLEAN)", "true"});
    inputs.add(new Object[]{
        "TIMESTAMP", "CAST(1723593600000 AS TIMESTAMP)", "CAST (1623593600000 AS TIMESTAMP)",
        new DateTime(1723593600000L, DateTimeZone.getDefault()).toString("yyyy-MM-dd HH:mm:ss.S")
    });

    return inputs.toArray(new Object[0][]);
  }

  @Test
  public void skipArrayToMvOptimization()
      throws Exception {
    String sqlQuery = "SELECT 1 "
        + "FROM mytable "
        + "WHERE ARRAY_TO_MV(RandomAirports) = 'MFR' and ARRAY_TO_MV(RandomAirports) = 'GTR'";

    JsonNode jsonNode = postQuery("Explain plan for " + sqlQuery);
    JsonNode plan = jsonNode.get("resultTable").get("rows").get(0).get(1);

    Pattern pattern = Pattern.compile("LogicalValues\\(tuples=\\[\\[]]\\)");
    String planAsText = plan.asText();
    boolean matches = pattern.matcher(planAsText).find();
    Assert.assertFalse(matches, "Plan should not contain contain LogicalValues node but plan is \n"
        + planAsText);

    jsonNode = postQuery(sqlQuery);
    Assert.assertNotEquals(jsonNode.get("resultTable").get("rows").size(), 0);
  }

  @Test(dataProvider = "mvAggregateHint")
  public void testMultiValueColumnGroupByOrderBy(String hint)
      throws Exception {
    String pinotQuery = "SELECT " + hint + "count(*), ARRAY_TO_MV(RandomAirports) FROM mytable "
        + "GROUP BY ARRAY_TO_MV(RandomAirports) "
        + "ORDER BY ARRAY_TO_MV(RandomAirports) DESC";
    JsonNode jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 154);
  }

  /// A `GROUP BY ARRAY_TO_MV(col)` that reads a table scan keeps the plain aggregate. With the hint, the plain
  /// aggregate does not run in the leaf stage, so the planner plans the MV aggregate.
  @Test
  public void testMvAggregateOnlyWhenThePlainAggregateIsNotInTheLeafStage()
      throws Exception {
    String query = "ARRAY_TO_MV(RandomAirports), COUNT(*) FROM mytable GROUP BY ARRAY_TO_MV(RandomAirports)";
    Assertions.assertThat(explainPlan("EXPLAIN PLAN FOR SELECT " + query))
        .doesNotContain("PinotLogicalMvAggregate");
    Assertions.assertThat(
            explainPlan("EXPLAIN PLAN FOR SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */ " + query))
        .contains("PinotLogicalMvAggregate");
  }

  /// Above a self-join the MV aggregate runs in an intermediate stage. It gives the same rows as
  /// `CROSS JOIN UNNEST`, which is the same as long as the column holds no null array.
  @Test
  public void testMvAggregateAboveJoin()
      throws Exception {
    String join = "FROM mytable a JOIN mytable b ON a.FlightNum = b.FlightNum AND a.DaysSinceEpoch = b.DaysSinceEpoch ";
    String query = "SELECT ARRAY_TO_MV(a.RandomAirports), COUNT(*) " + join + "GROUP BY ARRAY_TO_MV(a.RandomAirports)";
    // The aggregate cannot run in the leaf stage, so the planner plans the MV aggregate.
    Assertions.assertThat(explainPlan("EXPLAIN PLAN FOR " + query)).contains("PinotLogicalMvAggregate");
    JsonNode mvAggregate = postQuery(query);
    assertNoError(mvAggregate);
    JsonNode unnest = postQuery("SELECT u.e, COUNT(*) FROM (SELECT a.RandomAirports AS airports " + join
        + ") t CROSS JOIN UNNEST(t.airports) AS u(e) GROUP BY u.e");
    assertNoError(unnest);
    List<List<String>> expectedRows = sortedRows(unnest.get("resultTable").get("rows"));
    assertFalse(expectedRows.isEmpty());
    assertEquals(sortedRows(mvAggregate.get("resultTable").get("rows")), expectedRows);
  }

  /// Above a hash join and above a lookup join with the dimension table, the MV aggregate gives the same rows as the
  /// single-stage `GROUP BY col` on the rows that the join keeps. A lookup join runs the MV aggregate in the leaf
  /// fragment, above the leaf boundary.
  @Test(dataProvider = "mvAggregateJoinHints")
  public void testMvAggregateAboveDimensionTableJoin(String hint)
      throws Exception {
    JsonNode dayIds = postQuery("SELECT dayId FROM daysOfWeek");
    assertNoError(dayIds);
    List<String> dayIdList = new ArrayList<>();
    for (JsonNode row : dayIds.get("resultTable").get("rows")) {
      dayIdList.add(row.get(0).asText());
    }
    JsonNode singleStage = postSingleStageQuery("SELECT RandomAirports, COUNT(*) FROM mytable WHERE DayOfWeek IN ("
        + String.join(", ", dayIdList) + ") GROUP BY RandomAirports LIMIT 100000");
    JsonNode multiStage = postQuery("SELECT " + hint + " ARRAY_TO_MV(RandomAirports), "
        + "COUNT(*) FROM mytable JOIN daysOfWeek ON DayOfWeek = dayId GROUP BY ARRAY_TO_MV(RandomAirports)");
    assertNoError(multiStage);
    List<List<String>> expectedRows = sortedRows(singleStage.get("resultTable").get("rows"));
    assertFalse(expectedRows.isEmpty());
    assertEquals(sortedRows(multiStage.get("resultTable").get("rows")), expectedRows);
  }

  @DataProvider(name = "mvAggregateJoinHints")
  public Object[][] mvAggregateJoinHints() {
    return new Object[][]{{""}, {"/*+ joinOptions(join_strategy='lookup') */"}};
  }

  /// With the hint `is_skip_leaf_stage_group_by`, the plain aggregate runs above the leaf stage, so the planner plans
  /// the MV aggregate, which ignores the hint. The result equals the plain aggregate of the query without the hint.
  @Test
  public void testMvAggregateSkipLeafHint()
      throws Exception {
    String query = " ARRAY_TO_MV(RandomAirports), COUNT(*) FROM mytable GROUP BY ARRAY_TO_MV(RandomAirports)";
    JsonNode hinted = postQuery(
        "SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */" + query);
    assertNoError(hinted);
    JsonNode plain = postQuery("SELECT" + query);
    assertNoError(plain);
    List<List<String>> expectedRows = sortedRows(plain.get("resultTable").get("rows"));
    assertEquals(expectedRows.size(), 154);
    assertEquals(sortedRows(hinted.get("resultTable").get("rows")), expectedRows);
  }

  /// Two MV keys give the cartesian product per row, as in the single-stage engine, on a scan (leaf stage) and above
  /// a join (intermediate stage).
  @Test(dataProvider = "mvAggregateFromClauses")
  public void testMvAggregateCartesian(String hint, String from)
      throws Exception {
    JsonNode singleStage = postSingleStageQuery("SELECT RandomAirports, DivAirports, COUNT(*) FROM mytable "
        + "GROUP BY RandomAirports, DivAirports LIMIT 1000000");
    JsonNode multiStage = postQuery("SELECT " + hint + "ARRAY_TO_MV(RandomAirports), "
        + "ARRAY_TO_MV(DivAirports), COUNT(*) " + from + " GROUP BY ARRAY_TO_MV(RandomAirports), "
        + "ARRAY_TO_MV(DivAirports)");
    assertNoError(multiStage);
    List<List<String>> expectedRows = sortedRows(singleStage.get("resultTable").get("rows"));
    assertTrue(expectedRows.size() > 154, "Expected more groups than airports, got: " + expectedRows.size());
    assertEquals(sortedRows(multiStage.get("resultTable").get("rows")), expectedRows);
  }

  /// A key over `filterMv` gives an empty array for the rows without a match. Such a row contributes to no group, as
  /// in the single-stage engine, on a scan (leaf stage) and above a join (intermediate stage).
  @Test(dataProvider = "mvAggregateFromClauses")
  public void testMvAggregateEmptyArray(String hint, String from)
      throws Exception {
    String key = "filterMv(RandomAirports, 'v = ''SUN''')";
    JsonNode singleStage = postSingleStageQuery("SELECT " + key + ", COUNT(*) FROM mytable GROUP BY " + key);
    JsonNode multiStage = postQuery("SELECT " + hint + "ARRAY_TO_MV(" + key + "), COUNT(*) " + from
        + " GROUP BY ARRAY_TO_MV(" + key + ")");
    assertNoError(multiStage);
    JsonNode totalRows = postQuery("SELECT COUNT(*) FROM mytable");
    assertNoError(totalRows);
    List<List<String>> expectedRows = sortedRows(singleStage.get("resultTable").get("rows"));
    assertEquals(expectedRows.size(), 1);
    assertTrue(Long.parseLong(expectedRows.get(0).get(1))
        < totalRows.get("resultTable").get("rows").get(0).get(0).asLong());
    assertEquals(sortedRows(multiStage.get("resultTable").get("rows")), expectedRows);
  }

  /// On a scan, the hint makes the planner plan the MV aggregate (see [#mvAggregateHint]). Above a join, the planner
  /// plans the MV aggregate with or without the hint.
  @DataProvider(name = "mvAggregateFromClauses")
  public Object[][] mvAggregateFromClauses() {
    return new Object[][]{
        {"/*+ aggOptions(is_skip_leaf_stage_group_by='true') */ ", "FROM mytable"},
        {"", "FROM mytable JOIN daysOfWeek ON DayOfWeek = dayId"}
    };
  }

  /// On a scan, a key that only contains `ARRAY_TO_MV` is not an MV aggregate key. The leaf drops the
  /// `ARRAY_TO_MV` call and the single-stage engine evaluates the rest: CAST maps an MV value element by element, and
  /// `+` rejects it with the single-stage engine's own error.
  @Test
  public void testNestedArrayToMvOnLeaf()
      throws Exception {
    JsonNode cast = postQuery("SELECT CAST(ARRAY_TO_MV(DivAirportIDs) AS VARCHAR), COUNT(*) "
        + "FROM mytable GROUP BY CAST(ARRAY_TO_MV(DivAirportIDs) AS VARCHAR)");
    assertNoError(cast);
    assertEquals(cast.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "STRING");
    JsonNode plain = postQuery("SELECT ARRAY_TO_MV(DivAirportIDs), COUNT(*) FROM mytable "
        + "GROUP BY ARRAY_TO_MV(DivAirportIDs)");
    assertNoError(plain);
    List<List<String>> expectedRows = sortedRows(plain.get("resultTable").get("rows"));
    assertTrue(expectedRows.size() > 1, "Expected one group per element, got: " + expectedRows);
    assertEquals(sortedRows(cast.get("resultTable").get("rows")), expectedRows);

    JsonNode add = postQuery("SELECT ARRAY_TO_MV(DivAirportIDs) + 1, COUNT(*) FROM mytable "
        + "GROUP BY ARRAY_TO_MV(DivAirportIDs) + 1");
    List<String> messages = JsonPath.parse(add.toString()).read("$.exceptions[*].message");
    Assertions.assertThat(messages).isNotEmpty();
    Assertions.assertThat(messages).noneSatisfy(
        message -> Assertions.assertThat(message).contains(ArrayToMvValidationVisitor.SUPPORTED_USES));
  }

  /// Every `ARRAY_TO_MV` use that the MV aggregate does not cover fails with the list of supported uses.
  @Test(dataProvider = "unsupportedArrayToMvQueries")
  public void testUnsupportedArrayToMv(String query)
      throws Exception {
    JsonNode jsonNode = postQuery(query);
    List<String> messages = JsonPath.parse(jsonNode.toString()).read("$.exceptions[*].message");
    Assertions.assertThat(messages).anySatisfy(
        message -> Assertions.assertThat(message).contains(ArrayToMvValidationVisitor.SUPPORTED_USES));
  }

  @DataProvider(name = "unsupportedArrayToMvQueries")
  public Object[][] unsupportedArrayToMvQueries() {
    String join = "FROM mytable a JOIN daysOfWeek d ON a.DayOfWeek = d.dayId ";
    return new Object[][]{
        // Nested in a group key above a join.
        {"SELECT COUNT(*) " + join + "GROUP BY CASE WHEN ARRAY_TO_MV(a.RandomAirports) = 'SUN' THEN 1 ELSE 0 END"},
        {"SELECT COUNT(*) " + join + "GROUP BY LOWER(ARRAY_TO_MV(a.RandomAirports))"},
        {"SELECT COUNT(*) " + join + "GROUP BY CAST(ARRAY_TO_MV(a.DivAirportIDs) AS VARCHAR)"},
        // In the SELECT list.
        {"SELECT ARRAY_TO_MV(RandomAirports) FROM mytable"},
        // In a filter above a join. The comparison with a column of the other table keeps the filter above the join.
        {"SELECT COUNT(*) " + join + "WHERE ARRAY_TO_MV(a.RandomAirports) = d.dayName"},
        // In an aggregate argument above a join.
        {"SELECT SUM(ARRAY_TO_MV(a.DivAirportIDs)) " + join},
        // A plain GROUP BY on a multi-value column.
        {"SELECT COUNT(*) FROM mytable GROUP BY RandomAirports"}
    };
  }

  /// `ARRAY_TO_MV(mvCol) IN (subquery)` runs as a filter of the leaf stage. It returns the rows that the literal IN
  /// list with the values of the subquery returns. Unlike the in-process query tests, this table has no null vectors.
  @Test
  public void testArrayToMvInSubquery()
      throws Exception {
    String filter = "Origin IN ('SFO', 'LAX', 'ORD', 'DFW', 'ATL', 'DEN')";
    for (String[] columns : new String[][]{{"RandomAirports", "Origin"}, {"DivAirportIDs", "OriginAirportID"}}) {
      String mvColumn = columns[0];
      String subqueryColumn = columns[1];
      JsonNode values = postQuery("SELECT DISTINCT " + subqueryColumn + " FROM mytable WHERE " + filter);
      assertNoError(values);
      List<String> literals = new ArrayList<>();
      for (JsonNode row : values.get("resultTable").get("rows")) {
        literals.add(row.get(0).isTextual() ? "'" + row.get(0).asText() + "'" : row.get(0).asText());
      }
      assertFalse(literals.isEmpty(), mvColumn);
      JsonNode literalIn = postQuery("SELECT COUNT(*) FROM mytable WHERE ARRAY_TO_MV(" + mvColumn + ") IN ("
          + String.join(", ", literals) + ")");
      assertNoError(literalIn);
      long expected = literalIn.get("resultTable").get("rows").get(0).get(0).asLong();
      assertTrue(expected > 0, mvColumn);
      JsonNode subqueryIn = postQuery("SELECT FlightNum FROM mytable WHERE ARRAY_TO_MV(" + mvColumn + ") IN (SELECT "
          + subqueryColumn + " FROM mytable WHERE " + filter + ") LIMIT 1000000");
      assertNoError(subqueryIn);
      assertEquals(subqueryIn.get("resultTable").get("rows").size(), expected, mvColumn);
    }
  }

  private String explainPlan(String explainQuery)
      throws Exception {
    JsonNode jsonNode = postQuery(explainQuery);
    assertNoError(jsonNode);
    return jsonNode.get("resultTable").get("rows").get(0).get(1).asText();
  }

  private JsonNode postSingleStageQuery(String query)
      throws Exception {
    JsonNode jsonNode =
        postQuery(query, getBrokerQueryApiUrl(getBrokerBaseApiUrl(), false), null, getExtraQueryProperties());
    assertNoError(jsonNode);
    return jsonNode;
  }

  @Test
  public void testMultiValueColumnTransforms()
      throws Exception {
    String pinotQuery = "SELECT arrayLength(RandomAirports) FROM mytable limit 10";
    JsonNode jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");

    pinotQuery = "SELECT cardinality(DivAirportIDs) FROM mytable limit 10";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");

    // arrayMin dataType should be same as the column dataType
    pinotQuery = "SELECT arrayMin(DivAirports) FROM mytable limit 10";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "STRING");

    pinotQuery = "SELECT arrayMin(DivAirportIDs) FROM mytable limit 10";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");

    // arrayMax dataType should be same as the column dataType
    pinotQuery = "SELECT arrayMax(DivAirports) FROM mytable limit 10";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "STRING");

    pinotQuery = "SELECT arrayMax(DivAirportIDs) FROM mytable limit 10";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");

    // arraySum
    pinotQuery = "SELECT arraySum(DivAirportIDs) FROM mytable limit 1";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 1);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "DOUBLE");

    // arraySum
    pinotQuery = "SELECT arrayAverage(DivAirportIDs) FROM mytable limit 1";
    jsonNode = postQuery(pinotQuery);
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 1);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "DOUBLE");
  }

  @Test
  public void selectStarDoesNotProjectSystemColumns()
      throws Exception {
    JsonNode jsonNode = postQuery("select * from mytable limit 0");
    List<String> columns = getColumns(jsonNode);
    for (int i = 0; i < columns.size(); i++) {
      String colName = columns.get(i);
      Assert.assertFalse(colName.startsWith("$"), "Column " + colName + " (found at index " + i + " is a system column "
          + "and shouldn't be included in select *");
    }
  }

  @Test(dataProvider = "systemColumns")
  public void systemColumnsCanBeSelected(String systemColumn)
      throws Exception {
    JsonNode jsonNode = postQuery("select " + systemColumn + " from mytable limit 0");
    assertNoError(jsonNode);
  }

  @Test(dataProvider = "systemColumns")
  public void systemColumnsCanBeUsedInWhere(String systemColumn)
      throws Exception {
    JsonNode jsonNode = postQuery("select 1 from mytable where " + systemColumn + " is not null limit 0");
    assertNoError(jsonNode);
  }

  @Test
  public void testSearch()
      throws Exception {
    String sqlQuery = "SELECT CASE WHEN ArrDel15 > 50 OR ArrDel15 < 10 THEN 10 ELSE 0 END "
        + "FROM mytable LIMIT 1000";
    JsonNode jsonNode = postQuery("Explain plan WITHOUT IMPLEMENTATION for " + sqlQuery);
    JsonNode plan = jsonNode.get("resultTable").get("rows").get(0).get(1);

    Pattern pattern = Pattern.compile("Sarg\\[\\(-∞\\.\\.10\\), \\(50\\.\\.\\+∞\\)]");
    boolean matches = pattern.matcher(plan.asText()).find();
    Assert.assertTrue(matches, "Plan doesn't contain the expected SEARCH");

    jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
  }

  @Test
  public void testLiteralFilterReduce()
      throws Exception {
    String sqlQuery = "SELECT * FROM (SELECT CASE WHEN AirTime > 0 THEN 'positive' ELSE 'negative' END AS AirTime "
        + "FROM mytable) WHERE AirTime IN ('positive', 'negative')";
    JsonNode jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").size(), getCountStarResult());
  }

  @Test
  public void testBetween()
      throws Exception {
    String sqlQuery = "SELECT COUNT(*) FROM mytable WHERE AirTime BETWEEN 10 AND 50";
    JsonNode jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 17293);

    String explainQuery = "EXPLAIN PLAN FOR " + sqlQuery;
    jsonNode = postQuery(explainQuery);
    assertNoError(jsonNode);
    String plan = jsonNode.get("resultTable").get("rows").get(0).get(1).asText();
    // Ensure that the BETWEEN filter predicate was converted
    Assert.assertFalse(plan.contains("BETWEEN"));
    Assert.assertTrue(plan.contains("Sarg[[10..50]]"));

    // No rows should be returned since lower bound is greater than upper bound
    sqlQuery = "SELECT COUNT(*) FROM mytable WHERE ARRAY_TO_MV(RandomAirports) BETWEEN 'SUN' AND 'GTR'";
    jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 0);

    explainQuery = "EXPLAIN PLAN FOR " + sqlQuery;
    jsonNode = postQuery(explainQuery);
    assertNoError(jsonNode);
    plan = jsonNode.get("resultTable").get("rows").get(0).get(1).asText();
    // Ensure that the BETWEEN filter predicate was not converted
    Assert.assertTrue(plan.contains("BETWEEN"));
    Assert.assertFalse(plan.contains(">="));
    Assert.assertFalse(plan.contains("<="));
    Assert.assertFalse(plan.contains("Sarg"));

    // Expect a non-zero result this time since we're using BETWEEN SYMMETRIC
    sqlQuery = "SELECT COUNT(*) FROM mytable WHERE ARRAY_TO_MV(RandomAirports) BETWEEN SYMMETRIC 'SUN' AND 'GTR'";
    jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 57007);

    explainQuery = "EXPLAIN PLAN FOR " + sqlQuery;
    jsonNode = postQuery(explainQuery);
    assertNoError(jsonNode);
    plan = jsonNode.get("resultTable").get("rows").get(0).get(1).asText();
    Assert.assertTrue(plan.contains("BETWEEN"));
    // Ensure that the BETWEEN filter predicate was not converted
    Assert.assertFalse(plan.contains(">="));
    Assert.assertFalse(plan.contains("<="));
    Assert.assertFalse(plan.contains("Sarg"));

    // Test NOT BETWEEN
    sqlQuery = "SELECT COUNT(*) FROM mytable WHERE ARRAY_TO_MV(RandomAirports) NOT BETWEEN 'GTR' AND 'SUN'";
    jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 58538);

    explainQuery =
        "SET " + CommonConstants.Broker.Request.QueryOptionKey.EXPLAIN_ASKING_SERVERS + "=true; EXPLAIN PLAN FOR "
            + sqlQuery;
    jsonNode = postQuery(explainQuery);
    assertNoError(jsonNode);
    plan = jsonNode.get("resultTable").get("rows").get(0).get(1).asText();
    // Ensure that the BETWEEN filter predicate was not converted. Also ensure that the NOT filter is added.
    Assert.assertTrue(plan.contains("BETWEEN"));
    Assert.assertTrue(plan.contains("FilterNot"));
    Assert.assertFalse(plan.contains(">="));
    Assert.assertFalse(plan.contains("<="));
    Assert.assertFalse(plan.contains("Sarg"));
  }

  @Test
  public void testCaseWhenWithLargeNumberOfWhenThenClauses()
      throws Exception {
    // This test is to verify that the case when function with a large number of when then clauses works correctly.
    // The test verifies both the scalar and transform function variants.

    // Write the query in a way that the case when will be executed in the intermediate stage and hence will have
    // to use the scalar function variant instead of the transform function variant.
    String sqlQuery =
        "SELECT CASE WHEN CRSArrTime > 2000 THEN 20 WHEN CRSArrTime > 1900 THEN 19 WHEN CRSArrTime > 1800 THEN 18 "
            + "WHEN CRSArrTime > 1700 THEN 17 WHEN CRSArrTime > 1600 THEN 16 WHEN CRSArrTime > 1500 THEN 15 WHEN "
            + "CRSArrTime > 1400 THEN 14 WHEN CRSArrTime > 1300 THEN 13 WHEN CRSArrTime > 1200 THEN 12 WHEN "
            + "CRSArrTime > 1100 THEN 11 WHEN CRSArrTime > 1000 THEN 10 WHEN CRSArrTime > 900 THEN 9 WHEN "
            + "CRSArrTime > 800 THEN 8 WHEN CRSArrTime > 700 THEN 7 WHEN CRSArrTime > 600 THEN 6 WHEN "
            + "CRSArrTime > 500 THEN 50 WHEN CRSArrTime > 400 THEN 4 WHEN CRSArrTime > 300 THEN 3 WHEN "
            + "CRSArrTime > 200 THEN 2 WHEN CRSArrTime > 100 THEN 1 ELSE 0 END FROM (SELECT * FROM mytable ORDER BY "
            + "CRSArrTime LIMIT 10)";
    JsonNode jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").size(), 1);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");
    JsonNode rowsScalar = jsonNode.get("resultTable").get("rows");
    assertEquals(rowsScalar.size(), 10);

    // Rewrite the query in a way that the case when will be executed in the leaf stage projection and hence will use
    // the transform function variant
    sqlQuery =
        "SELECT CASE WHEN CRSArrTime > 2000 THEN 20 WHEN CRSArrTime > 1900 THEN 19 WHEN CRSArrTime > 1800 THEN 18 "
            + "WHEN CRSArrTime > 1700 THEN 17 WHEN CRSArrTime > 1600 THEN 16 WHEN CRSArrTime > 1500 THEN 15 WHEN "
            + "CRSArrTime > 1400 THEN 14 WHEN CRSArrTime > 1300 THEN 13 WHEN CRSArrTime > 1200 THEN 12 WHEN "
            + "CRSArrTime > 1100 THEN 11 WHEN CRSArrTime > 1000 THEN 10 WHEN CRSArrTime > 900 THEN 9 WHEN "
            + "CRSArrTime > 800 THEN 8 WHEN CRSArrTime > 700 THEN 7 WHEN CRSArrTime > 600 THEN 6 WHEN "
            + "CRSArrTime > 500 THEN 50 WHEN CRSArrTime > 400 THEN 4 WHEN CRSArrTime > 300 THEN 3 WHEN "
            + "CRSArrTime > 200 THEN 2 WHEN CRSArrTime > 100 THEN 1 ELSE 0 END FROM mytable ORDER BY "
            + "CRSArrTime LIMIT 10";
    jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").size(), 1);
    Assert.assertEquals(jsonNode.get("resultTable").get("dataSchema").get("columnDataTypes").get(0).asText(), "INT");
    JsonNode rowsTransform = jsonNode.get("resultTable").get("rows");
    assertEquals(rowsTransform.size(), 10);

    for (int i = 0; i < 10; i++) {
      assertEquals(rowsScalar.get(i).get(0).asInt(), rowsTransform.get(i).get(0).asInt());
    }
  }

  @Test
  public void testNullIf()
      throws Exception {
    // Calls to the Calcite NULLIF operator are rewritten to the equivalent CASE WHEN expressions. This test verifies
    // that the rewrite works correctly.
    String sqlQuery = "SET " + CommonConstants.Broker.Request.QueryOptionKey.ENABLE_NULL_HANDLING
        + "=true; SELECT NULLIF(ArrDelay, 0) FROM mytable";
    JsonNode result = postQuery(sqlQuery);
    assertNoError(result);

    JsonNode rows = result.get("resultTable").get("rows");
    AtomicInteger nullRows = new AtomicInteger();
    rows.elements().forEachRemaining(row -> {
      if (row.get(0).isNull()) {
        nullRows.getAndIncrement();
      }
    });

    sqlQuery = "SELECT COUNT(*) FROM mytable WHERE ArrDelay = 0";
    result = postQuery(sqlQuery);
    assertNoError(result);
    assertEquals(nullRows.get(), result.get("resultTable").get("rows").get(0).get(0).asInt());
  }

  @Test
  public void testMVNumericCastInFilter()
      throws Exception {
    String sqlQuery = "SELECT COUNT(*) FROM mytable WHERE ARRAY_TO_MV(CAST(DivAirportIDs AS BIGINT ARRAY)) > 0";
    JsonNode jsonNode = postQuery(sqlQuery);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 15482);
  }

  @Test
  public void testDirectFilteredAggregationWithNoValueMatchingAggregationFilterDefault()
      throws Exception {
    // Use a hint to ensure that the aggregation will not be pushed to the leaf stage, so that we can test the
    // MultistageGroupByExecutor. This will use a "DIRECT" aggregation.
    String sqlQuery = "SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */"
        + "AirlineID, COUNT(*) FILTER (WHERE Origin = 'garbage') FROM mytable WHERE AirlineID > 20000 GROUP BY "
        + "AirlineID";
    JsonNode result = postQuery(sqlQuery);
    assertNoError(result);
    // Ensure that result set is not empty
    assertTrue(result.get("numRowsResultSet").asInt() > 0);

    // Ensure that the count is 0 for all groups (because the aggregation filter does not match any rows)
    JsonNode rows = result.get("resultTable").get("rows");
    for (int i = 0; i < rows.size(); i++) {
      assertEquals(rows.get(i).get(1).asInt(), 0);
      // Ensure that the main filter was applied
      assertTrue(rows.get(i).get(0).asInt() > 20000);
    }
  }

  @Test
  public void testFilteredAggregationWithNoValueMatchingAggregationFilterDefault()
      throws Exception {
    // Query written this way with a CTE and limit will be planned such that the multi-stage group by executor will be
    // used for both leaf and final aggregation
    String aggregates1 = "COUNT(*) FILTER (WHERE Origin = 'garbage')";
    String aggregates2 = aggregates1 + ", COUNT(*)";
    String queryTemplate = "SET mseMaxInitialResultHolderCapacity = 1;\n"
        + "WITH tmp AS (SELECT * FROM mytable WHERE AirlineID > 20000 LIMIT 10000)\n"
        + "SELECT AirlineID, %s FROM tmp GROUP BY AirlineID";
    String query1 = String.format(queryTemplate, aggregates1);
    String query2 = String.format(queryTemplate, aggregates2);
    for (String query : new String[]{query1, query2}) {
      JsonNode result = postQuery(query);
      assertNoError(result);
      // Ensure that result set is not empty
      assertTrue(result.get("numRowsResultSet").asInt() > 0);

      // Ensure that the count is 0 for all groups (because the aggregation filter does not match any rows)
      JsonNode rows = result.get("resultTable").get("rows");
      for (int i = 0; i < rows.size(); i++) {
        assertEquals(rows.get(i).get(1).asInt(), 0);
        // Ensure that the main filter was applied
        assertTrue(rows.get(i).get(0).asInt() > 20000);
      }
    }
  }

  @Test
  public void testDirectFilteredAggregationWithNoValueMatchingAggregationFilterWithOption()
      throws Exception {
    // Use a hint to ensure that the aggregation will not be pushed to the leaf stage, so that we can test the
    // MultistageGroupByExecutor
    String sqlQuery = "SET " + CommonConstants.Broker.Request.QueryOptionKey.FILTERED_AGGREGATIONS_SKIP_EMPTY_GROUPS
        + "=true; SELECT /*+ aggOptions(is_skip_leaf_stage_group_by='true') */"
        + "AirlineID, COUNT(*) FILTER (WHERE Origin = 'garbage') FROM mytable WHERE AirlineID > 20000 GROUP BY "
        + "AirlineID";

    JsonNode result = postQuery(sqlQuery);
    assertNoError(result);

    // Result set will be empty since the aggregation filter does not match any rows, and we've set the query option to
    // skip empty groups
    assertEquals(result.get("numRowsResultSet").asInt(), 0);
  }

  @Test
  public void testWindowFunction()
      throws Exception {
    String query =
        "SELECT AirlineID, ArrDelay, DaysSinceEpoch, MAX(ArrDelay) OVER(PARTITION BY AirlineID ORDER BY DaysSinceEpoch "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS MaxAirlineDelaySoFar FROM mytable;";
    JsonNode jsonNode = postQuery(query);
    assertNoError(jsonNode);

    query =
        "SELECT AirlineID, ArrDelay, DaysSinceEpoch, SUM(ArrDelay) OVER(PARTITION BY AirlineID ORDER BY DaysSinceEpoch "
            + "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS SumAirlineDelayInWindow FROM mytable;";
    jsonNode = postQuery(query);
    assertNoError(jsonNode);
  }

  @Test
  public void testBigDecimalAggregations()
      throws Exception {
    String query =
        "SELECT MIN(CAST(ArrTime AS DECIMAL)), MAX(CAST(ArrTime AS DECIMAL)), SUM(CAST(ArrTime AS DECIMAL)), AVG(CAST"
            + "(ArrTime AS DECIMAL)) FROM mytable";
    testQuery(query);
  }

  @Override
  protected String getTableName() {
    return _tableName;
  }

  @Test
  public void testWithoutDatabaseContext()
      throws Exception {
    // default database check. No database context passed
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_TABLE_NAME);
  }

  @Test
  public void testWithDefaultDatabaseContextAsTableNamePrefix()
      throws Exception {
    // default database check. Default database context passed as table prefix
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_DATABASE_NAME + "." + DEFAULT_TABLE_NAME);
  }

  @Test
  public void testWithDefaultDatabaseContextAsQueryOption()
      throws Exception {
    // default database check. Default database context passed as SET database='dbName'
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_TABLE_NAME, DEFAULT_DATABASE_NAME);
  }

  @Test
  public void testWithDefaultDatabaseContextAsHttpHeader()
      throws Exception {
    // default database check. Default database context passed as "database" http header
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_TABLE_NAME,
        Map.of(CommonConstants.DATABASE, DEFAULT_DATABASE_NAME));
  }

  @Test
  public void testWithDefaultDatabaseContextAsTableNamePrefixAndQueryOption()
      throws Exception {
    // default database check. Default database context passed as table prefix as well as query option
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_DATABASE_NAME + "." + DEFAULT_TABLE_NAME,
        DEFAULT_DATABASE_NAME);
  }

  @Test
  public void testWithDefaultDatabaseContextAsTableNamePrefixAndHttpHeader()
      throws Exception {
    // default database check. Default database context passed as table prefix as well as http header
    checkQueryResultForDBTest("ActualElapsedTime", DEFAULT_DATABASE_NAME + "." + DEFAULT_TABLE_NAME,
        Map.of(CommonConstants.DATABASE, DEFAULT_DATABASE_NAME));
  }

  @Test
  public void testWithDatabaseContextAsTableNamePrefix()
      throws Exception {
    // Using renamed column "ActualElapsedTime_2" to ensure that the same table is not being queried.
    // custom database check. Database context passed only as table prefix. Will
    JsonNode result = getQueryResultForDBTest("ActualElapsedTime_2", TABLE_NAME_WITH_DATABASE, null, null);
    checkQueryPlanningErrorForDBTest(result, QueryErrorCode.TABLE_DOES_NOT_EXIST);
  }

  @Test
  public void testWithDatabaseContextAsQueryOption()
      throws Exception {
    // Using renamed column "ActualElapsedTime_2" to ensure that the same table is not being queried.
    // custom database check. Database context passed as SET database='dbName'
    checkQueryResultForDBTest("ActualElapsedTime_2", DEFAULT_TABLE_NAME, DATABASE_NAME);
  }

  @Test
  public void testWithDatabaseContextAsHttpHeader()
      throws Exception {
    // Using renamed column "ActualElapsedTime_2" to ensure that the same table is not being queried.
    // custom database check. Database context passed as "database" http header
    checkQueryResultForDBTest("ActualElapsedTime_2", DEFAULT_TABLE_NAME,
        Map.of(CommonConstants.DATABASE, DATABASE_NAME));
  }

  @Test
  public void testWithDatabaseContextAsTableNamePrefixAndQueryOption()
      throws Exception {
    // Using renamed column "ActualElapsedTime_2" to ensure that the same table is not being queried.
    // custom database check. Database context passed as table prefix as well as query option
    checkQueryResultForDBTest("ActualElapsedTime_2", TABLE_NAME_WITH_DATABASE, DATABASE_NAME);
  }

  @Test
  public void testWithDatabaseContextAsTableNamePrefixAndHttpHeader()
      throws Exception {
    // Using renamed column "ActualElapsedTime_2" to ensure that the same table is not being queried.
    // custom database check. Database context passed as table prefix as well as http header
    checkQueryResultForDBTest("ActualElapsedTime_2", TABLE_NAME_WITH_DATABASE,
        Map.of(CommonConstants.DATABASE, DATABASE_NAME));
  }

  @Test
  public void testWithConflictingDatabaseContextFromTableNamePrefixAndQueryOption()
      throws Exception {
    JsonNode result = getQueryResultForDBTest("ActualElapsedTime", TABLE_NAME_WITH_DATABASE, DEFAULT_DATABASE_NAME,
        null);
    checkQueryPlanningErrorForDBTest(result, QueryErrorCode.TABLE_DOES_NOT_EXIST);
  }

  @Test
  public void testWithConflictingDatabaseContextFromTableNamePrefixAndHttpHeader()
      throws Exception {
    JsonNode result = getQueryResultForDBTest("ActualElapsedTime", TABLE_NAME_WITH_DATABASE, null,
        Map.of(CommonConstants.DATABASE, DEFAULT_DATABASE_NAME));
    checkQueryPlanningErrorForDBTest(result, QueryErrorCode.TABLE_DOES_NOT_EXIST);
  }

  @Test
  public void testWithConflictingDatabaseContextFromHttpHeaderAndQueryOption()
      throws Exception {
    JsonNode result = getQueryResultForDBTest("ActualElapsedTime", TABLE_NAME_WITH_DATABASE, DATABASE_NAME,
        Map.of(CommonConstants.DATABASE, DEFAULT_DATABASE_NAME));
    checkQueryPlanningErrorForDBTest(result, QueryErrorCode.QUERY_VALIDATION);
  }

  @Test
  public void testCrossDatabaseQuery()
      throws Exception {
    String query = "SELECT tb1.Carrier, maxTime, distance FROM (SELECT max(AirTime) AS maxTime, Carrier FROM "
        + DEFAULT_TABLE_NAME + " GROUP BY Carrier ORDER BY maxTime DESC) AS tb1 JOIN (SELECT sum(Distance) AS distance,"
        + " Carrier FROM " + TABLE_NAME_WITH_DATABASE + " GROUP BY Carrier) AS tb2 "
        + "ON tb1.Carrier = tb2.Carrier; ";
    JsonNode result = postQuery(query);
    checkQueryPlanningErrorForDBTest(result, QueryErrorCode.TABLE_DOES_NOT_EXIST);
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testTablesQueriedField(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String query = "select sum(ActualElapsedTime) from mytable;";
    JsonNode jsonNode = postQuery(query);
    JsonNode tablesQueried = jsonNode.get("tablesQueried");
    assertNotNull(tablesQueried);
    assertTrue(tablesQueried.isArray());
    assertEquals(tablesQueried.size(), 1);
    assertEquals(tablesQueried.get(0).asText(), "mytable");
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testTablesQueriedFieldWithPrunedSegments(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    // Query with a filter that is always false, causing all segments to be pruned at the broker
    String query = "select sum(ActualElapsedTime) from mytable WHERE 1=0;";
    JsonNode jsonNode = postQuery(query);
    JsonNode tablesQueried = jsonNode.get("tablesQueried");
    assertNotNull(tablesQueried, "tablesQueried should not be null even when all segments are pruned");
    assertTrue(tablesQueried.isArray());
    if (useMultiStageQueryEngine) {
      // TODO: Multi-stage engine will optimize the query before getting. Once this is fixed,
      // we can update the test to expect "mytable" here.
      assertEquals(tablesQueried.size(), 0);
    } else {
      assertEquals(tablesQueried.size(), 1);
      assertEquals(tablesQueried.get(0).asText(), "mytable");
    }
  }

  @Test
  public void testTablesQueriedWithJoin()
      throws Exception {
    // Self Join
    String query = "select sum(ActualElapsedTime) from mytable WHERE ActualElapsedTime > "
        + "(select avg(ActualElapsedTime) as avg_profit from mytable)";
    JsonNode jsonNode = postQuery(query);
    JsonNode tablesQueried = jsonNode.get("tablesQueried");
    assertNotNull(tablesQueried);
    assertTrue(tablesQueried.isArray());
    assertEquals(tablesQueried.size(), 1);
    assertEquals(tablesQueried.get(0).asText(), "mytable");
  }

  @Test
  public void testConcurrentQueries() {
    QueryGenerator queryGenerator = getQueryGenerator();
    queryGenerator.setUseMultistageEngine(true);

    int numThreads = 20;
    ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
    List<Future<JsonNode>> futures = new ArrayList<>();
    for (int i = 0; i < numThreads; i++) {
      futures.add(executorService.submit(
          () -> postQuery(queryGenerator.generateQuery().generatePinotQuery().replace("`", "\""))));
    }

    for (Future<JsonNode> future : futures) {
      try {
        JsonNode jsonNode = future.get();
        assertNoError(jsonNode);
      } catch (Exception e) {
        Assert.fail("Caught exception while executing query", e);
      }
    }
    executorService.shutdownNow();
  }

  @Test
  public void testCaseInsensitiveNames()
      throws Exception {
    String query = "select ACTualELAPsedTIMe from mYtABLE where actUALelAPSedTIMe > 0 limit 1";
    JsonNode jsonNode = postQuery(query);
    long result = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();

    assertTrue(result > 0);
  }

  @Test
  public void testCaseInsensitiveNamesAgainstController()
      throws Exception {
    String query = "select ACTualELAPsedTIMe from mYtABLE where actUALelAPSedTIMe > 0 limit 1";
    JsonNode jsonNode = postQueryToController(query);
    long result = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();

    assertTrue(result > 0);
  }

  @Test
  public void testQueryCompileBrokerTimeout()
      throws Exception {
    // The sleep function is called with a literal value so it should be evaluated during the query compile phase
    String query = "SET timeoutMs=100; SELECT sleep(1000) FROM mytable";

    JsonNode result = postQuery(query);
    JsonNode exceptionsJson = result.get("exceptions");
    Iterator<JsonNode> exIterator = exceptionsJson.iterator();
    assertTrue(exIterator.hasNext(), "Expected a timeout exception but did not find one");
    ObjectNode exception = (ObjectNode) exIterator.next();

    try (QueryAssert.QueryErrorAssert.Soft assertions = QueryAssert.assertThat(result).softFirstException()) {
      // In case both error code and message are incorrect, instead of failing early, this fails with the following
      // message:
      // org.assertj.core.api.SoftAssertionError:
      // The following 2 assertions failed:
      // 1) Expected error code <BROKER_TIMEOUT (400)> but was <ACTUAL ERROR CODE>
      // at QueryAssert$QueryErrorAssert$Soft.hasErrorCode(QueryAssert$QueryErrorAssert$Soft.java:119)
      // 2) Expected message to contain <BrokerTimeoutError> but was <ACTUAL ERROR MESSAGE>
      assertions
          .hasErrorCode(QueryErrorCode.BROKER_TIMEOUT)
          .containsMessage(QueryErrorCode.BROKER_TIMEOUT.getDefaultMessage());
    }
  }

  @Test
  public void testNumServersQueried()
      throws Exception {
    String query = "select * from mytable limit 10";
    JsonNode jsonNode = postQuery(query);
    JsonNode numServersQueried = jsonNode.get("numServersQueried");
    assertNotNull(numServersQueried);
    assertTrue(numServersQueried.isInt());
    assertTrue(numServersQueried.asInt() > 0);
  }

  @Test
  public void testLookupJoin()
      throws Exception {

    // Compare total rows in the primary table with number of rows in the result of the join with lookup table
    String query = "select count(*) from " + getTableName();
    JsonNode jsonNode = postQuery(query);
    long totalRowsInTable = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();

    query = "select /*+ joinOptions(join_strategy='lookup') */ AirlineID, DayOfWeek, dayName from " + getTableName()
        + " join daysOfWeek ON DayOfWeek = dayId where dayName in ('Monday', 'Tuesday', 'Wednesday')";
    jsonNode = postQuery(query);
    long result = jsonNode.get("resultTable").get("rows").size();
    assertTrue(result > 0);
    assertTrue(result < totalRowsInTable);

    // Verify that LOOKUP_JOIN stage is present and HASH_JOIN stage is not present in the query plan
    Set<String> stages = new HashSet<>();
    JsonNode currentNode = jsonNode.get("stageStats").get("children");
    while (currentNode != null) {
      currentNode = currentNode.get(0);
      stages.add(currentNode.get("type").asText());
      currentNode = currentNode.get("children");
    }
    assertTrue(stages.contains("LOOKUP_JOIN"), "Could not find LOOKUP_JOIN stage in the query plan");
    assertFalse(stages.contains("HASH_JOIN"), "HASH_JOIN stage should not be present in the query plan");
  }

  public void testSearchLiteralFilter()
      throws Exception {
    String sqlQuery =
        "WITH CTE_B AS (SELECT 1692057600000 AS __ts FROM mytable GROUP BY __ts) SELECT 1692057600000 AS __ts FROM "
            + "CTE_B WHERE __ts >= 1692057600000 AND __ts < 1693267200000 GROUP BY __ts";
    JsonNode explainPlan = postQuery("EXPLAIN PLAN FOR " + sqlQuery);
    assertTrue(explainPlan.get("resultTable").get("rows").get(0).get(1).asText().contains("SEARCH"));

    JsonNode result = postQuery(sqlQuery);
    assertNoError(result);
    assertEquals(result.get("resultTable").get("rows").size(), 1);
    assertEquals(result.get("resultTable").get("rows").get(0).get(0).asLong(), 1692057600000L);

    sqlQuery =
        "SELECT * FROM (SELECT CASE WHEN Carrier = 'garbage' THEN 'val1' ELSE 'val2' END as val FROM mytable) WHERE "
            + "val in ('val1', 'val2') LIMIT 1";
    explainPlan = postQuery("EXPLAIN PLAN FOR " + sqlQuery);
    assertTrue(explainPlan.get("resultTable").get("rows").get(0).get(1).asText().contains("SEARCH"));

    result = postQuery(sqlQuery);
    assertNoError(result);
    assertEquals(result.get("resultTable").get("rows").size(), 1);
    assertEquals(result.get("resultTable").get("rows").get(0).get(0).asText(), "val2");
  }

  @Test
  public void testPolymorphicScalarArrayFunctions()
      throws Exception {
    String query = "select ARRAY_LENGTH(ARRAY[1,2,3]);";
    JsonNode jsonNode = postQuery(query);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 3);

    query = "select ARRAY_LENGTH(SPLIT('abc,xyz', ','));";
    jsonNode = postQuery(query);
    assertNoError(jsonNode);
    assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asInt(), 2);
  }

  @Test
  public void testValidateQueryApiSuccess()
      throws Exception {
    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest("SELECT * FROM mytable", null, null, null, null, false);
    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    JsonNode queryResponse = result.get(0);
    assertTrue(queryResponse.get("compiledSuccessfully").asBoolean());
    assertTrue(queryResponse.get("errorCode").isNull());
    assertTrue(queryResponse.get("errorMessage").isNull());
    assertEquals("SELECT * FROM mytable", queryResponse.get("sql").asText());
  }

  @Test
  public void testValidateQueryApiError()
      throws Exception {
    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest("SELECT invalidColumn FROM invalidTable", null, null, null, null, false);
    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));
    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");

    JsonNode queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean());
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.TABLE_DOES_NOT_EXIST.name());
    assertFalse(queryResponse.get("errorMessage").isNull());
    assertEquals("SELECT invalidColumn FROM invalidTable", queryResponse.get("sql").asText());

    request = new MultiStageQueryValidationRequest("SELECT CAST('abc' AS INT)", null, null, null, null, false);

    requestJson = JsonUtils.objectToString(request);
    result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");

    queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean());
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.QUERY_PLANNING.name());
    assertFalse(queryResponse.get("errorMessage").isNull());
    assertEquals("SELECT CAST('abc' AS INT)", queryResponse.get("sql").asText());
  }

  @Test
  public void testValidateQueryApiSuccessfulQueries()
      throws Exception {
    JsonNode tableConfigsNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getTableClient().getTableConfig("mytable"));
    tableConfigsNode = tableConfigsNode.has("configs") ? tableConfigsNode.get("configs") : tableConfigsNode;
    JsonNode schemaNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getSchemaClient().getSchema("mytable"));
    List<String> successfulQueries = Arrays.asList("SELECT COUNT(*) FROM mytable",
        "SELECT DivAirportSeqIDs, COUNT(*) FROM mytable GROUP BY DivAirportSeqIDs",
        "SELECT DivAirportSeqIDs FROM mytable WHERE arrayToMV(DivAirportSeqIDs) > 0 LIMIT 10",
        "SELECT DivAirportSeqIDs, AirlineID FROM mytable ORDER BY DivAirportSeqIDs LIMIT 5",
        "SELECT SUM(arrayToMV(DivAirportSeqIDs)) AS total FROM mytable",
        "SELECT AVG(arrayToMV(DivAirportSeqIDs)) FROM mytable WHERE AirlineID IS NOT NULL");

    List<TableConfig> tableConfigs = new ArrayList<>();
    JsonNode offlineConfig = tableConfigsNode.get("OFFLINE");
    if (offlineConfig != null && !offlineConfig.isMissingNode() && !offlineConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(offlineConfig, TableConfig.class));
    }
    JsonNode realtimeConfig = tableConfigsNode.get("REALTIME");
    if (realtimeConfig != null && !realtimeConfig.isMissingNode() && !realtimeConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(realtimeConfig, TableConfig.class));
    }

    Schema schema = JsonUtils.jsonNodeToObject(schemaNode, Schema.class);
    List<Schema> schemas = List.of(schema);

    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest(null, tableConfigs, schemas, null, successfulQueries, false);

    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(successfulQueries.size(), result.size(), "Should have response for each query");

    for (int i = 0; i < result.size(); i++) {
      JsonNode queryResponse = result.get(i);
      String expectedQuery = successfulQueries.get(i);

      assertTrue(queryResponse.get("compiledSuccessfully").asBoolean(),
          "Query should compile successfully: " + expectedQuery);
      assertTrue(queryResponse.get("errorCode").isNull(), "Error code should be null for query: " + expectedQuery);
      assertTrue(queryResponse.get("errorMessage").isNull(),
          "Error message should be null for query: " + expectedQuery);
      assertEquals(expectedQuery, queryResponse.get("sql").asText(), "SQL should match the input query");
    }
  }

  @Test
  public void testValidateQueryApiBatchMixedResults()
      throws Exception {
    JsonNode tableConfigsNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getTableClient().getTableConfig("mytable"));
    tableConfigsNode = tableConfigsNode.has("configs") ? tableConfigsNode.get("configs") : tableConfigsNode;
    JsonNode schemaNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getSchemaClient().getSchema("mytable"));
    List<String> mixedQueries = Arrays.asList("SELECT COUNT(*) FROM mytable", "SELECT invalidColumn FROM mytable",
        "SELECT DivAirportSeqIDs FROM mytable LIMIT 10", "SELECT * FROM nonExistentTable");

    List<TableConfig> tableConfigs = new ArrayList<>();
    JsonNode offlineConfig = tableConfigsNode.get("OFFLINE");
    if (offlineConfig != null && !offlineConfig.isMissingNode() && !offlineConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(offlineConfig, TableConfig.class));
    }

    Schema schema = JsonUtils.jsonNodeToObject(schemaNode, Schema.class);
    List<Schema> schemas = List.of(schema);

    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest(null, tableConfigs, schemas, null, mixedQueries, false);

    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(4, result.size(), "Should have 4 result entries");

    JsonNode result1 = result.get(0);
    assertTrue(result1.get("compiledSuccessfully").asBoolean(), "First query should succeed");
    assertEquals("SELECT COUNT(*) FROM mytable", result1.get("sql").asText());

    JsonNode result2 = result.get(1);
    assertFalse(result2.get("compiledSuccessfully").asBoolean(), "Second query should fail");
    assertEquals("SELECT invalidColumn FROM mytable", result2.get("sql").asText());
    assertNotNull(result2.get("errorMessage").asText());

    JsonNode result3 = result.get(2);
    assertTrue(result3.get("compiledSuccessfully").asBoolean(), "Third query should succeed");
    assertEquals("SELECT DivAirportSeqIDs FROM mytable LIMIT 10", result3.get("sql").asText());

    JsonNode result4 = result.get(3);
    assertFalse(result4.get("compiledSuccessfully").asBoolean(), "Fourth query should fail");
    assertEquals("SELECT * FROM nonExistentTable", result4.get("sql").asText());
    assertNotNull(result4.get("errorMessage").asText());
  }

  @Test
  public void testValidateQueryApiUnsuccessfulQueries()
      throws Exception {
    JsonNode tableConfigsNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getTableClient().getTableConfig("mytable"));
    tableConfigsNode = tableConfigsNode.has("configs") ? tableConfigsNode.get("configs") : tableConfigsNode;
    JsonNode schemaNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getSchemaClient().getSchema("mytable"));

    List<TableConfig> tableConfigs = new ArrayList<>();
    JsonNode offlineConfig = tableConfigsNode.get("OFFLINE");
    if (offlineConfig != null && !offlineConfig.isMissingNode() && !offlineConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(offlineConfig, TableConfig.class));
    }
    JsonNode realtimeConfig = tableConfigsNode.get("REALTIME");
    if (realtimeConfig != null && !realtimeConfig.isMissingNode() && !realtimeConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(realtimeConfig, TableConfig.class));
    }

    Schema schema = JsonUtils.jsonNodeToObject(schemaNode, Schema.class);
    List<Schema> schemas = List.of(schema);

    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest("SELECT nonExistentColumn FROM mytable",
            tableConfigs, schemas, null, null, true);

    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    JsonNode queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean());
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.QUERY_VALIDATION.name());

    String query = "SELECT DivAirportSeqIDs FROM mytable WHERE DivAirportSeqIDs > 0 LIMIT 10";
    request = new MultiStageQueryValidationRequest(query, tableConfigs, schemas, null, null, false);

    requestJson = JsonUtils.objectToString(request);
    result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean(),
        "Query should not compile successfully: " + query);
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.QUERY_VALIDATION.name());
    assertFalse(queryResponse.get("errorMessage").isNull(), "Error message should not be null for: " + query);

    query = "SELECT count(*) FROM nonExistentTable";
    request = new MultiStageQueryValidationRequest(query, tableConfigs, schemas, null, null, false);

    requestJson = JsonUtils.objectToString(request);
    result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean(),
        "Query should not compile successfully: " + query);
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.TABLE_DOES_NOT_EXIST.name());
    assertFalse(queryResponse.get("errorMessage").isNull(), "Error message should not be null for: " + query);
  }

  @Test
  public void testValidateQueryApiWithStaticTable()
      throws Exception {

    Schema schema = new Schema.SchemaBuilder().setSchemaName("staticTableTest").setEnableColumnBasedNullHandling(false)
        .addSingleValueDimension("event_id", FieldSpec.DataType.STRING)
        .addSingleValueDimension("dummy_realtime", FieldSpec.DataType.STRING)
        .addDateTime("mtime", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("event_id")).build();

    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "fake");
    streamConfigs.put("stream.fake.num.partitions", "2");
    streamConfigs.put("stream.fake.topic.name", "fake_topic");
    streamConfigs.put("stream.fake.consumer.factory.class.name",
        "ai.startree.pinot.plugin.fakestream.FakeStreamConsumerFactory");
    streamConfigs.put("stream.fake.decoder.class.name", "ai.startree.pinot.plugin.fakestream.FakeStreamMessageDecoder");
    streamConfigs.put("stream.fake.decoder.prop.colval.event_id", "$partitionLongRange,1,100000000");
    streamConfigs.put("stream.fake.decoder.prop.colval.mtime", "$timestamp");
    streamConfigs.put("stream.fake.decoder.prop.partition.specific.colvals", "event_id");
    streamConfigs.put("stream.fake.decoder.prop.pad.colvals", "event_id");
    streamConfigs.put("stream.fake.decoder.prop.pad.content", "dummy_realtime");
    streamConfigs.put("stream.fake.decoder.prop.pad.times", "1");
    streamConfigs.put("stream.fake.consumer.fetch.interval.ms", "1");
    streamConfigs.put("realtime.segment.flush.threshold.rows", "500000");

    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    upsertConfig.setPreload(Enablement.ENABLE);
    upsertConfig.setHashFunction(HashFunction.NONE);
    upsertConfig.setComparisonColumns(List.of("mtime"));
    upsertConfig.setDeleteRecordColumn("event_id");
    upsertConfig.setMetadataTTL(0);
    upsertConfig.setDeletedKeysTTL(0);
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE);
    upsertConfig.setEnableSnapshot(true);
    upsertConfig.setEnablePreload(true);
    upsertConfig.setDropOutOfOrderRecord(false);
    upsertConfig.setNewSegmentTrackingTimeMs(10000L);

    upsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.OVERWRITE);
    upsertConfig.setUpsertViewRefreshIntervalMs(3000L);

    RoutingConfig routingConfig =
        new RoutingConfig(null, List.of(RoutingConfig.PARTITION_SEGMENT_PRUNER_TYPE),
            RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, true);

    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("staticTableTest")
        .setTimeColumnName("mtime")
        .setTimeType("MILLISECONDS")
        .setRetentionTimeUnit("DAYS")
        .setRetentionTimeValue("5000")
        .setDeletedSegmentsRetentionPeriod("7d")
        .setNumReplicas(1)
        .setSegmentPushType("APPEND")
        .setBrokerTenant("DefaultTenant")
        .setServerTenant("DefaultTenant")
        .setLoadMode("MMAP")
        .setAggregateMetrics(false)
        .setOptimizeDictionary(false)
        .setOptimizeDictionaryForMetrics(false)
        .setNoDictionarySizeRatioThreshold(0.85)
        .setNullHandlingEnabled(false)
        .setSkipSegmentPreprocess(false)
        .setOptimizeDictionaryType(false)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(routingConfig)
        .setUpsertConfig(upsertConfig)
        .setIsDimTable(false)
        .build();

    List<TableConfig> tableConfigs = List.of(tableConfig);
    List<Schema> schemas = List.of(schema);

    String query = "SELECT nonExistentColumn FROM staticTableTest";

    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest(query, tableConfigs, schemas, null, null, true);

    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    JsonNode queryResponse = result.get(0);
    assertFalse(queryResponse.get("compiledSuccessfully").asBoolean());
    assertEquals(queryResponse.get("errorCode").asText(), QueryErrorCode.QUERY_VALIDATION.name());

    query = "SELECT event_id FROM staticTableTest";
    request = new MultiStageQueryValidationRequest(query, tableConfigs, schemas, null, null, false);

    requestJson = JsonUtils.objectToString(request);
    result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    queryResponse = result.get(0);
    assertTrue(queryResponse.get("compiledSuccessfully").asBoolean(), "Query should compile successfully: " + query);
    assertTrue(queryResponse.get("errorCode").isNull());
    assertTrue(queryResponse.get("errorMessage").isNull());
  }

  @Test
  public void testValidateQueryApiWithIgnoreCaseOption()
      throws Exception {
    JsonNode tableConfigsNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getTableClient().getTableConfig("mytable"));
    tableConfigsNode = tableConfigsNode.has("configs") ? tableConfigsNode.get("configs") : tableConfigsNode;
    JsonNode schemaNode =
        JsonUtils.stringToJsonNode(getOrCreateAdminClient().getSchemaClient().getSchema("mytable"));

    List<TableConfig> tableConfigs = new ArrayList<>();
    JsonNode offlineConfig = tableConfigsNode.get("OFFLINE");
    if (offlineConfig != null && !offlineConfig.isMissingNode() && !offlineConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(offlineConfig, TableConfig.class));
    }
    JsonNode realtimeConfig = tableConfigsNode.get("REALTIME");
    if (realtimeConfig != null && !realtimeConfig.isMissingNode() && !realtimeConfig.isEmpty()) {
      tableConfigs.add(JsonUtils.jsonNodeToObject(realtimeConfig, TableConfig.class));
    }
    Schema schema = JsonUtils.jsonNodeToObject(schemaNode, Schema.class);
    List<Schema> schemas = List.of(schema);

    MultiStageQueryValidationRequest request =
        new MultiStageQueryValidationRequest("SELECT divairportseqids FROM mytable", tableConfigs, schemas, null, null,
            false);

    String requestJson = JsonUtils.objectToString(request);
    JsonNode result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    JsonNode queryResponse = result.get(0);
    assertTrue(queryResponse.get("compiledSuccessfully").asBoolean(),
        "Query should compile successfully in case-sensitive mode");
    assertTrue(queryResponse.get("errorCode").isNull(), "Error code should be null in case-sensitive mode");
    assertTrue(queryResponse.get("errorMessage").isNull(), "Error message should be null in case-sensitive mode");

    request =
        new MultiStageQueryValidationRequest("SELECT divairportseqids FROM mytable", tableConfigs, schemas, null, null,
            true);

    requestJson = JsonUtils.objectToString(request);
    result = JsonUtils.stringToJsonNode(
        sendPostRequest(getControllerBaseApiUrl() + "/validateMultiStageQuery", requestJson, null));

    assertTrue(result.isArray(), "Response should be an array");
    assertEquals(1, result.size(), "Should have exactly one response");
    queryResponse = result.get(0);
    assertTrue(queryResponse.get("compiledSuccessfully").asBoolean(),
        "Query should compile successfully in case-insensitive mode");
    assertTrue(queryResponse.get("errorCode").isNull(), "Error code should be null in case-insensitive mode");
    assertTrue(queryResponse.get("errorMessage").isNull(), "Error message should be null in case-insensitive mode");
  }

  private void checkQueryResultForDBTest(String column, String tableName)
      throws Exception {
    checkQueryResultForDBTest(column, tableName, null, null);
  }

  private void checkQueryResultForDBTest(String column, String tableName, Map<String, String> headers)
      throws Exception {
    checkQueryResultForDBTest(column, tableName, null, headers);
  }

  private void checkQueryResultForDBTest(String column, String tableName, String database)
      throws Exception {
    checkQueryResultForDBTest(column, tableName, database, null);
  }

  private void checkQueryResultForDBTest(String column, String tableName, @Nullable String database,
      Map<String, String> headers)
      throws Exception {
    // max value of 'ActualElapsedTime'
    long expectedValue = 678;
    JsonNode jsonNode = getQueryResultForDBTest(column, tableName, database, headers);
    long result = jsonNode.get("resultTable").get("rows").get(0).get(0).asLong();
    assertEquals(result, expectedValue);
  }

  private void checkQueryPlanningErrorForDBTest(JsonNode queryResult, QueryErrorCode errorCode) {
    QueryAssert.assertThat(queryResult)
        .firstException()
        .hasErrorCode(errorCode);
  }

  /// Verifies that the streaming group-by feature produces correct results when the query option
  /// streamingGroupByFlushThreshold is set. Compares streaming results against a baseline query without the option.
  @Test
  public void testStreamingGroupBy()
      throws Exception {
    // Baseline: normal group-by query
    String baseQuery = "SELECT AirlineID, SUM(Distance), COUNT(*) FROM mytable GROUP BY AirlineID ORDER BY AirlineID";
    JsonNode baselineResponse = postQuery(baseQuery);
    JsonNode baselineRows = baselineResponse.get("resultTable").get("rows");
    assertTrue(baselineRows.size() > 0, "Baseline query should return results");

    // Streaming group-by with a low flush threshold to force multiple flushes
    String streamingQuery = "SET streamingGroupByFlushThreshold = 5; "
        + "SELECT AirlineID, SUM(Distance), COUNT(*) FROM mytable GROUP BY AirlineID ORDER BY AirlineID";
    JsonNode streamingResponse = postQuery(streamingQuery);
    JsonNode streamingRows = streamingResponse.get("resultTable").get("rows");

    // Results should be identical
    assertEquals(streamingRows.size(), baselineRows.size(),
        "Streaming group-by should return same number of groups as baseline");
    for (int i = 0; i < baselineRows.size(); i++) {
      assertEquals(streamingRows.get(i).get(0).asLong(), baselineRows.get(i).get(0).asLong(),
          "AirlineID mismatch at row " + i);
      assertEquals(streamingRows.get(i).get(1).asDouble(), baselineRows.get(i).get(1).asDouble(), 0.01,
          "SUM(Distance) mismatch at row " + i);
      assertEquals(streamingRows.get(i).get(2).asLong(), baselineRows.get(i).get(2).asLong(),
          "COUNT(*) mismatch at row " + i);
    }
  }

  private static final String STREAMING_DISTINCT_OPTION = "SET streamingDistinctFlushThreshold = 2; ";

  /// Verifies that the streaming distinct feature produces correct results when the query option
  /// streamingDistinctFlushThreshold is set. Compares streaming results against a baseline query without the option.
  ///
  /// The threshold is set well below the real cardinality so the leaf flushes several times and the same value is
  /// emitted in more than one flush window - the case the intermediate stage has to de-duplicate.
  ///
  /// NOTE: None of these queries may carry an ORDER BY. The planner pushes collations into the leaf aggregate for
  /// aggregates with no aggregate calls (PinotAggregateExchangeNodeInsertRule#isGroupTrimmingEnabled), which makes
  /// the leaf QueryContext order-by non-null and disqualifies the streaming operator - the assertions would then
  /// compare the blocking path against itself and pass no matter what the new operator does.
  @Test
  public void testStreamingDistinct()
      throws Exception {
    // Single column
    assertStreamingDistinctMatchesBaseline("SELECT DISTINCT Carrier FROM mytable LIMIT 1000");

    // Multiple columns
    assertStreamingDistinctMatchesBaseline("SELECT DISTINCT Carrier, OriginState FROM mytable LIMIT 1000");

    // The GROUP BY spelling of the same thing: an aggregate with no aggregate calls, which the leaf stage rewrites
    // into a single-stage DISTINCT query (NonAggregationGroupByToDistinctQueryRewriter).
    assertStreamingDistinctMatchesBaseline("SELECT Carrier FROM mytable GROUP BY Carrier LIMIT 1000");
  }

  /// The streaming operator must be skipped when the leaf-stage LIMIT is at or below the flush threshold (the limit
  /// already bounds the table and keeps the early-termination short-circuit) and when the query has an ORDER BY.
  @Test
  public void testStreamingDistinctNotUsedWhenGuardsFail()
      throws Exception {
    // LIMIT equal to and below the threshold of 2
    assertStreamingDistinctOperatorUsed("SELECT DISTINCT Carrier FROM mytable LIMIT 2", false);
    assertStreamingDistinctOperatorUsed("SELECT DISTINCT Carrier FROM mytable LIMIT 1", false);
    // ORDER BY is pushed into the leaf aggregate, so the leaf sees a bounded top-LIMIT heap
    assertStreamingDistinctOperatorUsed("SELECT DISTINCT Carrier FROM mytable ORDER BY Carrier LIMIT 1000", false);
    // Control: same shape, no ORDER BY, LIMIT above the threshold
    assertStreamingDistinctOperatorUsed("SELECT DISTINCT Carrier FROM mytable LIMIT 1000", true);
  }

  private void assertStreamingDistinctMatchesBaseline(String query)
      throws Exception {
    // Guard against a vacuous comparison: without this, a query that silently takes the blocking path in both runs
    // would pass whatever the streaming operator did.
    assertStreamingDistinctOperatorUsed(query, true);

    JsonNode baselineRows = postQuery(query).get("resultTable").get("rows");
    assertTrue(baselineRows.size() > 0, "Baseline query should return results: " + query);

    JsonNode streamingRows =
        postQuery(STREAMING_DISTINCT_OPTION + query).get("resultTable").get("rows");

    // Results are unordered, so compare as sorted multisets. This still catches both duplicates and dropped rows.
    assertEquals(sortedRows(streamingRows), sortedRows(baselineRows),
        "Streaming distinct returned a different row multiset for: " + query);
  }

  /// Asserts which leaf-stage combine operator the server actually picks. `explainAskingServers` pulls the
  /// single-stage leaf plan in under `LeafStageCombineOperator`, where operator names appear in the UpperCamel form
  /// produced by `BaseOperator#getExplainName()` - so `STREAMING_COMBINE_DISTINCT` renders as
  /// `StreamingCombineDistinct`. Note `CombineDistinct` is a substring of it, so only the streaming name can be
  /// tested for presence/absence unambiguously.
  private void assertStreamingDistinctOperatorUsed(String query, boolean expected)
      throws Exception {
    String plan = postQuery("SET explainAskingServers=true; " + STREAMING_DISTINCT_OPTION + "EXPLAIN PLAN FOR " + query)
        .toString();
    assertEquals(plan.contains("StreamingCombineDistinct"), expected,
        "Unexpected combine operator selection for: " + query + "\nPlan: " + plan);
  }

  private static List<List<String>> sortedRows(JsonNode rows) {
    List<List<String>> result = new ArrayList<>(rows.size());
    for (JsonNode row : rows) {
      List<String> values = new ArrayList<>(row.size());
      for (JsonNode value : row) {
        values.add(value.asText());
      }
      result.add(values);
    }
    result.sort(Comparator.comparing(Object::toString));
    return result;
  }

  private JsonNode getQueryResultForDBTest(String column, String tableName, @Nullable String database,
      Map<String, String> headers)
      throws Exception {
    String query = (StringUtils.isNotBlank(database) ? "SET database='" + database + "'; " : "")
        + "select max(" + column + ") from " + tableName + ";";
    return postQuery(query, headers);
  }

  private void setupDimensionTable()
      throws Exception {
    // Set up the dimension table for JOIN tests
    Schema lookupTableSchema = createSchema(DIM_TABLE_SCHEMA_PATH);
    addSchema(lookupTableSchema);
    TableConfig tableConfig = createTableConfig(DIM_TABLE_TABLE_CONFIG_PATH);
    TenantConfig tenantConfig = new TenantConfig(getBrokerTenant(), getServerTenant(), null);
    tableConfig.setTenantConfig(tenantConfig);
    addTableConfig(tableConfig);
    createAndUploadSegmentFromClasspath(tableConfig, lookupTableSchema, DIM_TABLE_DATA_PATH, FileFormat.CSV,
        DIM_NUMBER_OF_RECORDS, 60_000);
  }

  @Test
  public void testNaturalJoinWithVirtualColumns()
      throws Exception {
    String query = "SET excludeVirtualColumns=false; SELECT * FROM mytable a NATURAL JOIN daysOfWeek b LIMIT 5";
    JsonNode response = postQuery(query);
    assertNotNull(response.get("exceptions").get(0).get("message"), "Should have an error message");
  }

  @Test
  public void testNaturalJoinWithNoVirtualColumns()
      throws Exception {
    String query = "SET excludeVirtualColumns=true; SELECT * FROM mytable NATURAL JOIN daysOfWeek LIMIT 5";
    JsonNode response = postQuery(query);
    assertEquals(response.get("exceptions").get(0), null);
    assertNotNull(response.get("resultTable"), "Should have result table");
  }

  @Test
  public void testStageStatsPipelineBreaker() {
    String query = "select * from mytable "
        + "WHERE DayOfWeek in (select dayid from daysOfWeek)";
    // Pipeline breaker stats are kept by default. Retry in case a sibling test that overrode the default has just
    // finished and the reset has not yet propagated to the server.
    String errorMsg = "Failed to verify presence of pipeline breaker stats after multiple attempts";
    TestUtils.waitForCondition(() -> {
      JsonNode response = postQuery(query);
      assertNotNull(response.get("stageStats"), "Should have stage stats");

      JsonNode receiveNode = response.get("stageStats");
      Assertions.assertThat(receiveNode.get("type").asText()).isEqualTo("MAILBOX_RECEIVE");

      JsonNode sendNode = receiveNode.get("children").get(0);
      Assertions.assertThat(sendNode.get("type").asText()).isEqualTo("MAILBOX_SEND");

      JsonNode mytableLeaf = sendNode.get("children").get(0);
      Assertions.assertThat(mytableLeaf.get("type").asText()).isEqualTo("LEAF");
      Assertions.assertThat(mytableLeaf.get("table").asText()).isEqualTo("mytable");

      if (mytableLeaf.get("children") == null) {
        // Sibling test's reset has not yet propagated. Retry.
        return false;
      }

      JsonNode pipelineReceive = mytableLeaf.get("children").get(0);
      Assertions.assertThat(pipelineReceive.get("type").asText()).isEqualTo("MAILBOX_RECEIVE");

      JsonNode pipelineSend = pipelineReceive.get("children").get(0);
      Assertions.assertThat(pipelineSend.get("type").asText()).isEqualTo("MAILBOX_SEND");

      JsonNode dayOfWeekLeaf = pipelineSend.get("children").get(0);
      Assertions.assertThat(dayOfWeekLeaf.get("type").asText()).isEqualTo("LEAF");
      Assertions.assertThat(dayOfWeekLeaf.get("table").asText()).isEqualTo("daysOfWeek");
      return true;
    }, 100, 10_000L, errorMsg, Duration.ofSeconds(1));
  }

  @Test
  public void testPipelineBreakerKeepsNumGroupsLimitReached() {
    String query = ""
        + "SET numGroupsLimit = 1;"
        + "SELECT * FROM daysOfWeek "
        + "WHERE dayid in ("
        + " SELECT DayOfWeek FROM mytable"
        + " GROUP BY DayOfWeek"
        + ")";

    // Pipeline breaker stats are kept by default. Retry in case a sibling test that overrode the default has just
    // finished and the reset has not yet propagated to the server.
    String errorMsg = "Failed to verify numGroupsLimitReached on a pipeline breaker after multiple attempts";
    TestUtils.waitForCondition(() -> {
      JsonNode response = postQuery(query);
      assertNotNull(response.get("stageStats"), "Should have stage stats");

      JsonNode receiveNode = response.get("stageStats");
      Assertions.assertThat(receiveNode.get("type").asText()).isEqualTo("MAILBOX_RECEIVE");

      JsonNode sendNode = receiveNode.get("children").get(0);
      Assertions.assertThat(sendNode.get("type").asText()).isEqualTo("MAILBOX_SEND");

      JsonNode mytableLeaf = sendNode.get("children").get(0);
      Assertions.assertThat(mytableLeaf.get("type").asText()).isEqualTo("LEAF");
      Assertions.assertThat(mytableLeaf.get("table").asText()).isEqualToIgnoringCase("daysOfWeek");

      if (mytableLeaf.get("children") == null) {
        // Sibling test's reset has not yet propagated. Retry.
        return false;
      }

      JsonNode pipelineReceive = mytableLeaf.get("children").get(0);
      Assertions.assertThat(pipelineReceive.get("type").asText()).isEqualTo("MAILBOX_RECEIVE");

      JsonNode pipelineSend = pipelineReceive.get("children").get(0);
      Assertions.assertThat(pipelineSend.get("type").asText()).isEqualTo("MAILBOX_SEND");

      Assertions.assertThat(response.get("numGroupsLimitReached").asBoolean(false))
          .describedAs("numGroupsLimitReached should be true even when the limit is reached on a pipeline breaker")
          .isEqualTo(true);
      return true;
    }, 100, 10_000L, errorMsg, Duration.ofSeconds(1));
  }

  @Test
  public void testPipelineBreakerWithoutKeepingStats() {
    HelixConfigScope scope =
        new HelixConfigScopeBuilder(HelixConfigScope.ConfigScopeProperty.CLUSTER).forCluster(getHelixClusterName())
            .build();
    try {
      // Pipeline breaker stats are kept by default, so explicitly skip them for this test.
      _helixManager.getConfigAccessor()
          .set(scope, CommonConstants.MultiStageQueryRunner.KEY_OF_SKIP_PIPELINE_BREAKER_STATS, "true");
      // let's try several times to give helix time to propagate the config change
      String errorMsg = "Failed to verify absence of pipeline breaker stats after multiple attempts after 10 attempts";
      TestUtils.waitForCondition(() -> {
        String query = "select * from mytable "
            + "WHERE DayOfWeek in (select dayid from daysOfWeek)";
        JsonNode response = postQuery(query);
        assertNotNull(response.get("stageStats"), "Should have stage stats");

        JsonNode receiveNode = response.get("stageStats");
        Assertions.assertThat(receiveNode.get("type").asText()).isEqualTo("MAILBOX_RECEIVE");

        JsonNode sendNode = receiveNode.get("children").get(0);
        Assertions.assertThat(sendNode.get("type").asText()).isEqualTo("MAILBOX_SEND");

        JsonNode mytableLeaf = sendNode.get("children").get(0);
        Assertions.assertThat(mytableLeaf.get("type").asText()).isEqualTo("LEAF");
        Assertions.assertThat(mytableLeaf.get("table").asText()).isEqualTo("mytable");

        // Once the config change has propagated, there should be no children (pipeline breaker stats) under the leaf
        // node. Return the result instead of asserting so that waitForCondition keeps retrying while the change is
        // still propagating (AssertionError would not be caught and retried).
        return mytableLeaf.get("children") == null;
      }, 100, 10_000L, errorMsg, Duration.ofSeconds(1));
    } finally {
      _helixManager.getConfigAccessor()
          .set(scope, CommonConstants.MultiStageQueryRunner.KEY_OF_SKIP_PIPELINE_BREAKER_STATS, "false");
    }
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    dropOfflineTable(DEFAULT_TABLE_NAME);
    dropOfflineTable(TABLE_NAME_WITH_DATABASE);
    dropOfflineTable(DIM_TABLE);

    stopServer();
    stopBroker();
    stopController();
    stopZk();

    FileUtils.deleteDirectory(_tempDir);
  }
}
