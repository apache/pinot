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
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.client.Connection;
import org.apache.pinot.client.ConnectionFactory;
import org.apache.pinot.client.JsonAsyncHttpPinotClientTransportFactory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.builder.LogicalTableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.apache.pinot.integration.tests.BasicAuthTestUtils.AUTH_HEADER;
import static org.apache.pinot.integration.tests.BasicAuthTestUtils.AUTH_HEADER_USER;
import static org.apache.pinot.integration.tests.BasicAuthTestUtils.AUTH_TOKEN;
import static org.apache.pinot.integration.tests.ClusterIntegrationTestUtils.getBrokerQueryApiUrl;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;


public class RowLevelSecurityIntegrationTest extends BaseClusterIntegrationTest {
  private static final String AUTH_TOKEN_USER_2 = "Basic dXNlcjI6bm90U29TZWNyZXQ";
  public static final Map<String, String> AUTH_HEADER_USER_2 = Map.of("Authorization", AUTH_TOKEN_USER_2);
  private static final String DEFAULT_TABLE_NAME_2 = "mytable2";
  private static final String DEFAULT_TABLE_NAME_3 = "mytable3";
  private static final String LOGICAL_BACKING_TABLE = TableNameBuilder.REALTIME.tableNameWithType(DEFAULT_TABLE_NAME_2);
  private static final String LOGICAL_ROW_FILTER = "AirlineID = 19805";
  private static final String USER_TABLES = String.join(", ", DEFAULT_TABLE_NAME, DEFAULT_TABLE_NAME_2,
      DEFAULT_TABLE_NAME_3, LOGICAL_BACKING_TABLE, DEFAULT_LOGICAL_TABLE_NAME);

  protected List<File> _avroFiles;
  private static final Logger LOGGER = LoggerFactory.getLogger(RowLevelSecurityIntegrationTest.class);

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    properties.put("controller.segment.fetcher.auth.token", AUTH_TOKEN);
    properties.put("controller.admin.access.control.factory.class",
        "org.apache.pinot.controller.api.access.BasicAuthAccessControlFactory");
    properties.put("controller.admin.access.control.principals", "admin, user, user2");
    properties.put("controller.admin.access.control.principals.admin.password", "verysecret");
    properties.put("controller.admin.access.control.principals.user.password", "secret");
    properties.put("controller.admin.access.control.principals.user2.password", "notSoSecret");
    properties.put("controller.admin.access.control.principals.user.tables", USER_TABLES);
    properties.put("controller.admin.access.control.principals.user.permissions", "read");
    properties.put("controller.admin.access.control.principals.user2.tables", "mytable, mytable2, mytable3");
    properties.put("controller.admin.access.control.principals.user2.permissions", "read");
  }

  @Override
  protected void overrideBrokerConf(PinotConfiguration brokerConf) {
    brokerConf.setProperty("pinot.broker.enable.row.column.level.auth", "true");
    brokerConf.setProperty("pinot.broker.access.control.class",
        "org.apache.pinot.broker.broker.BasicAuthAccessControlFactory");
    brokerConf.setProperty("pinot.broker.access.control.principals", "admin, user, user2");
    brokerConf.setProperty("pinot.broker.access.control.principals.admin.password", "verysecret");
    brokerConf.setProperty("pinot.broker.access.control.principals.user.password", "secret");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.password", "notSoSecret");
    brokerConf.setProperty("pinot.broker.access.control.principals.user.tables", USER_TABLES);
    brokerConf.setProperty("pinot.broker.access.control.principals.user.permissions", "read");
    brokerConf.setProperty("pinot.broker.access.control.principals.user.mytable.rls", "AirlineID='19805'");
    brokerConf.setProperty("pinot.broker.access.control.principals.user." + DEFAULT_LOGICAL_TABLE_NAME + ".rls",
        LOGICAL_ROW_FILTER);
    brokerConf.setProperty("pinot.broker.access.control.principals.user.mytable3.rls",
        "AirlineID='20409' OR AirTime>'300', DestStateName='Florida'");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.tables", "mytable, mytable2, mytable3");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.permissions", "read");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.mytable.rls",
        "AirlineID='19805', DestStateName='California'");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.mytable2.rls",
        "AirlineID='20409', DestStateName='Florida'");
    brokerConf.setProperty("pinot.broker.access.control.principals.user2.mytable3.rls",
        "AirlineID='20409' OR DestStateName='California', DestStateName='Florida'");
  }

  @Override
  protected void overrideServerConf(PinotConfiguration serverConf) {
    serverConf.setProperty("pinot.server.segment.fetcher.auth.token", AUTH_TOKEN);
    serverConf.setProperty("pinot.server.segment.uploader.auth.token", AUTH_TOKEN);
    serverConf.setProperty("pinot.server.instance.auth.token", AUTH_TOKEN);
  }

  @Override
  protected Map<String, String> getAdminClientHeaders() {
    return AUTH_HEADER;
  }

  @Override
  protected Connection getPinotConnection() {
    if (_pinotConnection == null) {
      JsonAsyncHttpPinotClientTransportFactory factory = new JsonAsyncHttpPinotClientTransportFactory();
      factory.setHeaders(AUTH_HEADER);

      _pinotConnection =
          ConnectionFactory.fromZookeeper(getZkUrl() + "/" + getHelixClusterName(), factory.buildTransport());
    }
    return _pinotConnection;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);
    startZk();
    startController();
    startBroker();
    startServer();

    startKafka();
    _avroFiles = unpackAvroData(_tempDir);
    pushAvroIntoKafka(_avroFiles);

    // Set up a table for testing different principals.
    setupTable(DEFAULT_TABLE_NAME);
    setupTable(DEFAULT_TABLE_NAME_2);
    setupTable(DEFAULT_TABLE_NAME_3);

    Schema logicalSchema = createSchema();
    logicalSchema.setSchemaName(DEFAULT_LOGICAL_TABLE_NAME);
    addSchema(logicalSchema);
    LogicalTableConfig logicalTable = new LogicalTableConfigBuilder().setTableName(DEFAULT_LOGICAL_TABLE_NAME)
        .setBrokerTenant(getBrokerTenant()).setRefRealtimeTableName(LOGICAL_BACKING_TABLE)
        .setPhysicalTableConfigMap(Map.of(LOGICAL_BACKING_TABLE, new PhysicalTableConfig())).build();
    getOrCreateAdminClient().getLogicalTableClient().createLogicalTable(logicalTable.toSingleLineJsonString());
    waitForAllDocsLoaded(DEFAULT_LOGICAL_TABLE_NAME, 60_000L);
  }

  private void setupTable(String tableName)
      throws Exception {
    Schema schema = createSchema();
    schema.setSchemaName(tableName);
    addSchema(schema);

    TableConfig tableConfig = createRealtimeTableConfig(_avroFiles.get(0));
    tableConfig.setTableName(tableName);
    tableConfig.getValidationConfig().setRetentionTimeUnit("DAYS");
    tableConfig.getValidationConfig().setRetentionTimeValue("100000");
    addTableConfig(tableConfig);

    waitForAllDocsLoaded(tableName, 600_000L);
  }

  @AfterClass
  public void tearDown()
      throws IOException {
    LOGGER.info("Tearing down...");
    dropLogicalTable(DEFAULT_LOGICAL_TABLE_NAME);
    dropRealtimeTable(getTableName());
    stopServer();
    stopBroker();
    stopController();
    stopKafka();
    stopZk();
    FileUtils.deleteDirectory(_tempDir);
  }

  @Test
  public void testRowFiltersForSingleStageQuery()
      throws Exception {
    setUseMultiStageQueryEngine(false);
    String query = String.format("select count(*) from %s", DEFAULT_TABLE_NAME);
    String queryWithFiltersForUser1 = "select count(*)from mytable where AirlineID=19805";
    String queryWithFiltersForUser2 =
        "select count(*)from mytable where AirlineID=19805 and DestStateName='California'";

    // compare admin response with that of user
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser1, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER)));
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser2, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER_2)));
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testLogicalNameRowFilter(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    JsonNode expected = queryBroker(
        "SELECT COUNT(*) FROM " + DEFAULT_TABLE_NAME_2 + " WHERE " + LOGICAL_ROW_FILTER, AUTH_HEADER);
    JsonNode actual = queryBroker("SELECT COUNT(*) FROM " + DEFAULT_LOGICAL_TABLE_NAME, AUTH_HEADER_USER);

    assertTrue(expected.get("exceptions").isEmpty(), expected.toString());
    assertTrue(actual.get("exceptions").isEmpty(), actual.toString());
    long expectedCount = expected.get("resultTable").get("rows").get(0).get(0).asLong();
    assertTrue(expectedCount > 0 && expectedCount < getCountStarResult(), "Unexpected filtered count " + expectedCount);
    assertTrue(compareRows(expected, actual));
  }

  @Test
  public void testRowFiltersForSingleTableWithMultiStageQuery()
      throws Exception {
    setUseMultiStageQueryEngine(true);
    String query = "select count(*), avg(ActualElapsedTime) from mytable WHERE ActualElapsedTime > "
        + "(select avg(ActualElapsedTime) as avg_profit from mytable)";
    String queryWithFiltersForUser1 = "select count(*), avg(ActualElapsedTime) "
        + "from mytable "
        + "WHERE ActualElapsedTime > ("
        + "    select avg(ActualElapsedTime) as avg_profit "
        + "    from mytable "
        + "    where AirlineID = '19805' "
        + "  ) "
        + "  and AirlineID = '19805'";

    String queryWithFiltersForUser2 = "select count(*), avg(ActualElapsedTime) "
        + "from mytable "
        + "WHERE ActualElapsedTime > ("
        + "    select avg(ActualElapsedTime) as avg_profit "
        + "    from mytable "
        + "    where AirlineID = '19805' "
        + "      and DestStateName = 'California'"
        + "  ) "
        + "  and AirlineID = '19805'"
        + "  and DestStateName = 'California'";

    // compare admin response with that of user
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser1, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER)));
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser2, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER_2)));
  }

  @Test
  public void testRowFiltersForTwoTablesWithMultiStageQuery()
      throws Exception {
    setUseMultiStageQueryEngine(true);
    String query = "select count(*), avg(ActualElapsedTime) from mytable WHERE ActualElapsedTime > 0.1 * ABS("
        + "(select avg(ActualElapsedTime) as avg_profit from mytable2))";
    String queryWithFiltersForUser1 = "select count(*), avg(ActualElapsedTime) "
        + "from mytable "
        + "WHERE ActualElapsedTime > 0.1 * ABS(("
        + "    select avg(ActualElapsedTime) as avg_profit "
        + "    from mytable2 "
        + "  )) "
        + "  and AirlineID = '19805'";
    String queryWithFiltersForUser2 = "SELECT COUNT(*), AVG(ActualElapsedTime)"
        + "    FROM mytable "
        + "    WHERE ActualElapsedTime > 0.1 * ABS(("
        + "            SELECT AVG(ActualElapsedTime) AS avg_profit"
        + "        FROM mytable2"
        + "        WHERE AirlineID = '20409'"
        + "        AND DestStateName = 'Florida'"
        + "    ))"
        + "    AND DestStateName = 'California'"
        + "    AND AirlineID='19805'";

    // compare admin response with that of user
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser1, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER)));
    assertTrue(compareRows(queryBroker(queryWithFiltersForUser2, AUTH_HEADER), queryBroker(query, AUTH_HEADER_USER_2)));
  }

  @Test
  public void testRowFiltersForTwoTablesWithComplexExpressions()
      throws Exception {

    // Test for single-stage
    setUseMultiStageQueryEngine(false);

    String singleStageQuery =
        String.format("select AVG(CRSDepTime) as avg_dep_time, count(*) from %s", DEFAULT_TABLE_NAME_3);

    String queryWithFiltersForUser1 =
        "select AVG(CRSDepTime) as avg_dep_time, count(*)  from mytable3 where (AirlineID='20409' OR AirTime>'300') "
            + "AND "
            + "(DestStateName='Florida')";

    assertTrue(compareRows(queryBroker(queryWithFiltersForUser1, AUTH_HEADER),
        queryBroker(singleStageQuery, AUTH_HEADER_USER)));

    // Test for multi-stage
    setUseMultiStageQueryEngine(true);
    String multiStageQuery = "select count(*), avg(ActualElapsedTime) from mytable WHERE ActualElapsedTime > 0.1 * ABS("
        + "(select avg(ActualElapsedTime) as avg_profit from mytable3))";
    String queryWithFiltersForUser2 = "SELECT COUNT(*), AVG(ActualElapsedTime)"
        + "    FROM mytable "
        + "    WHERE ActualElapsedTime > 0.1 * ABS(("
        + "            SELECT AVG(ActualElapsedTime) AS avg_profit"
        + "        FROM mytable3"
        + "        WHERE (AirlineID = '20409'"
        + "               OR DestStateName = 'California')"
        + "        AND DestStateName = 'Florida'"
        + "    ))"
        + "    AND DestStateName = 'California'"
        + "    AND AirlineID='19805'";

    // compare admin response with that of user

    assertTrue(compareRows(queryBroker(queryWithFiltersForUser2, AUTH_HEADER),
        queryBroker(multiStageQuery, AUTH_HEADER_USER_2)));
  }

  /// The row filters are added to the WHERE clause of the queried table, which no cross-table function reads through:
  /// the server resolves IN_PARTITIONED_SUBQUERY by running the quoted subquery on the segments of the table, where
  /// the filters do not reach it, so the subquery below would see the rows of every other airline. The broker rejects
  /// every cross-table function for a principal with row filters, IN_SUBQUERY included although its nested request
  /// is filtered on its own.
  @Test
  public void testCrossTableFunctionsRejectedForPrincipalWithRowFilters()
      throws Exception {
    setUseMultiStageQueryEngine(false);
    long numRows = queryBroker("SELECT COUNT(*) FROM mytable", AUTH_HEADER).get("resultTable").get("rows").get(0)
        .get(0).asLong();
    for (String function : new String[]{"IN_PARTITIONED_SUBQUERY", "IN_SUBQUERY"}) {
      String query = "SELECT COUNT(*) FROM mytable WHERE " + function + "(AirlineID - AirlineID, "
          + "'SELECT ID_SET(AirlineID - AirlineID) FROM mytable WHERE AirlineID <> 19805') = 1";

      // A principal without row filters keeps the function
      JsonNode adminResponse = queryBroker(query, AUTH_HEADER);
      assertFalse(adminResponse.get("rlsFiltersApplied").asBoolean(), function);
      assertEquals(adminResponse.get("resultTable").get("rows").get(0).get(0).asLong(), numRows, function);

      // A principal with row filters is rejected
      try {
        JsonNode response = queryBroker(query, AUTH_HEADER_USER);
        fail("Expected " + function + " to be rejected, got: " + response);
      } catch (IOException e) {
        assertTrue(e.getMessage().contains("Cross-table functions are not allowed"), e.getMessage());
      }
    }
  }

  /// The user filter must not run on the rows that the RLS filter hides. `CAST(REPLACE(Carrier, 'AA', '1') AS INT)`
  /// is 1 on the rows of `AirlineID = 19805` (carrier AA) and throws on every other row. The user stats must not show
  /// the layout of the whole table.
  @Test(dataProvider = "useBothQueryEngines")
  public void testUserFilterDoesNotRunOnHiddenRows(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String adminQuery = "select count(*) from mytable where AirlineID = 19805";
    String userQuery = "select count(*) from mytable where CAST(REPLACE(Carrier, 'AA', '1') AS INT) = 1";

    JsonNode adminResponse = queryBroker(adminQuery, AUTH_HEADER);
    JsonNode userResponse = queryBroker(userQuery, AUTH_HEADER_USER);

    assertTrue(userResponse.get("exceptions").isEmpty(), userResponse.get("exceptions").toString());
    assertTrue(adminResponse.get("resultTable").get("rows").get(0).get(0).asLong() > 0);
    assertTrue(compareRows(adminResponse, userResponse));

    assertTrue(adminResponse.get("totalDocs").asLong() > 0);
    assertTrue(adminResponse.get("numSegmentsQueried").asLong() > 0);
    List<String> tableLayoutStats = List.of("totalDocs", "numSegmentsQueried", "numSegmentsProcessed",
        "numSegmentsMatched", "numConsumingSegmentsQueried", "numSegmentsPrunedByServer");
    for (String stat : tableLayoutStats) {
      assertEquals(userResponse.get(stat).asLong(), 0L, stat + " must be hidden: " + userResponse);
    }

    // The multi-stage engine also returns the stats of each stage. The leaf stage reads the stats from the
    // server, which leaves them out under RLS.
    if (useMultiStageQueryEngine) {
      assertTrue(containsField(adminResponse.get("stageStats"), "totalDocs"), adminResponse.toString());
      for (String stat : tableLayoutStats) {
        assertFalse(containsField(userResponse.get("stageStats"), stat),
            stat + " must be hidden in the stage stats: " + userResponse.get("stageStats"));
      }
    }
  }

  /// A function that fails on a row reports the row: `fromDateTime` quotes the text it could not parse, here the
  /// `DestStateName` of the row. The query fails on a row the principal may see, so the message would quote a visible
  /// value; the broker withholds it anyway, because it cannot tell which values a message quotes.
  @Test(dataProvider = "useBothQueryEngines")
  public void testErrorMessagesCarryNoRowValuesForPrincipalWithRowFilters(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String query =
        "SELECT fromDateTime(DestStateName, 'yyyy') FROM mytable WHERE DestStateName = 'California' LIMIT 1";

    // Without row filters the message quotes the row. The query holds the value in single quotes, so the
    // double-quoted form can only come from the error.
    JsonNode adminResponse = queryBroker(query, AUTH_HEADER);
    assertFalse(adminResponse.get("rlsFiltersApplied").asBoolean());
    JsonNode adminError = firstError(adminResponse);
    assertTrue(adminError.get("message").asText().contains("\"California\""), adminError.toString());

    JsonNode userResponse = queryBroker(query, AUTH_HEADER_USER);
    assertTrue(userResponse.get("rlsFiltersApplied").asBoolean(), userResponse.toString());
    JsonNode userError = firstError(userResponse);
    assertEquals(userError.get("errorCode").asInt(), adminError.get("errorCode").asInt(), userResponse.toString());
    String message = userError.get("message").asText();
    assertFalse(message.contains("California"), message);
    assertTrue(message.endsWith(": error details are withheld because row-level security applies to this query. An "
        + "administrator can find them in the broker log under request id " + userResponse.get("requestId").asText()
        + "."), message);
  }

  private static JsonNode firstError(JsonNode response) {
    JsonNode exceptions = response.get("exceptions");
    assertTrue(exceptions != null && !exceptions.isEmpty(), "Expected the query to fail, got " + response);
    return exceptions.get(0);
  }

  /// Returns whether the JSON tree holds a field with the given name at any depth.
  private static boolean containsField(JsonNode node, String fieldName) {
    if (node == null) {
      return false;
    }
    if (node.has(fieldName)) {
      return true;
    }
    for (JsonNode child : node) {
      if (containsField(child, fieldName)) {
        return true;
      }
    }
    return false;
  }

  private JsonNode queryBroker(String query, Map<String, String> headers)
      throws Exception {
    JsonNode response =
        postQuery(query, getBrokerQueryApiUrl(getBrokerBaseApiUrl(), useMultiStageQueryEngine()), headers,
            getExtraQueryProperties());
    return response;
  }

  private boolean compareRows(JsonNode adminQueryResponse, JsonNode userQueryResponse) {
    // No filters should get applied for admin response
    assertFalse(adminQueryResponse.get("rlsFiltersApplied").asBoolean());
    // Filters are always applied in case of users
    assertTrue(userQueryResponse.get("rlsFiltersApplied").asBoolean());

    JsonNode responseRow = userQueryResponse.get("resultTable").get("rows").get(0);
    JsonNode expectedRow = adminQueryResponse.get("resultTable").get("rows").get(0);

    // Compare each column
    for (int i = 0; i < responseRow.size(); i++) {
      JsonNode responseValue = responseRow.get(i);
      JsonNode expectedValue = expectedRow.get(i);

      if (responseValue.isNumber() && expectedValue.isNumber()) {
        // For numeric values, use appropriate comparison
        if (responseValue.isIntegralNumber() && expectedValue.isIntegralNumber()) {
          // Integer comparison
          if (responseValue.asLong() != expectedValue.asLong()) {
            return false;
          }
        } else {
          // Floating point comparison with delta
          double delta = Math.abs(responseValue.asDouble() - expectedValue.asDouble());
          if (delta > 0.001) {
            return false;
          }
        }
      }
    }
    return true;
  }
}
