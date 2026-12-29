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
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.pinot.broker.broker.helix.BaseBrokerStarter;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.integration.tests.SharedHybridClusterIntegrationTestSuite.HybridScenarioLease;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.intellij.lang.annotations.Language;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.fail;


public class HybridClusterIntegrationTest extends SharedHybridClusterIntegrationTestSuite {
  private HybridScenarioLease _canonicalScenario;

  @BeforeClass(alwaysRun = true)
  public void setUp()
      throws Throwable {
    _canonicalScenario = newScenario(getTableName(), getClass().getSimpleName());
    Throwable primaryFailure = null;
    try {
      Schema schema = setUpStandardScenario(_canonicalScenario, null, DEFAULT_HYBRID_COUNT);
      initializeCanonicalQueryState(getSharedAvroFiles(), schema);
    } catch (Throwable t) {
      primaryFailure = t;
      throw t;
    } finally {
      if (primaryFailure != null) {
        Throwable cleanupFailure = releaseCanonicalQueryState(null);
        try {
          closeScenario(_canonicalScenario, null);
        } catch (Throwable t) {
          cleanupFailure = appendCleanupFailure(cleanupFailure, t);
        } finally {
          _canonicalScenario = null;
        }
        if (cleanupFailure != null) {
          primaryFailure.addSuppressed(cleanupFailure);
        }
      }
    }
  }

  @AfterClass(alwaysRun = true)
  public void tearDown()
      throws Throwable {
    Throwable cleanupFailure = releaseCanonicalQueryState(null);
    if (_canonicalScenario != null) {
      try {
        closeScenario(_canonicalScenario, null);
      } catch (Throwable t) {
        cleanupFailure = appendCleanupFailure(cleanupFailure, t);
      } finally {
        _canonicalScenario = null;
      }
    }
    if (cleanupFailure != null) {
      throw cleanupFailure;
    }
  }

  @Test
  public void testUpdateBrokerResource()
      throws Exception {
    // Add a new broker to the cluster
    BaseBrokerStarter brokerStarter = startTrackedBroker(1);

    // Check if broker is added to all the tables in broker resource
    String clusterName = getHelixClusterName();
    String brokerId = brokerStarter.getInstanceId();
    IdealState brokerResourceIdealState =
        _helixAdmin.getResourceIdealState(clusterName, CommonConstants.Helix.BROKER_RESOURCE_INSTANCE);
    for (Map<String, String> brokerAssignment : brokerResourceIdealState.getRecord().getMapFields().values()) {
      assertEquals(brokerAssignment.get(brokerId), CommonConstants.Helix.StateModel.BrokerResourceStateModel.ONLINE);
    }
    TestUtils.waitForCondition(aVoid -> {
      ExternalView brokerResourceExternalView =
          _helixAdmin.getResourceExternalView(clusterName, CommonConstants.Helix.BROKER_RESOURCE_INSTANCE);
      for (Map<String, String> brokerAssignment : brokerResourceExternalView.getRecord().getMapFields().values()) {
        if (!brokerAssignment.containsKey(brokerId)) {
          return false;
        }
      }
      return true;
    }, 60_000L, "Failed to find broker in broker resource ExternalView");

    // Stop the broker
    stopTrackedBrokerProcess();

    // Dropping the broker should fail because it is still in the broker resource
    try {
      getOrCreateAdminClient().getInstanceClient().dropInstance(brokerId);
      fail("Dropping instance should fail because it is still in the broker resource");
    } catch (Exception e) {
      // Expected
    }

    // Untag the broker and update the broker resource so that it is removed from the broker resource
    getOrCreateAdminClient().getInstanceClient().updateInstanceTags(brokerId, List.of(), true);

    // Check if broker is removed from all the tables in broker resource
    brokerResourceIdealState =
        _helixAdmin.getResourceIdealState(clusterName, CommonConstants.Helix.BROKER_RESOURCE_INSTANCE);
    for (Map<String, String> brokerAssignment : brokerResourceIdealState.getRecord().getMapFields().values()) {
      assertFalse(brokerAssignment.containsKey(brokerId));
    }
    TestUtils.waitForCondition(aVoid -> {
      ExternalView brokerResourceExternalView =
          _helixAdmin.getResourceExternalView(clusterName, CommonConstants.Helix.BROKER_RESOURCE_INSTANCE);
      for (Map<String, String> brokerAssignment : brokerResourceExternalView.getRecord().getMapFields().values()) {
        if (brokerAssignment.containsKey(brokerId)) {
          return false;
        }
      }
      return true;
    }, 60_000L, "Failed to remove broker from broker resource ExternalView");

    // Dropping the broker should succeed now
    removeTrackedBrokerFromCluster();

    // Check if broker is dropped from the cluster
    assertFalse(_helixAdmin.getInstancesInCluster(clusterName).contains(brokerId));
  }

  @Test
  public void testSegmentMetadataApi()
      throws Exception {
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(getTableName());
    {
      String jsonOutputStr = getOrCreateAdminClient().getSegmentClient()
          .getSegmentsMetadata(getTableName(), null, null, TableType.OFFLINE.toString());
      JsonNode tableSegmentsMetadata = JsonUtils.stringToJsonNode(jsonOutputStr);
      Assert.assertEquals(tableSegmentsMetadata.size(), 8);

      JsonNode segmentMetadataFromAllEndpoint = tableSegmentsMetadata.elements().next();
      String segmentName = segmentMetadataFromAllEndpoint.get("segmentName").asText();
      Map<String, Object> segmentMetadataFromDirectEndpoint = getOrCreateAdminClient().getSegmentClient()
          .getSegmentMetadata(offlineTableName, segmentName, null);
      Assert.assertEquals(segmentMetadataFromAllEndpoint.get("totalDocs"),
          JsonUtils.objectToJsonNode(segmentMetadataFromDirectEndpoint).get("segment.total.docs"));
    }
    // get list of segment names to pass in query params for following tests
    List<String> segments = getSegmentNames(getTableName(), TableType.OFFLINE.toString());
    // with null column params
    {
      String jsonOutputStr = getOrCreateAdminClient().getSegmentClient()
          .getSegmentsMetadata(getTableName(), null, segments, TableType.OFFLINE.toString());
      JsonNode tableSegmentsMetadata = JsonUtils.stringToJsonNode(jsonOutputStr);
      Assert.assertEquals(tableSegmentsMetadata.size(), segments.size());
      JsonNode segmentMetadataFromAllEndpoint = tableSegmentsMetadata.elements().next();
      String segmentName = segmentMetadataFromAllEndpoint.get("segmentName").asText();
      Map<String, Object> segmentMetadataFromDirectEndpoint = getOrCreateAdminClient().getSegmentClient()
          .getSegmentMetadata(offlineTableName, segmentName, null);
      Assert.assertEquals(segmentMetadataFromAllEndpoint.get("totalDocs"),
          JsonUtils.objectToJsonNode(segmentMetadataFromDirectEndpoint).get("segment.total.docs"));
      Assert.assertEquals(tableSegmentsMetadata.get(segments.get(0)).get("columns").size(), 0);
    }
    // with * column param
    {
      String jsonOutputStr = getOrCreateAdminClient().getSegmentClient()
          .getSegmentsMetadata(getTableName(), List.of("*"), segments, TableType.OFFLINE.toString());
      JsonNode tableSegmentsMetadata = JsonUtils.stringToJsonNode(jsonOutputStr);
      Assert.assertEquals(tableSegmentsMetadata.size(), segments.size());
      JsonNode segmentMetadataFromAllEndpoint = tableSegmentsMetadata.elements().next();
      String segmentName = segmentMetadataFromAllEndpoint.get("segmentName").asText();
      Map<String, Object> segmentMetadataFromDirectEndpoint = getOrCreateAdminClient().getSegmentClient()
          .getSegmentMetadata(offlineTableName, segmentName, null);
      Assert.assertEquals(segmentMetadataFromAllEndpoint.get("totalDocs"),
          JsonUtils.objectToJsonNode(segmentMetadataFromDirectEndpoint).get("segment.total.docs"));
      Assert.assertEquals(tableSegmentsMetadata.get(segments.get(0)).get("columns").size(), 79);
    }
    // with specified column params
    {
      List<String> columns = List.of("Carrier", "FlightNum", "TailNum");
      String jsonOutputStr = getOrCreateAdminClient().getSegmentClient()
          .getSegmentsMetadata(getTableName(), columns, segments, TableType.OFFLINE.toString());
      JsonNode tableSegmentsMetadata = JsonUtils.stringToJsonNode(jsonOutputStr);
      Assert.assertEquals(tableSegmentsMetadata.size(), segments.size());
      JsonNode segmentMetadataFromAllEndpoint = tableSegmentsMetadata.elements().next();
      String segmentName = segmentMetadataFromAllEndpoint.get("segmentName").asText();
      Map<String, Object> segmentMetadataFromDirectEndpoint = getOrCreateAdminClient().getSegmentClient()
          .getSegmentMetadata(offlineTableName, segmentName, null);
      Assert.assertEquals(segmentMetadataFromAllEndpoint.get("totalDocs"),
          JsonUtils.objectToJsonNode(segmentMetadataFromDirectEndpoint).get("segment.total.docs"));
      Assert.assertEquals(tableSegmentsMetadata.get(segments.get(0)).get("columns").size(), columns.size());
    }
  }

  @Test
  public void testSegmentListApi()
      throws Exception {
    List<String> offlineSegments =
        getOrCreateAdminClient().getSegmentClient().listSegments(getTableName(), TableType.OFFLINE.toString(), false);
    Assert.assertEquals(offlineSegments.size(), 8);

    List<String> realtimeSegments =
        getOrCreateAdminClient().getSegmentClient().listSegments(getTableName(), TableType.REALTIME.toString(), false);
    Assert.assertEquals(realtimeSegments.size(), 24);

    Assert.assertEquals(offlineSegments.size(), 8);
    Assert.assertEquals(realtimeSegments.size(), 24);
  }

  // NOTE: Reload consuming segment will force commit it, so run this test after segment list api test
  @Test(dependsOnMethods = "testSegmentListApi")
  public void testReload()
      throws Exception {
    markCanonicalSchemaMutation();
    super.testReload(true);
    clearCanonicalSchemaMutation();
  }

  @Test
  public void testBrokerDebugOutput()
      throws Exception {
    String tableName = getTableName();
    Assert.assertNotNull(getDebugInfo("debug/timeBoundary/" + tableName));
    Assert.assertNotNull(getDebugInfo("debug/timeBoundary/" + TableNameBuilder.OFFLINE.tableNameWithType(tableName)));
    Assert.assertNotNull(getDebugInfo("debug/timeBoundary/" + TableNameBuilder.REALTIME.tableNameWithType(tableName)));
    Assert.assertNotNull(getDebugInfo("debug/routingTable/" + tableName));
    Assert.assertNotNull(getDebugInfo("debug/routingTable/" + TableNameBuilder.OFFLINE.tableNameWithType(tableName)));
    Assert.assertNotNull(getDebugInfo("debug/routingTable/" + TableNameBuilder.REALTIME.tableNameWithType(tableName)));
  }

  @Test
  public void testBrokerDebugRoutingTableSQL()
      throws Exception {
    String tableName = getTableName();
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(tableName);
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(tableName);
    String encodedSQL;
    encodedSQL = URIUtils.encode("select * from " + realtimeTableName);
    Assert.assertNotNull(getDebugInfo("debug/routingTable/sql?query=" + encodedSQL));
    encodedSQL = URIUtils.encode("select * from " + offlineTableName);
    Assert.assertNotNull(getDebugInfo("debug/routingTable/sql?query=" + encodedSQL));
  }

  @Test
  public void testQueryTracing()
      throws Exception {
    JsonNode jsonNode = postQuery("SET trace = true; SELECT COUNT(*) FROM " + getTableName());
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(0).get(0).asLong(), getCountStarResult());
    Assert.assertTrue(jsonNode.get("exceptions").isEmpty());
    JsonNode traceInfo = jsonNode.get("traceInfo");
    Assert.assertEquals(traceInfo.size(), 2);
    Assert.assertTrue(traceInfo.has("localhost_O"));
    Assert.assertTrue(traceInfo.has("localhost_R"));
  }

  @Test
  public void testQueryTracingWithLiteral()
      throws Exception {
    JsonNode jsonNode =
        postQuery("SET trace = true; SELECT 1, \'test\', ArrDelay FROM " + getTableName() + " LIMIT 10");
    long countStarResult = 10;
    Assert.assertEquals(jsonNode.get("resultTable").get("rows").size(), 10);
    for (int rowId = 0; rowId < 10; rowId++) {
      Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(rowId).get(0).asLong(), 1);
      Assert.assertEquals(jsonNode.get("resultTable").get("rows").get(rowId).get(1).asText(), "test");
    }
    Assert.assertTrue(jsonNode.get("exceptions").isEmpty());
    JsonNode traceInfo = jsonNode.get("traceInfo");
    Assert.assertEquals(traceInfo.size(), 2);
    Assert.assertTrue(traceInfo.has("localhost_O"));
    Assert.assertTrue(traceInfo.has("localhost_R"));
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testDropResults(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    final String query = String.format("SELECT * FROM %s limit 10", getTableName());
    final String resultTag = "resultTable";

    // dropResults=true - resultTable must not be in the response
    JsonNode jsonNode = postQueryWithOptions(query, "dropResults=true");
    Assert.assertFalse(jsonNode.has(resultTag));

    // dropResults=TrUE (case insensitive match) - resultTable must not be in the response
    Assert.assertFalse(postQueryWithOptions(query, "dropResults=TrUE").has(resultTag));

    // dropResults=truee - (anything other than true, is taken as false) - resultTable must be in the response
    Assert.assertTrue(postQueryWithOptions(query, "dropResults=truee").has(resultTag));
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testExplainDropResults(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String resultTag = "resultTable";
    String query = String.format("EXPLAIN PLAN FOR SELECT * FROM %s limit 10", getTableName());

    // dropResults=true - resultTable must be in the response (it is a query plan)
    JsonNode jsonNode = postQueryWithOptions(query, "dropResults=true");
    Assert.assertTrue(jsonNode.has(resultTag));
    query = String.format("EXPLAIN PLAN WITHOUT IMPLEMENTATION FOR SELECT * FROM %s limit 10", getTableName());

    // dropResults=true - resultTable must be in the response (it is a query plan)
    jsonNode = postQueryWithOptions(query, "dropResults=true");
    Assert.assertTrue(jsonNode.has(resultTag));

    query = String.format("EXPLAIN IMPLEMENTATION PLAN FOR SELECT * FROM %s limit 10", getTableName());

    // dropResults=true - resultTable must be in the response (it is a query plan)
    jsonNode = postQueryWithOptions(query, "dropResults=true");
    Assert.assertTrue(jsonNode.has(resultTag));

    query = String.format("EXPLAIN PLAN FOR SELECT 1 + 1 FROM %s limit 10", getTableName());

    // dropResults=true - resultTable must be in the response (it is a query plan)
    jsonNode = postQueryWithOptions(query, "dropResults=true");
    Assert.assertTrue(jsonNode.has(resultTag));
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testGroovyInTextFilterNeedsBothTablesOptIn(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    String aggregation = "SELECT DISTINCT_COUNT_THETA_SKETCH(FlightNum, '', "
        + "'GROOVY(''{\"returnType\":\"INT\",\"isSingleValue\":true}'', ''6 * 7'') = 42', '$1') FROM ";
    String hybridQuery = aggregation + getTableName();
    String offlineQuery = aggregation + TableNameBuilder.OFFLINE.tableNameWithType(getTableName());
    String realtimeQuery = aggregation + TableNameBuilder.REALTIME.tableNameWithType(getTableName());
    String expectedRows = postQuery("SELECT DISTINCT_COUNT_THETA_SKETCH(FlightNum) FROM " + getTableName())
        .get("resultTable").get("rows").toString();
    // Both tables allow Groovy in this cluster
    assertEquals(postQuery(hybridQuery).get("resultTable").get("rows").toString(), expectedRows);

    TableConfig realtimeTableConfig = getRealtimeTableConfig();
    QueryConfig queryConfig = realtimeTableConfig.getQueryConfig();
    try {
      updateQueryConfig(realtimeTableConfig, null);
      TestUtils.waitForCondition(() -> isRefusedWithoutRows(postQuery(realtimeQuery)), 100L, 60_000L,
          "Realtime table config change did not refuse Groovy in the text filter", null);
      assertNoError(postQuery(offlineQuery));
      TestUtils.waitForCondition(() -> isRefusedWithoutRows(postQuery(hybridQuery)), 100L, 60_000L,
          "Hybrid query was not refused although only the offline table allows Groovy", null);
    } finally {
      updateQueryConfig(realtimeTableConfig, queryConfig);
    }
    TestUtils.waitForCondition(() -> postQuery(hybridQuery).get("exceptions").isEmpty(), 100L, 60_000L,
        "Hybrid query kept failing after both tables allowed Groovy", null);
    assertEquals(postQuery(hybridQuery).get("resultTable").get("rows").toString(), expectedRows);
  }

  @Test
  public void testGroovyInTextFilterWithOverrideOnOneTable()
      throws Exception {
    String groovySketch = "DISTINCT_COUNT_THETA_SKETCH(FlightNum, '', "
        + "'GROOVY(''{\"returnType\":\"INT\",\"isSingleValue\":true}'', ''6 * 7'') = 42', '$1')";
    String emptySketch = "DISTINCT_COUNT_THETA_SKETCH(FlightNum, '', 'FlightNum < 0', '$1')";
    String query = "SELECT " + groovySketch + " FROM ";
    String hybridQuery = query + getTableName();
    String offlineQuery = query + TableNameBuilder.OFFLINE.tableNameWithType(getTableName());
    String realtimeQuery = query + TableNameBuilder.REALTIME.tableNameWithType(getTableName());

    TableConfig offlineTableConfig = getOfflineTableConfig();
    TableConfig realtimeTableConfig = getRealtimeTableConfig();
    QueryConfig offlineQueryConfig = offlineTableConfig.getQueryConfig();
    QueryConfig realtimeQueryConfig = realtimeTableConfig.getQueryConfig();
    try {
      updateQueryConfig(realtimeTableConfig, null);
      updateQueryConfig(offlineTableConfig,
          new QueryConfig(null, null, null, Map.of(groovySketch, emptySketch), null, null));
      TestUtils.waitForCondition(() -> isRefusedWithoutRows(postQuery(realtimeQuery)), 100L, 60_000L,
          "Realtime table config change did not refuse Groovy in the text filter", null);
      TestUtils.waitForCondition(() -> {
        JsonNode response = postQuery(offlineQuery);
        return response.get("exceptions").isEmpty()
            && response.get("resultTable").get("rows").get(0).get(0).asLong() == 0;
      }, 100L, 60_000L, "Offline table config change did not replace the text filter", null);
      // Neither table allows Groovy, and only the offline table replaces the text filter
      TestUtils.waitForCondition(() -> isRefusedWithoutRows(postQuery(hybridQuery)), 100L, 60_000L,
          "Hybrid query was not refused although the realtime table does not allow Groovy", null);
    } finally {
      try {
        updateQueryConfig(offlineTableConfig, offlineQueryConfig);
      } finally {
        updateQueryConfig(realtimeTableConfig, realtimeQueryConfig);
      }
    }
    TestUtils.waitForCondition(() -> postQuery(hybridQuery).get("exceptions").isEmpty(), 100L, 60_000L,
        "Hybrid query kept failing after both tables allowed Groovy", null);
  }

  private static boolean isRefusedWithoutRows(JsonNode response) {
    JsonNode exceptions = response.get("exceptions");
    return exceptions.size() == 1
        && exceptions.get(0).get("errorCode").asInt() == QueryErrorCode.QUERY_VALIDATION.getId()
        && exceptions.get(0).get("message").asText().contains("Groovy is not allowed in the text filters")
        && !response.has("resultTable") && response.get("numRowsResultSet").asInt() == 0;
  }

  private void updateQueryConfig(TableConfig tableConfig, @Nullable QueryConfig queryConfig)
      throws Exception {
    tableConfig.setQueryConfig(queryConfig);
    updateTableConfig(tableConfig);
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testHardcodedQueries(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    super.testHardcodedQueries();
  }

  @Test
  public void testQueriesFromQueryFile()
      throws Exception {
    super.testQueriesFromQueryFile();
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testGeneratedQueries(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    super.testGeneratedQueries(true, useMultiStageQueryEngine);
  }

  @Test
  @Override
  public void testInstanceShutdown()
      throws Exception {
    markCanonicalRoutingMutation();
    super.testInstanceShutdown();
  }

  @Test
  @Override
  public void testBrokerResponseMetadata()
      throws Exception {
    super.testBrokerResponseMetadata();
  }

  @Test
  public void testVirtualColumnQueries() {
    super.testVirtualColumnQueries();
  }

  @Test(dataProvider = "useBothQueryEngines")
  void testControllerQuerySubmit(boolean useMultiStageQueryEngine)
      throws Exception {
    setUseMultiStageQueryEngine(useMultiStageQueryEngine);
    // Hybrid Table
    @Language("sql")
    String query = "SELECT count(*) FROM " + getTableName();
    JsonNode response = postQueryToController(query);
    assertNoError(response);

    // Offline table
    String tableName = TableNameBuilder.OFFLINE.tableNameWithType(getTableName());
    query = "SELECT count(*) FROM " + tableName;
    response = postQueryToController(query);
    assertNoError(response);

    tableName = TableNameBuilder.REALTIME.tableNameWithType(getTableName());
    query = "SELECT count(*) FROM " + tableName;
    response = postQueryToController(query);
    assertNoError(response);

    query = "SELECT count(*) FROM unknown";
    response = postQueryToController(query);
    if (useMultiStageQueryEngine) {
      QueryAssert.assertThat(response).firstException().hasErrorCode(QueryErrorCode.TABLE_DOES_NOT_EXIST)
          .containsMessage("TableDoesNotExistError");
    } else {
      QueryAssert.assertThat(response).firstException().hasErrorCode(QueryErrorCode.BROKER_RESOURCE_MISSING)
          .containsMessage("BrokerResourceMissingError");
    }
  }

  @Test
  @Override
  public void testQueriesDisabled()
      throws Exception {
    markCanonicalRoutingMutation();
    super.testQueriesDisabled();
  }

  @Test
  void testControllerJoinQuerySubmit()
      throws Exception {
    setUseMultiStageQueryEngine(true);
    // Hybrid Table
    @Language("sql")
    String query = "SELECT count(*) FROM unknown JOIN " + getTableName()
        + " ON unknown.FlightNum = " + getTableName() + ".FlightNum";
    JsonNode response = postQueryToController(query);
    QueryAssert.assertThat(response).firstException().hasErrorCode(QueryErrorCode.TABLE_DOES_NOT_EXIST)
        .containsMessage("TableDoesNotExistError");

    query = "SELECT count(*) FROM unknown_1 JOIN unknown_2  ON "
        + "unknown_1.FlightNum = unknown_2.FlightNum";
    response = postQueryToController(query);
    QueryAssert.assertThat(response).firstException().hasErrorCode(QueryErrorCode.TABLE_DOES_NOT_EXIST)
        .containsMessage("TableDoesNotExistError");
  }
}
