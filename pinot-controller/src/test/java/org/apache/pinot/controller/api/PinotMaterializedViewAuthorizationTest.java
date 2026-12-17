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
package org.apache.pinot.controller.api;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.BasicAuthAccessControlFactory;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.minion.generator.BaseTaskGenerator;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Verifies source-table authorization over the controller HTTP API using metadata-only views.
public class PinotMaterializedViewAuthorizationTest extends ControllerTest {
  private static final String SOURCE = "mvAuthSource";
  private static final String DDL_VIEW = "mvAuthDdlView";
  private static final String JSON_VIEW = "mvAuthJsonView";
  private static final String PRINCIPALS = "controller.admin.access.control.principals";
  private static final String PASSWORD = "testPassword";
  private static final Map<String, String> SOURCE_READER = authHeaders("sourceReader");
  private static final Map<String, String> DESTINATION_WRITER = authHeaders("destinationWriter");

  @BeforeClass
  public void setUp()
      throws Exception {
    startZk();
    Map<String, Object> config = getDefaultControllerConfiguration();
    config.put(ControllerConf.ACCESS_CONTROL_FACTORY_CLASS, BasicAuthAccessControlFactory.class.getName());
    config.put(PRINCIPALS, "sourceReader,destinationWriter");
    config.put(PRINCIPALS + ".sourceReader.password", PASSWORD);
    config.put(PRINCIPALS + ".destinationWriter.password", PASSWORD);
    config.put(PRINCIPALS + ".sourceReader.permissions", "create,read,update");
    config.put(PRINCIPALS + ".destinationWriter.permissions", "create,read,update");
    String destinations = DDL_VIEW + "," + JSON_VIEW;
    config.put(PRINCIPALS + ".sourceReader.tables", SOURCE + "," + destinations);
    config.put(PRINCIPALS + ".destinationWriter.tables", destinations);
    startController(config);
    addFakeBrokerInstancesToAutoJoinHelixCluster(1, true);
    addFakeServerInstancesToAutoJoinHelixCluster(1, true);
    getControllerStarter().getTaskManager().registerTaskGenerator(new BaseTaskGenerator() {
      @Override
      public String getTaskType() {
        return MaterializedViewTask.TASK_TYPE;
      }

      @Override
      public List<PinotTaskConfig> generateTasks(List<TableConfig> tableConfigs) {
        return List.of();
      }
    });
    addSchema(new Schema.SchemaBuilder().setSchemaName(SOURCE)
        .addDateTime("ts", DataType.TIMESTAMP, "1:MILLISECONDS:TIMESTAMP", "1:MILLISECONDS")
        .addSingleValueDimension("city", DataType.STRING)
        .build());
    addTableConfig(new TableConfigBuilder(TableType.OFFLINE).setTableName(SOURCE)
        .setTimeColumnName("ts")
        .build());
    TestUtils.waitForCondition(ignored -> getHelixResourceManager().getTableCache().getSchema(SOURCE) != null
            && getHelixResourceManager().getTableCache().getTableConfig(offline(SOURCE)) != null, TIMEOUT_MS,
        "Source metadata was not loaded");
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    stopFakeInstances();
    if (getControllerStarter() != null) {
      stopController();
    }
    stopZk();
  }

  @Override
  protected Map<String, String> getAdminClientHeaders() {
    return SOURCE_READER;
  }

  @Test
  public void testSourceTablePermissionForViewWrites()
      throws Exception {
    URI ddl = URI.create(getControllerBaseApiUrl() + "/sql/ddl");
    String explicitColumns = " (ts TIMESTAMP DATETIME FORMAT '1:MILLISECONDS:TIMESTAMP'"
        + " GRANULARITY '1:MILLISECONDS', city STRING DIMENSION)";
    String ddlCreate = createViewRequest(DDL_VIEW + explicitColumns);
    assertSourceDenied(getHttpClient().sendJsonPostRequest(ddl, ddlCreate, DESTINATION_WRITER));
    assertNoViewMetadata(DDL_VIEW);
    assertStatus(getHttpClient().sendJsonPostRequest(ddl, ddlCreate, SOURCE_READER), 201);
    assertNotNull(getHelixResourceManager().getTableConfig(offline(DDL_VIEW)));

    URI dryRun = URI.create(ddl + "?dryRun=true");
    String inferredCreate = createViewRequest(JSON_VIEW);
    assertSourceDenied(getHttpClient().sendJsonPostRequest(dryRun, inferredCreate, DESTINATION_WRITER));
    assertNoViewMetadata(JSON_VIEW);
    SimpleHttpResponse allowedDryRun = getHttpClient().sendJsonPostRequest(dryRun, inferredCreate, SOURCE_READER);
    assertStatus(allowedDryRun, 200);
    assertNoViewMetadata(JSON_VIEW);

    JsonNode preview = JsonUtils.stringToJsonNode(allowedDryRun.getResponse());
    addSchema(Schema.fromString(preview.get("schema").toString()));
    TableConfig viewConfig = JsonUtils.stringToObject(preview.get("tableConfig").toString(), TableConfig.class);
    URI tables = URI.create(getControllerBaseApiUrl() + "/tables");
    String createConfig = viewConfig.toJsonString();
    assertSourceDenied(getHttpClient().sendJsonPostRequest(tables, createConfig, DESTINATION_WRITER));
    assertNull(getHelixResourceManager().getTableConfig(offline(JSON_VIEW)));
    assertStatus(getHttpClient().sendJsonPostRequest(tables, createConfig, SOURCE_READER), 200);

    URI view = URI.create(tables + "/" + offline(JSON_VIEW));
    String oldRetention = getHelixResourceManager().getTableConfig(offline(JSON_VIEW))
        .getValidationConfig().getRetentionTimeValue();
    viewConfig.getValidationConfig().setRetentionTimeUnit("DAYS");
    viewConfig.getValidationConfig().setRetentionTimeValue("30");
    String updatedConfig = viewConfig.toJsonString();
    assertSourceDenied(getHttpClient().sendJsonPutRequest(view, updatedConfig, DESTINATION_WRITER));
    assertEquals(getHelixResourceManager().getTableConfig(offline(JSON_VIEW)).getValidationConfig()
        .getRetentionTimeValue(), oldRetention);
    assertStatus(getHttpClient().sendJsonPutRequest(view, updatedConfig, SOURCE_READER), 200);
    assertEquals(getHelixResourceManager().getTableConfig(offline(JSON_VIEW)).getValidationConfig()
        .getRetentionTimeValue(), "30");
  }

  private static String createViewRequest(String destination)
      throws IOException {
    return JsonUtils.objectToString(Map.of("sql", "CREATE MATERIALIZED VIEW " + destination
        + " PROPERTIES ('timeColumnName' = 'ts', 'bucketTimePeriod' = '1d', 'replication' = '1')"
        + " AS SELECT ts, city FROM " + SOURCE));
  }

  private void assertNoViewMetadata(String view) {
    assertNull(getHelixResourceManager().getTableConfig(offline(view)));
    assertNull(getHelixResourceManager().getSchema(view));
  }

  private static String offline(String table) {
    return TableNameBuilder.OFFLINE.tableNameWithType(table);
  }

  private static Map<String, String> authHeaders(String username) {
    return Map.of(HttpHeaders.AUTHORIZATION, BasicAuthTokenUtils.toBasicAuthToken(username, PASSWORD));
  }

  private static void assertStatus(SimpleHttpResponse response, int expectedStatus) {
    assertEquals(response.getStatusCode(), expectedStatus, response.getResponse());
  }

  private static void assertSourceDenied(SimpleHttpResponse response) {
    assertStatus(response, 403);
    assertTrue(response.getResponse().contains(SOURCE), response.getResponse());
  }
}
