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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.helix.task.TaskState;
import org.apache.pinot.common.minion.MinionClient;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.task.AdhocTaskConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.ingestion.batch.BatchConfigProperties;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.util.TestUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;


public class SegmentGenerationMinionClusterIntegrationTest extends BaseClusterIntegrationTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentGenerationMinionClusterIntegrationTest.class);

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir);

    startZk();
    startController();
    startBroker();
    startServer();
    startMinion();
  }

  @AfterClass
  public void tearDown() {
    try {
      stopMinion();
      stopServer();
      stopBroker();
      stopController();
      stopZk();
    } finally {
      FileUtils.deleteQuietly(_tempDir);
    }
  }

  @Test
  public void testManagedMaterializedViewRefreshWithoutAuthentication()
      throws Exception {
    String source = "managedViewSource";
    String view = "managedViewNoAuth";
    Schema schema = new Schema.SchemaBuilder().setSchemaName(source)
        .addDateTime("ts", FieldSpec.DataType.TIMESTAMP, "1:MILLISECONDS:TIMESTAMP", "1:MILLISECONDS").build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(source)
        .setTimeColumnName("ts").build();
    addSchema(schema);
    addTableConfig(tableConfig);

    // Include both ends of one complete scheduler bucket.
    long dayStart = TimeUnit.DAYS.toMillis(20_000);
    long dayEnd = dayStart + TimeUnit.DAYS.toMillis(1) - 1;
    List<GenericRow> rows = new ArrayList<>();
    for (long timestamp : List.of(dayStart, dayStart, dayEnd)) {
      GenericRow row = new GenericRow();
      row.putValue("ts", timestamp);
      rows.add(row);
    }
    File segmentDir = new File(_tempDir, source + "-segments");
    File tarDir = new File(_tempDir, source + "-tar");
    TestUtils.ensureDirectoriesExistAndEmpty(segmentDir, tarDir);
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(segmentDir.getAbsolutePath());
    config.setSegmentName(source);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
    TarCompressionUtils.createCompressedTarFile(new File(segmentDir, source),
        new File(tarDir, source + TarCompressionUtils.TAR_GZ_FILE_EXTENSION));
    uploadSegments(source, tarDir);
    waitForAnyDocLoaded(source, 60_000L);

    String ddl = "CREATE MATERIALIZED VIEW " + view
        + " (ts TIMESTAMP DATETIME FORMAT '1:MILLISECONDS:TIMESTAMP' GRANULARITY '1:MILLISECONDS', cnt LONG METRIC)"
        + " PROPERTIES ('timeColumnName' = 'ts', 'bucketTimePeriod' = '1d', 'replication' = '1')"
        + " AS SELECT ts, COUNT(*) AS cnt FROM " + source + " GROUP BY ts";
    sendPostRequest(getControllerBaseApiUrl() + "/sql/ddl", JsonUtils.objectToString(Map.of("sql", ddl)),
        Map.of("Content-Type", "application/json"));
    MinionClient minionClient = new MinionClient(getControllerBaseApiUrl(), null);
    Map<String, String> scheduled = minionClient.scheduleMinionTasks(MaterializedViewTask.TASK_TYPE, view + "_OFFLINE");
    String taskName = scheduled.get(MaterializedViewTask.TASK_TYPE);
    assertNotNull(taskName, scheduled.toString());
    TestUtils.waitForCondition(ignored ->
        _controllerStarter.getHelixTaskResourceManager().getTaskState(taskName) == TaskState.COMPLETED,
        60_000L, "Materialized view refresh did not complete");

    waitForAnyDocLoaded(view, 60_000L);
    JsonNode result = postQuery("SELECT SUM(cnt) FROM " + view);
    assertEquals(result.path("exceptions").size(), 0, result.toString());
    assertEquals(result.path("resultTable").path("rows").path(0).path(0).asLong(), 3L);
  }

  @Test
  public void testAdhocSegmentGenerationAndPushTask()
      throws Exception {
    String tableName = "myTable";
    String tableNameWithType = tableName + "_OFFLINE";
    addSchemaAndTableConfig(tableName);

    File inputDir = new File(_tempDir, tableName);
    int rowCnt = prepInputFiles(inputDir, 7, 10);
    assertEquals(rowCnt, 70);

    Map<String, String> taskConfigs = new HashMap<>();
    taskConfigs.put(BatchConfigProperties.INPUT_DIR_URI, inputDir.getAbsolutePath());
    taskConfigs.put(BatchConfigProperties.INPUT_FORMAT, "csv");
    AdhocTaskConfig adhocTaskConfig =
        new AdhocTaskConfig("SegmentGenerationAndPushTask", tableNameWithType, null, taskConfigs);

    String url = getControllerBaseApiUrl() + "/tasks/execute";
    TestUtils.waitForCondition(aVoid -> {
      try {
        if (getTotalDocs(tableName) < rowCnt) {
          // To avoid the NoTaskScheduledException after all files are ingested.
          sendPostRequest(url, JsonUtils.objectToString(adhocTaskConfig),
              Map.of("accept", "application/json"));
        }
        return getTotalDocs(tableName) == rowCnt;
      } catch (Exception e) {
        LOGGER.error("Failed to get expected totalDocs: {}", rowCnt, e);
        return false;
      }
    }, 5000L, 600_000L, "Failed to load " + rowCnt + " documents");
    JsonNode result = postQuery("SELECT COUNT(*) FROM " + tableName);
    // One segment per file.
    assertEquals(result.get("numSegmentsQueried").asInt(), 7);
  }

  @Test
  public void testInsertIntoFromFileQueryToBroker()
      throws Exception {
    testInsertIntoFromFile("testInsertIntoFromFileQueryToBroker", "testInsertIntoFromFileQueryToBrokerTask", false);
  }

  @Test
  public void testInsertIntoFromFileQueryToController()
      throws Exception {
    testInsertIntoFromFile("testInsertIntoFromFileQueryToController", "testInsertIntoFromFileQueryToControllerTask",
        true);
  }

  private void testInsertIntoFromFile(String tableName, String taskName, boolean queryController)
      throws Exception {
    addSchemaAndTableConfig(tableName);

    File inputDir = new File(_tempDir, tableName);
    int rowCnt = prepInputFiles(inputDir, 7, 10);
    assertEquals(rowCnt, 70);

    String insertFileStatement =
        String.format("INSERT INTO %s FROM FILE '%s' OPTION(taskName=%s)", tableName, inputDir.getAbsolutePath(),
            taskName);
    TestUtils.waitForCondition(aVoid -> {
      try {
        if (getTotalDocs(tableName) < rowCnt) {
          JsonNode response = queryController ? postQueryToController(insertFileStatement)
              : postQuery(insertFileStatement);
          Assert.assertEquals(response.get("resultTable").get("rows").get(0).get(0).asText(),
              tableName + "_OFFLINE");
          Assert.assertEquals(response.get("resultTable").get("rows").get(0).get(1).asText(),
              "Task_SegmentGenerationAndPushTask_" + taskName);
        }
        return getTotalDocs(tableName) == rowCnt;
      } catch (Exception e) {
        LOGGER.error("Failed to get expected totalDocs: {}", rowCnt, e);
        return false;
      }
    }, 5000L, 600_000L, "Failed to load " + rowCnt + " documents");
    JsonNode result = postQuery("SELECT COUNT(*) FROM " + tableName);
    // One segment per file.
    assertEquals(result.get("numSegmentsQueried").asInt(), 7);
  }

  private void addSchemaAndTableConfig(String tableName)
      throws Exception {
    addSchema(new Schema.SchemaBuilder().setSchemaName(tableName).addSingleValueDimension("id", FieldSpec.DataType.INT)
        .addSingleValueDimension("name", FieldSpec.DataType.STRING).build());
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
    getOrCreateAdminClient().getTableClient()
        .createTable(tableConfig.toJsonString(), null, BasicAuthTestUtils.AUTH_HEADER);
  }

  private int prepInputFiles(File inputDir, int fileNum, int rowsPerFile)
      throws Exception {
    int rowCnt = 0;
    for (int i = 0; i < fileNum; i++) {
      File csvFile = new File(inputDir, String.format("tempFile_%05d.csv", i));
      FileUtils.write(csvFile, "id,name\n", false);
      for (int j = 0; j < rowsPerFile; j++) {
        FileUtils.write(csvFile, String.format("%d,n%d\n", rowCnt, rowCnt), true);
        rowCnt++;
      }
    }
    return rowCnt;
  }

  private int getTotalDocs(String tableName)
      throws Exception {
    String query = "SELECT COUNT(*) FROM " + tableName;
    JsonNode response = postQuery(query);
    JsonNode resTbl = response.get("resultTable");
    return (resTbl.get("rows").size() == 0) ? 0 : resTbl.get("rows").get(0).get(0).asInt();
  }
}
