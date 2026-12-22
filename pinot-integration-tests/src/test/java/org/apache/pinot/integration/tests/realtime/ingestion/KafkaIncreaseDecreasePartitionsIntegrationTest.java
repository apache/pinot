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
package org.apache.pinot.integration.tests.realtime.ingestion;

import java.io.IOException;
import java.time.Duration;
import java.util.Properties;
import org.apache.pinot.common.restlet.resources.PauseStatusDetails;
import org.apache.pinot.integration.tests.BaseRealtimeClusterIntegrationTest;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.util.TestUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;


public class KafkaIncreaseDecreasePartitionsIntegrationTest extends BaseRealtimeClusterIntegrationTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(KafkaIncreaseDecreasePartitionsIntegrationTest.class);

  private static final String KAFKA_TOPIC = "meetup";
  private static final int NUM_PARTITIONS = 1;

  String createTable()
      throws IOException {
    Schema schema = createSchema("simpleMeetup_schema.json");
    addSchema(schema);
    TableConfig tableConfig = JsonUtils.inputStreamToObject(
        getClass().getClassLoader().getResourceAsStream("simpleMeetup_realtime_table_config.json"), TableConfig.class);
    addTableConfig(tableConfig);
    return tableConfig.getTableName();
  }

  @Test
  public void testDecreasePartitions()
      throws Exception {
    LOGGER.info("Starting testDecreasePartitions");
    LOGGER.info("Creating Kafka topic with {} partitions", NUM_PARTITIONS + 2);
    createKafkaTopic(KAFKA_TOPIC, NUM_PARTITIONS + 2);
    String tableName = createTable();
    waitForNumSegmentsInDesiredStateInEV(tableName, CONSUMING, NUM_PARTITIONS + 2, TableType.REALTIME);

    pauseTable(tableName);

    LOGGER.info("Deleting Kafka topic");
    deleteKafkaTopic(KAFKA_TOPIC);
    LOGGER.info("Creating Kafka topic with {} partitions", NUM_PARTITIONS);
    createKafkaTopic(KAFKA_TOPIC, NUM_PARTITIONS);

    resumeTable(tableName);
    waitForNumSegmentsInDesiredStateInEV(tableName, CONSUMING, NUM_PARTITIONS, TableType.REALTIME);
  }

  /// Pausing the only topic of a table must survive the validation job, which otherwise creates a consuming segment for
  /// every partition that has none. Rows published during the pause must be ingested exactly once after the resume.
  @Test
  public void testPauseOnlyTopic()
      throws Exception {
    String tableUrl = _controllerRequestURLBuilder.getBaseUrl() + "/tables/" + getTableName();
    long numRows = getCountStarResult();
    assertEquals(getCurrentCountStarResult(), numRows);
    assertEquals(getPauseStatusDetails().getConsumingSegments().size(), getNumKafkaPartitions());

    sendPostRequest(tableUrl + "/pauseTopicConsumption?topicIndices=0");
    TestUtils.waitForCondition(() -> getPauseStatusDetails().getConsumingSegments().isEmpty(), 1000L, 60_000L,
        "Failed to commit the consuming segments of the paused topic", Duration.ofSeconds(10));
    // A topic pause does not pause the table, so the validation job still processes it
    assertFalse(getPauseStatusDetails().getPauseFlag());

    pushAvroIntoKafka(getAllAvroFiles());
    _controllerStarter.getRealtimeSegmentValidationManager().run(new Properties());
    assertEquals(getPauseStatusDetails().getConsumingSegments().size(), 0);
    assertEquals(getCurrentCountStarResult(), numRows);

    sendPostRequest(tableUrl + "/resumeTopicConsumption?topicIndices=0");
    TestUtils.waitForCondition(() -> getCurrentCountStarResult() == 2 * numRows, 1000L, 600_000L,
        "Failed to ingest the rows published during the pause", Duration.ofSeconds(10));
    assertEquals(getPauseStatusDetails().getConsumingSegments().size(), getNumKafkaPartitions());
  }

  private PauseStatusDetails getPauseStatusDetails()
      throws Exception {
    return getOrCreateAdminClient().getTableClient().getPauseStatusDetails(getTableName());
  }

  @Test(enabled = false)
  public void testDictionaryBasedQueries(boolean useMultiStageQueryEngine) {
    // Do nothing
  }

  @Test(enabled = false)
  public void testGeneratedQueries(boolean useMultiStageQueryEngine) {
    // Do nothing
  }

  @Test(enabled = false)
  public void testHardcodedQueries(boolean useMultiStageQueryEngine) {
    // Do nothing
  }

  @Test(enabled = false)
  public void testInstanceShutdown() {
    // Do nothing
  }

  @Test(enabled = false)
  @Override
  public void testQueriesDisabled() {
    // Routing-table-dependent test that does not apply to this partition-change test setup.
    // Mirrors the testInstanceShutdown override above.
  }

  @Test(enabled = false)
  public void testQueriesFromQueryFile(boolean useMultiStageQueryEngine) {
    // Do nothing
  }

  @Test(enabled = false)
  public void testQueryExceptions(boolean useMultiStageQueryEngine) {
    // Do nothing
  }

  @Test(enabled = false)
  public void testHardcodedServerPartitionedSqlQueries() {
    // Do nothing
  }
}
