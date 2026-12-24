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

import java.io.IOException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.helix.model.ExternalView;
import org.apache.pinot.client.admin.PinotAdminClient;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.lineage.SegmentLineageAccessHelper;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.utils.SegmentMetadataMockUtils;
import org.apache.pinot.core.realtime.impl.fakestream.FakeStreamConfigUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.Assert.ThrowingRunnable;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotSegmentRestletResourceTest {
  private static final ControllerTest TEST_INSTANCE = ControllerTest.getInstance();
  private static final String TEST_RAW_OFFLINE_TABLE_NAME = "offlineTableName1";

  @BeforeClass
  public void setUp()
      throws Exception {
    TEST_INSTANCE.setupSharedStateAndValidate();
  }

  @Test
  public void testListSegmentLineage()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    // Adding table
    String rawTableName = "lineageTestTable";
    TEST_INSTANCE.addDummySchema(rawTableName);
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName).setNumReplicas(1).build();
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    resourceManager.addTable(tableConfig);

    // Upload Segments
    Map<String, SegmentMetadata> segmentMetadataTable = new HashMap<>();
    for (int i = 0; i < 4; i++) {
      SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(rawTableName, "s" + i);
      resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");
      segmentMetadataTable.put(segmentMetadata.getName(), segmentMetadata);
    }

    // There should be no segment lineage at this point.
    String segmentLineageResponse = adminClient.getSegmentClient()
        .listSegmentLineage(rawTableName, TableType.OFFLINE.name());
    assertTrue(segmentLineageResponse.isEmpty() || "{}".equals(segmentLineageResponse)
        || "[]".equals(segmentLineageResponse));

    // Now starts to replace segments.
    List<String> segmentsFrom = Arrays.asList("s0", "s1");
    List<String> segmentsTo = List.of("some_segment");
    String segmentLineageId = resourceManager.startReplaceSegments(offlineTableName, segmentsFrom, segmentsTo, false,
        null);

    // Replace more segments to add another entry to segment lineage.
    segmentsFrom = Arrays.asList("s2", "s3");
    segmentsTo = List.of("another_segment");
    String nextSegmentLineageId =
        resourceManager.startReplaceSegments(offlineTableName, segmentsFrom, segmentsTo, false, null);

    // There should now be two segment lineage entries resulting from the operations above.
    segmentLineageResponse =
        adminClient.getSegmentClient().listSegmentLineage(rawTableName, TableType.OFFLINE.toString());
    assertTrue(segmentLineageResponse.contains("\"state\":\"IN_PROGRESS\""));
    assertTrue(segmentLineageResponse.contains("\"segmentsFrom\":[\"s0\",\"s1\"]"));
    assertTrue(segmentLineageResponse.contains("\"segmentsTo\":[\"some_segment\"]"));
    assertTrue(segmentLineageResponse.contains("\"segmentsFrom\":[\"s2\",\"s3\"]"));
    assertTrue(segmentLineageResponse.contains("\"segmentsTo\":[\"another_segment\"]"));
    SegmentLineage lineage =
        SegmentLineageAccessHelper.getSegmentLineage(resourceManager.getPropertyStore(), offlineTableName);
    // Sort the two entry ids the same way toJsonObject does -- by timestamp, then by id.
    List<String> orderedIds = Stream.of(segmentLineageId, nextSegmentLineageId)
        .sorted(Comparator.comparingLong((String id) -> lineage.getLineageEntry(id).getTimestamp())
            .thenComparing(Comparator.naturalOrder()))
        .toList();
    // Ensures the two entries are sorted in chronological order by timestamp.
    assertTrue(segmentLineageResponse.indexOf(orderedIds.get(0)) < segmentLineageResponse.indexOf(orderedIds.get(1)));

    // List segment lineage should fail for non-existing table
    assertThrows(Exception.class,
        () -> adminClient.getSegmentClient().listSegmentLineage("non-existing-table", TableType.OFFLINE.toString()));

    // List segment lineage should also fail for invalid table type.
    assertThrows(Exception.class,
        () -> adminClient.getSegmentClient().listSegmentLineage(rawTableName, "invalid-type"));
  }

  @Test
  public void testSegmentCrcApi()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    // Adding table
    String rawTableName = "crcTestTable";
    TEST_INSTANCE.addDummySchema(rawTableName);
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName).setNumReplicas(1).build();
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    resourceManager.addTable(tableConfig);

    // Check when there is no segment.
    Map<String, SegmentMetadata> segmentMetadataTable = new HashMap<>();
    checkCrcRequest(adminClient, rawTableName, segmentMetadataTable, 0);

    // Upload Segments
    for (int i = 0; i < 5; i++) {
      SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(rawTableName);
      resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");
      segmentMetadataTable.put(segmentMetadata.getName(), segmentMetadata);
    }

    // Get crc info from API and check that they are correct.
    checkCrcRequest(adminClient, rawTableName, segmentMetadataTable, 5);

    // validate the segment metadata
    String sampleSegment = segmentMetadataTable.keySet().iterator().next();
    Map<String, Object> fetchedMetadata =
        adminClient.getSegmentClient().getSegmentMetadata(rawTableName, sampleSegment, null);
    assertEquals(fetchedMetadata.get("segment.download.url"), "downloadUrl");

    // use table name with table type
    fetchedMetadata = adminClient.getSegmentClient().getSegmentMetadata(offlineTableName, sampleSegment, null);
    assertEquals(fetchedMetadata.get("segment.download.url"), "downloadUrl");

    // Add more segments
    for (int i = 0; i < 5; i++) {
      SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(rawTableName);
      resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");
      segmentMetadataTable.put(segmentMetadata.getName(), segmentMetadata);
    }

    // Get crc info from API and check that they are correct.
    checkCrcRequest(adminClient, rawTableName, segmentMetadataTable, 10);

    // Delete one segment
    resourceManager.deleteSegment(offlineTableName, sampleSegment);

    // Check crc api
    checkCrcRequest(adminClient, rawTableName, segmentMetadataTable, 9);
  }

  @Test
  public void testDeleteSegmentsWithTimeWindow()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    // Adding table and segment
    String rawTableName = "deleteWithTimeWindowTestTable";
    TEST_INSTANCE.addDummySchema(rawTableName);
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName).setNumReplicas(1)
            .setDeletedSegmentsRetentionPeriod("0d").build();
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    resourceManager.addTable(tableConfig);
    SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(rawTableName,
        10L, 20L, TimeUnit.MILLISECONDS);
    resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");

    // case 1: no overlapping
    String reply = adminClient.getSegmentClient().deleteSegmentsByTimeWindow(rawTableName, 0L, 10L);
    assertTrue(reply.contains("Deleted 0 segments"));

    // case 2: partial overlapping
    reply = adminClient.getSegmentClient().deleteSegmentsByTimeWindow(rawTableName, 10L, 20L);
    assertTrue(reply.contains("Deleted 0 segments"));

    // case 3: fully within the time window
    reply = adminClient.getSegmentClient().deleteSegmentsByTimeWindow(rawTableName, 10L, 21L);
    assertTrue(reply.contains("Deleted 1 segments"));
  }

  @Test
  public void testDeleteMultipleSegments()
      throws Exception {
    PinotAdminClient adminClient = TEST_INSTANCE.getOrCreateAdminClient();
    // Adding table and segment
    TEST_INSTANCE.addDummySchema(TEST_RAW_OFFLINE_TABLE_NAME);
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(TEST_RAW_OFFLINE_TABLE_NAME);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TEST_RAW_OFFLINE_TABLE_NAME).setNumReplicas(1)
            .setDeletedSegmentsRetentionPeriod("0d").build();
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    resourceManager.addTable(tableConfig);
    SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(TEST_RAW_OFFLINE_TABLE_NAME,
        "segment1");
    resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");
    segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(TEST_RAW_OFFLINE_TABLE_NAME,
        "segment2");
    resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");
    segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(TEST_RAW_OFFLINE_TABLE_NAME,
        "segment3");
    resourceManager.addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");

    // case 1: send list of segments
    String reply = adminClient.getSegmentClient()
        .deleteMultipleSegments(TEST_RAW_OFFLINE_TABLE_NAME, TableType.OFFLINE.toString(), List.of("segment1"), null);
    assertTrue(reply.contains("Deleted segments: [segment1] from table: offlineTableName1_OFFLINE"));

    // case 2: delete all remaining segments
    reply = adminClient.getSegmentClient()
        .deleteMultipleSegments(TEST_RAW_OFFLINE_TABLE_NAME, TableType.OFFLINE.toString(), List.of(),
            null);
    assertTrue(reply.contains("All segments of table offlineTableName1_OFFLINE deleted"));
  }

  @Test
  public void testResetAndDeleteSegmentsOfPartialUpsertTableOverHttp()
      throws Exception {
    String rawTableName = "partialUpsertTestTable";
    String tableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);
    TEST_INSTANCE.addSchema(ControllerTest.createDummySchemaWithPrimaryKey(rawTableName));
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    resourceManager.addTable(new TableConfigBuilder(TableType.REALTIME).setTableName(rawTableName)
        .setTimeColumnName("timeColumn").setNumReplicas(1)
        .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs(3).getStreamConfigsMap())
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.PARTIAL)).build());
    Set<String> segments = Set.copyOf(resourceManager.getTableIdealState(tableName).getPartitionSet());
    assertEquals(segments.size(), 3);
    Iterator<String> iterator = segments.iterator();
    String segment = iterator.next();
    String otherSegment = iterator.next();
    TestUtils.waitForCondition(aVoid -> {
      ExternalView externalView = resourceManager.getTableExternalView(tableName);
      return externalView != null && segments.stream().allMatch(s -> externalView.getStateMap(s) != null
          && externalView.getStateMap(s).containsValue(SegmentStateModel.CONSUMING));
    }, 60_000L, "Segments did not become CONSUMING");

    String baseUrl = TEST_INSTANCE.getControllerBaseApiUrl() + "/segments/";
    String resetSegmentUrl = baseUrl + tableName + "/" + segment + "/reset";
    String resetErrorSegmentsUrl = baseUrl + tableName + "/reset?errorSegmentsOnly=true";
    String deleteSegmentUrl = baseUrl + tableName + "/" + segment;
    String deleteAllUrl = baseUrl + rawTableName + "?type=REALTIME";

    // Rejected both when force is not set and when it is explicitly false
    String resetMessage = "Pause consumption first, then retry with force=true";
    String deleteMessage = "can no longer merge with the deleted rows";
    assertBadRequest(() -> ControllerTest.sendPostRequest(resetSegmentUrl), resetMessage);
    assertBadRequest(() -> ControllerTest.sendPostRequest(resetSegmentUrl + "?force=false"), resetMessage);
    assertBadRequest(() -> ControllerTest.sendPostRequest(baseUrl + tableName + "/reset"), resetMessage);
    assertBadRequest(() -> ControllerTest.sendPostRequest(resetErrorSegmentsUrl), resetMessage);
    assertBadRequest(() -> ControllerTest.sendDeleteRequest(deleteSegmentUrl), deleteMessage);
    assertBadRequest(() -> ControllerTest.sendDeleteRequest(deleteSegmentUrl + "?force=false"), deleteMessage);
    assertBadRequest(() -> ControllerTest.sendDeleteRequest(deleteAllUrl + "&segments=" + segment), deleteMessage);
    assertEquals(resourceManager.getTableIdealState(tableName).getPartitionSet(), segments);

    // The deprecated delete API does not need force
    assertTrue(ControllerTest.sendPostRequest(baseUrl + tableName + "/delete", "[\"" + otherSegment + "\"]")
        .contains("Deleted segments"));
    assertFalse(resourceManager.getTableIdealState(tableName).getPartitionSet().contains(otherSegment));

    // Allowed with force
    assertTrue(ControllerTest.sendPostRequest(resetSegmentUrl + "?force=true").contains("Successfully reset segment"));
    assertTrue(ControllerTest.sendPostRequest(resetErrorSegmentsUrl + "&force=true")
        .contains("Successfully reset segments"));
    assertTrue(ControllerTest.sendDeleteRequest(deleteSegmentUrl + "?force=true").contains("Segment deleted"));
    assertFalse(resourceManager.getTableIdealState(tableName).getPartitionSet().contains(segment));

    // Deleting all segments does not need force
    assertTrue(ControllerTest.sendDeleteRequest(deleteAllUrl).contains("All segments of table"));
    assertTrue(resourceManager.getTableIdealState(tableName).getPartitionSet().isEmpty());
  }

  private static void assertBadRequest(ThrowingRunnable request, String expectedMessage) {
    IOException e = expectThrows(IOException.class, request);
    assertTrue(e.getMessage().contains("400") && e.getMessage().contains(expectedMessage), e.getMessage());
  }

  private void checkCrcRequest(PinotAdminClient adminClient, String tableName,
      Map<String, SegmentMetadata> metadataTable, int expectedSize)
      throws Exception {
    Map<String, String> crcMap = adminClient.getSegmentClient().getSegmentToCrcMap(tableName);
    if (crcMap == null) {
      crcMap = Map.of();
    }
    for (String segmentName : crcMap.keySet()) {
      SegmentMetadata metadata = metadataTable.get(segmentName);
      assertNotNull(metadata);
      assertEquals(crcMap.get(segmentName), Long.toString(metadata.getCrc()));
    }
    assertEquals(crcMap.size(), expectedSize);
  }

  @AfterClass
  public void tearDown() {
    TEST_INSTANCE.cleanup();
  }
}
