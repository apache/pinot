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

import java.net.URI;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.util.ZNRecordUtil;
import org.apache.pinot.client.admin.PinotAdminClient;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.lineage.SegmentLineageAccessHelper;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadataCustomMapModifier;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.utils.SegmentMetadataMockUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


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
  public void testUpdateSegmentZKMetadataCustomMapApi()
      throws Exception {
    String rawTableName = "metadataUpdateTestTable";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(rawTableName);
    String segmentName = "metadata+UpdateSegment";
    TEST_INSTANCE.addDummySchema(rawTableName);
    TEST_INSTANCE.getHelixResourceManager().addTable(
        new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName).setNumReplicas(1).build());
    SegmentMetadata segmentMetadata = SegmentMetadataMockUtils.mockSegmentMetadata(rawTableName, segmentName);
    TEST_INSTANCE.getHelixResourceManager().addNewSegment(offlineTableName, segmentMetadata, "downloadUrl");

    SegmentZKMetadata originalMetadata =
        TEST_INSTANCE.getHelixResourceManager().getSegmentZKMetadata(offlineTableName, segmentName);
    assertNotNull(originalMetadata);
    long originalCrc = originalMetadata.getCrc();
    long originalRefreshTime = originalMetadata.getRefreshTime();
    URI endpoint = FileUploadDownloadClient.getUpdateSegmentZKMetadataURI(
        URI.create(TEST_INSTANCE.getControllerBaseApiUrl()), offlineTableName, segmentName);
    String modifier = new SegmentZKMetadataCustomMapModifier(
        SegmentZKMetadataCustomMapModifier.ModifyMode.UPDATE, Map.of("task.lastProcessedTime", "1234"))
        .toJsonString();

    SimpleHttpResponse response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, modifier,
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 200);
    SegmentZKMetadata updatedMetadata =
        TEST_INSTANCE.getHelixResourceManager().getSegmentZKMetadata(offlineTableName, segmentName);
    assertNotNull(updatedMetadata);
    // Updating custom metadata does not replace the segment, so its refresh time must keep its documented meaning.
    // Callers that need the metadata mutation time can use the ZK node mtime.
    assertEquals(updatedMetadata.getRefreshTime(), originalRefreshTime);
    assertEquals(updatedMetadata.getCustomMap(), Map.of("task.lastProcessedTime", "1234"));
    assertEquals(updatedMetadata.getCrc(), originalCrc);
    assertEquals(updatedMetadata.getDownloadUrl(), "downloadUrl");

    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, modifier, Map.of());
    assertEquals(response.getStatusCode(), 400);

    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, "not-json",
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 400);

    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, "x".repeat(64 * 1024 + 1),
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 413);

    for (String malformedModifier : List.of(
        "[]",
        "{}",
        "{\"mapModifyMode\":null,\"map\":{}}",
        "{\"mapModifyMode\":1,\"map\":{}}",
        "{\"mapModifyMode\":\"UPDATE\",\"map\":[]}",
        "{\"mapModifyMode\":\"UPDATE\",\"map\":{\"key\":1}}",
        "{\"mapModifyMode\":\"UPDATE\",\"map\":{\"key\":{\"nested\":\"value\"}}}")) {
      response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, malformedModifier,
          Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
      assertEquals(response.getStatusCode(), 400);
    }

    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, modifier,
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc + 1)));
    assertEquals(response.getStatusCode(), 412);

    URI missing = FileUploadDownloadClient.getUpdateSegmentZKMetadataURI(
        URI.create(TEST_INSTANCE.getControllerBaseApiUrl()), offlineTableName, segmentName + "-missing");
    response = ControllerTest.getHttpClient().sendJsonPutRequest(missing, modifier,
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 404);

    // Reproduce the upload interleaving: the uploader has acquired the ZK lock but has not yet replaced the segment.
    PinotHelixResourceManager resourceManager = TEST_INSTANCE.getHelixResourceManager();
    ZNRecord metadataRecord = resourceManager.getSegmentMetadataZnRecord(offlineTableName, segmentName);
    SegmentZKMetadata lockedMetadata = new SegmentZKMetadata(metadataRecord);
    lockedMetadata.setSegmentUploadStartTime(System.currentTimeMillis());
    assertTrue(resourceManager.updateZkMetadataWithoutDataChange(offlineTableName, lockedMetadata,
        metadataRecord.getVersion()));

    String conflictingModifier = new SegmentZKMetadataCustomMapModifier(
        SegmentZKMetadataCustomMapModifier.ModifyMode.UPDATE, Map.of("task.lastProcessedTime", "blocked"))
        .toJsonString();
    try {
      response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, conflictingModifier,
          Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
      assertEquals(response.getStatusCode(), 409);
      SegmentZKMetadata afterRejectedUpdate = resourceManager.getSegmentZKMetadata(offlineTableName, segmentName);
      assertEquals(afterRejectedUpdate.getSegmentUploadStartTime(), lockedMetadata.getSegmentUploadStartTime());
      assertEquals(afterRejectedUpdate.getCustomMap(), updatedMetadata.getCustomMap());
    } finally {
      ZNRecord lockedRecord = resourceManager.getSegmentMetadataZnRecord(offlineTableName, segmentName);
      SegmentZKMetadata unlockedMetadata = new SegmentZKMetadata(lockedRecord);
      unlockedMetadata.setSegmentUploadStartTime(-1);
      assertTrue(resourceManager.updateZkMetadataWithoutDataChange(offlineTableName, unlockedMetadata,
          lockedRecord.getVersion()));
    }

    // Seed a record just below the actual Helix limit. Use deterministic random data so compression cannot
    // shrink the payload enough for the next modification to fit.
    ZNRecord record = resourceManager.getSegmentMetadataZnRecord(offlineTableName, segmentName);
    int limit = ZNRecordUtil.getSerializerWriteSizeLimit();
    int payloadSize = limit - 32 * 1024;
    byte[] payload = new byte[ZNRecordUtil.shouldCompress(record, limit + 1) ? payloadSize : payloadSize * 3 / 4];
    Random random = new Random(10458);
    random.nextBytes(payload);
    SegmentZKMetadata large = new SegmentZKMetadata(record);
    large.getSimpleFields().put("padding", Base64.getEncoder().encodeToString(payload));
    assertTrue(resourceManager.updateZkMetadataWithoutDataChange(offlineTableName, large, record.getVersion()));
    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, modifier,
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 200);
    int version = resourceManager.getSegmentMetadataZnRecord(offlineTableName, segmentName).getVersion();
    byte[] extra = new byte[45 * 1024];
    random.nextBytes(extra);
    String growth = new SegmentZKMetadataCustomMapModifier(SegmentZKMetadataCustomMapModifier.ModifyMode.UPDATE,
        Map.of("extra", Base64.getEncoder().encodeToString(extra))).toJsonString();
    assertTrue(growth.length() < 64 * 1024);
    response = ControllerTest.getHttpClient().sendJsonPutRequest(endpoint, growth,
        Map.of(HttpHeaders.IF_MATCH, Long.toString(originalCrc)));
    assertEquals(response.getStatusCode(), 413);
    assertEquals(resourceManager.getSegmentMetadataZnRecord(offlineTableName, segmentName).getVersion(), version);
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
