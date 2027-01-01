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
package org.apache.pinot.server.api;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.ws.rs.client.Entity;
import javax.ws.rs.core.Response;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.server.TableIndexMetadataResponse;
import org.apache.pinot.common.restlet.resources.ColumnCompressionStatsContribution;
import org.apache.pinot.common.restlet.resources.SegmentCompressionStatsContribution;
import org.apache.pinot.common.restlet.resources.ServerCompressionStatsResponse;
import org.apache.pinot.common.restlet.resources.TableMetadataInfo;
import org.apache.pinot.common.restlet.resources.TableSegments;
import org.apache.pinot.common.restlet.resources.TablesList;
import org.apache.pinot.common.restlet.resources.ValidDocIdsBitmapResponse;
import org.apache.pinot.common.restlet.resources.ValidDocIdsType;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.upsert.DocIdsSnapshot;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager.SnapshotPass;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.compression.ChunkCompressionType;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.CompressionCodec;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


public class TablesResourceTest extends BaseResourceTest {

  @Test
  public void getTables()
      throws Exception {
    String tablesPath = "/tables";

    Response response = _webTarget.path(tablesPath).request().get(Response.class);
    String responseBody = response.readEntity(String.class);
    TablesList tablesList = JsonUtils.stringToObject(responseBody, TablesList.class);

    assertThat(tablesList).isNotNull();
    assertThat(tablesList.getTables()).containsExactly(REALTIME_TABLE_NAME, OFFLINE_TABLE_NAME);

    String secondTable = "secondTable_REALTIME";
    addTable(secondTable);
    response = _webTarget.path(tablesPath).request().get(Response.class);
    responseBody = response.readEntity(String.class);
    tablesList = JsonUtils.stringToObject(responseBody, TablesList.class);

    assertThat(tablesList).isNotNull();
    assertThat(tablesList.getTables())
        .containsExactlyInAnyOrder(REALTIME_TABLE_NAME, secondTable, OFFLINE_TABLE_NAME);
  }

  @Test
  public void getSegments()
      throws Exception {
    String segmentsPath = "/tables/" + REALTIME_TABLE_NAME + "/segments";
    IndexSegment defaultSegment = _realtimeIndexSegments.get(0);

    TableSegments tableSegments = _webTarget.path(segmentsPath).request().get(TableSegments.class);
    assertThat(tableSegments).isNotNull();
    assertThat(tableSegments.getSegments()).containsExactly(defaultSegment.getSegmentName());

    IndexSegment secondSegment = setUpSegment(REALTIME_TABLE_NAME, null, "0", _realtimeIndexSegments);
    tableSegments = _webTarget.path(segmentsPath).request().get(TableSegments.class);
    assertThat(tableSegments).isNotNull();
    assertThat(tableSegments.getSegments())
        .containsExactlyInAnyOrder(defaultSegment.getSegmentName(), secondSegment.getSegmentName());

    // No such table
    Response response = _webTarget.path("/tables/noSuchTable/segments").request().get(Response.class);
    assertThat(response).isNotNull();
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void getTableIndexes()
      throws Exception {
    String tableIndexesPath = "/tables/" + OFFLINE_TABLE_NAME + "/indexes";

    JsonNode jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path(tableIndexesPath).request().get(String.class));
    TableIndexMetadataResponse tableIndexMetadataResponse =
        JsonUtils.jsonNodeToObject(jsonResponse, TableIndexMetadataResponse.class);
    assertThat(tableIndexMetadataResponse).isNotNull();
    assertThat(tableIndexMetadataResponse.getTotalOnlineSegments()).isEqualTo(_offlineIndexSegments.size());

    Map<String, Map<String, Integer>> columnToIndexCountMap = new HashMap<>();
    for (ImmutableSegment segment : _offlineIndexSegments) {
      segment.getColumnNames().forEach(colName -> {
        DataSource dataSource = segment.getDataSource(colName);
        columnToIndexCountMap.putIfAbsent(colName, new HashMap<>());
        IndexService.getInstance().getAllIndexes().forEach(indexType -> {
          int count = dataSource.getIndex(indexType) != null ? 1 : 0;
          columnToIndexCountMap.get(colName).merge(indexType.getId(), count, Integer::sum);
        });
      });
    }

    assertThat(tableIndexMetadataResponse.getColumnToIndexesCount()).isEqualTo(columnToIndexCountMap);

    // No such table
    Response response = _webTarget.path("/tables/noSuchTable/indexes").request().get(Response.class);
    assertThat(response).isNotNull();
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void getTableMetadata()
      throws Exception {
    for (TableType tableType : TableType.values()) {
      String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(RAW_TABLE_NAME);
      String tableMetadataPath = "/tables/" + tableNameWithType + "/metadata";

      JsonNode jsonResponse =
          JsonUtils.stringToJsonNode(_webTarget.path(tableMetadataPath).request().get(String.class));
      TableMetadataInfo metadataInfo = JsonUtils.jsonNodeToObject(jsonResponse, TableMetadataInfo.class);
      assertThat(metadataInfo).isNotNull();
      assertThat(metadataInfo.getTableName()).isEqualTo(tableNameWithType);
      assertThat(metadataInfo.getColumnLengthMap()).isEmpty();
      assertThat(metadataInfo.getColumnCardinalityMap()).isEmpty();
      assertThat(metadataInfo.getColumnIndexSizeMap()).isEmpty();

      jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path(tableMetadataPath)
          .queryParam("columns", "column1")
          .queryParam("columns", "column2")
          .request()
          .get(String.class));
      metadataInfo = JsonUtils.jsonNodeToObject(jsonResponse, TableMetadataInfo.class);
      assertThat(metadataInfo.getColumnLengthMap()).hasSize(2);
      assertThat(metadataInfo.getColumnCardinalityMap()).hasSize(2);
      assertThat(metadataInfo.getColumnIndexSizeMap()).hasSize(2);
      assertThat(metadataInfo.getColumnIndexSizeMap().get("column1"))
          .containsKey(StandardIndexes.dictionary().getId());
      assertThat(metadataInfo.getColumnIndexSizeMap().get("column2"))
          .containsKey(StandardIndexes.forward().getId());
    }

    // No such table
    Response response = _webTarget.path("/tables/noSuchTable/metadata").request().get(Response.class);
    assertThat(response).isNotNull();
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testTableMetadataPreservesSegmentManagerCountWithoutImmutableSegments()
      throws Exception {
    TableDataManager original = _tableDataManagerMap.get(REALTIME_TABLE_NAME);
    TableDataManager tableDataManager = mock(TableDataManager.class);
    SegmentDataManager consumingSegment = mock(SegmentDataManager.class);
    SegmentDataManager unavailableSegment = mock(SegmentDataManager.class);
    when(consumingSegment.getReportableSegments()).thenReturn(List.of());
    when(unavailableSegment.getReportableSegments()).thenReturn(List.of());
    when(tableDataManager.acquireAllSegments()).thenReturn(List.of(consumingSegment, unavailableSegment));
    when(tableDataManager.getPartitionToPrimaryKeyCount()).thenReturn(Map.of());
    when(tableDataManager.getTableName()).thenReturn(REALTIME_TABLE_NAME);
    _tableDataManagerMap.put(REALTIME_TABLE_NAME, tableDataManager);
    try {
      String response = _webTarget.path("/tables/" + REALTIME_TABLE_NAME + "/metadata").request().get(String.class);
      TableMetadataInfo metadataInfo = JsonUtils.stringToObject(response, TableMetadataInfo.class);
      assertThat(metadataInfo.getNumSegments()).isEqualTo(2L);
    } finally {
      _tableDataManagerMap.put(REALTIME_TABLE_NAME, original);
    }
  }

  @Test
  public void testSegmentMetadata()
      throws Exception {
    IndexSegment defaultSegment = _realtimeIndexSegments.get(0);
    String segmentMetadataPath =
        "/tables/" + REALTIME_TABLE_NAME + "/segments/" + defaultSegment.getSegmentName() + "/metadata";

    JsonNode jsonResponse =
        JsonUtils.stringToJsonNode(_webTarget.path(segmentMetadataPath).request().get(String.class));
    SegmentMetadata segmentMetadata = defaultSegment.getSegmentMetadata();
    assertSegmentMetadata(jsonResponse, segmentMetadata);

    jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path(segmentMetadataPath)
        .queryParam("columns", "column1")
        .queryParam("columns", "column2")
        .request()
        .get(String.class));
    assertThat(jsonResponse.get("columns")).hasSize(2);
    assertThat(jsonResponse.get("indexes")).hasSize(2);
    assertThat(jsonResponse.get("columns").get(0).get("indexSizeMap")).isNotNull();
    assertThat(jsonResponse.get("columns").get(0).get("indexSizeMap").get("forward_index").asText())
        .isEqualTo("400008");
    assertThat(jsonResponse.get("columns").get(0).get("indexSizeMap").get("dictionary").asText()).isEqualTo("206384");
    assertThat(jsonResponse.get("columns").get(1).get("indexSizeMap")).isNotNull();
    assertThat(jsonResponse.get("columns").get(1).get("indexSizeMap").get("forward_index").asText())
        .isEqualTo("400008");
    assertThat(jsonResponse.get("columns").get(1).get("indexSizeMap").get("dictionary").asText()).isEqualTo("168976");
    assertThat(jsonResponse.get("indexes").get("column1").get("h3-index").asText()).isEqualTo("NO");
    assertThat(jsonResponse.get("indexes").get("column1").get("fst-index").asText()).isEqualTo("NO");
    assertThat(jsonResponse.get("indexes").get("column1").get("text-index").asText()).isEqualTo("NO");
    assertThat(jsonResponse.get("indexes").get("column2").get("h3-index").asText()).isEqualTo("NO");
    assertThat(jsonResponse.get("indexes").get("column2").get("fst-index").asText()).isEqualTo("NO");
    assertThat(jsonResponse.get("indexes").get("column2").get("text-index").asText()).isEqualTo("NO");

    jsonResponse = JsonUtils.stringToJsonNode(
        (_webTarget.path(segmentMetadataPath).queryParam("columns", "*").request().get(String.class)));
    int physicalColumnCount = defaultSegment.getPhysicalColumnNames().size();
    assertThat(jsonResponse.get("columns")).hasSize(physicalColumnCount);
    assertThat(jsonResponse.get("indexes")).hasSize(physicalColumnCount);

    Response response = _webTarget.path("/tables/UNKNOWN_TABLE/segments/" + defaultSegment.getSegmentName())
        .request()
        .get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());

    response =
        _webTarget.path("/tables/" + REALTIME_TABLE_NAME + "/segments/UNKNOWN_SEGMENT").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testSegmentsMetadata()
      throws Exception {
    IndexSegment defaultSegment = _realtimeIndexSegments.get(0);
    String segmentMetadataPath = "/tables/" + REALTIME_TABLE_NAME + "/segments/metadata";
    String segmentName = defaultSegment.getSegmentName();

    JsonNode jsonResponse = JsonUtils.stringToJsonNode(
        (_webTarget.path(segmentMetadataPath).queryParam("segmentsToInclude", segmentName)).request()
            .get(String.class));
    JsonNode jsonNode = jsonResponse.get(segmentName);
    SegmentMetadata segmentMetadata = defaultSegment.getSegmentMetadata();
    assertSegmentMetadata(jsonNode, segmentMetadata);

    jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path(segmentMetadataPath)
        .queryParam("columns", "column1")
        .queryParam("columns", "column2")
        .queryParam("segmentsToInclude", segmentName)
        .request()
        .get(String.class));
    jsonNode = jsonResponse.get(segmentName);
    assertThat(jsonNode.get("columns")).hasSize(2);
    assertThat(jsonNode.get("indexes")).hasSize(2);
    assertThat(jsonNode.get("columns").get(0).get("indexSizeMap")).isNotNull();
    assertThat(jsonNode.get("columns").get(1).get("indexSizeMap")).isNotNull();
    assertThat(jsonNode.get("indexes").get("column1").get("h3-index").asText()).isEqualTo("NO");
    assertThat(jsonNode.get("indexes").get("column1").get("fst-index").asText()).isEqualTo("NO");
    assertThat(jsonNode.get("indexes").get("column1").get("text-index").asText()).isEqualTo("NO");
    assertThat(jsonNode.get("indexes").get("column2").get("h3-index").asText()).isEqualTo("NO");
    assertThat(jsonNode.get("indexes").get("column2").get("fst-index").asText()).isEqualTo("NO");
    assertThat(jsonNode.get("indexes").get("column2").get("text-index").asText()).isEqualTo("NO");

    jsonResponse = JsonUtils.stringToJsonNode((_webTarget.path(segmentMetadataPath)
        .queryParam("columns", "*")
        .queryParam("segmentsToInclude", segmentName)
        .request()
        .get(String.class)));
    int physicalColumnCount = defaultSegment.getPhysicalColumnNames().size();
    jsonNode = jsonResponse.get(segmentName);
    assertThat(jsonNode.get("columns")).hasSize(physicalColumnCount);
    assertThat(jsonNode.get("indexes")).hasSize(physicalColumnCount);
  }

  private static void assertSegmentMetadata(JsonNode actual, SegmentMetadata expected) {
    assertThat(actual.get("segmentName").asText()).isEqualTo(expected.getName());
    assertThat(actual.get("crc").asLong()).isEqualTo(expected.getCrc());
    assertThat(actual.get("creationTimeMillis").asLong()).isEqualTo(expected.getIndexCreationTime());
    assertThat(actual.fieldNames()).toIterable()
        .contains("startTimeReadable", "endTimeReadable", "creationTimeReadable");
    assertThat(actual.get("columns")).isEmpty();
    assertThat(actual.get("indexes")).isEmpty();
  }

  @Test
  public void testSegmentCrcMetadata()
      throws Exception {
    String segmentsCrcPath = "/tables/" + REALTIME_TABLE_NAME + "/segments/crc";

    // Upload segments
    List<ImmutableSegment> immutableSegments = setUpSegments(REALTIME_TABLE_NAME, 2, _realtimeIndexSegments);

    // Trigger crc api to fetch crc information
    String response = _webTarget.path(segmentsCrcPath).request().get(String.class);
    JsonNode segmentsCrc = JsonUtils.stringToJsonNode(response);

    // Check that crc info is correct
    for (ImmutableSegment immutableSegment : immutableSegments) {
      String segmentName = immutableSegment.getSegmentName();
      long crc = immutableSegment.getSegmentMetadata().getCrc();
      assertThat(segmentsCrc.get(segmentName).asLong()).isEqualTo(crc);
    }
  }

  @Test
  public void testDownloadSegments()
      throws Exception {
    // Verify the content of the downloaded segment from a realtime table.
    downloadAndVerifySegmentContent(REALTIME_TABLE_NAME, _realtimeIndexSegments.get(0));
    // Verify the content of the downloaded segment from an offline table.
    downloadAndVerifySegmentContent(OFFLINE_TABLE_NAME, _offlineIndexSegments.get(0));

    // Verify non-existent table and segment download return NOT_FOUND status.
    Response response = _webTarget.path("/tables/UNKNOWN_REALTIME/segments/segmentname").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());

    response =
        _webTarget.path("/tables/" + REALTIME_TABLE_NAME + "/segments/UNKNOWN_SEGMENT").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testDownloadValidDocIdsSnapshot()
      throws Exception {
    // Verify the content of the downloaded snapshot from a realtime table.
    downLoadAndVerifyValidDocIdsSnapshotBitmap(REALTIME_TABLE_NAME,
        (ImmutableSegmentImpl) _realtimeIndexSegments.get(0));

    // Verify non-existent table and segment download return NOT_FOUND status.
    Response response =
        _webTarget.path("/segments/UNKNOWN_REALTIME/segmentname/validDocIdsBitmap").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());

    response =
        _webTarget.path(String.format("/segments/%s/%s/validDocIdsBitmap", REALTIME_TABLE_NAME, "UNKNOWN_SEGMENT"))
            .request()
            .get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testValidDocIdsMetadataPost()
      throws IOException {
    IndexSegment segment = _realtimeIndexSegments.get(0);
    // Verify the content of the downloaded snapshot from a realtime table.
    downLoadAndVerifyValidDocIdsSnapshotBitmap(REALTIME_TABLE_NAME, (ImmutableSegmentImpl) segment);

    List<String> segments = List.of(segment.getSegmentName());
    TableSegments tableSegments = new TableSegments(segments);
    String validDocIdsMetadataPath = "/tables/" + REALTIME_TABLE_NAME + "/validDocIdsMetadata";
    String response = _webTarget.path(validDocIdsMetadataPath)
        .queryParam("segmentNames", segment.getSegmentName())
        .request()
        .post(Entity.json(tableSegments), String.class);
    JsonNode validDocIdsMetadata = JsonUtils.stringToJsonNode(response).get(0);

    assertThat(validDocIdsMetadata.has("diagnostics")).isFalse();
    assertThat(validDocIdsMetadata.get("totalDocs").asInt()).isEqualTo(200000);
    assertThat(validDocIdsMetadata.get("totalValidDocs").asInt()).isEqualTo(8);
    assertThat(validDocIdsMetadata.get("totalInvalidDocs").asInt()).isEqualTo(199992);
    assertThat(validDocIdsMetadata.get("segmentCrc").asLong()).isEqualTo(segment.getSegmentMetadata().getCrc());
    assertThat(validDocIdsMetadata.get("validDocIdsType").asText()).isEqualTo("SNAPSHOT");
    assertThat(validDocIdsMetadata.get("segmentSizeInBytes").asLong())
        .isEqualTo(((ImmutableSegmentImpl) segment).getSegmentSizeBytes());
    assertThat(validDocIdsMetadata.has("segmentCreationTimeMillis")).isTrue();
    assertThat(validDocIdsMetadata.get("segmentCreationTimeMillis").asLong()).isPositive();
    JsonNode snapshotPass = validDocIdsMetadata.get("snapshotPass");
    assertThat(snapshotPass.get("segmentsCrc").asLong()).isEqualTo(1234L);
    assertThat(snapshotPass.get("numSegments").asInt()).isEqualTo(2);
    assertThat(snapshotPass.get("consistent").asBoolean()).isTrue();
    assertThat(snapshotPass.get("finishedAtMs").asLong()).isEqualTo(5678L);

    // Verify server status information
    assertThat(validDocIdsMetadata.has("serverStatus")).as("Server status should be included in response").isTrue();
    assertThat(validDocIdsMetadata.get("serverStatus").asText()).isEqualTo("NOT_STARTED");

    // In-memory bitmaps keep changing, so they carry no snapshot pass
    String inMemoryResponse = _webTarget.path(validDocIdsMetadataPath)
        .queryParam("segmentNames", segment.getSegmentName())
        .queryParam("validDocIdsType", ValidDocIdsType.IN_MEMORY.toString())
        .request()
        .post(Entity.json(tableSegments), String.class);
    assertThat(JsonUtils.stringToJsonNode(inMemoryResponse).get(0).has("snapshotPass")).isFalse();
  }

  @Test
  public void testValidDocIdsMetadataPostForSnapshotWithDelete()
      throws IOException {
    IndexSegment segment = _realtimeIndexSegments.get(0);
    // Verify the content of the downloaded snapshot from a realtime table.
    downLoadAndVerifyValidDocIdsSnapshotBitmap(REALTIME_TABLE_NAME, (ImmutableSegmentImpl) segment);

    List<String> segments = List.of(segment.getSegmentName());
    TableSegments tableSegments = new TableSegments(segments);
    String validDocIdsMetadataPath = "/tables/" + REALTIME_TABLE_NAME + "/validDocIdsMetadata";

    // Test the new SNAPSHOT_WITH_DELETE validDocIdsType
    String response = _webTarget.path(validDocIdsMetadataPath)
        .queryParam("segmentNames", segment.getSegmentName())
        .queryParam("validDocIdsType", ValidDocIdsType.SNAPSHOT_WITH_DELETE.toString())
        .request()
        .post(Entity.json(tableSegments), String.class);
    JsonNode validDocIdsMetadata = JsonUtils.stringToJsonNode(response).get(0);

    assertThat(validDocIdsMetadata.has("diagnostics")).isFalse();
    assertThat(validDocIdsMetadata.get("totalDocs").asInt()).isEqualTo(200000);
    assertThat(validDocIdsMetadata.get("totalValidDocs").asInt()).isEqualTo(8);
    assertThat(validDocIdsMetadata.get("totalInvalidDocs").asInt()).isEqualTo(199992);
    assertThat(validDocIdsMetadata.get("segmentCrc").asLong()).isEqualTo(segment.getSegmentMetadata().getCrc());
    assertThat(validDocIdsMetadata.get("validDocIdsType").asText()).isEqualTo("SNAPSHOT_WITH_DELETE");
    assertThat(validDocIdsMetadata.get("segmentSizeInBytes").asLong())
        .isEqualTo(((ImmutableSegmentImpl) segment).getSegmentSizeBytes());
    assertThat(validDocIdsMetadata.has("segmentCreationTimeMillis")).isTrue();
    assertThat(validDocIdsMetadata.get("segmentCreationTimeMillis").asLong()).isPositive();

    // Verify server status information
    assertThat(validDocIdsMetadata.has("serverStatus")).as("Server status should be included in response").isTrue();
    assertThat(validDocIdsMetadata.get("serverStatus").asText()).isEqualTo("NOT_STARTED");
  }

  @DataProvider
  public Object[][] diagnosticBitmapTypes() {
    return new Object[][] {{null}, {"SNAPSHOT"}, {"SNAPSHOT_WITH_DELETE"}, {"IN_MEMORY"}, {"IN_MEMORY_WITH_DELETE"}};
  }

  @Test(dataProvider = "diagnosticBitmapTypes")
  public void testValidDocIdsMetadataDiagnostics(String bitmapType)
      throws IOException {
    ImmutableSegmentImpl segment = (ImmutableSegmentImpl) _realtimeIndexSegments.get(0);
    downLoadAndVerifyValidDocIdsSnapshotBitmap(REALTIME_TABLE_NAME, segment);
    // Upgrade both legacy fixtures to real persisted captures, without changing the live bitmaps.
    DocIdsSnapshot.Trigger trigger = new DocIdsSnapshot.Trigger("testTable__0__2__0", "123");
    Map<String, DocIdsSnapshot.DocIdsType> fileTypes =
        Map.of(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, DocIdsSnapshot.DocIdsType.VALID_DOC_IDS,
            V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, DocIdsSnapshot.DocIdsType.QUERYABLE_DOC_IDS);
    for (Map.Entry<String, DocIdsSnapshot.DocIdsType> fileType : fileTypes.entrySet()) {
      ThreadSafeMutableRoaringBitmap bitmap =
          new ThreadSafeMutableRoaringBitmap(segment.loadDocIdsFromSnapshot(fileType.getKey()));
      ThreadSafeMutableRoaringBitmap.CardinalityAndBytes docIds = bitmap.getBytesAndCardinality();
      segment.persistDocIdsSnapshot(fileType.getKey(), docIds,
          DocIdsSnapshot.metadata(docIds, fileType.getValue(), trigger));
    }
    long beforeRequest = System.currentTimeMillis();
    String response = _webTarget.path("/tables/" + REALTIME_TABLE_NAME + "/validDocIdsMetadata")
        .queryParam("validDocIdsType", bitmapType)
        .request().post(Entity.json(new TableSegments(List.of(segment.getSegmentName()))), String.class);
    long afterRequest = System.currentTimeMillis();
    JsonNode metadata = JsonUtils.stringToJsonNode(response).get(0);
    assertThat(metadata.get("totalValidDocs").asInt()).isEqualTo(8);
    String expectedType = bitmapType != null ? bitmapType : "SNAPSHOT";
    assertThat(metadata.get("validDocIdsType").asText()).isEqualTo(expectedType);
    if (expectedType.startsWith("IN_MEMORY")) {
      assertThat(metadata.has("diagnostics")).isFalse();
      return;
    }
    JsonNode diagnostics = metadata.get("diagnostics");
    String file = expectedType.equals("SNAPSHOT") ? V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME
        : V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME;
    long capturedAt = segment.loadDocIdsSnapshot(file).metadata().snapshotCapturedAtMs();
    assertThat(diagnostics.get("snapshotCapturedAtMs").asLong()).isEqualTo(capturedAt);
    assertThat(diagnostics.get("snapshotAgeMs").asLong())
        .isBetween(beforeRequest - capturedAt, afterRequest - capturedAt);
    assertThat(diagnostics.get("snapshotConsumingSegmentName").asText()).isEqualTo(trigger.consumingSegmentName());
    assertThat(diagnostics.get("snapshotConsumedUpToOffset").asText()).isEqualTo(trigger.consumedUpToOffset());
    assertThat(diagnostics.get("docIdsType").asText())
        .isEqualTo(expectedType.equals("SNAPSHOT") ? "VALID_DOC_IDS" : "QUERYABLE_DOC_IDS");
    assertThat(diagnostics.get("docIdsCrc").asLong())
        .isEqualTo(expectedType.equals("SNAPSHOT") ? 4200314552L : 569535174L);
  }

  // Verify metadata file from segments.
  private void downloadAndVerifySegmentContent(String tableNameWithType, IndexSegment segment)
      throws IOException, ConfigurationException {
    String segmentPath = "/segments/" + tableNameWithType + "/" + segment.getSegmentName();

    File segmentDir = new File(_tableDataManagerMap.get(tableNameWithType).getTableDataDir(), segment.getSegmentName());
    // The fixture loads without an instance config; create the local serving sidecar to test its tar exclusion.
    try (SegmentMetadataImpl mappedMetadata = SegmentMetadataImpl.loadMapped(segmentDir)) {
      assertThat(mappedMetadata.isMapped()).isTrue();
    }
    assertThat(new File(segmentDir, "segment_metadata.bin")).isFile();
    File temporarySidecar = new File(segmentDir, ".segment_metadata.test.tmp");
    Files.writeString(temporarySidecar.toPath(), "in progress");

    // Download the segment and save to a temp local file.
    Response response;
    try {
      response = _webTarget.path(segmentPath).request().get(Response.class);
    } finally {
      Files.deleteIfExists(temporarySidecar.toPath());
    }
    assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    File segmentFile = response.readEntity(File.class);

    File tempMetadataDir = new File(_tempDir, "segment_metadata");
    FileUtils.forceMkdir(tempMetadataDir);

    // Extract metadata.properties
    TarCompressionUtils.untarOneFile(segmentFile, V1Constants.MetadataKeys.METADATA_FILE_NAME,
        new File(tempMetadataDir, V1Constants.MetadataKeys.METADATA_FILE_NAME));

    // Extract creation.meta
    TarCompressionUtils.untarOneFile(segmentFile, V1Constants.SEGMENT_CREATION_META,
        new File(tempMetadataDir, V1Constants.SEGMENT_CREATION_META));

    assertThatThrownBy(() -> TarCompressionUtils.untarOneFile(segmentFile, "segment_metadata.bin",
        new File(tempMetadataDir, "sidecar")))
        .isInstanceOf(IOException.class);
    assertThatThrownBy(() -> TarCompressionUtils.untarOneFile(segmentFile, temporarySidecar.getName(),
        new File(tempMetadataDir, "temporary-sidecar")))
        .isInstanceOf(IOException.class);

    // Load segment metadata
    SegmentMetadataImpl metadata = new SegmentMetadataImpl(tempMetadataDir);
    assertThat(metadata.getTableName()).isEqualTo(TableNameBuilder.extractRawTableName(tableNameWithType));

    FileUtils.forceDelete(tempMetadataDir);
  }

  private void downLoadAndVerifyValidDocIdsSnapshotBitmap(String tableNameWithType, ImmutableSegmentImpl segment)
      throws IOException {
    String snapshotPath = "/segments/" + tableNameWithType + "/" + segment.getSegmentName() + "/validDocIdsBitmap";

    PartitionUpsertMetadataManager upsertMetadataManager = mock(PartitionUpsertMetadataManager.class);
    when(upsertMetadataManager.getLastSnapshotPass()).thenReturn(new SnapshotPass(1234L, 2, true, 5678L));
    ThreadSafeMutableRoaringBitmap validDocIds = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap queryableDocIds = new ThreadSafeMutableRoaringBitmap();
    ThreadSafeMutableRoaringBitmap validDocIdsOnDiskBitmap = new ThreadSafeMutableRoaringBitmap();

    int[] docIds = new int[]{1, 4, 6, 10, 15, 17, 18, 20};
    for (int docId : docIds) {
      validDocIds.add(docId);
      queryableDocIds.add(docId + 1);
      validDocIdsOnDiskBitmap.add(docId + 2);
    }
    segment.enableUpsert(upsertMetadataManager, validDocIds, queryableDocIds);
    File validDocIdsOnDiskBitmapFile =
        new File(SegmentDirectoryPaths.findSegmentDirectory(segment.getSegmentMetadata().getIndexDir()),
            V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    FileUtils.writeByteArrayToFile(validDocIdsOnDiskBitmapFile,
        RoaringBitmapUtils.serialize(validDocIdsOnDiskBitmap.getMutableRoaringBitmap()));

    // Create the queryableDocIds snapshot file needed for SNAPSHOT_WITH_DELETE
    File queryableDocIdsOnDiskBitmapFile =
        new File(SegmentDirectoryPaths.findSegmentDirectory(segment.getSegmentMetadata().getIndexDir()),
            V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    FileUtils.writeByteArrayToFile(queryableDocIdsOnDiskBitmapFile,
        RoaringBitmapUtils.serialize(queryableDocIds.getMutableRoaringBitmap()));

    // Check no type (default should be validDocIdsSnapshot)
    ValidDocIdsBitmapResponse response = _webTarget.path(snapshotPath).request().get(ValidDocIdsBitmapResponse.class);
    assertBitmapResponse(response, segment, validDocIdsOnDiskBitmap);

    // Check snapshot type
    response = _webTarget.path(snapshotPath)
        .queryParam("validDocIdsType", ValidDocIdsType.SNAPSHOT.toString())
        .request()
        .get(ValidDocIdsBitmapResponse.class);
    assertBitmapResponse(response, segment, validDocIdsOnDiskBitmap);

    // Check onHeap type
    response = _webTarget.path(snapshotPath)
        .queryParam("validDocIdsType", ValidDocIdsType.IN_MEMORY.toString())
        .request()
        .get(ValidDocIdsBitmapResponse.class);
    assertBitmapResponse(response, segment, validDocIds);

    // Check onHeapWithDelete type
    response = _webTarget.path(snapshotPath)
        .queryParam("validDocIdsType", ValidDocIdsType.IN_MEMORY_WITH_DELETE.toString())
        .request()
        .get(ValidDocIdsBitmapResponse.class);
    assertBitmapResponse(response, segment, queryableDocIds);
  }

  private static void assertBitmapResponse(ValidDocIdsBitmapResponse response, ImmutableSegmentImpl segment,
      ThreadSafeMutableRoaringBitmap expectedDocIds) {
    assertThat(response).isNotNull();
    assertThat(response.getSegmentCrc()).isEqualTo(Long.toString(segment.getSegmentMetadata().getCrc()));
    assertThat(response.getSegmentName()).isEqualTo(segment.getSegmentName());
    assertThat(response.getBitmap()).isNotNull();
    assertThat(new ImmutableRoaringBitmap(ByteBuffer.wrap(response.getBitmap())).toMutableRoaringBitmap())
        .isEqualTo(expectedDocIds.getMutableRoaringBitmap());
  }

  @Test
  public void testValidDocIdsBitmapForSnapshotWithDelete()
      throws IOException {
    IndexSegment segment = _realtimeIndexSegments.get(0);
    // Verify the content of the downloaded snapshot from a realtime table.
    downLoadAndVerifyValidDocIdsSnapshotBitmap(REALTIME_TABLE_NAME, (ImmutableSegmentImpl) segment);

    String validDocIdsBitmapPath =
        "/segments/" + REALTIME_TABLE_NAME + "/" + segment.getSegmentName() + "/validDocIdsBitmap";

    // Test validDocIdsBitmap endpoint with SNAPSHOT_WITH_DELETE validDocIdsType
    ValidDocIdsBitmapResponse response = _webTarget.path(validDocIdsBitmapPath)
        .queryParam("validDocIdsType", ValidDocIdsType.SNAPSHOT_WITH_DELETE.toString())
        .request()
        .get(ValidDocIdsBitmapResponse.class);

    assertThat(response).isNotNull();
    assertThat(response.getSegmentCrc())
        .isEqualTo(Long.toString(_realtimeIndexSegments.get(0).getSegmentMetadata().getCrc()));
    assertThat(response.getSegmentName()).isEqualTo(segment.getSegmentName());
    assertThat(response.getValidDocIdsType()).isEqualTo(ValidDocIdsType.SNAPSHOT_WITH_DELETE);
    assertThat(response.getBitmap()).isNotNull();
  }

  @Test
  public void testUploadSegments()
      throws Exception {
    setUpSegment(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME_FOR_UPLOAD_SUCCESS, null, _realtimeIndexSegments);
    setUpSegment(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME_FOR_UPLOAD_FAILURE, null, _realtimeIndexSegments);

    // Verify segment uploading succeed.
    Response response = _webTarget.path(
            String.format("/segments/%s/%s/upload", REALTIME_TABLE_NAME, LLC_SEGMENT_NAME_FOR_UPLOAD_SUCCESS))
        .request()
        .post(null);
    assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    assertThat(response.readEntity(String.class)).isEqualTo(SEGMENT_DOWNLOAD_URL);

    // Verify bad request: table type is offline
    response = _webTarget.path(
            String.format("/segments/%s/%s/upload", OFFLINE_TABLE_NAME, _offlineIndexSegments.get(0).getSegmentName()))
        .request()
        .post(null);
    assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());

    // Verify bad request: segment is not low level consumer segment
    response = _webTarget.path(
            String.format("/segments/%s/%s/upload", REALTIME_TABLE_NAME,
                _realtimeIndexSegments.get(0).getSegmentName()))
        .request()
        .post(null);
    assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());

    // Verify non-existent segment uploading fail with NOT_FOUND status.
    response = _webTarget.path(
            String.format("/segments/%s/%s_dummy/upload", RAW_TABLE_NAME, LLC_SEGMENT_NAME_FOR_UPLOAD_SUCCESS))
        .request()
        .post(null);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());

    // Verify fail to upload segment to segment store with internal server error.
    response =
        _webTarget.path(String.format("/segments/%s/%s/upload", RAW_TABLE_NAME, LLC_SEGMENT_NAME_FOR_UPLOAD_FAILURE))
            .request()
            .post(null);
    assertThat(response.getStatus()).isEqualTo(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
  }

  @Test
  public void testOfflineTableSegmentMetadata()
      throws Exception {
    IndexSegment defaultSegment = _offlineIndexSegments.get(0);
    String segmentMetadataPath =
        "/tables/" + OFFLINE_TABLE_NAME + "/segments/" + defaultSegment.getSegmentName() + "/metadata";

    JsonNode jsonResponse =
        JsonUtils.stringToJsonNode(_webTarget.path(segmentMetadataPath).request().get(String.class));

    SegmentMetadata segmentMetadata = defaultSegment.getSegmentMetadata();
    assertSegmentMetadata(jsonResponse, segmentMetadata);

    jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path(segmentMetadataPath)
        .queryParam("columns", "column1")
        .queryParam("columns", "column2")
        .request()
        .get(String.class));
    assertThat(jsonResponse.get("columns")).hasSize(2);
    assertThat(jsonResponse.get("indexes")).hasSize(2);
    assertThat(jsonResponse.get("star-tree-index")).isEmpty();

    jsonResponse = JsonUtils.stringToJsonNode(
        (_webTarget.path(segmentMetadataPath).queryParam("columns", "*").request().get(String.class)));
    int physicalColumnCount = defaultSegment.getPhysicalColumnNames().size();
    assertThat(jsonResponse.get("columns")).hasSize(physicalColumnCount);
    assertThat(jsonResponse.get("indexes")).hasSize(physicalColumnCount);

    Response response = _webTarget.path("/tables/UNKNOWN_TABLE/segments/" + defaultSegment.getSegmentName())
        .request()
        .get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());

    response =
        _webTarget.path("/tables/" + REALTIME_TABLE_NAME + "/segments/UNKNOWN_SEGMENT").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testGetTableMetadataCompressionStatsDisabled()
      throws Exception {
    String tableName = "compressionStatsDisabledEndpoint_OFFLINE";
    List<ImmutableSegment> segments = new ArrayList<>();
    addTable(tableName);
    TableDataManager tableDataManager = _tableDataManagerMap.get(tableName);
    ImmutableSegment trackedSegment = setUpSegment(tableName, null, "tracked", segments, true);
    assertThat(trackedSegment.getSegmentMetadata().getColumnMetadataMap().values())
        .anyMatch(column -> column.getRawForwardIndexUncompressedValueSizeInBytes() >= 0
            || column.getDictionaryEncodedUncompressedValueSizeInBytes() >= 0, "has uncompressed value size");

    try {
      TableSegments request = new TableSegments(List.of(trackedSegment.getSegmentName()));
      JsonNode jsonResponse = JsonUtils.stringToJsonNode(_webTarget.path("/tables/" + tableName + "/compression-stats")
          .queryParam("includeColumnCompressionStats", "true")
          .request()
          .post(Entity.json(request), String.class));
      ServerCompressionStatsResponse response =
          JsonUtils.jsonNodeToObject(jsonResponse, ServerCompressionStatsResponse.class);

      assertThat(response).isNotNull();
      assertThat(response.getSegmentCompressionStats()).hasSize(1);
      SegmentCompressionStatsContribution contribution = response.getSegmentCompressionStats().get(0);
      assertThat(contribution.isComplete()).isFalse();
      assertThat(contribution.getUncompressedValueSizeInBytes()).isEqualTo(-1);
      assertThat(contribution.getForwardIndexAndDictionaryStorageSizeInBytes()).isEqualTo(-1);
      assertThat(contribution.getColumnCompressionStats()).isNull();
    } finally {
      tableDataManager.offloadSegment(trackedSegment.getSegmentName());
      tableDataManager.shutDown();
      _tableDataManagerMap.remove(tableName);
    }
  }

  @Test
  public void testGetCompressionStatsWithMissingSegmentList()
      throws Exception {
    JsonNode jsonResponse = JsonUtils.stringToJsonNode(
        _webTarget.path("/tables/" + OFFLINE_TABLE_NAME + "/compression-stats")
            .request()
            .post(Entity.json("{}"), String.class));
    ServerCompressionStatsResponse response =
        JsonUtils.jsonNodeToObject(jsonResponse, ServerCompressionStatsResponse.class);

    assertThat(response).isNotNull();
    assertThat(response.getSegmentCompressionStats()).isEmpty();
  }

  @Test
  public void testGetTableMetadataMixedDictRawCodec()
      throws Exception {
    // Regression test: when tracked segments use dictionary and raw encoding for the same column, both encoding
    // contributions must be preserved.
    String mixedTableName = "mixedDictRaw_OFFLINE";
    List<ImmutableSegment> mixedSegments = new ArrayList<>();
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      GenericRow row = new GenericRow();
      row.putValue("column1", i);
      row.putValue("column2", "value_" + i);
      rows.add(row);
    }
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TableNameBuilder.extractRawTableName(mixedTableName))
        .addSingleValueDimension("column1", DataType.INT)
        .addSingleValueDimension("column2", DataType.STRING)
        .build();

    // Segment 1: dictionary-encoded with tracked uncompressed value bytes.
    File tableDataDir = new File(_tempDir, mixedTableName);
    TableConfig dictTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(mixedTableName).build();
    dictTableConfig.getIndexingConfig().setCompressionStatsEnabled(true);
    SegmentGeneratorConfig dictConfig = new SegmentGeneratorConfig(dictTableConfig, schema);
    dictConfig.setOutDir(tableDataDir.getAbsolutePath());
    dictConfig.setSegmentName("mixedDictRaw_dict");
    SegmentIndexCreationDriver dictDriver = new SegmentIndexCreationDriver(dictConfig,
        new GenericRowRecordReader(rows));
    dictDriver.build();
    ImmutableSegment dictSegment =
        ImmutableSegmentLoader.load(new File(tableDataDir, dictDriver.getSegmentName()), ReadMode.mmap);
    mixedSegments.add(dictSegment);

    // Segment 2: raw-encoded for column1 and column2
    TableConfig rawTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(mixedTableName)
        .setNoDictionaryColumns(List.of("column1", "column2"))
        .setFieldConfigList(List.of(new FieldConfig("column1", EncodingType.RAW, List.of(), CompressionCodec.LZ4, null),
            new FieldConfig("column2", EncodingType.RAW, List.of(), CompressionCodec.LZ4, null)))
        .build();
    rawTableConfig.getIndexingConfig().setCompressionStatsEnabled(true);
    SegmentGeneratorConfig rawConfig = new SegmentGeneratorConfig(rawTableConfig, schema);
    rawConfig.setOutDir(tableDataDir.getAbsolutePath());
    rawConfig.setSegmentName("mixedDictRaw_raw");
    SegmentIndexCreationDriver rawDriver = new SegmentIndexCreationDriver(rawConfig, new GenericRowRecordReader(rows));
    rawDriver.build();
    ImmutableSegment rawSegment =
        ImmutableSegmentLoader.load(new File(tableDataDir, rawDriver.getSegmentName()), ReadMode.mmap);
    for (String column : List.of("column1", "column2")) {
      assertThat(rawSegment.getSegmentMetadata().getColumnMetadataFor(column).hasDictionary()).isFalse();
      assertThat(rawSegment.getSegmentMetadata().getColumnMetadataFor(column).getRawForwardIndexChunkCompressionType())
          .isEqualTo(ChunkCompressionType.LZ4);
      assertThat(
          rawSegment.getSegmentMetadata().getColumnMetadataFor(column).getRawForwardIndexUncompressedValueSizeInBytes())
          .isPositive();
    }
    mixedSegments.add(rawSegment);

    // Register the table with compressionStatsEnabled=true
    addTable(mixedTableName);
    IndexingConfig tableIndexingConfig = new IndexingConfig();
    tableIndexingConfig.setCompressionStatsEnabled(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(mixedTableName).build();
    tableConfig.setIndexingConfig(tableIndexingConfig);
    _tableDataManagerMap.get(mixedTableName).updateCachedTableConfigAndSchema(tableConfig, null);
    for (ImmutableSegment seg : mixedSegments) {
      _tableDataManagerMap.get(mixedTableName).addSegment(seg);
    }

    try {
      JsonNode jsonResponse = JsonUtils.stringToJsonNode(
          _webTarget.path("/tables/" + mixedTableName + "/compression-stats")
              .queryParam("columns", "column1")
              .queryParam("columns", "column2")
              .queryParam("includeColumnCompressionStats", "true")
              .request()
              .post(Entity.json(new TableSegments(List.of(dictSegment.getSegmentName(), rawSegment.getSegmentName()))),
                  String.class));
      ServerCompressionStatsResponse compressionResponse =
          JsonUtils.jsonNodeToObject(jsonResponse, ServerCompressionStatsResponse.class);

      assertThat(compressionResponse).isNotNull();
      for (String column : List.of("column1", "column2")) {
        boolean sawDictionary = false;
        boolean sawRaw = false;
        for (SegmentCompressionStatsContribution segmentStats : compressionResponse.getSegmentCompressionStats()) {
          Map<String, ColumnCompressionStatsContribution> columnStats = segmentStats.getColumnCompressionStats();
          assertThat(columnStats).isNotNull();
          for (ColumnCompressionStatsContribution.EncodingContribution encoding : columnStats.get(column)
              .getEncodingBreakdown()) {
            sawDictionary |=
                encoding.getEncoding() == EncodingType.DICTIONARY && encoding.getChunkCompressionType() == null;
            sawRaw |= encoding.getEncoding() == EncodingType.RAW
                && encoding.getChunkCompressionType() == ChunkCompressionType.LZ4;
          }
        }
        assertThat(sawDictionary).isTrue();
        assertThat(sawRaw).isTrue();
      }

      JsonNode filteredResponse = JsonUtils.stringToJsonNode(
          _webTarget.path("/tables/" + mixedTableName + "/compression-stats")
              .queryParam("columns", "column1")
              .queryParam("includeColumnCompressionStats", "true")
              .request()
              .post(Entity.json(new TableSegments(List.of(dictSegment.getSegmentName(), rawSegment.getSegmentName()))),
                  String.class));
      ServerCompressionStatsResponse filteredInfo =
          JsonUtils.jsonNodeToObject(filteredResponse, ServerCompressionStatsResponse.class);
      for (SegmentCompressionStatsContribution segmentStats : filteredInfo.getSegmentCompressionStats()) {
        assertThat(segmentStats.getColumnCompressionStats()).containsOnlyKeys("column1");
      }
    } finally {
      for (ImmutableSegment seg : mixedSegments) {
        seg.offload();
        seg.destroy();
      }
      _tableDataManagerMap.remove(mixedTableName);
    }
  }

  /// `GET /tables/{table}/metadata?columns=*` intersects the column sets of all segments. The first segment's
  /// `getAllColumns()` is a view of that segment's own metadata, so intersecting in place would delete every column a
  /// later segment lacks from the serving segment, and schema evolution makes that the normal case. Three segments
  /// with pairwise different column sets lose a column on every iteration order if the view is narrowed in place.
  @Test
  public void testTableMetadataWithAllColumnsLeavesSegmentColumnsIntact()
      throws Exception {
    String tableName = "columnSetTable_OFFLINE";
    List<ImmutableSegment> segments = new ArrayList<>();
    addTable(tableName);
    try {
      segments.add(buildSegment(tableName, "allColumns", List.of("column1", "column2", "column3")));
      segments.add(buildSegment(tableName, "noColumn2", List.of("column1", "column3")));
      segments.add(buildSegment(tableName, "noColumn3", List.of("column1", "column2")));
      Map<String, Set<String>> columnsBefore = new HashMap<>();
      for (ImmutableSegment segment : segments) {
        _tableDataManagerMap.get(tableName).addSegment(segment);
        columnsBefore.put(segment.getSegmentName(), Set.copyOf(segment.getColumnNames()));
      }

      String response = _webTarget.path("/tables/" + tableName + "/metadata").queryParam("columns", "*").request()
          .get(String.class);
      TableMetadataInfo metadata = JsonUtils.stringToObject(response, TableMetadataInfo.class);

      // The response covers the column every segment has ...
      assertThat(metadata.getColumnLengthMap()).containsKey("column1");
      // ... and computing it left every segment's own column set untouched
      for (ImmutableSegment segment : segments) {
        String segmentName = segment.getSegmentName();
        Set<String> expected = columnsBefore.get(segmentName);
        assertThat(Set.copyOf(segment.getColumnNames())).as(segmentName).isEqualTo(expected);
        assertThat(Set.copyOf(segment.getSegmentMetadata().getAllColumns())).as(segmentName).isEqualTo(expected);
        assertThat(Set.copyOf(segment.getSegmentMetadata().getSchema().getColumnNames())).as(segmentName)
            .isEqualTo(expected);
      }
    } finally {
      for (ImmutableSegment segment : segments) {
        segment.offload();
        segment.destroy();
      }
      _tableDataManagerMap.remove(tableName);
    }
  }

  private ImmutableSegment buildSegment(String tableNameWithType, String segmentName, List<String> columns)
      throws Exception {
    Schema.SchemaBuilder schemaBuilder =
        new Schema.SchemaBuilder().setSchemaName(TableNameBuilder.extractRawTableName(tableNameWithType));
    for (String column : columns) {
      schemaBuilder.addSingleValueDimension(column, DataType.INT);
    }
    List<GenericRow> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      GenericRow row = new GenericRow();
      for (String column : columns) {
        row.putValue(column, i);
      }
      rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(
        new TableConfigBuilder(TableType.OFFLINE).setTableName(tableNameWithType).build(), schemaBuilder.build());
    config.setOutDir(new File(_tempDir, tableNameWithType).getAbsolutePath());
    config.setSegmentName(segmentName);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return ImmutableSegmentLoader.load(new File(config.getOutDir(), driver.getSegmentName()), ReadMode.mmap);
  }

  // Override to use data with delete records
  @Override
  protected String getAvroFileName() {
    return "data/test_data_with_delete.avro";
  }
}
