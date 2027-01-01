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
package org.apache.pinot.controller.api.resources;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.InputStream;
import java.net.URI;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.common.utils.http.HttpClient;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.WatermarkInductionResult;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigValidator;
import org.apache.pinot.spi.config.table.TableConfigValidatorRegistry;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.ConfigValidationException;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamMetadata;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class PinotTableRestletResourceTest {

  @Test
  public void testCopyTablePayloadCredentialOverridesRoundTrip()
      throws Exception {
    String passwordPointer = "/ingestionConfig/streamIngestionConfig/streamConfigMaps/0/password~1value";
    Map<String, String> overrides = new HashMap<>();
    overrides.put(passwordPointer, "literal-password");
    overrides.put("/ingestionConfig/streamIngestionConfig/streamConfigMaps/0/sasl.jaas.config",
        "example.LoginModule required password=literal-jaas;");
    CopyTablePayload payload = new CopyTablePayload("http://localhost:9000", Map.of("Authorization", "header"),
        "brokerTenant", "serverTenant", Map.of("source_REALTIME", "target_REALTIME"), overrides);

    CopyTablePayload roundTripped = JsonUtils.stringToObject(JsonUtils.objectToString(payload),
        CopyTablePayload.class);

    assertEquals(roundTripped.getSourceClusterUri(), payload.getSourceClusterUri());
    assertEquals(roundTripped.getHeaders(), payload.getHeaders());
    assertEquals(roundTripped.getBrokerTenant(), payload.getBrokerTenant());
    assertEquals(roundTripped.getServerTenant(), payload.getServerTenant());
    assertEquals(roundTripped.getTagPoolReplacementMap(), payload.getTagPoolReplacementMap());
    assertEquals(roundTripped.getCredentialOverrides(), overrides);
    assertEquals(roundTripped.getCredentialOverrides().get(passwordPointer), "literal-password");
  }

  @Test
  public void testTableUpdateRejectsMetadataChangedDuringValidation()
      throws Exception {
    String tableName = "concurrentMigration";
    String tableNameWithType = tableName + "_OFFLINE";
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
    Schema schema = new Schema.SchemaBuilder().setSchemaName(tableName)
        .addSingleValueDimension("raw", DataType.STRING).build();
    PinotHelixResourceManager manager = mock(PinotHelixResourceManager.class);
    when(manager.hasTable(tableNameWithType)).thenReturn(true);
    PinotTableRestletResource resource = new PinotTableRestletResource();
    resource._pinotHelixResourceManager = manager;
    resource._controllerConf = new ControllerConf();
    resource._controllerMetrics = mock(ControllerMetrics.class);
    AtomicInteger schemaVersion = new AtomicInteger(3);
    AtomicInteger tableVersion = new AtomicInteger(5);
    AtomicBoolean prepared = new AtomicBoolean();
    doAnswer(invocation -> {
      prepared.set(true);
      return null;
    }).when(manager).prepareTableConfigUpdate(tableNameWithType);
    doThrow(new ConcurrentModificationException("Table or schema changed during validation"))
        .when(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(5), eq(3), eq(0));
    try (MockedStatic<TableConfigValidationUtils> validation = mockStatic(TableConfigValidationUtils.class)) {
      when(manager.getSchemaWithVersion(tableName))
          .thenAnswer(invocation -> {
            assertTrue(prepared.get(), "Promotion must precede validation snapshots");
            return ImmutablePair.of(schema, schemaVersion.get());
          });
      when(manager.getTableConfigForUpdate(tableNameWithType))
          .thenAnswer(invocation -> {
            assertTrue(prepared.get(), "Promotion must precede validation snapshots");
            return ImmutablePair.of(table, tableVersion.get());
          });
      validation.when(() -> TableConfigValidationUtils.validateTableConfig(any(TableConfig.class), same(schema),
          isNull(), same(manager), same(resource._controllerConf), isNull(), same(table), eq(true)))
          .thenAnswer(invocation -> {
            // A migration commits after the REST request captured the metadata used for validation.
            schemaVersion.incrementAndGet();
            tableVersion.incrementAndGet();
            return null;
          });

      ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
          () -> resource.updateTableConfig(tableName, null, false, null, table.toJsonString()));

      assertEquals(failure.getResponse().getStatus(), 409);
      assertEquals(schemaVersion.get(), 4);
      assertEquals(tableVersion.get(), 6);
      verify(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(5), eq(3), eq(0));
      verify(manager).getSchemaWithVersion(tableName);
      verify(manager).getTableConfigForUpdate(tableNameWithType);
    }
  }

  @DataProvider
  public Object[][] changedSchema() {
    return new Object[][]{{true}, {false}};
  }

  @Test(dataProvider = "changedSchema")
  public void testCopyTableUsesValidatedSchemaAndWatermarks(boolean changedSchema)
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("events").addSingleValueDimension("raw", DataType.BOOLEAN)
        .build();
    Schema storedSchema = changedSchema
        ? new Schema.SchemaBuilder().setSchemaName("events").addSingleValueDimension("raw", DataType.STRING).build()
        : schema;
    TableConfig table = new TableConfigBuilder(TableType.REALTIME).setTableName("events").setStreamConfigs(
        Map.of("streamType", "kafka", "stream.kafka.topic.name", "events", "stream.kafka.decoder.class.name",
            "decoder")).build();
    CopyTablePayload payload = new CopyTablePayload("http://source:9000", null, "broker", "server", null);
    HttpClient client = mock(HttpClient.class);
    when(client.sendGetRequest(any(URI.class), isNull())).thenReturn(
        new SimpleHttpResponse(200, schema.toSingleLineJsonString()),
        new SimpleHttpResponse(200, "{\"watermarks\":[{\"partitionGroupId\":0,\"sequenceNumber\":2,\"offset\":10}]}"));
    when(client.sendGetRequest(any(URI.class), argThat(headers -> headers != null && headers.containsKey("Accept"))))
        .thenReturn(new SimpleHttpResponse(200, JsonUtils.objectToString(Map.of("REALTIME", table))));
    PinotTableRestletResource resource = new PinotTableRestletResource();
    PinotHelixResourceManager manager = mock(PinotHelixResourceManager.class);
    when(manager.getConfigMigrationGeneration("events")).thenReturn(7);
    resource._pinotHelixResourceManager = manager;
    doAnswer(invocation -> {
      invocation.<Schema>getArgument(0).updateBooleanFieldsIfNeeded(storedSchema);
      return null;
    }).when(manager).addSchema(any(Schema.class), eq(true), eq(false));
    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    when(manager.getRealtimeSegmentManager()).thenReturn(segmentManager);
    when(segmentManager.getPartitionCountMap(anyList())).thenReturn(Map.of(0, 1));
    try (MockedStatic<HttpClient> http = mockStatic(HttpClient.class, CALLS_REAL_METHODS);
        MockedStatic<TableConfigValidationUtils> validation = mockStatic(TableConfigValidationUtils.class);
        MockedStatic<ZKMetadataProvider> metadata = mockStatic(ZKMetadataProvider.class)) {
      http.when(HttpClient::getInstance).thenReturn(client);
      validation.when(() -> TableConfigValidationUtils.getValidatedSchemaVersion(any(), any())).thenCallRealMethod();
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(storedSchema, 3));

      if (changedSchema) {
        ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
            () -> resource.copyTable("events", JsonUtils.objectToString(payload), false, false, null));
        assertEquals(failure.getResponse().getStatus(), 409);
        verify(manager, never()).addTable(any(TableConfig.class), anyList(), anyInt(), anyInt());
      } else {
        resource.copyTable("events", JsonUtils.objectToString(payload), false, false, null);
        verify(manager).addTable(any(TableConfig.class), argThat(streams -> streams.size() == 1
            && streams.get(0).getPartitionGroupMetadataList().get(0).getSequenceNumber() == 2), eq(3), eq(7));
      }
    }
  }

  @Test
  public void testTweakRealtimeTableConfig() throws Exception {
    try (InputStream inputStream = Thread.currentThread().getContextClassLoader()
        .getResourceAsStream("table/table_config_with_instance_assignment.json")) {
      ObjectNode tableConfig = (ObjectNode) JsonUtils.inputStreamToJsonNode(inputStream);

      String brokerTenant = "testBroker";
      String serverTenant = "testServer";
      CopyTablePayload copyTablePayload = new CopyTablePayload("http://localhost:9000", null, brokerTenant,
          serverTenant, Map.of("server1_REALTIME", "testServer_REALTIME"));
      PinotTableRestletResource.tweakRealtimeTableConfig(tableConfig, copyTablePayload);

      assertEquals(tableConfig.get("tenants").get("broker").asText(), brokerTenant);
      assertEquals(tableConfig.get("tenants").get("server").asText(), serverTenant);
      assertEquals(tableConfig.path("instanceAssignmentConfigMap").path("CONSUMING").path("tagPoolConfig").path("tag")
          .asText(), serverTenant + "_REALTIME");
    }
  }

  @Test
  public void testGetStreamMetadataList()
      throws Exception {
    StreamConfig streamConfig0 = Mockito.mock(StreamConfig.class);
    StreamConfig streamConfig1 = Mockito.mock(StreamConfig.class);

    Map<Integer, Integer> streamPartitionCountMap = Map.of(0, 4, 1, 8);
    PinotLLCRealtimeSegmentManager realtimeSegmentManager = Mockito.mock(PinotLLCRealtimeSegmentManager.class);
    Mockito.when(realtimeSegmentManager.getPartitionCountMap(Mockito.anyList())).thenReturn(streamPartitionCountMap);
    PinotHelixResourceManager pinotHelixResourceManager = Mockito.mock(PinotHelixResourceManager.class);
    Mockito.when(pinotHelixResourceManager.getRealtimeSegmentManager()).thenReturn(realtimeSegmentManager);
    PinotTableRestletResource resource = new PinotTableRestletResource();
    resource._pinotHelixResourceManager = pinotHelixResourceManager;

    List<StreamMetadata> streamMetadataList = resource.getStreamMetadataList(List.of(streamConfig0, streamConfig1),
        new WatermarkInductionResult(List.of(
            new WatermarkInductionResult.Watermark(1, 3, 101L),
            new WatermarkInductionResult.Watermark(0, 2, 100L),
            new WatermarkInductionResult.Watermark(10000, 5, 200L))));

    assertEquals(streamMetadataList.size(), 2);

    // List is ordered by streamConfigIndex (0, 1)
    StreamMetadata streamMetadata0 = streamMetadataList.get(0);
    assertEquals(streamMetadata0.getStreamConfig(), streamConfig0);
    assertEquals(streamMetadata0.getNumPartitions(), 4);
    assertEquals(streamMetadata0.getPartitionGroupMetadataList().size(), 2);
    assertEquals(streamMetadata0.getPartitionGroupMetadataList().get(0).getPartitionGroupId(), 1);
    assertEquals(((LongMsgOffset) streamMetadata0.getPartitionGroupMetadataList().get(0).getStartOffset()).getOffset(),
        101L);
    assertEquals(streamMetadata0.getPartitionGroupMetadataList().get(0).getSequenceNumber(), 3);
    assertEquals(streamMetadata0.getPartitionGroupMetadataList().get(1).getPartitionGroupId(), 0);
    assertEquals(((LongMsgOffset) streamMetadata0.getPartitionGroupMetadataList().get(1).getStartOffset()).getOffset(),
        100L);
    assertEquals(streamMetadata0.getPartitionGroupMetadataList().get(1).getSequenceNumber(), 2);

    StreamMetadata streamMetadata1 = streamMetadataList.get(1);
    assertEquals(streamMetadata1.getStreamConfig(), streamConfig1);
    assertEquals(streamMetadata1.getNumPartitions(), 8);
    assertEquals(streamMetadata1.getPartitionGroupMetadataList().size(), 1);
    assertEquals(streamMetadata1.getPartitionGroupMetadataList().get(0).getPartitionGroupId(), 10000);
    assertEquals(((LongMsgOffset) streamMetadata1.getPartitionGroupMetadataList().get(0).getStartOffset()).getOffset(),
        200L);
    assertEquals(streamMetadata1.getPartitionGroupMetadataList().get(0).getSequenceNumber(), 5);
  }

  @Test
  public void testValidateMaterializedViewRequiresSourceRead() {
    PinotTableRestletResource resource = new PinotTableRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    when(resource._pinotHelixResourceManager.getActualTableName("orders", null)).thenReturn("orders");
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public boolean hasAccess(String tableName, AccessType accessType, HttpHeaders headers, String endpointUrl) {
        return !"orders".equals(tableName);
      }
    });
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName("daily")
        .setTaskConfig(new TableTaskConfig(Map.of(MaterializedViewTask.TASK_TYPE,
            Map.of(MaterializedViewTask.DEFINED_SQL_KEY, "SELECT count(*) FROM orders")))).build();
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/tables/validate"));

    ControllerApplicationException denied = expectThrows(ControllerApplicationException.class,
        () -> resource.checkTableConfig(config.toJsonString(), null, mock(HttpHeaders.class), request));
    assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(resource._pinotHelixResourceManager, never()).getTableSchema(config.getTableName());
  }

  @Test
  public void testValidateConfigRunsRegisteredValidators()
      throws Exception {
    String tableName = "preflightRegistryTest";
    String tableNameWithType = tableName + "_OFFLINE";

    // Real schema + real table config keep the validate/apply parity check honest.
    Schema schema = new Schema.SchemaBuilder().setSchemaName(tableName)
        .addSingleValueDimension("d1", FieldSpec.DataType.STRING).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();

    PinotHelixResourceManager helixResourceManager = Mockito.mock(PinotHelixResourceManager.class);
    Mockito.when(helixResourceManager.getTableSchema(tableNameWithType)).thenReturn(schema);
    Mockito.when(helixResourceManager.getTableConfig(tableNameWithType)).thenReturn(null);

    PinotTableRestletResource resource = new PinotTableRestletResource();
    resource._pinotHelixResourceManager = helixResourceManager;

    TableConfigValidator rejecting = (tc, s) -> {
      throw new ConfigValidationException("rejected-by-registry-probe");
    };
    TableConfigValidatorRegistry.register(rejecting);
    try {
      // Without the registry hookup at the preflight, this call would return a validation response; with it,
      // the registered validator's rejection propagates as a BAD_REQUEST wrapping the probe's message.
      ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
          () -> resource.validateConfig(tableConfig, null));
      assertNotNull(e.getMessage());
      assertTrue(e.getMessage().contains("rejected-by-registry-probe"),
          "Preflight should surface the registered validator's rejection message. Actual: " + e.getMessage());
    } finally {
      TableConfigValidatorRegistry.unregister(rejecting);
    }
  }
}
