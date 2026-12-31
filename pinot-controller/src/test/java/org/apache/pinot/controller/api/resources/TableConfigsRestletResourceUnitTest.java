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

import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AllowAllAccessFactory;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.spi.config.TableConfigs;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableCustomConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.zookeeper.data.Stat;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;


/// Verifies that grouped table updates retain the schema and table versions used to build their candidates.
public class TableConfigsRestletResourceUnitTest {
  @Test
  public void testUpdateRejectsConcurrentMigration()
      throws Exception {
    Schema schema = schema();
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName("events").build();
    TableConfigs configs = new TableConfigs("events", schema, table, null);
    TableConfigsRestletResource resource = resource();
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    when(manager.hasOfflineTable("events")).thenReturn(true);
    when(manager.getTableConfigForUpdate("events_OFFLINE")).thenReturn(ImmutablePair.of(table, 5));
    when(manager.getSchemaWithVersion("events")).thenReturn(ImmutablePair.of(schema, 3));
    doThrow(new ConcurrentModificationException("Migration changed metadata"))
        .when(manager).updateTableConfigsAtomically(any(Schema.class), eq(3), anyMap(),
            eq(Map.of(TableType.OFFLINE, 5)), eq(false), eq(false), eq(0));
    ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
        () -> resource.updateConfig("events", "ALL", false, false, configs.toJsonString(), mock(HttpHeaders.class)));
    assertEquals(failure.getResponse().getStatus(), 409);
    verify(manager).updateTableConfigsAtomically(any(Schema.class), eq(3), anyMap(),
        eq(Map.of(TableType.OFFLINE, 5)), eq(false), eq(false), eq(0));
  }

  @Test
  public void testHybridUpdateChecksGenerationBeforeSiblingCreate()
      throws Exception {
    Schema schema = schema();
    TableConfig offline = new TableConfigBuilder(TableType.OFFLINE).setTableName("events")
        .setTimeColumnName("ts").build();
    TableConfig realtime = new TableConfigBuilder(TableType.REALTIME).setTableName("events")
        .setTimeColumnName("ts").build();
    TableConfigs configs = new TableConfigs("events", schema, offline, realtime);
    TableConfigsRestletResource resource = resource();
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    when(manager.hasRealtimeTable("events")).thenReturn(true);
    when(manager.getConfigMigrationGeneration("events")).thenReturn(7);
    try (MockedStatic<ZKMetadataProvider> metadata = mockStatic(ZKMetadataProvider.class)) {
      when(manager.getSchemaWithVersion("events")).thenReturn(ImmutablePair.of(schema, 3));
      when(manager.getTableConfigForUpdate("events_REALTIME"))
          .thenReturn(ImmutablePair.of(realtime, 5));
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(schema, 3));

      resource.updateConfig("events", "ALL", false, false, configs.toJsonString(), mock(HttpHeaders.class));

      verify(manager).addTable(any(TableConfig.class), eq(List.of()), eq(3), eq(7));
      verify(manager).updateTableConfigsAtomically(any(Schema.class), eq(3), anyMap(),
          eq(Map.of(TableType.REALTIME, 5)), eq(false), eq(false), eq(7));
    }
  }

  @Test
  public void testInvalidOfflineAdditionRejectsGroupedEditsBeforeWrite()
      throws Exception {
    TableConfigsRestletResource resource = resource();
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    when(manager.hasRealtimeTable("events")).thenReturn(true);
    when(manager.getSchemaWithVersion("events")).thenReturn(ImmutablePair.of(schema(), 3));
    TableConfig stored = new TableConfigBuilder(TableType.REALTIME).setTableName("events")
        .setBrokerTenant("broker").setTimeColumnName("ts")
        .setRetentionTimeUnit("DAYS").setRetentionTimeValue("7").build();
    when(manager.getTableConfigForUpdate("events_REALTIME")).thenReturn(ImmutablePair.of(stored, 5));
    doCallRealMethod().when(manager).validateTableAddition(any(), any());
    doCallRealMethod().when(manager).validateTableTenantConfig(any());
    when(manager.getInstancesWithTag("broker_BROKER")).thenReturn(List.of("broker"));
    TableConfig offline = new TableConfigBuilder(TableType.OFFLINE).setTableName("events")
        .setTimeColumnName("ts").setBrokerTenant("broker").setServerTenant("missing").build();
    TableConfig realtime = new TableConfigBuilder(TableType.REALTIME).setTableName("events")
        .setBrokerTenant("broker").setTimeColumnName("ts")
        .setRetentionTimeUnit("DAYS").setRetentionTimeValue("30").build();
    Schema edited = schema();
    edited.setDescription("should not commit");
    String body = new TableConfigs("events", edited, offline, realtime).toJsonString();
    ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
        () -> resource.updateConfig("events", "ALL", false, false, body, mock(HttpHeaders.class)));
    assertEquals(failure.getResponse().getStatus(), 400);
    verify(manager).getInstancesWithTag("missing_OFFLINE");
    verify(manager, never()).updateTableConfigsAtomically(any(), anyInt(), anyMap(), anyMap(),
        eq(false), eq(false), anyInt());
    verify(manager, never()).addTable(any(), any(), anyInt(), anyInt());
  }

  @Test
  public void testSchemaPutAndOverrideRejectStaleSnapshot()
      throws Exception {
    PinotSchemaRestletResource resource = new PinotSchemaRestletResource();
    PinotHelixResourceManager manager = mock(PinotHelixResourceManager.class);
    resource._pinotHelixResourceManager = manager;
    resource._controllerConf = new ControllerConf();
    resource._controllerMetrics = mock(ControllerMetrics.class);
    resource._accessControlFactory = new AllowAllAccessFactory();
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/schemas"));
    when(manager.getTableCache()).thenReturn(mock(TableCache.class));
    var snapshot = new PinotHelixResourceManager.SchemaSnapshot(schema(), 3, 7);
    when(manager.getSchemaForUpdate("events")).thenReturn(snapshot);
    doThrow(new ConcurrentModificationException()).when(manager)
        .updateSchema(any(), eq(false), eq(false), eq(snapshot));
    doThrow(new ConcurrentModificationException()).when(manager).addSchema(any(), eq(true), eq(false), eq(snapshot));
    String body = schema().toSingleLineJsonString();
    HttpHeaders headers = mock(HttpHeaders.class);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.updateSchema("events", false, false, headers, body)).getResponse().getStatus(), 409);
    assertEquals(expectThrows(ControllerApplicationException.class,
        () -> resource.addSchema(true, false, body, headers, request)).getResponse().getStatus(), 409);
  }

  @Test
  public void testInvalidRealtimeTenantDoesNotLeavePartialHybridCreate()
      throws Exception {
    TableConfigsRestletResource resource = resource();
    resource._accessControlFactory = new AllowAllAccessFactory();
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/tableConfigs"));
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    doCallRealMethod().when(manager).validateTableAddition(any(), any());
    doCallRealMethod().when(manager).validateTableTenantConfig(any());
    when(manager.getInstancesWithTag("broker_BROKER")).thenReturn(List.of("broker"));
    when(manager.getInstancesWithTag("server_OFFLINE")).thenReturn(List.of("offline"));
    when(manager.getInstancesWithTag("server_REALTIME")).thenReturn(List.of("realtime"));
    Schema schema = schema();
    TableConfig offline = new TableConfigBuilder(TableType.OFFLINE).setTableName("events")
        .setTimeColumnName("ts").setBrokerTenant("broker").setServerTenant("server").build();
    TableConfig realtime = new TableConfigBuilder(TableType.REALTIME).setTableName("events")
        .setTimeColumnName("ts").setBrokerTenant("broker").setServerTenant("missing").build();
    TableConfigs configs = new TableConfigs("events", schema, offline, realtime);
    HttpHeaders headers = mock(HttpHeaders.class);
    ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
        () -> resource.addConfig(configs.toJsonString(), "ALL", true, headers, request));
    assertEquals(failure.getResponse().getStatus(), 400);
    verify(manager, never()).addSchema(any(), eq(false), eq(false));
    verify(manager, never()).addTable(any(), any(), anyInt(), anyInt());

    realtime.setTenantConfig(offline.getTenantConfig());
    try (MockedStatic<ZKMetadataProvider> metadata = mockStatic(ZKMetadataProvider.class)) {
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(schema, 0));
      resource.addConfig(configs.toJsonString(), "ALL", true, headers, request);
      verify(manager).addSchema(any(), eq(false), eq(false));
      verify(manager).addTable(any(), any(), eq(0), eq(0));
      verify(manager).addTable(any(), any(), eq(0), eq(1));
    }
  }

  @Test
  public void testCreateConflictPreservesConcurrentTableAndSchema()
      throws Exception {
    Schema schema = schema();
    TableConfig offline = new TableConfigBuilder(TableType.OFFLINE).setTableName("events").build();
    TableConfigsRestletResource resource = resource();
    resource._accessControlFactory = new AllowAllAccessFactory();
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/tableConfigs"));
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    doThrow(new ConcurrentModificationException("Schema changed during table creation"))
        .when(manager).addTable(any(TableConfig.class), eq(List.of()), eq(0), eq(0));
    try (MockedStatic<ZKMetadataProvider> metadata = mockStatic(ZKMetadataProvider.class)) {
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(schema, 0));

      ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
          () -> resource.addConfig(new TableConfigs("events", schema, offline, null).toJsonString(), "ALL", true,
              mock(HttpHeaders.class), request));

      assertEquals(failure.getResponse().getStatus(), 409);
      verify(manager).addSchema(any(Schema.class), eq(false), eq(false));
      verify(manager, never()).deleteRealtimeTable("events");
      verify(manager, never()).deleteOfflineTable("events");
      verify(manager, never()).deleteSchema("events");
    }
  }

  @Test
  public void testExplicitUpdatesRepairUnreadableTableAtStoredVersion()
      throws Exception {
    Schema schema = schema();
    TableConfig broken = new TableConfigBuilder(TableType.OFFLINE).setTableName("events").build();
    broken.setCustomConfig(new TableCustomConfig(Map.of("key", "${MISSING_TABLE_REPAIR_TEST_VALUE}")));
    TableConfig replacement = new TableConfigBuilder(TableType.OFFLINE).setTableName("events").build();
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> store = mock(ZkHelixPropertyStore.class);
    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig("events_OFFLINE");
    when(store.get(eq(tablePath), any(Stat.class), eq(AccessOption.PERSISTENT))).thenAnswer(invocation -> {
      invocation.<Stat>getArgument(1).setVersion(9);
      return TableConfigSerDeUtils.toZNRecord(broken);
    });
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema("events");
    when(store.get(eq(schemaPath), any(Stat.class), eq(AccessOption.PERSISTENT))).thenAnswer(invocation -> {
      invocation.<Stat>getArgument(1).setVersion(4);
      return SchemaSerDeUtils.toZNRecord(schema);
    });
    assertNull(ZKMetadataProvider.getTableConfigWithVersion(store, "events_OFFLINE"));

    TableConfigsRestletResource groupedResource = resource();
    PinotHelixResourceManager manager = groupedResource._pinotHelixResourceManager;
    var schemaSnapshot = ZKMetadataProvider.getSchemaWithVersion(store, "events");
    var tableSnapshot = ZKMetadataProvider.getTableConfigForUpdate(store, "events_OFFLINE");
    when(manager.getSchemaWithVersion("events")).thenReturn(schemaSnapshot);
    when(manager.getTableConfigForUpdate("events_OFFLINE")).thenReturn(tableSnapshot);
    when(manager.hasTable("events_OFFLINE")).thenReturn(true);
    when(manager.hasOfflineTable("events")).thenReturn(true);
    PinotTableRestletResource tableResource = new PinotTableRestletResource();
    tableResource._pinotHelixResourceManager = manager;
    tableResource._controllerConf = groupedResource._controllerConf;
    tableResource._controllerMetrics = groupedResource._controllerMetrics;
    tableResource.updateTableConfig("events", "ALL", false, null, replacement.toJsonString());
    verify(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(9), eq(4), eq(0));

    groupedResource.updateConfig("events", "ALL", false, false,
        new TableConfigs("events", schema, replacement, null).toJsonString(), mock(HttpHeaders.class));
    verify(manager).updateTableConfigsAtomically(any(Schema.class), eq(4), anyMap(),
        eq(Map.of(TableType.OFFLINE, 9)), eq(false), eq(false), eq(0));
    verify(manager, never()).addTable(any(TableConfig.class), any(), anyInt(), anyInt());
  }

  private static Schema schema() {
    return new Schema.SchemaBuilder().setSchemaName("events")
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addSingleValueDimension("raw", DataType.STRING)
        .addSingleValueDimension("derived", DataType.STRING).build();
  }

  private static TableConfigsRestletResource resource() {
    TableConfigsRestletResource resource = new TableConfigsRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    when(resource._pinotHelixResourceManager.getTableCache()).thenReturn(mock(TableCache.class));
    resource._controllerMetrics = mock(ControllerMetrics.class);
    resource._controllerConf = new ControllerConf();
    return resource;
  }
}
