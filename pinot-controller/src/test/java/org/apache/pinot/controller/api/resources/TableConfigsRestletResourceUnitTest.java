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
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;


/// Verifies that grouped table updates retain the schema and table versions used to build their candidates.
public class TableConfigsRestletResourceUnitTest {
  @DataProvider
  public Object[][] migrationInterleavings() {
    return new Object[][]{{true}, {false}};
  }

  // Intentionally exercises legacy schema transforms that the migration moves into table configs.
  @SuppressWarnings("deprecation")
  @Test(dataProvider = "migrationInterleavings")
  public void testUpdateRejectsConcurrentMigration(boolean beforeSchemaCapture)
      throws Exception {
    Schema schema = schema();
    schema.getFieldSpecFor("derived").setTransformFunction("lower(raw)");
    Schema migratedSchema = Schema.fromString(schema.toSingleLineJsonString());
    migratedSchema.getFieldSpecFor("derived").setTransformFunction(null);
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName("events").build();
    TableConfigs configs = new TableConfigs("events", schema, table, null);
    TableConfigsRestletResource resource = resource();
    PinotHelixResourceManager manager = resource._pinotHelixResourceManager;
    when(manager.hasOfflineTable("events")).thenReturn(true);
    doThrow(new ConcurrentModificationException("Migration changed metadata"))
        .when(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(5), eq(3), eq(0));

    try (MockedStatic<ZKMetadataProvider> metadata = mockStatic(ZKMetadataProvider.class)) {
      metadata.when(() -> ZKMetadataProvider.getTableConfigForUpdate(null, "events_OFFLINE"))
          .thenReturn(ImmutablePair.of(table, 5));
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(beforeSchemaCapture ? migratedSchema : schema, 3));
      ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
          () -> resource.updateConfig("events", "ALL", false, false, configs.toJsonString(), mock(HttpHeaders.class)));
      assertEquals(failure.getResponse().getStatus(), 409);
      if (beforeSchemaCapture) {
        verify(manager, never()).updateTableConfig(any(TableConfig.class), anyBoolean(), anyInt(), anyInt(), anyInt());
      } else {
        verify(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(5), eq(3), eq(0));
      }
    }
  }

  @Test
  public void testHybridUpdateChecksGenerationAdvancedBySiblingCreate()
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
      metadata.when(() -> ZKMetadataProvider.getTableConfigForUpdate(null, "events_REALTIME"))
          .thenReturn(ImmutablePair.of(realtime, 5));
      metadata.when(() -> ZKMetadataProvider.getSchemaWithVersion(null, "events"))
          .thenReturn(ImmutablePair.of(schema, 3));

      resource.updateConfig("events", "ALL", false, false, configs.toJsonString(), mock(HttpHeaders.class));

      verify(manager).addTable(any(TableConfig.class), eq(List.of()), eq(3), eq(7));
      verify(manager).updateTableConfig(any(TableConfig.class), eq(false), eq(5), eq(3), eq(8));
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
    when(manager.getPropertyStore()).thenReturn(store);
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
    verify(manager, times(2)).updateTableConfig(any(TableConfig.class), eq(false), eq(9), eq(4), eq(0));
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
    resource._controllerMetrics = mock(ControllerMetrics.class);
    resource._controllerConf = new ControllerConf();
    return resource;
  }
}
