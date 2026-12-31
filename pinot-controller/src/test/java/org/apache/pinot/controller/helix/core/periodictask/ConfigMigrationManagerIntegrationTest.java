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
package org.apache.pinot.controller.helix.core.periodictask;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.helix.AccessOption;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.helix.ZkMultiWriteBuilder;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.segment.local.recordtransformer.ExpressionTransformer;
import org.apache.pinot.segment.local.utils.migration.DefaultConfigMigrationRegistry;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeFieldSpec;
import org.apache.pinot.spi.data.TimeGranularitySpec;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.apache.zookeeper.data.Stat;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Exercises warning-only and opted-in migration through the real controller resource manager and ZooKeeper store.
// Legacy APIs are deliberately used to reproduce definitions stored by older Pinot versions.
@SuppressWarnings({"deprecation", "removal"})
@Test(groups = "stateless")
public class ConfigMigrationManagerIntegrationTest extends ControllerTest {
  private static final String TABLE_NAME = "migrationDefinition";
  private static final String TABLE_NAME_WITH_TYPE = TableNameBuilder.OFFLINE.tableNameWithType(TABLE_NAME);
  private static final String REPLICATION_TEMPLATE = "${pinot.migration.test.replication:1}";

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    properties.put(ControllerConf.ControllerPeriodicTasksConf.CONFIG_MIGRATION_INITIAL_DELAY_SECONDS, 3600);
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    startZk();
    startController();
    addFakeBrokerInstancesToAutoJoinHelixCluster(1, true);
    addFakeServerInstancesToAutoJoinHelixCluster(1, true);
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    stopFakeInstances();
    stopController();
    stopZk();
  }

  @Test
  public void testMaskedLiteralRemainsExecutableAsSchemaTransform()
      throws Exception {
    String name = "maskedLiteralMigration";
    Schema schema = new Schema.SchemaBuilder().setSchemaName(name)
        .addSingleValueDimension("masked", DataType.STRING).build();
    String expression = "concat(raw, 'password=*****')";
    schema.getFieldSpecFor("masked").setTransformFunction(expression);
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(name).build();
    _helixResourceManager.addTable(table);
    String tableName = table.getTableName();
    var before = _helixResourceManager.getSchemaWithVersion(name);
    enabledMigrationManager(_helixResourceManager).processTable(tableName, new ConfigMigrationManager.Context());

    var stored = _helixResourceManager.getSchemaWithVersion(name);
    assertEquals(stored.getRight(), before.getRight());
    assertEquals(stored.getLeft().getFieldSpecFor("masked").getTransformFunction(), expression);
    GenericRow row = new GenericRow();
    row.putValue("raw", "prefix:");
    new ExpressionTransformer(_helixResourceManager.getTableConfig(tableName), stored.getLeft()).transform(row);
    assertEquals(row.getValue("masked"), "prefix:password=*****");
  }

  @Test
  public void testUnreadableHybridCounterpartPreservesSchemaTransforms()
      throws Exception {
    String schemaName = "unreadableHybridMigration";
    String offlineTableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(schemaName);
    String realtimePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(realtimeTableName);
    Schema originalSchema = new Schema.SchemaBuilder().setSchemaName(schemaName)
        .addSingleValueDimension("country", DataType.STRING).build();
    originalSchema.getFieldSpecFor("country").setTransformFunction("lower(rawCountry)");
    ZKMetadataProvider.setSchema(_propertyStore, originalSchema);
    TableConfig legacyTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
        .setSegmentPushType("APPEND").build();
    _helixResourceManager.addTable(legacyTable);
    ZNRecord unreadableCounterpart = new ZNRecord(realtimeTableName);
    assertTrue(_propertyStore.set(realtimePath, unreadableCounterpart, AccessOption.PERSISTENT));
    var schemaBefore = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName);
    ConfigMigrationManager manager = enabledMigrationManager(_helixResourceManager);
    try {
      manager.processTable(offlineTableName, new ConfigMigrationManager.Context());
      assertEquals(ZKMetadataProvider.getSchemaWithVersion(_propertyStore, schemaName), schemaBefore);
      assertEquals(_propertyStore.get(realtimePath, null, AccessOption.PERSISTENT), unreadableCounterpart);
      TableConfig migratedTable = ZKMetadataProvider.getTableConfig(_propertyStore, offlineTableName, false, false);
      assertNotNull(migratedTable);
      assertNull(migratedTable.getValidationConfig().getSegmentPushType());
      assertEquals(migratedTable.getIngestionConfig().getBatchIngestionConfig().getSegmentIngestionType(), "APPEND");
      assertNull(migratedTable.getIngestionConfig().getTransformConfigs());

      assertTrue(_propertyStore.remove(realtimePath, AccessOption.PERSISTENT));
      manager.processTable(offlineTableName, new ConfigMigrationManager.Context());
      assertNull(ZKMetadataProvider.getSchema(_propertyStore, schemaName).getFieldSpecFor("country")
          .getTransformFunction());
      assertEquals(ZKMetadataProvider.getTableConfig(_propertyStore, offlineTableName, false, false)
          .getIngestionConfig().getTransformConfigs(),
          List.of(new TransformConfig("country", "lower(rawCountry)", true)));
    } finally {
      _propertyStore.remove(realtimePath, AccessOption.PERSISTENT);
    }
  }

  @Test
  public void testTableMigrationRejectsRecreatedTable()
      throws Exception {
    String schemaName = "recreatedDuringMigration";
    String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(schemaName)
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS").build();
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    TableConfig original = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName).setTimeColumnName("ts")
        .setRetentionTimeValue("7").setRetentionTimeUnit("DAYS").setSegmentPushType("APPEND").build();
    _helixResourceManager.addTable(original);
    PinotHelixResourceManager migration = spy(_helixResourceManager);
    doAnswer(invocation -> {
      _helixResourceManager.deleteOfflineTable(schemaName);
      waitForEVToDisappear(tableName);
      TableConfig replacement = new TableConfig(original);
      replacement.getValidationConfig().setRetentionTimeValue("365");
      _helixResourceManager.addTable(replacement);
      assertEquals(ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName).getRight().intValue(),
          invocation.<Integer>getArgument(2).intValue());
      return invocation.callRealMethod();
    }).when(migration).updateTableConfigForMigration(any(), any(), anyInt(), anyInt());

    enabledMigrationManager(migration).processTable(tableName, new ConfigMigrationManager.Context());
    var persisted = ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, tableName);
    assertEquals(persisted.getRight().intValue(), 0);
    assertEquals(persisted.getLeft().getValidationConfig().getRetentionTimeValue(), "365");
    assertEquals(persisted.getLeft().getValidationConfig().getSegmentPushType(), "APPEND");
  }

  @Test
  public void testMigrationNotificationsPreserveNewerReplication()
      throws Exception {
    for (boolean migrateSchema : List.of(false, true)) {
      String schemaName = "migrationReplication" + migrateSchema;
      String tableName = TableNameBuilder.OFFLINE.tableNameWithType(schemaName);
      Schema schema = new Schema.SchemaBuilder().setSchemaName(schemaName)
          .addSingleValueDimension("country", DataType.STRING).build();
      if (migrateSchema) {
        schema.getFieldSpecFor("country").setTransformFunction("lower(rawCountry)");
      }
      ZKMetadataProvider.setSchema(_propertyStore, schema);
      TableConfig original = new TableConfigBuilder(TableType.OFFLINE).setTableName(schemaName)
          .setNumReplicas(1).setSegmentPushType("APPEND").build();
      _helixResourceManager.addTable(original);
      PinotHelixResourceManager migration = spy(_helixResourceManager);
      doAnswer(invocation -> {
        ZkMultiWriteBuilder transaction = spy(_helixResourceManager.multiWriteZK());
        doAnswer(execute -> {
          execute.callRealMethod();
          // A normal operator update completes between the migration commit and its notifications.
          TableConfig latest = _helixResourceManager.getTableConfig(tableName);
          latest.getValidationConfig().setReplication("2");
          _helixResourceManager.updateTableConfig(latest, false);
          return null;
        }).when(transaction).execute();
        return transaction;
      }).when(migration).multiWriteZK();

      enabledMigrationManager(migration).processTable(tableName, new ConfigMigrationManager.Context());
      TableConfig stored = _helixResourceManager.getTableConfig(tableName);
      assertNull(stored.getValidationConfig().getSegmentPushType());
      assertEquals(stored.getReplication(), 2);
      assertEquals(_helixAdmin.getResourceIdealState(getHelixClusterName(), tableName).getReplicas(), "2");
    }
  }

  private ConfigMigrationManager enabledMigrationManager(PinotHelixResourceManager resourceManager) {
    ConfigMigrationManager manager = new ConfigMigrationManager(resourceManager,
        _controllerStarter.getLeadControllerManager(), new ControllerConf(), _controllerStarter.getControllerMetrics(),
        DefaultConfigMigrationRegistry.create());
    String autoUpdateKey = ControllerConf.ControllerPeriodicTasksConf.CONFIG_MIGRATION_AUTO_UPDATE_ENABLED;
    manager.onChange(Set.of(autoUpdateKey), Map.of(autoUpdateKey, "true"));
    return manager;
  }

  @Test
  public void testWarningOnlyThenOptedInUpdatesBothStoredDefinitions()
      throws Exception {
    Schema legacySchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("country", DataType.STRING).build();
    legacySchema.getFieldSpecFor("country").setTransformFunction("lower(rawCountry)");
    legacySchema.addField(new TimeFieldSpec(
        new TimeGranularitySpec(DataType.LONG, TimeUnit.SECONDS, "eventTimeSeconds"),
        new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "eventTime")));
    legacySchema.getTimeFieldSpec().setTransformFunction("fromEpochSeconds(\"eventTimeSeconds\")");
    // New REST submissions reject TIME; direct persistence reproduces an existing legacy schema.
    ZKMetadataProvider.setSchema(_propertyStore, legacySchema);
    IngestionConfig overrides = new IngestionConfig();
    overrides.setTransformConfigs(List.of(new TransformConfig("country", "upper(rawCountry)")));
    TableConfig legacyTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIngestionConfig(overrides).setTimeColumnName("eventTime").setSegmentPushType("APPEND")
        .setSegmentPushFrequency("HOURLY").build();
    _helixResourceManager.addTable(legacyTable);
    legacyTable.getValidationConfig().setReplication(REPLICATION_TEMPLATE);
    assertTrue(ZKMetadataProvider.setTableConfig(_propertyStore, legacyTable, -1));

    String tablePath = ZKMetadataProvider.constructPropertyStorePathForResourceConfig(TABLE_NAME_WITH_TYPE);
    String schemaPath = ZKMetadataProvider.constructPropertyStorePathForSchema(TABLE_NAME);
    Stat tableBefore = new Stat();
    Stat schemaBefore = new Stat();
    ZNRecord tableRecord = _propertyStore.get(tablePath, tableBefore, AccessOption.PERSISTENT);
    ZNRecord schemaRecord = _propertyStore.get(schemaPath, schemaBefore, AccessOption.PERSISTENT);
    ControllerMetrics metrics = _controllerStarter.getControllerMetrics();
    long tableRecommendations = metrics.getMeteredTableValue(TABLE_NAME_WITH_TYPE,
        ControllerMeter.CONFIG_MIGRATION_RECOMMENDED).count();
    long schemaRecommendations = metrics.getMeteredTableValue(TABLE_NAME,
        ControllerMeter.SCHEMA_MIGRATION_RECOMMENDED).count();

    TestUtils.waitForCondition(() -> {
      if (metrics.getMeteredTableValue(TABLE_NAME_WITH_TYPE,
          ControllerMeter.CONFIG_MIGRATION_RECOMMENDED).count() > tableRecommendations
          && metrics.getMeteredTableValue(TABLE_NAME,
              ControllerMeter.SCHEMA_MIGRATION_RECOMMENDED).count() > schemaRecommendations) {
        return true;
      }
      runPeriodicTask(ConfigMigrationManager.TASK_NAME, TABLE_NAME, TableType.OFFLINE);
      return false;
    }, 500, 10_000, "Warning-only scan did not report both definitions", null);

    Stat tableAfterWarning = new Stat();
    Stat schemaAfterWarning = new Stat();
    assertEquals(_propertyStore.get(tablePath, tableAfterWarning, AccessOption.PERSISTENT), tableRecord);
    assertEquals(_propertyStore.get(schemaPath, schemaAfterWarning, AccessOption.PERSISTENT), schemaRecord);
    assertEquals(tableAfterWarning.getVersion(), tableBefore.getVersion());
    assertEquals(schemaAfterWarning.getVersion(), schemaBefore.getVersion());
    updateClusterConfig(Map.of(ControllerConf.ControllerPeriodicTasksConf.CONFIG_MIGRATION_AUTO_UPDATE_ENABLED,
        "true"));
    TestUtils.waitForCondition(() -> {
      if (ZKMetadataProvider.getTableConfigWithVersion(_propertyStore, TABLE_NAME_WITH_TYPE, false, false)
          .getRight() > tableBefore.getVersion()
          && ZKMetadataProvider.getSchemaWithVersion(_propertyStore, TABLE_NAME).getRight()
              > schemaBefore.getVersion()) {
        return true;
      }
      runPeriodicTask(ConfigMigrationManager.TASK_NAME, TABLE_NAME, TableType.OFFLINE);
      return false;
    }, 500, 10_000, "Cluster config did not enable schema and table updates without a restart", null);

    var storedTable = ZKMetadataProvider.getTableConfigWithVersion(
        _propertyStore, TABLE_NAME_WITH_TYPE, false, false);
    var storedSchema = ZKMetadataProvider.getSchemaWithVersion(_propertyStore, TABLE_NAME);
    assertNotNull(storedTable);
    assertNotNull(storedSchema);
    assertEquals(storedTable.getRight().intValue(), tableBefore.getVersion() + 1);
    assertEquals(storedSchema.getRight().intValue(), schemaBefore.getVersion() + 1);
    assertEquals(storedTable.getLeft().getValidationConfig().getReplication(), REPLICATION_TEMPLATE);
    assertNull(storedTable.getLeft().getValidationConfig().getSegmentPushType());
    assertEquals(storedTable.getLeft().getIngestionConfig().getBatchIngestionConfig().getSegmentIngestionType(),
        "APPEND");
    assertEquals(storedTable.getLeft().getIngestionConfig().getBatchIngestionConfig().getSegmentIngestionFrequency(),
        "HOURLY");
    assertNull(storedSchema.getLeft().getTimeFieldSpec());
    assertNotNull(storedSchema.getLeft().getDateTimeSpec("eventTime"));
    assertNull(storedSchema.getLeft().getDateTimeSpec("eventTime").getTransformFunction());
    assertNull(storedSchema.getLeft().getFieldSpecFor("country").getTransformFunction());
    Map<String, TransformConfig> storedTransforms = storedTable.getLeft().getIngestionConfig().getTransformConfigs()
        .stream().collect(Collectors.toMap(TransformConfig::getColumnName, transform -> transform));
    assertEquals(storedTransforms.keySet(), Set.of("country", "eventTime"));
    assertEquals(storedTransforms.get("eventTime").getTransformFunction(), "fromEpochSeconds(\"eventTimeSeconds\")");
    assertTrue(storedTransforms.get("eventTime").isIngestionOnly());
    assertEquals(storedTransforms.get("country").getTransformFunction(), "upper(rawCountry)");
    assertFalse(storedTransforms.get("country").isIngestionOnly());
    assertEquals(_helixResourceManager.getTableConfig(TABLE_NAME_WITH_TYPE).getReplication(), 1);
  }
}
