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

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.helix.task.TaskState;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.resources.ddl.DdlExecutionRequest;
import org.apache.pinot.controller.api.resources.ddl.DdlExecutionResponse;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.minion.PinotHelixTaskResourceManager;
import org.apache.pinot.controller.helix.core.minion.PinotTaskManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigRedactionUtils;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Unit tests for [PinotDdlRestletResource#describeColumnShapeMismatch]. This is the
/// hybrid-table CREATE gate that decides whether a DDL-compiled schema is compatible with the
/// schema already stored in ZK for a hybrid pair's sibling variant. The comparator must accept
/// differences in schema-level metadata a DDL column list cannot express (primary keys, tags,
/// null-handling) and reject differences in per-column attributes that the DDL does control.
public class PinotDdlRestletResourceUnitTest {

  @Test
  public void createTableRejectsRedactionMarkerBeforePersistence() {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));
    String ddl = "CREATE TABLE marker_create (id INT DIMENSION) TABLE_TYPE = OFFLINE "
        + "PROPERTIES ('provider.password' = '*****')";

    ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
        () -> resource.executeDdl(new DdlExecutionRequest(ddl), false, mock(HttpHeaders.class), request));

    assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
  }

  @Test
  public void createTableIfNotExistsAllowsMaskedWriteFreeNoOp()
      throws Exception {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });
    when(resource._pinotHelixResourceManager.hasTable("marker_noop_OFFLINE")).thenReturn(true);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));
    String ddl = "CREATE TABLE IF NOT EXISTS marker_noop (id INT DIMENSION) TABLE_TYPE = OFFLINE "
        + "PROPERTIES ('provider.password' = '*****')";

    Response response = resource.executeDdl(
        new DdlExecutionRequest(ddl), false, mock(HttpHeaders.class), request);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    verify(resource._pinotHelixResourceManager, never()).addTable(Mockito.any(TableConfig.class));
  }

  /// SHOW CREATE is a display surface, not a privileged configuration export. A caller granted
  /// only ordinary table READ + GetTableConfig must receive the unresolved stored shape with
  /// literal credentials masked. In particular, this test uses accessKey and JAAS/URI content
  /// that cannot be covered by password-suffix matching alone.
  @Test
  public void showCreateTableRedactsStoredCredentialsAndPreservesPlaceholders() {
    String rawTableName = "credential_display";
    String tableNameWithType = rawTableName + "_REALTIME";
    String plainPassword = "plain-password-literal";
    String jaasPassword = "jaas-password-literal";
    String accessKey = "access-key-literal";
    String uriUser = "uri-user-literal";
    String uriPassword = "uri-password-literal";
    String uriToken = "uri-token-literal";
    String placeholderName = "PINOT_SHOW_CREATE_REDACTION_TEST_PASSWORD";
    String passwordPlaceholder = "${" + placeholderName + "}";
    String resolvedPlaceholderValue = "resolved-placeholder-value";
    String benignTopic = "events-topic";

    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("stream.kafka.consumer.prop.ssl.keystore.password", plainPassword);
    streamConfigs.put("stream.kafka.consumer.prop.ssl.truststore.password", passwordPlaceholder);
    streamConfigs.put("stream.kafka.consumer.prop.sasl.jaas.config",
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"jaas-user\" password=\""
            + jaasPassword + "\";");
    streamConfigs.put("stream.kinesis.accessKey", accessKey);
    streamConfigs.put("stream.kafka.schema.registry.url",
        "https://" + uriUser + ":" + uriPassword
            + "@registry.example.test/schemas?access_token=" + uriToken + "&region=us-west-2");
    streamConfigs.put("stream.kafka.topic.name", benignTopic);

    TableConfig storedConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(tableNameWithType)
        .setStreamConfigs(streamConfigs)
        .build();
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(rawTableName)
        .addSingleValueDimension("id", DataType.INT)
        .build();

    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public boolean hasAccess(String tableName, AccessType accessType, HttpHeaders headers,
          String endpointUrl) {
        return rawTableName.equals(tableName) && accessType == AccessType.READ;
      }

      @Override
      public boolean hasAccess(HttpHeaders headers, TargetType targetType, String targetId,
          String action) {
        return targetType == TargetType.TABLE && tableNameWithType.equals(targetId)
            && Actions.Table.GET_TABLE_CONFIG.equals(action);
      }
    });
    when(resource._pinotHelixResourceManager.hasTable(tableNameWithType)).thenReturn(true);
    when(resource._pinotHelixResourceManager.getRealtimeTableConfig(rawTableName, false, false))
        .thenReturn(storedConfig);
    when(resource._pinotHelixResourceManager.getTableSchema(tableNameWithType)).thenReturn(schema);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    String previousPlaceholderValue = System.getProperty(placeholderName);
    Response response;
    try {
      System.setProperty(placeholderName, resolvedPlaceholderValue);
      response = resource.executeDdl(
          new DdlExecutionRequest("SHOW CREATE TABLE " + rawTableName + " TYPE REALTIME"),
          false, mock(HttpHeaders.class), request);
    } finally {
      if (previousPlaceholderValue == null) {
        System.clearProperty(placeholderName);
      } else {
        System.setProperty(placeholderName, previousPlaceholderValue);
      }
    }

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    DdlExecutionResponse body = (DdlExecutionResponse) response.getEntity();
    String ddl = body.getDdl();
    assertNotNull(ddl);
    assertFalse(ddl.contains(plainPassword), "SHOW CREATE returned a literal password");
    assertFalse(ddl.contains(jaasPassword), "SHOW CREATE returned a literal JAAS password");
    assertFalse(ddl.contains(accessKey), "SHOW CREATE returned a literal access key");
    assertFalse(ddl.contains(uriUser), "SHOW CREATE returned literal URI user-info");
    assertFalse(ddl.contains(uriPassword), "SHOW CREATE returned a literal URI password");
    assertFalse(ddl.contains(uriToken), "SHOW CREATE returned a literal URI token");
    assertFalse(ddl.contains(resolvedPlaceholderValue), "SHOW CREATE resolved a credential placeholder");
    assertTrue(ddl.contains(TableConfigRedactionUtils.REDACTION_MARKER));
    assertTrue(ddl.contains(passwordPlaceholder));
    assertTrue(ddl.contains(benignTopic));
    assertTrue(ddl.contains("registry.example.test/schemas"));
    assertTrue(ddl.contains("region=us-west-2"));
    verify(resource._pinotHelixResourceManager)
        .getRealtimeTableConfig(rawTableName, false, false);
    verify(resource._pinotHelixResourceManager, never()).getTableConfig(tableNameWithType);
  }

  /// A dry-run DROP must fail on the same non-mutating logical-table reference guard as a live
  /// DROP. Otherwise dry-run can promise a deletion that the real request will later reject.
  @Test
  public void dropDryRunRejectsLogicalTableReferences() {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });
    when(resource._pinotHelixResourceManager.hasTable("events_OFFLINE")).thenReturn(true);

    LogicalTableConfig logicalTableConfig = new LogicalTableConfig();
    logicalTableConfig.setTableName("logical_events");
    logicalTableConfig.setPhysicalTableConfigMap(
        Map.of("events_OFFLINE", new PhysicalTableConfig()));

    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    try (MockedStatic<ZKMetadataProvider> metadataProvider = Mockito.mockStatic(ZKMetadataProvider.class)) {
      metadataProvider.when(() -> ZKMetadataProvider.getAllLogicalTableConfigs(Mockito.any()))
          .thenReturn(List.of(logicalTableConfig));

      ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
          () -> resource.executeDdl(new DdlExecutionRequest("DROP TABLE events TYPE OFFLINE"), true,
              mock(HttpHeaders.class), request));
      assertEquals(e.getResponse().getStatus(), Response.Status.CONFLICT.getStatusCode());
      assertTrue(e.getMessage().contains("logical_events"), e.getMessage());
    }
  }

  /// If an active task appears after DROP's initial preflight, DDL must fail without first
  /// clearing the table task schedule. This guards the race that the shared JSON delete helper
  /// cannot prevent because it removes schedules before checking for active tasks.
  @Test
  public void dropDoesNotClearTaskSchedulesWhenTaskAppearsAfterPreflight()
      throws Exception {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._pinotHelixTaskResourceManager = mock(PinotHelixTaskResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });
    when(resource._pinotHelixResourceManager.hasTable("events_OFFLINE")).thenReturn(true);

    Map<String, Map<String, String>> taskConfigs = new HashMap<>();
    Map<String, String> refreshTaskConfig = new HashMap<>();
    refreshTaskConfig.put(PinotTaskManager.SCHEDULE_KEY, "0 0 * * * ?");
    taskConfigs.put("SegmentRefreshTask", refreshTaskConfig);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("events")
        .setTaskConfig(new TableTaskConfig(taskConfigs))
        .build();
    when(resource._pinotHelixResourceManager.getOfflineTableConfig("events", false, false)).thenReturn(tableConfig);

    PinotHelixTaskResourceManager.TaskCount taskCount = mock(PinotHelixTaskResourceManager.TaskCount.class);
    when(taskCount.getRunning()).thenReturn(1);
    when(resource._pinotHelixTaskResourceManager.getTaskCount("task_0")).thenReturn(taskCount);
    when(resource._pinotHelixTaskResourceManager.getTaskStatesByTable("SegmentRefreshTask", "events_OFFLINE"))
        .thenReturn(Map.of())
        .thenReturn(Map.of("task_0", TaskState.IN_PROGRESS));

    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    try (MockedStatic<ZKMetadataProvider> metadataProvider = Mockito.mockStatic(ZKMetadataProvider.class)) {
      metadataProvider.when(() -> ZKMetadataProvider.getAllLogicalTableConfigs(Mockito.any()))
          .thenReturn(List.of());
      metadataProvider.when(() -> ZKMetadataProvider.getTableConfigWithVersion(null, "events_OFFLINE", false, false))
          .thenReturn(ImmutablePair.of(tableConfig, 5));

      ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
          () -> resource.executeDdl(new DdlExecutionRequest("DROP TABLE events TYPE OFFLINE"), false,
              mock(HttpHeaders.class), request));
      assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
      assertTrue(e.getMessage().contains("active running tasks"), e.getMessage());
    }

    verify(resource._pinotHelixResourceManager, never()).updateTableConfigAtVersion(tableConfig, false, 5, 0);
    verify(resource._pinotHelixResourceManager, never()).deleteTable("events", TableType.OFFLINE, null);
    verify(resource._pinotHelixResourceManager, never()).getTableConfig("events_OFFLINE");
    assertEquals(tableConfig.getTaskConfig().getTaskTypeConfigsMap()
        .get("SegmentRefreshTask").get(PinotTaskManager.SCHEDULE_KEY), "0 0 * * * ?");
  }

  @Test
  public void dropScheduleRestorePreservesConcurrentMigration()
      throws Exception {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._pinotHelixTaskResourceManager = mock(PinotHelixTaskResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });
    when(resource._pinotHelixResourceManager.hasTable("events_OFFLINE")).thenReturn(true);

    String schedule = "0 0 * * * ?";
    TableConfig original = new TableConfigBuilder(TableType.OFFLINE).setTableName("events")
        .setTaskConfig(new TableTaskConfig(new HashMap<>(Map.of("SegmentRefreshTask",
            new HashMap<>(Map.of(PinotTaskManager.SCHEDULE_KEY, schedule)))))).build();
    TableConfig migrated = new TableConfigBuilder(TableType.OFFLINE).setTableName("events")
        .setTaskConfig(new TableTaskConfig(new HashMap<>(Map.of("SegmentRefreshTask", new HashMap<>())))).build();
    IngestionConfig ingestion = new IngestionConfig();
    ingestion.setTransformConfigs(List.of(new TransformConfig("derived", "lower(raw)")));
    migrated.setIngestionConfig(ingestion);
    when(resource._pinotHelixResourceManager.getOfflineTableConfig("events", false, false)).thenReturn(original);
    PinotHelixTaskResourceManager.TaskCount taskCount = mock(PinotHelixTaskResourceManager.TaskCount.class);
    when(taskCount.getRunning()).thenReturn(1);
    when(resource._pinotHelixTaskResourceManager.getTaskCount("task_0")).thenReturn(taskCount);
    when(resource._pinotHelixTaskResourceManager.getTaskStatesByTable("SegmentRefreshTask", "events_OFFLINE"))
        .thenReturn(Map.of(), Map.of(), Map.of("task_0", TaskState.IN_PROGRESS));
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    try (MockedStatic<ZKMetadataProvider> metadataProvider = Mockito.mockStatic(ZKMetadataProvider.class)) {
      metadataProvider.when(() -> ZKMetadataProvider.getAllLogicalTableConfigs(Mockito.any())).thenReturn(List.of());
      metadataProvider.when(() -> ZKMetadataProvider.getTableConfigWithVersion(null, "events_OFFLINE", false, false))
          .thenReturn(ImmutablePair.of(original, 5), ImmutablePair.of(migrated, 7));

      ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
          () -> resource.executeDdl(new DdlExecutionRequest("DROP TABLE events TYPE OFFLINE"), false,
              mock(HttpHeaders.class), request));
      assertEquals(failure.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    }

    verify(resource._pinotHelixResourceManager).updateTableConfigAtVersion(original, false, 5, 0);
    verify(resource._pinotHelixResourceManager).updateTableConfigAtVersion(migrated, false, 7, 0);
    assertEquals(migrated.getIngestionConfig().getTransformConfigs().get(0).getTransformFunction(), "lower(raw)");
    assertEquals(migrated.getTaskConfig().getTaskTypeConfigsMap().get("SegmentRefreshTask")
        .get(PinotTaskManager.SCHEDULE_KEY), schedule);
    verify(resource._pinotHelixResourceManager, never()).deleteTable("events", TableType.OFFLINE, null);
  }

  // -------------------------------------------------------------------------------------------
  // CREATE TABLE Q2=B preflight (raw-name exclusivity with materialized views)
  //
  // These three tests pin the CREATE-TABLE side of the symmetric Q2=B contract that splits
  // raw-name ownership cleanly between plain tables, REALTIME tables, hybrid pairs, and
  // materialized views. The MV-side of the symmetric contract is covered in
  // PinotDdlRestletResourceMaterializedViewUnitTest's `createMv*` family.
  // -------------------------------------------------------------------------------------------

  /// CREATE TABLE OFFLINE handed a name whose OFFLINE znode is already a materialized view
  /// must 400 with a pointer at CREATE MATERIALIZED VIEW. Without this preflight the request
  /// would fall through to the legacy `hasTable` check and report a generic 409 "already
  /// exists" — true but unhelpful because the operator would not know they were colliding with
  /// a derived MV that has its own DROP form, refresh schedule, and minion task wiring.
  @Test
  public void createTableOfflineOnExistingMaterializedViewReturns400() {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });

    TableConfig mvConfig = newMaterializedViewShapedConfig("events_OFFLINE");
    when(resource._pinotHelixResourceManager.getTableConfig("events_OFFLINE")).thenReturn(mvConfig);

    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
        () -> resource.executeDdl(
            new DdlExecutionRequest("CREATE TABLE events (id INT) TABLE_TYPE = OFFLINE"), false,
            mock(HttpHeaders.class), request));

    assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    assertTrue(e.getMessage().contains("materialized view"),
        "Error must call out that the colliding object is an MV; got: " + e.getMessage());
    assertTrue(e.getMessage().contains("pick a different name")
            && e.getMessage().contains("drop the existing materialized view"),
        "Error must surface both actionable resolutions; got: " + e.getMessage());
  }

  /// IF NOT EXISTS does not suppress the type-mismatch — it suppresses "object not found",
  /// not "wrong DDL verb for the conflicting object". Same outcome as the non-IF-NOT-EXISTS
  /// case above. Mirror of the `DROP MATERIALIZED VIEW IF EXISTS on plain table → 400` policy.
  @Test
  public void createTableOfflineIfNotExistsOnExistingMaterializedViewReturns400() {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });

    TableConfig mvConfig = newMaterializedViewShapedConfig("events_OFFLINE");
    when(resource._pinotHelixResourceManager.getTableConfig("events_OFFLINE")).thenReturn(mvConfig);

    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
        () -> resource.executeDdl(
            new DdlExecutionRequest(
                "CREATE TABLE IF NOT EXISTS events (id INT) TABLE_TYPE = OFFLINE"),
            false, mock(HttpHeaders.class), request));

    assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode(),
        "Type-mismatched target must 400 even under IF NOT EXISTS — IF NOT EXISTS handles "
            + "absence, not type confusion.");
    assertTrue(e.getMessage().contains("materialized view"), e.getMessage());
  }

  /// CREATE TABLE REALTIME at a raw name whose OFFLINE half is already an MV must 400. An
  /// MV occupies its raw name exclusively across both type halves — letting the REALTIME side
  /// proceed would create a hybrid pair whose OFFLINE half is a materialized view, a state
  /// with no defined semantics in the broker rewrite, minion task generator, or consistency
  /// manager. This test pins the REALTIME-side preflight: even though the REALTIME znode is
  /// empty, the OFFLINE-half lookup must still happen and rebuke the request.
  @Test
  public void createTableRealtimeOnExistingMaterializedViewReturns400() {
    PinotDdlRestletResource resource = new PinotDdlRestletResource();
    resource._pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    resource._accessControlFactory = mock(AccessControlFactory.class);
    when(resource._accessControlFactory.create()).thenReturn(new AccessControl() {
    });

    TableConfig mvConfig = newMaterializedViewShapedConfig("events_OFFLINE");
    when(resource._pinotHelixResourceManager.getTableConfig("events_OFFLINE")).thenReturn(mvConfig);
    when(resource._pinotHelixResourceManager.getTableConfig("events_REALTIME")).thenReturn(null);

    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/sql/ddl"));

    ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
        () -> resource.executeDdl(
            new DdlExecutionRequest("CREATE TABLE events (id INT) TABLE_TYPE = REALTIME"), false,
            mock(HttpHeaders.class), request));

    assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    assertTrue(e.getMessage().contains("REALTIME"), e.getMessage());
    assertTrue(e.getMessage().contains("materialized view"),
        "Error must call out that the colliding object is an MV; got: " + e.getMessage());
  }

  /// Hand-built minimal materialized-view-shaped TableConfig: an OFFLINE table with the
  /// canonical `isMaterializedView` flag set (per PR #18564 — this is the single source of
  /// truth the Q2=B dispatch reads) plus a `task.MaterializedViewTask.definedSQL` body so
  /// the SPI invariant `TableConfigUtils.validateMaterializedViewInvariants` is satisfied.
  /// We construct this inline rather than compiling a real `CREATE MATERIALIZED VIEW` DDL
  /// because the Table-DDL unit test class deliberately stays free of the MV compilation
  /// toolchain.
  private static TableConfig newMaterializedViewShapedConfig(String tableNameWithType) {
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(tableNameWithType)
        .setIsMaterializedView(true)
        .setTaskConfig(new TableTaskConfig(Map.of(
            MaterializedViewTask.TASK_TYPE,
            Map.of(MaterializedViewTask.DEFINED_SQL_KEY,
                "SELECT id FROM source"))))
        .build();
  }

  /// SQL database qualifiers and the Database header must agree; conflicts are caller input
  /// errors, not controller failures.
  @Test
  public void conflictingSqlAndHeaderDatabaseReturnsBadRequest() {
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(CommonConstants.DATABASE)).thenReturn("db2");

    assertDatabaseConflictReturnsBadRequest(
        "CREATE TABLE db1.events (id INT) TABLE_TYPE = OFFLINE", headers);
    assertDatabaseConflictReturnsBadRequest("DROP TABLE db1.events TYPE OFFLINE", headers);
    assertDatabaseConflictReturnsBadRequest("SHOW CREATE TABLE db1.events TYPE OFFLINE", headers);
    assertDatabaseConflictReturnsBadRequest("SHOW TABLES FROM db1", headers);
  }

  private static void assertDatabaseConflictReturnsBadRequest(String sql, HttpHeaders headers) {
    ControllerApplicationException e = expectThrows(ControllerApplicationException.class,
        () -> new PinotDdlRestletResource().executeDdl(new DdlExecutionRequest(sql), true, headers,
            mock(Request.class)));
    assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    assertTrue(e.getMessage().contains("does not match"), e.getMessage());
  }

  /// Compiled DDL with matching columns but no primary keys must accept a stored schema that has them.
  @Test
  public void acceptsMatchingColumnsWhenStoredHasExtraPrimaryKeyMetadata() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));
    stored.setPrimaryKeyColumns(List.of("id"));
    stored.setEnableColumnBasedNullHandling(true);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));

    assertNull(PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled),
        "schema-level metadata the DDL column list cannot express must not drive a mismatch");
  }

  /// Compiled DDL with an explicit matching PRIMARY KEY must accept a stored schema with the same
  /// primary-key contract.
  @Test
  public void acceptsExplicitPrimaryKeyWhenStoredSchemaMatches() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));
    stored.setPrimaryKeyColumns(List.of("id"));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));
    compiled.setPrimaryKeyColumns(List.of("id"));

    assertNull(PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled));
  }

  /// If the DDL explicitly supplies PRIMARY KEY, reusing a stored schema with a different key would
  /// silently persist the old key while the response advertises the new one. Reject that mismatch.
  @Test
  public void rejectsExplicitPrimaryKeyMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));
    stored.addField(new DimensionFieldSpec("other", DataType.INT, true));
    stored.setPrimaryKeyColumns(List.of("id"));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));
    compiled.addField(new DimensionFieldSpec("other", DataType.INT, true));
    compiled.setPrimaryKeyColumns(List.of("other"));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("PRIMARY KEY"), msg);
  }

  /// A missing or extra column must be rejected with a named column set in the message.
  @Test
  public void rejectsColumnSetDifference() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));
    stored.addField(new DimensionFieldSpec("name", DataType.STRING, true));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("column sets differ") && msg.contains("name"),
        "message should call out the offending column set difference: " + msg);
  }

  /// Different data type for the same column must be rejected.
  @Test
  public void rejectsDataTypeMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.LONG, true));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("data type differs"), msg);
  }

  /// DIMENSION vs METRIC for the same column must be rejected.
  @Test
  public void rejectsFieldTypeMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("v", DataType.LONG, true));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new MetricFieldSpec("v", DataType.LONG));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("field type differs"), msg);
  }

  /// Single-value vs multi-value mismatch must be rejected.
  @Test
  public void rejectsSingleValuedFlagMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("tags", DataType.STRING, true));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("tags", DataType.STRING, false));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("single-valued flag"), msg);
  }

  /// NOT NULL flag mismatch must be rejected.
  @Test
  public void rejectsNotNullFlagMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    FieldSpec storedSpec = new DimensionFieldSpec("id", DataType.INT, true);
    storedSpec.setNotNull(true);
    stored.addField(storedSpec);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("NOT NULL flag"), msg);
  }

  /// BYTES columns produce a fresh byte[] on each getDefaultNullValue() call. Equality must be
  /// by content, not reference, otherwise every hybrid second-variant CREATE on a BYTES schema
  /// with a custom default would falsely trip the column-shape mismatch.
  @Test
  public void acceptsMatchingBytesDefaultNullValue() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    FieldSpec storedSpec = new DimensionFieldSpec("blob", DataType.BYTES, true);
    storedSpec.setDefaultNullValue("deadbeef");
    stored.addField(storedSpec);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    FieldSpec compiledSpec = new DimensionFieldSpec("blob", DataType.BYTES, true);
    compiledSpec.setDefaultNullValue("deadbeef");
    compiled.addField(compiledSpec);

    assertNull(PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled),
        "matching BYTES defaults must not trip a content-vs-reference equality regression");
  }

  /// Regression: BigDecimal.equals is scale-sensitive (1 != 1.0); the comparator must use
  /// compareTo so the same numeric default arriving via different literal forms is treated
  /// as equivalent. Without this fix, a hybrid second-variant CREATE on a BIG_DECIMAL column
  /// whose stored default arrived as "1.0" but DDL re-states "1" would falsely 409 CONFLICT.
  @Test
  public void acceptsScaleShiftedBigDecimalDefault() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    MetricFieldSpec storedSpec = new MetricFieldSpec("amount", DataType.BIG_DECIMAL,
        new BigDecimal("1.0"));
    stored.addField(storedSpec);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    MetricFieldSpec compiledSpec = new MetricFieldSpec("amount", DataType.BIG_DECIMAL,
        new BigDecimal("1"));
    compiled.addField(compiledSpec);

    assertNull(PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled),
        "scale-shifted BIG_DECIMAL defaults must compare equal via compareTo");
  }

  /// BYTES default mismatch must still be rejected with content-aware comparison.
  @Test
  public void rejectsBytesDefaultNullValueMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    FieldSpec storedSpec = new DimensionFieldSpec("blob", DataType.BYTES, true);
    storedSpec.setDefaultNullValue("deadbeef");
    stored.addField(storedSpec);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    FieldSpec compiledSpec = new DimensionFieldSpec("blob", DataType.BYTES, true);
    compiledSpec.setDefaultNullValue("cafebabe");
    compiled.addField(compiledSpec);

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("default null value"), msg);
  }

  /// Default-null-value mismatch must be rejected.
  @Test
  public void rejectsDefaultNullValueMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    FieldSpec storedSpec = new DimensionFieldSpec("id", DataType.INT, true);
    storedSpec.setDefaultNullValue(-1);
    stored.addField(storedSpec);

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    FieldSpec compiledSpec = new DimensionFieldSpec("id", DataType.INT, true);
    compiledSpec.setDefaultNullValue(0);
    compiled.addField(compiledSpec);

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("default null value"), msg);
  }

  /// DATETIME format mismatch must be rejected.
  @Test
  public void rejectsDateTimeFormatMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:MILLISECONDS:EPOCH", "1:MILLISECONDS"));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:SECONDS:EPOCH", "1:MILLISECONDS"));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("DATETIME format"), msg);
  }

  /// DATETIME granularity mismatch must be rejected.
  @Test
  public void rejectsDateTimeGranularityMismatch() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:MILLISECONDS:EPOCH", "1:MILLISECONDS"));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:MILLISECONDS:EPOCH", "1:SECONDS"));

    String msg = PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled);
    assertNotNull(msg);
    assertTrue(msg.contains("DATETIME granularity"), msg);
  }

  /// Matching multi-column, multi-type schemas must be accepted.
  @Test
  public void acceptsMatchingMixedColumnSchema() {
    Schema stored = new Schema();
    stored.setSchemaName("t");
    stored.addField(new DimensionFieldSpec("id", DataType.INT, true));
    stored.addField(new MetricFieldSpec("value", DataType.DOUBLE));
    stored.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:MILLISECONDS:EPOCH", "1:MILLISECONDS"));
    stored.setPrimaryKeyColumns(Arrays.asList("id"));

    Schema compiled = new Schema();
    compiled.setSchemaName("t");
    compiled.addField(new DimensionFieldSpec("id", DataType.INT, true));
    compiled.addField(new MetricFieldSpec("value", DataType.DOUBLE));
    compiled.addField(new DateTimeFieldSpec("ts", DataType.LONG,
        "1:MILLISECONDS:EPOCH", "1:MILLISECONDS"));

    assertNull(PinotDdlRestletResource.describeColumnShapeMismatch(stored, compiled));
  }
}
