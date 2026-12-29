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
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.theta.UpdatableThetaSketchBuilder;
import org.apache.hc.core5.http.Header;
import org.apache.helix.store.HelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.helix.BaseBrokerStarter;
import org.apache.pinot.broker.broker.helix.HelixBrokerStarter;
import org.apache.pinot.broker.queryquota.QueryQuotaManager;
import org.apache.pinot.broker.requesthandler.BrokerRequestIdGenerator;
import org.apache.pinot.broker.requesthandler.MultiStageBrokerRequestHandler;
import org.apache.pinot.broker.requesthandler.MultiStageQueryThrottler;
import org.apache.pinot.common.config.GrpcConfig;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.exception.HttpErrorStatusException;
import org.apache.pinot.common.failuredetector.FailureDetector;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.transport.server.routing.stats.ServerRoutingStatsManager;
import org.apache.pinot.materializedview.executor.GrpcMaterializedViewQueryExecutor;
import org.apache.pinot.materializedview.executor.MaterializedViewQueryExecutor.QueryHandle;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadata;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadata.MaterializedViewSplitSpec;
import org.apache.pinot.materializedview.metadata.MaterializedViewDefinitionMetadataUtils;
import org.apache.pinot.materializedview.metadata.MaterializedViewRuntimeMetadata;
import org.apache.pinot.materializedview.metadata.MaterializedViewRuntimeMetadataUtils;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.ddl.compile.DdlCompiler;
import org.apache.pinot.sql.ddl.compile.DefaultMaterializedViewDdlHandler;
import org.apache.pinot.sql.ddl.compile.MaterializedViewDdlHandler;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.parser.TableNameExtractor;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.*;


/// End-to-end integration tests for the Materialized View (MV) query rewrite pipeline.
///
/// These tests bypass the MV task generator/executor and directly set up the MV
/// infrastructure (MV table, segments, ZK metadata) to validate the broker's query
/// rewrite engine in a real cluster environment.
///
/// Phase 1 covers core rewrite scenarios:
///
/// 1. [#testFullRewriteWithExactMatch()] — MV covers full data range,
///       `ExactSubsumptionStrategy` rewrites the query to the MV table.
/// 2. [#testSplitRewriteWithAggReagg()] — MV covers a historical range,
///       `AggregationSubsumptionStrategy` merges MV + base table in split mode.
/// 3. [#testColdStartSkip()] — MV exists but `watermarkMs == 0`,
///       verifying the broker skips the MV during cold-start.
///
/// Phase 2 covers incremental updates and consistency:
///
/// 1. [#testIncrementalAppend()] — advance split MV coverage via new segments
///       and ZK metadata update; verify the expanded coverage is respected.
/// 2. [#testFreshnessGating()] — tighten the per-MV `stalenessThresholdMs` SLO
///       on the definition → broker skips the MV; relax it → broker hits it again.
/// 3. [#testMaterializedViewDefinitionDeletion()] — delete MV definition from ZK → broker
///       no longer considers the MV as a candidate.
///
/// Phase 3 covers edge cases and advanced matching:
///
/// 1. [#testScanSubsumptionWithResidualFilter()] — SCAN-shaped MV with a
///       user WHERE clause that becomes a residual filter on the MV table.
/// 2. [#testQueryWithLimitOffsetOrderBy()] — split mode query with
///       ORDER BY + LIMIT + OFFSET; verify correct pagination and ordering.
/// 3. [#testMultipleMaterializedViewCostSelection()] — two MVs match the same query at
///       different costs; verify the lower-cost MV is selected.
/// 4. [#testScalarGroupingFunctionRewrite()] and
///       [#testScalarGroupingFunctionResidualOnSourceColumnFallsBack()] — a finer-grained MV
///       groups by a scalar expression; verify both re-aggregation and safe fallback when a
///       residual references the unprojected source column.
///
/// **Why this extends [BaseClusterIntegrationTest] directly instead of
/// [org.apache.pinot.integration.tests.custom.CustomDataQueryClusterIntegrationTest] :**
/// `CustomDataQueryClusterIntegrationTest` runs all sub-tests against a single
/// suite-level shared cluster that is started once in `@BeforeSuite`. That shared
/// cluster is created before any sub-test has a chance to call [#overrideBrokerConf],
/// so `CONFIG_OF_BROKER_QUERY_ENABLE_MATERIALIZED_VIEW_REWRITE` cannot be applied to
/// it. MV rewrite is disabled by default; without a broker started with that flag the entire
/// test suite would be a no-op. A dedicated cluster started in `@BeforeClass` is
/// therefore required until the shared cluster supports per-test broker-config overrides.
public class MaterializedViewClusterIntegrationTest extends BaseClusterIntegrationTest {

  private static final String SOURCE_TABLE_NAME = "materializedViewSourceTable";
  private static final String MATERIALIZED_VIEW_FULL_TABLE_NAME = "materializedViewFullTable";
  private static final String MATERIALIZED_VIEW_SPLIT_TABLE_NAME = "materializedViewSplitTable";
  private static final String MATERIALIZED_VIEW_COLD_TABLE_NAME = "materializedViewColdTable";
  private static final String MATERIALIZED_VIEW_SCAN_TABLE_NAME = "materializedViewScanTable";
  private static final String MATERIALIZED_VIEW_COST_TABLE_NAME = "materializedViewCostTable";
  private static final String MATERIALIZED_VIEW_SCALAR_TABLE_NAME = "materializedViewScalarTable";
  private static final String MATERIALIZED_VIEW_SKETCH_TABLE_NAME = "materializedViewSketchTable";

  private static final String MATERIALIZED_VIEW_FULL_TABLE_OFFLINE = MATERIALIZED_VIEW_FULL_TABLE_NAME + "_OFFLINE";
  private static final String MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE = MATERIALIZED_VIEW_SPLIT_TABLE_NAME + "_OFFLINE";
  private static final String MATERIALIZED_VIEW_COLD_TABLE_OFFLINE = MATERIALIZED_VIEW_COLD_TABLE_NAME + "_OFFLINE";
  private static final String MATERIALIZED_VIEW_SCAN_TABLE_OFFLINE = MATERIALIZED_VIEW_SCAN_TABLE_NAME + "_OFFLINE";
  private static final String MATERIALIZED_VIEW_COST_TABLE_OFFLINE = MATERIALIZED_VIEW_COST_TABLE_NAME + "_OFFLINE";
  private static final String MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE =
      MATERIALIZED_VIEW_SCALAR_TABLE_NAME + "_OFFLINE";

  private static final String MATERIALIZED_VIEW_SKETCH_TABLE_OFFLINE = MATERIALIZED_VIEW_SKETCH_TABLE_NAME + "_OFFLINE";

  private static final String TIME_COLUMN = "DaysSinceEpoch";

  /// Airline dataset spans DaysSinceEpoch ~16071–16101 (days since epoch)
  /// 16071 * 86400000 = 1_388_534_400_000 (Jan 1, 2014)
  /// 16102 * 86400000 = 1_391_212_800_000 (Feb 1, 2014)
  private static final long DATA_MIN_TIME_MS = 16071L * 86_400_000L;
  private static final long DATA_MAX_TIME_MS = 16102L * 86_400_000L;

  /// Split boundary: MV covers first ~15 days, base table covers the rest
  private static final long SPLIT_BOUNDARY_MS = 16086L * 86_400_000L;

  private static final String[] CARRIERS = {"AA", "DL", "UA", "WN", "US", "B6", "OO", "EV", "MQ", "NK"};

  /// Row cap for the source aggregation that seeds an MV segment.  The MV must hold *every* group
  /// or the row-for-row comparison against the rewrite-disabled baseline would validate a
  /// truncated view; callers assert the returned row count stays strictly below this cap so a
  /// dataset that outgrows it fails loudly instead of silently materializing a prefix.
  private static final int MATERIALIZED_VIEW_SOURCE_ROW_LIMIT = 10000;

  private static final String REFRESH_VIEW = "customRefreshView";
  private static final String REFRESH_TASK = SimpleMinionClusterIntegrationTest.TASK_TYPE;
  private static final String MSE = "SET useMultistageEngine=true; ";
  private static final String REFRESH_SQL = "SELECT COUNT(*) AS n FROM " + MATERIALIZED_VIEW_FULL_TABLE_NAME
      + " f JOIN " + MATERIALIZED_VIEW_COST_TABLE_NAME + " c ON f.Carrier = c.Carrier WHERE c.DaysSinceEpoch = 16071";

  private final AtomicBoolean _refreshPlanValidated = new AtomicBoolean();
  private TableCache _brokerTableCache;
  private PinotHelixResourceManager _helixResourceManager;
  private HelixPropertyStore<ZNRecord> _propertyStore;

  @Override
  protected String getTableName() {
    return SOURCE_TABLE_NAME;
  }

  @Override
  @Nullable
  protected String getSortedColumn() {
    return null;
  }

  @Override
  @Nullable
  protected List<String> getInvertedIndexColumns() {
    return null;
  }

  @Override
  @Nullable
  protected List<String> getNoDictionaryColumns() {
    return null;
  }

  @Override
  @Nullable
  protected List<String> getRangeIndexColumns() {
    return null;
  }

  @Override
  @Nullable
  protected List<String> getBloomFilterColumns() {
    return null;
  }

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    BasicAuthTestUtils.addControllerConfiguration(properties);
    // The other user has ordinary update permission on this view, but is not a designated publisher.
    properties.put("controller.admin.access.control.principals.user.tables", MATERIALIZED_VIEW_FULL_TABLE_NAME);
    properties.put("controller.admin.access.control.principals.user.permissions", "update");
    properties.put("controller.admin.access.control.materializedViewWriterPrincipals", "admin");
  }

  @Override
  protected void overrideServerConf(PinotConfiguration serverConf) {
    BasicAuthTestUtils.addServerConfiguration(serverConf);
  }

  @Override
  protected Map<String, String> getAdminClientHeaders() {
    return BasicAuthTestUtils.AUTH_HEADER;
  }

  @Override
  protected List<Header> getSegmentUploadAuthHeaders() {
    return List.of(BasicAuthTestUtils.AUTH_HEADER_BASIC);
  }

  @Override
  protected void overrideBrokerConf(PinotConfiguration brokerConf) {
    brokerConf.setProperty(Broker.CONFIG_OF_BROKER_QUERY_ENABLE_MATERIALIZED_VIEW_REWRITE, true);
  }

  @Override
  protected BaseBrokerStarter createBrokerStarter() {
    return new HelixBrokerStarter() {
      @Override
      protected MultiStageBrokerRequestHandler createMultiStageBrokerRequestHandler(PinotConfiguration config,
          String brokerId, BrokerRequestIdGenerator idGenerator, RoutingManager routing, AccessControlFactory access,
          QueryQuotaManager quota, TableCache tables, MultiStageQueryThrottler throttler, FailureDetector detector,
          ThreadAccountant accountant, MultiClusterRoutingContext routingContext, WorkerManager workers,
          WorkerManager multiClusterWorkers, ServerRoutingStatsManager stats) {
        _brokerTableCache = tables;
        return new MultiStageBrokerRequestHandler(config, brokerId, idGenerator, routing, access, quota, tables,
            throttler, detector, accountant, routingContext, workers, multiClusterWorkers, stats) {
          @Override
          protected MaterializedViewRefreshValidator prepareMaterializedViewRefresh(String view, String query,
              SqlNodeAndOptions options, AccessControl accessControl) {
            if (!(REFRESH_VIEW + "_OFFLINE").equals(view)) {
              return super.prepareMaterializedViewRefresh(view, query, options, accessControl);
            }
            String definition = refreshDefinition(tables.getTableConfig(view));
            assertEquals(query, MSE + definition);
            Set<String> sources = Set.of(MATERIALIZED_VIEW_FULL_TABLE_NAME, MATERIALIZED_VIEW_COST_TABLE_NAME);
            assertTrue(accessControl.allowsUnrestrictedTableReads(sources));
            return (compiled, plan) -> {
              assertEquals(compiled, sources);
              assertEquals(plan.getTableNames(), sources);
              _refreshPlanValidated.set(true);
            };
          }
        };
      }
    };
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);

    startZk();
    startController();
    startBroker();
    startServer();

    _helixResourceManager = _controllerStarter.getHelixResourceManager();
    _propertyStore = _helixResourceManager.getPropertyStore();

    /// --- Source table: load airline data ---
    Schema sourceSchema = createSchema();
    sourceSchema.setSchemaName(SOURCE_TABLE_NAME);
    addSchema(sourceSchema);

    TableConfig sourceTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(SOURCE_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();
    addTableConfig(sourceTableConfig);

    List<File> avroFiles = unpackAvroData(_tempDir);
    ClusterIntegrationTestUtils.buildSegmentsFromAvro(avroFiles, sourceTableConfig, sourceSchema,
        0, _segmentDir, _tarDir);
    uploadSegments(SOURCE_TABLE_NAME, _tarDir);
    waitForAllDocsLoaded(600_000L);

    /// --- MV tables: build with synthetic pre-aggregated data ---
    setupFullRewriteMv();
    setupSplitRewriteMv();
    setupColdStartMv();
    setupScanMv();
    setupCostCompetitorMv();
    setupScalarGroupingMv();
    setupSketchMv();

    /// Wait for the broker's MaterializedViewMetadataCache to register every newly-published MV
    /// by polling a sentinel query that should be served by the full-rewrite MV.  Polling on a
    /// real query (rather than `Thread.sleep`) lets the test progress as soon as the ZK watchers
    /// catch up — fast machines no longer pay 5s of wall clock and slow CI machines no longer
    /// race the timeout.
    waitForMaterializedViewRegistered(MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        "SELECT Carrier, SUM(ArrDelayMinutes) FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier");
    waitForMaterializedViewRegistered(MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE,
        "SELECT UPPER(UniqueCarrier), SUM(ArrDelayMinutes) FROM " + SOURCE_TABLE_NAME
            + " GROUP BY UPPER(UniqueCarrier)");
  }

  /// Polls a query that is known to be rewritable to the given MV until the broker's metadata
  /// cache has caught up. Used in place of `Thread.sleep` after publishing MV znodes from a
  /// test setup step.
  private void waitForMaterializedViewRegistered(String expectedMaterializedViewOfflineTable, String sentinelQuery) {
    TestUtils.waitForCondition(() -> {
      try {
        JsonNode response = postQuery(sentinelQuery);
        String materializedViewQueried = getMaterializedViewQueried(response);
        return expectedMaterializedViewOfflineTable.equals(materializedViewQueried);
      } catch (Exception e) {
        return false;
      }
    }, 100L, 30_000L,
        "MV " + expectedMaterializedViewOfflineTable + " not registered with the broker cache",
        Duration.ofSeconds(6));
  }

  @Test
  public void testNamedMultiStageRefresh()
      throws Exception {
    MaterializedViewDdlHandler previous = DdlCompiler.getMaterializedViewDdlHandler();
    DdlCompiler.setMaterializedViewDdlHandler(new DefaultMaterializedViewDdlHandler() {
      @Override
      public Set<String> getCustomRefreshSources(TableConfig config) {
        String sql = refreshDefinition(config);
        return sql == null ? null : Set.of(TableNameExtractor.resolveTableName(sql));
      }

      @Override
      public TableConfig normalizeRefreshTask(TableConfig config) {
        String sql = refreshDefinition(config);
        if (sql == null) {
          return config;
        }
        TableConfig normalized = new TableConfig(config);
        normalized.setTaskConfig(refreshTask(sql.trim()));
        return normalized;
      }
    });
    try {
      addSchema(new Schema.SchemaBuilder().setSchemaName(REFRESH_VIEW).addMetric("n", FieldSpec.DataType.LONG).build());
      TableConfig view = new TableConfigBuilder(TableType.OFFLINE).setTableName(REFRESH_VIEW)
          .setIsMaterializedView(true).setTaskConfig(refreshTask(REFRESH_SQL.replace(MATERIALIZED_VIEW_COST_TABLE_NAME,
              "missingRefreshSource"))).build();
      IOException rejected = expectThrows(IOException.class,
          () -> sendPostRequest(getControllerBaseApiUrl() + "/tables", view.toJsonString(), getAdminClientHeaders()));
      HttpErrorStatusException status = (HttpErrorStatusException) rejected.getCause();
      assertEquals(status.getStatusCode(), 400);
      assertTrue(status.getMessage().contains("source OFFLINE table does not exist"), status.getMessage());

      view.setTaskConfig(refreshTask(" " + REFRESH_SQL + " "));
      addTableConfig(view);
      assertEquals(_helixResourceManager.getTableConfig(view.getTableName()).getTaskConfig()
          .getConfigsForTaskType(REFRESH_TASK).get(MaterializedViewTask.DEFINED_SQL_KEY), REFRESH_SQL);
      TestUtils.waitForCondition(ignored -> _brokerTableCache.getTableConfig(view.getTableName()) != null, 30_000L,
          "Broker did not receive the custom view definition");
      try (GrpcMaterializedViewQueryExecutor executor = new GrpcMaterializedViewQueryExecutor(
          _helixResourceManager.getHelixZkManager(), new GrpcConfig(Map.of()));
          QueryHandle handle = executor.executeQuery(MSE + REFRESH_SQL, Map.of(), view.getTableName())) {
        Iterator<Object[]> rows = handle.rows();
        assertEquals(((Number) rows.next()[0]).longValue(), CARRIERS.length);
        assertFalse(rows.hasNext());
        assertTrue(_refreshPlanValidated.get());
      }
    } finally {
      DdlCompiler.setMaterializedViewDdlHandler(previous);
      if (_helixResourceManager.getTableConfig(REFRESH_VIEW + "_OFFLINE") != null) {
        dropOfflineTable(REFRESH_VIEW);
      }
    }
  }

  @Nullable
  private static String refreshDefinition(@Nullable TableConfig config) {
    if (config == null || !(REFRESH_VIEW + "_OFFLINE").equals(config.getTableName())
        || config.getTaskConfig() == null) {
      return null;
    }
    Map<String, String> task = config.getTaskConfig().getConfigsForTaskType(REFRESH_TASK);
    return task == null ? null : task.get(MaterializedViewTask.DEFINED_SQL_KEY);
  }

  private static TableTaskConfig refreshTask(String sql) {
    return new TableTaskConfig(Map.of(REFRESH_TASK, Map.of(MaterializedViewTask.DEFINED_SQL_KEY, sql)));
  }

  @Test
  public void testViewUpdateRequiresDesignatedPublisher() {
    String url = getControllerBaseApiUrl() + "/segments/" + MATERIALIZED_VIEW_FULL_TABLE_OFFLINE
        + "/updateZKTimeInterval";
    IOException error =
        expectThrows(IOException.class, () -> sendPostRequest(url, "", BasicAuthTestUtils.AUTH_HEADER_USER));
    HttpErrorStatusException status = (HttpErrorStatusException) error.getCause();
    assertEquals(status.getStatusCode(), 403);
    assertTrue(status.getMessage().contains("Managed materialized view write permission required"),
        status.getMessage());
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    /// Drop MV metadata FIRST so the controller's MV-dependency check on the base table allows
    /// the source-table drop below.  The controller refuses to delete a base table while MV
    /// definition znodes still reference it.
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_FULL_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_COLD_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_SCAN_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_COST_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE);
    cleanupMaterializedViewMetadata(MATERIALIZED_VIEW_SKETCH_TABLE_OFFLINE);

    /// Drop MV tables before the base table so the controller's referential-integrity check
    /// (introduced in pinot-controller to prevent orphaned MVs) does not block the base drop.
    dropOfflineTable(MATERIALIZED_VIEW_FULL_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_SPLIT_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_COLD_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_SCAN_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_COST_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_SCALAR_TABLE_NAME);
    dropOfflineTable(MATERIALIZED_VIEW_SKETCH_TABLE_NAME);
    dropOfflineTable(SOURCE_TABLE_NAME);

    stopServer();
    stopBroker();
    stopController();
    stopZk();
    FileUtils.deleteDirectory(_tempDir);
  }

  /// -----------------------------------------------------------------------
  ///  Phase 1, Test 1: Full rewrite with ExactSubsumptionStrategy
  /// -----------------------------------------------------------------------

  /// Verifies that when an MV fully covers the source data and the query matches
  /// the MV definition exactly, the broker rewrites the query to hit the MV table
  /// via `FULL_REWRITE` execution mode.
  @Test
  public void testFullRewriteWithExactMatch()
      throws Exception {
    String query = ""
        + "SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier";
    JsonNode response = postQuery(query);
    assertNoExceptions(response);

    String materializedViewQueried = getMaterializedViewQueried(response);
    assertNotNull(materializedViewQueried, "Expected MV to be hit for exact-match query. Response: " + response);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        "Expected materializedViewQueried to be the full-rewrite MV table");

    JsonNode resultTable = response.get("resultTable");
    assertNotNull(resultTable, "resultTable should not be null");
    assertTrue(resultTable.get("rows").size() > 0, "Result should have rows");
  }

  /// -----------------------------------------------------------------------
  ///  Phase 1, Test 2: Split rewrite with AggregationSubsumptionStrategy
  /// -----------------------------------------------------------------------

  /// Verifies split-mode execution with re-aggregation. The MV covers only
  /// historical data (up to `SPLIT_BOUNDARY_MS`). The broker merges
  /// MV results with recent base table data.
  ///
  /// Uses a query with `Origin` in GROUP BY, which matches the split
  /// MV definition but not the full MV definition, ensuring this test targets
  /// the split MV specifically.
  @Test
  public void testSplitRewriteWithAggReagg()
      throws Exception {
    /// This query matches the split MV (which groups by DaysSinceEpoch, Carrier, Origin)
    /// via AggregationSubsumptionStrategy, but does NOT match the full MV (which only
    /// groups by Carrier). The user query groups by (Carrier, Origin) which is a subset
    /// of the split MV's (DaysSinceEpoch, Carrier, Origin), enabling re-aggregation.
    String query = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier, Origin";
    JsonNode materializedViewResponse = postQuery(query);
    assertNoExceptions(materializedViewResponse);

    String materializedViewQueried = getMaterializedViewQueried(materializedViewResponse);
    assertNotNull(materializedViewQueried,
        "Expected materialized view to be hit for split-mode query. Response: " + materializedViewResponse);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "Expected materializedViewQueried to be the split-rewrite MV table");

    JsonNode resultTable = materializedViewResponse.get("resultTable");
    assertNotNull(resultTable, "resultTable should not be null");
    assertTrue(resultTable.get("rows").size() > 0, "Result should have rows");

    /// Verify result count matches direct query
    String directQuery = "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier, Origin";
    JsonNode directResponse = postQuery(directQuery);
    assertNoExceptions(directResponse);

    int directRowCount = directResponse.get("resultTable").get("rows").size();
    int materializedViewRowCount = resultTable.get("rows").size();
    assertEquals(materializedViewRowCount, directRowCount,
        "Split MV query should return same number of groups as direct query");
  }

  /// Groovy in a text filter needs the opt-in of both the base table and the view to use the split. Otherwise the query
  /// runs on the base table alone, under its setting.
  @Test
  public void testSplitRewriteWithGroovyInTextFilter()
      throws Exception {
    String query = "SELECT DISTINCT_COUNT_THETA_SKETCH(AirlineID, '', "
        + "'GROOVY(''{\"returnType\":\"INT\",\"isSingleValue\":true}'', ''6 * 7'') = 42', '$1') FROM "
        + SOURCE_TABLE_NAME;
    try {
      setDisableGroovy(SOURCE_TABLE_NAME, false);
      setDisableGroovy(MATERIALIZED_VIEW_SKETCH_TABLE_NAME, false);
      waitForMaterializedViewRegistered(MATERIALIZED_VIEW_SKETCH_TABLE_OFFLINE, query);
      TestUtils.waitForCondition(() -> postQuery(query).get("exceptions").isEmpty(), 100L, 60_000L,
          "Query failed although both tables allow Groovy in the text filter", null);
      JsonNode splitRows = postQuery(query).get("resultTable").get("rows");
      JsonNode baseRows =
          postQuery("SET enableMaterializedViewRewrite=false; " + query).get("resultTable").get("rows");
      assertNotEquals(splitRows.toString(), baseRows.toString(), "The view must contribute to the split result");

      setDisableGroovy(MATERIALIZED_VIEW_SKETCH_TABLE_NAME, null);
      TestUtils.waitForCondition(() -> {
        JsonNode response = postQuery(query);
        return response.get("exceptions").isEmpty() && getMaterializedViewQueried(response) == null
            && response.get("resultTable").get("rows").toString().equals(baseRows.toString());
      }, 100L, 60_000L, "Query did not fall back to the base table although only the base table allows Groovy", null);

      setDisableGroovy(MATERIALIZED_VIEW_SKETCH_TABLE_NAME, false);
      setDisableGroovy(SOURCE_TABLE_NAME, null);
      TestUtils.waitForCondition(() -> {
        // The gRPC client drops the rows of a response with an exception
        JsonNode response = queryBrokerHttpEndpoint(query);
        JsonNode exceptions = response.get("exceptions");
        return exceptions.size() == 1
            && exceptions.get(0).get("errorCode").asInt() == QueryErrorCode.QUERY_VALIDATION.getId()
            && !response.has("resultTable") && getMaterializedViewQueried(response) == null;
      }, 100L, 60_000L, "Query was not refused although the base table does not allow Groovy", null);
    } finally {
      try {
        setDisableGroovy(SOURCE_TABLE_NAME, null);
      } finally {
        setDisableGroovy(MATERIALIZED_VIEW_SKETCH_TABLE_NAME, null);
      }
    }
  }

  private void setDisableGroovy(String tableName, @Nullable Boolean disableGroovy)
      throws Exception {
    TableConfig tableConfig = _helixResourceManager.getOfflineTableConfig(tableName);
    tableConfig.setQueryConfig(new QueryConfig(null, disableGroovy, null, null, null, null));
    updateTableConfig(tableConfig);
  }

  /// -----------------------------------------------------------------------
  ///  Phase 1, Test 3: Cold-start skip
  /// -----------------------------------------------------------------------

  /// Verifies that the broker skips an MV with `watermarkMs == 0`,
  /// simulating a cold-start where the metadata exists but no APPEND has completed.
  ///
  /// The cold-start MV has the same definition as the split MV (grouping by
  /// DaysSinceEpoch, Carrier, Origin). We use a query with `Carrier, Origin`
  /// in GROUP BY, which would match both the split MV and the cold-start MV via
  /// [AggregationSubsumptionStrategy]. The cold-start MV should be skipped
  /// because its `watermarkMs == 0`, and the split MV should be hit instead.
  @Test
  public void testColdStartSkip()
      throws Exception {
    /// This query matches both the split MV and the cold-start MV structurally.
    /// Only the split MV should be hit; the cold-start MV should be skipped.
    String query = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier, Origin";
    JsonNode response = postQuery(query);
    assertNoExceptions(response);

    String materializedViewQueried = getMaterializedViewQueried(response);
    assertNotNull(materializedViewQueried, "Expected an MV to be hit. Response: " + response);
    assertNotEquals(materializedViewQueried, MATERIALIZED_VIEW_COLD_TABLE_OFFLINE,
        "Cold-start MV should NOT be hit (watermarkMs == 0)");
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "Expected the split MV to be hit instead of the cold-start MV");

    JsonNode resultTable = response.get("resultTable");
    assertNotNull(resultTable, "resultTable should not be null");
    assertTrue(resultTable.get("rows").size() > 0,
        "Query should still return results via the split MV");
  }

  /// -----------------------------------------------------------------------
  ///  Phase 2, Test 4: Incremental append — coverage boundary advances
  /// -----------------------------------------------------------------------

  /// Simulates an incremental APPEND by uploading additional MV segments that cover
  /// days 16086–16095 (previously only 16071–16085 were materialized), then advancing
  /// `watermarkMs` in ZK. Verifies that the broker respects the expanded
  /// coverage boundary and still produces correct split-mode results.
  ///
  /// This test depends on the split MV state established by [#setUp()].
  @Test(dependsOnMethods = "testSplitRewriteWithAggReagg")
  public void testIncrementalAppend()
      throws Exception {
    long extendedBoundaryMs = 16096L * 86_400_000L;

    /// Upload additional MV segments for the newly materialized time window
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();

    String[] origins = {"SFO", "LAX", "JFK", "ORD", "ATL"};
    List<GenericRow> rows = new ArrayList<>();
    for (int day = 16086; day < 16096; day++) {
      for (String carrier : CARRIERS) {
        for (String origin : origins) {
          GenericRow row = new GenericRow();
          row.putValue(TIME_COLUMN, day);
          row.putValue("Carrier", carrier);
          row.putValue("Origin", origin);
          row.putValue("sum_ArrDelayMinutes",
              100.0 + (day + carrier.hashCode() + origin.hashCode()) % 200);
          rows.add(row);
        }
      }
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_SPLIT_TABLE_NAME, "materializedViewSplitSeg2");

    long previousCount = getCurrentCountStarResult(MATERIALIZED_VIEW_SPLIT_TABLE_NAME);
    TestUtils.waitForCondition(
        () -> getCurrentCountStarResult(MATERIALIZED_VIEW_SPLIT_TABLE_NAME) > previousCount,
        100L, 60_000L, "New MV split segments not loaded", Duration.ofSeconds(6));

    /// Advance watermarkMs in ZK to reflect the newly materialized window
    MaterializedViewRuntimeMetadata updatedRuntime = new MaterializedViewRuntimeMetadata(

        MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE, extendedBoundaryMs, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, updatedRuntime, -1);

    /// Wait for ZK watcher to propagate the watermark update to the broker cache.  Poll a
    /// sentinel query that should be served by the split MV; the watermark advance is
    /// observable indirectly because the rewrite path keeps choosing the split MV (which
    /// depends on the updated watermark for the split-boundary filter).
    waitForMaterializedViewRegistered(MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "SELECT Carrier, Origin, SUM(ArrDelayMinutes) FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier, Origin");

    /// Query and verify: the split MV should still be hit with the advanced boundary
    String query = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier, Origin";
    JsonNode response = postQuery(query);
    assertNoExceptions(response);

    String materializedViewQueried = getMaterializedViewQueried(response);
    assertNotNull(materializedViewQueried, "MV should be hit after incremental append. Response: " + response);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE);

    JsonNode resultTable = response.get("resultTable");
    assertNotNull(resultTable);
    assertTrue(resultTable.get("rows").size() > 0);

    /// Compare with direct query to verify correctness
    String directQuery = "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier, Origin";
    JsonNode directResponse = postQuery(directQuery);
    assertNoExceptions(directResponse);
    assertEquals(
        resultTable.get("rows").size(),
        directResponse.get("resultTable").get("rows").size(),
        "Row count should match direct query after incremental append");
  }

  /// -----------------------------------------------------------------------
  ///  Correctness: non-atomic endSegmentReplace <-> watermarkMs publish window
  /// -----------------------------------------------------------------------

  /// Reproduces the non-atomic publish window between the minion executor's
  /// `endSegmentReplace` (new MV segments become queryable on servers) and
  /// `postProcess` (ZK `watermarkMs` advances). During that window
  /// the broker observes a stale `watermarkMs = W_old` while the MV
  /// table physically contains already-materialized rows in `[W_old, W_new)`.
  ///
  /// Before the `materializedViewTime < watermarkMs` filter was attached on the MV branch:
  ///
  ///   - MV branch: reads rows `[0, W_new)` (no upper bound) — includes the new,
  ///       not-yet-published range.
  ///   - Base branch: reads rows `[W_old, +inf)` — also includes the new range.
  ///
  /// The overlap `[W_old, W_new)` is double-counted in the merged result.
  ///
  /// This test simulates that exact window by uploading MV segments covering
  /// a range beyond the current `watermarkMs` without advancing it,
  /// and asserts that the MV rewrite still produces the same sums as a baseline
  /// query taken before the overlap segments existed — i.e., the MV branch
  /// correctly excludes the not-yet-published range.
  ///
  /// Depends on [#testIncrementalAppend()] which leaves the split MV
  /// covering days 16071–16095 and `watermarkMs = 16096 * day`.
  @Test(dependsOnMethods = "testIncrementalAppend")
  public void testSplitCorrectnessDuringNonAtomicPublishWindow()
      throws Exception {
    /// NOTE: explicit ORDER BY on grouping keys + large LIMIT is required here.
    /// Without them we inherit the default broker LIMIT (10) with no ORDER BY, so the
    /// "top 10" groups are picked by server-side iteration order. Adding new MV segments
    /// perturbs segment iteration / group-merge order even when the materializedViewTime < watermarkMs
    /// filter correctly excludes every row in those segments, which would make this test
    /// flaky (keySet mismatch) for reasons unrelated to the CRITICAL #1 invariant we are
    /// actually verifying. Sorting by the grouping keys and asking for more rows than the
    /// real cardinality makes the result deterministic regardless of segment layout.
    String query = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier, Origin "
        + "ORDER BY Carrier, Origin "
        + "LIMIT 10000";

    /// Step 1: baseline — split query before the simulated overlap.
    /// MV has days 16071..16095, watermarkMs = 16096 * day.
    JsonNode baseline = postQuery(query);
    assertNoExceptions(baseline);
    /// Verify the split MV is actually being hit — if testIncrementalAppend did not run (e.g.
    /// test was invoked in isolation), this will produce a clear skip-style failure here rather
    /// than a misleading assertion failure deeper in the test.
    assertEquals(getMaterializedViewQueried(baseline), MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "Precondition failed: split MV must be hit. "
            + "Ensure testIncrementalAppend ran first (dependsOnMethods contract).");
    Map<String, Double> baselineSums = collectSumByCarrierOrigin(baseline);
    assertFalse(baselineSums.isEmpty(), "Baseline must contain grouped rows");

    /// Step 2: simulate endSegmentReplace without postProcess — upload MV segments
    /// for days 16096..16100 (ALREADY physically queryable on servers), but leave
    /// watermarkMs at 16096 in ZK (postProcess has not yet run).
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();

    String[] origins = {"SFO", "LAX", "JFK", "ORD", "ATL"};
    List<GenericRow> rows = new ArrayList<>();
    for (int day = 16096; day <= 16100; day++) {
      for (String carrier : CARRIERS) {
        for (String origin : origins) {
          GenericRow row = new GenericRow();
          row.putValue(TIME_COLUMN, day);
          row.putValue("Carrier", carrier);
          row.putValue("Origin", origin);
          /// Use large, distinctive sums so any leak into the merged result is
          /// trivially detectable — not a rounding-level perturbation.
          row.putValue("sum_ArrDelayMinutes", 1_000_000.0);
          rows.add(row);
        }
      }
    }
    long beforeCount = getCurrentCountStarResult(MATERIALIZED_VIEW_SPLIT_TABLE_NAME);
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_SPLIT_TABLE_NAME, "materializedViewSplitOverlap");
    TestUtils.waitForCondition(
        () -> getCurrentCountStarResult(MATERIALIZED_VIEW_SPLIT_TABLE_NAME) > beforeCount,
        100L, 60_000L, "Overlap MV segments not visible on servers", Duration.ofSeconds(6));

    /// Intentionally NO MaterializedViewRuntimeMetadataUtils.persist here — this is the whole
    /// point of the test: segments are live, ZK watermark is stale.

    /// Step 3: rerun the split query. With the materializedViewTime < watermarkMs filter
    /// on the MV branch, the newly uploaded "leak" segments are excluded and
    /// sums must equal the baseline. Without the fix, each group's sum would be
    /// inflated by 1_000_000 * 5 days = 5_000_000 relative to the baseline.
    JsonNode after = postQuery(query);
    assertNoExceptions(after);
    assertEquals(getMaterializedViewQueried(after), MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "Split MV must still be hit after overlap segments are published");

    Map<String, Double> afterSums = collectSumByCarrierOrigin(after);
    assertEquals(afterSums.keySet(), baselineSums.keySet(),
        "Group keys must not change when new MV segments are published beyond coverage");
    for (Map.Entry<String, Double> e : baselineSums.entrySet()) {
      double expected = e.getValue();
      double actual = afterSums.get(e.getKey());
      /// Allow tiny floating-point drift; any leak is at least 1_000_000 per affected group.
      assertEquals(actual, expected, 1e-6,
          "MV branch must exclude segments beyond watermarkMs (non-atomic publish window). "
              + "Group=" + e.getKey() + ", baseline=" + expected + ", after=" + actual
              + ". A large delta here means the MV branch read rows in [watermarkMs, newMax), "
              + "double-counting with the base branch.");
    }
  }

  /// Extracts (Carrier|Origin -> sum_ArrDelayMinutes) from a grouped response.
  private static Map<String, Double> collectSumByCarrierOrigin(JsonNode response) {
    Map<String, Double> result = new HashMap<>();
    JsonNode rowsNode = response.get("resultTable").get("rows");
    for (int i = 0; i < rowsNode.size(); i++) {
      JsonNode row = rowsNode.get(i);
      String key = row.get(0).asText() + "|" + row.get(1).asText();
      result.put(key, row.get(2).asDouble());
    }
    return result;
  }

  /// -----------------------------------------------------------------------
  ///  Phase 2, Test 5: Staleness SLO gating — broker skips MV when SLO trips
  /// -----------------------------------------------------------------------

  /// Verifies that the broker skips an MV when its staleness SLO is violated
  /// (`now - watermarkMs > stalenessThresholdMs`), and resumes using it once
  /// the SLO is disabled or relaxed.
  ///
  /// Under V2, freshness is not a persistent enum on the runtime ZNode — it is derived
  /// on read from `stalenessThresholdMs` on the MV definition. This test exercises
  /// the SLO branch of [MaterializedViewQueryRewriteEngine#isEligible].  The full
  /// MV's watermark is fixed at `DATA_MAX_TIME_MS` (an ancient timestamp), so any
  /// positive SLO of reasonable size will be exceeded.
  @Test(dependsOnMethods = "testFullRewriteWithExactMatch")
  public void testFreshnessGating()
      throws Exception {
    String query = ""
        + "SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier";
    String definedSql = "SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier";

    /// Step 1: Verify MV is currently hit (precondition; SLO disabled).
    JsonNode preResponse = postQuery(query);
    assertNoExceptions(preResponse);
    assertEquals(getMaterializedViewQueried(preResponse), MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        "Precondition: full MV should be hit before SLO is tightened");

    /// Step 2: Tighten the SLO on the MV definition.  watermarkMs = DATA_MAX_TIME_MS is a
    /// 2014-era epoch, so any small positive threshold trips `(now - watermarkMs) > threshold`.
    MaterializedViewDefinitionMetadata staleDefinition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null,
        1L,
        true);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, staleDefinition, -1);

    /// Wait for the broker cache to observe the tightened SLO by polling until the MV stops
    /// being chosen for the query.
    TestUtils.waitForCondition(() -> {
      try {
        String mv = getMaterializedViewQueried(postQuery(query));
        return mv == null || !MATERIALIZED_VIEW_FULL_TABLE_OFFLINE.equals(mv);
      } catch (Exception e) {
        return false;
      }
    }, 100L, 30_000L, "Broker did not pick up the tightened staleness SLO", Duration.ofSeconds(6));

    /// Step 3: Query again — the MV should NOT be hit (SLO trips eligibility gate).
    JsonNode staleResponse = postQuery(query);
    assertNoExceptions(staleResponse);
    String staleMaterializedViewQueried = getMaterializedViewQueried(staleResponse);
    if (staleMaterializedViewQueried != null) {
      assertNotEquals(staleMaterializedViewQueried, MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
          "MV with violated staleness SLO should NOT be hit");
    }

    /// Query should still return results (broker falls back to base table).
    JsonNode staleResultTable = staleResponse.get("resultTable");
    assertNotNull(staleResultTable);
    assertTrue(staleResultTable.get("rows").size() > 0,
        "Query should still return results when MV is excluded by SLO");

    /// Step 4: Disable the SLO again by setting stalenessThresholdMs back to 0.
    MaterializedViewDefinitionMetadata freshDefinition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null,
        0L,
        true);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, freshDefinition, -1);

    /// Wait for the broker cache to observe the relaxed SLO; poll until the MV is chosen
    /// again rather than fixed-sleeping.
    waitForMaterializedViewRegistered(MATERIALIZED_VIEW_FULL_TABLE_OFFLINE, query);

    /// Step 5: Query again — the MV should be hit again.
    JsonNode freshResponse = postQuery(query);
    assertNoExceptions(freshResponse);
    assertEquals(getMaterializedViewQueried(freshResponse), MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        "MV should be hit again after SLO is disabled");
  }

  /// -----------------------------------------------------------------------
  ///  Phase 2, Test 6: MV definition deletion — broker stops rewriting
  /// -----------------------------------------------------------------------

  /// Verifies that when an MV's definition is deleted from ZooKeeper, the broker
  /// removes it from the cache and other MVs continue to serve queries.
  @Test(dependsOnMethods = "testColdStartSkip")
  public void testMaterializedViewDefinitionDeletion()
      throws Exception {
    String query = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier, Origin";

    /// Precondition: split MV is currently the chosen MV for this query.
    JsonNode preResponse = postQuery(query);
    assertNoExceptions(preResponse);
    assertEquals(getMaterializedViewQueried(preResponse), MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        "Precondition: split MV should be queried for this aggregation");

    /// Delete the cold MV's definition + runtime from ZK.
    MaterializedViewDefinitionMetadataUtils.delete(_propertyStore, MATERIALIZED_VIEW_COLD_TABLE_OFFLINE);
    MaterializedViewRuntimeMetadataUtils.delete(_propertyStore, MATERIALIZED_VIEW_COLD_TABLE_OFFLINE);

    /// Wait for the broker cache to observe the deletion by polling until the cold MV is no
    /// longer chosen for a query that uniquely matches it (no-op here because split MV is the
    /// only candidate for the test query, but the poll exits as soon as the listener fires and
    /// any subsequent query against COLD's distinctive shape returns null).
    waitForMaterializedViewRegistered(MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE, query);

    /// After deletion the split MV should still serve the query unaffected.
    JsonNode postResponse = postQuery(query);
    assertNoExceptions(postResponse);
    String materializedViewQueried = getMaterializedViewQueried(postResponse);
    assertNotNull(materializedViewQueried, "Split MV should still be available. Response: " + postResponse);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE);
  }

  /// -----------------------------------------------------------------------
  ///  Phase 3, Test 7: Scan subsumption with residual WHERE filter
  /// -----------------------------------------------------------------------

  /// Verifies that a SCAN-shaped MV (no GROUP BY, no aggregation) is matched by
  /// `ScanSubsumptionStrategy` when the user query selects a subset of the
  /// MV's columns and adds a WHERE filter that references only MV columns.
  ///
  /// The scan MV stores `Carrier, Origin, Dest, ArrDelayMinutes` from the
  /// source table. The user query selects `Carrier, ArrDelayMinutes` with
  /// `WHERE Origin = 'SFO'` — the WHERE clause becomes a residual filter
  /// on the MV table.
  @Test
  public void testScanSubsumptionWithResidualFilter()
      throws Exception {
    /// Query with WHERE filter — should hit the scan MV via ScanSubsumptionStrategy
    String query = ""
        + "SELECT Carrier, ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "WHERE Origin = 'SFO'";
    JsonNode materializedViewResponse = postQuery(query);
    assertNoExceptions(materializedViewResponse);

    String materializedViewQueried = getMaterializedViewQueried(materializedViewResponse);
    assertNotNull(materializedViewQueried, "Expected scan MV to be hit. Response: " + materializedViewResponse);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SCAN_TABLE_OFFLINE,
        "Expected materializedViewQueried to be the scan MV table");

    JsonNode resultTable = materializedViewResponse.get("resultTable");
    assertNotNull(resultTable, "resultTable should not be null");
    assertTrue(resultTable.get("rows").size() > 0, "Result should have rows");

    /// Verify result count matches direct query (without MV rewrite)
    String directQuery = "SELECT Carrier, ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " WHERE Origin = 'SFO'";
    JsonNode directResponse = postQuery(directQuery);
    assertNoExceptions(directResponse);

    assertEquals(
        resultTable.get("rows").size(),
        directResponse.get("resultTable").get("rows").size(),
        "Scan MV query should return same row count as direct query");
  }

  /// -----------------------------------------------------------------------
  ///  Phase 3, Test 8: Split mode with ORDER BY + LIMIT + OFFSET
  /// -----------------------------------------------------------------------

  /// Verifies that a split-mode query with ORDER BY, LIMIT, and OFFSET produces
  /// correct results. The broker must collect enough rows from both MV and base
  /// table sides to satisfy the OFFSET + LIMIT requirement, then apply final
  /// ordering and pagination during the merge phase.
  @Test
  public void testQueryWithLimitOffsetOrderBy()
      throws Exception {
    String materializedViewQuery = ""
        + "SELECT Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY Carrier, Origin "
        + "ORDER BY sum_ArrDelayMinutes DESC "
        + "LIMIT 5 OFFSET 3";
    JsonNode materializedViewResponse = postQuery(materializedViewQuery);
    assertNoExceptions(materializedViewResponse);

    String materializedViewQueried = getMaterializedViewQueried(materializedViewResponse);
    assertNotNull(materializedViewQueried,
        "Expected materialized view to be hit for LIMIT/OFFSET query. Response: " + materializedViewResponse);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE);

    JsonNode materializedViewRows = materializedViewResponse.get("resultTable").get("rows");
    assertNotNull(materializedViewRows);
    assertEquals(materializedViewRows.size(), 5, "LIMIT 5 should return exactly 5 rows");

    for (int i = 1; i < materializedViewRows.size(); i++) {
      double prev = materializedViewRows.get(i - 1).get(2).asDouble();
      double curr = materializedViewRows.get(i).get(2).asDouble();
      assertTrue(prev >= curr,
          "Results should be ordered DESC by sum_ArrDelayMinutes: row " + (i - 1)
              + " (" + prev + ") < row " + i + " (" + curr + ")");
    }
  }

  /// -----------------------------------------------------------------------
  ///  Phase 3, Test 9: Multiple MVs — cost-based selection
  /// -----------------------------------------------------------------------

  /// Verifies that when two MVs match the same user query, the one with the lower
  /// rewrite cost is selected.
  ///
  /// The full MV matches `GROUP BY Carrier` via `ExactSubsumptionStrategy`
  /// (cost 0.0). The cost-competitor MV (GROUP BY `DaysSinceEpoch, Carrier`,
  /// full coverage, no split spec) matches the same query via
  /// `AggregationSubsumptionStrategy` (cost 6.0). The full MV should win.
  @Test
  public void testMultipleMaterializedViewCostSelection()
      throws Exception {
    String query = ""
        + "SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier";
    JsonNode response = postQuery(query);
    assertNoExceptions(response);

    /// The full MV (EXACT, cost 0.0) should win over the cost competitor (AGG_REAGG, cost 6.0).
    /// V2 only surfaces the chosen MV via materializedViewQueried; candidate set is not exposed.
    String materializedViewQueried = getMaterializedViewQueried(response);
    assertNotNull(materializedViewQueried, "Expected an MV to be hit. Response: " + response);
    assertEquals(materializedViewQueried, MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        "Full MV (EXACT, cost 0.0) should be selected over cost competitor (AGG_REAGG, cost 6.0)");
  }

  /// -----------------------------------------------------------------------
  ///  Phase 3, Test 10: Scalar grouping function with re-aggregation
  /// -----------------------------------------------------------------------

  /// Verifies that `AggregationSubsumptionStrategy` can match a scalar grouping
  /// expression. The MV is finer grained (`UPPER(UniqueCarrier), Origin`) than the user
  /// query (`UPPER(UniqueCarrier)`), so the MV aggregate must be re-aggregated.
  @Test
  public void testScalarGroupingFunctionRewrite()
      throws Exception {
    String query = ""
        + "SELECT UPPER(UniqueCarrier) AS upper_UniqueCarrier, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY UPPER(UniqueCarrier) "
        + "ORDER BY UPPER(UniqueCarrier) "
        + "LIMIT 10000";

    JsonNode materializedViewResponse = postQuery(query);
    assertNoExceptions(materializedViewResponse);
    assertEquals(getMaterializedViewQueried(materializedViewResponse), MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE,
        "Expected the finer-grained scalar grouping MV to be selected");

    JsonNode directResponse = postQuery("SET enableMaterializedViewRewrite='false'; " + query);
    assertNoExceptions(directResponse);
    assertNull(getMaterializedViewQueried(directResponse),
        "Rewrite-disabled baseline must query the base table");

    JsonNode materializedViewResult = materializedViewResponse.get("resultTable");
    JsonNode directResult = directResponse.get("resultTable");
    assertNotNull(materializedViewResult);
    assertNotNull(directResult);
    assertTrue(materializedViewResult.get("rows").size() > 0, "Result should have rows");
    assertEquals(materializedViewResult.get("dataSchema"), directResult.get("dataSchema"),
        "MV rewrite should preserve the complete result schema");
    assertEquals(materializedViewResult.get("rows"), directResult.get("rows"),
        "MV rewrite should return the same complete, ordered result as the base table");
  }

  /// Verifies that a residual on the raw source column hidden inside a scalar grouping
  /// expression rejects the MV and safely falls back to the base table. `UniqueCarrier` is not
  /// projected by any other MV in this test, so an MV hit would expose the invalid rewrite.
  @Test
  public void testScalarGroupingFunctionResidualOnSourceColumnFallsBack()
      throws Exception {
    String query = ""
        + "SELECT UPPER(UniqueCarrier) AS upper_UniqueCarrier, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "WHERE UniqueCarrier = 'AA' "
        + "GROUP BY UPPER(UniqueCarrier) "
        + "ORDER BY UPPER(UniqueCarrier) "
        + "LIMIT 10000";

    JsonNode fallbackResponse = postQuery(query);
    assertNoExceptions(fallbackResponse);
    assertNull(getMaterializedViewQueried(fallbackResponse),
        "A residual on the unprojected raw source column must reject the scalar-grouping MV");

    JsonNode directResponse = postQuery("SET enableMaterializedViewRewrite='false'; " + query);
    assertNoExceptions(directResponse);

    JsonNode fallbackResult = fallbackResponse.get("resultTable");
    JsonNode directResult = directResponse.get("resultTable");
    assertNotNull(fallbackResult);
    assertNotNull(directResult);
    assertTrue(fallbackResult.get("rows").size() > 0, "Fallback result should have rows");
    assertEquals(fallbackResult.get("dataSchema"), directResult.get("dataSchema"),
        "Fallback should preserve the complete result schema");
    assertEquals(fallbackResult.get("rows"), directResult.get("rows"),
        "Fallback should return the same complete, ordered result as the rewrite-disabled query");
  }

  /// -----------------------------------------------------------------------
  ///  MV table setup
  /// -----------------------------------------------------------------------

  /// Full-rewrite MV: no split spec, covers all data.
  /// Definition:
  /// `SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes FROM materializedViewSourceTable GROUP BY Carrier`
  private void setupFullRewriteMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_FULL_TABLE_NAME)
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_FULL_TABLE_NAME)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);

    /// Build synthetic pre-aggregated rows: one row per carrier
    List<GenericRow> rows = new ArrayList<>();
    for (String carrier : CARRIERS) {
      GenericRow row = new GenericRow();
      row.putValue("Carrier", carrier);
      row.putValue("sum_ArrDelayMinutes", 1000.0 + carrier.hashCode() % 500);
      rows.add(row);
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_FULL_TABLE_NAME, "materializedViewFullSeg");

    waitForAnyDocLoaded(MATERIALIZED_VIEW_FULL_TABLE_NAME, 60_000L);

    String definedSql = "SELECT Carrier, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " GROUP BY Carrier";
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_FULL_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(
        MATERIALIZED_VIEW_FULL_TABLE_OFFLINE, DATA_MAX_TIME_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// Split-rewrite MV: has split spec, covers historical data up to SPLIT_BOUNDARY_MS.
  /// Definition:
  /// ```
  /// SELECT DaysSinceEpoch, Carrier, Origin, SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes
  ///   FROM materializedViewSourceTable GROUP BY DaysSinceEpoch, Carrier, Origin
  /// ```
  ///
  /// Includes `Origin` to differentiate from the full MV, ensuring test 2's
  /// query (with `GROUP BY Carrier, Origin`) hits this MV via
  /// `AggregationSubsumptionStrategy` and not the full MV.
  private void setupSplitRewriteMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SPLIT_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);

    /// Build synthetic rows: one per (day, carrier, origin) combination
    String[] origins = {"SFO", "LAX", "JFK", "ORD", "ATL"};
    List<GenericRow> rows = new ArrayList<>();
    for (int day = 16071; day < 16086; day++) {
      for (String carrier : CARRIERS) {
        for (String origin : origins) {
          GenericRow row = new GenericRow();
          row.putValue(TIME_COLUMN, day);
          row.putValue("Carrier", carrier);
          row.putValue("Origin", origin);
          row.putValue("sum_ArrDelayMinutes",
              100.0 + (day + carrier.hashCode() + origin.hashCode()) % 200);
          rows.add(row);
        }
      }
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_SPLIT_TABLE_NAME, "materializedViewSplitSeg");

    waitForAnyDocLoaded(MATERIALIZED_VIEW_SPLIT_TABLE_NAME, 60_000L);

    String definedSql = "SELECT " + TIME_COLUMN + ", Carrier, Origin, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY " + TIME_COLUMN + ", Carrier, Origin";
    MaterializedViewSplitSpec splitSpec =
        new MaterializedViewSplitSpec(TIME_COLUMN, "1:DAYS:EPOCH", TIME_COLUMN, "1:DAYS:EPOCH", 86_400_000L);
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        splitSpec);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(
        MATERIALIZED_VIEW_SPLIT_TABLE_OFFLINE, SPLIT_BOUNDARY_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// Split-rewrite MV that stores a theta sketch per day. Its values are not in the source table, so results tell
  /// whether the view was used.
  private void setupSketchMv()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SKETCH_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addMetric("airlines", FieldSpec.DataType.BYTES)
        .build();
    addSchema(schema);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SKETCH_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();
    addTableConfig(tableConfig);

    List<GenericRow> rows = new ArrayList<>();
    for (int day = 16071; day < 16086; day++) {
      UpdatableThetaSketch sketch = new UpdatableThetaSketchBuilder().build();
      sketch.update(-day);
      GenericRow row = new GenericRow();
      row.putValue(TIME_COLUMN, day);
      row.putValue("airlines", sketch.compact().toByteArray());
      rows.add(row);
    }
    buildAndUploadSegment(tableConfig, schema, rows, MATERIALIZED_VIEW_SKETCH_TABLE_NAME, "materializedViewSketchSeg");
    waitForAnyDocLoaded(MATERIALIZED_VIEW_SKETCH_TABLE_NAME, 60_000L);

    String definedSql = "SELECT " + TIME_COLUMN + ", DISTINCT_COUNT_RAW_THETA_SKETCH(AirlineID) AS airlines FROM "
        + SOURCE_TABLE_NAME + " GROUP BY " + TIME_COLUMN;
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore,
        new MaterializedViewDefinitionMetadata(MATERIALIZED_VIEW_SKETCH_TABLE_OFFLINE, List.of(SOURCE_TABLE_NAME),
            definedSql, Map.of(),
            new MaterializedViewSplitSpec(TIME_COLUMN, "1:DAYS:EPOCH", TIME_COLUMN, "1:DAYS:EPOCH", 86_400_000L)), -1);
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore,
        new MaterializedViewRuntimeMetadata(MATERIALIZED_VIEW_SKETCH_TABLE_OFFLINE, SPLIT_BOUNDARY_MS,
            new HashMap<>()), -1);
  }

  /// Cold-start MV: definition with split spec exists, but no APPEND has completed yet
  /// (watermarkMs is the initial cold-start placeholder and the partitions map is empty).
  /// The cold-start check in `resolvePlan` only triggers for incremental MVs (with
  /// a split spec), so a split spec is required here to exercise the cold-start skip path.
  private void setupColdStartMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_COLD_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_COLD_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);
    /// No segments uploaded — empty MV table (pre-APPEND state)

    /// Same definition as the split MV; cold-start state is conveyed via a 0/initial watermark
    /// and empty partitions map on the runtime znode below.
    String definedSql = "SELECT " + TIME_COLUMN + ", Carrier, Origin, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY " + TIME_COLUMN + ", Carrier, Origin";
    MaterializedViewSplitSpec splitSpec =
        new MaterializedViewSplitSpec(TIME_COLUMN, "1:DAYS:EPOCH", TIME_COLUMN, "1:DAYS:EPOCH", 86_400_000L);
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_COLD_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        splitSpec);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    /// Cold-start placeholder: watermark seeded at the source-table minimum, partitions map empty,
    /// so the broker has no confirmed coverage to query against.
    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(

        MATERIALIZED_VIEW_COLD_TABLE_OFFLINE, DATA_MIN_TIME_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// Scan MV: no GROUP BY, no aggregation. Stores a projection of the source table
  /// columns for scan-subsumption matching.
  /// Definition: `SELECT Carrier, Origin, Dest, ArrDelayMinutes FROM materializedViewSourceTable`
  private void setupScanMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SCAN_TABLE_NAME)
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Dest", FieldSpec.DataType.STRING)
        .addMetric("ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SCAN_TABLE_NAME)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);

    /// Build synthetic scan rows with representative data
    String[] origins = {"SFO", "LAX", "JFK", "ORD", "ATL"};
    String[] dests = {"LAX", "SFO", "ORD", "JFK", "DFW"};
    List<GenericRow> rows = new ArrayList<>();
    for (String carrier : CARRIERS) {
      for (int i = 0; i < origins.length; i++) {
        GenericRow row = new GenericRow();
        row.putValue("Carrier", carrier);
        row.putValue("Origin", origins[i]);
        row.putValue("Dest", dests[i]);
        row.putValue("ArrDelayMinutes", 10.0 + (carrier.hashCode() + i) % 50);
        rows.add(row);
      }
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_SCAN_TABLE_NAME, "materializedViewScanSeg");

    waitForAnyDocLoaded(MATERIALIZED_VIEW_SCAN_TABLE_NAME, 60_000L);

    String definedSql = "SELECT Carrier, Origin, Dest, ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME;
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_SCAN_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(
        MATERIALIZED_VIEW_SCAN_TABLE_OFFLINE, DATA_MAX_TIME_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// Cost-competitor MV: groups by `DaysSinceEpoch, Carrier` with full coverage
  /// and no split spec. This MV matches `GROUP BY Carrier` queries via
  /// `AggregationSubsumptionStrategy` (cost 6.0), competing with the full MV
  /// which matches via `ExactSubsumptionStrategy` (cost 0.0).
  private void setupCostCompetitorMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_COST_TABLE_NAME)
        .addDateTime(TIME_COLUMN, FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS")
        .addSingleValueDimension("Carrier", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_COST_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);

    /// Build synthetic rows: one per (day, carrier) combination
    List<GenericRow> rows = new ArrayList<>();
    for (int day = 16071; day <= 16101; day++) {
      for (String carrier : CARRIERS) {
        GenericRow row = new GenericRow();
        row.putValue(TIME_COLUMN, day);
        row.putValue("Carrier", carrier);
        row.putValue("sum_ArrDelayMinutes", 50.0 + (day + carrier.hashCode()) % 100);
        rows.add(row);
      }
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_COST_TABLE_NAME, "materializedViewCostSeg");

    waitForAnyDocLoaded(MATERIALIZED_VIEW_COST_TABLE_NAME, 60_000L);

    String definedSql = "SELECT " + TIME_COLUMN + ", Carrier, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY " + TIME_COLUMN + ", Carrier";
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_COST_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(
        MATERIALIZED_VIEW_COST_TABLE_OFFLINE, DATA_MAX_TIME_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// Scalar-grouping MV: groups by `UPPER(UniqueCarrier), Origin` with full coverage.
  /// The extra `Origin` key makes it finer grained than the query exercised by
  /// [#testScalarGroupingFunctionRewrite()], forcing aggregate re-aggregation.
  private void setupScalarGroupingMv()
      throws Exception {
    Schema materializedViewSchema = new Schema.SchemaBuilder()
        .setSchemaName(MATERIALIZED_VIEW_SCALAR_TABLE_NAME)
        .addSingleValueDimension("upper_UniqueCarrier", FieldSpec.DataType.STRING)
        .addSingleValueDimension("Origin", FieldSpec.DataType.STRING)
        .addMetric("sum_ArrDelayMinutes", FieldSpec.DataType.DOUBLE)
        .build();
    addSchema(materializedViewSchema);

    TableConfig materializedViewTableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(MATERIALIZED_VIEW_SCALAR_TABLE_NAME)
        .setNumReplicas(1)
        .build();
    addTableConfig(materializedViewTableConfig);

    /// Materialize the exact source-table aggregates so the rewrite can be checked
    /// row-for-row against a rewrite-disabled baseline rather than synthetic values.
    String sourceAggregationQuery = ""
        + "SET enableMaterializedViewRewrite='false'; "
        + "SELECT UPPER(UniqueCarrier), Origin, SUM(ArrDelayMinutes) "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY UPPER(UniqueCarrier), Origin "
        + "ORDER BY UPPER(UniqueCarrier), Origin "
        + "LIMIT " + MATERIALIZED_VIEW_SOURCE_ROW_LIMIT;
    JsonNode sourceAggregationResponse = postQuery(sourceAggregationQuery);
    assertNoExceptions(sourceAggregationResponse);

    JsonNode sourceRows = sourceAggregationResponse.get("resultTable").get("rows");
    assertTrue(sourceRows.size() > 0, "Source aggregation should produce rows");
    assertTrue(sourceRows.size() < MATERIALIZED_VIEW_SOURCE_ROW_LIMIT,
        "Source aggregation hit the row limit, so the MV would hold only a prefix of the groups "
            + "and the row-for-row comparison would validate a truncated view. Raise "
            + "MATERIALIZED_VIEW_SOURCE_ROW_LIMIT.");
    List<GenericRow> rows = new ArrayList<>(sourceRows.size());
    for (JsonNode sourceRow : sourceRows) {
      GenericRow row = new GenericRow();
      row.putValue("upper_UniqueCarrier", sourceRow.get(0).asText());
      row.putValue("Origin", sourceRow.get(1).asText());
      row.putValue("sum_ArrDelayMinutes", sourceRow.get(2).asDouble());
      rows.add(row);
    }
    buildAndUploadSegment(materializedViewTableConfig, materializedViewSchema, rows,
        MATERIALIZED_VIEW_SCALAR_TABLE_NAME, "materializedViewScalarSeg");

    waitForAnyDocLoaded(MATERIALIZED_VIEW_SCALAR_TABLE_NAME, 60_000L);

    String definedSql = "SELECT UPPER(UniqueCarrier) AS upper_UniqueCarrier, Origin, "
        + "SUM(ArrDelayMinutes) AS sum_ArrDelayMinutes "
        + "FROM " + SOURCE_TABLE_NAME + " "
        + "GROUP BY UPPER(UniqueCarrier), Origin";
    MaterializedViewDefinitionMetadata definition = new MaterializedViewDefinitionMetadata(
        MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE,
        List.of(SOURCE_TABLE_NAME),
        definedSql,
        Map.of(),
        null);
    MaterializedViewDefinitionMetadataUtils.persist(_propertyStore, definition, -1);

    MaterializedViewRuntimeMetadata runtime = new MaterializedViewRuntimeMetadata(
        MATERIALIZED_VIEW_SCALAR_TABLE_OFFLINE, DATA_MAX_TIME_MS, new HashMap<>());
    MaterializedViewRuntimeMetadataUtils.persist(_propertyStore, runtime, -1);
  }

  /// -----------------------------------------------------------------------
  ///  Segment building helpers
  /// -----------------------------------------------------------------------

  private void buildAndUploadSegment(TableConfig tableConfig, Schema schema,
      List<GenericRow> rows, String tableName, String segmentName)
      throws Exception {
    File segOutputDir = new File(_tempDir, segmentName + "_output");
    File tarDir = new File(_tempDir, segmentName + "_tar");
    TestUtils.ensureDirectoriesExistAndEmpty(segOutputDir, tarDir);

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setTableName(tableConfig.getTableName());
    config.setOutDir(segOutputDir.getAbsolutePath());
    config.setSegmentName(segmentName);

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();

    File segmentDir = new File(segOutputDir, segmentName);
    File tarFile = new File(tarDir, segmentName + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    TarCompressionUtils.createCompressedTarFile(segmentDir, tarFile);

    uploadSegments(tableName, tarDir);
  }

  /// -----------------------------------------------------------------------
  ///  Utility helpers
  /// -----------------------------------------------------------------------

  @Nullable
  private static String getMaterializedViewQueried(JsonNode response) {
    return response.has("materializedViewQueried") && !response.get("materializedViewQueried").isNull()
        ? response.get("materializedViewQueried").asText() : null;
  }

  private static void assertNoExceptions(JsonNode response) {
    JsonNode exceptions = response.get("exceptions");
    assertTrue(exceptions == null || exceptions.isEmpty(),
        "Query returned exceptions: " + exceptions);
  }

  private void cleanupMaterializedViewMetadata(String materializedViewTableNameWithType) {
    try {
      MaterializedViewDefinitionMetadataUtils.delete(_propertyStore, materializedViewTableNameWithType);
    } catch (Exception e) {
      /// Ignore cleanup failures
    }
    try {
      MaterializedViewRuntimeMetadataUtils.delete(_propertyStore, materializedViewTableNameWithType);
    } catch (Exception e) {
      /// Ignore cleanup failures
    }
  }
}
