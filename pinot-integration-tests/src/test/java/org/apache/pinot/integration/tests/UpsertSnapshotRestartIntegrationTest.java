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

import com.google.common.base.Joiner;
import java.io.File;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.Lock;
import java.util.function.Predicate;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.helix.model.IdealState;
import org.apache.pinot.client.ResultSetGroup;
import org.apache.pinot.common.metrics.MetricValueUtils;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.restlet.resources.RebalanceConfig;
import org.apache.pinot.common.restlet.resources.RebalanceResult;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.config.TagNameUtils;
import org.apache.pinot.core.data.manager.BaseTableDataManager;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager.SnapshotPass;
import org.apache.pinot.segment.local.utils.WatermarkUtils;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.server.starter.helix.BaseServerStarter;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceAssignmentConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.table.assignment.InstanceReplicaGroupPartitionConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceTagPoolConfig;
import org.apache.pinot.spi.config.table.assignment.SegmentAssignmentConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.FileFormat;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/// Restarts the server of a full upsert table with metadata TTL, snapshot and preload enabled, consuming from Kafka.
/// The OFFLINE tests upload segments instead, and cover a restart, a table reload and a rebalance.
/// Holding the segmentLock of the first segment while the next segment is committed makes the snapshot pass skip it,
/// like a segment reload holding the lock does, so its snapshot on disk is stale or missing while it is out of TTL.
/// The restarted server must still return exactly one row per primary key, i.e. the segment must not be added as out
/// of TTL with the stale snapshot, or with all docs valid when there is no snapshot.
public class UpsertSnapshotRestartIntegrationTest extends BaseClusterIntegrationTestSet {
  private static final String CSV_HEADER = "playerId,name,game,score,timestampInEpoch,deleted";
  private static final int NUM_KEYS = 20;
  /// Must be smaller than the comparison-column gap between phase 1 (~1k) and phase 2 (~200k) so seg0 is out of TTL
  /// after phase 2.
  private static final double TTL_MS = 100_000d;
  private static final long PHASE1_BASE_TS = 1_000L;
  private static final long PHASE2_BASE_TS = 200_000L;
  private static final long OFFLINE_BASE_TS = 1_700_000_000_000L;
  /// segB is newer than segA by less than the gap to phase 2, so the key in both is out of TTL after segC.
  private static final long SEG_B_OFFSET = 500L;
  private static final long WAIT_MS = 300_000L;

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);
    startZk();
    startController();
    startBroker();
    startServers(1);
    startKafkaWithoutTopic();
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    stopServer();
    stopBroker();
    stopController();
    stopKafka();
    stopZk();
    FileUtils.deleteDirectory(_tempDir);
  }

  @Override
  protected String getSchemaFileName() {
    return "upsert_table_test.schema";
  }

  @Nullable
  @Override
  protected String getTimeColumnName() {
    return "timestampInEpoch";
  }

  @Override
  protected String getPartitionColumn() {
    return "playerId";
  }

  @Override
  protected int getNumKafkaPartitions() {
    return 1;
  }

  @Override
  protected int getRealtimeSegmentFlushSize() {
    return NUM_KEYS;
  }

  @Override
  protected void overrideServerConf(PinotConfiguration serverConf) {
    serverConf.setProperty(Joiner.on(".")
        .join(Server.INSTANCE_DATA_MANAGER_CONFIG_PREFIX, Server.Upsert.CONFIG_PREFIX,
            Server.Upsert.DEFAULT_ENABLE_SNAPSHOT), "true");
    serverConf.setProperty(Joiner.on(".")
        .join(Server.INSTANCE_DATA_MANAGER_CONFIG_PREFIX, Server.Upsert.CONFIG_PREFIX,
            Server.Upsert.DEFAULT_ENABLE_PRELOAD), "true");
  }

  @Test
  public void testRestartWithoutLockContention()
      throws Exception {
    runScenario("noContention", false, false, false);
  }

  @Test
  public void testRestartWithStaleSnapshot()
      throws Exception {
    runScenario("staleSnapshot", true, false, false);
  }

  @Test
  public void testRestartWithMissingSnapshot()
      throws Exception {
    runScenario("missingSnapshot", true, true, false);
  }

  @Test
  public void testReloadAfterRestart()
      throws Exception {
    runScenario("reload", true, false, true);
  }

  /// An OFFLINE table has no consuming segment, so it takes the snapshot after each upload. Once seg1 replaces every
  /// row of seg0 but one, seg0 is out of TTL and the key only in seg0 is removed by the TTL cleanup, while its row
  /// stays valid. The restarted server adds seg0 as out of TTL with its snapshot, and must still return one row per
  /// primary key. An upload after the restart takes the snapshot again.
  /// This cluster has no segment preload threads, so segments are added through the regular flow after the restart.
  // Runs last: ControllerLeaderLocator keeps the HelixManager of the first server in the JVM, so after this restart
  // the REALTIME tests could not find the controller leader to commit their segments once its cache expires
  @Test(priority = 1)
  public void testOfflineRestart()
      throws Exception {
    String table = "upsertSnapshotRestart_offline";
    String offlineTable = TableNameBuilder.OFFLINE.tableNameWithType(table);
    Schema schema = createSchema();
    schema.setSchemaName(table);
    addSchema(schema);
    TableConfig tableConfig = createOfflineUpsertTableConfig(table);
    addTableConfig(tableConfig);

    // Key NUM_KEYS + 1 is only in seg0
    uploadOfflineSegment(tableConfig, schema, PHASE1_BASE_TS, NUM_KEYS + 1, "0");
    uploadOfflineSegment(tableConfig, schema, PHASE2_BASE_TS, NUM_KEYS, "1");
    waitForRawRowCount(table, 2 * NUM_KEYS + 1);
    waitForSnapshotPass(offlineTable, pass -> pass.numSegments() == 2);
    TestUtils.waitForCondition(aVoid -> MetricValueUtils.getPartitionGaugeValue(ServerMetrics.get(), offlineTable, 0,
        ServerGauge.UPSERT_PRIMARY_KEYS_COUNT) == NUM_KEYS, 500L, WAIT_MS,
        "expected the key only in seg0 to be removed as out of TTL");
    // seg0 keeps the row of the key only in seg0, and seg1 has every other key
    assertEquals(numSnapshotValidDocs(offlineTable), Map.of("0", 1, "1", NUM_KEYS));
    assertRows(rowsQuery(table), expectedOfflineRows(PHASE2_BASE_TS));

    _serverStarters.set(0, restartServer(_serverStarters.get(0)));
    waitForRawRowCount(table, 2 * NUM_KEYS + 1);
    assertRows(rowsQuery(table), expectedOfflineRows(PHASE2_BASE_TS));

    long phase3BaseTs = PHASE2_BASE_TS + (long) TTL_MS;
    uploadOfflineSegment(tableConfig, schema, phase3BaseTs, NUM_KEYS, "2");
    waitForRawRowCount(table, 3 * NUM_KEYS + 1);
    // seg2 replaces every row of seg1
    Map<String, Integer> expectedSnapshotValidDocs = Map.of("0", 1, "1", 0, "2", NUM_KEYS);
    TestUtils.waitForCondition(aVoid -> numSnapshotValidDocs(offlineTable).equals(expectedSnapshotValidDocs), 500L,
        WAIT_MS, "expected the snapshots to be taken after the upload");
    assertRows(rowsQuery(table), expectedOfflineRows(phase3BaseTs));
    dropOfflineTable(table);
  }

  /// A restart with segment preload threads preloads the segments with a validDocIds snapshot before the Helix state
  /// transitions, using the TTL watermark on disk, instead of adding them through the regular flow as in
  /// testOfflineRestart. The valid docs, the key map and the rows must be the same as before the restart: the key
  /// removed as out of TTL must not come back, and its row in segA must stay hidden.
  // Runs after testOfflineRestart, so that the preload threads it turns on don't apply to that restart
  @Test(priority = 2)
  public void testOfflineRestartWithPreload()
      throws Exception {
    String table = "upsertSnapshotRestart_offlinePreload";
    String offlineTable = TableNameBuilder.OFFLINE.tableNameWithType(table);
    createOfflineTableWithExpiredKey(table, "preload");
    waitForSnapshotPass(offlineTable, pass -> pass.numSegments() == 3);
    assertEquals(numSnapshotValidDocs(offlineTable), Map.of("A", 0, "B", 1, "C", NUM_KEYS));
    // The watermark is the largest comparison value, i.e. the row of key NUM_KEYS in segC
    File watermarkFile =
        new File(tdm(offlineTable).getTableDataDir(), V1Constants.TTL_WATERMARK_TABLE_PARTITION + 0);
    assertEquals(WatermarkUtils.loadWatermark(watermarkFile, Double.NEGATIVE_INFINITY),
        (double) (OFFLINE_BASE_TS + PHASE2_BASE_TS + NUM_KEYS));

    BaseServerStarter serverStarter = _serverStarters.get(0);
    serverStarter.getConfig()
        .setProperty(Server.INSTANCE_DATA_MANAGER_CONFIG_PREFIX + ".max.segment.preload.threads", "1");
    _serverStarters.set(0, restartServer(serverStarter));
    waitForRawRowCount(table, 3 * NUM_KEYS + 2);
    // The preload time is recorded only when the segments are preloaded
    assertTrue(ServerMetrics.get().getMetricsRegistry().allMetrics().keySet().stream()
            .map(metricName -> metricName.getMetricName().toString())
            .anyMatch(metricName -> metricName.contains(offlineTable)
                && metricName.contains(ServerTimer.UPSERT_PRELOAD_TIME_MS.getTimerName())),
        "expected the segments to be preloaded");
    assertEquals(MetricValueUtils.getPartitionGaugeValue(ServerMetrics.get(), offlineTable, 0,
        ServerGauge.UPSERT_PRIMARY_KEYS_COUNT), NUM_KEYS, "expected the key out of TTL to stay removed");
    assertValidDocsWithExpiredKey(0, offlineTable);
    assertRows(rowsQuery(table), expectedRowsWithExpiredKey());
    dropOfflineTable(table);
  }

  /// A table reload replaces every segment, and rebuilds the upsert metadata from the validDocIds snapshots when TTL is
  /// enabled, so the rows hidden before the reload stay hidden: the key expired by the TTL cleanup still returns its
  /// row from segB only, and not again from segA.
  @Test
  public void testOfflineReload()
      throws Exception {
    String table = "upsertSnapshotRestart_offlineReload";
    String offlineTable = TableNameBuilder.OFFLINE.tableNameWithType(table);
    createOfflineTableWithExpiredKey(table, "reload");
    Map<String, IndexSegment> segmentsBeforeReload = new HashMap<>();
    for (String segmentName : _helixResourceManager.getSegmentsFor(offlineTable, false)) {
      segmentsBeforeReload.put(segmentName, segment(0, offlineTable, segmentName));
    }
    SnapshotPass passBeforeReload = lastSnapshotPass(offlineTable);

    reloadOfflineTable(table);
    TestUtils.waitForCondition(aVoid -> segmentsBeforeReload.entrySet().stream()
            .allMatch(entry -> segment(0, offlineTable, entry.getKey()) != entry.getValue()), 500L, WAIT_MS,
        "expected all the segments to be reloaded");
    // The key is already removed before the reload, so wait for the snapshot pass taken after it
    waitForSnapshotPass(offlineTable, pass -> pass != passBeforeReload && pass.numSegments() == 3);
    TestUtils.waitForCondition(aVoid -> MetricValueUtils.getPartitionGaugeValue(ServerMetrics.get(), offlineTable, 0,
        ServerGauge.UPSERT_PRIMARY_KEYS_COUNT) == NUM_KEYS, 500L, WAIT_MS,
        "expected the key only in segA and segB to be removed again as out of TTL");
    assertValidDocsWithExpiredKey(0, offlineTable);
    assertRows(rowsQuery(table), expectedRowsWithExpiredKey());
    dropOfflineTable(table);
  }

  /// A rebalance that adds a replica-group moves every segment to a new server that is already running. It takes the
  /// snapshot and removes the expired keys once all of them are loaded, and ends up with the same valid docs as the
  /// first server, so both replica-groups return the same rows. The segments usually load in name order here, so this
  /// checks the end state; UpsertSnapshotRestartTest#testRemovingExpiredKeysBeforeOlderSegmentLoads covers the order.
  // Runs after the OFFLINE restarts, as it adds a server for the rest of the class
  @Test(priority = 3)
  public void testOfflineRebalance()
      throws Exception {
    String table = "upsertSnapshotRestart_offlineRebalance";
    String offlineTable = TableNameBuilder.OFFLINE.tableNameWithType(table);
    createOfflineTableWithExpiredKey(table, "rebalance");

    _serverStarters.add(startOneServer(1));
    TableConfig tableConfig = createOfflineUpsertTableConfig(table, 2);
    tableConfig.getValidationConfig().setReplication("2");
    updateTableConfig(tableConfig);
    RebalanceConfig rebalanceConfig = new RebalanceConfig();
    rebalanceConfig.setReassignInstances(true);
    RebalanceResult rebalanceResult =
        _tableRebalanceManager.rebalanceTable(offlineTable, rebalanceConfig, UUID.randomUUID().toString(), false);
    assertEquals(rebalanceResult.getStatus(), RebalanceResult.Status.DONE, rebalanceResult.getDescription());

    TestUtils.waitForCondition(aVoid -> {
      SnapshotPass pass = tdm(1, offlineTable).getTableUpsertMetadataManager().getOrCreatePartitionManager(0)
          .getLastSnapshotPass();
      return pass != null && pass.consistent() && pass.numSegments() == 3;
    }, 500L, WAIT_MS, "expected the new server to take the snapshot once all the segments are loaded");
    assertValidDocsWithExpiredKey(1, offlineTable);
    assertValidDocsWithExpiredKey(0, offlineTable);
    // Each query is served by either replica-group
    for (int i = 0; i < 10; i++) {
      assertRows(rowsQuery(table), expectedRowsWithExpiredKey());
    }
    dropOfflineTable(table);
  }

  /// Creates an OFFLINE upsert table and uploads segA and segB with keys 1 to NUM_KEYS + 1, segB being newer, then segC
  /// with keys 1 to NUM_KEYS, so that key NUM_KEYS + 1 is out of TTL with its latest row in segB and an older one in
  /// segA. Waits until the TTL cleanup removed it.
  private void createOfflineTableWithExpiredKey(String table, String segmentPrefix)
      throws Exception {
    String offlineTable = TableNameBuilder.OFFLINE.tableNameWithType(table);
    Schema schema = createSchema();
    schema.setSchemaName(table);
    addSchema(schema);
    TableConfig tableConfig = createOfflineUpsertTableConfig(table);
    addTableConfig(tableConfig);
    uploadOfflineSegment(tableConfig, schema, PHASE1_BASE_TS, NUM_KEYS + 1, segmentPrefix + "A");
    uploadOfflineSegment(tableConfig, schema, PHASE1_BASE_TS + SEG_B_OFFSET, NUM_KEYS + 1, segmentPrefix + "B");
    uploadOfflineSegment(tableConfig, schema, PHASE2_BASE_TS, NUM_KEYS, segmentPrefix + "C");
    waitForRawRowCount(table, 3 * NUM_KEYS + 2);
    TestUtils.waitForCondition(aVoid -> MetricValueUtils.getPartitionGaugeValue(ServerMetrics.get(), offlineTable, 0,
        ServerGauge.UPSERT_PRIMARY_KEYS_COUNT) == NUM_KEYS, 500L, WAIT_MS,
        "expected the key only in segA and segB to be removed as out of TTL");
    assertRows(rowsQuery(table), expectedRowsWithExpiredKey());
  }

  /// segA has no valid doc, segB only the expired key, and segC every other key.
  private void assertValidDocsWithExpiredKey(int serverIndex, String offlineTable) {
    Map<String, Integer> numValidDocs = new HashMap<>();
    for (String segmentName : _helixResourceManager.getSegmentsFor(offlineTable, false)) {
      int numValid = ((ImmutableSegmentImpl) segment(serverIndex, offlineTable, segmentName)).getValidDocIds()
          .getMutableRoaringBitmap().getCardinality();
      numValidDocs.put(segmentName.substring(segmentName.length() - 1), numValid);
    }
    assertEquals(numValidDocs, Map.of("A", 0, "B", 1, "C", NUM_KEYS), "server " + serverIndex);
  }

  /// Returns the number of valid docs in the validDocIds snapshot on disk of each segment, by the last character of its
  /// name, or -1 when it has no snapshot.
  private Map<String, Integer> numSnapshotValidDocs(String offlineTable) {
    Map<String, Integer> numValidDocs = new HashMap<>();
    for (String segmentName : _helixResourceManager.getSegmentsFor(offlineTable, false)) {
      MutableRoaringBitmap snapshot = ((ImmutableSegmentImpl) segment(0, offlineTable, segmentName))
          .loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
      numValidDocs.put(segmentName.substring(segmentName.length() - 1),
          snapshot != null ? snapshot.getCardinality() : -1);
    }
    return numValidDocs;
  }

  /// Rows of the table with an expired key: keys 1 to NUM_KEYS from segC, and key NUM_KEYS + 1 from segB.
  private static List<List<Object>> expectedRowsWithExpiredKey() {
    List<List<Object>> rows = new ArrayList<>(expectedRows(OFFLINE_BASE_TS + PHASE2_BASE_TS));
    int pk = NUM_KEYS + 1;
    rows.add(List.of(pk, "name" + pk, "game", (double) pk, OFFLINE_BASE_TS + PHASE1_BASE_TS + SEG_B_OFFSET + pk,
        false));
    return rows;
  }

  private IndexSegment segment(int serverIndex, String tableNameWithType, String segmentName) {
    BaseTableDataManager tableDataManager = tdm(serverIndex, tableNameWithType);
    SegmentDataManager segmentDataManager = tableDataManager.acquireSegment(segmentName);
    assertNotNull(segmentDataManager, "segment " + segmentName + " not found on server " + serverIndex);
    try {
      return segmentDataManager.getSegment();
    } finally {
      tableDataManager.releaseSegment(segmentDataManager);
    }
  }

  private TableConfig createOfflineUpsertTableConfig(String table) {
    return createOfflineUpsertTableConfig(table, 1);
  }

  private TableConfig createOfflineUpsertTableConfig(String table, int numReplicaGroups) {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    upsertConfig.setEnablePreload(true);
    upsertConfig.setMetadataTTL(TTL_MS);
    // OFFLINE upsert keeps each partition on one instance per replica-group
    InstanceAssignmentConfig instanceAssignmentConfig = new InstanceAssignmentConfig(
        new InstanceTagPoolConfig(TagNameUtils.getOfflineTagForTenant(TagNameUtils.DEFAULT_TENANT_NAME), false, 0,
            null), null, new InstanceReplicaGroupPartitionConfig(true, 0, numReplicaGroups, 0, 1, 1, false, null), null,
        false);
    return new TableConfigBuilder(TableType.OFFLINE).setTableName(table)
        .setTimeColumnName(getTimeColumnName())
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(
            new RoutingConfig(null, null, RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false))
        .setSegmentPartitionConfig(
            new SegmentPartitionConfig(Map.of(getPartitionColumn(), new ColumnPartitionConfig("Murmur", 1))))
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.name(), instanceAssignmentConfig))
        .setSegmentAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.name(),
            new SegmentAssignmentConfig(null, getPartitionColumn())))
        .build();
  }

  /// Builds a segment with one row for each of the first `numKeys` primary keys at the given base timestamp, and
  /// uploads it.
  private void uploadOfflineSegment(TableConfig tableConfig, Schema schema, long baseTs, int numKeys, String postfix)
      throws Exception {
    File csvFile = new File(_tempDir, tableConfig.getTableName() + "_" + postfix + ".csv");
    // OFFLINE segments must have their time range between 1971 and 2071
    FileUtils.writeLines(csvFile,
        Stream.concat(Stream.of(CSV_HEADER), rows(OFFLINE_BASE_TS + baseTs, numKeys).stream()).toList());
    // Keep each segment in its own tar directory: a metadata-only upload makes the server download the segment from it
    File segmentDir = new File(_segmentDir, postfix);
    File tarDir = new File(_tarDir, postfix);
    TestUtils.ensureDirectoriesExistAndEmpty(segmentDir, tarDir);
    ClusterIntegrationTestUtils.buildSegmentFromFile(csvFile, tableConfig, schema, postfix, segmentDir, tarDir,
        FileFormat.CSV);
    uploadSegments(tableConfig.getTableName(), TableType.OFFLINE, tarDir);
  }

  /// Waits until the server serves the given number of rows with upsert skipped, i.e. all the segments are loaded.
  private void waitForRawRowCount(String table, long expected) {
    TestUtils.waitForCondition(aVoid -> {
      try {
        ResultSetGroup resultSetGroup =
            getPinotConnection().execute("SELECT COUNT(*) FROM " + table + " OPTION(skipUpsert=true)");
        return resultSetGroup.getExceptions().isEmpty() && resultSetGroup.getResultSet(0).getLong(0) == expected;
      } catch (Exception e) {
        return false;
      }
    }, 500L, WAIT_MS, "expected " + expected + " rows in " + table + " with upsert skipped");
  }

  /// Waits for the last snapshot pass to be consistent and to match the given condition.
  private void waitForSnapshotPass(String tableNameWithType, Predicate<SnapshotPass> condition) {
    TestUtils.waitForCondition(aVoid -> {
      SnapshotPass pass = lastSnapshotPass(tableNameWithType);
      return pass != null && pass.consistent() && condition.test(pass);
    }, 500L, WAIT_MS, "expected a consistent snapshot pass of " + tableNameWithType);
  }

  private List<String> rows(long baseTs) {
    return rows(baseTs, NUM_KEYS);
  }

  private List<String> rows(long baseTs, int numKeys) {
    List<String> rows = new ArrayList<>();
    for (int pk = 1; pk <= numKeys; pk++) {
      rows.add(pk + ",name" + pk + ",game," + pk + "," + (baseTs + pk) + ",false");
    }
    return rows;
  }

  /// Rows the table serves after the given phase: one row per primary key, from that phase.
  private static List<List<Object>> expectedRows(long baseTs) {
    List<List<Object>> rows = new ArrayList<>();
    for (int pk = 1; pk <= NUM_KEYS; pk++) {
      rows.add(List.of(pk, "name" + pk, "game", (double) pk, baseTs + pk, false));
    }
    return rows;
  }

  /// Rows the OFFLINE table serves: one row per primary key from the latest segment, plus the key only in seg0.
  private static List<List<Object>> expectedOfflineRows(long baseTs) {
    List<List<Object>> rows = new ArrayList<>(expectedRows(OFFLINE_BASE_TS + baseTs));
    int pk = NUM_KEYS + 1;
    rows.add(List.of(pk, "name" + pk, "game", (double) pk, OFFLINE_BASE_TS + PHASE1_BASE_TS + pk, false));
    return rows;
  }

  private static String rowsQuery(String table) {
    return "SELECT playerId, name, game, score, timestampInEpoch, deleted FROM " + table
        + " ORDER BY playerId LIMIT 100";
  }

  private BaseTableDataManager tdm(String tableNameWithType) {
    return tdm(0, tableNameWithType);
  }

  private BaseTableDataManager tdm(int serverIndex, String tableNameWithType) {
    return (BaseTableDataManager) _serverStarters.get(serverIndex).getServerInstance().getInstanceDataManager()
        .getTableDataManager(tableNameWithType);
  }

  private List<String> sortedLlcSegmentNames(String realtimeTable) {
    IdealState idealState = _helixResourceManager.getTableIdealState(realtimeTable);
    if (idealState == null) {
      return List.of();
    }
    List<String> names = new ArrayList<>();
    for (String segmentName : idealState.getRecord().getMapFields().keySet()) {
      if (LLCSegmentName.isLLCSegment(segmentName)) {
        names.add(segmentName);
      }
    }
    names.sort(Comparator.comparingInt(name -> LLCSegmentName.of(name).getSequenceNumber()));
    return names;
  }

  private File segmentDir(String realtimeTable, TableConfig tableConfig, String segmentName) {
    return tdm(realtimeTable).getSegmentDataDir(segmentName, null, tableConfig);
  }

  private static File findSnapshot(File segmentDir) {
    File v3 = new File(segmentDir, "v3");
    File snap = new File(v3, V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    if (snap.exists()) {
      return snap;
    }
    File[] found = new File[1];
    FileUtils.listFiles(segmentDir, null, true).forEach(f -> {
      if (f.getName().equals(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME)) {
        found[0] = f;
      }
    });
    return found[0];
  }

  /// Returns the last finished snapshot pass of the only partition. A snapshot pass runs when a consuming segment
  /// starts, except the first one, which starts before any record is consumed.
  @Nullable
  private SnapshotPass lastSnapshotPass(String realtimeTable) {
    return tdm(realtimeTable).getTableUpsertMetadataManager().getOrCreatePartitionManager(0).getLastSnapshotPass();
  }

  /// Waits for a snapshot pass to finish after the given one, or for the first one if null.
  private SnapshotPass waitForNextSnapshotPass(String realtimeTable, @Nullable SnapshotPass previousPass) {
    TestUtils.waitForCondition(aVoid -> {
      SnapshotPass pass = lastSnapshotPass(realtimeTable);
      return pass != null && pass != previousPass;
    }, 500L, WAIT_MS, "expected a snapshot pass to finish for " + realtimeTable);
    return lastSnapshotPass(realtimeTable);
  }

  /// Returns whether the validDocIds snapshot of the segment on disk matches its validDocIds in memory.
  private boolean isSnapshotUpToDate(String realtimeTable, String segmentName) {
    BaseTableDataManager tableDataManager = tdm(realtimeTable);
    SegmentDataManager segmentDataManager = tableDataManager.acquireSegment(segmentName);
    assertNotNull(segmentDataManager, "segment " + segmentName + " not found");
    try {
      ImmutableSegmentImpl segment = (ImmutableSegmentImpl) segmentDataManager.getSegment();
      MutableRoaringBitmap snapshot = segment.loadDocIdsFromSnapshot(
          V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
      return snapshot != null && snapshot.equals(segment.getValidDocIds().getMutableRoaringBitmap());
    } finally {
      tableDataManager.releaseSegment(segmentDataManager);
    }
  }

  private void waitForLlcSegments(String realtimeTable, int minSegments)
      throws Exception {
    TestUtils.waitForCondition(aVoid -> sortedLlcSegmentNames(realtimeTable).size() >= minSegments, 500L, WAIT_MS,
        "expected >=" + minSegments + " LLC segments in ideal state, have "
            + sortedLlcSegmentNames(realtimeTable).size());
  }

  private void runScenario(String name, boolean holdLock, boolean deleteSnapshotFile, boolean reloadAfterRestart)
      throws Exception {
    String table = "upsertSnapshotRestart_" + name;
    String rtTable = TableNameBuilder.REALTIME.tableNameWithType(table);
    String topic = table + "_topic";
    createKafkaTopic(topic);
    Schema schema = createSchema();
    schema.setSchemaName(table);
    addSchema(schema);
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    upsertConfig.setEnablePreload(true);
    upsertConfig.setMetadataTTL(TTL_MS);
    TableConfig tableConfig = createCSVUpsertTableConfig(table, topic, getNumKafkaPartitions(),
        getCSVDecoderProperties(",", CSV_HEADER), upsertConfig, "playerId");
    addTableConfig(tableConfig);

    pushCsvIntoKafka(rows(PHASE1_BASE_TS), topic, 0);
    waitForRows(rowsQuery(table), expectedRows(PHASE1_BASE_TS), WAIT_MS);
    waitForLlcSegments(rtTable, 2);
    String seg0Name = sortedLlcSegmentNames(rtTable).get(0);
    // The first snapshot pass runs when the second consuming segment starts
    SnapshotPass firstPass = waitForNextSnapshotPass(rtTable, null);

    Lock lock = holdLock ? tdm(rtTable).getSegmentLock(seg0Name) : null;
    if (lock != null) {
      lock.lock();
    }
    try {
      pushCsvIntoKafka(rows(PHASE2_BASE_TS), topic, 0);
      // The next snapshot pass runs when the third consuming segment starts, i.e. after the rows of phase 2 replaced
      // all the rows of seg0. Hold the lock until the pass finishes, so that it skips seg0.
      waitForNextSnapshotPass(rtTable, firstPass);
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
    if (deleteSnapshotFile) {
      File snapshot = findSnapshot(segmentDir(rtTable, tableConfig, seg0Name));
      if (snapshot != null) {
        FileUtils.forceDelete(snapshot);
      }
    }
    // Make sure the restart below exercises a stale or missing snapshot of seg0 when holding the lock, and an
    // up-to-date one otherwise
    assertEquals(isSnapshotUpToDate(rtTable, seg0Name), !holdLock,
        name + ": unexpected state of the validDocIds snapshot of " + seg0Name + " before restart");
    // The snapshot pass above ran after the phase-2 rows replaced all the rows of seg0
    assertRows(rowsQuery(table), expectedRows(PHASE2_BASE_TS));

    _serverStarters.set(0, restartServer(_serverStarters.get(0)));
    // A segment is routed to only after its state transition, which adds it to the upsert metadata, so the result is
    // final as soon as all the segments are queried without exception
    TestUtils.waitForCondition(aVoid -> {
      try {
        ResultSetGroup resultSetGroup = getPinotConnection().execute("SELECT COUNT(*) FROM " + table);
        return resultSetGroup.getExceptions().isEmpty() && resultSetGroup.getExecutionStats().getNumSegmentsQueried()
            >= 3;
      } catch (Exception e) {
        return false;
      }
    }, 1000L, WAIT_MS, "segments back online after restart");
    // One row per primary key, from phase 2: a stale or missing snapshot must not bring back phase-1 rows. Check as
    // soon as every segment is routed to, and again once the cluster has settled.
    assertRows(rowsQuery(table), expectedRows(PHASE2_BASE_TS));
    waitForClusterStateSettled(rtTable, WAIT_MS);
    assertRows(rowsQuery(table), expectedRows(PHASE2_BASE_TS));

    if (reloadAfterRestart) {
      String jobId = reloadTableAndValidateResponse(table, TableType.REALTIME, false);
      TestUtils.waitForCondition(aVoid -> {
        try {
          return isReloadJobCompleted(jobId);
        } catch (Exception e) {
          return false;
        }
      }, 1000L, WAIT_MS, "reload job finished");
      // Check as soon as the reload finished, and again once the cluster has settled
      assertRows(rowsQuery(table), expectedRows(PHASE2_BASE_TS));
      waitForClusterStateSettled(rtTable, WAIT_MS);
      assertRows(rowsQuery(table), expectedRows(PHASE2_BASE_TS));
    }
    dropRealtimeTable(table);
  }
}
