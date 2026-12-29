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
package org.apache.pinot.core.data.manager.offline;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixManager;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.SegmentTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottler;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.DimensionTableConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.FileFormat;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


@SuppressWarnings("unchecked")
public class DimensionTableDataManagerTest {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), DimensionTableDataManagerTest.class.getName());
  private static final String RAW_TABLE_NAME = "dimBaseballTeams";
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(RAW_TABLE_NAME);
  private static final String CSV_DATA_PATH = "data/dimBaseballTeams.csv";
  private static final String SCHEMA_PATH = "data/dimBaseballTeams_schema.json";
  private static final String TABLE_CONFIG_PATH = "data/dimBaseballTeams_config.json";
  private static final int NUM_GENERATED_ROWS = 10_000;
  private static final String[] GENERATED_VALUE_COLUMNS = {"sortedValue", "mvValue", "rawValue"};
  private static final SegmentOperationsThrottlerSet SEGMENT_OPERATIONS_THROTTLER = new SegmentOperationsThrottlerSet(
      new SegmentOperationsThrottler(1, 2, true),
      new SegmentOperationsThrottler(1, 2, true),
      new SegmentOperationsThrottler(1, 2, true),
      new SegmentOperationsThrottler(1, 2, true));

  private File _indexDir;
  private SegmentZKMetadata _segmentZKMetadata;

  @BeforeClass
  public void setUp()
      throws Exception {
    ServerMetrics.register(mock(ServerMetrics.class));

    // prepare segment data
    URL dataPathUrl = getClass().getClassLoader().getResource(CSV_DATA_PATH);
    URL schemaPathUrl = getClass().getClassLoader().getResource(SCHEMA_PATH);
    URL configPathUrl = getClass().getClassLoader().getResource(TABLE_CONFIG_PATH);
    assertNotNull(dataPathUrl);
    assertNotNull(schemaPathUrl);
    assertNotNull(configPathUrl);
    File csvFile = new File(dataPathUrl.getFile());
    TableConfig tableConfig = createTableConfig(new File(configPathUrl.getFile()));
    Schema schema = createSchema(new File(schemaPathUrl.getFile()));

    // create segment
    File tableDataDir = new File(TEMP_DIR, OFFLINE_TABLE_NAME);

    SegmentGeneratorConfig segmentGeneratorConfig =
        SegmentTestUtils.getSegmentGeneratorConfig(csvFile, FileFormat.CSV, tableDataDir, RAW_TABLE_NAME, tableConfig,
            schema);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(segmentGeneratorConfig);
    driver.build();

    String segmentName = driver.getSegmentName();
    _indexDir = new File(tableDataDir, segmentName);
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(_indexDir);
    _segmentZKMetadata = new SegmentZKMetadata(segmentName);
    _segmentZKMetadata.setCrc(segmentMetadata.getCrc());
  }

  @AfterMethod(alwaysRun = true)
  public void tearDownMethod() {
    // DimensionTableDataManager is a process-wide singleton keyed by table name (see the static
    // INSTANCES map in DimensionTableDataManager). Every test method loads the same
    // dimBaseballTeams_OFFLINE table, so without an explicit teardown the singleton (and its
    // property-store mock, loaded segments, and reload executor) leaks from one method into the
    // next. A stale async reload from a prior method could then read a _propertyStore that a
    // concurrent init() had swapped out, surfacing as an intermittent
    // "Failed to find schema for table: dimBaseballTeams_OFFLINE". Shutting the singleton down
    // removes it from INSTANCES so each method starts from a clean, freshly-initialized instance.
    DimensionTableDataManager tableDataManager =
        DimensionTableDataManager.getInstanceByTableName(OFFLINE_TABLE_NAME);
    if (tableDataManager != null) {
      tableDataManager.shutDown();
    }
  }

  @AfterClass
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  private TableConfig getTableConfig(boolean disablePreload, boolean errorOnDuplicatePrimaryKey) {
    DimensionTableConfig dimensionTableConfig = new DimensionTableConfig(disablePreload, errorOnDuplicatePrimaryKey);
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("dimBaseballTeams")
        .setDimensionTableConfig(dimensionTableConfig)
        .build();
  }

  private Schema getSchema() {
    return new Schema.SchemaBuilder()
        .setSchemaName("dimBaseballTeams")
        .addSingleValueDimension("teamID", DataType.STRING)
        .addSingleValueDimension("teamName", DataType.STRING)
        .setPrimaryKeyColumns(List.of("teamID"))
        .build();
  }

  private Schema getSchemaWithExtraColumn() {
    return new Schema.SchemaBuilder().setSchemaName("dimBaseballTeams")
        .addSingleValueDimension("teamID", DataType.STRING)
        .addSingleValueDimension("teamName", DataType.STRING)
        .addSingleValueDimension("teamCity", DataType.STRING)
        .setPrimaryKeyColumns(List.of("teamID"))
        .build();
  }

  private DimensionTableDataManager makeTableDataManager(TableConfig tableConfig, Schema schema)
      throws IOException {
    return makeTableDataManager(tableConfig, schema, mock(ZkHelixPropertyStore.class));
  }

  private DimensionTableDataManager makeTableDataManager(TableConfig tableConfig, Schema schema,
      ZkHelixPropertyStore<ZNRecord> propertyStoreMock)
      throws JsonProcessingException {
    HelixManager helixManager = mock(HelixManager.class);
    when(propertyStoreMock.get("/CONFIGS/TABLE/dimBaseballTeams_OFFLINE", null, AccessOption.PERSISTENT)).thenReturn(
        TableConfigSerDeUtils.toZNRecord(tableConfig));
    when(propertyStoreMock.get("/SCHEMAS/dimBaseballTeams", null, AccessOption.PERSISTENT)).thenReturn(
        SchemaSerDeUtils.toZNRecord(schema));
    when(helixManager.getHelixPropertyStore()).thenReturn(propertyStoreMock);
    InstanceDataManagerConfig instanceDataManagerConfig = mock(InstanceDataManagerConfig.class);
    when(instanceDataManagerConfig.getInstanceDataDir()).thenReturn(TEMP_DIR.getAbsolutePath());
    DimensionTableDataManager tableDataManager =
        DimensionTableDataManager.createInstanceByTableName(OFFLINE_TABLE_NAME);
    tableDataManager.init(instanceDataManagerConfig, helixManager, new SegmentLocks(), tableConfig, schema,
        new SegmentReloadSemaphore(1), Executors.newSingleThreadExecutor(), null, null, SEGMENT_OPERATIONS_THROTTLER,
        false, mock(ServerReloadJobStatusCache.class));
    tableDataManager.start();
    return tableDataManager;
  }

  @Test
  public void testInstantiation()
      throws Exception {
    TableConfig tableConfig = getTableConfig(false, false);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);
    assertEquals(tableDataManager.getTableName(), OFFLINE_TABLE_NAME);

    // fetch the same instance via static method
    DimensionTableDataManager returnedManager = DimensionTableDataManager.getInstanceByTableName(OFFLINE_TABLE_NAME);
    assertNotNull(returnedManager, "Manager should find instance");
    assertEquals(tableDataManager, returnedManager, "Manager should return already created instance");

    // assert that segments are released after loading data
    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));
    for (SegmentDataManager segmentManager : returnedManager.acquireAllSegments()) {
      assertEquals(segmentManager.getReferenceCount() - 1, // Subtract this acquisition
          1, // Default ref count
          "Reference counts should be same before and after segment loading.");
      returnedManager.releaseSegment(segmentManager);
      returnedManager.offloadSegment(segmentManager.getSegmentName());
    }

    // try fetching non-existent table
    returnedManager = DimensionTableDataManager.getInstanceByTableName("doesNotExist");
    assertNull(returnedManager, "Manager should return null for non-existent table");
  }

  @Test
  public void testLookup()
      throws Exception {
    TableConfig tableConfig = getTableConfig(false, false);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);

    // try fetching data BEFORE loading segment
    PrimaryKey key = new PrimaryKey(new String[]{"SF"});
    assertFalse(tableDataManager.containsKey(key));
    assertNull(tableDataManager.lookupRow(key));
    assertNull(tableDataManager.lookupValue(key, "teamID"));
    assertNull(tableDataManager.lookupValue(key, "teamName"));
    assertNull(tableDataManager.lookupValues(key, new String[]{"teamID", "teamName"}));

    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));

    // Confirm table is loaded and available for lookup
    assertTrue(tableDataManager.containsKey(key));
    GenericRow row = tableDataManager.lookupRow(key);
    assertNotNull(row);
    assertEquals(row.getFieldToValueMap().size(), 2);
    assertEquals(row.getValue("teamID"), "SF");
    assertEquals(row.getValue("teamName"), "San Francisco Giants");
    assertEquals(tableDataManager.lookupValue(key, "teamID"), "SF");
    assertEquals(tableDataManager.lookupValue(key, "teamName"), "San Francisco Giants");
    Object[] values = tableDataManager.lookupValues(key, new String[]{"teamID", "teamName"});
    assertNotNull(values);
    assertEquals(values.length, 2);
    assertEquals(values[0], "SF");
    assertEquals(values[1], "San Francisco Giants");

    // Confirm we can get FieldSpec for loaded tables columns.
    FieldSpec spec = tableDataManager.getColumnFieldSpec("teamName");
    assertNotNull(spec, "Should return spec for existing column");
    assertEquals(spec.getDataType(), DataType.STRING, "Should return correct data type for teamName column");

    // Confirm we can read primary column list
    List<String> pkColumns = tableDataManager.getPrimaryKeyColumns();
    assertEquals(pkColumns, List.of("teamID"), "Should return PK column list");

    // Remove the segment
    List<SegmentDataManager> segmentManagers = tableDataManager.acquireAllSegments();
    assertEquals(segmentManagers.size(), 1, "Should have exactly one segment manager");
    SegmentDataManager segMgr = segmentManagers.get(0);
    String segmentName = segMgr.getSegmentName();
    tableDataManager.offloadSegment(segmentName);
    // confirm table is cleaned up
    assertFalse(tableDataManager.containsKey(key));
    assertNull(tableDataManager.lookupRow(key));
    assertNull(tableDataManager.lookupValue(key, "teamID"));
    assertNull(tableDataManager.lookupValue(key, "teamName"));
    assertNull(tableDataManager.lookupValues(key, new String[]{"teamID", "teamName"}));
  }

  @Test
  public void testReloadTable()
      throws Exception {
    TableConfig tableConfig = getTableConfig(false, false);
    Schema schema = getSchema();
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema, propertyStore);
    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));

    // Confirm table is loaded and available for lookup
    PrimaryKey key = new PrimaryKey(new String[]{"SF"});
    assertTrue(tableDataManager.containsKey(key));
    GenericRow row = tableDataManager.lookupRow(key);
    assertNotNull(row);
    assertEquals(row.getFieldToValueMap().size(), 2);
    assertEquals(row.getValue("teamID"), "SF");
    assertEquals(row.getValue("teamName"), "San Francisco Giants");
    assertEquals(tableDataManager.lookupValue(key, "teamID"), "SF");
    assertEquals(tableDataManager.lookupValue(key, "teamName"), "San Francisco Giants");

    // Confirm the new column does not exist
    FieldSpec teamCitySpec = tableDataManager.getColumnFieldSpec("teamCity");
    assertNull(teamCitySpec, "Should not return spec for non-existing column");

    // Reload the segment with a new column
    Schema schemaWithExtraColumn = getSchemaWithExtraColumn();
    when(propertyStore.get("/SCHEMAS/dimBaseballTeams", null, AccessOption.PERSISTENT)).thenReturn(
        SchemaSerDeUtils.toZNRecord(schemaWithExtraColumn));
    when(propertyStore.get("/SEGMENTS/dimBaseballTeams_OFFLINE/" + _segmentZKMetadata.getSegmentName(), null,
        AccessOption.PERSISTENT)).thenReturn(_segmentZKMetadata.toZNRecord());
    tableDataManager.reloadSegment(_segmentZKMetadata.getSegmentName(), false, null);

    // Confirm the new column is available for lookup
    teamCitySpec = tableDataManager.getColumnFieldSpec("teamCity");
    assertNotNull(teamCitySpec, "Should return spec for existing column");
    assertEquals(teamCitySpec.getDataType(), DataType.STRING, "Should return correct data type for teamCity column");
    assertTrue(tableDataManager.containsKey(key));
    row = tableDataManager.lookupRow(key);
    assertNotNull(row, "Should return response after segment reload");
    assertEquals(row.getFieldToValueMap().size(), 3);
    assertEquals(row.getValue("teamID"), "SF");
    assertEquals(row.getValue("teamName"), "San Francisco Giants");
    assertEquals(row.getValue("teamCity"), "null");
    assertEquals(tableDataManager.lookupValue(key, "teamID"), "SF");
    assertEquals(tableDataManager.lookupValue(key, "teamName"), "San Francisco Giants");
    assertEquals(tableDataManager.lookupValue(key, "teamCity"), "null");
  }

  @Test
  public void testLookupWithoutPreLoad()
      throws Exception {
    TableConfig tableConfig = getTableConfig(true, false);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);

    // try fetching data BEFORE loading segment
    PrimaryKey key = new PrimaryKey(new String[]{"SF"});
    assertFalse(tableDataManager.containsKey(key));
    assertNull(tableDataManager.lookupRow(key));

    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));

    // Confirm table is loaded and available for lookup
    assertTrue(tableDataManager.containsKey(key));
    GenericRow row = tableDataManager.lookupRow(key);
    assertNotNull(row, "Should return response after segment load");
    assertEquals(row.getFieldToValueMap().size(), 2);
    assertEquals(row.getValue("teamID"), "SF");
    assertEquals(row.getValue("teamName"), "San Francisco Giants");
    assertEquals(tableDataManager.lookupValue(key, "teamID"), "SF");
    assertEquals(tableDataManager.lookupValue(key, "teamName"), "San Francisco Giants");

    // Confirm we can get FieldSpec for loaded tables columns.
    FieldSpec spec = tableDataManager.getColumnFieldSpec("teamName");
    assertNotNull(spec, "Should return spec for existing column");
    assertEquals(spec.getDataType(), DataType.STRING, "Should return correct data type for teamName column");

    // Confirm we can read primary column list
    List<String> pkColumns = tableDataManager.getPrimaryKeyColumns();
    assertEquals(pkColumns, List.of("teamID"), "Should return PK column list");

    // Remove the segment
    List<SegmentDataManager> segmentManagers = tableDataManager.acquireAllSegments();
    assertEquals(segmentManagers.size(), 1, "Should have exactly one segment manager");
    SegmentDataManager segMgr = segmentManagers.get(0);
    String segmentName = segMgr.getSegmentName();
    tableDataManager.offloadSegment(segmentName);
    // confirm table is cleaned up
    assertFalse(tableDataManager.containsKey(key));
    assertNull(tableDataManager.lookupRow(key));
  }

  @Test
  public void testLookupWithoutPreLoadAfterShutDown()
      throws Exception {
    TableConfig tableConfig = getTableConfig(true, false);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);
    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));
    PrimaryKey key = new PrimaryKey(new String[]{"SF"});
    assertEquals(tableDataManager.lookupValue(key, "teamName"), "San Francisco Giants");

    tableDataManager.shutDown();

    assertThrows(IllegalStateException.class, () -> tableDataManager.lookupRow(key));
    assertThrows(IllegalStateException.class, () -> tableDataManager.lookupValue(key, "teamName"));
    assertThrows(IllegalStateException.class, () -> tableDataManager.lookupValues(key, new String[]{"teamName"}));
  }

  @DataProvider(name = "options")
  private Object[] getOptions() {
    return new Boolean[]{true, false};
  }

  @Test(dataProvider = "options")
  public void testDeleteTableRemovesManagerFromMemory(boolean disablePreload)
      throws Exception {
    TableConfig tableConfig = getTableConfig(disablePreload, false);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);

    tableDataManager.addSegment(ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER));

    tableDataManager.shutDown();

    Assert.assertNull(DimensionTableDataManager.getInstanceByTableName(tableDataManager.getTableName()));
  }

  @Test(dataProvider = "options")
  public void testLookupErrorOnDuplicatePrimaryKey(boolean disablePreload)
      throws Exception {
    TableConfig tableConfig = getTableConfig(disablePreload, true);
    Schema schema = getSchema();
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);

    // try fetching data BEFORE loading segment
    assertFalse(tableDataManager.containsKey(new PrimaryKey(new String[]{"SF"})));

    ImmutableSegment segment = ImmutableSegmentLoader.load(_indexDir, new IndexLoadingConfig(tableConfig, schema),
        SEGMENT_OPERATIONS_THROTTLER);
    RuntimeException exception = expectThrows(RuntimeException.class, () -> tableDataManager.addSegment(segment));
    assertTrue(exception.getCause().getMessage().contains("primary key already exists"));

    // The segment is held by the table data manager and by this acquire only
    List<SegmentDataManager> segmentDataManagers = tableDataManager.acquireAllSegments();
    assertEquals(segmentDataManagers.size(), 1);
    SegmentDataManager segmentDataManager = segmentDataManagers.get(0);
    assertEquals(segmentDataManager.getReferenceCount(), 2);
    tableDataManager.releaseSegment(segmentDataManager);
  }

  @Test
  public void testLookupWithoutPreLoadCreatesReadersOnDemand()
      throws Exception {
    DimensionTableDataManager tableDataManager = makeGeneratedTableDataManager(true, 2, "readersOnDemand");
    MemoryOptimizedDimensionTable dimensionTable = (MemoryOptimizedDimensionTable) tableDataManager.getDimensionTable();
    assertEquals(dimensionTable.getNumRecordReaders(), 0);

    int idInFirstSegment = 0;
    int idInSecondSegment = NUM_GENERATED_ROWS - 1;
    assertGeneratedRowLookup(tableDataManager, idInFirstSegment);
    assertEquals(dimensionTable.getNumRecordReaders(), 1);

    // Lookups that do not overlap read through the same readers, whichever thread they come from
    int numThreads = 4;
    ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
    try {
      for (int i = 0; i < numThreads; i++) {
        executorService.submit(() -> assertGeneratedRowLookup(tableDataManager, idInFirstSegment)).get();
        assertEquals(dimensionTable.getNumRecordReaders(), 1);
      }
      for (int i = 0; i < numThreads; i++) {
        executorService.submit(() -> assertGeneratedRowLookup(tableDataManager, idInSecondSegment)).get();
        assertEquals(dimensionTable.getNumRecordReaders(), 2);
      }
    } finally {
      executorService.shutdownNow();
    }
  }

  @Test(dataProvider = "options")
  public void testConcurrentLookup(boolean disablePreload)
      throws Exception {
    DimensionTableDataManager tableDataManager = makeGeneratedTableDataManager(disablePreload, 2,
        "concurrentLookup_" + disablePreload);

    // More threads than the sets of readers that the lookups share when the preload is disabled, so that some of them
    // wait for a set
    int numThreads = 2 * MemoryOptimizedDimensionTable.MAX_NUM_READER_SETS;
    int numLookupsPerThread = 20_000;
    ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
    try {
      CyclicBarrier barrier = new CyclicBarrier(numThreads);
      List<Future<?>> futures = new ArrayList<>(numThreads);
      for (int i = 0; i < numThreads; i++) {
        Random random = new Random(i);
        futures.add(executorService.submit(() -> {
          barrier.await();
          for (int j = 0; j < numLookupsPerThread; j++) {
            assertGeneratedRowLookup(tableDataManager, random.nextInt(NUM_GENERATED_ROWS));
          }
          return null;
        }));
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      executorService.shutdownNow();
    }
  }

  @Test(dataProvider = "options")
  public void testLookupDuringSegmentReplacement(boolean disablePreload)
      throws Exception {
    Schema schema = getGeneratedSchema();
    TableConfig tableConfig = getGeneratedTableConfig(disablePreload);
    File indexDir = buildGeneratedSegment(tableConfig, schema, "segmentReplacement_" + disablePreload,
        "generatedSegment", 0, NUM_GENERATED_ROWS);
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, schema);

    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);
    tableDataManager.addSegment(ImmutableSegmentLoader.load(indexDir, indexLoadingConfig,
        SEGMENT_OPERATIONS_THROTTLER));

    int numThreads = 4;
    int numReplacements = 20;
    AtomicBoolean done = new AtomicBoolean();
    ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
    try {
      CyclicBarrier barrier = new CyclicBarrier(numThreads + 1);
      List<Future<?>> futures = new ArrayList<>(numThreads);
      for (int i = 0; i < numThreads; i++) {
        Random random = new Random(i);
        futures.add(executorService.submit(() -> {
          barrier.await();
          while (!done.get()) {
            assertGeneratedRowLookup(tableDataManager, random.nextInt(NUM_GENERATED_ROWS));
          }
          return null;
        }));
      }
      try {
        barrier.await();
        // Each replacement closes the lookup table that reads from the replaced segment, and destroys that segment
        for (int i = 0; i < numReplacements; i++) {
          tableDataManager.addSegment(ImmutableSegmentLoader.load(indexDir, indexLoadingConfig,
              SEGMENT_OPERATIONS_THROTTLER));
        }
      } finally {
        done.set(true);
      }
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      executorService.shutdownNow();
    }
  }

  /// Returns the schema of the generated segment. Each value column is read through a forward index reader that keeps
  /// state between reads: a sorted index, a multi-value index and a chunk compressed raw index.
  private static Schema getGeneratedSchema() {
    return new Schema.SchemaBuilder()
        .setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT)
        .addSingleValueDimension("sortedValue", DataType.INT)
        .addMultiValueDimension("mvValue", DataType.INT)
        .addSingleValueDimension("rawValue", DataType.STRING)
        .setPrimaryKeyColumns(List.of("id"))
        .build();
  }

  private static TableConfig getGeneratedTableConfig(boolean disablePreload) {
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setDimensionTableConfig(new DimensionTableConfig(disablePreload, false))
        .setNoDictionaryColumns(List.of("rawValue"))
        .build();
  }

  /// Creates a table data manager with the `NUM_GENERATED_ROWS` rows of the ids from 0, split evenly in the order of
  /// the ids into the given number of segments.
  private DimensionTableDataManager makeGeneratedTableDataManager(boolean disablePreload, int numSegments,
      String dirName)
      throws Exception {
    Schema schema = getGeneratedSchema();
    TableConfig tableConfig = getGeneratedTableConfig(disablePreload);
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, schema);
    DimensionTableDataManager tableDataManager = makeTableDataManager(tableConfig, schema);
    int numRowsPerSegment = NUM_GENERATED_ROWS / numSegments;
    for (int i = 0; i < numSegments; i++) {
      File indexDir = buildGeneratedSegment(tableConfig, schema, dirName + "_" + i, "generatedSegment" + i,
          i * numRowsPerSegment, (i + 1) * numRowsPerSegment);
      ImmutableSegment segment = ImmutableSegmentLoader.load(indexDir, indexLoadingConfig,
          SEGMENT_OPERATIONS_THROTTLER);
      assertTrue(segment.getDataSource("sortedValue").getDataSourceMetadata().isSorted());
      tableDataManager.addSegment(segment);
    }
    return tableDataManager;
  }

  /// Builds a segment with the rows of the ids from `startId` (inclusive) to `endId` (exclusive), and returns its index
  /// directory.
  private static File buildGeneratedSegment(TableConfig tableConfig, Schema schema, String dirName, String segmentName,
      int startId, int endId)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(endId - startId);
    for (int id = startId; id < endId; id++) {
      GenericRow row = new GenericRow();
      row.putValue("id", id);
      row.putValue("sortedValue", id / 10);
      row.putValue("mvValue", getMvValue(id));
      row.putValue("rawValue", "value" + id);
      rows.add(row);
    }
    File outDir = new File(TEMP_DIR, dirName);
    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(tableConfig, schema);
    segmentGeneratorConfig.setTableName(RAW_TABLE_NAME);
    segmentGeneratorConfig.setSegmentName(segmentName);
    segmentGeneratorConfig.setOutDir(outDir.getPath());
    new SegmentIndexCreationDriver(segmentGeneratorConfig, new GenericRowRecordReader(rows)).build();
    return new File(outDir, segmentName);
  }

  private static Integer[] getMvValue(int id) {
    Integer[] mvValue = new Integer[id % 3 + 1];
    Arrays.setAll(mvValue, i -> id + i);
    return mvValue;
  }

  private static void assertGeneratedRowLookup(DimensionTableDataManager tableDataManager, int id) {
    PrimaryKey key = new PrimaryKey(new Object[]{id});
    Object[] values = tableDataManager.lookupValues(key, GENERATED_VALUE_COLUMNS);
    assertNotNull(values);
    assertEquals(values[0], id / 10);
    assertEquals(values[1], getMvValue(id));
    assertEquals(values[2], "value" + id);
    assertEquals(tableDataManager.lookupValue(key, "sortedValue"), id / 10);
  }

  protected static Schema createSchema(File schemaFile)
      throws IOException {
    InputStream inputStream = new FileInputStream(schemaFile);
    Assert.assertNotNull(inputStream);
    return JsonUtils.inputStreamToObject(inputStream, Schema.class);
  }

  protected static TableConfig createTableConfig(File tableConfigFile)
      throws IOException {
    InputStream inputStream = new FileInputStream(tableConfigFile);
    Assert.assertNotNull(inputStream);
    return JsonUtils.inputStreamToObject(inputStream, TableConfig.class);
  }
}
