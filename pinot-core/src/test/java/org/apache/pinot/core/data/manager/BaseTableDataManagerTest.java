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
package org.apache.pinot.core.data.manager;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileFilter;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.SyncFailedException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentPartitionMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.tier.TierFactory;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.fetcher.BaseSegmentFetcher;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.common.utils.helix.FakePropertyStore;
import org.apache.pinot.core.data.manager.offline.ImmutableSegmentDataManager;
import org.apache.pinot.core.data.manager.offline.OfflineTableDataManager;
import org.apache.pinot.core.data.manager.realtime.RealtimeSegmentDataManager;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.EmptyIndexSegment;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.loader.TierBasedSegmentDirectoryLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.upsert.ConcurrentMapPartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.PartialUpsertHandler;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.RecordInfo;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottler;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoader;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderContext;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.loader.SegmentTierMoveException;
import org.apache.pinot.segment.spi.partition.metadata.ColumnPartitionMetadata;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TierConfig;
import org.apache.pinot.spi.config.table.TimestampConfig;
import org.apache.pinot.spi.config.table.TimestampIndexGranularity;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.crypt.PinotCrypter;
import org.apache.pinot.spi.crypt.PinotCrypterFactory;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.spi.utils.retry.AttemptsExceededException;
import org.apache.pinot.util.TestUtils;
import org.mockito.ArgumentMatcher;
import org.mockito.MockedStatic;
import org.slf4j.Logger;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class BaseTableDataManagerTest {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), "BaseTableDataManagerTest-" + UUID.randomUUID());
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(RAW_TABLE_NAME);
  private static final File TABLE_DATA_DIR = new File(TEMP_DIR, OFFLINE_TABLE_NAME);
  private static final String SEGMENT_NAME = "testSegment";
  private static final String TIER_SEGMENT_DIRECTORY_LOADER = "tierBased";
  private static final String TIER_NAME = "coolTier";
  private static final String STRING_COLUMN = "col1";
  private static final String[] STRING_VALUES = {"A", "D", "E", "B", "C"};
  private static final String LONG_COLUMN = "col2";
  private static final long[] LONG_VALUES = {10000L, 20000L, 50000L, 40000L, 30000L};

  private static final TableConfig DEFAULT_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
  private static final TableConfig TIER_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTierConfigList(List.of(
          new TierConfig(TIER_NAME, TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "3d", null,
              TierFactory.PINOT_SERVER_STORAGE_TYPE, "tag_OFFLINE", null,
              Map.of("dataDir", new File(TEMP_DIR, TIER_NAME).getAbsolutePath())))).build();
  private static final Schema SCHEMA =
      new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME).addSingleValueDimension(STRING_COLUMN, DataType.STRING)
          .addMetric(LONG_COLUMN, DataType.LONG).build();
  static final SegmentOperationsThrottlerSet SEGMENT_OPERATIONS_THROTTLER = new SegmentOperationsThrottlerSet(
      new SegmentOperationsThrottler(2, 4, true),
      new SegmentOperationsThrottler(2, 4, true),
      new SegmentOperationsThrottler(2, 4, true),
      new SegmentOperationsThrottler(2, 4, true));

  private ServerMetrics _previousServerMetrics;

  /// Registers the mock the tests verify against. [ServerMetrics#register] only swaps in against the NOOP default,
  /// so the instance an earlier test class in the same JVM registered is cleared first, and restored in [#tearDown]
  /// for the test classes that run afterwards.
  @BeforeClass
  public void setUp()
      throws Exception {
    _previousServerMetrics = ServerMetrics.get();
    ServerMetrics.deregister();
    ServerMetrics.register(mock(ServerMetrics.class));
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    ServerMetrics.deregister();
    ServerMetrics.register(_previousServerMetrics);
  }

  @BeforeMethod
  public void setUpMethod()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(TEMP_DIR);
    initSegmentFetcher();
  }

  @AfterMethod
  public void tearDownMethod()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
  }

  public static void initSegmentFetcher()
      throws Exception {
    Map<String, Object> properties = new HashMap<>();
    properties.put(BaseSegmentFetcher.RETRY_COUNT_CONFIG_KEY, 3);
    properties.put(BaseSegmentFetcher.RETRY_WAIT_MS_CONFIG_KEY, 100);
    properties.put(BaseSegmentFetcher.RETRY_DELAY_SCALE_FACTOR_CONFIG_KEY, 5);
    SegmentFetcherFactory.init(new PinotConfiguration(properties));

    // Setup crypter
    properties.put("class.fakePinotCrypter", BaseTableDataManagerTest.FakePinotCrypter.class.getName());
    PinotCrypterFactory.init(new PinotConfiguration(properties));
  }

  @Test
  public void testReleaseAndRemoveAllSegmentsFinishesOffloadsWhenInterrupted()
      throws Exception {
    BaseTableDataManager table = createTableManager();
    int numSegments = 3;
    CountDownLatch offloaded = new CountDownLatch(numSegments);
    for (int i = 0; i < numSegments; i++) {
      SegmentDataManager segmentDataManager = mock(SegmentDataManager.class);
      doAnswer(invocation -> {
        Thread.sleep(200);
        offloaded.countDown();
        return null;
      }).when(segmentDataManager).offload();
      table.registerSegment(SEGMENT_NAME + i, segmentDataManager);
    }

    Thread.currentThread().interrupt();
    try {
      table.releaseAndRemoveAllSegments();
      assertTrue(Thread.currentThread().isInterrupted());
      assertEquals(offloaded.getCount(), 0L);
      assertEquals(table.getNumSegments(), 0);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testOnlineSegmentLoadedDuringShutdownIsDestroyed()
      throws Exception {
    BaseTableDataManager table = spy(createTableManager());
    ServerMetrics metrics = table._serverMetrics;
    clearInvocations(metrics);
    ImmutableSegment segment = mock(ImmutableSegment.class);
    when(segment.getSegmentName()).thenReturn(SEGMENT_NAME);
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch finishLoading = new CountDownLatch(1);
    doAnswer(invocation -> {
      loading.countDown();
      assertTrue(finishLoading.await(10, TimeUnit.SECONDS));
      table.addSegment(segment, null);
      return null;
    }).when(table).doAddOnlineSegment(SEGMENT_NAME);
    FutureTask<Void> addition = new FutureTask<>(() -> {
      table.addOnlineSegment(SEGMENT_NAME);
      return null;
    });
    Thread additionThread = new Thread(addition, "load-online-segment");
    try {
      additionThread.start();
      assertTrue(loading.await(10, TimeUnit.SECONDS));
      table.shutDown();
      finishLoading.countDown();
      ExecutionException failure = expectThrows(ExecutionException.class, () -> addition.get(10, TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof IllegalStateException);
      assertEquals(table.getNumSegments(), 0);
      verify(segment).destroy();
      verify(metrics, never()).addValueToTableGauge(eq(OFFLINE_TABLE_NAME), eq(ServerGauge.SEGMENT_COUNT), anyLong());
      verify(metrics, never()).addValueToTableGauge(eq(OFFLINE_TABLE_NAME), eq(ServerGauge.DOCUMENT_COUNT), anyLong());
    } finally {
      finishLoading.countDown();
      additionThread.join(10000);
    }
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testShutdownWaitsForImmutableSegmentRegistration()
      throws Exception {
    BaseTableDataManager table = spy(createTableManager());
    ServerMetrics metrics = table._serverMetrics;
    clearInvocations(metrics);
    ImmutableSegment segment = mock(ImmutableSegment.class);
    when(segment.getSegmentName()).thenReturn(SEGMENT_NAME);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(5);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    CountDownLatch registering = new CountDownLatch(1);
    CountDownLatch finishRegistration = new CountDownLatch(1);
    doAnswer(invocation -> {
      registering.countDown();
      assertTrue(finishRegistration.await(10, TimeUnit.SECONDS));
      return invocation.callRealMethod();
    }).when(table).registerSegment(eq(SEGMENT_NAME), any());
    FutureTask<Void> addition = new FutureTask<>(() -> {
      table.addSegment(segment, null);
      return null;
    });
    FutureTask<Void> shutdown = new FutureTask<>(() -> {
      table.shutDown();
      return null;
    });
    Thread additionThread = new Thread(addition, "register-immutable-segment");
    Thread shutdownThread = new Thread(shutdown, "shutdown-immutable-table");
    try {
      additionThread.start();
      assertTrue(registering.await(10, TimeUnit.SECONDS));
      shutdownThread.start();
      TestUtils.waitForCondition(ignored -> shutdown.isDone() || (table.isShutDown()
          && (shutdownThread.getState() == Thread.State.WAITING
          || shutdownThread.getState() == Thread.State.TIMED_WAITING)), 10, 10000,
          "Shutdown did not wait for the admitted segment");
      assertFalse(shutdown.isDone(), "Shutdown must wait for the admitted segment to finish registration");
      verify(segment, never()).destroy();
      finishRegistration.countDown();
      addition.get(10, TimeUnit.SECONDS);
      shutdown.get(10, TimeUnit.SECONDS);
      assertEquals(table.getNumSegments(), 0);
      verify(segment).destroy();
      verify(metrics).addValueToTableGauge(OFFLINE_TABLE_NAME, ServerGauge.SEGMENT_COUNT, 1L);
      verify(metrics).addValueToTableGauge(OFFLINE_TABLE_NAME, ServerGauge.SEGMENT_COUNT, -1L);
      verify(metrics).addValueToTableGauge(OFFLINE_TABLE_NAME, ServerGauge.DOCUMENT_COUNT, 5L);
      verify(metrics).addValueToTableGauge(OFFLINE_TABLE_NAME, ServerGauge.DOCUMENT_COUNT, -5L);
    } finally {
      finishRegistration.countDown();
      additionThread.join(10000);
      shutdownThread.join(10000);
    }
  }

  @Test
  public void testReloadSegmentNewData()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(0L);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(dataDir.exists());
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertTrue(dataDir.exists());
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testReloadSegmentNewDataNewTier()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setTier(TIER_NAME);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(0L);

    // No dataDir for coolTier, thus stay on default tier.
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    File defaultDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(defaultDataDir.exists());
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertTrue(defaultDataDir.exists());
    assertEquals(new SegmentMetadataImpl(defaultDataDir).getTotalDocs(), 5);

    // Configured dataDir for coolTier, thus move to new dir.
    tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertTrue(tierDataDir.exists());
    assertFalse(defaultDataDir.exists());
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
  }

  @Test
  public void testReloadSegmentUseLocalCopy()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v1, 5);
    long crc = getCRC(indexDir);

    // Same CRCs so load the local segment directory directly.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);

    FileUtils.deleteQuietly(indexDir);
    try {
      tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
      fail();
    } catch (Exception e) {
      // As expected, segment reloading fails due to missing the local segment dir.
    }
  }

  @Test
  public void testMappedMetadataOnExistingSegmentLoadAndDirectoryReuseReload()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(getCRC(indexDir));
    InstanceDataManagerConfig instanceConfig = createDefaultInstanceDataManagerConfig();
    when(instanceConfig.getConfig()).thenReturn(new PinotConfiguration(
        Map.of(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, true)));
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(instanceConfig, DEFAULT_TABLE_CONFIG, SCHEMA);
    BaseTableDataManager tableDataManager = spy(createTableManager(instanceConfig));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doReturn(indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();
    SegmentDirectoryLoader defaultLoader = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader();
    AtomicInteger markedLoads = new AtomicInteger();
    SegmentDirectoryLoader checkingLoader = (uri, context) -> {
      assertTrue(context.isMappedMetadataEnabled());
      markedLoads.incrementAndGet();
      return defaultLoader.load(uri, context);
    };
    try (MockedStatic<SegmentDirectoryLoaderRegistry> registry =
        mockStatic(SegmentDirectoryLoaderRegistry.class, CALLS_REAL_METHODS)) {
      registry.when(() -> SegmentDirectoryLoaderRegistry.getSegmentDirectoryLoader(
          SegmentDirectoryLoaderRegistry.DEFAULT_SEGMENT_DIRECTORY_LOADER_NAME))
          .thenReturn(checkingLoader);

      File sidecar = new File(indexDir, "segment_metadata.bin");
      assertFalse(sidecar.exists());
      tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
      assertTrue(((SegmentMetadataImpl) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment()
          .getSegmentMetadata()).isMapped());
      assertTrue(sidecar.exists());
      int startupLoads = markedLoads.get();
      assertTrue(startupLoads > 0);

      File properties = SegmentDirectoryPaths.findMetadataFile(indexDir);
      Files.writeString(properties.toPath(), "\ncustom.serverReload = fresh\n", StandardCharsets.UTF_8,
          StandardOpenOption.APPEND);
      tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
      verify(tableDataManager, never()).createBackup(indexDir);
      SegmentMetadataImpl reloaded = (SegmentMetadataImpl) tableDataManager.getSegmentDataManager(SEGMENT_NAME)
          .getSegment().getSegmentMetadata();
      assertTrue(reloaded.isMapped());
      assertEquals(reloaded.getCustomMap().get("serverReload"), "fresh");
      assertEquals(markedLoads.get(), startupLoads + 1);
    }
  }

  @Test
  public void testReloadSegmentUseLocalCopyNewTier()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v1, 5);
    long crc = getCRC(indexDir);

    // Same CRCs so load the local segment directory directly.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    when(zkMetadata.getTier()).thenReturn(TIER_NAME);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // No dataDir for coolTier, thus stay on default tier.
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);

    // Configured dataDir for coolTier, thus move to new dir.
    tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertTrue(tierDataDir.exists());
    assertFalse(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
  }

  /// A reload that moves the segment to another tier loads the directory [BaseTableDataManager
  /// #getReusableDirectoryForReload] returns for that tier, instead of copying the local segment over, and removes the
  /// local copy on the current tier so that no later load finds it.
  @Test
  public void testReloadSegmentNewTierLoadsReusableDirectory()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    File preparedDir = new File(new File(TEMP_DIR, "prepared"), SEGMENT_NAME);
    FileUtils.copyDirectory(indexDir, preparedDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    zkMetadata.setTier(TIER_NAME);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, crc));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    SegmentDirectory preparedDirectory = loadSegmentDirectory(preparedDir, TIER_NAME);
    doAnswer(invocation -> {
      SegmentDirectory reusableDirectory = (SegmentDirectory) invocation.callRealMethod();
      assertNull(reusableDirectory, "The default must not reuse the current-tier directory across tiers");
      return preparedDirectory;
    }).when(tableDataManager).getReusableDirectoryForReload(any(), any(), any(), any());

    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    ImmutableSegment segment = (ImmutableSegment) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    assertEquals(segment.getTier(), TIER_NAME);
    assertEquals(segment.getSegmentMetadata().getIndexDir(), preparedDir);
    assertFalse(indexDir.exists());
    assertFalse(tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG).exists());
    assertFalse(tableDataManager.getSegmentDataDir(SEGMENT_NAME + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX)
        .exists());
    verify(tableDataManager, never()).downloadSegment(any());
  }

  /// When the directory [BaseTableDataManager#getReusableDirectoryForReload] returns fails to load, the reload closes
  /// it and migrates the local copy instead, as it would without that directory, so that a retry does not fail on the
  /// same directory every time.
  @Test
  public void testReloadSegmentFallsBackToLocalCopyWhenReusableDirectoryFailsToLoad()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    zkMetadata.setTier(TIER_NAME);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, crc));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    SegmentDirectory brokenDirectory = mock(SegmentDirectory.class);
    when(brokenDirectory.getSegmentMetadata()).thenThrow(new IllegalStateException("broken copy"));
    doReturn(brokenDirectory).when(tableDataManager).getReusableDirectoryForReload(any(), any(), any(), any());

    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    verify(brokenDirectory).close();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    ImmutableSegment segment = (ImmutableSegment) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    assertEquals(segment.getTier(), TIER_NAME);
    assertEquals(segment.getSegmentMetadata().getIndexDir(), tierDataDir);
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
    assertEquals(getCRC(tierDataDir), crc);
    assertFalse(indexDir.exists());
    assertFalse(tableDataManager.getSegmentDataDir(SEGMENT_NAME + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX)
        .exists());
  }

  /// An interrupt while loading the directory [BaseTableDataManager#getReusableDirectoryForReload] returns is not a
  /// load failure to recover from: the reload fails with the interrupt flag still set, and keeps the local copy.
  @Test
  public void testReloadSegmentStopsWhenInterruptedLoadingReusableDirectory()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    zkMetadata.setTier(TIER_NAME);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, crc));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();
    SegmentDirectory interruptedDirectory = mock(SegmentDirectory.class);
    when(interruptedDirectory.getSegmentMetadata()).thenAnswer(invocation -> {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while reading");
    });
    doReturn(interruptedDirectory).when(tableDataManager).getReusableDirectoryForReload(any(), any(), any(), any());

    try {
      expectThrows(IllegalStateException.class, () -> tableDataManager.reloadSegment(SEGMENT_NAME, false, null));
      // Thread.interrupted() also clears the flag, so it does not leak into other tests
      assertTrue(Thread.interrupted());
    } finally {
      Thread.interrupted();
    }
    verify(interruptedDirectory).close();
    verify(tableDataManager, never()).createBackup(any());
    assertTrue(indexDir.exists());
    assertEquals(getCRC(indexDir), crc);
    assertFalse(tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG).exists());
  }

  /// A table data manager that still overrides the deprecated
  /// [BaseTableDataManager#canReuseExistingDirectoryForReload] keeps deciding whether a reload reuses the current
  /// directory.
  @Test
  @SuppressWarnings("deprecation")
  public void testReloadSegmentHonorsDeprecatedCanReuseOverride()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, crc));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();

    // Same tier and nothing to reprocess: the default reuses the current directory.
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    verify(tableDataManager, never()).createBackup(indexDir);

    // An override that declines makes the reload copy the current directory out instead.
    doReturn(false).when(tableDataManager).canReuseExistingDirectoryForReload(any(), any(), any(), any());
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    verify(tableDataManager).createBackup(indexDir);
    assertEquals(getCRC(indexDir), crc);
  }

  private static SegmentDirectory loadSegmentDirectory(File indexDir, String tier)
      throws Exception {
    SegmentDirectory segmentDirectory = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader().load(
        indexDir.toURI(), new SegmentDirectoryLoaderContext.Builder().setTableConfig(DEFAULT_TABLE_CONFIG)
            .setSchema(SCHEMA).setSegmentName(SEGMENT_NAME).setReadMode(ReadMode.mmap).build());
    segmentDirectory.setTier(tier);
    return segmentDirectory;
  }

  /// Regression test for https://github.com/apache/pinot/issues/18164: the table-level config passed into reload is
  /// shared by all segments, so reloading one segment must not set its tier on the shared config.
  @Test
  public void testReloadSegmentFromDefaultTierDoesNotMutateSharedIndexLoadingConfig()
      throws Exception {
    // The current tier is null while the target tier is coolTier, exercising both tier mutations in the reload path.
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setTier(TIER_NAME);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(0L);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);

    IndexLoadingConfig sharedConfig = new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA);
    tableDataManager.reloadSegment(segmentDataManager, sharedConfig, true, false);
    assertNull(sharedConfig.getSegmentTier());
    assertNull(sharedConfig.getTableDataDir());
  }

  @Test
  public void testReloadSegmentConvertVersion()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v1, 5);
    long crc = getCRC(indexDir);

    // Same CRCs so load the local segment directory directly.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // Require to use v3 format.
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig();
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertEquals(segmentMetadata.getVersion(), SegmentVersion.v3);
  }

  @Test
  public void testReloadSegmentAddIndex()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertFalse(hasInvertedIndex(indexDir, LONG_COLUMN));

    // Same CRCs so load the local segment directory directly.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // Require to add indices.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();
    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertTrue(hasInvertedIndex(indexDir, LONG_COLUMN));
  }

  @Test
  public void testReloadSegmentAddIndexSyncsBeforeRemovingBackup()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // Require to add indices, so the reload copies the segment and reprocesses it.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();

    File backupDir = new File(indexDir.getParentFile(),
        indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      // The backup must still exist when the reloaded segment is synced, i.e. the sync happens before the backup (the
      // only other copy) is removed.
      boolean[] synced = new boolean[1];
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(indexDir))
          .thenAnswer(invocation -> {
            assertTrue(backupDir.exists(), "Backup must not be removed before the reloaded segment is synced");
            synced[0] = true;
            return invocation.callRealMethod();
          });
      tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
      assertTrue(synced[0], "Reloaded segment directory must be synced");
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(indexDir.getParentFile()));
    }
    assertFalse(backupDir.exists());
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertTrue(hasInvertedIndex(indexDir, LONG_COLUMN));
  }

  @Test
  public void testReloadSegmentSkipsSyncWhenDisabled()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // Require to add indices, so the reload copies the segment and reprocesses it.
    InstanceDataManagerConfig instanceConfig = createDefaultInstanceDataManagerConfig();
    when(instanceConfig.shouldSyncSegmentOnLoad()).thenReturn(false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(instanceConfig, tableConfig, SCHEMA);

    BaseTableDataManager tableDataManager = spy(createTableManager(instanceConfig));
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
      // Turned off in the server config: neither the reprocess nor the reloaded segment is synced.
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(any(File.class)),
          never());
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(any(File.class)), never());
    }
    File backupDir = new File(indexDir.getParentFile(),
        indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    assertFalse(backupDir.exists());
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
  }

  @Test
  public void testReloadSegmentSyncFailureRestoresBackup()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getCrc()).thenReturn(crc);
    SegmentMetadata localMetadata = mock(SegmentMetadata.class);
    when(localMetadata.getCrc()).thenReturn(crc);

    // Require to add indices, so the reload copies the segment, reprocesses it and then syncs it.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, localMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> indexLoadingConfig).when(tableDataManager).fetchIndexLoadingConfig();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(indexDir))
          .thenThrow(new IOException("sync failed"));
      try {
        tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
        fail("Expected the reload to fail when the reloaded segment cannot be synced");
      } catch (IOException e) {
        assertEquals(e.getMessage(), "sync failed");
      }
    }

    // A segment that could not be made durable must not replace the backup: the original segment is restored.
    File backupDir = new File(indexDir.getParentFile(),
        indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    assertFalse(backupDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertFalse(hasInvertedIndex(indexDir, LONG_COLUMN));
  }

  /// A force-download reload of a segment on a non-default tier backs up the segment on that tier, but the download
  /// lands on the default tier before the loader moves it back. A failure to sync it when the tier loader moves it
  /// must still restore the backup on the original tier, and not leave the download on the default tier.
  @Test
  public void testReloadSegmentOnTierForceDownloadSyncFailureRestoresBackup()
      throws Exception {
    File defaultDataDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = makeRawSegment(defaultDataDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
    zkMetadata.setTier(TIER_NAME);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    FileUtils.moveDirectory(defaultDataDir, tierDataDir);
    // A server-local file that the deep-store copy does not have, to tell the original copy from the download.
    File localOnlyFile = new File(tierDataDir, "local-only");
    FileUtils.touch(localOnlyFile);

    ImmutableSegmentDataManager segmentDataManager =
        createImmutableSegmentDataManager(SEGMENT_NAME, zkMetadata.getCrc());
    when(((ImmutableSegment) segmentDataManager.getSegment()).getTier()).thenReturn(TIER_NAME);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();

    AtomicBoolean syncFailed = new AtomicBoolean();
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(any(File.class)))
          .thenAnswer(invocation -> {
            if (StackWalker.getInstance().walk(
                frames -> frames.anyMatch(f -> f.getClassName().equals(TierBasedSegmentDirectoryLoader.class.getName())
                    && f.getMethodName().equals("load")))) {
              syncFailed.set(true);
              throw new IOException("sync failed");
            }
            return invocation.callRealMethod();
          });
      try {
        tableDataManager.reloadSegment(SEGMENT_NAME, true, null);
        fail("Expected the reload to fail when the reloaded segment cannot be synced");
      } catch (IOException e) {
        assertEquals(ExceptionUtils.getRootCause(e).getMessage(), "sync failed");
      }
    }
    assertTrue(syncFailed.get());

    // The original copy, including its local-only file, is back on the tier, and no backup or download is left over.
    File backupDir =
        new File(tierDataDir.getParentFile(), SEGMENT_NAME + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    assertFalse(backupDir.exists());
    assertTrue(localOnlyFile.exists());
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
    assertFalse(defaultDataDir.exists());
  }

  @Test
  public void testReloadSegmentForceDownload()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getCrc(), zkMetadata.getCrc());

    // Same CRC but force to download.
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, segmentMetadata));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    // Remove the local segment dir. Segment reloading fails unless force to download.
    FileUtils.deleteQuietly(indexDir);
    try {
      tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
      fail();
    } catch (Exception e) {
      // As expected, segment reloading fails due to missing the local segment dir.
    }

    tableDataManager.reloadSegment(SEGMENT_NAME, true, null);
    assertTrue(indexDir.exists());
    segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getCrc(), zkMetadata.getCrc());
    assertEquals(segmentMetadata.getTotalDocs(), 5);
  }

  /// The download is synced before it replaces the segment's directory, so a reload with download does not sync the
  /// loaded segment again before it removes the backup.
  @Test
  public void testReloadSegmentForceDownloadSyncsDownloadOnce()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME,
        createImmutableSegmentDataManager(SEGMENT_NAME, new SegmentMetadataImpl(indexDir)));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.reloadSegment(SEGMENT_NAME, true, null);
      ArgumentMatcher<File> downloadedCopy = isDownloadedCopy(indexDir);
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(argThat(downloadedCopy)));
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(indexDir), never());
    }
    assertFalse(getBackupDir(indexDir).exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
  }

  /// The deep-store copy has no validDocIds snapshot, so a force-download reload of an upsert segment copies the local
  /// snapshot into the download after the download was synced. The copy is synced before the backup, which holds the
  /// only other copy, is removed.
  @Test
  public void testReloadSegmentForceDownloadSyncsRestoredValidDocIdsSnapshot()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
    File snapshotFile = writeValidDocIdsSnapshot(indexDir);
    BaseTableDataManager tableDataManager = createUpsertTableManagerWithSnapshots();
    ImmutableSegment segment = registerUpsertSegment(tableDataManager, indexDir, zkMetadata);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      boolean[] synced = new boolean[1];
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncFile(snapshotFile)).thenAnswer(invocation -> {
        assertTrue(getBackupDir(indexDir).exists(), "Snapshot must be synced before the backup is removed");
        synced[0] = true;
        return invocation.callRealMethod();
      });
      tableDataManager.reloadSegment(SEGMENT_NAME, new IndexLoadingConfig(), zkMetadata, segment.getSegmentMetadata(),
          true, false);
      assertTrue(synced[0]);
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(snapshotFile.getParentFile()));
    }
    assertFalse(getBackupDir(indexDir).exists());
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
  }

  /// A failure to sync the validDocIds snapshot copied into the download fails the reload, which restores the backup:
  /// the original segment and its snapshot.
  @Test
  public void testReloadSegmentForceDownloadSnapshotSyncFailureRestoresBackup()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
    File snapshotFile = writeValidDocIdsSnapshot(indexDir);
    // A server-local file that the deep-store copy does not have, to tell the original copy from the download.
    File localOnlyFile = new File(indexDir, "local-only");
    FileUtils.touch(localOnlyFile);
    BaseTableDataManager tableDataManager = createUpsertTableManagerWithSnapshots();
    ImmutableSegment segment = registerUpsertSegment(tableDataManager, indexDir, zkMetadata);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncFile(snapshotFile))
          .thenThrow(new IOException("sync failed"));
      IOException e = expectThrows(IOException.class,
          () -> tableDataManager.reloadSegment(SEGMENT_NAME, new IndexLoadingConfig(), zkMetadata,
              segment.getSegmentMetadata(), true, false));
      assertEquals(e.getMessage(), "sync failed");
    }
    // The original copy, with its snapshot, is restored, no backup is left over, and the original segment is served.
    assertFalse(getBackupDir(indexDir).exists());
    assertTrue(localOnlyFile.exists());
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
    assertSame(((ImmutableSegmentDataManager) tableDataManager.getSegmentDataManager(SEGMENT_NAME)).getSegment(),
        segment);
  }

  private static File writeValidDocIdsSnapshot(File indexDir)
      throws IOException {
    File snapshotFile = new File(SegmentDirectoryPaths.findSegmentDirectory(indexDir),
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    FileUtils.writeStringToFile(snapshotFile, "server-local", StandardCharsets.UTF_8);
    return snapshotFile;
  }

  /// Returns a table manager for an upsert table with metadata TTL and snapshots, whose reloads keep the validDocIds
  /// snapshot of the reloaded segment.
  private BaseTableDataManager createUpsertTableManagerWithSnapshots() {
    BaseTableDataManager tableDataManager = createTableManager();
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    when(upsertContext.getMetadataTTL()).thenReturn(100.0);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.NONE);
    TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
    when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(
        mock(PartitionUpsertMetadataManager.class));
    tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;
    return tableDataManager;
  }

  /// Loads and registers the segment as one whose upsert metadata is initialized.
  private static ImmutableSegment registerUpsertSegment(BaseTableDataManager tableDataManager, File indexDir,
      SegmentZKMetadata zkMetadata)
      throws Exception {
    zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
        Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Modulo", 1, Set.of(0), null))));
    ImmutableSegment segment =
        ImmutableSegmentLoader.load(indexDir, new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA));
    ImmutableSegmentDataManager segmentDataManager = new ImmutableSegmentDataManager(segment);
    segmentDataManager.markPartitionMetadataInitialized();
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    return segment;
  }

  @DataProvider
  public Object[][] forceDownload() {
    return new Object[][]{{true}, {false}};
  }

  /// A forced download fetches the same file again, so the new copy has the old copy's CRC. The reload must still
  /// replay its upsert metadata, so an operator can rebuild that state.
  @Test(dataProvider = "forceDownload")
  public void testUpsertReloadReplaysWhenForcedAndHandsOverOtherwise(boolean forceDownload)
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);
    zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
        Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Murmur", 1, Set.of(0), null))));
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getCrc(), zkMetadata.getCrc());

    BaseTableDataManager tableDataManager = spy(createTableManager());
    PartitionUpsertMetadataManager partition = mock(PartitionUpsertMetadataManager.class);
    // The partition manager would take the in place path for an unchanged file
    when(partition.tryReplaceSegmentInPlace(any(), any())).thenReturn(true);
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.NONE);
    TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
    when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(partition);
    tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;
    ImmutableSegmentDataManager oldSegmentManager = createImmutableSegmentDataManager(SEGMENT_NAME, segmentMetadata);
    when(oldSegmentManager.isPartitionMetadataInitialized()).thenReturn(true);
    ImmutableSegment oldSegment = oldSegmentManager.getSegment();
    tableDataManager.registerSegment(SEGMENT_NAME, oldSegmentManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    tableDataManager.reloadSegment(SEGMENT_NAME, forceDownload, null);

    ImmutableSegment newSegment = (ImmutableSegment) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    assertNotSame(newSegment, oldSegment);
    assertEquals(newSegment.getSegmentMetadata().getCrc(), zkMetadata.getCrc());
    if (forceDownload) {
      verify(partition, never()).tryReplaceSegmentInPlace(any(), any());
      verify(partition).replaceSegment(newSegment, oldSegment);
    } else {
      verify(partition).tryReplaceSegmentInPlace(newSegment, oldSegment);
      verify(partition, never()).replaceSegment(any(), any());
    }
  }

  /// Adding an index on a reload rewrites the index files but not creation.meta, so the CRC stays and the reload keeps
  /// the old copy's upsert state through the real in place checks, while the new copy serves the new index.
  @Test
  public void testUpsertReloadAddingIndexKeepsCrcAndReplacesInPlace()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);
    zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
        Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Murmur", 1, Set.of(0), null))));
    assertFalse(hasInvertedIndex(indexDir, LONG_COLUMN));

    BaseTableDataManager tableDataManager = spy(createTableManager());
    UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(DEFAULT_TABLE_CONFIG).setSchema(SCHEMA)
        .setPrimaryKeyColumns(List.of(STRING_COLUMN)).setComparisonColumns(List.of(LONG_COLUMN))
        .setTableIndexDir(TABLE_DATA_DIR).setTableDataManager(tableDataManager).build();
    AtomicInteger numReplacedInPlace = new AtomicInteger();
    // A routing-only stub: it hands over the bitmaps but leaves the ConcurrentMap record locations on the old copy.
    // Updates still reach the new copy through the shared bitmaps, which is all these tests need.
    ConcurrentMapPartitionUpsertMetadataManager partition =
        new ConcurrentMapPartitionUpsertMetadataManager(OFFLINE_TABLE_NAME, 0, upsertContext) {
          @Override
          protected boolean doReplaceSegmentInPlace(ImmutableSegmentImpl segment, ImmutableSegmentImpl oldSegment) {
            numReplacedInPlace.incrementAndGet();
            segment.enableUpsert(this, oldSegment.getValidDocIds(), oldSegment.getQueryableDocIds());
            return true;
          }
        };
    TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
    when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(partition);
    tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;

    IndexLoadingConfig oldConfig = new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA);
    ImmutableSegmentImpl oldSegment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(indexDir, oldConfig);
    partition.addSegment(oldSegment);
    assertEquals(oldSegment.getValidDocIds().getMutableRoaringBitmap().getCardinality(), 5);
    ImmutableSegmentDataManager oldSegmentManager = new ImmutableSegmentDataManager(oldSegment);
    oldSegmentManager.markPartitionMetadataInitialized();
    tableDataManager.registerSegment(SEGMENT_NAME, oldSegmentManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    TableConfig tableConfigWithIndex = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(LONG_COLUMN)).build();
    doAnswer(invocation -> new IndexLoadingConfig(tableConfigWithIndex, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    tableDataManager.reloadSegment(SEGMENT_NAME, false, null);

    ImmutableSegmentImpl newSegment =
        (ImmutableSegmentImpl) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    assertNotSame(newSegment, oldSegment);
    assertTrue(hasInvertedIndex(indexDir, LONG_COLUMN));
    assertNotNull(newSegment.getDataSource(LONG_COLUMN).getInvertedIndex());
    assertEquals(newSegment.getSegmentMetadata().getCrc(), zkMetadata.getCrc());
    assertEquals(numReplacedInPlace.get(), 1);
    assertSame(newSegment.getValidDocIds(), oldSegment.getValidDocIds());
  }

  // An upsert table whose one segment is registered with all 5 rows valid, behind a routing-only in place stub that
  // hands over the bitmaps but leaves the ConcurrentMap record locations on the old copy.
  private final class InPlaceUpsertTable {
    final BaseTableDataManager _tableDataManager;
    final ConcurrentMapPartitionUpsertMetadataManager _partition;
    final ImmutableSegmentImpl _oldSegment;
    final AtomicInteger _numReplacedInPlace = new AtomicInteger();

    InPlaceUpsertTable(double metadataTTL, double deletedKeysTTL)
        throws Exception {
      File indexDir = createSegment(SegmentVersion.v3, 5);
      SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
          new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
      zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
          Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Murmur", 1, Set.of(0), null))));
      _tableDataManager = spy(createTableManager());
      UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(DEFAULT_TABLE_CONFIG).setSchema(SCHEMA)
          .setPrimaryKeyColumns(List.of(STRING_COLUMN)).setComparisonColumns(List.of(LONG_COLUMN))
          .setMetadataTTL(metadataTTL).setDeletedKeysTTL(deletedKeysTTL).setEnableSnapshot(metadataTTL > 0)
          .setTableIndexDir(TABLE_DATA_DIR)
          .setTableDataManager(_tableDataManager).build();
      _partition = new ConcurrentMapPartitionUpsertMetadataManager(OFFLINE_TABLE_NAME, 0, upsertContext) {
        @Override
        protected boolean doReplaceSegmentInPlace(ImmutableSegmentImpl segment, ImmutableSegmentImpl oldSegment) {
          _numReplacedInPlace.incrementAndGet();
          segment.enableUpsert(this, oldSegment.getValidDocIds(), oldSegment.getQueryableDocIds());
          return true;
        }
      };
      TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
      when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
      when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(_partition);
      _tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;
      _oldSegment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(indexDir,
          new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA));
      _partition.addSegment(_oldSegment);
      ImmutableSegmentDataManager oldSegmentManager = new ImmutableSegmentDataManager(_oldSegment);
      oldSegmentManager.markPartitionMetadataInitialized();
      _tableDataManager.registerSegment(SEGMENT_NAME, oldSegmentManager);
      seedZKMetadata(_tableDataManager, SEGMENT_NAME, zkMetadata);
      doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(_tableDataManager)
          .fetchIndexLoadingConfig();
    }

    ImmutableSegmentImpl currentSegment() {
      return (ImmutableSegmentImpl) _tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    }
  }

  private static int[] validDocIds(IndexSegment segment) {
    return segment.getValidDocIds().getMutableRoaringBitmap().toArray();
  }

  /// On a table with metadataTTL and deletedKeysTTL, docs the old copy holds invalid, as a newer row or a sweep left
  /// them, stay invalid after the reload hands its state over.
  @Test
  public void testUpsertReloadInPlaceOnTTLTableKeepsInvalidDocsInvalid()
      throws Exception {
    InPlaceUpsertTable table = new InPlaceUpsertTable(100_000, 100_000);
    table._oldSegment.getValidDocIds().remove(1);
    table._oldSegment.getValidDocIds().remove(3);

    table._tableDataManager.reloadSegment(SEGMENT_NAME, false, null);

    ImmutableSegmentImpl newSegment = table.currentSegment();
    assertNotSame(newSegment, table._oldSegment);
    assertEquals(table._numReplacedInPlace.get(), 1);
    assertEquals(validDocIds(newSegment), new int[]{0, 2, 4});
  }

  /// A newer row of a key that arrives after the reload handed the state over leaves exactly one valid doc for the
  /// key across segments, even though the record location still names the old copy.
  @Test
  public void testUpsertReloadInPlaceThenKeyUpdateLeavesOneValidDoc()
      throws Exception {
    InPlaceUpsertTable table = new InPlaceUpsertTable(0, 0);
    table._tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    ImmutableSegmentImpl newSegment = table.currentSegment();
    assertEquals(table._numReplacedInPlace.get(), 1);

    MutableSegment consumingSegment = mock(MutableSegment.class);
    ThreadSafeMutableRoaringBitmap consumingValidDocIds = new ThreadSafeMutableRoaringBitmap();
    when(consumingSegment.getValidDocIds()).thenReturn(consumingValidDocIds);
    when(consumingSegment.getSegmentName()).thenReturn(
        new LLCSegmentName(RAW_TABLE_NAME, 0, 2, System.currentTimeMillis()).getSegmentName());
    // Key "A" is doc 0 of the segment, at comparison value 10000
    table._partition.addRecord(consumingSegment,
        new RecordInfo(new PrimaryKey(new Object[]{"A"}), 0, LONG_VALUES[0] + 1, false));

    assertEquals(validDocIds(newSegment), new int[]{1, 2, 3, 4});
    assertEquals(consumingValidDocIds.getMutableRoaringBitmap().toArray(), new int[]{0});
  }

  /// A forced download after a reload that handed the state over still replays, so it repairs a damaged bitmap.
  @Test
  public void testForceDownloadAfterInPlaceReloadRepairsDamagedBitmap()
      throws Exception {
    InPlaceUpsertTable table = new InPlaceUpsertTable(0, 0);
    table._tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    ImmutableSegmentImpl handedOver = table.currentSegment();
    assertEquals(table._numReplacedInPlace.get(), 1);
    // Damage: the winning row of key "E" is marked invalid
    handedOver.getValidDocIds().remove(2);

    table._tableDataManager.reloadSegment(SEGMENT_NAME, true, null);

    ImmutableSegmentImpl repaired = table.currentSegment();
    assertNotSame(repaired, handedOver);
    assertEquals(table._numReplacedInPlace.get(), 1);
    assertEquals(validDocIds(repaired), new int[]{0, 1, 2, 3, 4});
  }

  @DataProvider
  public Object[][] failedRefreshRecoveries() {
    List<Object[]> cases = new ArrayList<>();
    for (UpsertConfig.ConsistencyMode mode : new UpsertConfig.ConsistencyMode[]{
        UpsertConfig.ConsistencyMode.NONE, UpsertConfig.ConsistencyMode.SYNC}) {
      for (String recovery : new String[]{"repair", "forceDownload", "refreshAgain", "reset", "restart",
          "restartPartial"}) {
        // Under SYNC a second refresh fails on the leftover pair of copies, as it did before the in place reload
        if (!(recovery.equals("refreshAgain") && mode == UpsertConfig.ConsistencyMode.SYNC)) {
          cases.add(new Object[]{mode, recovery});
        }
      }
    }
    return cases.toArray(new Object[0][]);
  }

  /// A refresh to a new CRC fails in the upsert replace on a table with snapshots and a metadataTTL. Under NONE the old
  /// copy stays registered with the old CRC while the local directory holds the new copy, so a repair or a forced
  /// download fails on the CRC check, and a refresh, a reset or a restart loads the new copy. Under SYNC both copies
  /// stay registered, the new one first, so a repair, a forced download, a reset or a restart works. A restart works
  /// on a partial upsert table too.
  @Test(dataProvider = "failedRefreshRecoveries")
  public void testRecoveryAfterFailedRefreshOnTTLTable(UpsertConfig.ConsistencyMode mode, String recovery)
      throws Exception {
    // The refresh brings 5 rows, one more key than the 4 the server holds
    SegmentZKMetadata newZkMetadata = createRawSegment(SegmentVersion.v3, 5);
    newZkMetadata.setStatus(CommonConstants.Segment.Realtime.Status.UPLOADED);
    newZkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
        Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Murmur", 1, Set.of(0), null))));
    File oldIndexDir = createSegment(SegmentVersion.v3, 4);
    AtomicBoolean failNextReplace = new AtomicBoolean();
    boolean partial = recovery.equals("restartPartial");
    BaseTableDataManager tableDataManager = createTTLUpsertTable(mode, partial, newZkMetadata, failNextReplace);
    ImmutableSegmentImpl oldSegment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(oldIndexDir,
        new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA));
    tableDataManager._tableUpsertMetadataManager.getOrCreatePartitionManager(0).addSegment(oldSegment);
    ImmutableSegmentDataManager oldSegmentManager = new ImmutableSegmentDataManager(oldSegment);
    oldSegmentManager.markPartitionMetadataInitialized();
    tableDataManager.registerSegment(SEGMENT_NAME, oldSegmentManager);

    failNextReplace.set(true);
    expectThrows(RuntimeException.class, () -> tableDataManager.replaceSegment(SEGMENT_NAME));
    boolean newCopyRegisteredFirst = mode != UpsertConfig.ConsistencyMode.NONE;
    assertEquals(tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment().getSegmentMetadata().getCrc(),
        newCopyRegisteredFirst ? newZkMetadata.getCrc() : oldSegment.getSegmentMetadata().getCrc());

    BaseTableDataManager serving = tableDataManager;
    boolean recovers;
    switch (recovery) {
      case "repair":
      case "forceDownload":
        recovers = newCopyRegisteredFirst;
        Runnable reload = () -> {
          try {
            tableDataManager.reloadSegment(SEGMENT_NAME, recovery.equals("forceDownload"), false,
                recovery.equals("repair"), null);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        };
        if (recovers) {
          reload.run();
        } else {
          Throwable thrown = expectThrows(RuntimeException.class, reload::run);
          assertTrue(String.valueOf(thrown.getCause()).contains("segment CRC has changed"), thrown.toString());
        }
        break;
      case "refreshAgain":
        recovers = true;
        tableDataManager.replaceSegment(SEGMENT_NAME);
        break;
      case "reset":
        recovers = true;
        tableDataManager.offloadSegment(SEGMENT_NAME);
        tableDataManager.addOnlineSegment(SEGMENT_NAME);
        break;
      default:
        recovers = true;
        serving = createTTLUpsertTable(mode, partial, newZkMetadata, new AtomicBoolean());
        serving.addOnlineSegment(SEGMENT_NAME);
        break;
    }
    IndexSegment current = serving.getSegmentDataManager(SEGMENT_NAME).getSegment();
    if (recovers) {
      assertEquals(current.getSegmentMetadata().getCrc(), newZkMetadata.getCrc());
      assertEquals(validDocIds(current), new int[]{0, 1, 2, 3, 4});
    } else {
      // The copy queries see first is the failed one, with no valid docs, or the old one, without the new key
      assertTrue(current.getValidDocIds() == null || validDocIds(current).length < 5);
    }
  }

  /// An offline upsert table with snapshots and a metadataTTL whose replace fails once when asked to.
  private BaseTableDataManager createTTLUpsertTable(UpsertConfig.ConsistencyMode mode, boolean partial,
      SegmentZKMetadata zkMetadata, AtomicBoolean failNextReplace) {
    BaseTableDataManager tableDataManager = spy(createTableManager());
    UpsertConfig partialConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    UpsertContext upsertContext = new UpsertContext.Builder().setTableConfig(DEFAULT_TABLE_CONFIG).setSchema(SCHEMA)
        .setPrimaryKeyColumns(List.of(STRING_COLUMN)).setComparisonColumns(List.of(LONG_COLUMN))
        .setMetadataTTL(100_000).setEnableSnapshot(true).setConsistencyMode(mode).setTableIndexDir(TABLE_DATA_DIR)
        .setPartialUpsertHandlerSupplier(partial ? () -> new PartialUpsertHandler(DEFAULT_TABLE_CONFIG, SCHEMA,
            List.of(LONG_COLUMN), partialConfig) : null)
        .setTableDataManager(tableDataManager).build();
    ConcurrentMapPartitionUpsertMetadataManager partition =
        new ConcurrentMapPartitionUpsertMetadataManager(OFFLINE_TABLE_NAME, 0, upsertContext) {
          @Override
          public void replaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
            if (failNextReplace.getAndSet(false)) {
              throw new RuntimeException("Simulated replace failure");
            }
            super.replaceSegment(segment, oldSegment);
          }
        };
    TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
    when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(partition);
    tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();
    return tableDataManager;
  }

  /// Like the forced download above, a repair rebuilds the bitmap the in place reload kept, but from the local copy.
  @Test
  public void testRepairAfterInPlaceReloadRepairsDamagedBitmap()
      throws Exception {
    InPlaceUpsertTable table = new InPlaceUpsertTable(0, 0);
    table._tableDataManager.reloadSegment(SEGMENT_NAME, false, null);
    ImmutableSegmentImpl handedOver = table.currentSegment();
    assertEquals(table._numReplacedInPlace.get(), 1);
    handedOver.getValidDocIds().remove(2);

    table._tableDataManager.reloadSegment(SEGMENT_NAME, false, false, true, null);

    ImmutableSegmentImpl repaired = table.currentSegment();
    assertNotSame(repaired, handedOver);
    assertEquals(table._numReplacedInPlace.get(), 1);
    assertEquals(validDocIds(repaired), new int[]{0, 1, 2, 3, 4});
    verify(table._tableDataManager, never()).downloadSegment(any());
  }

  @DataProvider
  public Object[][] repairLoadPaths() {
    List<Object[]> cases = new ArrayList<>();
    for (String path : List.of("noReprocessing", "addIndex", "preparedTier")) {
      cases.add(new Object[]{path, false});
      cases.add(new Object[]{path, true});
    }
    return cases.toArray(new Object[0][]);
  }

  /// Each of the three ways a reload without download adds the segment must pass the repair on, or an upsert table
  /// keeps its old state and the repair does nothing.
  @Test(dataProvider = "repairLoadPaths")
  public void testRepairReachesEveryLoadPath(String path, boolean repair)
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, createImmutableSegmentDataManager(SEGMENT_NAME, crc));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    switch (path) {
      case "noReprocessing" -> doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager)
          .fetchIndexLoadingConfig();
      case "addIndex" -> {
        TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
            .setInvertedIndexColumns(List.of(STRING_COLUMN)).build();
        doAnswer(invocation -> new IndexLoadingConfig(tableConfig, SCHEMA)).when(tableDataManager)
            .fetchIndexLoadingConfig();
      }
      default -> {
        File preparedDir = new File(new File(TEMP_DIR, "prepared"), SEGMENT_NAME);
        FileUtils.copyDirectory(indexDir, preparedDir);
        zkMetadata.setTier(TIER_NAME);
        doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG)).when(tableDataManager)
            .fetchIndexLoadingConfig();
        SegmentDirectory preparedDirectory = loadSegmentDirectory(preparedDir, TIER_NAME);
        doReturn(preparedDirectory).when(tableDataManager).getReusableDirectoryForReload(any(), any(), any(), any());
      }
    }

    tableDataManager.reloadSegment(SEGMENT_NAME, false, false, repair, null);

    verify(tableDataManager).addSegment(any(ImmutableSegment.class), any(), eq(repair));
    verify(tableDataManager, never()).downloadSegment(any());
  }

  /// A repair skips nothing, even with onlyIfNeeded on an up to date segment.
  @Test
  public void testRepairTakesPrecedenceOverOnlyIfNeeded()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(getCRC(indexDir));
    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    tableDataManager.reloadSegment(SEGMENT_NAME, false, true, true, "job");
    assertNotSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    verify(tableDataManager).addSegment(any(ImmutableSegment.class), any(), eq(true));
    verify(tableDataManager._reloadJobStatusCache, never()).recordSkipped(any(), any());
    verify(tableDataManager, never()).downloadSegment(any());
  }

  @DataProvider
  public Object[][] batchRepairs() {
    return new Object[][]{{"all", false}, {"all", true}, {"list", false}, {"list", true}};
  }

  /// The REST reloads of a table and of a list of segments pass repair to each segment reload, with or without
  /// onlyIfNeeded, and download nothing. The batch may finish after the call returns, so the checks wait for it.
  @Test(dataProvider = "batchRepairs")
  public void testBatchReloadPassesRepair(String batch, boolean onlyIfNeeded)
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(getCRC(indexDir));
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, loadSegmentDataManager(indexDir));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    if (batch.equals("all")) {
      tableDataManager.reloadAllSegments(false, onlyIfNeeded, true, "job");
    } else {
      tableDataManager.reloadSegments(List.of(SEGMENT_NAME), false, onlyIfNeeded, true, "job");
    }
    verify(tableDataManager, timeout(10_000)).addSegment(any(ImmutableSegment.class), any(), eq(true));
    verify(tableDataManager, never()).downloadSegment(any());
  }

  /// With forceDownload and repair both set, the reload downloads and rebuilds.
  @Test
  public void testRepairWithForceDownloadDownloadsAndRebuilds()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, loadSegmentDataManager(indexDir));
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    tableDataManager.reloadSegment(SEGMENT_NAME, true, false, true, "job");
    verify(tableDataManager).downloadSegment(any());
    verify(tableDataManager).addSegment(any(ImmutableSegment.class), any(), eq(true));
  }

  @DataProvider
  public Object[][] crcChanged() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "crcChanged")
  public void testReloadUninitializedUpsertSegmentIgnoresValidDocIdsSnapshot(boolean crcChanged)
      throws Exception {
    SegmentZKMetadata zkMetadata;
    File indexDir;
    if (crcChanged) {
      zkMetadata = createRawSegment(SegmentVersion.v3, 4);
      zkMetadata.setStatus(CommonConstants.Segment.Realtime.Status.UPLOADED);
      indexDir = createSegment(SegmentVersion.v3, 5);
    } else {
      indexDir = createSegment(SegmentVersion.v3, 5);
      zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
      zkMetadata.setCrc(getCRC(indexDir));
    }
    zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
        Map.of(STRING_COLUMN, new ColumnPartitionMetadata("Modulo", 1, Set.of(0), null))));

    // An upsert table with metadata TTL and snapshots
    BaseTableDataManager tableDataManager = createTableManager();
    UpsertContext upsertContext = mock(UpsertContext.class);
    when(upsertContext.isSnapshotEnabled()).thenReturn(true);
    when(upsertContext.getMetadataTTL()).thenReturn(100.0);
    when(upsertContext.getConsistencyMode()).thenReturn(UpsertConfig.ConsistencyMode.NONE);
    TableUpsertMetadataManager tableUpsertMetadataManager = mock(TableUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getContext()).thenReturn(upsertContext);
    PartitionUpsertMetadataManager partitionUpsertMetadataManager = mock(PartitionUpsertMetadataManager.class);
    when(tableUpsertMetadataManager.getOrCreatePartitionManager(0)).thenReturn(partitionUpsertMetadataManager);
    // The partition manager would take the in place path, which must not keep the partial valid docs of a failed add
    when(partitionUpsertMetadataManager.tryReplaceSegmentInPlace(any(), any())).thenReturn(true);
    tableDataManager._tableUpsertMetadataManager = tableUpsertMetadataManager;
    // The add of the segment failed, so its upsert metadata is not initialized, and an earlier load left a snapshot
    ImmutableSegmentImpl segment = (ImmutableSegmentImpl) ImmutableSegmentLoader.load(indexDir,
        new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA));
    FileUtils.writeByteArrayToFile(new File(SegmentDirectoryPaths.findSegmentDirectory(indexDir),
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME), new byte[]{1});
    tableDataManager.registerSegment(SEGMENT_NAME, new ImmutableSegmentDataManager(segment));
    doAnswer(invocation -> {
      ImmutableSegmentImpl reloadedSegment = invocation.getArgument(0);
      assertFalse(reloadedSegment.hasSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME));
      return null;
    }).when(partitionUpsertMetadataManager).replaceSegment(any(), eq(segment));

    tableDataManager.reloadSegment(SEGMENT_NAME, new IndexLoadingConfig(), zkMetadata, segment.getSegmentMetadata(),
        false, false);

    verify(partitionUpsertMetadataManager).replaceSegment(any(), eq(segment));
    verify(partitionUpsertMetadataManager, never()).tryReplaceSegmentInPlace(any(), any());
    ImmutableSegmentDataManager segmentDataManager =
        (ImmutableSegmentDataManager) tableDataManager.getSegmentDataManager(SEGMENT_NAME);
    assertTrue(segmentDataManager.isPartitionMetadataInitialized());
    assertEquals(segmentDataManager.getSegment().getSegmentMetadata().getCrc(), zkMetadata.getCrc());
  }

  @Test
  public void testReloadSegmentAcquiresSegmentLockBeforeSemaphore()
      throws Exception {
    TestSegmentReloadSemaphore reloadSemaphore = new TestSegmentReloadSemaphore(1);
    BaseTableDataManager tableDataManager = createTableManager(reloadSemaphore);

    Lock segmentLock = tableDataManager.getSegmentLock(SEGMENT_NAME);
    segmentLock.lock();
    ExecutorService executor = Executors.newCachedThreadPool();
    Thread reloadThread = new Thread(() -> {
      try {
        tableDataManager.reloadSegment(SEGMENT_NAME, new IndexLoadingConfig(), mock(SegmentZKMetadata.class),
            mock(SegmentMetadata.class), false, false);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }, "test-reload-thread");

    try {
      reloadThread.start();
      TestUtils.waitForCondition(aVoid -> ((ReentrantLock) segmentLock).hasQueuedThread(reloadThread), 10, 5000,
          "Reload thread did not wait on segment lock");

      // Verify lock acquisition ordering:
      // In refresh (doReplaceSegment), segmentLock is acquired first, then the reload semaphore.
      // To avoid AB-BA deadlock between refresh and reload on the same segment, reloadSegment must also acquire
      // segmentLock before acquiring the reload semaphore.
      // Under unpatched code (the bug), reloadSegment acquires the semaphore before waiting on segmentLock,
      // exhausting permits (availablePermits == 0) and deadlocking any concurrent refresh.
      // Under patched code, reloadSegment blocks on segmentLock first, leaving the semaphore available (1 permit).
      assertEquals(reloadSemaphore.availablePermits(), 1,
          "Reload thread must not acquire the reload semaphore before acquiring segment lock");

      // Verify that another operation (simulating refresh holding segmentLock) can acquire the semaphore
      // without deadlocking.
      Future<Boolean> refreshSemaphoreAcquire = executor.submit(() -> {
        reloadSemaphore.acquire(SEGMENT_NAME, tableDataManager.getLogger());
        reloadSemaphore.release();
        return true;
      });
      assertTrue(refreshSemaphoreAcquire.get(2, TimeUnit.SECONDS),
          "Thread holding segment lock must be able to acquire reload semaphore without deadlocking");
    } finally {
      segmentLock.unlock();
      reloadThread.join(5000);
      executor.shutdownNow();
    }
  }

  @Test
  public void testReloadSegmentInterruptedDuringSemaphoreAcquire()
      throws Exception {
    TestSegmentReloadSemaphore reloadSemaphore = new TestSegmentReloadSemaphore(1);
    BaseTableDataManager tableDataManager = createTableManager(reloadSemaphore);
    // Pre-capture segmentLock to keep strong reference and prevent weak-value GC eviction (Issue #19611).
    Lock segmentLock = tableDataManager.getSegmentLock(SEGMENT_NAME);

    // Acquire the only permit so that reloadSegment blocks when attempting to acquire the semaphore.
    reloadSemaphore.acquire("otherSegment", tableDataManager.getLogger());
    assertEquals(reloadSemaphore.availablePermits(), 0);

    AtomicBoolean caughtInterruptedException = new AtomicBoolean(false);
    Thread reloadThread = new Thread(() -> {
      try {
        tableDataManager.reloadSegment(SEGMENT_NAME, new IndexLoadingConfig(), mock(SegmentZKMetadata.class),
            mock(SegmentMetadata.class), false, false);
      } catch (InterruptedException e) {
        caughtInterruptedException.set(true);
      } catch (Exception e) {
        if (e.getCause() instanceof InterruptedException) {
          caughtInterruptedException.set(true);
        }
      }
    }, "test-reload-interrupted-thread");

    try {
      reloadThread.start();
      // Wait until reloadThread is blocked waiting to acquire the semaphore.
      TestUtils.waitForCondition(
          aVoid -> reloadThread.getState() == Thread.State.WAITING && reloadSemaphore.isAcquireAttempted(), 10, 5000,
          "Reload thread did not wait on reload semaphore");

      // Interrupt reloadThread while it is waiting in acquire()
      reloadThread.interrupt();
      reloadThread.join(5000);
      assertTrue(caughtInterruptedException.get(), "Reload thread should have caught InterruptedException");

      // Verify exception safety:
      // 1. segmentLock must NOT be leaked (must be unlocked)
      assertFalse(((ReentrantLock) segmentLock).isLocked(), "Segment lock must be released when interrupted");
      assertTrue(segmentLock.tryLock(), "Segment lock should be acquirable after thread was interrupted");
      segmentLock.unlock();

      // 2. No semaphore permit must be leaked: release the permit held by the test, and verify 1 permit remains
      reloadSemaphore.release();
      assertEquals(reloadSemaphore.availablePermits(), 1, "Semaphore permit count must remain balanced");
    } finally {
      if (reloadThread.isAlive()) {
        reloadThread.interrupt();
        reloadThread.join(5000);
      }
      if (reloadSemaphore.availablePermits() == 0) {
        reloadSemaphore.release();
      }
    }
  }

  @Test
  public void testBatchReloadRecordsFailureAndContinuesOtherSegments()
      throws Exception {
    BaseTableDataManager tableDataManager = spy(createTableManager());
    SegmentDataManager failingSegment = mock(SegmentDataManager.class);
    SegmentDataManager successfulSegment = mock(SegmentDataManager.class);
    when(failingSegment.getSegmentName()).thenReturn("failedSegment");
    when(successfulSegment.getSegmentName()).thenReturn("successfulSegment");
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA);
    IOException failure = new IOException("reload failed");
    doThrow(failure).when(tableDataManager).reloadSegment(failingSegment, indexLoadingConfig, false, false);
    doAnswer(invocation -> null).when(tableDataManager)
        .reloadSegment(successfulSegment, indexLoadingConfig, false, false);

    try {
      RuntimeException exception = expectThrows(RuntimeException.class, () -> tableDataManager.reloadSegments(
          List.of(failingSegment, successfulSegment), indexLoadingConfig, false, false, "reloadJob"));
      assertSame(exception.getCause(), failure);
      assertTrue(exception.getMessage().contains("1/2"), exception.getMessage());
      assertTrue(exception.getMessage().contains("failedSegment"), exception.getMessage());
      verify(tableDataManager).reloadSegment(successfulSegment, indexLoadingConfig, false, false);
      verify(tableDataManager._reloadJobStatusCache).recordFailure("reloadJob", "failedSegment", failure);
      verify(tableDataManager._reloadJobStatusCache, never()).recordFailure(eq("reloadJob"), eq("successfulSegment"),
          any());
    } finally {
      tableDataManager._segmentReloadExecutor.shutdownNow();
      assertTrue(tableDataManager._segmentReloadExecutor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testReloadOnlyIfNeededSkipsUpToDateSegment()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(getCRC(indexDir));

    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    tableDataManager.reloadSegments(List.of(SEGMENT_NAME), false, true, "job");
    assertSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    verify(tableDataManager, never()).reloadSegment(any(SegmentDataManager.class), any(IndexLoadingConfig.class),
        anyBoolean(), anyBoolean());
    verify(tableDataManager._reloadJobStatusCache).recordSkipped("job", List.of(SEGMENT_NAME));

    tableDataManager.reloadSegment(SEGMENT_NAME, false, true, "job2");
    assertSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    verify(tableDataManager._reloadJobStatusCache).recordSkipped("job2", List.of(SEGMENT_NAME));

    // Without onlyIfNeeded the same segment goes through the regular reload path. Use the single-segment API, which
    // reloads synchronously in every implementation (batch reloads may complete asynchronously in subclasses).
    tableDataManager.reloadSegment(SEGMENT_NAME, false, false, "job3");
    assertNotSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
  }

  @Test
  public void testReloadOnlyIfNeededReloadsSegmentNeedingPreprocess()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(getCRC(indexDir));

    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN)).build();
    doAnswer(invocation -> new IndexLoadingConfig(tableConfig, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    // Single-segment API so the reload has completed when it returns (see testReloadOnlyIfNeededSkipsUpToDateSegment)
    tableDataManager.reloadSegment(SEGMENT_NAME, false, true, "job");
    assertNotSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    verify(tableDataManager._reloadJobStatusCache, never()).recordSkipped(any(), any());
  }

  @Test
  public void testReloadForceDownloadTakesPrecedenceOverOnlyIfNeeded()
      throws Exception {
    // The segment is up to date, so onlyIfNeeded alone would skip it; forceDownload must still re-download it
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata =
        makeRawSegment(indexDir, new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION),
            false);

    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();

    tableDataManager.reloadSegment(SEGMENT_NAME, true, true, "job");
    assertNotSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    verify(tableDataManager._reloadJobStatusCache, never()).recordSkipped(any(), any());
  }

  @Test
  public void testIsReloadNeeded()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA);

    // Up to date
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    assertFalse(tableDataManager.isReloadNeeded(segmentDataManager, indexLoadingConfig));

    // CRC changed on a completed segment, so the reload path would download it
    zkMetadata.setCrc(crc + 1);
    assertTrue(tableDataManager.isReloadNeeded(segmentDataManager, indexLoadingConfig));

    // CRC changed but the segment is not completed yet, so the reload path would keep the local copy
    zkMetadata.setStatus(CommonConstants.Segment.Realtime.Status.IN_PROGRESS);
    assertFalse(tableDataManager.isReloadNeeded(segmentDataManager, indexLoadingConfig));

    // Target tier differs from the current one
    SegmentZKMetadata tierZkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    tierZkMetadata.setCrc(crc);
    tierZkMetadata.setTier(TIER_NAME);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, tierZkMetadata);
    assertTrue(tableDataManager.isReloadNeeded(segmentDataManager,
        createTierIndexLoadingConfig(TIER_TABLE_CONFIG)));

    // Consuming segments are never reloaded in this mode, and unknown segment types always are
    assertFalse(tableDataManager.isReloadNeeded(mock(RealtimeSegmentDataManager.class), indexLoadingConfig));
    assertTrue(tableDataManager.isReloadNeeded(createImmutableSegmentDataManager(SEGMENT_NAME, crc),
        indexLoadingConfig));
  }

  @Test
  public void testIsReloadNeededForEmptySegment()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 0);
    long crc = getCRC(indexDir);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    ImmutableSegmentDataManager segmentDataManager = loadSegmentDataManager(indexDir);
    assertTrue(segmentDataManager.getSegment() instanceof EmptyIndexSegment);
    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);

    // A new index does not apply to an empty segment, so a reload would not change it
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN)).build();
    assertFalse(tableDataManager.isReloadNeeded(segmentDataManager, new IndexLoadingConfig(tableConfig, SCHEMA)));

    // A changed CRC still needs a download
    zkMetadata.setCrc(crc + 1);
    assertTrue(tableDataManager.isReloadNeeded(segmentDataManager, new IndexLoadingConfig(tableConfig, SCHEMA)));
  }

  @Test
  public void testNeedReloadSegmentsUsesReloadCheck()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager.registerSegment(SEGMENT_NAME, loadSegmentDataManager(indexDir));
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    zkMetadata.setCrc(crc);
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)).when(tableDataManager)
        .fetchIndexLoadingConfig();
    assertFalse(tableDataManager.needReloadSegments());

    // A CRC change is reported, which the preprocessing-only check used to miss
    zkMetadata.setCrc(crc + 1);
    assertTrue(tableDataManager.needReloadSegments());

    // A segment whose check fails is reported as needing reload
    zkMetadata.setCrc(crc);
    assertFalse(tableDataManager.needReloadSegments());
    doThrow(new RuntimeException("injected")).when(tableDataManager).isReloadNeeded(any(), any());
    assertTrue(tableDataManager.needReloadSegments());
  }

  @Test
  public void testSelectSegmentsNeedingReloadKeepsSegmentsThatCannotBeChecked()
      throws Exception {
    BaseTableDataManager tableDataManager = spy(createTableManager());
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA);

    SegmentDataManager failingCheck = mock(SegmentDataManager.class);
    when(failingCheck.getSegmentName()).thenReturn("failingCheck");
    when(failingCheck.increaseReferenceCount()).thenReturn(true);
    doThrow(new RuntimeException("injected")).when(tableDataManager).isReloadNeeded(eq(failingCheck), any());

    SegmentDataManager destroyed = mock(SegmentDataManager.class);
    when(destroyed.getSegmentName()).thenReturn("destroyed");
    when(destroyed.increaseReferenceCount()).thenReturn(false);

    SegmentDataManager upToDate = mock(SegmentDataManager.class);
    when(upToDate.getSegmentName()).thenReturn("upToDate");
    when(upToDate.increaseReferenceCount()).thenReturn(true);
    doReturn(false).when(tableDataManager).isReloadNeeded(eq(upToDate), any());

    List<SegmentDataManager> selected = tableDataManager.selectSegmentsNeedingReload(
        List.of(failingCheck, destroyed, upToDate), indexLoadingConfig, "job");
    assertEquals(selected, List.of(failingCheck, destroyed));
    verify(tableDataManager, never()).isReloadNeeded(eq(destroyed), any());
    verify(tableDataManager._reloadJobStatusCache).recordSkipped("job", List.of("upToDate"));
  }

  @Test
  public void testReplaceSegmentNewData()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 0);

    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(dataDir.exists());
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());
    assertTrue(dataDir.exists());
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testReplaceSegmentNewDataNewTier()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setTier(TIER_NAME);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 0);

    // No dataDir for coolTier, thus stay on default tier.
    BaseTableDataManager tableDataManager = createTableManager();
    File defaultDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(defaultDataDir.exists());
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata,
        createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG));
    assertTrue(defaultDataDir.exists());
    assertEquals(new SegmentMetadataImpl(defaultDataDir).getTotalDocs(), 5);

    // Configured dataDir for coolTier, thus move to new dir.
    tableDataManager = createTableManager();
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata,
        createTierIndexLoadingConfig(TIER_TABLE_CONFIG));
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertTrue(tierDataDir.exists());
    assertFalse(defaultDataDir.exists());
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(tierDataDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertEquals(segmentMetadata.getIndexDir(), tierDataDir);
  }

  @Test
  public void testReplaceSegmentNoop()
      throws Exception {
    String segmentName = "seg01";
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(segmentName);
    when(zkMetadata.getCrc()).thenReturn(1024L);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(segmentName, 1024L);

    BaseTableDataManager tableDataManager = createTableManager();
    assertFalse(tableDataManager.getSegmentDataDir(segmentName).exists());
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());
    // As CRC is same, the index dir is left as is, so not get created by the test.
    assertFalse(tableDataManager.getSegmentDataDir(segmentName).exists());
  }

  @Test
  public void testReplaceSegmentSkippedWhenCrcCheckDisabled()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    InstanceDataManagerConfig instanceDataManagerConfig = createDefaultInstanceDataManagerConfig();
    when(instanceDataManagerConfig.shouldCheckCRCOnSegmentLoad()).thenReturn(false);

    BaseTableDataManager tableDataManager = createTableManager(instanceDataManagerConfig);
    File indexDir = createSegment(SegmentVersion.v3, 3);
    tableDataManager.addNewOnlineSegment(zkMetadata, new IndexLoadingConfig());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 3);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 0);
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());
    // CRC check disabled: local copy is kept even though CRCs differ.
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 3);
  }

  @Test
  public void testReplaceSegmentNewDataWithAsyncSegmentRefresh()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 0);

    BaseTableDataManager tableDataManager = spy(createTableManagerWithAsyncSegmentRefreshEnabled());
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(dataDir.exists());

    // Add the segment to the manager's internal map so replaceSegment can find it
    tableDataManager._segmentDataManagerMap.put(SEGMENT_NAME, segmentDataManager);

    // Mock the methods that will be called during segment replacement
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    // Use CountDownLatch to wait for async execution
    CountDownLatch latch = new CountDownLatch(1);

    // Mock replaceSegmentIfCrcMismatch which is called by doReplaceSegment
    doAnswer(invocation -> {
      // Call the original replaceSegmentIfCrcMismatch method
      invocation.callRealMethod();
      latch.countDown();
      return null;
    }).when(tableDataManager).replaceSegmentIfCrcMismatch(
        any(SegmentDataManager.class), any(SegmentZKMetadata.class), any(IndexLoadingConfig.class));

    // Call replaceSegment which will execute asynchronously
    tableDataManager.replaceSegment(SEGMENT_NAME);

    // Wait for async execution to complete
    assertTrue(latch.await(10, TimeUnit.SECONDS), "Segment replacement should complete");
    assertTrue(dataDir.exists());
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testReplaceSegmentNewDataNewTierWithAsyncSegmentRefresh()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setTier(TIER_NAME);

    // Mock the case where segment is loaded but its CRC is different from
    // the one in zk, thus raw segment is downloaded and loaded.
    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 0);

    // No dataDir for coolTier, thus stay on default tier.
    BaseTableDataManager tableDataManager = spy(createTableManagerWithAsyncSegmentRefreshEnabled());
    File defaultDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(defaultDataDir.exists());

    // Add the segment to the manager's internal map so replaceSegment can find it
    tableDataManager._segmentDataManagerMap.put(SEGMENT_NAME, segmentDataManager);

    // Mock the methods that will be called during segment replacement
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();

    // Use CountDownLatch to wait for async execution
    CountDownLatch latch = new CountDownLatch(1);
    doAnswer(invocation -> {
      // Call the original method
      invocation.callRealMethod();
      latch.countDown();
      return null;
    }).when(tableDataManager).replaceSegmentIfCrcMismatch(
        any(SegmentDataManager.class), any(SegmentZKMetadata.class), any(IndexLoadingConfig.class));

    // Call replaceSegment which will execute asynchronously
    tableDataManager.replaceSegment(SEGMENT_NAME);

    // Wait for async execution to complete
    assertTrue(latch.await(10, TimeUnit.SECONDS), "Segment replacement should complete");
    assertTrue(defaultDataDir.exists());
    assertEquals(new SegmentMetadataImpl(defaultDataDir).getTotalDocs(), 5);

    // Configured dataDir for coolTier, thus move to new dir.
    tableDataManager = spy(createTableManagerWithAsyncSegmentRefreshEnabled());

    // Add the segment to the manager's internal map
    tableDataManager._segmentDataManagerMap.put(SEGMENT_NAME, segmentDataManager);

    // Mock the methods for the second part of the test
    seedZKMetadata(tableDataManager, SEGMENT_NAME, zkMetadata);
    doAnswer(invocation -> createTierIndexLoadingConfig(TIER_TABLE_CONFIG))
        .when(tableDataManager).fetchIndexLoadingConfig();

    CountDownLatch latch2 = new CountDownLatch(1);
    doAnswer(invocation -> {
      // Call the original method
      invocation.callRealMethod();
      latch2.countDown();
      return null;
    }).when(tableDataManager).replaceSegmentIfCrcMismatch(
        any(SegmentDataManager.class), any(SegmentZKMetadata.class), any(IndexLoadingConfig.class));

    // Call replaceSegment which will execute asynchronously
    tableDataManager.replaceSegment(SEGMENT_NAME);

    // Wait for async execution to complete
    assertTrue(latch2.await(10, TimeUnit.SECONDS), "Second segment replacement should complete");

    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertTrue(tierDataDir.exists());
    assertFalse(defaultDataDir.exists());
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(tierDataDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertEquals(segmentMetadata.getIndexDir(), tierDataDir);
  }

  @Test
  public void testReplaceSegmentNoopWithAsyncSegmentRefresh()
      throws Exception {
    String segmentName = "seg01";
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(segmentName);
    when(zkMetadata.getCrc()).thenReturn(1024L);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(segmentName, 1024L);

    BaseTableDataManager tableDataManager = spy(createTableManagerWithAsyncSegmentRefreshEnabled());
    assertFalse(tableDataManager.getSegmentDataDir(segmentName).exists());

    // Add the segment to the manager's internal map so replaceSegment can find it
    tableDataManager._segmentDataManagerMap.put(segmentName, segmentDataManager);

    // Mock the methods that will be called during segment replacement
    seedZKMetadata(tableDataManager, segmentName, zkMetadata);
    doAnswer(invocation -> new IndexLoadingConfig()).when(tableDataManager).fetchIndexLoadingConfig();

    // Use CountDownLatch to wait for async execution
    CountDownLatch latch = new CountDownLatch(1);
    doAnswer(invocation -> {
      // Call the original method - this should be a no-op since CRCs match
      invocation.callRealMethod();
      latch.countDown();
      return null;
    }).when(tableDataManager).replaceSegmentIfCrcMismatch(
        any(SegmentDataManager.class), any(SegmentZKMetadata.class), any(IndexLoadingConfig.class));

    // Call replaceSegment which will execute asynchronously
    tableDataManager.replaceSegment(segmentName);

    // Wait for async execution to complete
    assertTrue(latch.await(10, TimeUnit.SECONDS), "Segment replacement should complete");

    // As CRC is same, the index dir is left as is, so not get created by the test.
    assertFalse(tableDataManager.getSegmentDataDir(segmentName).exists());
  }

  @Test
  public void testAddNewSegmentUseLocalCopy()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);
    File invalidArchive = new File(TEMP_DIR, "invalid.tar.gz");
    FileUtils.writeStringToFile(invalidArchive, "invalid archive", StandardCharsets.UTF_8);
    when(zkMetadata.getDownloadUrl()).thenReturn(invalidArchive.toURI().toString());

    BaseTableDataManager tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, new IndexLoadingConfig());
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);

    FileUtils.deleteQuietly(indexDir);
    // The missing local copy forces a download, which fails when the staged archive is unpacked.
    assertThrows(IOException.class, () -> tableDataManager.addNewOnlineSegment(zkMetadata, new IndexLoadingConfig()));
  }

  @Test
  public void testAddSegmentUseLocalCopyNewTier()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);
    when(zkMetadata.getDownloadUrl()).thenReturn("file://somewhere");
    when(zkMetadata.getTier()).thenReturn(TIER_NAME);

    // No dataDir for coolTier, thus stay on default tier.
    BaseTableDataManager tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(DEFAULT_TABLE_CONFIG));
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);

    // Configured dataDir for coolTier, thus move to new dir.
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertFalse(tierDataDir.exists());
    // Move segDir to new tier to see if addNewOnlineSegment() can load segDir from new tier directly.
    FileUtils.moveDirectory(indexDir, tierDataDir);
    tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(TIER_TABLE_CONFIG));
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
  }

  @Test
  public void testAddSegmentUseBackupCopy()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    BaseTableDataManager tableDataManager = createTableManager();
    File backupDir =
        tableDataManager.getSegmentDataDir(SEGMENT_NAME + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    assertTrue(indexDir.renameTo(backupDir));

    assertFalse(indexDir.exists());
    tableDataManager.addNewOnlineSegment(zkMetadata, new IndexLoadingConfig());
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
  }

  @Test
  public void testAddSegmentStaleBackupCopy()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);

    // Create a local segment with fewer rows, making its CRC different from the raw segment.
    // So that the raw segment is downloaded and loaded in the end.
    BaseTableDataManager tableDataManager = createTableManager();
    File indexDir = createSegment(SegmentVersion.v3, 3);
    File backupDir =
        tableDataManager.getSegmentDataDir(SEGMENT_NAME + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
    assertTrue(indexDir.renameTo(backupDir));

    assertFalse(indexDir.exists());
    tableDataManager.addNewOnlineSegment(zkMetadata, new IndexLoadingConfig());
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
  }

  @Test
  public void testAddSegmentUpConvertVersion()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v1, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    // Require to use v3 format.
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig();
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertEquals(segmentMetadata.getVersion(), SegmentVersion.v3);
  }

  @Test
  public void testAddSegmentDownConvertVersion()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    // Require to use v1 format.
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig();
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v1);

    BaseTableDataManager tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    // The existing segment preprocessing logic doesn't down convert segment format.
    SegmentMetadata segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertEquals(segmentMetadata.getVersion(), SegmentVersion.v3);
  }

  @Test
  public void testAddSegmentAddIndex()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertFalse(hasInvertedIndex(indexDir, LONG_COLUMN));

    // Make local and remote CRC same to skip downloading raw segment.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    // Require to add indices.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = createTableManager();
    tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    assertEquals(tableDataManager.getSegmentDataDir(SEGMENT_NAME), indexDir);
    assertTrue(indexDir.exists());
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    assertEquals(segmentMetadata.getTotalDocs(), 5);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertTrue(hasInvertedIndex(indexDir, LONG_COLUMN));
  }

  @Test
  public void testAddSegmentAddIndexSyncsReprocessedSegment()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = createTableManager();
    File stagingDir = getStagingDir(indexDir);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
      // A copy of the existing segment was reprocessed, so the copy is synced before it replaces the segment, and the
      // replacement is synced in the parent directory.
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(stagingDir));
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(indexDir.getParentFile()));
    }
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertFalse(stagingDir.exists());
    assertFalse(getBackupDir(indexDir).exists());
  }

  @Test
  public void testAddSegmentMovedToNewTierSyncsBeforeMoving()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    // Make local and remote CRC same so the local copy is used, and assign the segment to a tier with its own dataDir.
    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);
    when(zkMetadata.getDownloadUrl()).thenReturn("file://somewhere");
    when(zkMetadata.getTier()).thenReturn(TIER_NAME);

    BaseTableDataManager tableDataManager = createTableManager();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertFalse(tierDataDir.exists());
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      // The move to the tier deletes the original, so the segment is synced before it is moved (in place, as the
      // tier is on the same filesystem here), and its entry on the tier is synced after the move.
      boolean[] synced = new boolean[1];
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(indexDir))
          .thenAnswer(invocation -> {
            assertFalse(tierDataDir.exists(), "Segment must be synced before it is moved");
            synced[0] = true;
            return invocation.callRealMethod();
          });
      tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(TIER_TABLE_CONFIG));
      assertTrue(synced[0]);
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(tierDataDir.getParentFile()));
    }
    assertFalse(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
  }

  /// The local segment may hold server-local state that the deep-store copy lacks, such as the upsert validDocIds
  /// snapshot. So a failure to sync its reprocessed copy fails the load instead of replacing it with a download, and
  /// leaves it as it was, so that a retry reprocesses and syncs it again.
  @Test
  public void testAddSegmentAddIndexSyncFailureKeepsLocalCopy()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);
    File snapshotFile = new File(SegmentDirectoryPaths.findSegmentDirectory(indexDir),
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    FileUtils.writeStringToFile(snapshotFile, "server-local", StandardCharsets.UTF_8);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = createTableManager();
    File stagingDir = getStagingDir(indexDir);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(stagingDir))
          .thenThrow(new IOException("sync failed"));
      // The load fails with the sync failure: the segment is not downloaded.
      UncheckedIOException e = expectThrows(UncheckedIOException.class,
          () -> tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig));
      assertEquals(e.getCause().getMessage(), "sync failed");
    }
    assertEquals(tableDataManager.getNumSegments(), 0);
    // The local segment is as it was: not reprocessed, and still holding its server-local file.
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
    assertFalse(stagingDir.exists());
    assertFalse(getBackupDir(indexDir).exists());

    // A retry reprocesses and syncs it again.
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(stagingDir));
    }
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
  }

  /// The local segment is reprocessed in a copy, so a failure to make the copy leaves the local segment as it was.
  /// It may hold server-local state that the deep-store copy lacks, such as the upsert validDocIds snapshot, so the
  /// load fails instead of replacing it with a download, and a retry reprocesses it.
  @Test
  public void testAddSegmentAddIndexCopyFailureKeepsLocalCopy()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    // The deep-store copy, without the server-local snapshot, which a fallback download would replace the segment with.
    SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
    File snapshotFile = writeValidDocIdsSnapshot(indexDir);

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    BaseTableDataManager tableDataManager = createTableManager();
    File stagingDir = getStagingDir(indexDir);
    try (MockedStatic<FileUtils> fileUtils = mockStatic(FileUtils.class, CALLS_REAL_METHODS)) {
      // The copy fails part way through, leaving a partial copy.
      fileUtils.when(() -> FileUtils.copyDirectory(eq(indexDir), eq(stagingDir), any(FileFilter.class)))
          .thenAnswer(invocation -> {
            invocation.callRealMethod();
            throw new IOException("copy failed");
          });
      RuntimeException e = expectThrows(RuntimeException.class,
          () -> tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig));
      assertEquals(ExceptionUtils.getRootCause(e).getMessage(), "copy failed");
    }
    // The segment is not downloaded: the local segment is as it was, still holding its server-local file.
    assertEquals(tableDataManager.getNumSegments(), 0);
    assertFalse(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
    assertFalse(stagingDir.exists());

    // A retry reprocesses it.
    tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
  }

  /// The segment may hold server-local state that the deep-store copy lacks, such as the upsert validDocIds snapshot.
  /// So a failure to sync it when moving it to its tier fails the load instead of replacing it with a download.
  @Test
  public void testAddSegmentMovedToNewTierSyncFailureFailsLoad()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);
    when(zkMetadata.getDownloadUrl()).thenReturn("file://somewhere");
    when(zkMetadata.getTier()).thenReturn(TIER_NAME);

    BaseTableDataManager tableDataManager = createTableManager();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(indexDir))
          .thenThrow(new IOException("sync failed"));
      UncheckedIOException e = expectThrows(UncheckedIOException.class,
          () -> tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(TIER_TABLE_CONFIG)));
      assertTrue(e.getCause() instanceof SegmentTierMoveException);
      assertTrue(e.getCause().getCause() instanceof SyncFailedException);
    }
    assertEquals(tableDataManager.getNumSegments(), 0);
    // The segment is left where it was, not moved.
    assertEquals(new SegmentMetadataImpl(indexDir).getTotalDocs(), 5);
    assertFalse(tierDataDir.exists());
  }

  /// Like a sync failure, a failure to copy the segment to its tier, e.g. because the tier ran out of space, fails the
  /// load instead of replacing the segment, and its server-local state, with a download.
  @Test
  public void testAddSegmentMovedToNewTierCopyFailureFailsLoad()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    // The deep-store copy, without the server-local snapshot, which a fallback download would replace the segment with.
    SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), false);
    zkMetadata.setTier(TIER_NAME);
    File snapshotFile = writeValidDocIdsSnapshot(indexDir);

    BaseTableDataManager tableDataManager = createTableManager();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.moveDirectoryDurably(eq(indexDir), any(File.class),
          eq(true)))
          .thenThrow(new IOException("copy failed"));
      UncheckedIOException e = expectThrows(UncheckedIOException.class,
          () -> tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(TIER_TABLE_CONFIG)));
      assertTrue(e.getCause() instanceof SegmentTierMoveException);
      assertEquals(e.getCause().getCause().getMessage(), "copy failed");
    }
    // The segment is not downloaded: it is left where it was, still holding its server-local file.
    assertEquals(tableDataManager.getNumSegments(), 0);
    assertEquals(FileUtils.readFileToString(snapshotFile, StandardCharsets.UTF_8), "server-local");
    assertFalse(tierDataDir.exists());
  }

  /// On a server newly assigned a segment on another tier, the segment has a local copy on neither tier, so there is
  /// nothing to move to the tier: the segment is downloaded and loaded on the tier.
  @Test
  public void testAddNewSegmentOnNewTierWithoutLocalCopyDownloadsSegment()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    SegmentZKMetadata zkMetadata = makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), true);
    zkMetadata.setTier(TIER_NAME);

    BaseTableDataManager tableDataManager = createTableManager();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    assertFalse(indexDir.exists());
    assertFalse(tierDataDir.exists());
    tableDataManager.addNewOnlineSegment(zkMetadata, createTierIndexLoadingConfig(TIER_TABLE_CONFIG));

    assertEquals(tableDataManager.getNumSegments(), 1);
    ImmutableSegment segment = (ImmutableSegment) tableDataManager.getSegmentDataManager(SEGMENT_NAME).getSegment();
    assertEquals(segment.getTier(), TIER_NAME);
    assertEquals(segment.getSegmentMetadata().getIndexDir(), tierDataDir);
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
    assertFalse(indexDir.exists());
  }

  @Test
  public void testDownloadSegmentSyncsMovedSegment()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    BaseTableDataManager tableDataManager = createTableManager();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      // Every caller of downloadSegment (download and load, reload, realtime replace) gets a durable segment: it is
      // synced before it is moved to the segment's directory, whose entry is synced after the move.
      File indexDir = tableDataManager.downloadSegment(zkMetadata);
      fileUtils.verify(
          () -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(argThat(isDownloadedCopy(indexDir))));
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(indexDir.getParentFile()));
    }
  }

  @Test
  public void testDownloadAndLoadSegmentSyncsBeforeRegistering()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      // The downloaded segment must be durable before it is registered and served.
      boolean[] synced = new boolean[1];
      ArgumentMatcher<File> downloadedCopy = isDownloadedCopy(dataDir);
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(argThat(downloadedCopy)))
          .thenAnswer(invocation -> {
            assertEquals(tableDataManager.getNumSegments(), 0, "Segment must not be registered before it is synced");
            assertFalse(dataDir.exists(), "Segment must be synced before it is moved to its directory");
            synced[0] = true;
            return invocation.callRealMethod();
          });
      tableDataManager.downloadAndLoadSegment(zkMetadata, new IndexLoadingConfig());
      assertTrue(synced[0], "Downloaded segment directory must be synced");
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(dataDir.getParentFile()));
    }
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testDownloadAndLoadSegmentSyncFailureKeepsSegmentDirectory()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    // What the segment's directory held before the download, e.g. a local copy that could not be used.
    File existingFile = new File(dataDir, "existing");
    FileUtils.touch(existingFile);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      ArgumentMatcher<File> downloadedCopy = isDownloadedCopy(dataDir);
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(argThat(downloadedCopy)))
          .thenThrow(new IOException("sync failed"));
      SyncFailedException e = expectThrows(SyncFailedException.class,
          () -> tableDataManager.downloadAndLoadSegment(zkMetadata, new IndexLoadingConfig()));
      assertEquals(e.getCause().getMessage(), "sync failed");
    }
    // The download that failed to sync is not served, and does not replace the segment's directory.
    assertEquals(tableDataManager.getNumSegments(), 0);
    assertTrue(existingFile.exists());
  }

  /// A downloaded segment that needs reprocessing is reprocessed where it was downloaded, and synced with the download
  /// before it is moved to its directory. It is not rewritten in its directory, where a failure or crash part way
  /// through would leave an unsynced segment that a later load serves as it is.
  @Test
  public void testDownloadAndLoadSegmentReprocessesBeforeMove()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    IndexLoadingConfig indexLoadingConfig = createInvertedIndexLoadingConfig();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      boolean[] synced = new boolean[1];
      ArgumentMatcher<File> downloadedCopy = isDownloadedCopy(dataDir);
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(argThat(downloadedCopy)))
          .thenAnswer(invocation -> {
            File copy = invocation.getArgument(0);
            assertTrue(hasInvertedIndex(copy, STRING_COLUMN), "The download must be reprocessed before it is synced");
            assertFalse(dataDir.exists(), "The download must be synced before it is moved to its directory");
            synced[0] = true;
            return invocation.callRealMethod();
          });
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(dataDir))
          .thenThrow(new AssertionError("The segment must not be rewritten in its directory"));
      tableDataManager.downloadAndLoadSegment(zkMetadata, indexLoadingConfig);
      assertTrue(synced[0], "Downloaded segment directory must be synced");
    }
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(dataDir, STRING_COLUMN));
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  /// If the reprocessed segment cannot be synced, it never reaches the segment's directory, even when it cannot be
  /// deleted either. So a later load finds no unsynced segment there to serve as it is, as it would one that needs no
  /// more reprocessing and whose CRC still matches.
  @Test
  public void testDownloadAndLoadSegmentReprocessSyncAndDeleteFailureNeverServesSegment()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    IndexLoadingConfig indexLoadingConfig = createInvertedIndexLoadingConfig();

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS);
        MockedStatic<FileUtils> commonsFileUtils = mockStatic(FileUtils.class, CALLS_REAL_METHODS)) {
      // Fail the sync of the reprocessed segment, wherever it is.
      fileUtils.when(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(
          argThat(dir -> isReprocessed(dir)))).thenThrow(new IOException("sync failed"));
      commonsFileUtils.when(() -> FileUtils.deleteQuietly(any(File.class))).thenReturn(false);
      IOException e = expectThrows(IOException.class,
          () -> tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig));
      assertEquals(ExceptionUtils.getRootCause(e).getMessage(), "sync failed");
    }
    assertEquals(tableDataManager.getNumSegments(), 0);
    assertFalse(dataDir.exists());

    // Once the sync succeeds, the segment is loaded with the new indices.
    tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(dataDir, STRING_COLUMN));
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  /// Whether `dir` holds a segment reprocessed by the config of [#createInvertedIndexLoadingConfig].
  private static boolean isReprocessed(File dir) {
    try {
      return dir != null && hasInvertedIndex(dir, STRING_COLUMN);
    } catch (IOException e) {
      return false;
    }
  }

  /// Requires inverted indices that a segment created by [#createRawSegment] lacks, so loading it reprocesses it.
  private static IndexLoadingConfig createInvertedIndexLoadingConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);
    return indexLoadingConfig;
  }

  @Test
  public void testAddSegmentAddIndexSkipsSyncWhenDisabled()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);

    InstanceDataManagerConfig instanceConfig = createDefaultInstanceDataManagerConfig();
    when(instanceConfig.shouldSyncSegmentOnLoad()).thenReturn(false);
    BaseTableDataManager tableDataManager = createTableManager(instanceConfig);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(instanceConfig, tableConfig, SCHEMA);
    indexLoadingConfig.setSegmentVersion(SegmentVersion.v3);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
      // Turned off in the server config: the reprocessed segment is not synced.
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(any(File.class)),
          never());
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(any(File.class)), never());
    }
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(indexDir, STRING_COLUMN));
  }

  @Test
  public void testDownloadAndLoadSegmentSkipsSyncWhenDisabled()
      throws Exception {
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    InstanceDataManagerConfig instanceConfig = createDefaultInstanceDataManagerConfig();
    when(instanceConfig.shouldSyncSegmentOnLoad()).thenReturn(false);
    BaseTableDataManager tableDataManager = createTableManager(instanceConfig);
    // Require to add indices, so the downloaded segment is also reprocessed while it is loaded.
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of(STRING_COLUMN, LONG_COLUMN)).build();
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(instanceConfig, tableConfig, SCHEMA);

    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.downloadAndLoadSegment(zkMetadata, indexLoadingConfig);
      // Turned off in the server config: neither the download nor the reprocess is synced.
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(any(File.class)),
          never());
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectory(any(File.class)), never());
    }
    assertEquals(tableDataManager.getNumSegments(), 1);
    assertTrue(hasInvertedIndex(tableDataManager.getSegmentDataDir(SEGMENT_NAME), STRING_COLUMN));
  }

  @Test
  public void testAddSegmentMovedToNewTierSkipsSyncWhenDisabled()
      throws Exception {
    File indexDir = createSegment(SegmentVersion.v3, 5);
    long crc = getCRC(indexDir);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getCrc()).thenReturn(crc);
    when(zkMetadata.getDownloadUrl()).thenReturn("file://somewhere");
    when(zkMetadata.getTier()).thenReturn(TIER_NAME);

    BaseTableDataManager tableDataManager = createTableManager();
    File tierDataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME, TIER_NAME, TIER_TABLE_CONFIG);
    IndexLoadingConfig indexLoadingConfig = createTierIndexLoadingConfig(TIER_TABLE_CONFIG);
    when(indexLoadingConfig.getInstanceDataManagerConfig().shouldSyncSegmentOnLoad()).thenReturn(false);
    try (MockedStatic<org.apache.pinot.common.utils.FileUtils> fileUtils =
        mockStatic(org.apache.pinot.common.utils.FileUtils.class, CALLS_REAL_METHODS)) {
      tableDataManager.addNewOnlineSegment(zkMetadata, indexLoadingConfig);
      // Turned off in the server config: the moved copy is not synced.
      fileUtils.verify(() -> org.apache.pinot.common.utils.FileUtils.syncDirectoryRecursively(any(File.class)),
          never());
    }
    assertFalse(indexDir.exists());
    assertEquals(new SegmentMetadataImpl(tierDataDir).getTotalDocs(), 5);
  }

  @Test
  public void testDownloadAndDecrypt()
      throws Exception {
    File tempDir = new File(TEMP_DIR, "testDownloadAndDecrypt");
    String fileName = "tmp.txt";
    FileUtils.write(new File(tempDir, fileName), "this is from somewhere remote");
    String tarFileName = SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION;
    File tempTarFile = new File(TEMP_DIR, tarFileName);
    TarCompressionUtils.createCompressedTarFile(tempDir, tempTarFile);

    SegmentZKMetadata zkMetadata = mock(SegmentZKMetadata.class);
    when(zkMetadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(zkMetadata.getDownloadUrl()).thenReturn("file://" + tempTarFile.getAbsolutePath());

    BaseTableDataManager tableDataManager = createTableManager();
    File indexDir = tableDataManager.downloadSegment(zkMetadata);
    assertEquals(FileUtils.readFileToString(new File(indexDir, fileName)), "this is from somewhere remote");

    FileUtils.deleteDirectory(indexDir);
    when(zkMetadata.getCrypterName()).thenReturn("fakePinotCrypter");
    indexDir = tableDataManager.downloadSegment(zkMetadata);
    assertEquals(FileUtils.readFileToString(new File(indexDir, fileName)), "this is from somewhere remote");

    FakePinotCrypter fakeCrypter = (FakePinotCrypter) PinotCrypterFactory.create("fakePinotCrypter");
    assertTrue(fakeCrypter._origFile.getAbsolutePath().endsWith(tarFileName + ".enc"));
    assertTrue(fakeCrypter._decFile.getAbsolutePath().endsWith(tarFileName));

    try {
      // Set maxRetry to 0 to cause retry failure immediately.
      Map<String, Object> properties = new HashMap<>();
      properties.put(BaseSegmentFetcher.RETRY_COUNT_CONFIG_KEY, 0);
      SegmentFetcherFactory.init(new PinotConfiguration(properties));
      tableDataManager.downloadSegment(zkMetadata);
      fail();
    } catch (AttemptsExceededException e) {
      assertEquals(e.getMessage(), "Operation failed after 0 attempts");
    }
  }

  @Test
  public void testStoredDownloadDenialUsesPeerFallback()
      throws Exception {
    SegmentZKMetadata metadata = mock(SegmentZKMetadata.class);
    when(metadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    File unconfiguredArchive = new File(TEMP_DIR, "unconfigured-segment.tar.gz");
    FileUtils.touch(unconfiguredArchive);
    when(metadata.getDownloadUrl()).thenReturn(unconfiguredArchive.toURI().toString());

    InstanceDataManagerConfig config = createDefaultInstanceDataManagerConfig();
    when(config.getSegmentDownloadAllowedSources()).thenReturn(List.of());
    BaseTableDataManager tableDataManager = spy(createTableManager(config));
    assertThrows(IllegalArgumentException.class, () -> tableDataManager.downloadSegment(metadata));
    tableDataManager._peerDownloadScheme = "http";
    File peerResult = new File(TEMP_DIR, "peer-result");
    doReturn(peerResult).when(tableDataManager).downloadSegmentFromPeers(metadata, null);

    assertEquals(tableDataManager.downloadSegment(metadata), peerResult);
    verify(tableDataManager).downloadSegmentFromPeers(metadata, null);
  }

  @Test
  public void testMissingStoredFileFallsBackToPeers()
      throws Exception {
    SegmentZKMetadata metadata = mock(SegmentZKMetadata.class);
    when(metadata.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(metadata.getDownloadUrl()).thenReturn(new File(TEMP_DIR, "missing.tar.gz").toURI().toString());
    BaseTableDataManager tableDataManager = spy(createTableManager());
    tableDataManager._peerDownloadScheme = "http";
    File peerResult = new File(TEMP_DIR, "peer-result");
    doReturn(peerResult).when(tableDataManager).downloadSegmentFromPeers(metadata, null);
    assertEquals(tableDataManager.downloadSegment(metadata), peerResult);
    verify(tableDataManager).downloadSegmentFromPeers(metadata, null);
  }

  @Test
  public void testUntarAndMoveSegment()
      throws IOException {
    BaseTableDataManager tableDataManager = createTableManager();
    File tempRootDir = tableDataManager.getTmpSegmentDataDir("test-untar-move");

    // All input and intermediate files are put in the tempRootDir.
    File tempTar = new File(tempRootDir, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION);
    File tempInputDir = new File(tempRootDir, "input");
    FileUtils.write(new File(tempInputDir, "tmp.txt"), "this is in segment dir");
    TarCompressionUtils.createCompressedTarFile(tempInputDir, tempTar);
    FileUtils.deleteQuietly(tempInputDir);

    // The destination is the segment directory at the same level of tempRootDir.
    File untarredFile = tableDataManager.untarAndMoveSegment(SEGMENT_NAME, tempTar, tempRootDir);
    assertEquals(untarredFile, tableDataManager.getSegmentDataDir(SEGMENT_NAME));
    assertEquals(FileUtils.readFileToString(new File(untarredFile, "tmp.txt")), "this is in segment dir");

    try {
      tableDataManager.untarAndMoveSegment(SEGMENT_NAME, new File(tempRootDir, "unknown.txt"), TEMP_DIR);
      fail();
    } catch (Exception e) {
      // expected.
    }
  }

  // Regression for the same-name table recreation race on the ONLINE path: after shutdown, a stale download must not
  // replace the segment data directory, which a recreated same-name table may already own.
  @Test
  public void testMoveSegmentRejectedAfterShutdown()
      throws IOException {
    BaseTableDataManager tableDataManager = createTableManager();
    File tempRootDir = tableDataManager.getTmpSegmentDataDir("test-move-after-shutdown");

    File tempTar = new File(tempRootDir, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION);
    File tempInputDir = new File(tempRootDir, "input");
    FileUtils.write(new File(tempInputDir, "tmp.txt"), "this is in segment dir", StandardCharsets.UTF_8);
    TarCompressionUtils.createCompressedTarFile(tempInputDir, tempTar);
    FileUtils.deleteQuietly(tempInputDir);

    File segmentDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    File marker = new File(segmentDir, "marker");
    FileUtils.write(marker, "recreated owner's data", StandardCharsets.UTF_8);

    tableDataManager.shutDown();
    expectThrows(IllegalStateException.class,
        () -> tableDataManager.untarAndMoveSegment(SEGMENT_NAME, tempTar, tempRootDir));
    assertEquals(FileUtils.readFileToString(marker, StandardCharsets.UTF_8), "recreated owner's data",
        "Stale download must not replace the segment data directory after shutdown");
  }

  @Test
  public void testReplaceSegmentIfCrcMismatchWhenFlagDisabledSegmentCrcMismatchShouldDownload()
      throws Exception {
    // When flag is disabled and segment CRCs don't match, should download
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setCrc(2048L); // Different from local
    zkMetadata.setDataCrc(99999L);
    zkMetadata.setUseDataCrc(false);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 1024L);
    SegmentMetadata segmentMetadata = segmentDataManager.getSegment().getSegmentMetadata();
    when(segmentMetadata.getDataCrc()).thenReturn(99999L);

    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(dataDir.exists());

    // Should download because segment CRCs don't match (ignores data CRC)
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());

    assertTrue(dataDir.exists());
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testReplaceSegmentIfCrcMismatchWhenFlagEnabledAndSegmentCrcMatchShouldNoDownload()
      throws Exception {
    // When flag is enabled and segment CRCs match, should not download
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    long segmentCrc = zkMetadata.getCrc();
    zkMetadata.setDataCrc(99999L);
    zkMetadata.setUseDataCrc(true);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, segmentCrc);
    SegmentMetadata segmentMetadata = segmentDataManager.getSegment().getSegmentMetadata();
    when(segmentMetadata.getDataCrc()).thenReturn(11111L);

    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);

    assertTrue(dataDir.mkdirs());

    // Should NOT download because segment CRCs match
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());
  }

  @Test
  public void testReplaceSegmentIfCrcMismatchWhenFlagEnabledAndSegmentCrcMismatchWithInvalidZkDataCrc()
      throws Exception {
    // When ZK data CRC is invalid (-1), should download if segment CRCs don't match
    SegmentZKMetadata zkMetadata = createRawSegment(SegmentVersion.v3, 5);
    zkMetadata.setCrc(2048L);
    zkMetadata.setDataCrc(-1L);
    zkMetadata.setUseDataCrc(true);

    ImmutableSegmentDataManager segmentDataManager = createImmutableSegmentDataManager(SEGMENT_NAME, 1024L);
    SegmentMetadata segmentMetadata = segmentDataManager.getSegment().getSegmentMetadata();
    when(segmentMetadata.getDataCrc()).thenReturn(99999L);

    BaseTableDataManager tableDataManager = createTableManager();
    File dataDir = tableDataManager.getSegmentDataDir(SEGMENT_NAME);
    assertFalse(dataDir.exists());

    // Should download because ZK data CRC is invalid
    tableDataManager.replaceSegmentIfCrcMismatch(segmentDataManager, zkMetadata, new IndexLoadingConfig());

    assertTrue(dataDir.exists());
    assertEquals(new SegmentMetadataImpl(dataDir).getTotalDocs(), 5);
  }

  @Test
  public void testOnTableConfigOrSchemaRefreshRefreshesCachedConfig()
      throws Exception {
    BaseTableDataManager tableDataManager = spy(createTableManager());
    TableConfig refreshedConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setNumReplicas(2).build();
    Schema refreshedSchema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(STRING_COLUMN, DataType.STRING).build();
    // Stand in for the ZK fetch fetchIndexLoadingConfig performs: its contract is to refresh the cached config/schema.
    doAnswer(invocation -> {
      tableDataManager.updateCachedTableConfigAndSchema(refreshedConfig, refreshedSchema);
      return new IndexLoadingConfig();
    }).when(tableDataManager).fetchIndexLoadingConfig();

    assertSame(tableDataManager.getCachedTableConfigAndSchema().getLeft(), DEFAULT_TABLE_CONFIG);

    tableDataManager.onTableConfigOrSchemaRefresh();

    // The default callback refreshes the cache via the index-loading-config fetch.
    verify(tableDataManager).fetchIndexLoadingConfig();
    assertSame(tableDataManager.getCachedTableConfigAndSchema().getLeft(), refreshedConfig);
    assertSame(tableDataManager.getCachedTableConfigAndSchema().getRight(), refreshedSchema);
  }

  // Has to be public class for the class loader to work.
  public static class FakePinotCrypter implements PinotCrypter {
    private File _origFile;
    private File _decFile;

    @Override
    public void init(PinotConfiguration config) {
    }

    @Override
    public void encrypt(File origFile, File encFile) {
    }

    @Override
    public void decrypt(File origFile, File decFile) {
      _origFile = origFile;
      _decFile = decFile;
      origFile.renameTo(decFile);
    }
  }

  /// registerSegment must fire the post-registration lifecycle hook on the backing segment of a standalone manager.
  /// A standalone ImmutableSegmentDataManager exposes its segment via getReportableSegments() (default), while
  /// getSegments() defaults to empty — so iterating getSegments() here would silently skip the hook for the common
  /// single-segment case. This is a regression guard for that: it fails if registerSegment iterates getSegments().
  @Test
  public void testRegisterSegmentFiresOnSegmentAddedForStandaloneSegment() {
    BaseTableDataManager tableDataManager = createTableManager();
    ImmutableSegment immutableSegment = mock(ImmutableSegment.class);
    when(immutableSegment.getSegmentName()).thenReturn(SEGMENT_NAME);
    tableDataManager.registerSegment(SEGMENT_NAME, new ImmutableSegmentDataManager(immutableSegment));
    verify(immutableSegment).onSegmentAdded();
  }

  /// registerSegment must fire the hook once per reportable segment for a multi-segment manager
  @Test
  public void testRegisterSegmentFiresOnSegmentAddedForEachReportableSegment() {
    BaseTableDataManager tableDataManager = createTableManager();
    ImmutableSegment segment1 = mock(ImmutableSegment.class);
    ImmutableSegment segment2 = mock(ImmutableSegment.class);
    SegmentDataManager multiSegmentManager = mock(SegmentDataManager.class);
    when(multiSegmentManager.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(multiSegmentManager.getReportableSegments()).thenReturn(List.of(segment1, segment2));
    // registerSegment holds a reference while the hook runs; a mock returns false unless stubbed.
    when(multiSegmentManager.increaseReferenceCount()).thenReturn(true);
    tableDataManager.registerSegment(SEGMENT_NAME, multiSegmentManager);
    verify(segment1).onSegmentAdded();
    verify(segment2).onSegmentAdded();
  }

  /// The hook fires after the segment is swapped into the serving set, so registerSegment must hold a reference while
  /// it runs. A manager that has already been destroyed (reference count 0) cannot be referenced and has nothing left
  /// to notify: firing the hook there would run it against a closed SegmentDirectory.
  @Test
  public void testRegisterSegmentSkipsOnSegmentAddedForDestroyedSegment() {
    BaseTableDataManager tableDataManager = createTableManager();
    ImmutableSegment immutableSegment = mock(ImmutableSegment.class);
    when(immutableSegment.getSegmentName()).thenReturn(SEGMENT_NAME);
    ImmutableSegmentDataManager segmentDataManager = new ImmutableSegmentDataManager(immutableSegment);
    // Drop the initial reference, mirroring a concurrent replaceSegment()/unregisterSegment() that destroyed it.
    assertTrue(segmentDataManager.decreaseReferenceCount());

    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);

    verify(immutableSegment, never()).onSegmentAdded();
  }

  /// The hook must not leave a net reference behind: the segment stays acquirable after registration, and is not
  /// destroyed by the reference registerSegment took while firing the hook.
  @Test
  public void testRegisterSegmentRestoresReferenceCountAfterFiringHook() {
    BaseTableDataManager tableDataManager = createTableManager();
    ImmutableSegment immutableSegment = mock(ImmutableSegment.class);
    when(immutableSegment.getSegmentName()).thenReturn(SEGMENT_NAME);
    ImmutableSegmentDataManager segmentDataManager = new ImmutableSegmentDataManager(immutableSegment);

    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);

    verify(immutableSegment).onSegmentAdded();
    assertEquals(segmentDataManager.getReferenceCount(), 1);
    verify(immutableSegment, never()).destroy();
  }

  /// A failing hook must not fail the registration: the segment is already serving by then, and propagating the
  /// failure would abort the enclosing Helix state transition for a segment that is in fact up.
  @Test
  public void testRegisterSegmentSucceedsWhenOnSegmentAddedThrows() {
    BaseTableDataManager tableDataManager = createTableManager();
    ImmutableSegment immutableSegment = mock(ImmutableSegment.class);
    when(immutableSegment.getSegmentName()).thenReturn(SEGMENT_NAME);
    doThrow(new RuntimeException("boom")).when(immutableSegment).onSegmentAdded();
    ImmutableSegmentDataManager segmentDataManager = new ImmutableSegmentDataManager(immutableSegment);

    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);

    assertSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
    assertEquals(segmentDataManager.getReferenceCount(), 1);
  }

  /// The default getReportableSegments() wraps getSegment(), so a custom manager exposing a null segment must not
  /// abort registration.
  @Test
  public void testRegisterSegmentToleratesNullReportableSegment() {
    BaseTableDataManager tableDataManager = createTableManager();
    SegmentDataManager segmentDataManager = mock(SegmentDataManager.class);
    when(segmentDataManager.getSegmentName()).thenReturn(SEGMENT_NAME);
    when(segmentDataManager.increaseReferenceCount()).thenReturn(true);
    when(segmentDataManager.getReportableSegments()).thenReturn(Arrays.asList(null, null));

    tableDataManager.registerSegment(SEGMENT_NAME, segmentDataManager);

    assertSame(tableDataManager.getSegmentDataManager(SEGMENT_NAME), segmentDataManager);
  }

  /// An upsert replacement with a consistency mode other than NONE registers the same new segment twice: first through
  /// a DuoSegmentDataManager (whose default getReportableSegments() returns its primary, i.e. the new segment) and then
  /// directly. The hook must reach the underlying SegmentDirectory only once, since implementations are not required to
  /// be idempotent — a second call would e.g. upload a duplicate marker file.
  @Test
  public void testConsistencyModeReplacementFiresOnSegmentAddedOnce()
      throws Exception {
    BaseTableDataManager tableDataManager = createTableManager();
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    // A real ImmutableSegment (not a mock) so the at-most-once guard in the implementation is exercised.
    EmptyIndexSegment newSegment = new EmptyIndexSegment(segmentMetadata, segmentDirectory);
    ImmutableSegmentDataManager newSegmentManager = new ImmutableSegmentDataManager(newSegment);
    ImmutableSegment oldSegment = mock(ImmutableSegment.class);
    when(oldSegment.getSegmentName()).thenReturn(SEGMENT_NAME);
    ImmutableSegmentDataManager oldSegmentManager = new ImmutableSegmentDataManager(oldSegment);

    // Mirrors BaseTableDataManager.replaceUpsertSegment() for a non-NONE consistency mode.
    tableDataManager.registerSegment(SEGMENT_NAME, new DuoSegmentDataManager(newSegmentManager, oldSegmentManager));
    tableDataManager.registerSegment(SEGMENT_NAME, newSegmentManager);

    verify(segmentDirectory, times(1)).onSegmentAdded();
  }

  @Test
  public void testGetCachedIndexLoadingConfigReusesSchemaAndRefreshes() {
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    Schema original = createSchemaReuseSchema();
    BaseTableDataManager manager = createSchemaReuseManager(table, original);
    IndexLoadingConfig first = manager.getCachedIndexLoadingConfig();
    IndexLoadingConfig second = manager.getCachedIndexLoadingConfig();
    assertSame(first.getSchema(), original);
    assertSame(second.getSchema(), original);
    assertSame(first.getTableConfig(), second.getTableConfig());
    assertSame(first, second);
    verifyNoInteractions(manager._propertyStore);

    Schema changed = createSchemaReuseSchema();
    changed.getFieldSpecFor("id").setDefaultNullValue(-2);
    ZKMetadataProvider.setSchema(manager._propertyStore, changed);
    // Explicit refreshes still fetch the latest schema even without a separate refresh message.
    Schema refreshed = manager.fetchIndexLoadingConfig().getSchema();
    assertNotSame(refreshed, original);
    assertEquals(refreshed.getFieldSpecFor("id").getDefaultNullValue(), -2);
    assertEquals(original.getFieldSpecFor("id").getDefaultNullValue(), -1);
    assertSame(manager.getCachedTableConfigAndSchema().getRight(), refreshed);
    assertSame(manager.getCachedIndexLoadingConfig().getSchema(), refreshed);

    manager.updateCachedTableConfigAndSchema(table, changed);
    assertSame(manager.getCachedIndexLoadingConfig().getSchema(), changed);
    TableConfig indexedTable = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of("id")).build();
    manager.updateCachedTableConfigAndSchema(indexedTable, changed);
    IndexLoadingConfig indexed = manager.getCachedIndexLoadingConfig();
    assertTrue(indexed.getFieldIndexConfig("id").getConfig(StandardIndexes.inverted()).isEnabled());
    assertFalse(first.getFieldIndexConfig("id").getConfig(StandardIndexes.inverted()).isEnabled());
    assertSame(indexed.getFieldIndexConfig("id"), manager.getCachedIndexLoadingConfig().getFieldIndexConfig("id"));
  }

  @Test
  public void testGetCachedIndexLoadingConfigDerivesSegmentTier() {
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    Schema schema = createSchemaReuseSchema();
    BaseTableDataManager manager = createSchemaReuseManager(table, schema);
    IndexLoadingConfig shared = manager.getCachedIndexLoadingConfig();
    IndexLoadingConfig tierConfig = shared.withSegmentTier("cold");
    assertNotSame(tierConfig, shared);
    assertEquals(tierConfig.getSegmentTier(), "cold");
    assertNull(shared.getSegmentTier());
    assertSame(manager.getCachedIndexLoadingConfig(), shared);
    assertSame(shared.withSegmentTier(null), shared);
    verifyNoInteractions(manager._propertyStore);
  }

  @Test
  public void testGetCachedIndexLoadingConfigNormalizesTimestampBeforeReuse() {
    BaseTableDataManager manager =
        createSchemaReuseManager(createTimestampTable(TimestampIndexGranularity.DAY), createSchemaReuseSchema());
    Schema first = manager.getCachedIndexLoadingConfig().getSchema();
    IndexLoadingConfig second = manager.getCachedIndexLoadingConfig();
    assertSame(second.getSchema(), first);
    assertTrue(first.hasColumn("$ts$DAY"));
    assertTrue(second.getFieldIndexConfigByColName().get("$ts$DAY").getConfig(StandardIndexes.range()).isEnabled());
    assertEquals(second.getTableConfig().getIndexingConfig().getRangeIndexColumns(), List.of("$ts$DAY"));
    assertEquals(second.getTableConfig().getIngestionConfig().getTransformConfigs().size(), 1);

    ZKMetadataProvider.setTableConfig(manager._propertyStore, createTimestampTable(TimestampIndexGranularity.HOUR));
    manager.onTableConfigOrSchemaRefresh();
    Schema changed = manager.getCachedIndexLoadingConfig().getSchema();
    assertNotSame(changed, first);
    assertTrue(changed.hasColumn("$ts$HOUR"));
    assertFalse(changed.hasColumn("$ts$DAY"));
    assertFalse(first.hasColumn("$ts$HOUR"));
  }

  @Test
  public void testGetCachedIndexLoadingConfigConcurrentlyReusesCachedSchema()
      throws Exception {
    BaseTableDataManager manager =
        createSchemaReuseManager(createTimestampTable(TimestampIndexGranularity.DAY), createSchemaReuseSchema());
    IndexLoadingConfig shared = manager.getCachedIndexLoadingConfig();
    ExecutorService executor = Executors.newFixedThreadPool(8);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<IndexLoadingConfig>> results = new ArrayList<>();
      for (int i = 0; i < 32; i++) {
        results.add(executor.submit(() -> {
          assertTrue(start.await(10, TimeUnit.SECONDS));
          return manager.getCachedIndexLoadingConfig();
        }));
      }
      start.countDown();
      for (Future<IndexLoadingConfig> result : results) {
        assertSame(result.get(10, TimeUnit.SECONDS), shared);
      }
      verifyNoInteractions(manager._propertyStore);
    } finally {
      start.countDown();
      executor.shutdownNow();
    }
  }

  private static BaseTableDataManager createSchemaReuseManager(TableConfig table, Schema schema) {
    BaseTableDataManager manager = new OfflineTableDataManager();
    manager._propertyStore = new FakePropertyStore();
    manager._tableNameWithType = OFFLINE_TABLE_NAME;
    ZKMetadataProvider.setTableConfig(manager._propertyStore, table);
    ZKMetadataProvider.setSchema(manager._propertyStore, schema);
    manager.updateCachedTableConfigAndSchema(table, schema);
    manager._propertyStore = spy(manager._propertyStore);
    return manager;
  }

  private static Schema createSchemaReuseSchema() {
    return new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT, -1)
        .addDateTime("ts", DataType.TIMESTAMP, "TIMESTAMP", "1:MILLISECONDS").build();
  }

  private static TableConfig createTimestampTable(TimestampIndexGranularity granularity) {
    return new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setFieldConfigList(List.of(new FieldConfig.Builder("ts")
            .withTimestampConfig(new TimestampConfig(List.of(granularity))).build())).build();
  }

  protected BaseTableDataManager createTableManager() {
    return createTableManager(createDefaultInstanceDataManagerConfig());
  }

  protected BaseTableDataManager createTableManagerWithAsyncSegmentRefreshEnabled() {
    return createTableManagerWithAsyncSegmentRefreshEnabled(createDefaultInstanceDataManagerConfig());
  }

  protected BaseTableDataManager createTableManager(InstanceDataManagerConfig instanceDataManagerConfig) {
    BaseTableDataManager tableDataManager = newTableDataManager();
    tableDataManager.init(instanceDataManagerConfig, createHelixManagerMock(), new SegmentLocks(), DEFAULT_TABLE_CONFIG,
        SCHEMA, new SegmentReloadSemaphore(1), Executors.newSingleThreadExecutor(), null, null,
        SEGMENT_OPERATIONS_THROTTLER, false, mock(ServerReloadJobStatusCache.class));
    return tableDataManager;
  }

  protected BaseTableDataManager createTableManager(SegmentReloadSemaphore segmentReloadSemaphore) {
    BaseTableDataManager tableDataManager = newTableDataManager();
    tableDataManager.init(createDefaultInstanceDataManagerConfig(), createHelixManagerMock(), new SegmentLocks(),
        DEFAULT_TABLE_CONFIG, SCHEMA, segmentReloadSemaphore, Executors.newSingleThreadExecutor(), null, null,
        SEGMENT_OPERATIONS_THROTTLER, false, mock(ServerReloadJobStatusCache.class));
    return tableDataManager;
  }

  protected BaseTableDataManager createTableManagerWithAsyncSegmentRefreshEnabled(
      InstanceDataManagerConfig instanceDataManagerConfig) {
    BaseTableDataManager tableDataManager = newTableDataManager();
    tableDataManager.init(instanceDataManagerConfig, createHelixManagerMock(), new SegmentLocks(), DEFAULT_TABLE_CONFIG,
        SCHEMA, new SegmentReloadSemaphore(1), Executors.newSingleThreadExecutor(), null, null,
        SEGMENT_OPERATIONS_THROTTLER, true, mock(ServerReloadJobStatusCache.class));
    return tableDataManager;
  }

  /// Returns the concrete [BaseTableDataManager] instance under test. Default returns a stock
  /// [OfflineTableDataManager]; subclasses override to test a different implementation while inheriting
  /// all test bodies.
  protected BaseTableDataManager newTableDataManager() {
    return new OfflineTableDataManager();
  }

  /// Returns the [HelixManager] mock wired into the TDM under test. Default returns a bare Mockito mock
  /// (no property store stubbed) — fine for the inherited test bodies which never read ZK directly. Subclasses
  /// that exercise paths reading `_propertyStore` (e.g. `fetchZKMetadata`, `fetchIndexLoadingConfig`)
  /// override to stub `helixManager.getHelixPropertyStore()` with a `FakePropertyStore` pre-seeded
  /// with table config + schema + per-segment ZK metadata.
  protected HelixManager createHelixManagerMock() {
    return mock(HelixManager.class);
  }

  protected void seedZKMetadata(BaseTableDataManager spy, String segmentName, SegmentZKMetadata zkMetadata) {
    doAnswer(invocation -> zkMetadata).when(spy).fetchZKMetadata(segmentName);
  }

  protected static InstanceDataManagerConfig createDefaultInstanceDataManagerConfig() {
    InstanceDataManagerConfig config = mock(InstanceDataManagerConfig.class);
    when(config.getInstanceDataDir()).thenReturn(TEMP_DIR.getAbsolutePath());
    when(config.getSegmentDownloadAllowedSources()).thenReturn(List.of(TEMP_DIR.toURI().toString()));
    // Check CRC matching on segment load time.
    when(config.shouldCheckCRCOnSegmentLoad()).thenReturn(true);
    // Sync segments written on the load path, as the server does by default.
    when(config.shouldSyncSegmentOnLoad()).thenReturn(true);
    return config;
  }

  protected static File createSegment(SegmentVersion segmentVersion, int numRows)
      throws Exception {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(DEFAULT_TABLE_CONFIG, SCHEMA);
    config.setOutDir(TABLE_DATA_DIR.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    config.setSegmentVersion(segmentVersion);
    List<GenericRow> rows = new ArrayList<>(3);
    for (int i = 0; i < numRows; i++) {
      GenericRow row = new GenericRow();
      row.putValue(STRING_COLUMN, STRING_VALUES[i]);
      row.putValue(LONG_COLUMN, LONG_VALUES[i]);
      rows.add(row);
    }
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return new File(TABLE_DATA_DIR, SEGMENT_NAME);
  }

  protected static SegmentZKMetadata createRawSegment(SegmentVersion segmentVersion, int numRows)
      throws Exception {
    File indexDir = createSegment(segmentVersion, numRows);
    return makeRawSegment(indexDir,
        new File(TEMP_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_COMPRESSED_FILE_EXTENSION), true);
  }

  protected static SegmentZKMetadata makeRawSegment(File indexDir, File rawSegmentFile, boolean deleteIndexDir)
      throws Exception {
    long crc = getCRC(indexDir);
    SegmentZKMetadata zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    TarCompressionUtils.createCompressedTarFile(indexDir, rawSegmentFile);
    zkMetadata.setDownloadUrl("file://" + rawSegmentFile.getAbsolutePath());
    zkMetadata.setCrc(crc);
    if (deleteIndexDir) {
      FileUtils.deleteQuietly(indexDir);
    }
    return zkMetadata;
  }

  protected static long getCRC(File indexDir)
      throws IOException {
    File creationMetaFile = SegmentDirectoryPaths.findCreationMetaFile(indexDir);
    assertNotNull(creationMetaFile);
    try (DataInputStream in = new DataInputStream(new FileInputStream(creationMetaFile))) {
      return in.readLong();
    }
  }

  protected IndexLoadingConfig createTierIndexLoadingConfig(TableConfig tableConfig) {
    InstanceDataManagerConfig instanceDataManagerConfig = mock(InstanceDataManagerConfig.class);
    when(instanceDataManagerConfig.getSegmentDirectoryLoader()).thenReturn(TIER_SEGMENT_DIRECTORY_LOADER);
    when(instanceDataManagerConfig.getConfig()).thenReturn(new PinotConfiguration());
    when(instanceDataManagerConfig.shouldSyncSegmentOnLoad()).thenReturn(true);
    IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(instanceDataManagerConfig, tableConfig, null);
    indexLoadingConfig.setTableDataDir(TEMP_DIR.getAbsolutePath() + File.separator + tableConfig.getTableName());
    indexLoadingConfig.setSegmentTier(TIER_NAME);
    return indexLoadingConfig;
  }

  private static ImmutableSegmentDataManager loadSegmentDataManager(File indexDir)
      throws Exception {
    return new ImmutableSegmentDataManager(
        ImmutableSegmentLoader.load(indexDir, new IndexLoadingConfig(DEFAULT_TABLE_CONFIG, SCHEMA)));
  }

  protected ImmutableSegmentDataManager createImmutableSegmentDataManager(String segmentName, long crc) {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getCrc()).thenReturn(crc);
    return createImmutableSegmentDataManager(segmentName, segmentMetadata);
  }

  protected ImmutableSegmentDataManager createImmutableSegmentDataManager(String segmentName,
      SegmentMetadata segmentMetadata) {
    ImmutableSegmentDataManager segmentDataManager = mock(ImmutableSegmentDataManager.class);
    when(segmentDataManager.getSegmentName()).thenReturn(segmentName);
    ImmutableSegment immutableSegment = mock(ImmutableSegment.class);
    when(segmentDataManager.getSegment()).thenReturn(immutableSegment);
    when(immutableSegment.getSegmentMetadata()).thenReturn(segmentMetadata);
    return segmentDataManager;
  }

  /// Matches the downloaded copy of a segment, before it is moved to the segment's directory `indexDir`.
  private static ArgumentMatcher<File> isDownloadedCopy(File indexDir) {
    return dir -> dir != null && dir.getName().equals(indexDir.getName()) && !dir.equals(indexDir);
  }

  private static File getStagingDir(File indexDir) {
    return new File(indexDir.getParentFile(), indexDir.getName() + CommonConstants.Segment.SEGMENT_TEMP_DIR_SUFFIX);
  }

  private static File getBackupDir(File indexDir) {
    return new File(indexDir.getParentFile(), indexDir.getName() + CommonConstants.Segment.SEGMENT_BACKUP_DIR_SUFFIX);
  }

  private static boolean hasInvertedIndex(File indexDir, String columnName)
      throws IOException {
    File indexMapFile =
        new File(new File(indexDir, SegmentDirectoryPaths.V3_SUBDIRECTORY_NAME), V1Constants.INDEX_MAP_FILE_NAME);
    return FileUtils.readFileToString(indexMapFile, StandardCharsets.UTF_8).contains(columnName + ".inverted_index");
  }

  private static class TestSegmentReloadSemaphore extends SegmentReloadSemaphore {
    private final AtomicInteger _availablePermits;
    private final AtomicBoolean _acquireAttempted = new AtomicBoolean(false);

    public TestSegmentReloadSemaphore(int permits) {
      super(permits);
      _availablePermits = new AtomicInteger(permits);
    }

    @Override
    public void acquire(String segmentName, Logger logger)
        throws InterruptedException {
      _acquireAttempted.set(true);
      super.acquire(segmentName, logger);
      _availablePermits.decrementAndGet();
    }

    @Override
    public void release() {
      _availablePermits.incrementAndGet();
      super.release();
    }

    public int availablePermits() {
      return _availablePermits.get();
    }

    public boolean isAcquireAttempted() {
      return _acquireAttempted.get();
    }
  }
}
