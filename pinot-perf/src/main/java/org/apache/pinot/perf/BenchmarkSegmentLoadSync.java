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
package org.apache.pinot.perf;

import com.google.common.base.Preconditions;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.core.data.manager.offline.OfflineTableDataManager;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.server.starter.helix.HelixInstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.mockito.Mockito;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.OptionsBuilder;


/// Measures what syncing segments on the server load path (`pinot.server.instance.sync.segment.on.load`) costs for a
/// download and for a reload, through a real [OfflineTableDataManager]:
/// - [#downloadSegment]: `downloadAndLoadSegment` with a `file://` download URL: the segment fetcher copies the tar,
///   which is untarred, moved into the data dir and (when syncing) synced in `moveSegment`, then loaded and
///   registered.
/// - [#reloadSegment]: `reloadSegment` of a loaded segment with a table config that adds inverted indexes: backup,
///   copy, reprocess (synced at the end of `preprocess` when syncing), load, sync before the backup is removed (when
///   syncing), and the swap.
///
/// With `_syncSegmentOnLoad` false the server does the same work as on master, so comparing true vs false isolates the
/// cost of the syncs. The segment is built once per trial from the same generated rows as [BenchmarkSegmentCreation].
/// Each iteration uses a fresh table data manager and data dir. Only Helix is mocked; it isn't used on these paths.
/// Single-threaded; the state is not shared between threads.
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 2)
@Measurement(iterations = 5)
public class BenchmarkSegmentLoadSync {
  private static final File ROOT_DIR = new File(FileUtils.getTempDirectory(), "BenchmarkSegmentLoadSync");
  private static final String TABLE_NAME = BenchmarkSegmentCreation.TABLE_NAME;
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(TABLE_NAME);
  private static final String SEGMENT_NAME = TABLE_NAME + "_segment";

  @Param({"500000", "2000000"})
  int _numRows;

  @Param({"64", "512"})
  int _rawPayloadLength;

  @Param({"true", "false"})
  boolean _syncSegmentOnLoad;

  private File _sourceSegmentDir;
  private SegmentZKMetadata _zkMetadata;
  private TableConfig _reloadTableConfig;

  private File _instanceDataDir;
  private ExecutorService _reloadExecutor;
  private HelixInstanceDataManagerConfig _instanceConfig;
  private OfflineTableDataManager _tableDataManager;
  private SegmentMetadata _loadedSegmentMetadata;
  // The download starts from an empty data dir, the reload from a loaded segment
  private boolean _reload;

  @Setup(Level.Trial)
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(ROOT_DIR);
    SegmentFetcherFactory.init(new PinotConfiguration());

    File buildDir = new File(ROOT_DIR, "build");
    SegmentGeneratorConfig generatorConfig =
        new SegmentGeneratorConfig(BenchmarkSegmentCreation.TABLE_CONFIG, BenchmarkSegmentCreation.SCHEMA);
    generatorConfig.setOutDir(buildDir.getPath());
    generatorConfig.setTableName(TABLE_NAME);
    generatorConfig.setSegmentName(SEGMENT_NAME);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    try (BenchmarkSegmentCreation.GeneratedRowReader recordReader =
        new BenchmarkSegmentCreation.GeneratedRowReader(_numRows, _rawPayloadLength)) {
      driver.init(generatorConfig, recordReader);
      driver.build();
    }
    _sourceSegmentDir = new File(buildDir, SEGMENT_NAME);

    // Deep store is a local tar, downloaded through the segment fetcher like any other download URL.
    File segmentTarFile = new File(ROOT_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    TarCompressionUtils.createCompressedTarFile(_sourceSegmentDir, segmentTarFile);
    _zkMetadata = new SegmentZKMetadata(SEGMENT_NAME);
    _zkMetadata.setCrc(new SegmentMetadataImpl(_sourceSegmentDir).getCrc());
    _zkMetadata.setDownloadUrl(segmentTarFile.toURI().toString());

    // The reload adds inverted indexes on the dictionary-encoded columns that don't have one yet.
    TableConfig tableConfig = BenchmarkSegmentCreation.TABLE_CONFIG;
    List<String> invertedIndexColumns = new ArrayList<>(tableConfig.getIndexingConfig().getInvertedIndexColumns());
    invertedIndexColumns.addAll(List.of("d5", "d6", "d7", "d8", "d9", "s2", "s3", "s4"));
    _reloadTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(invertedIndexColumns)
        .setRangeIndexColumns(tableConfig.getIndexingConfig().getRangeIndexColumns())
        .setNoDictionaryColumns(tableConfig.getIndexingConfig().getNoDictionaryColumns())
        .setJsonIndexColumns(tableConfig.getIndexingConfig().getJsonIndexColumns())
        .build();
  }

  @Setup(Level.Iteration)
  public void createTableDataManager(BenchmarkParams params)
      throws Exception {
    _reload = params.getBenchmark().endsWith(".reloadSegment");
    _instanceDataDir = new File(ROOT_DIR, UUID.randomUUID().toString());
    _instanceConfig = new HelixInstanceDataManagerConfig(new PinotConfiguration(
        Map.of("id", "benchmarkServer", "dataDir", _instanceDataDir.getAbsolutePath(), "sync.segment.on.load",
            _syncSegmentOnLoad)));
    _reloadExecutor = Executors.newSingleThreadExecutor();
    _tableDataManager = new OfflineTableDataManager();
    _tableDataManager.init(_instanceConfig, Mockito.mock(HelixManager.class), new SegmentLocks(),
        BenchmarkSegmentCreation.TABLE_CONFIG, BenchmarkSegmentCreation.SCHEMA, new SegmentReloadSemaphore(1),
        _reloadExecutor, null, null, null, false, new ServerReloadJobStatusCache("benchmarkServer"));
    _tableDataManager.start();
    if (_reload) {
      // A loaded segment to reload: the local copy matches ZK and the current table config, so it's loaded as is.
      File tableDataDir = new File(_instanceDataDir, OFFLINE_TABLE_NAME);
      FileUtils.copyDirectory(_sourceSegmentDir, new File(tableDataDir, SEGMENT_NAME));
      Preconditions.checkState(_tableDataManager.tryLoadExistingSegment(_zkMetadata, newIndexLoadingConfig(
          BenchmarkSegmentCreation.TABLE_CONFIG)), "Failed to load the segment to reload");
      SegmentDataManager segmentDataManager = _tableDataManager.acquireSegment(SEGMENT_NAME);
      try {
        _loadedSegmentMetadata = segmentDataManager.getSegment().getSegmentMetadata();
      } finally {
        _tableDataManager.releaseSegment(segmentDataManager);
      }
    }
  }

  @TearDown(Level.Iteration)
  public void shutDownTableDataManager()
      throws Exception {
    if (_reload) {
      // Make sure the reload really rewrote the segment, so the benchmark measured a reprocess and not a no-op.
      String indexMap = FileUtils.readFileToString(
          new File(_instanceDataDir, OFFLINE_TABLE_NAME + "/" + SEGMENT_NAME + "/v3/index_map"),
          StandardCharsets.UTF_8);
      Preconditions.checkState(indexMap.contains("d5.inverted_index.startOffset"),
          "Reload did not add the inverted index on d5");
    }
    _tableDataManager.shutDown();
    _reloadExecutor.shutdownNow();
    FileUtils.deleteQuietly(_instanceDataDir);
  }

  @TearDown(Level.Trial)
  public void deleteRootDir() {
    FileUtils.deleteQuietly(ROOT_DIR);
  }

  @Benchmark
  public void downloadSegment()
      throws Exception {
    _tableDataManager.downloadAndLoadSegment(_zkMetadata,
        newIndexLoadingConfig(BenchmarkSegmentCreation.TABLE_CONFIG));
  }

  @Benchmark
  public void reloadSegment()
      throws Exception {
    _tableDataManager.reloadSegment(SEGMENT_NAME, newIndexLoadingConfig(_reloadTableConfig), _zkMetadata,
        _loadedSegmentMetadata, false);
  }

  private IndexLoadingConfig newIndexLoadingConfig(TableConfig tableConfig) {
    IndexLoadingConfig indexLoadingConfig =
        new IndexLoadingConfig(_instanceConfig, tableConfig, BenchmarkSegmentCreation.SCHEMA);
    indexLoadingConfig.setTableDataDir(new File(_instanceDataDir, OFFLINE_TABLE_NAME).getAbsolutePath());
    return indexLoadingConfig;
  }

  public static void main(String[] args)
      throws Exception {
    new Runner(new OptionsBuilder().include(BenchmarkSegmentLoadSync.class.getSimpleName()).build()).run();
  }
}
