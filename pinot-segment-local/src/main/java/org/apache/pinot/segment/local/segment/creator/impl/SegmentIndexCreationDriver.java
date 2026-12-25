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
package org.apache.pinot.segment.local.segment.creator.impl;

import com.google.common.base.Preconditions;
import java.io.File;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.MinionMeter;
import org.apache.pinot.common.metrics.MinionMetrics;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.segment.local.realtime.converter.stats.MutableSegmentCreationDataSource;
import org.apache.pinot.segment.local.segment.creator.ColumnarSegmentCreationDataSource;
import org.apache.pinot.segment.local.segment.creator.RecordProcessingException;
import org.apache.pinot.segment.local.segment.creator.RecordReaderSegmentCreationDataSource;
import org.apache.pinot.segment.local.segment.creator.TransformPipeline;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.local.utils.IngestionUtils;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.SegmentCreationDataSource;
import org.apache.pinot.segment.spi.creator.SegmentCreator;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.data.readers.FileFormat;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.data.readers.RecordReaderFactory;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Builds one segment on disk, in one of three ways depending on the input the driver is created with:
/// - Row by row from a [RecordReader]
/// - Column by column from the mutable segment of a [MutableSegmentCreationDataSource]
/// - Column by column from the [ColumnReader]s of a columnar data source
///
/// A driver builds a single segment: create it with the input, then call [#build()] once. The segment is created in a
/// temporary directory under the output directory of the config, and moved to `<outDir>/<segmentName>` when the build
/// succeeds, replacing a segment of the same name.
///
/// Not thread-safe.
// TODO: Check resource leaks
public class SegmentIndexCreationDriver {
  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentIndexCreationDriver.class);

  private final SegmentGeneratorConfig _config;
  private final Schema _schema;
  private final boolean _continueOnError;
  @Nullable
  private final InstanceType _instanceType;
  private final SegmentCreationDataSource _dataSource;

  // For row major segment creation
  @Nullable
  private final RecordReader _recordReader;
  @Nullable
  private final TransformPipeline _transformPipeline;

  // NOTE: Use TreeMap so that the columns are ordered alphabetically
  private final TreeMap<String, ColumnStatistics> _columnStatisticsMap = new TreeMap<>();
  private final SegmentCreator _indexCreator = new SegmentColumnarIndexCreator();
  private final File _tempIndexDir;

  private SegmentPreIndexStatsContainer _segmentStats;
  private int _totalDocs = 0;
  private String _segmentName;
  private long _totalRecordReadTimeNs = 0;
  private long _totalIndexTimeNs = 0;
  private long _totalStatsCollectorTimeNs = 0;
  private int _incompleteRowsFound = 0;
  private int _skippedRowsFound = 0;
  private int _sanitizedRowsFound = 0;

  /// Creates a driver that builds the segment row by row from the input file of the config. The file is read with the
  /// record reader class of the config when one is set, otherwise with the record reader of the configured file
  /// format.
  public SegmentIndexCreationDriver(SegmentGeneratorConfig config)
      throws Exception {
    this(config, getRecordReader(config));
  }

  private static RecordReader getRecordReader(SegmentGeneratorConfig segmentGeneratorConfig)
      throws Exception {
    File dataFile = new File(segmentGeneratorConfig.getInputFilePath());
    Preconditions.checkState(dataFile.exists(), "Input file: " + dataFile.getAbsolutePath() + " does not exist");

    Schema schema = segmentGeneratorConfig.getSchema();
    TableConfig tableConfig = segmentGeneratorConfig.getTableConfig();
    FileFormat fileFormat = segmentGeneratorConfig.getFormat();
    String recordReaderClassName = segmentGeneratorConfig.getRecordReaderPath();
    Set<String> sourceFields =
        IngestionUtils.getFieldsForRecordExtractor(tableConfig, segmentGeneratorConfig.getSchema());

    // Allow for instantiation general record readers from a record reader path passed into segment generator config
    // If this is set, this will override the file format
    if (recordReaderClassName != null) {
      if (fileFormat != FileFormat.OTHER) {
        // NOTE: we currently have default file format set to AVRO inside segment generator config, do not want to break
        // this behavior for clients.
        LOGGER.warn("Using class: {} to read segment, ignoring configured file format: {}", recordReaderClassName,
            fileFormat);
      }
      return RecordReaderFactory.getRecordReaderByClass(recordReaderClassName, dataFile, sourceFields,
          segmentGeneratorConfig.getReaderConfig());
    }

    // NOTE: PinotSegmentRecordReader does not support time conversion (field spec must match)
    if (fileFormat == FileFormat.PINOT) {
      return new PinotSegmentRecordReader(dataFile, schema, segmentGeneratorConfig.getColumnSortOrder());
    } else {
      return RecordReaderFactory.getRecordReader(fileFormat, dataFile, sourceFields,
          segmentGeneratorConfig.getReaderConfig());
    }
  }

  /// Creates a driver that builds the segment row by row from the given record reader, applying the default
  /// [TransformPipeline] of the table config and schema to each row.
  public SegmentIndexCreationDriver(SegmentGeneratorConfig config, RecordReader recordReader)
      throws Exception {
    this(config, new RecordReaderSegmentCreationDataSource(recordReader),
        new TransformPipeline(config.getTableConfig(), config.getSchema()));
  }

  /// Creates a driver that builds the segment column by column from the column readers of the given factory. Each value
  /// goes through the per-value transformers of the row-major build (data type, time validation, special value, null
  /// value and sanitization, see `NormalizedColumnReader`), which count the incomplete and sanitized records as the
  /// row-major build does. A table config that needs a record-level transformer (expression transforms, filter,
  /// complex type, ...) is rejected with an [UnsupportedOperationException]. A physical column of the schema that the
  /// factory has no reader for is `null` in every document, and a factory without documents yields an empty segment.
  ///
  /// The build is two-pass — a statistics pass (which seals the dictionary) followed by an index pass. When the factory
  /// supports batch scans (see `BatchColumnReaderFactory`), each pass is one such scan, which supplies all columns of a
  /// batch before the next one. Otherwise each pass reads one column at a time: each column's [ColumnReader] is
  /// `rewind()`ed, then read by ascending document id. A factory opened for sequential access is therefore enough; how
  /// it serves the repeated traversals (buffering all values, or re-reading a seekable/batch-bounded backing store) is
  /// the factory's own choice and sets the build's peak memory.
  ///
  /// The factory stays owned by the caller, who closes it once [#build()] has returned.
  public SegmentIndexCreationDriver(SegmentGeneratorConfig config, ColumnReaderFactory columnReaderFactory)
      throws Exception {
    this(config,
        new ColumnarSegmentCreationDataSource(columnReaderFactory, config.getTableConfig(), config.getSchema()), null);
  }

  /// Creates a driver that builds the segment from the given data source. A data source backed by a record reader
  /// needs the transform pipeline, which is applied to each row; a columnar or mutable segment data source takes none.
  public SegmentIndexCreationDriver(SegmentGeneratorConfig config, SegmentCreationDataSource dataSource,
      @Nullable TransformPipeline transformPipeline)
      throws Exception {
    _config = config;
    _schema = config.getSchema();
    _continueOnError = config.isContinueOnError();
    _instanceType = config.getInstanceType();
    _dataSource = dataSource;

    // Handle columnar and mutable segment data sources differently
    if (dataSource instanceof ColumnarSegmentCreationDataSource
        || dataSource instanceof MutableSegmentCreationDataSource) {
      // These data sources are read column by column, we don't have a record reader
      _recordReader = null;
      _transformPipeline = null; // No transform pipeline for column major mode
    } else {
      // For record reader-based data sources
      _recordReader = dataSource.getRecordReader();

      if (config.isFailOnEmptySegment()) {
        Preconditions.checkState(_recordReader.hasNext(), "No record in data source");
      }
      _transformPipeline = transformPipeline;
      // Use the same transform pipeline if the data source is backed by a record reader
      if (dataSource instanceof RecordReaderSegmentCreationDataSource) {
        ((RecordReaderSegmentCreationDataSource) dataSource).setTransformPipeline(transformPipeline);
      }
    }

    // Ensure that the output directory exists
    final File indexDir = new File(config.getOutDir());
    if (!indexDir.exists()) {
      indexDir.mkdirs();
    }

    // Create a temporary directory used in segment creation
    _tempIndexDir = new File(indexDir, "tmp-" + UUID.randomUUID());
    LOGGER.debug("tempIndexDir: {}", _tempIndexDir);
  }

  /// Builds the segment and moves it to the output directory: gathers the per-column statistics from the data source,
  /// then creates the indexes from the rows of the record reader, the values of the mutable segment, or the column
  /// readers of a columnar data source.
  public void build()
      throws Exception {
    // Check if we're using a columnar data source and switch to columnar mode
    if (_dataSource instanceof ColumnarSegmentCreationDataSource) {
      LOGGER.info("Detected columnar data source, using columnar building approach");
      buildColumnar();
      return;
    }
    if (_dataSource instanceof MutableSegmentCreationDataSource) {
      buildByColumn();
      return;
    }

    // Count the number of documents and gather per-column statistics
    LOGGER.debug("Start building StatsCollector!");
    collectStatsAndIndexCreationInfo();
    LOGGER.info("Finished building StatsCollector!");
    LOGGER.info("Collected stats for {} documents", _totalDocs);

    _incompleteRowsFound = 0;
    _skippedRowsFound = 0;
    _sanitizedRowsFound = 0;
    try {
      // Initialize the index creation using the per-column statistics information
      // TODO: _columnStatisticsMap holds the reference to all unique values on heap (via ColumnStatistics)
      //       throughout the segment creation. Find a way to release the memory early.
      _indexCreator.init(_config, _totalDocs, _columnStatisticsMap, _tempIndexDir);

      // Build the index
      _recordReader.rewind();
      LOGGER.info("Start building IndexCreator!");
      GenericRow reuse = new GenericRow();
      while (_recordReader.hasNext()) {
        long recordReadStopTimeNs;
        reuse.clear();

        TransformPipeline.Result result;
        try {
          long recordReadStartTimeNs = System.nanoTime();
          GenericRow decodedRow = _recordReader.next(reuse);
          result = _transformPipeline.processRow(decodedRow);
          recordReadStopTimeNs = System.nanoTime();
          _totalRecordReadTimeNs += recordReadStopTimeNs - recordReadStartTimeNs;
        } catch (Exception e) {
          if (!_continueOnError) {
            throw new RecordProcessingException("Error occurred while reading row during indexing", e);
          } else {
            _incompleteRowsFound++;
            LOGGER.debug("Error occurred while reading row during indexing", e);
            continue;
          }
        }

        for (GenericRow row : result.getTransformedRows()) {
          _indexCreator.indexRow(row);
        }
        _totalIndexTimeNs += System.nanoTime() - recordReadStopTimeNs;
        _incompleteRowsFound += result.getIncompleteRowCount();
        _skippedRowsFound += result.getSkippedRowCount();
        _sanitizedRowsFound += result.getSanitizedRowCount();
      }
    } catch (Exception e) {
      _indexCreator.close();
      throw e;
    } finally {
      _recordReader.close();
    }

    reportRowCounts();

    LOGGER.info("Finished records indexing in IndexCreator!");

    handlePostCreation();
  }

  /// Logs the numbers of incomplete, skipped and sanitized records, and adds them to the metrics of the instance.
  private void reportRowCounts() {
    if (_incompleteRowsFound > 0) {
      LOGGER.warn("Incomplete data found for {} records. This can be due to error during reader or transformations",
          _incompleteRowsFound);
    }
    if (_skippedRowsFound > 0) {
      LOGGER.info("Skipped {} records during transformation", _skippedRowsFound);
    }
    if (_sanitizedRowsFound > 0) {
      LOGGER.info("Sanitized {} records during transformation", _sanitizedRowsFound);
    }
    updateMetrics(_config.getTableConfig().getTableName());
  }

  private void updateMetrics(String tableNameWithType) {
    if (_instanceType == null) {
      return;
    }

    // Use appropriate metrics based on instance type
    if (_instanceType == InstanceType.MINION) {
      MinionMetrics metrics = MinionMetrics.get();
      if (_incompleteRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, MinionMeter.TRANSFORMATION_ERROR_COUNT, _incompleteRowsFound);
      }
      if (_skippedRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, MinionMeter.DROPPED_RECORD_COUNT, _skippedRowsFound);
      }
      if (_sanitizedRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, MinionMeter.CORRUPTED_RECORD_COUNT, _sanitizedRowsFound);
      }
    } else if (_instanceType == InstanceType.SERVER) {
      ServerMetrics metrics = ServerMetrics.get();
      if (_incompleteRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, ServerMeter.TRANSFORMATION_ERROR_COUNT, _incompleteRowsFound);
      }
      if (_skippedRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, ServerMeter.DROPPED_RECORD_COUNT, _skippedRowsFound);
      }
      if (_sanitizedRowsFound > 0) {
        metrics.addMeteredTableValue(tableNameWithType, ServerMeter.CORRUPTED_RECORD_COUNT, _sanitizedRowsFound);
      }
    }
  }

  /// Builds the segment by gathering the statistics from the mutable segment data source, then creating the indexes
  /// one column at a time from the values of its mutable segment, keeping only the valid documents when they are
  /// provided.
  private void buildByColumn()
      throws Exception {
    MutableSegmentCreationDataSource dataSource = (MutableSegmentCreationDataSource) _dataSource;

    // Count the number of documents and gather per-column statistics
    LOGGER.debug("Start building StatsCollector!");
    collectStatsAndIndexCreationInfo();
    LOGGER.info("Finished building StatsCollector!");
    LOGGER.info("Collected stats for {} documents", _totalDocs);

    try {
      // Initialize the index creation using the per-column statistics information
      // TODO: _columnStatisticsMap holds the reference to all unique values on heap (via ColumnStatistics)
      //       throughout the segment creation. Find a way to release the memory early.
      _indexCreator.init(_config, _totalDocs, _columnStatisticsMap, _tempIndexDir);

      // Build the indexes
      LOGGER.info("Start building Index by column");

      MutableSegment mutableSegment = dataSource.getMutableSegment();
      int[] sortedDocIds = dataSource.getSortedDocIds();
      RoaringBitmap validDocIds = dataSource.getValidDocIds();
      TreeSet<String> columns = _schema.getPhysicalColumnNames();
      for (String col : columns) {
        _indexCreator.indexColumn(col, sortedDocIds, mutableSegment, validDocIds);
      }
    } catch (Exception e) {
      _indexCreator.close();
      throw e;
    }

    // TODO: Using column oriented, we can't catch incomplete records.  Does that matter?

    LOGGER.info("Finished records indexing by column in IndexCreator!");

    handlePostCreation();
  }

  private void handlePostCreation()
      throws Exception {
    // Execute all post-creation operations directly on the index creator
    try {
      _indexCreator.seal();
    } finally {
      _indexCreator.close();
    }
    _segmentName = _indexCreator.getSegmentName();

    // Move the segment from the temporary directory to the final output directory, replacing an earlier output of the
    // same segment. The finished segment is made durable in one pass before it replaces that output, instead of
    // syncing each index file as it is written: with the default v3 format those per-index files are copied into
    // columns.psf and deleted, so syncing them is wasted work. The pass covers whatever the final layout is (v1
    // per-index files, or v3 columns.psf, index_map and metadata), then the segment directory's entry in the output
    // directory.
    File segmentOutputDir = new File(_config.getOutDir(), _segmentName);
    long moveStartNs = System.nanoTime();
    try {
      org.apache.pinot.common.utils.FileUtils.moveDirectoryDurably(_tempIndexDir, segmentOutputDir,
          _config.isDurableOutput());
    } finally {
      FileUtils.deleteQuietly(_tempIndexDir);
    }
    if (_config.isDurableOutput()) {
      LOGGER.info("Synced segment: {} to durable storage in {} ms", _segmentName,
          TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - moveStartNs));
    }

    LOGGER.info("Driver, record read time (in ms) : {}", TimeUnit.NANOSECONDS.toMillis(_totalRecordReadTimeNs));
    LOGGER.info("Driver, stats collector time (in ms) : {}", TimeUnit.NANOSECONDS.toMillis(_totalStatsCollectorTimeNs));
    LOGGER.info("Driver, indexing time (in ms) : {}", TimeUnit.NANOSECONDS.toMillis(_totalIndexTimeNs));
  }

  /// Gathers the statistics from the data source and stores the statistics of each non-virtual column in
  /// `_columnStatisticsMap`.
  private void collectStatsAndIndexCreationInfo()
      throws Exception {
    long statsCollectorStartTime = System.nanoTime();

    // Initialize stats collection
    _segmentStats = _dataSource.gatherStats(
        new StatsCollectorConfig(_config.getTableConfig(), _schema, _config.getSegmentPartitionConfig()));
    _totalDocs = _segmentStats.getTotalDocCount();

    for (FieldSpec fieldSpec : _schema.getAllFieldSpecs()) {
      // Ignore virtual columns
      if (fieldSpec.isVirtualColumn()) {
        continue;
      }

      String column = fieldSpec.getName();
      ColumnStatistics columnProfile = _segmentStats.getColumnProfileFor(column);
      _columnStatisticsMap.put(column, columnProfile);
    }
    _totalStatsCollectorTimeNs = System.nanoTime() - statsCollectorStartTime;
  }

  /// Returns the name of the built segment. Only available after the build finishes.
  public String getSegmentName() {
    return _segmentName;
  }

  /// Returns the directory of the built segment. Only available after the build finishes.
  public File getOutputDirectory() {
    return new File(new File(_config.getOutDir()), _segmentName);
  }

  /// Returns the statistics gathered from the data source. Only available after the build gathers them.
  public SegmentPreIndexStatsContainer getSegmentStats() {
    return _segmentStats;
  }

  /// Returns the number of rows built with incomplete data, caused by an error while reading or transforming the row.
  public int getIncompleteRowsFound() {
    return _incompleteRowsFound;
  }

  /// Returns the number of rows skipped by the transform pipeline.
  public int getSkippedRowsFound() {
    return _skippedRowsFound;
  }

  /// Returns the number of rows sanitized by the transform pipeline.
  public int getSanitizedRowsFound() {
    return _sanitizedRowsFound;
  }

  /// Build from whole columns or batches without record-level transforms (expression transforms, filter, complex type,
  /// ...) or changing their input order.
  private void buildColumnar()
      throws Exception {
    ColumnarSegmentCreationDataSource columnarDataSource = (ColumnarSegmentCreationDataSource) _dataSource;
    TreeSet<String> columns = _schema.getPhysicalColumnNames();
    LOGGER.info("Starting columnar segment building for {} columns", columns.size());

    // Reuse existing stats collection and index creation info logic
    LOGGER.debug("Start building StatsCollector!");
    collectStatsAndIndexCreationInfo();
    LOGGER.info("Finished building StatsCollector!");
    LOGGER.info("Collected stats for {} documents", _totalDocs);
    Preconditions.checkState(_totalDocs > 0 || !_config.isFailOnEmptySegment(), "No record in data source");

    SegmentColumnarIndexCreator columnarIndexCreator = (SegmentColumnarIndexCreator) _indexCreator;
    try {
      // Initialize the index creation using the per-column statistics information
      columnarIndexCreator.init(_config, _totalDocs, _columnStatisticsMap, _tempIndexDir);

      LOGGER.info("Start building Index using columnar approach");
      long indexStartTime = System.nanoTime();

      if (columnarDataSource.isBatchScan()) {
        int indexedDocs = columnarDataSource.scanBatches((startDocId, columnReader) ->
            columnarIndexCreator.indexColumnBatch(columnReader.getColumnName(), columnReader, startDocId));
        Preconditions.checkState(indexedDocs == _totalDocs, "Expected %s documents, indexed %s", _totalDocs,
            indexedDocs);
      } else {
        Map<String, ColumnReader> columnReaders = columnarDataSource.getColumnReaders();
        for (String columnName : columns) {
          columnarIndexCreator.indexColumn(columnName, columnReaders.get(columnName));
        }
      }

      _totalIndexTimeNs = System.nanoTime() - indexStartTime;

      _incompleteRowsFound = columnarDataSource.getNumIncompleteDocs();
      _sanitizedRowsFound = columnarDataSource.getNumSanitizedDocs();
      reportRowCounts();

      LOGGER.info("Finished indexing using columnar approach in IndexCreator!");
      handlePostCreation();

      columnarIndexCreator.logColumnMajorBuildPathSummary();
    } catch (Exception e) {
      try {
        _indexCreator.close();
      } catch (Exception closeException) {
        LOGGER.error("Error closing index creator", closeException);
        // Add the close exception as suppressed to preserve both exceptions
        ExceptionUtils.suppress(closeException, e);
      }
      throw e;
    }
  }
}
