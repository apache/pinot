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
package org.apache.pinot.segment.local.segment.creator;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.ThrottledLogger;
import org.apache.pinot.segment.local.recordtransformer.RecordTransformerUtils;
import org.apache.pinot.segment.local.segment.creator.impl.stats.ColumnarSegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.SegmentCreationDataSource;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory.ColumnBatchConsumer;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.recordtransformer.RecordTransformer;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Segment creation data source that is based on one [ColumnReader] per physical column of a schema, taken from a
/// [ColumnReaderFactory]. Each column is served through a [NormalizedColumnReader], which applies the per-value
/// transformers of the row-major build to the values of the factory's reader, and reads a column the factory has no
/// reader for as `null` in every document. The segment is built column by column from the readers, so there is no
/// record reader.
///
/// Both passes of the build read the input in the same way: one whole column after the other through
/// [#getColumnReaders()], or, for a [BatchColumnReaderFactory] that supports it, all columns of one batch of documents
/// after the other through [#scanBatches] (see [#isBatchScan()]). A batch scan finds out the number of documents as it
/// goes, so creating the data source does not ask the factory for it.
///
/// The record-level transformers of the row-major build (see [RecordTransformerUtils#getRecordLevelTransformers]),
/// which read or change whole records, have no column-major counterpart: creating the data source for a table config
/// that needs one fails.
///
/// The factory and its readers stay owned by the caller. Not thread-safe: the readers share a rate-limited logger, so
/// they are read one at a time.
public class ColumnarSegmentCreationDataSource implements SegmentCreationDataSource {
  private static final Logger LOGGER = LoggerFactory.getLogger(ColumnarSegmentCreationDataSource.class);

  private final Map<String, NormalizedColumnReader> _columnReaders;
  // Number of documents of the whole columns, not set for a batch scan
  private final int _totalDocs;
  // Set for a batch scan, with the columns the input has
  @Nullable
  private final BatchColumnReaderFactory _batchFactory;
  private final Set<String> _batchColumns = new TreeSet<>();

  /// @param columnReaderFactory factory of the readers of the columns the input has
  /// @param tableConfig table config, which configures the per-value transformers
  /// @param schema schema whose physical columns are read
  /// @throws UnsupportedOperationException if the table config needs a record-level transformer
  /// @throws IllegalStateException if the reader of a whole column does not have the number of documents of the factory
  public ColumnarSegmentCreationDataSource(ColumnReaderFactory columnReaderFactory, TableConfig tableConfig,
      Schema schema) {
    checkNoRecordTransformers(tableConfig, schema);
    _batchFactory = columnReaderFactory instanceof BatchColumnReaderFactory batchFactory
        && batchFactory.supportsBatchScan()
        ? batchFactory
        : null;
    _totalDocs = _batchFactory == null ? columnReaderFactory.getTotalDocs() : 0;
    ThrottledLogger throttledLogger = new ThrottledLogger(LOGGER, tableConfig.getIngestionConfig());
    Set<String> columns = schema.getPhysicalColumnNames();
    _columnReaders = Maps.newHashMapWithExpectedSize(columns.size());
    for (String column : columns) {
      NormalizedColumnReader normalizedColumnReader =
          new NormalizedColumnReader(schema.getFieldSpecFor(column), tableConfig, schema, throttledLogger);
      _columnReaders.put(column, normalizedColumnReader);
      ColumnReader columnReader = columnReaderFactory.getColumnReader(column);
      if (_batchFactory != null) {
        if (columnReader != null) {
          _batchColumns.add(column);
        }
        continue;
      }
      if (columnReader != null) {
        Preconditions.checkState(columnReader.getTotalDocs() == _totalDocs,
            "ColumnReader totalDocs mismatch for column: %s. Expected: %s, got: %s", column, _totalDocs,
            columnReader.getTotalDocs());
      }
      normalizedColumnReader.setInput(columnReader, 0, _totalDocs);
    }
  }

  /// Rejects a table config that needs a record-level transformer of the row-major build, e.g. for ingestion
  /// transforms, transform functions of the schema, the derived columns of a timestamp index, a filter, or
  /// complex-type, enrichment, schema-conforming or source field configs. Building without them would write values or
  /// documents the row-major build does not.
  private static void checkNoRecordTransformers(TableConfig tableConfig, Schema schema) {
    List<RecordTransformer> recordTransformers = RecordTransformerUtils.getRecordLevelTransformers(tableConfig, schema);
    if (!recordTransformers.isEmpty()) {
      List<String> transformerNames =
          recordTransformers.stream().map(transformer -> transformer.getClass().getSimpleName()).toList();
      throw new UnsupportedOperationException(
          "Column-major segment build does not support record-level transformers " + transformerNames
              + " needed by table: " + tableConfig.getTableName());
    }
  }

  /// Returns the number of documents read so far that have a value that failed its conversion to the stored type or
  /// the time validation, which the row-major build counts as incomplete records.
  public int getNumIncompleteDocs() {
    return getNumDocs(NormalizedColumnReader::getIncompleteDocIds);
  }

  /// Returns the number of documents read so far that have a value the sanitization changed, which the row-major build
  /// counts as sanitized records.
  public int getNumSanitizedDocs() {
    return getNumDocs(NormalizedColumnReader::getSanitizedDocIds);
  }

  private int getNumDocs(Function<NormalizedColumnReader, RoaringBitmap> docIdsGetter) {
    RoaringBitmap docIds = new RoaringBitmap();
    for (NormalizedColumnReader columnReader : _columnReaders.values()) {
      docIds.or(docIdsGetter.apply(columnReader));
    }
    return docIds.getCardinality();
  }

  @Override
  public SegmentPreIndexStatsContainer gatherStats(StatsCollectorConfig statsCollectorConfig) {
    LOGGER.info("Gathering stats using columnar approach for {} columns", _columnReaders.size());
    return isBatchScan()
        ? new ColumnarSegmentPreIndexStatsContainer(statsCollectorConfig, this::scanBatches)
        : new ColumnarSegmentPreIndexStatsContainer(statsCollectorConfig, _totalDocs, getColumnReaders());
  }

  @Override
  public RecordReader getRecordReader() {
    // For columnar building, we don't use RecordReader
    // This method is required by the interface but should not be called in columnar mode
    throw new UnsupportedOperationException(
        "RecordReader not supported in columnar mode. Use getColumnReaders() instead.");
  }

  /// Returns whether the columns are read through [#scanBatches] instead of [#getColumnReaders()].
  public boolean isBatchScan() {
    return _batchFactory != null;
  }

  /// Returns the reader of each whole physical column of the schema, which serves the values in the form the segment
  /// stores them (see [NormalizedColumnReader]). Not for a batch scan, where the readers only serve one batch.
  public Map<String, ColumnReader> getColumnReaders() {
    Preconditions.checkState(_batchFactory == null, "Columns must be read through scanBatches()");
    return Collections.unmodifiableMap(_columnReaders);
  }

  /// Passes each physical column of the schema in each batch of the input to the consumer, as
  /// [BatchColumnReaderFactory#scanBatches] does, through a reader that serves the values in the form the segment
  /// stores them (see [NormalizedColumnReader]). A column the input does not have follows the last batch, as a single
  /// batch of all documents.
  ///
  /// @return the number of documents of the input
  public int scanBatches(ColumnBatchConsumer consumer)
      throws IOException {
    Preconditions.checkState(_batchFactory != null, "Columns must be read through getColumnReaders()");
    int totalDocs = _batchFactory.scanBatches(_batchColumns, (startDocId, columnReader) -> {
      NormalizedColumnReader normalizedColumnReader = _columnReaders.get(columnReader.getColumnName());
      normalizedColumnReader.setInput(columnReader, startDocId, columnReader.getTotalDocs());
      try {
        consumer.accept(startDocId, normalizedColumnReader);
      } finally {
        // The reader of a batch, and the values it serves, must not outlive the batch
        normalizedColumnReader.setInput(null, 0, 0);
      }
    });
    if (totalDocs > 0) {
      for (Map.Entry<String, NormalizedColumnReader> entry : _columnReaders.entrySet()) {
        if (!_batchColumns.contains(entry.getKey())) {
          NormalizedColumnReader normalizedColumnReader = entry.getValue();
          normalizedColumnReader.setInput(null, 0, totalDocs);
          consumer.accept(0, normalizedColumnReader);
        }
      }
    }
    return totalDocs;
  }
}
