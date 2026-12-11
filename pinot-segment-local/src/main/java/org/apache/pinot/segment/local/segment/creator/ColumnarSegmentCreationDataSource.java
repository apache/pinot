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

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.segment.creator.impl.stats.ColumnarSegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.SegmentCreationDataSource;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// SegmentCreationDataSource implementation that uses ColumnReaderFactory for columnar data access.
///
/// This data source enables columnar segment building by providing access to column readers
/// instead of row-based record readers. It supports:
///
/// - Columnar statistics collection
/// - Column-wise data access through ColumnReaderFactory
/// - Efficient handling of new columns with default values
/// - Data type conversions during schema evolution
public class ColumnarSegmentCreationDataSource implements SegmentCreationDataSource, Closeable {
  private static final Logger LOGGER = LoggerFactory.getLogger(ColumnarSegmentCreationDataSource.class);

  private final Map<String, ColumnReader> _columnReaders;
  @Nullable
  private final BatchColumnReaderFactory _batchFactory;

  /// Create a ColumnarSegmentCreationDataSource.
  ///
  /// @param columnReaders Map of column name to ColumnReader instances
  public ColumnarSegmentCreationDataSource(Map<String, ColumnReader> columnReaders) {
    _columnReaders = columnReaders;
    _batchFactory = null;
  }

  /// The initialized factory remains owned by its caller. Choose one traversal for both build passes.
  public ColumnarSegmentCreationDataSource(ColumnReaderFactory factory)
      throws IOException {
    _columnReaders = factory.getAllColumnReaders();
    _batchFactory = !_columnReaders.isEmpty() && factory instanceof BatchColumnReaderFactory batchFactory
        && batchFactory.supportsBatchScan()
        ? batchFactory
        : null;
  }

  @Override
  public SegmentPreIndexStatsContainer gatherStats(StatsCollectorConfig statsCollectorConfig) {
    LOGGER.info("Gathering stats using columnar approach for {} columns", _columnReaders.size());
    if (_batchFactory != null) {
      return new ColumnarSegmentPreIndexStatsContainer(statsCollectorConfig, _batchFactory);
    }
    return new ColumnarSegmentPreIndexStatsContainer(statsCollectorConfig, _columnReaders);
  }

  @Override
  public RecordReader getRecordReader() {
    // For columnar building, we don't use RecordReader
    // This method is required by the interface but should not be called in columnar mode
    throw new UnsupportedOperationException(
        "RecordReader not supported in columnar mode. Use getColumnReaders() instead.");
  }

  /// Get all column readers.
  ///
  /// @return Map of column name to ColumnReader
  public Map<String, ColumnReader> getColumnReaders() {
    return _columnReaders;
  }

  @Nullable
  public BatchColumnReaderFactory getBatchFactory() {
    return _batchFactory;
  }

  @Override
  public void close()
      throws IOException {
    for (ColumnReader columnReader : _columnReaders.values()) {
      columnReader.close();
    }
  }
}
