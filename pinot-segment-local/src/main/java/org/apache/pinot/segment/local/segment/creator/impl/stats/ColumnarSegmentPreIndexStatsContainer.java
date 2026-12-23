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
package org.apache.pinot.segment.local.segment.creator.impl.stats;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.FieldIndexConfigsUtil;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory.ColumnBatchConsumer;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.utils.PinotDataType;


/// [SegmentPreIndexStatsContainer] that collects column statistics directly from [ColumnReader] instances rather than
/// row by row: either one whole column at a time, or all columns of one batch of documents at a time. The values feed
/// the same underlying collectors as the row-based `SegmentPreIndexStatsCollectorImpl`.
///
/// The readers serve the values in the form the segment stores them, as the readers of
/// `ColumnarSegmentCreationDataSource` do, and the values are collected as served: [ColumnReader#getValue(int)] returns
/// the value to collect for every document, the default null value of a null document included.
public class ColumnarSegmentPreIndexStatsContainer implements SegmentPreIndexStatsContainer {
  private final Map<String, ColumnStatistics> _columnStatisticsMap;
  private final int _totalDocCount;

  /// Collects the statistics one whole column at a time.
  ///
  /// @param totalDocs number of documents of every reader
  /// @param columnReaders reader of each physical column of the schema
  public ColumnarSegmentPreIndexStatsContainer(StatsCollectorConfig statsCollectorConfig, int totalDocs,
      Map<String, ColumnReader> columnReaders) {
    _totalDocCount = totalDocs;

    Collection<FieldSpec> fieldSpecs = statsCollectorConfig.getSchema().getAllFieldSpecs();
    _columnStatisticsMap = Maps.newHashMapWithExpectedSize(fieldSpecs.size());
    if (_totalDocCount == 0) {
      buildEmptyStatistics(statsCollectorConfig, fieldSpecs);
    } else {
      forEachCollector(statsCollectorConfig, (columnName, statsCollector) -> {
        ColumnReader columnReader = columnReaders.get(columnName);
        Preconditions.checkState(columnReader != null, "Failed to find column reader for column: %s", columnName);
        collectColumn(columnName, columnReader, statsCollector);
        statsCollector.seal();
        _columnStatisticsMap.put(columnName, statsCollector);
      });
    }
  }

  /// Collects the statistics of all columns of one batch at a time, so every collector stays open until the last batch.
  ///
  /// @param batchScan scan over each physical column of the schema
  public ColumnarSegmentPreIndexStatsContainer(StatsCollectorConfig statsCollectorConfig, BatchScan batchScan) {
    Collection<FieldSpec> fieldSpecs = statsCollectorConfig.getSchema().getAllFieldSpecs();
    Map<String, AbstractColumnStatisticsCollector> statsCollectors =
        Maps.newHashMapWithExpectedSize(fieldSpecs.size());
    try {
      _totalDocCount = batchScan.scan((startDocId, columnReader) -> {
        if (statsCollectors.isEmpty()) {
          forEachCollector(statsCollectorConfig, statsCollectors::put);
        }
        String columnName = columnReader.getColumnName();
        collectColumn(columnName, columnReader, statsCollectors.get(columnName));
      });
    } catch (IOException e) {
      throw new UncheckedIOException("Failed reading column batches for segment statistics", e);
    }
    _columnStatisticsMap = Maps.newHashMapWithExpectedSize(fieldSpecs.size());
    if (_totalDocCount == 0) {
      buildEmptyStatistics(statsCollectorConfig, fieldSpecs);
    } else {
      statsCollectors.values().forEach(AbstractColumnStatisticsCollector::seal);
      _columnStatisticsMap.putAll(statsCollectors);
    }
  }

  /// Zero-doc segment: every non-virtual column gets empty statistics, mirroring the row-major path.
  private void buildEmptyStatistics(StatsCollectorConfig statsCollectorConfig, Collection<FieldSpec> fieldSpecs) {
    for (FieldSpec fieldSpec : fieldSpecs) {
      if (!fieldSpec.isVirtualColumn()) {
        String columnName = fieldSpec.getName();
        PartitionFunction partitionFunction = statsCollectorConfig.getPartitionFunction(columnName);
        Set<Integer> partitions = partitionFunction != null ? Set.of() : null;
        _columnStatisticsMap.put(columnName, new EmptyColumnStatistics(fieldSpec, partitionFunction, partitions));
      }
    }
  }

  private static void forEachCollector(StatsCollectorConfig statsCollectorConfig,
      BiConsumer<String, AbstractColumnStatisticsCollector> consumer) {
    Schema schema = statsCollectorConfig.getSchema();
    Map<String, FieldIndexConfigs> indexConfigsByCol =
        FieldIndexConfigsUtil.createIndexConfigsByColName(statsCollectorConfig.getTableConfig(), schema);
    for (FieldSpec fieldSpec : schema.getAllFieldSpecs()) {
      if (fieldSpec.isVirtualColumn()) {
        continue;
      }
      String columnName = fieldSpec.getName();
      AbstractColumnStatisticsCollector statsCollector =
          StatsCollectorUtil.createStatsCollector(columnName, fieldSpec, indexConfigsByCol.get(columnName),
              statsCollectorConfig);
      consumer.accept(columnName, statsCollector);
    }
  }

  /// Consumes one column, or one batch of it, by document ID and feeds each value to its collector. A single-value
  /// column whose reader serves a primitive through its typed accessor ([ColumnReader#getValueType()]) is read through
  /// that accessor, which avoids boxing each value; a null document is still collected through
  /// [ColumnReader#getValue(int)].
  private static void collectColumn(String columnName, ColumnReader columnReader,
      AbstractColumnStatisticsCollector statsCollector) {
    try {
      // The readers of one factory may share a forward scan position that the previous column has moved on.
      columnReader.rewind();
      int numDocs = columnReader.getTotalDocs();
      PinotDataType valueType = columnReader.getValueType();
      if (valueType != null && collectPrimitive(valueType, columnReader, statsCollector, numDocs)) {
        return;
      }
      for (int docId = 0; docId < numDocs; docId++) {
        statsCollector.collect(columnReader.getValue(docId));
      }
    } catch (IOException e) {
      throw new RuntimeException("Caught exception collecting stats for column: " + columnName, e);
    }
  }

  /// Collects a single-value column through the typed accessor of the given value type, without boxing each value.
  /// Returns `false`, without reading any value, when the type is not INT / LONG / FLOAT / DOUBLE.
  private static boolean collectPrimitive(PinotDataType valueType, ColumnReader columnReader,
      AbstractColumnStatisticsCollector statsCollector, int numDocs)
      throws IOException {
    switch (valueType) {
      case INT:
        for (int docId = 0; docId < numDocs; docId++) {
          if (columnReader.isNull(docId)) {
            statsCollector.collect(columnReader.getValue(docId));
          } else {
            statsCollector.collect(columnReader.getInt(docId));
          }
        }
        return true;
      case LONG:
        for (int docId = 0; docId < numDocs; docId++) {
          if (columnReader.isNull(docId)) {
            statsCollector.collect(columnReader.getValue(docId));
          } else {
            statsCollector.collect(columnReader.getLong(docId));
          }
        }
        return true;
      case FLOAT:
        for (int docId = 0; docId < numDocs; docId++) {
          if (columnReader.isNull(docId)) {
            statsCollector.collect(columnReader.getValue(docId));
          } else {
            statsCollector.collect(columnReader.getFloat(docId));
          }
        }
        return true;
      case DOUBLE:
        for (int docId = 0; docId < numDocs; docId++) {
          if (columnReader.isNull(docId)) {
            statsCollector.collect(columnReader.getValue(docId));
          } else {
            statsCollector.collect(columnReader.getDouble(docId));
          }
        }
        return true;
      default:
        return false;
    }
  }

  @Override
  public ColumnStatistics getColumnProfileFor(String column) {
    return _columnStatisticsMap.get(column);
  }

  @Override
  public int getTotalDocCount() {
    return _totalDocCount;
  }

  /// Passes each column in each batch of the input to the consumer and returns the number of documents of the input.
  @FunctionalInterface
  public interface BatchScan {
    int scan(ColumnBatchConsumer consumer)
        throws IOException;
  }
}
