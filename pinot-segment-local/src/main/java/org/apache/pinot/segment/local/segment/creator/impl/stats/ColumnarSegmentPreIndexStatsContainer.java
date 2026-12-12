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
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.FieldIndexConfigsUtil;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.utils.PinotDataType;


/// [SegmentPreIndexStatsContainer] that collects column statistics directly from [ColumnReader] instances — one column
/// at a time via the reader's sequential (rewind + next)
/// contract — rather than row by row. For a columnar source this keeps peak working memory to a single
/// column (or, for a batch-bounded reader, a single batch) instead of holding the whole row set, at
/// the cost of re-reading the source once per column. The values feed the same underlying collectors
/// as the row-based `SegmentPreIndexStatsCollectorImpl`.
///
/// The readers serve the values in the form the segment stores them, as the readers of
/// `ColumnarSegmentCreationDataSource` do, and the values are collected as served: [ColumnReader#getValue(int)] returns
/// the value to collect for every document, the default null value of a null document included.
public class ColumnarSegmentPreIndexStatsContainer implements SegmentPreIndexStatsContainer {
  private final Map<String, ColumnStatistics> _columnStatisticsMap;
  private final int _totalDocCount;

  public ColumnarSegmentPreIndexStatsContainer(StatsCollectorConfig statsCollectorConfig,
      Map<String, ColumnReader> columnReaders) {
    _totalDocCount = resolveTotalDocs(columnReaders);

    Schema schema = statsCollectorConfig.getSchema();
    Collection<FieldSpec> fieldSpecs = schema.getAllFieldSpecs();
    _columnStatisticsMap = Maps.newHashMapWithExpectedSize(fieldSpecs.size());
    if (_totalDocCount == 0) {
      buildEmptyStatistics(statsCollectorConfig, fieldSpecs);
    } else {
      collectColumnStatistics(statsCollectorConfig, schema, fieldSpecs, columnReaders);
    }
  }

  /// Validate that every reader agrees on the doc count and return it (throws if there are none).
  private static int resolveTotalDocs(Map<String, ColumnReader> columnReaders) {
    int totalDocs = -1;
    for (ColumnReader columnReader : columnReaders.values()) {
      if (totalDocs < 0) {
        totalDocs = columnReader.getTotalDocs();
      } else {
        Preconditions.checkState(columnReader.getTotalDocs() == totalDocs,
            "ColumnReader totalDocs mismatch for column: %s. Expected: %s, got: %s", columnReader.getColumnName(),
            totalDocs, columnReader.getTotalDocs());
      }
    }
    Preconditions.checkState(totalDocs >= 0, "Total docs must not be negative, got: %s", totalDocs);
    return totalDocs;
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

  private void collectColumnStatistics(StatsCollectorConfig statsCollectorConfig, Schema schema,
      Collection<FieldSpec> fieldSpecs, Map<String, ColumnReader> columnReaders) {
    Map<String, FieldIndexConfigs> indexConfigsByCol =
        FieldIndexConfigsUtil.createIndexConfigsByColName(statsCollectorConfig.getTableConfig(), schema);
    for (FieldSpec fieldSpec : fieldSpecs) {
      if (fieldSpec.isVirtualColumn()) {
        continue;
      }
      String columnName = fieldSpec.getName();
      AbstractColumnStatisticsCollector statsCollector =
          StatsCollectorUtil.createStatsCollector(columnName, fieldSpec, indexConfigsByCol.get(columnName),
              statsCollectorConfig);
      ColumnReader columnReader = columnReaders.get(columnName);
      Preconditions.checkState(columnReader != null, "Failed to find column reader for column: %s", columnName);
      collectColumn(columnName, columnReader, statsCollector);
      statsCollector.seal();
      _columnStatisticsMap.put(columnName, statsCollector);
    }
  }

  /// Consumes one column by document ID and feeds each value to its collector. A single-value column whose reader
  /// serves a primitive through its typed accessor ([ColumnReader#getValueType()]) is read through that accessor, which
  /// avoids boxing each value; a null document is still collected through [ColumnReader#getValue(int)].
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
}
