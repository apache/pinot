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
package org.apache.pinot.segment.local.segment.index.loader;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Column;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Repairs the total number of entries of raw multi-value columns in realtime segments sealed before #20448, which
/// recorded the number of docs instead of the number of values. Readers of the column metadata, such as the data
/// source value count used by vector search and the index creators that size their buffers from it (range index,
/// bloom filter), would otherwise keep seeing the stale count.
///
/// Every multi-value doc holds at least one value (an empty array is replaced by the default null value), so a count
/// equal to the number of docs is only correct when no doc holds more than one value. A column whose count equals
/// the number of docs while its max number of multi-values is above one is therefore stale, which can be detected
/// from the metadata alone, and a repaired column is not detected again.
///
/// Not thread safe; it runs inside segment preprocessing, which holds the segment directory writer.
public class MultiValueEntryCountRepair {
  private static final Logger LOGGER = LoggerFactory.getLogger(MultiValueEntryCountRepair.class);

  private MultiValueEntryCountRepair() {
  }

  /// Returns the raw multi-value columns whose total number of entries is stale.
  public static List<String> getColumnsToRepair(SegmentMetadata segmentMetadata, SegmentDirectory.Reader reader) {
    List<String> columns = new ArrayList<>();
    for (Map.Entry<String, ColumnMetadata> entry : segmentMetadata.getColumnMetadataMap().entrySet()) {
      ColumnMetadata columnMetadata = entry.getValue();
      if (!columnMetadata.isSingleValue() && isRawForwardIndex(columnMetadata)
          && columnMetadata.getMaxNumberOfMultiValues() > 1
          && columnMetadata.getTotalNumberOfEntries() == columnMetadata.getTotalDocs()
          && reader.hasIndexFor(entry.getKey(), StandardIndexes.forward())) {
        columns.add(entry.getKey());
      }
    }
    return columns;
  }

  /// Counts the values of each column returned by [#getColumnsToRepair] and writes the counts to the segment
  /// metadata, which is reloaded when any count changes.
  public static void repair(SegmentDirectory segmentDirectory, SegmentDirectory.Writer writer)
      throws Exception {
    SegmentMetadata segmentMetadata = segmentDirectory.getSegmentMetadata();
    Map<String, String> metadataProperties = new HashMap<>();
    for (String column : getColumnsToRepair(segmentMetadata, writer)) {
      ColumnMetadata columnMetadata = segmentMetadata.getColumnMetadataFor(column);
      int numValues = countValues(writer, columnMetadata);
      if (numValues != columnMetadata.getTotalNumberOfEntries()) {
        LOGGER.info("Correcting total number of entries from {} to {} for segment: {}, column: {}",
            columnMetadata.getTotalNumberOfEntries(), numValues, segmentMetadata.getName(), column);
        metadataProperties.put(Column.getKeyFor(column, Column.TOTAL_NUMBER_OF_ENTRIES), String.valueOf(numValues));
      }
    }
    if (!metadataProperties.isEmpty()) {
      SegmentMetadataUtils.updateMetadataProperties(segmentDirectory, metadataProperties);
    }
  }

  private static boolean isRawForwardIndex(ColumnMetadata columnMetadata) {
    EncodingType encoding = columnMetadata.getForwardIndexEncoding();
    return encoding != null ? encoding == EncodingType.RAW : !columnMetadata.hasDictionary();
  }

  private static int countValues(SegmentDirectory.Writer writer, ColumnMetadata columnMetadata)
      throws Exception {
    int numDocs = columnMetadata.getTotalDocs();
    // Raw forward index readers do not read any index config
    try (ForwardIndexReader reader = StandardIndexes.forward().getReaderFactory()
        .createIndexReader(writer, FieldIndexConfigs.EMPTY, columnMetadata);
        ForwardIndexReaderContext readerContext = reader.createContext()) {
      long numValues = 0;
      for (int docId = 0; docId < numDocs; docId++) {
        numValues += reader.getNumValuesMV(docId, readerContext);
      }
      return Math.toIntExact(numValues);
    }
  }
}
