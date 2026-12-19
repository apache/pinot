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
package org.apache.pinot.segment.local.segment.readers;

import com.google.common.collect.Maps;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// [ColumnReaderFactory] over an immutable Pinot segment.
///
/// Creates one [PinotSegmentColumnReaderImpl] per requested column that the segment physically stores; a requested
/// column the segment does not have gets no reader. An empty segment has no indexes to read, so none of its columns
/// gets one. The readers support random access. The segment stays owned by the caller: [#close()] releases the readers
/// only.
///
/// This class is not thread-safe.
public class PinotSegmentColumnReaderFactory implements ColumnReaderFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(PinotSegmentColumnReaderFactory.class);

  private final int _totalDocs;
  private final Map<String, ColumnReader> _columnReaders;

  /// @param indexSegment the segment to read from
  /// @param columns the columns to read
  /// @param skipDefaultNullValues whether a null value is read as `null` (`true`) or as the default value stored in
  ///                              the segment (`false`)
  public PinotSegmentColumnReaderFactory(IndexSegment indexSegment, Set<String> columns,
      boolean skipDefaultNullValues) {
    _totalDocs = indexSegment.getSegmentMetadata().getTotalDocs();
    Set<String> segmentColumns = _totalDocs > 0 ? indexSegment.getPhysicalColumnNames() : Set.of();
    _columnReaders = Maps.newHashMapWithExpectedSize(columns.size());
    try {
      for (String column : columns) {
        if (segmentColumns.contains(column)) {
          _columnReaders.put(column, new PinotSegmentColumnReaderImpl(indexSegment, column, skipDefaultNullValues));
        }
      }
    } catch (RuntimeException e) {
      // The caller gets no factory to close, so release the readers created so far.
      closeColumnReaders();
      throw e;
    }
  }

  @Override
  public int getTotalDocs() {
    return _totalDocs;
  }

  @Nullable
  @Override
  public ColumnReader getColumnReader(String columnName) {
    return _columnReaders.get(columnName);
  }

  @Override
  public void close() {
    closeColumnReaders();
  }

  private void closeColumnReaders() {
    for (ColumnReader columnReader : _columnReaders.values()) {
      try {
        columnReader.close();
      } catch (IOException e) {
        LOGGER.warn("Error closing column reader for column: {}", columnReader.getColumnName(), e);
      }
    }
    _columnReaders.clear();
  }
}
