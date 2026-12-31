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
package org.apache.pinot.plugin.inputformat.arrow;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory;
import org.apache.pinot.spi.data.readers.ColumnReader;


/// [BatchColumnReaderFactory] backed by an Apache Arrow IPC file on disk.
///
/// File-specialised companion to [ArrowColumnReaderFactory] (which takes a caller-managed reader): this class opens and
/// owns the file, the [org.apache.arrow.vector.ipc.ArrowFileReader], and a private allocator, all wrapped in a
/// [BatchedArrowFileSource], and closes them on [#close].
///
/// **Memory model — one record batch resident.** See [BatchedArrowFileSource] for the batch-bounded reading model.
/// [#scanBatches] serves all requested columns from the resident batch; the whole-column readers also share the same
/// cursor. A pathological single oversized batch is bounded by the allocator limit, which throws a catchable Arrow
/// `OutOfMemoryException` at the ceiling rather than exhausting the heap.
///
/// The constructor reads the schema and footer, not the record batches. A malformed record batch can therefore fail on
/// a later read or during segment building. The footer does not have the number of documents, so [#getTotalDocs()]
/// reads the batches that no earlier read or scan has loaded.
///
/// The file must remain unchanged across passes. See [BatchedArrowFileSource] for dictionary lookup and the lifetime of
/// decoded values.
///
/// This class is not thread-safe.
public class ArrowFileColumnReaderFactory implements BatchColumnReaderFactory {

  /// Matches [ArrowRecordReaderConfig#DEFAULT_ALLOCATOR_LIMIT] so users get the same memory ceiling whether they pick
  /// the row-major or column-major reader path.
  public static final long DEFAULT_ALLOCATOR_LIMIT = ArrowRecordReaderConfig.DEFAULT_ALLOCATOR_LIMIT;

  private final BatchedArrowFileSource _source;
  // One reader per requested column the file has, over the shared batch-bounded source.
  private final Map<String, ColumnReader> _columnReaders;

  public ArrowFileColumnReaderFactory(File dataFile, Set<String> columns)
      throws IOException {
    this(dataFile, columns, DEFAULT_ALLOCATOR_LIMIT, false);
  }

  /// @param dataFile the Arrow IPC file to read
  /// @param columns the columns to read; one that appears more than once in the file's schema is rejected with
  ///                [IllegalArgumentException]
  /// @param allocatorLimit limit in bytes of the private Arrow allocator
  /// @param extractRawTimeValues whether temporal columns surface raw epoch values rather than canonical JDK types,
  ///                             mirroring [ArrowRecordExtractorConfig#EXTRACT_RAW_TIME_VALUES] on the row-major path
  public ArrowFileColumnReaderFactory(File dataFile, Set<String> columns, long allocatorLimit,
      boolean extractRawTimeValues)
      throws IOException {
    _source = new BatchedArrowFileSource(dataFile, columns, allocatorLimit, extractRawTimeValues);
    Map<String, ColumnReader> columnReaders = Maps.newHashMapWithExpectedSize(columns.size());
    try {
      for (String column : columns) {
        if (_source.hasColumn(column)) {
          columnReaders.put(column, new BatchedArrowColumnReader(_source, column));
        }
      }
    } catch (RuntimeException e) {
      // The source already holds the file, reader, and allocator, and nothing else can release them.
      try {
        _source.close();
      } catch (IOException closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    _columnReaders = columnReaders;
  }

  @Override
  public int getTotalDocs() {
    try {
      return _source.getTotalDocs();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed reading the number of documents", e);
    }
  }

  @Nullable
  @Override
  public ColumnReader getColumnReader(String columnName) {
    return _columnReaders.get(columnName);
  }

  /// Batch scans read the file directly. Subclasses may customize the whole-column readers, so
  /// they must explicitly opt in if their batch scans expose the same values.
  @Override
  public boolean supportsBatchScan() {
    return getClass() == ArrowFileColumnReaderFactory.class;
  }

  @Override
  public int scanBatches(Set<String> columns, ColumnBatchConsumer consumer)
      throws IOException {
    int totalDocs = 0;
    for (int batch = 0; batch < _source.numBatches(); batch++) {
      int rows = _source.loadBatch(batch);
      if (rows == 0) {
        continue;
      }
      for (String column : columns) {
        Preconditions.checkState(_columnReaders.containsKey(column), "Failed to find column reader for column: %s",
            column);
        _source.visitColumn(column, totalDocs, consumer);
      }
      totalDocs = Math.addExact(totalDocs, rows);
    }
    return totalDocs;
  }

  long bytesRead() {
    return _source.bytesRead();
  }

  @Override
  public void close()
      throws IOException {
    // The source owns the file, reader, and allocator; closing it releases them (and any current batch's decoded
    // vectors). The per-column readers hold only a reference to it.
    _source.close();
  }
}
