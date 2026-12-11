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

import com.google.common.collect.Maps;
import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;


/// [ColumnReaderFactory] backed by an Apache Arrow IPC file on disk.
///
/// File-specialised companion to [ArrowColumnReaderFactory] (which takes a caller-managed reader): this class opens and
/// owns the file, the [org.apache.arrow.vector.ipc.ArrowFileReader], and a private allocator, all wrapped in a
/// [BatchedArrowFileSource], and closes them on [#close].
///
/// **Memory model — one record batch resident.** See [BatchedArrowFileSource] for the batch-bounded reading model and
/// its read-amplification trade-off; the per-column [BatchedArrowColumnReader]s created here share that source's single
/// batch cursor. A pathological single oversized batch is bounded by the allocator limit, which throws a catchable
/// Arrow `OutOfMemoryException` at the ceiling rather than exhausting the heap.
///
/// Dictionary-encoded columns are supported; see [BatchedArrowFileSource] for how each batch is decoded against its
/// bound dictionary.
///
/// This class is not thread-safe.
public class ArrowFileColumnReaderFactory implements ColumnReaderFactory {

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
  /// @param columns the columns to read
  /// @param allocatorLimit limit in bytes of the private Arrow allocator
  /// @param extractRawTimeValues whether temporal columns surface raw epoch values rather than canonical JDK types,
  ///                             mirroring [ArrowRecordExtractorConfig#EXTRACT_RAW_TIME_VALUES] on the row-major path
  public ArrowFileColumnReaderFactory(File dataFile, Set<String> columns, long allocatorLimit,
      boolean extractRawTimeValues)
      throws IOException {
    _source = new BatchedArrowFileSource(dataFile, allocatorLimit, extractRawTimeValues);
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
    return _source.getTotalDocs();
  }

  @Nullable
  @Override
  public ColumnReader getColumnReader(String columnName) {
    return _columnReaders.get(columnName);
  }

  @Override
  public void close()
      throws IOException {
    // The source owns the file, reader, and allocator; closing it releases them (and any current batch's decoded
    // vectors). The per-column readers hold only a reference to it.
    _source.close();
  }
}
