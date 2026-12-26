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

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;


/// [ColumnReaderFactory] backed by a caller-managed [ArrowReader].
///
/// The caller supplies an already-open [ArrowReader] (any subclass — `ArrowFileReader`, `ArrowStreamReader`, or a
/// custom subclass that yields in-process record batches) plus the [BufferAllocator] the reader was opened against.
/// The constructor reads the reader to its end: per-column accumulator vectors are allocated against that allocator and
/// concatenated from the reader's batches via [ArrowAccumulators], then exposed as one
/// [ArrowColumnReader] per accumulator. The requested columns are therefore held in memory as a whole, and the readers
/// support random access.
///
/// **Ownership:** the supplied [ArrowReader] and [BufferAllocator] are owned by the caller and are NOT closed by this
/// factory. The per-column accumulator vectors ARE owned by the factory and are released on [#close]. For the
/// file-backed convenience that opens and owns its own reader and allocator, see [ArrowFileColumnReaderFactory].
///
/// This class is not thread-safe.
public class ArrowColumnReaderFactory implements ColumnReaderFactory {
  private final int _totalDocs;
  private final Map<String, FieldVector> _accumulatorVectors;
  private final Map<String, ColumnReader> _columnReaders;

  public ArrowColumnReaderFactory(ArrowReader reader, BufferAllocator allocator, Set<String> columns)
      throws IOException {
    this(reader, allocator, columns, false);
  }

  /// @param reader caller-managed Arrow reader (e.g. `ArrowStreamReader` over a byte buffer, or a custom reader
  ///               yielding pre-populated record batches); read to its end here and not closed by this factory
  /// @param allocator caller-managed Arrow allocator used for the per-column accumulator allocations, whose sizing is
  ///                  the caller's responsibility; not closed by this factory
  /// @param columns the columns to read; one that appears more than once in the reader's schema is rejected with
  ///                [IllegalArgumentException]
  /// @param extractRawTimeValues whether temporal columns surface raw epoch values rather than canonical JDK types,
  ///                             mirroring [ArrowRecordExtractorConfig#EXTRACT_RAW_TIME_VALUES] on the row-major path
  public ArrowColumnReaderFactory(ArrowReader reader, BufferAllocator allocator, Set<String> columns,
      boolean extractRawTimeValues)
      throws IOException {
    ArrowAccumulators.Result result = ArrowAccumulators.populate(reader, allocator, columns, extractRawTimeValues);
    _totalDocs = result.totalDocs();
    _accumulatorVectors = result.accumulators();
    _columnReaders = result.readers();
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
  public void close()
      throws IOException {
    // The reader and the allocator are caller-owned; only release the accumulator vectors we created.
    IOException accumulatorCloseFailure = ArrowAccumulators.closeAll(_accumulatorVectors);
    if (accumulatorCloseFailure != null) {
      throw accumulatorCloseFailure;
    }
  }
}
