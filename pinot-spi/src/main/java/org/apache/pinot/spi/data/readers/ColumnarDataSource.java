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
package org.apache.pinot.spi.data.readers;

import java.io.Closeable;
import java.io.IOException;
import java.util.Set;
import javax.annotation.Nullable;
import org.roaringbitmap.RoaringBitmap;


/// One input (a Pinot segment, an Arrow or Parquet file, ...) that can be scanned column-wise any number of times.
///
/// Each [#createColumnReaderFactory(Set, boolean)] call opens an independent scan over a chosen set of columns, so
/// different processing stages or threads can read the same input, and even the same column, without interfering with
/// each other.
public interface ColumnarDataSource extends Closeable {

  /// Returns the total number of documents (rows) in this data source.
  ///
  /// @return the total document count
  int getTotalDocs();

  /// Opens a scan over the given columns of this data source. The returned factory is ready to use and must be closed
  /// by the caller; it is independent of every other factory created from this data source.
  ///
  /// @param columns the columns to read; the ones that do not exist in this data source get no reader
  /// @param randomAccess `false` when the readers are traversed by ascending document id, which lets a source that
  ///                     reads in batches keep only the current batch in memory (see [ColumnReaderFactory] for when a
  ///                     reader must be rewound first); `true` when the readers are read at arbitrary document ids,
  ///                     which may hold the requested columns in memory as a whole
  /// @throws IOException if an I/O error occurs while opening the scan
  ColumnReaderFactory createColumnReaderFactory(Set<String> columns, boolean randomAccess)
      throws IOException;

  /// Returns a string description of the underlying data source.
  ///
  /// This typically includes information such as the file name, path, or other identifiers
  /// that help identify the source of the data.
  ///
  /// @return a description of the underlying source (e.g., file name)
  String toString();

  /// Returns the valid document IDs bitmap for this data source.
  /// Documents not in this bitmap will be filtered out during processing.
  ///
  /// This is used for scenarios like upsert compaction where only valid (non-obsolete)
  /// documents should be processed.
  ///
  /// @return RoaringBitmap of valid doc IDs, or null if all docs are valid
  @Nullable
  default RoaringBitmap getValidDocIds() {
    return null;
  }
}
