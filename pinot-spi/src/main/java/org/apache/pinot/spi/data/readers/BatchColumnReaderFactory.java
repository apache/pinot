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

import java.io.IOException;
import java.util.Set;


/// Optional access to a columnar source in repeatable, ordered batches. Scans are synchronous and must not
/// overlap each other or reads through the factory's whole-column readers.
///
/// A scan returns the number of documents, so its consumer does not need [#getTotalDocs()], which may have to read the
/// whole source when the source does not store the number.
public interface BatchColumnReaderFactory extends ColumnReaderFactory {

  /// Whether a consumer can use [#scanBatches] instead of [#getColumnReader(String)] for this factory.
  /// Both traversals must expose the same logical column values at the same global document IDs.
  default boolean supportsBatchScan() {
    return true;
  }

  /// For each nonempty batch in source order, visit every requested column before advancing.
  /// Rows start at document zero on each scan. All columns of a batch cover the same rows. Repeated
  /// scans (e.g. statistics then indexing) must yield the same values, row order and global document
  /// IDs, but need not use the same batch boundaries.
  /// @param columns columns to visit, which must be columns [#getColumnReader(String)] has a reader for; none when only
  ///                the number of rows is needed
  /// @return the total number of rows visited
  int scanBatches(Set<String> columns, ColumnBatchConsumer consumer)
      throws IOException;

  @FunctionalInterface
  interface ColumnBatchConsumer {
    /// The reader uses zero-based row IDs within this batch and is valid only during this call.
    /// The factory owns it; consumers must not retain or close it.
    /// @param startDocId segment document ID of row zero in this batch
    void accept(int startDocId, ColumnReader reader)
        throws IOException;
  }
}
