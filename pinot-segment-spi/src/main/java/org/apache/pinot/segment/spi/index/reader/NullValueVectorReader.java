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
package org.apache.pinot.segment.spi.index.reader;

import java.io.IOException;
import org.apache.pinot.segment.spi.index.IndexReader;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


/// Reader interface to read from an underlying Null value vector. This is
/// primarily used to check if a particular column value corresponding to
/// a document ID is null or not.
public interface NullValueVectorReader extends IndexReader {

  /// Check if the given docId has a null value in the corresponding column
  ///
  /// @param docId specifies ID to check for nullability
  /// @return true if docId is absent (null). False otherwise
  boolean isNull(int docId);

  /// Returns the ids of the documents with a null value among the first `numDocs` documents, see [IndexReader].
  ImmutableRoaringBitmap getNullBitmap(int numDocs);

  /// Returns `true` when the column is known to contain no nulls. `false` does not assert the presence of nulls: it is
  /// also returned when the answer is unknown. For a mutable segment, `true` only covers the docs indexed before the
  /// call, because nulls can still be added.
  ///
  /// This method can be called before the segment is acquired, so implementations must neither read the index buffer
  /// nor compute the null bitmap to answer.
  default boolean isNonNull() {
    // TODO: Support this in readers that load the null bitmap lazily
    return false;
  }

  @Override
  default void close()
      throws IOException {
  }
}
