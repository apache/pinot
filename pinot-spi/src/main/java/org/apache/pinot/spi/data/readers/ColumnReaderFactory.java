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
import javax.annotation.Nullable;


/// A column-wise scan over one input (a Pinot segment, an Arrow or Parquet file, ...), usually restricted to the
/// columns chosen when the scan is opened.
///
/// A factory is ready to use once created, either through its implementation's constructor or through
/// [ColumnarDataSource#createColumnReaderFactory(java.util.Set, boolean)]. It holds whatever the scan shares across
/// columns (file handles, allocators, the currently loaded batch), and hands out one [ColumnReader] per column. The
/// readers are owned by the factory: they stay valid until [#close()], which releases them together with the shared
/// resources.
///
/// Readers of one factory may share scan state such as the currently loaded batch. In a sequential scan they may share
/// one forward position: they can be read together by ascending document id, but a reader that starts over, or starts
/// after another reader of the factory has moved on, must first be reset with [ColumnReader#rewind()], which may
/// restart every reader of the factory. Two independent traversals of the same input (e.g. from different processing
/// stages or threads) need two factories. Implementations are not required to be thread-safe.
public interface ColumnReaderFactory extends Closeable {

  /// Returns the number of documents in the input. Every reader of this factory reports the same value through
  /// [ColumnReader#getTotalDocs()].
  int getTotalDocs();

  /// Returns the reader of the given column, or `null` when the column does not exist in the input. A factory opened
  /// over a chosen set of columns may also return `null` for a column outside that set. Repeated calls return the same
  /// reader.
  @Nullable
  ColumnReader getColumnReader(String columnName);
}
