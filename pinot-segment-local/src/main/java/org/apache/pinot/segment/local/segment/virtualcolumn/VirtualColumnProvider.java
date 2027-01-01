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
package org.apache.pinot.segment.local.segment.virtualcolumn;

import javax.annotation.Nullable;
import org.apache.pinot.segment.local.segment.index.datasource.ImmutableDataSource;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.column.ColumnIndexContainer;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;


/// Virtual column provider interface, which is used to instantiate the various components (dictionary, reader, etc)
/// that comprise a proper column.
public interface VirtualColumnProvider {

  ForwardIndexReader<?> buildForwardIndex(VirtualColumnContext context);

  /// Returns the dictionary of the virtual column, or `null` when the column has none, such as a MAP column.
  @Nullable
  Dictionary buildDictionary(VirtualColumnContext context);

  /// Returns the inverted index of the virtual column, or `null` when the column has none, such as a MAP column.
  @Nullable
  InvertedIndexReader<?> buildInvertedIndex(VirtualColumnContext context);

  ColumnMetadata buildMetadata(VirtualColumnContext context);

  /// Returns the null value vector of the virtual column, or `null` when the column has no null value.
  ///
  /// Virtual columns almost always carry a real value for every document, hence the default. A provider whose value
  /// can be genuinely unavailable must override this, otherwise the placeholder stored in the forward index is
  /// indistinguishable from a real value once null handling is enabled.
  @Nullable
  default NullValueVectorReader buildNullValueVector(VirtualColumnContext context) {
    return null;
  }

  default ColumnIndexContainer buildColumnIndexContainer(VirtualColumnContext context) {
    return new VirtualColumnIndexContainer(buildForwardIndex(context), buildInvertedIndex(context),
        buildDictionary(context), buildNullValueVector(context));
  }

  default DataSource buildDataSource(VirtualColumnContext context) {
    return new ImmutableDataSource(buildMetadata(context), buildColumnIndexContainer(context));
  }
}
