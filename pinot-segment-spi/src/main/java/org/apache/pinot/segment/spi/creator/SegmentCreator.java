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
package org.apache.pinot.segment.spi.creator;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.Serializable;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.roaringbitmap.RoaringBitmap;


/// Interface for segment creators, which create an index over a set of rows and writes the resulting index to disk.
/// NOTE: this interface is, in practice, meant only for single-column indexes because of the implicit requirement of
/// handling both indexRow() and indexColumn() methods.
public interface SegmentCreator extends Closeable, Serializable {

  /// Initializes the segment creation.
  void init(SegmentGeneratorConfig config, int totalDocs, TreeMap<String, ColumnStatistics> columnStatisticsMap,
      File outDir)
      throws Exception;

  /// Adds a row to the index.
  ///
  /// @param row The row to index.
  void indexRow(GenericRow row)
      throws IOException;

  /// Adds a column to the index.
  ///
  /// @param columnName - The name of the column being added to.
  /// @param sortedDocIds - If not null, then this provides the sorted order of documents.
  /// @param segment - Used to get the values of the column.
  /// @param validDocIds - If not null, then will only iterate over valid doc ids and skip invalid doc ids.
  ///                      When null, all documents in the segment will be processed.
  void indexColumn(String columnName, @Nullable int[] sortedDocIds, IndexSegment segment,
      @Nullable RoaringBitmap validDocIds)
      throws IOException;

  /// Adds a column to the index from a [ColumnReader], read by ascending document id. The reader serves the values in
  /// the form the segment stores them: [ColumnReader#getValue(int)] returns the value to index for every document, the
  /// default null value of a null document included, and [ColumnReader#isNull(int)] marks the documents to record in
  /// the null value vector.
  ///
  /// @param columnName - The name of the column being added to.
  /// @param columnReader - Serves the values of the column.
  void indexColumn(String columnName, ColumnReader columnReader)
      throws IOException;

  String getSegmentName();

  /// Seals and creates the final segment in outDir provided in init().
  /// This method is supposed to
  /// 1. flush all column indexes to disk
  /// 2. generate the segment name
  /// 3. convert the segment to the final format
  /// 4. build other indexes (startree index, etc.) if needed.
  /// 5. persist the segment metadata and creation info files.
  ///
  /// @throws Exception If finalization fails
  void seal()
      throws Exception;
}
