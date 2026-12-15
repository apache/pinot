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
package org.apache.pinot.segment.local.realtime.converter.stats;

import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentCreationDataSource;
import org.apache.pinot.segment.spi.creator.SegmentPreIndexStatsContainer;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.roaringbitmap.RoaringBitmap;


/// Segment creation data source that is based on an in-memory realtime segment. The segment is built column by column
/// from the values of the mutable segment, so there is no record reader.
public class MutableSegmentCreationDataSource implements SegmentCreationDataSource {
  private final MutableSegment _mutableSegment;
  private final int[] _sortedDocIds;
  @Nullable
  private final String _sortedColumn;
  private final RoaringBitmap _validDocIds;

  public MutableSegmentCreationDataSource(MutableSegment mutableSegment, @Nullable int[] sortedDocIds,
      @Nullable String sortedColumn, @Nullable RoaringBitmap validDocIds) {
    _mutableSegment = mutableSegment;
    _sortedDocIds = sortedDocIds;
    _sortedColumn = sortedColumn;
    _validDocIds = validDocIds;
  }

  @Override
  public SegmentPreIndexStatsContainer gatherStats(StatsCollectorConfig statsCollectorConfig) {
    return new RealtimeSegmentStatsContainer(_mutableSegment, _sortedDocIds, _sortedColumn, _validDocIds,
        statsCollectorConfig);
  }

  @Override
  public RecordReader getRecordReader() {
    throw new UnsupportedOperationException("RecordReader not supported for a mutable segment");
  }

  /// Returns the mutable segment to build the segment from.
  public MutableSegment getMutableSegment() {
    return _mutableSegment;
  }

  /// Returns the order to write the documents in, `null` to keep the order of the mutable segment.
  @Nullable
  public int[] getSortedDocIds() {
    return _sortedDocIds;
  }

  /// Returns the documents to keep, `null` to keep all of them.
  @Nullable
  public RoaringBitmap getValidDocIds() {
    return _validDocIds;
  }
}
