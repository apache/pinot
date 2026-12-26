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
package org.apache.pinot.core.data.manager.offline;

import com.google.common.annotations.VisibleForTesting;
import it.unimi.dsi.fastutil.objects.Object2LongOpenCustomHashMap;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.ByteArray;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// [DimensionTable] that keeps only the location of each primary key in memory, and reads the values from the segments
/// on every lookup.
///
/// Lookups are thread-safe. A [PinotSegmentRecordReader] keeps state between reads, such as the forward index reader
/// context and the dictionary id buffer of each column, so only one lookup at a time can read through it. A reader also
/// holds memory, such as the direct buffer that a compressed forward index is decompressed into, so the lookups share
/// a bounded number of sets of readers, at most one per available processor, instead of each thread having its own:
/// - A lookup locks a set that no other lookup is reading through, trying first the one its thread last used
/// - Another set is put to use only when a lookup finds all the sets in use locked, so the number of sets with readers
///   follows the number of lookups that read at the same time
/// - The reader of a segment is created on the first read from that segment through the set
/// - A lookup that finds every set locked waits for one
///
/// [#close] closes the readers and releases the segments, so it must be called only when no lookup is in progress, and
/// no lookup must start afterwards.
public class MemoryOptimizedDimensionTable implements DimensionTable {
  private static final Logger LOGGER = LoggerFactory.getLogger(MemoryOptimizedDimensionTable.class);

  static final int MAX_NUM_READER_SETS = Runtime.getRuntime().availableProcessors();

  private final Object2LongOpenCustomHashMap<Object[]> _lookupTable;
  private final Schema _tableSchema;
  private final Set<String> _primaryKeyColumns;
  private final ThreadLocal<GenericRow> _reuse = ThreadLocal.withInitial(GenericRow::new);
  private final List<SegmentDataManager> _segmentDataManagers;
  // Segments to read the values from, in the order of the reader index kept in the lookup table
  private final List<IndexSegment> _segments;
  private final ReaderSet[] _readerSets = new ReaderSet[MAX_NUM_READER_SETS];
  // Number of sets that have been put to use, which are the first ones
  private final AtomicInteger _numActiveReaderSets = new AtomicInteger(1);
  // Index of the set that each thread last read through. It is the index instead of the set so that a thread does not
  // keep the readers of a closed table reachable.
  private final ThreadLocal<Integer> _preferredReaderSetIdx = new ThreadLocal<>();
  private final TableDataManager _tableDataManager;

  MemoryOptimizedDimensionTable(Schema tableSchema,
      List<String> primaryKeyColumns,
      Object2LongOpenCustomHashMap<Object[]> lookupTable,
      List<SegmentDataManager> segmentDataManagers,
      List<IndexSegment> segments,
      TableDataManager tableDataManager) {
    _tableSchema = tableSchema;
    _primaryKeyColumns = new LinkedHashSet<>(primaryKeyColumns);
    _lookupTable = lookupTable;
    _segmentDataManagers = segmentDataManagers;
    _segments = segments;
    int numSegments = segments.size();
    for (int i = 0; i < MAX_NUM_READER_SETS; i++) {
      _readerSets[i] = new ReaderSet(numSegments);
    }
    _tableDataManager = tableDataManager;
  }

  @Override
  public List<String> getPrimaryKeyColumns() {
    return new ArrayList<>(_primaryKeyColumns);
  }

  @Override
  public FieldSpec getFieldSpecFor(String columnName) {
    return _tableSchema.getFieldSpecFor(columnName);
  }

  @Override
  public boolean isEmpty() {
    return _lookupTable.isEmpty();
  }

  @Override
  public boolean containsKey(PrimaryKey pk) {
    return _lookupTable.containsKey(pk.getValues());
  }

  @Nullable
  @Override
  public GenericRow getRow(PrimaryKey pk) {
    long readerIdxAndDocId = _lookupTable.getLong(pk.getValues());
    if (readerIdxAndDocId < 0) {
      return null;
    }

    GenericRow reuse = _reuse.get();
    reuse.clear();

    int docId = (int) (readerIdxAndDocId & 0xffffffffL);
    int readerIdx = (int) (readerIdxAndDocId >> 32);

    ReaderSet readerSet = lockReaderSet();
    try {
      getRecordReader(readerSet, readerIdx).getRecord(docId, reuse);
    } finally {
      readerSet._lock.unlock();
    }
    for (String column : _primaryKeyColumns) {
      Object value = reuse.getValue(column);
      if (value instanceof byte[]) {
        reuse.putValue(column, new ByteArray((byte[]) value));
      }
    }
    return reuse;
  }

  @Nullable
  @Override
  public Object getValue(PrimaryKey pk, String columnName) {
    long readerIdxAndDocId = _lookupTable.getLong(pk.getValues());
    if (readerIdxAndDocId < 0) {
      return null;
    }

    int docId = (int) (readerIdxAndDocId & 0xffffffffL);
    int readerIdx = (int) (readerIdxAndDocId >> 32);

    Object value;
    ReaderSet readerSet = lockReaderSet();
    try {
      value = getRecordReader(readerSet, readerIdx).getValue(docId, columnName);
    } finally {
      readerSet._lock.unlock();
    }
    if (_primaryKeyColumns.contains(columnName) && value instanceof byte[]) {
      value = new ByteArray((byte[]) value);
    }
    return value;
  }

  @Nullable
  @Override
  public Object[] getValues(PrimaryKey pk, String[] columnNames) {
    long readerIdxAndDocId = _lookupTable.getLong(pk.getValues());
    if (readerIdxAndDocId < 0) {
      return null;
    }

    int docId = (int) (readerIdxAndDocId & 0xffffffffL);
    int readerIdx = (int) (readerIdxAndDocId >> 32);

    int numColumns = columnNames.length;
    Object[] values = new Object[numColumns];
    ReaderSet readerSet = lockReaderSet();
    try {
      PinotSegmentRecordReader recordReader = getRecordReader(readerSet, readerIdx);
      for (int i = 0; i < numColumns; i++) {
        values[i] = recordReader.getValue(docId, columnNames[i]);
        if (_primaryKeyColumns.contains(columnNames[i]) && values[i] instanceof byte[]) {
          values[i] = new ByteArray((byte[]) values[i]);
        }
      }
    } finally {
      readerSet._lock.unlock();
    }
    return values;
  }

  /// Returns a set of readers that no other lookup is reading through, locked. The caller unlocks it when it is done
  /// reading.
  private ReaderSet lockReaderSet() {
    Integer preferredIdx = _preferredReaderSetIdx.get();
    if (preferredIdx != null) {
      ReaderSet readerSet = _readerSets[preferredIdx];
      if (readerSet._lock.tryLock()) {
        return readerSet;
      }
    }
    // Take the first free set among the ones in use, and put another one to use only when all of them are locked
    while (true) {
      int numActiveReaderSets = _numActiveReaderSets.get();
      for (int i = 0; i < numActiveReaderSets; i++) {
        ReaderSet readerSet = _readerSets[i];
        if (readerSet._lock.tryLock()) {
          _preferredReaderSetIdx.set(i);
          return readerSet;
        }
      }
      if (numActiveReaderSets == MAX_NUM_READER_SETS) {
        break;
      }
      _numActiveReaderSets.compareAndSet(numActiveReaderSets, numActiveReaderSets + 1);
    }
    // Every set is locked, wait for one
    if (preferredIdx == null) {
      preferredIdx = (int) (Thread.currentThread().threadId() % MAX_NUM_READER_SETS);
      _preferredReaderSetIdx.set(preferredIdx);
    }
    ReaderSet readerSet = _readerSets[preferredIdx];
    readerSet._lock.lock();
    return readerSet;
  }

  /// Returns the reader of the segment at the given reader index from a set that the caller has locked.
  private PinotSegmentRecordReader getRecordReader(ReaderSet readerSet, int readerIdx) {
    PinotSegmentRecordReader recordReader = readerSet._recordReaders[readerIdx];
    if (recordReader == null) {
      recordReader = new PinotSegmentRecordReader();
      try {
        recordReader.init(_segments.get(readerIdx));
      } catch (Throwable t) {
        // The record reader keeps the column readers it created before the failure
        closeRecordReader(recordReader);
        throw t;
      }
      readerSet._recordReaders[readerIdx] = recordReader;
    }
    return recordReader;
  }

  /// Returns the number of readers that have been created.
  @VisibleForTesting
  int getNumRecordReaders() {
    int numRecordReaders = 0;
    for (ReaderSet readerSet : _readerSets) {
      readerSet._lock.lock();
      try {
        for (PinotSegmentRecordReader recordReader : readerSet._recordReaders) {
          if (recordReader != null) {
            numRecordReaders++;
          }
        }
      } finally {
        readerSet._lock.unlock();
      }
    }
    return numRecordReaders;
  }

  private static void closeRecordReader(PinotSegmentRecordReader recordReader) {
    try {
      recordReader.close();
    } catch (Exception e) {
      LOGGER.error("Caught exception while closing record reader for segment: {}", recordReader.getSegmentName(), e);
    }
  }

  @Override
  public void close() {
    for (ReaderSet readerSet : _readerSets) {
      // The lock makes the readers that the lookups created visible to this thread
      readerSet._lock.lock();
      try {
        PinotSegmentRecordReader[] recordReaders = readerSet._recordReaders;
        for (int i = 0; i < recordReaders.length; i++) {
          PinotSegmentRecordReader recordReader = recordReaders[i];
          if (recordReader != null) {
            // Clear the slot so that a reader is closed once when the table is closed again
            recordReaders[i] = null;
            closeRecordReader(recordReader);
          }
        }
      } finally {
        readerSet._lock.unlock();
      }
    }
    for (SegmentDataManager segmentDataManager : _segmentDataManagers) {
      _tableDataManager.releaseSegment(segmentDataManager);
    }
  }

  /// Readers of the segments, for one lookup at a time.
  private static final class ReaderSet {
    final ReentrantLock _lock = new ReentrantLock();
    // Reader of each segment, created on the first read from the segment. Accessed with the lock held.
    final PinotSegmentRecordReader[] _recordReaders;

    ReaderSet(int numSegments) {
      _recordReaders = new PinotSegmentRecordReader[numSegments];
    }
  }
}
