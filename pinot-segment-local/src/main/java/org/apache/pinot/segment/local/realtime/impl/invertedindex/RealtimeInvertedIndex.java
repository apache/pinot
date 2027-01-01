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
package org.apache.pinot.segment.local.realtime.impl.invertedindex;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.segment.spi.index.mutable.MutableInvertedIndex;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Real-time bitmap based inverted index reader which allows adding values on the fly.
///
/// This class is thread-safe for single writer multiple readers.
public class RealtimeInvertedIndex implements MutableInvertedIndex {
  private final ArrayList<ThreadSafeMutableRoaringBitmap> _bitmaps = new ArrayList<>();
  private final ReentrantReadWriteLock.ReadLock _readLock;
  private final ReentrantReadWriteLock.WriteLock _writeLock;

  public RealtimeInvertedIndex() {
    ReentrantReadWriteLock readWriteLock = new ReentrantReadWriteLock();
    _readLock = readWriteLock.readLock();
    _writeLock = readWriteLock.writeLock();
  }

  /// Adds the document id to the bitmap of the given dictionary id.
  ///
  /// Dictionary ids are usually appended in order. A repaired row can publish a later dict id first (the original
  /// value was dictionary-indexed, then the forward write fell back to a default). Gap-fill empty bitmaps so
  /// [#add] stays aligned with dictionary ids instead of throwing [IndexOutOfBoundsException].
  @Override
  public void add(int dictId, int docId) {
    if (dictId < 0) {
      throw new IllegalArgumentException("dictId must be non-negative: " + dictId);
    }
    if (dictId >= _bitmaps.size()) {
      try {
        _writeLock.lock();
        while (_bitmaps.size() < dictId) {
          _bitmaps.add(new ThreadSafeMutableRoaringBitmap());
        }
        if (_bitmaps.size() == dictId) {
          _bitmaps.add(new ThreadSafeMutableRoaringBitmap(docId));
          return;
        }
      } finally {
        _writeLock.unlock();
      }
    }
    _bitmaps.get(dictId).add(docId);
  }

  /// Pre-creates an empty bitmap for the next dictionary id. Used by callers that reserve a
  /// dictionary id upfront (e.g. OPEN_STRUCT key columns reserve dictId 0 for the default null
  /// value) so that subsequent contiguous [#add] calls stay aligned with dictionary ids. Must be
  /// called before any [#add] call, on a single thread, prior to publishing this index to readers.
  public void reserveNextDictId() {
    Preconditions.checkState(_bitmaps.isEmpty(), "reserveNextDictId() must be called on an empty index, found %s "
        + "existing bitmap(s)", _bitmaps.size());
    ThreadSafeMutableRoaringBitmap bitmap = new ThreadSafeMutableRoaringBitmap();
    try {
      _writeLock.lock();
      _bitmaps.add(bitmap);
    } finally {
      _writeLock.unlock();
    }
  }

  /// Returns the documents with the given dictionary id among the first `numDocs` documents, in a bitmap that is new on
  /// each call, so the caller can modify it.
  @Override
  public MutableRoaringBitmap getDocIds(int dictId, int numDocs) {
    ThreadSafeMutableRoaringBitmap bitmap;
    try {
      _readLock.lock();
      // NOTE: the given dictionary id might not be added to the inverted index yet. We first add the value to the
      // dictionary. Before the value is added to the inverted index, the query might have predicates that match the
      // newly added value. In that case, the given dictionary id does not exist in the inverted index, and we return an
      // empty bitmap. For multi-valued column, the dictionary id might be larger than the bitmap size (not equal).
      if (_bitmaps.size() <= dictId) {
        return new MutableRoaringBitmap();
      }
      bitmap = _bitmaps.get(dictId);
    } finally {
      _readLock.unlock();
    }
    MutableRoaringBitmap docIds = bitmap.getMutableRoaringBitmap();
    RoaringBitmapUtils.truncate(docIds, numDocs);
    return docIds;
  }

  @Override
  public void close() {
    try {
      _writeLock.lock();
      _bitmaps.clear();
      _bitmaps.trimToSize();
    } finally {
      _writeLock.unlock();
    }
  }
}
