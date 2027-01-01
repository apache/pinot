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
package org.apache.pinot.core.operator.dociditerators;

import org.apache.pinot.core.common.BlockDocIdIterator;
import org.apache.pinot.segment.spi.Constants;
import org.roaringbitmap.BatchIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


/// The `BitmapDocIdIterator` iterates on a bitmap of matching document ids. The bitmap itself is exposed through
/// [#getDocIds], so that bitmaps can be combined directly instead of being iterated.
public final class BitmapDocIdIterator implements BlockDocIdIterator {
  private final ImmutableRoaringBitmap _docIds;
  // Reads the bitmap a batch at a time; next, advance and nextBatch share the buffered cursor.
  private final BatchIterator _batchIterator;
  private final int[] _buffer = new int[OPTIMAL_ITERATOR_BATCH_SIZE];
  private int _position;
  private int _size;

  public BitmapDocIdIterator(ImmutableRoaringBitmap docIds) {
    _docIds = docIds;
    _batchIterator = docIds.getBatchIterator();
  }

  /// Returns a bitmap of the matching document ids.
  public ImmutableRoaringBitmap getDocIds() {
    return _docIds;
  }

  @Override
  public int next() {
    if (_position == _size && !refill()) {
      return Constants.EOF;
    }
    return _buffer[_position++];
  }

  @Override
  public int nextBatch(int[] output, int maxDocs) {
    int size = 0;
    while (size < maxDocs) {
      if (_position == _size && !refill()) {
        break;
      }
      int count = Math.min(maxDocs - size, _size - _position);
      System.arraycopy(_buffer, _position, output, size, count);
      _position += count;
      size += count;
    }
    return size;
  }

  @Override
  public int advance(int targetDocId) {
    while (true) {
      while (_position < _size && _buffer[_position] < targetDocId) {
        _position++;
      }
      if (_position < _size) {
        return next();
      }
      _batchIterator.advanceIfNeeded(targetDocId);
      if (!refill()) {
        return Constants.EOF;
      }
    }
  }

  private boolean refill() {
    _position = 0;
    _size = _batchIterator.hasNext() ? _batchIterator.nextBatch(_buffer) : 0;
    return _size > 0;
  }
}
