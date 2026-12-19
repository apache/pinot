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
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


/// The `BitmapDocIdIterator` iterates on a bitmap of matching document ids. The bitmap itself is exposed through
/// [#getDocIds], so that bitmaps can be combined directly instead of being iterated.
public final class BitmapDocIdIterator implements BlockDocIdIterator {
  private final ImmutableRoaringBitmap _docIds;
  private final PeekableIntIterator _docIdIterator;

  public BitmapDocIdIterator(ImmutableRoaringBitmap docIds) {
    _docIds = docIds;
    _docIdIterator = docIds.getIntIterator();
  }

  /// Returns a bitmap of the matching document ids.
  public ImmutableRoaringBitmap getDocIds() {
    return _docIds;
  }

  @Override
  public int next() {
    return _docIdIterator.hasNext() ? _docIdIterator.next() : Constants.EOF;
  }

  @Override
  public int advance(int targetDocId) {
    _docIdIterator.advanceIfNeeded(targetDocId);
    return next();
  }
}
