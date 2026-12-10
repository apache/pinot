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

import org.apache.pinot.segment.spi.Constants;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// The `BitmapDocIdIterator` is the bitmap-based iterator to iterate on a bitmap of matching document ids.
public final class BitmapDocIdIterator implements BitmapBasedDocIdIterator {
  private final ImmutableRoaringBitmap _docIds;
  private final PeekableIntIterator _docIdIterator;

  public BitmapDocIdIterator(ImmutableRoaringBitmap docIds, int numDocs) {
    // A realtime index snapshot can include documents beyond the query's segment bound. Apply the bound to the
    // bitmap itself so that callers combining bitmaps see the same documents as callers iterating over them.
    if (docIds.isEmpty() || Integer.compareUnsigned(docIds.last(), numDocs) < 0) {
      _docIds = docIds;
    } else {
      MutableRoaringBitmap boundedDocIds = docIds.toMutableRoaringBitmap();
      boundedDocIds.remove(numDocs, 0x1_0000_0000L);
      _docIds = boundedDocIds;
    }
    _docIdIterator = _docIds.getIntIterator();
  }

  @Override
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
