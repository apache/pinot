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
package org.apache.pinot.segment.local.segment.index.readers.text;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// The sealed position-to-document postings for one indexed term in an immutable Lucene reader.
/// Construction is serialized by the owning reader. Published bitmaps are backed by read-only buffers.
final class PositionTerm {
  private static final int MAX_DISTINCT_POSITIONS = 256;
  final Map<Integer, ImmutableRoaringBitmap> _byPosition;
  final long _charge;

  private PositionTerm(Map<Integer, ImmutableRoaringBitmap> positions, long charge) {
    _byPosition = positions;
    _charge = charge;
  }

  static long entryCharge(Term term) {
    return 256L + term.bytes().length + (long) term.field().length() * Character.BYTES;
  }

  @Nullable
  static PositionTerm build(IndexReader reader, Term term, long remaining)
      throws IOException {
    long overhead = entryCharge(term);
    if (overhead > remaining) {
      return null;
    }
    Terms terms = MultiTerms.getTerms(reader, term.field());
    if (terms == null || !terms.hasPositions()) {
      // A field indexed without positions can fail on a phrase: let Lucene enforce that behavior.
      return null;
    }
    var enumerator = terms.iterator();
    if (!enumerator.seekExact(term.bytes())) {
      // Avoid filling the cache with arbitrary missing query terms.
      return null;
    }
    PostingsEnum docs = enumerator.postings(null, PostingsEnum.POSITIONS);
    Map<Integer, MutableRoaringBitmap> byPosition = new HashMap<>();
    int occurrences = 0;
    for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
      int freq = docs.freq();
      for (int i = 0; i < freq; i++) {
        int position = docs.nextPosition();
        var at = byPosition.get(position);
        if (at == null) {
          if (byPosition.size() == MAX_DISTINCT_POSITIONS) {
            return null;
          }
          at = new MutableRoaringBitmap();
          byPosition.put(position, at);
          overhead += 256;
        }
        at.add(doc);
        if ((++occurrences & 8191) == 0) {
          QueryThreadContext.checkTerminationAndSampleUsage("PositionTerm.build");
          long accumulated = overhead;
          for (var bitmap : byPosition.values()) {
            accumulated += bitmap.serializedSizeInBytes();
          }
          if (accumulated > remaining) {
            return null;
          }
        }
      }
    }
    long charge = overhead;
    for (var bitmap : byPosition.values()) {
      bitmap.runOptimize();
      charge += bitmap.serializedSizeInBytes();
    }
    if (charge > remaining) {
      return null;
    }
    Map<Integer, ImmutableRoaringBitmap> sealed = new HashMap<>();
    for (var entry : byPosition.entrySet()) {
      var bitmap = entry.getValue();
      var buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
      bitmap.serialize(buffer);
      buffer.flip();
      sealed.put(entry.getKey(), new ImmutableRoaringBitmap(buffer.asReadOnlyBuffer()));
    }
    return new PositionTerm(Map.copyOf(sealed), charge);
  }
}
