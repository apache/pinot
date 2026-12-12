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
import javax.annotation.Nullable;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.pinot.spi.query.QueryThreadContext;


/// A bounded, query-independent directory of term bytes bucketed by their last two bytes. A bucket includes
/// every term from the corresponding immutable leaf or is marked unavailable. It stores no document matches.
record SuffixTermDirectory(String field, Leaf[] leaves, long charge) {
  private static final int BUCKETS = 2048;
  private static final int MAX_BUCKET_BYTES = 16384;
  private static final long LEAF_OVERHEAD = 128L + (long) BUCKETS * Integer.BYTES;

  record Leaf(int[] starts, byte[] bytes) {
    @Nullable
    BytesRefIterator terms(BytesRef suffix) {
      int offset = starts[bucket(suffix)];
      if (offset < 0) {
        return null;
      }
      return new BytesRefIterator() {
        private final BytesRef _term = new BytesRef(bytes);
        private int _offset = offset;

        @Override
        public BytesRef next() {
          int length = ((bytes[_offset] & 255) << 8) | (bytes[_offset + 1] & 255);
          if (length == 0) {
            return null;
          }
          _term.offset = _offset + 2;
          _term.length = length;
          _offset = _term.offset + length;
          return _term;
        }
      };
    }
  }

  Leaf leaf(int ordinal) {
    return leaves[ordinal];
  }

  @Nullable
  static SuffixTermDirectory build(IndexReader reader, String field, long budget)
      throws IOException {
    int count = reader.leaves().size();
    long used = 128L + 2L * field.length() + 8L * count;
    if (used + LEAF_OVERHEAD * count > budget) {
      return null;
    }
    Leaf[] leaves = new Leaf[count];
    for (LeafReaderContext context : reader.leaves()) {
      QueryThreadContext.checkTerminationAndSampleUsage("SuffixTermDirectory");
      Terms terms = context.reader().terms(field);
      if (terms != null) {
        Leaf leaf = indexLeaf(terms, (int) (budget - used - LEAF_OVERHEAD));
        if (leaf == null) {
          return null;
        }
        leaves[context.ord] = leaf;
        used += LEAF_OVERHEAD + leaf.bytes().length;
      }
    }
    return new SuffixTermDirectory(field, leaves, used);
  }

  @Nullable
  private static Leaf indexLeaf(Terms terms, int remaining)
      throws IOException {
    if (remaining < 2) {
      return null;
    }
    int[] lengths = new int[BUCKETS];
    TermsEnum iterator = terms.iterator();
    int visited = 0;
    for (BytesRef term = iterator.next(); term != null; term = iterator.next()) {
      if ((++visited & 4095) == 0) {
        QueryThreadContext.checkTerminationAndSampleUsage("SuffixTermDirectory");
      }
      if (term.length >= 2) {
        int bucket = bucket(term);
        if (lengths[bucket] <= MAX_BUCKET_BYTES) {
          lengths[bucket] += 2 + term.length;
        }
      }
    }
    int[] starts = new int[BUCKETS];
    int size = 2;
    for (int bucket = 0; bucket < BUCKETS; bucket++) {
      int length = lengths[bucket];
      if (length == 0) {
        continue;
      }
      if (length > MAX_BUCKET_BYTES || length + 2 > remaining - size) {
        starts[bucket] = -1;
      } else {
        starts[bucket] = size;
        size += length + 2;
      }
    }
    byte[] bytes = new byte[size];
    int[] offsets = lengths;
    System.arraycopy(starts, 0, offsets, 0, BUCKETS);
    iterator = terms.iterator();
    for (BytesRef term = iterator.next(); term != null; term = iterator.next()) {
      if ((++visited & 4095) == 0) {
        QueryThreadContext.checkTerminationAndSampleUsage("SuffixTermDirectory");
      }
      if (term.length >= 2) {
        int bucket = bucket(term);
        int offset = offsets[bucket];
        if (offset > 0) {
          bytes[offset] = (byte) (term.length >>> 8);
          bytes[offset + 1] = (byte) term.length;
          System.arraycopy(term.bytes, term.offset, bytes, offset + 2, term.length);
          offsets[bucket] += term.length + 2;
        }
      }
    }
    return new Leaf(starts, bytes);
  }

  private static int bucket(BytesRef bytes) {
    int end = bytes.offset + bytes.length;
    return ((bytes.bytes[end - 2] & 7) << 8) | (bytes.bytes[end - 1] & 255);
  }
}
