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
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.pinot.spi.query.QueryThreadContext;


/// Counts suffix regexes by testing immutable term bytes and reusing one posting iterator per leaf.
/// Distinct matching terms may occur in the same document. Counts and match bitmaps belong to the request.
final class SuffixRegexpCount {
  private static final int CHECK_MASK = (1 << 12) - 1;

  private SuffixRegexpCount() {
  }

  static boolean supports(RegexpQuery query) {
    if (query.getClass() != RegexpQuery.class) {
      return false;
    }
    BytesRef suffix = query.getCompiled().commonSuffixRef;
    return query.getRegexp().text().startsWith(".*") && suffix != null && suffix.length >= 2
        && query.getCompiled().runAutomaton != null
        && (query.getRewriteMethod() == MultiTermQuery.CONSTANT_SCORE_BLENDED_REWRITE
        || query.getRewriteMethod() == MultiTermQuery.CONSTANT_SCORE_REWRITE);
  }

  static int tryCount(IndexReader reader, RegexpQuery query, int maxBitmapBytes,
      @Nullable SuffixTermDirectory directory)
      throws IOException {
    if (!supports(query) || reader.hasDeletions()) {
      return -1;
    }
    BytesRef suffix = query.getCompiled().commonSuffixRef;
    ByteRunAutomaton automaton = query.getCompiled().runAutomaton;
    int count = 0;
    for (LeafReaderContext context : reader.leaves()) {
      LeafReader leaf = context.reader();
      if ((long) FixedBitSet.bits2words(leaf.maxDoc()) * Long.BYTES > maxBitmapBytes) {
        return -1;
      }
      QueryThreadContext.checkTerminationAndSampleUsage("SuffixRegexpCount");
      Terms terms = leaf.terms(query.getField());
      if (terms != null) {
        SuffixTermDirectory.Leaf indexed = directory != null ? directory.leaf(context.ord) : null;
        count += countLeaf(leaf.maxDoc(), terms, suffix, automaton, indexed);
      }
    }
    return count;
  }

  private static int countLeaf(int maxDoc, Terms terms, BytesRef suffix, ByteRunAutomaton automaton,
      @Nullable SuffixTermDirectory.Leaf directory)
      throws IOException {
    TermsEnum iterator = terms.iterator();
    PostingsEnum postings = null;
    FixedBitSet matches = null;
    int visited = 0;
    BytesRefIterator candidates = directory != null ? directory.terms(suffix) : null;
    if (candidates == null) {
      candidates = iterator;
    }
    for (BytesRef bytes = candidates.next(); bytes != null; bytes = candidates.next()) {
      if ((++visited & CHECK_MASK) == 0) {
        QueryThreadContext.checkTerminationAndSampleUsage("SuffixRegexpCount");
      }
      // The common suffix is necessary but may be insufficient. Use Lucene's compiled UTF-8 automaton for acceptance.
      if (!StringHelper.endsWith(bytes, suffix) || !automaton.run(bytes.bytes, bytes.offset, bytes.length)) {
        continue;
      }
      if (candidates != iterator && !iterator.seekExact(bytes)) {
        throw new IllegalStateException("A suffix directory term is missing from its immutable reader");
      }
      if (matches == null) {
        matches = new FixedBitSet(maxDoc);
      }
      postings = iterator.postings(postings, PostingsEnum.NONE);
      for (int doc = postings.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = postings.docID()) {
        QueryThreadContext.checkTerminationAndSampleUsage("SuffixRegexpCount");
        // Include the current document and bulk-consume at most this chunk of document IDs between checks.
        int end = (int) Math.min((long) doc + CHECK_MASK + 1, DocIdSetIterator.NO_MORE_DOCS);
        postings.intoBitSet(end, matches, 0);
      }
    }
    return matches == null ? 0 : matches.cardinality();
  }
}
