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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.MultiTerms;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOSupplier;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.roaringbitmap.buffer.BufferFastAggregation;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Evaluates filters over immutable Lucene postings. Only individual, sufficiently frequent term lists are
/// retained across requests; every Boolean combination and automaton union is computed anew. The reader owns
/// the cache for one commit. A missing term is empty; unsupported query forms return to the Lucene searcher.
final class ImmutableTermPostings {
  private static final int MAX_EXPANDED_TERMS = 32;
  private static final ImmutableRoaringBitmap EMPTY = new MutableRoaringBitmap();
  private final IndexReader _reader;
  private final int _budget;
  private final long _denseBitmapBytes;
  private final Map<Term, ImmutableRoaringBitmap> _terms = new ConcurrentHashMap<>();
  private final Map<Term, PositionTerm> _positionTerms = new ConcurrentHashMap<>();
  // Only the current builder updates the byte budget, rejection set and directory. Readers can keep using
  // published immutable entries while a builder waits for I/O or pauses at an accounting checkpoint.
  private final AtomicBoolean _filling = new AtomicBoolean();
  private final Set<Term> _declinedPositionTerms = new HashSet<>();
  private long _used;
  @Nullable
  private SuffixTermDirectory _suffixTerms;
  private volatile boolean _attemptedSuffixTerms;

  ImmutableTermPostings(IndexReader reader, int budget) {
    _reader = reader;
    _budget = budget;
    _denseBitmapBytes = (reader.maxDoc() + 7L) / Byte.SIZE;
  }

  int count(Query query)
      throws IOException {
    // A negative count delegates to Lucene, which can use the document frequency for a single term.
    if (query instanceof TermQuery) {
      return -1;
    }
    if (query instanceof RegexpQuery regex && SuffixRegexpCount.supports(regex) && !_reader.hasDeletions()) {
      SuffixTermDirectory directory = suffixTerms(regex.getField());
      if (directory == null && !_attemptedSuffixTerms) {
        // Another builder is still filling. Let Lucene handle the miss instead of scanning the entire dictionary.
        return -1;
      }
      int count = SuffixRegexpCount.tryCount(_reader, regex, _budget, directory);
      if (count >= 0) {
        return count;
      }
    }
    if (query instanceof BooleanQuery bool && bool.getMinimumNumberShouldMatch() == 0) {
      List<BooleanClause> clauses = bool.clauses();
      int count = clauses.size();
      if (count >= 2 && count <= Math.min(32, IndexSearcher.getMaxClauseCount())) {
        boolean required = clauses.getFirst().isRequired();
        if ((!required || count == 2) && areHomogeneousTerms(clauses, required)) {
          QueryThreadContext.checkTerminationAndSampleUsage("ImmutableTermPostings");
          ImmutableRoaringBitmap[] sets = new ImmutableRoaringBitmap[count];
          for (int i = 0; i < count; i++) {
            sets[i] = term(((TermQuery) clauses.get(i).query()).getTerm());
            if (sets[i] == null) {
              return -1;
            }
          }
          if (count == 2) {
            int overlap = ImmutableRoaringBitmap.andCardinality(sets[0], sets[1]);
            // Subtract first. A sum of two bitmap cardinalities can overflow even when their union fits.
            return required ? overlap : (sets[0].getCardinality() - overlap) + sets[1].getCardinality();
          }
          return BufferFastAggregation.orCardinality(sets);
        }
      }
    }
    ImmutableRoaringBitmap matches = match(query);
    return matches == null ? -1 : matches.getCardinality();
  }

  @Nullable
  private <T> T tryFill(IOSupplier<T> builder)
      throws IOException {
    if (!_filling.compareAndSet(false, true)) {
      return null;
    }
    try {
      return builder.get();
    } finally {
      _filling.set(false);
    }
  }

  @Nullable
  private SuffixTermDirectory suffixTerms(String field)
      throws IOException {
    if (!_attemptedSuffixTerms) {
      return tryFill(() -> buildSuffixTerms(field));
    }
    return _suffixTerms != null && _suffixTerms.field().equals(field) ? _suffixTerms : null;
  }

  @Nullable
  private SuffixTermDirectory buildSuffixTerms(String field)
      throws IOException {
    if (!_attemptedSuffixTerms) {
      // Limit auxiliary vocabulary to one eighth of the existing per-reader term budget.
      long available = Math.min(_budget / 8, _budget - _used);
      _suffixTerms = SuffixTermDirectory.build(_reader, field, available);
      if (_suffixTerms != null) {
        _used += _suffixTerms.charge();
      }
      _attemptedSuffixTerms = true;
    }
    return _suffixTerms != null && _suffixTerms.field().equals(field) ? _suffixTerms : null;
  }

  private static boolean areHomogeneousTerms(List<BooleanClause> clauses, boolean required) {
    for (BooleanClause clause : clauses) {
      if (clause.query().getClass() != TermQuery.class || clause.isProhibited() || clause.isRequired() != required) {
        return false;
      }
    }
    return true;
  }

  @Nullable
  ImmutableRoaringBitmap match(Query query)
      throws IOException {
    // If the object tree could exceed Lucene's nested clause limit, let its native rewrite enforce the limit.
    return match(query, new int[]{Math.min(256, IndexSearcher.getMaxClauseCount())});
  }

  @Nullable
  private ImmutableRoaringBitmap match(Query query, int[] remaining)
      throws IOException {
    QueryThreadContext.checkTerminationAndSampleUsage("ImmutableTermPostings");
    if (remaining[0]-- <= 0) {
      return null;
    }
    // Configured parsers can return subclasses that override Lucene's rewrite or matching semantics.
    Class<?> type = query.getClass();
    if (type == TermQuery.class) {
      return term(((TermQuery) query).getTerm());
    }
    if (type == PhraseQuery.class) {
      return matchPhrase((PhraseQuery) query);
    }
    if (query instanceof BoostQuery boost) {
      return match(boost.getQuery(), remaining);
    }
    if (query instanceof ConstantScoreQuery constant) {
      return match(constant.getQuery(), remaining);
    }
    if (query instanceof BooleanQuery bool && bool.getMinimumNumberShouldMatch() == 0) {
      MutableRoaringBitmap required = null;
      MutableRoaringBitmap optional = new MutableRoaringBitmap();
      MutableRoaringBitmap excluded = new MutableRoaringBitmap();
      for (BooleanClause clause : bool) {
        ImmutableRoaringBitmap child = match(clause.query(), remaining);
        if (child == null) {
          return null;
        }
        if (clause.isRequired()) {
          if (required == null) {
            required = child.toMutableRoaringBitmap();
          } else {
            required.and(child);
          }
        } else if (clause.isProhibited()) {
          excluded.or(child);
        } else {
          optional.or(child);
        }
      }
      MutableRoaringBitmap matches = required == null ? optional : required;
      matches.andNot(excluded);
      return matches;
    }
    if (type == PrefixQuery.class || type == WildcardQuery.class || type == RegexpQuery.class) {
      MultiTermQuery multi = (MultiTermQuery) query;
      if (multi.getRewriteMethod() == MultiTermQuery.CONSTANT_SCORE_BLENDED_REWRITE
          || multi.getRewriteMethod() == MultiTermQuery.CONSTANT_SCORE_REWRITE) {
        return expand(multi);
      }
    }
    return null;
  }

  @Nullable
  private ImmutableRoaringBitmap expand(MultiTermQuery query)
      throws IOException {
    // A vocabulary scan cannot produce a cacheable expansion if even the initial term budget is too small.
    if (_budget < _denseBitmapBytes) {
      return null;
    }
    Terms terms = MultiTerms.getTerms(_reader, query.getField());
    if (terms == null) {
      return EMPTY;
    }
    TermsEnum iterator = query.getTermsEnum(terms);
    List<Term> expanded = new ArrayList<>();
    for (BytesRef bytes = iterator.next(); bytes != null; bytes = iterator.next()) {
      if (expanded.size() == MAX_EXPANDED_TERMS) {
        return null;
      }
      expanded.add(new Term(query.getField(), bytes));
    }
    // Only decode a posting after the dictionary has established that the entire expansion fits.
    MutableRoaringBitmap matches = new MutableRoaringBitmap();
    for (Term t : expanded) {
      ImmutableRoaringBitmap docs = term(t);
      if (docs == null) {
        return null;
      }
      matches.or(docs);
    }
    return matches;
  }

  /// Positions in a phrase may contain analyzer gaps. Two distinct terms with slop match whenever the
  /// signed difference in observed positions is within slop of the signed difference requested by Lucene.
  /// Longer sloppy and repeated-term sloppy phrases retain Lucene's collision and movement semantics.
  @Nullable
  private ImmutableRoaringBitmap matchPhrase(PhraseQuery phrase)
      throws IOException {
    Term[] terms = phrase.getTerms();
    int[] offsets = phrase.getPositions();
    int slop = phrase.getSlop();
    if (terms.length < 2 || terms.length > 16 || slop > 8
        || (slop > 0 && (terms.length != 2 || terms[0].equals(terms[1])))) {
      return null;
    }
    for (int i = 1; i < offsets.length; i++) {
      if (offsets[i] <= offsets[i - 1]) {
        return null;
      }
    }
    PositionTerm[] lists = new PositionTerm[terms.length];
    int anchor = 0;
    for (int i = 0; i < terms.length; i++) {
      lists[i] = positions(terms[i]);
      if (lists[i] == null) {
        return null;
      }
      if (lists[i]._byPosition.size() < lists[anchor]._byPosition.size()) {
        anchor = i;
      }
    }
    MutableRoaringBitmap result = new MutableRoaringBitmap();
    for (var entry : lists[anchor]._byPosition.entrySet()) {
      QueryThreadContext.checkTerminationAndSampleUsage("ImmutableTermPostings.phrase");
      for (int shift = -slop; shift <= slop; shift++) {
        ImmutableRoaringBitmap hits = entry.getValue();
        for (int i = 0; i < lists.length; i++) {
          if (i == anchor) {
            continue;
          }
          long position = (long) entry.getKey() + offsets[i] - offsets[anchor] + shift;
          var other = position >= 0 && position <= Integer.MAX_VALUE ? lists[i]._byPosition.get((int) position) : null;
          if (other == null) {
            hits = EMPTY;
            break;
          }
          hits = ImmutableRoaringBitmap.and(hits, other);
          if (hits.isEmpty()) {
            break;
          }
        }
        result.or(hits);
      }
    }
    return result;
  }

  @Nullable
  private PositionTerm positions(Term term)
      throws IOException {
    PositionTerm existing = _positionTerms.get(term);
    return existing != null ? existing : tryFill(() -> buildPositions(term));
  }

  @Nullable
  private PositionTerm buildPositions(Term term)
      throws IOException {
    PositionTerm existing = _positionTerms.get(term);
    if (existing != null) {
      return existing;
    }
    long remaining = _budget - _used;
    if (remaining < 1024 || _declinedPositionTerms.contains(term)) {
      return null;
    }
    PositionTerm built = PositionTerm.build(_reader, term, remaining);
    if (built == null) {
      if (_declinedPositionTerms.size() < 32 && PositionTerm.entryCharge(term) <= remaining) {
        _declinedPositionTerms.add(term);
        _used += PositionTerm.entryCharge(term);
      }
      return null;
    }
    _used += built._charge;
    _positionTerms.put(term, built);
    return built;
  }

  @Nullable
  private ImmutableRoaringBitmap term(Term term)
      throws IOException {
    ImmutableRoaringBitmap existing = _terms.get(term);
    return existing != null ? existing : tryFill(() -> buildTerm(term));
  }

  @Nullable
  private ImmutableRoaringBitmap buildTerm(Term term)
      throws IOException {
    ImmutableRoaringBitmap existing = _terms.get(term);
    if (existing != null) {
      return existing;
    }
    // Once there is too little room for a dense bitmap, a miss can decode the same postings on every request.
    // Keep serving published entries, but leave further misses to Lucene.
    long remaining = _budget - _used;
    long overhead = PositionTerm.entryCharge(term);
    if (remaining < overhead + _denseBitmapBytes) {
      return null;
    }
    PostingsEnum docs = MultiTerms.getTermPostingsEnum(_reader, term.field(), term.bytes(), PostingsEnum.NONE);
    if (docs == null) {
      return EMPTY;
    }
    MutableRoaringBitmap result = new MutableRoaringBitmap();
    int scanned = 0;
    for (int doc = docs.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = docs.nextDoc()) {
      result.add(doc);
      if ((++scanned & 8191) == 0) {
        QueryThreadContext.checkTerminationAndSampleUsage("ImmutableTermPostings");
      }
    }
    if (scanned < Math.max(32, _reader.maxDoc() / 512)) {
      return result;
    }
    result.runOptimize();
    int bytes = result.serializedSizeInBytes();
    long charge = overhead + bytes;
    if (charge > remaining) {
      return result;
    }
    ByteBuffer buffer = ByteBuffer.allocate(bytes);
    result.serialize(buffer);
    buffer.flip();
    ImmutableRoaringBitmap retained = new ImmutableRoaringBitmap(buffer.asReadOnlyBuffer());
    _terms.put(term, retained);
    _used += charge;
    return retained;
  }
}
