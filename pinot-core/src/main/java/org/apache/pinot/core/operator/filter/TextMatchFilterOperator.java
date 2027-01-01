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
package org.apache.pinot.core.operator.filter;

import com.google.common.base.CaseFormat;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.request.context.predicate.TextMatchPredicate;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.docidsets.BitmapDocIdSet;
import org.apache.pinot.core.operator.docidsets.EmptyDocIdSet;
import org.apache.pinot.segment.spi.index.reader.MultiColumnTextIndexReader;
import org.apache.pinot.segment.spi.index.reader.QueryScopedCache;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.segment.spi.index.reader.TextMatchClause;
import org.apache.pinot.spi.trace.FilterType;
import org.apache.pinot.spi.trace.InvocationRecording;
import org.apache.pinot.spi.trace.Tracing;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Filter operator for supporting the execution of text search
/// queries: WHERE TEXT_MATCH(column_name, query_string, options_string)
///
/// A near-realtime index searches only the documents it held at its last refresh, so the documents added since are
/// UNKNOWN to this filter: neither the predicate nor its negation matches them. The number of searchable documents is
/// fixed at construction, so that every view of the filter agrees on the same UNKNOWN documents. Filters on the same
/// index that are combined have to be given the same number, as the index can refresh between two reads of it.
///
/// The filter can also be the conjunction of several `TEXT_MATCH` predicates on one column, some of them negated: it
/// is true for the documents that match every predicate that is not negated and no negated one. The index evaluates
/// the conjunction as a whole (see [TextIndexReader#getDocIds(List, QueryScopedCache, int)]), which a Lucene index
/// does in a single search. The result is the same as that of an AND of one filter per predicate, each given the
/// number of searchable documents of the conjunction: the documents UNKNOWN to one of the predicates are then UNKNOWN
/// to each of them, and to the conjunction.
public class TextMatchFilterOperator extends BaseFilterOperator {
  private static final String EXPLAIN_NAME = "FILTER_TEXT_INDEX";

  // name of text column to query, used with multi-column text indexes.
  private final String _column;
  private final TextIndexReader _textIndexReader;
  /// The predicates that are not negated, at least one.
  private final List<TextMatchPredicate> _predicates;
  private final List<TextMatchPredicate> _negatedPredicates;
  /// The predicates as the clauses of a conjunction, or `null` for a single predicate, which the index evaluates
  /// through the methods that take one search query.
  @Nullable
  private final List<TextMatchClause> _clauses;
  /// Lets the segments of one request share a parsed query instead of each parsing it again. Null
  /// when no query scope is available, which simply means no sharing.
  private final QueryScopedCache _queryScopedCache;
  /// Number of documents the index searches: the documents from it to `numDocs` are UNKNOWN.
  private final int _numSearchableDocs;

  public TextMatchFilterOperator(String column, TextIndexReader textIndexReader, TextMatchPredicate predicate,
      int numDocs) {
    this(column, textIndexReader, predicate, numDocs, null);
  }

  public TextMatchFilterOperator(String column, TextIndexReader textIndexReader, TextMatchPredicate predicate,
      int numDocs, @Nullable QueryScopedCache queryScopedCache) {
    this(column, textIndexReader, predicate, numDocs, getNumSearchableDocs(textIndexReader, numDocs), queryScopedCache);
  }

  /// Creates a filter that searches the first `numSearchableDocs` documents, a number read with
  /// [#getNumSearchableDocs].
  ///
  /// @param column name of the column to query in a multi-column text index, `null` for a single-column index
  public TextMatchFilterOperator(@Nullable String column, TextIndexReader textIndexReader, TextMatchPredicate predicate,
      int numDocs, int numSearchableDocs, @Nullable QueryScopedCache queryScopedCache) {
    this(column, textIndexReader, List.of(predicate), List.of(), numDocs, numSearchableDocs, queryScopedCache);
  }

  /// Creates the filter of the conjunction of the given predicates, which are all on the same column: the documents
  /// that match every predicate of `predicates` and no predicate of `negatedPredicates`, among the first
  /// `numSearchableDocs` documents, a number read with [#getNumSearchableDocs].
  ///
  /// @param column name of the column to query in a multi-column text index, `null` for a single-column index
  /// @param predicates the predicates that are not negated, at least one
  public TextMatchFilterOperator(@Nullable String column, TextIndexReader textIndexReader,
      List<TextMatchPredicate> predicates, List<TextMatchPredicate> negatedPredicates, int numDocs,
      int numSearchableDocs, @Nullable QueryScopedCache queryScopedCache) {
    super(numDocs, false);
    _column = column;
    _textIndexReader = textIndexReader;
    _predicates = predicates;
    _negatedPredicates = negatedPredicates;
    int numPredicates = predicates.size() + negatedPredicates.size();
    if (numPredicates > 1) {
      _clauses = new ArrayList<>(numPredicates);
      for (TextMatchPredicate predicate : predicates) {
        _clauses.add(new TextMatchClause(predicate.getValue(), predicate.getOptions(), false));
      }
      for (TextMatchPredicate predicate : negatedPredicates) {
        _clauses.add(new TextMatchClause(predicate.getValue(), predicate.getOptions(), true));
      }
    } else {
      _clauses = null;
    }
    _queryScopedCache = queryScopedCache;
    _numSearchableDocs = numSearchableDocs;
  }

  /// Returns the number of documents the given index searches at the time of the call, among the first `numDocs`.
  public static int getNumSearchableDocs(TextIndexReader textIndexReader, int numDocs) {
    int searchableDocCount = textIndexReader.getSearchableDocCount();
    return searchableDocCount >= 0 && searchableDocCount < numDocs ? searchableDocCount : numDocs;
  }

  public TextMatchFilterOperator(TextIndexReader textIndexReader, TextMatchPredicate predicate, int numDocs) {
    this(null, textIndexReader, predicate, numDocs, null);
  }

  @Override
  protected BlockDocIdSet getTrues() {
    return BitmapDocIdSet.create(getMatchingDocIds());
  }

  @Override
  protected BlockDocIdSet getNulls() {
    return _numSearchableDocs < _numDocs ? BitmapDocIdSet.create(getUnsearchableDocIds()) : EmptyDocIdSet.unscanned();
  }

  @Override
  protected BlockDocIdSet getNotFalses() {
    MutableRoaringBitmap docIds = getMatchingDocIds();
    docIds.add((long) _numSearchableDocs, _numDocs);
    return BitmapDocIdSet.create(docIds);
  }

  @Override
  public boolean mayHaveNulls() {
    return _numSearchableDocs < _numDocs;
  }

  @Override
  public boolean canOptimizeCount() {
    return true;
  }

  @Override
  public int getNumMatchingDocs() {
    if (_clauses != null) {
      return _textIndexReader.isMultiColumn()
          ? ((MultiColumnTextIndexReader) _textIndexReader).getNumMatchingDocs(_column, _clauses, _numSearchableDocs)
          : _textIndexReader.getNumMatchingDocs(_clauses, _queryScopedCache, _numSearchableDocs);
    }
    TextMatchPredicate predicate = _predicates.get(0);
    if (_textIndexReader.isMultiColumn()) {
      return ((MultiColumnTextIndexReader) _textIndexReader).getNumMatchingDocs(_column, predicate.getValue(),
          predicate.getOptions(), _numSearchableDocs);
    } else {
      // Ask the index for the size of the match set rather than for the match set itself: building a bitmap of
      // every matching doc just to read its cardinality is the dominant cost of a count over a frequent term.
      return _textIndexReader.getNumMatchingDocs(predicate.getValue(), predicate.getOptions(), _queryScopedCache,
          _numSearchableDocs);
    }
  }

  @Override
  public boolean canProduceBitmaps() {
    return true;
  }

  @Override
  public BitmapCollection getBitmaps() {
    ImmutableRoaringBitmap bitmap = getMatchingDocIds();
    record(bitmap);
    BitmapCollection bitmaps = new BitmapCollection(_numDocs, false, bitmap);
    return _numSearchableDocs < _numDocs ? bitmaps.excludingNulls(getUnsearchableDocIds()) : bitmaps;
  }

  /// Returns the matching documents among the searchable ones.
  private MutableRoaringBitmap getMatchingDocIds() {
    if (_clauses != null) {
      return _textIndexReader.isMultiColumn()
          ? ((MultiColumnTextIndexReader) _textIndexReader).getDocIds(_column, _clauses, _numSearchableDocs)
          : _textIndexReader.getDocIds(_clauses, _queryScopedCache, _numSearchableDocs);
    }
    TextMatchPredicate predicate = _predicates.get(0);
    return _textIndexReader.isMultiColumn()
        ? ((MultiColumnTextIndexReader) _textIndexReader).getDocIds(_column, predicate.getValue(),
            predicate.getOptions(), _numSearchableDocs)
        : _textIndexReader.getDocIds(predicate.getValue(), predicate.getOptions(), _queryScopedCache,
            _numSearchableDocs);
  }

  private MutableRoaringBitmap getUnsearchableDocIds() {
    return MutableRoaringBitmap.bitmapOfRange(_numSearchableDocs, _numDocs);
  }

  @Override
  public List<Operator> getChildOperators() {
    return List.of();
  }

  @Override
  public String toExplainString() {
    StringBuilder sb = new StringBuilder(EXPLAIN_NAME).append("(indexLookUp:text_index");
    sb.append(",operator:").append(Predicate.Type.TEXT_MATCH);
    if (_column != null) {
      // column is already included in predicate
      sb.append(",multiColumnIndex:true");
    }
    sb.append(",predicate:").append(getPredicateString());
    return sb.append(')').toString();
  }

  /// Returns the predicate, or the predicates of a conjunction joined with `AND`, the negated ones last.
  private String getPredicateString() {
    StringBuilder sb = new StringBuilder(_predicates.get(0).toString());
    int numPredicates = _predicates.size();
    for (int i = 1; i < numPredicates; i++) {
      sb.append(" AND ").append(_predicates.get(i));
    }
    for (TextMatchPredicate predicate : _negatedPredicates) {
      sb.append(" AND NOT ").append(predicate);
    }
    return sb.toString();
  }

  @Override
  protected String getExplainName() {
    return CaseFormat.UPPER_UNDERSCORE.to(CaseFormat.UPPER_CAMEL, EXPLAIN_NAME);
  }

  @Override
  protected void explainAttributes(ExplainAttributeBuilder builder) {
    super.explainAttributes(builder);
    builder.putString("indexLookUp", "text_index");
    builder.putString("operator", Predicate.Type.TEXT_MATCH.name());
    if (_column != null) {
      builder.putString("multiColumnIndex", "true");
    }
    builder.putString("predicate", getPredicateString());
  }

  private void record(ImmutableRoaringBitmap matches) {
    InvocationRecording recording = Tracing.activeRecording();
    if (recording.isEnabled()) {
      recording.setNumDocsMatchingAfterFilter(matches.getCardinality());
      recording.setColumnName(_predicates.get(0).getLhs().getIdentifier());
      recording.setFilter(FilterType.INDEX, "LUCENE_TEXT");
    }
  }
}
