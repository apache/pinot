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
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.docidsets.SortedDocIdSet;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.RangePredicateEvaluatorFactory.SortedDictionaryBasedRangePredicateEvaluator;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.SortedIndexReader;
import org.apache.pinot.spi.utils.Pairs.IntPair;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


public class SortedIndexBasedFilterOperator extends BaseColumnFilterOperator {
  private static final String EXPLAIN_NAME = "FILTER_SORTED_INDEX";

  private final PredicateEvaluator _predicateEvaluator;
  private final SortedIndexReader<?> _sortedIndexReader;

  SortedIndexBasedFilterOperator(QueryContext queryContext, PredicateEvaluator predicateEvaluator,
      DataSource dataSource, int numDocs) {
    super(queryContext, dataSource, numDocs);
    _predicateEvaluator = predicateEvaluator;
    _sortedIndexReader = (SortedIndexReader<?>) dataSource.getInvertedIndex();
  }

  @Override
  protected BlockDocIdSet getNextBlockWithoutNullHandling() {
    // At this point, we need to create a list of matching docIdRanges.
    //
    // There are two kinds of operators:
    // - "Additive" operators (EQ, IN, RANGE): Build up a list of matching docIdRanges with adjacent ones merged.
    // - "Subtractive" operators (NEQ, NOT IN): Build up a list of non-matching docIdRanges with adjacent ones merged,
    //   then subtract them from the range of [0, numDocs) to get a list of matching docIdRanges.

    if (_predicateEvaluator instanceof SortedDictionaryBasedRangePredicateEvaluator) {
      // For RANGE predicate, use start/end document id to construct a new document id range
      SortedDictionaryBasedRangePredicateEvaluator rangePredicateEvaluator =
          (SortedDictionaryBasedRangePredicateEvaluator) _predicateEvaluator;
      int startDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getStartDictId(), _numDocs).getLeft();
      // NOTE: End dictionary id is exclusive in OfflineDictionaryBasedRangePredicateEvaluator.
      int endDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getEndDictId() - 1, _numDocs).getRight();
      return createDocIdSet(List.of(new IntPair(startDocId, endDocId)));
    } else {
      boolean exclusive = _predicateEvaluator.isExclusive();
      int[] dictIds =
          exclusive ? _predicateEvaluator.getNonMatchingDictIds() : _predicateEvaluator.getMatchingDictIds();
      int numDictIds = dictIds.length;
      // NOTE: PredicateEvaluator without matching/non-matching dictionary ids should not reach here.
      Preconditions.checkState(numDictIds > 0);
      if (numDictIds == 1) {
        IntPair docIdRange = _sortedIndexReader.getDocIds(dictIds[0], _numDocs);
        if (exclusive) {
          // NOTE: docIdRange has inclusive start and end.
          List<IntPair> docIdRanges = new ArrayList<>(2);
          int firstDocId = docIdRange.getLeft();
          if (firstDocId > 0) {
            docIdRanges.add(new IntPair(0, firstDocId - 1));
          }
          int lastDocId = docIdRange.getRight();
          if (lastDocId < _numDocs - 1) {
            docIdRanges.add(new IntPair(lastDocId + 1, _numDocs - 1));
          }
          return SortedDocIdSet.create(docIdRanges);
        } else {
          return createDocIdSet(List.of(docIdRange));
        }
      } else {
        List<IntPair> docIdRanges = getMergedDocIdRanges(dictIds);

        if (exclusive) {
          // Invert the docIdRanges
          int numDocIdRanges = docIdRanges.size();
          List<IntPair> invertedDocIdRanges = new ArrayList<>(numDocIdRanges + 1);
          // NOTE: docIdRange has inclusive start and end.
          int firstDocId = docIdRanges.get(0).getLeft();
          if (firstDocId > 0) {
            invertedDocIdRanges.add(new IntPair(0, firstDocId - 1));
          }
          for (int i = 0; i < numDocIdRanges - 1; i++) {
            invertedDocIdRanges
                .add(new IntPair(docIdRanges.get(i).getRight() + 1, docIdRanges.get(i + 1).getLeft() - 1));
          }
          int lastDocId = docIdRanges.get(numDocIdRanges - 1).getRight();
          if (lastDocId < _numDocs - 1) {
            invertedDocIdRanges.add(new IntPair(lastDocId + 1, _numDocs - 1));
          }
          docIdRanges = invertedDocIdRanges;
        }

        return createDocIdSet(docIdRanges);
      }
    }
  }

  /// Creates the document id set of the given sorted and disjoint ranges, of which only the last can be empty: the
  /// sorted index of a consuming segment returns an empty range for documents past the ones the query counts, see
  /// [SortedIndexReader#getDocIds(int, int)].
  private static BlockDocIdSet createDocIdSet(List<IntPair> docIdRanges) {
    int numDocIdRanges = docIdRanges.size();
    if (numDocIdRanges > 0) {
      IntPair lastDocIdRange = docIdRanges.get(numDocIdRanges - 1);
      if (lastDocIdRange.getLeft() > lastDocIdRange.getRight()) {
        docIdRanges = docIdRanges.subList(0, numDocIdRanges - 1);
      }
    }
    return SortedDocIdSet.create(docIdRanges);
  }

  /// Returns the document id ranges of the given dictionary ids, which must be sorted, with adjacent ranges merged.
  private List<IntPair> getMergedDocIdRanges(int[] dictIds) {
    List<IntPair> docIdRanges = new ArrayList<>();
    IntPair lastDocIdRange = _sortedIndexReader.getDocIds(dictIds[0], _numDocs);
    for (int i = 1; i < dictIds.length; i++) {
      IntPair docIdRange = _sortedIndexReader.getDocIds(dictIds[i], _numDocs);
      // NOTE: docIdRange has inclusive start and end.
      if (docIdRange.getLeft() == lastDocIdRange.getRight() + 1) {
        lastDocIdRange.setRight(docIdRange.getRight());
      } else {
        docIdRanges.add(lastDocIdRange);
        lastDocIdRange = docIdRange;
      }
    }
    docIdRanges.add(lastDocIdRange);
    return docIdRanges;
  }

  @Override
  public boolean canOptimizeCount() {
    return true;
  }

  @Override
  public int getNumMatchingDocs() {
    ImmutableRoaringBitmap nullBitmap = getNullBitmap();
    int count = 0;
    // Null rows within the counted ranges are UNKNOWN rather than true; they are counted per range so that no bitmap
    // has to be materialized
    int numNulls = 0;
    boolean exclusive = _predicateEvaluator.isExclusive();
    if (_predicateEvaluator instanceof SortedDictionaryBasedRangePredicateEvaluator) {
      // For RANGE predicate, use start/end document id to construct a new document id range
      SortedDictionaryBasedRangePredicateEvaluator rangePredicateEvaluator =
          (SortedDictionaryBasedRangePredicateEvaluator) _predicateEvaluator;
      int startDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getStartDictId(), _numDocs).getLeft();
      // NOTE: End dictionary id is exclusive in OfflineDictionaryBasedRangePredicateEvaluator.
      int endDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getEndDictId() - 1, _numDocs).getRight();
      count = endDocId - startDocId + 1;
      numNulls = countNulls(nullBitmap, startDocId, endDocId);
    } else {
      int[] dictIds =
          exclusive ? _predicateEvaluator.getNonMatchingDictIds() : _predicateEvaluator.getMatchingDictIds();
      int numDictIds = dictIds.length;
      // NOTE: PredicateEvaluator without matching/non-matching dictionary ids should not reach here.
      Preconditions.checkState(numDictIds > 0);
      if (numDictIds == 1) {
        IntPair docIdRange = _sortedIndexReader.getDocIds(dictIds[0], _numDocs);
        count = docIdRange.getRight() - docIdRange.getLeft() + 1;
        numNulls = countNulls(nullBitmap, docIdRange.getLeft(), docIdRange.getRight());
      } else {
        IntPair lastDocIdRange = _sortedIndexReader.getDocIds(dictIds[0], _numDocs);
        for (int i = 1; i < numDictIds; i++) {
          IntPair docIdRange = _sortedIndexReader.getDocIds(dictIds[i], _numDocs);
          if (docIdRange.getLeft() == lastDocIdRange.getRight() + 1) {
            lastDocIdRange.setRight(docIdRange.getRight());
          } else {
            count += lastDocIdRange.getRight() - lastDocIdRange.getLeft() + 1;
            numNulls += countNulls(nullBitmap, lastDocIdRange.getLeft(), lastDocIdRange.getRight());
            lastDocIdRange = docIdRange;
          }
        }
        count += lastDocIdRange.getRight() - lastDocIdRange.getLeft() + 1;
        numNulls += countNulls(nullBitmap, lastDocIdRange.getLeft(), lastDocIdRange.getRight());
      }
    }
    return toNumTrueDocs(count, numNulls, exclusive);
  }

  /// Returns how many null rows fall in the inclusive document id range, or 0 without a null bitmap.
  private static int countNulls(@Nullable ImmutableRoaringBitmap nullBitmap, int startDocId, int endDocId) {
    return nullBitmap != null ? (int) nullBitmap.rangeCardinality(startDocId, endDocId + 1L) : 0;
  }

  @Override
  public boolean canProduceBitmaps() {
    return true;
  }

  @Override
  public BitmapCollection getBitmaps() {
    MutableRoaringBitmap bitmap;
    boolean exclusive = _predicateEvaluator.isExclusive();
    if (_predicateEvaluator instanceof SortedDictionaryBasedRangePredicateEvaluator) {
      // For RANGE predicate, use start/end document id to construct a new document id range
      SortedDictionaryBasedRangePredicateEvaluator rangePredicateEvaluator =
          (SortedDictionaryBasedRangePredicateEvaluator) _predicateEvaluator;
      int startDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getStartDictId(), _numDocs).getLeft();
      // NOTE: End dictionary id is exclusive in OfflineDictionaryBasedRangePredicateEvaluator.
      int endDocId = _sortedIndexReader.getDocIds(rangePredicateEvaluator.getEndDictId() - 1, _numDocs).getRight();
      bitmap = MutableRoaringBitmap.bitmapOfRange(startDocId, endDocId + 1L);
    } else {
      int[] dictIds =
          exclusive ? _predicateEvaluator.getNonMatchingDictIds() : _predicateEvaluator.getMatchingDictIds();
      int numDictIds = dictIds.length;
      // NOTE: PredicateEvaluator without matching/non-matching dictionary ids should not reach here.
      Preconditions.checkState(numDictIds > 0);
      if (numDictIds == 1) {
        IntPair docIdRange = _sortedIndexReader.getDocIds(dictIds[0], _numDocs);
        bitmap = MutableRoaringBitmap.bitmapOfRange(docIdRange.getLeft(), docIdRange.getRight() + 1L);
      } else {
        bitmap = RoaringBitmapUtils.fromInclusiveRanges(getMergedDocIdRanges(dictIds));
      }
    }
    return new BitmapCollection(_numDocs, exclusive, bitmap).excludingNulls(getNullBitmap());
  }


  @Override
  public List<Operator> getChildOperators() {
    return List.of();
  }

  @Override
  public String toExplainString() {
    StringBuilder stringBuilder = new StringBuilder(EXPLAIN_NAME).append("(indexLookUp:sorted_index");
    stringBuilder.append(",operator:").append(_predicateEvaluator.getPredicate().getType());
    stringBuilder.append(",predicate:").append(_predicateEvaluator.getPredicate().toString());
    return stringBuilder.append(')').toString();
  }

  @Override
  protected String getExplainName() {
    return CaseFormat.UPPER_UNDERSCORE.to(CaseFormat.UPPER_CAMEL, EXPLAIN_NAME);
  }

  @Override
  protected void explainAttributes(ExplainAttributeBuilder attributeBuilder) {
    super.explainAttributes(attributeBuilder);
    attributeBuilder.putString("indexLookUp", "sorted_index");
    attributeBuilder.putString("operator", _predicateEvaluator.getPredicate().getType().name());
    attributeBuilder.putString("predicate", _predicateEvaluator.getPredicate().toString());
  }
}
