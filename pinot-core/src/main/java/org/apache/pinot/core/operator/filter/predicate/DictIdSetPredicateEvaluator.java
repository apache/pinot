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
package org.apache.pinot.core.operator.filter.predicate;

import java.util.BitSet;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.segment.spi.index.reader.Dictionary;


/// A dictionary-based predicate evaluator over a fixed set of matching dictionary ids.
///
/// The planner builds it for a predicate on a function of one dictionary-encoded column, such as
/// `BITAND(col, 33) = 0`: it runs the function once per dictionary value and records which dictionary ids match (see
/// [DictionaryExpressionPredicateEvaluatorFactory]). The evaluator then works like the one of a predicate on the column
/// itself, so the sorted index, the inverted index or a scan of the dictionary ids can answer it.
///
/// [#getPredicate()] returns the original predicate, so the plan shows the expression. [#getPredicateType()] does not
/// return the type of that predicate. It returns [Predicate.Type#IN] when the evaluator lists the matching dictionary
/// ids, and [Predicate.Type#NOT_IN] when it lists the non-matching ones because they are fewer. The filter operators
/// pick their algorithm from this type: with the original type, a range predicate would reach the range index, which
/// reads the bounds of the predicate as bounds on the column.
///
/// The exclusive form ([Predicate.Type#NOT_IN]) is used only for a single-value column. On a multi-value column a row
/// matches when one of its values matches, and only the inclusive form gives that semantics. Today the factory accepts
/// only single-value columns. The multi-value form is here for the planned extension to multi-value columns.
///
/// The evaluator holds no null semantics. A null row stores the default null value of the column, whose dictionary
/// id can match. The column filter operators remove the null rows from the result under null handling.
///
/// Immutable after construction, except for the lazily computed id arrays, so it is safe to share between threads like
/// the other dictionary-based evaluators.
public class DictIdSetPredicateEvaluator extends BaseDictionaryBasedPredicateEvaluator {
  private final BitSet _matchingDictIdSet;
  private final int _numDictIds;
  private final int _numMatchingDictIds;
  private final Predicate.Type _predicateType;

  /// @param predicate the original predicate, whose left-hand side is a function of the column
  /// @param dictionary the dictionary of the column
  /// @param matchingDictIdSet the dictionary ids in `[0, numDictIds)` for which the predicate is true. The evaluator
  ///                          takes ownership of it.
  /// @param numDictIds the number of dictionary ids evaluated, the length of the dictionary
  /// @param singleValue whether the column is single-value. Only a single-value column can use the exclusive form.
  public DictIdSetPredicateEvaluator(Predicate predicate, Dictionary dictionary, BitSet matchingDictIdSet,
      int numDictIds, boolean singleValue) {
    super(predicate, dictionary);
    _matchingDictIdSet = matchingDictIdSet;
    _numDictIds = numDictIds;
    _numMatchingDictIds = matchingDictIdSet.cardinality();
    int numNonMatchingDictIds = numDictIds - _numMatchingDictIds;
    _alwaysTrue = numNonMatchingDictIds == 0;
    _alwaysFalse = _numMatchingDictIds == 0;
    _predicateType =
        singleValue && numNonMatchingDictIds < _numMatchingDictIds ? Predicate.Type.NOT_IN : Predicate.Type.IN;
  }

  @Override
  public Predicate.Type getPredicateType() {
    return _predicateType;
  }

  @Override
  public boolean applySV(int dictId) {
    return _matchingDictIdSet.get(dictId);
  }

  /// A multi-value row matches when one of its values matches, also in the exclusive form.
  @Override
  public boolean applyMV(int[] dictIds, int length) {
    for (int i = 0; i < length; i++) {
      if (_matchingDictIdSet.get(dictIds[i])) {
        return true;
      }
    }
    return false;
  }

  @Override
  public int getNumMatchingItems() {
    return isExclusive() ? _numMatchingDictIds - _numDictIds : _numMatchingDictIds;
  }

  @Override
  protected int[] calculateMatchingDictIds() {
    int[] matchingDictIds = new int[_numMatchingDictIds];
    int index = 0;
    for (int dictId = _matchingDictIdSet.nextSetBit(0); dictId >= 0;
        dictId = _matchingDictIdSet.nextSetBit(dictId + 1)) {
      matchingDictIds[index++] = dictId;
    }
    return matchingDictIds;
  }

  @Override
  protected int[] calculateNonMatchingDictIds() {
    int[] nonMatchingDictIds = new int[_numDictIds - _numMatchingDictIds];
    int index = 0;
    for (int dictId = _matchingDictIdSet.nextClearBit(0); dictId < _numDictIds;
        dictId = _matchingDictIdSet.nextClearBit(dictId + 1)) {
      nonMatchingDictIds[index++] = dictId;
    }
    return nonMatchingDictIds;
  }
}
