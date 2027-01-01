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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;


/// Recognizes an exhaustive disjunction of K-term conjunctions over the score's N unboosted terms.
/// Every eligible document matches at least K score clauses. Matching terms and BM25 weights stay unchanged.
final class ThresholdRankQuery {
  private ThresholdRankQuery() {
  }

  @Nullable
  static Query fold(Query score, Query filter) {
    if (!(score instanceof BooleanQuery scoring) || !(filter instanceof BooleanQuery alternatives)
        || scoring.getMinimumNumberShouldMatch() > 1 || alternatives.getMinimumNumberShouldMatch() > 1) {
      return null;
    }
    int terms = scoring.clauses().size();
    if (terms < 3 || terms > 8 || alternatives.clauses().isEmpty()) {
      return null;
    }
    Map<Query, Integer> bits = new HashMap<>();
    for (BooleanClause clause : scoring.clauses()) {
      if (clause.occur() != BooleanClause.Occur.SHOULD || !(clause.query() instanceof TermQuery)
          || bits.put(clause.query(), 1 << bits.size()) != null) {
        return null;
      }
    }
    if (!(alternatives.clauses().getFirst().query() instanceof BooleanQuery first)) {
      return null;
    }
    int threshold = first.clauses().size();
    if (threshold < 2 || threshold >= terms || alternatives.clauses().size() != combinations(terms, threshold)
        || 2 + terms + (threshold + 1) * alternatives.clauses().size() > IndexSearcher.getMaxClauseCount()) {
      return null;
    }
    Set<Integer> seen = new HashSet<>();
    for (BooleanClause clause : alternatives) {
      if (clause.occur() != BooleanClause.Occur.SHOULD || !(clause.query() instanceof BooleanQuery conjunction)
          || conjunction.getMinimumNumberShouldMatch() != 0 || conjunction.clauses().size() != threshold) {
        return null;
      }
      int mask = 0;
      for (BooleanClause condition : conjunction) {
        Integer bit = bits.get(condition.query());
        if (!condition.isRequired() || bit == null || (mask & bit) != 0) {
          return null;
        }
        mask |= bit;
      }
      if (!seen.add(mask)) {
        return null;
      }
    }
    var result = new BooleanQuery.Builder().setMinimumNumberShouldMatch(threshold);
    for (BooleanClause clause : scoring) {
      result.add(clause);
    }
    return result.build();
  }

  private static int combinations(int n, int k) {
    int count = 1;
    for (int i = 1; i <= k; i++) {
      count = count * (n - i + 1) / i;
    }
    return count;
  }
}
