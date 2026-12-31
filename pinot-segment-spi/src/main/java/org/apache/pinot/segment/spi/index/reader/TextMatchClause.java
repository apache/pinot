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
package org.apache.pinot.segment.spi.index.reader;

import java.util.List;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// One `TEXT_MATCH` predicate of a conjunction that a text index evaluates as a whole, see
/// [TextIndexReader#getDocIds(List, QueryScopedCache, int)].
///
/// @param searchQuery the search query string of the predicate
/// @param optionsString the options string of the predicate in format "key1=value1,key2=value2", can be null
/// @param negated whether the conjunction takes the negation of the predicate, i.e. the documents it does not match
public record TextMatchClause(String searchQuery, @Nullable String optionsString, boolean negated) {

  /// Returns the documents the conjunction of the given clauses selects, computed from the documents each clause
  /// matches on its own: the intersection of the documents of the clauses that are not negated, minus the documents
  /// of the negated ones. `matcher` returns the documents the search query of a clause matches, whether the clause is
  /// negated or not, in a bitmap that can be modified. At least one clause must not be negated.
  public static MutableRoaringBitmap evaluateSeparately(List<TextMatchClause> clauses,
      Function<TextMatchClause, MutableRoaringBitmap> matcher) {
    MutableRoaringBitmap docIds = null;
    for (TextMatchClause clause : clauses) {
      if (!clause.negated()) {
        MutableRoaringBitmap clauseDocIds = matcher.apply(clause);
        if (docIds == null) {
          docIds = clauseDocIds;
        } else {
          docIds.and(clauseDocIds);
        }
      }
    }
    for (TextMatchClause clause : clauses) {
      if (clause.negated()) {
        docIds.andNot(matcher.apply(clause));
      }
    }
    return docIds;
  }
}
