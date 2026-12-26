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

import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.index.IndexReader;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Reader of a text index.
///
/// A method that returns documents runs the search on each call and returns a new bitmap, which the caller can modify,
/// see [IndexReader].
public interface TextIndexReader extends IndexReader {
  /// Returns the matching dictionary ids for the given search query (optional).
  ImmutableRoaringBitmap getDictIds(String searchQuery);

  /// Returns matching dictionary ids using the same query options as [#getDocIds(String, String, int)].
  default ImmutableRoaringBitmap getDictIds(String searchQuery, @Nullable String optionsString) {
    if (optionsString != null) {
      throw new UnsupportedOperationException("Dictionary text query options are not supported by this reader");
    }
    return getDictIds(searchQuery);
  }

  /// Dictionary-id counterpart of [#getDocIds(String, String, QueryScopedCache, int)].
  /// Only parsed queries may be shared across readers. Matching dictionary ids remain segment-specific.
  default ImmutableRoaringBitmap getDictIds(String searchQuery, @Nullable String optionsString,
      @Nullable QueryScopedCache queryScopedCache) {
    return getDictIds(searchQuery, optionsString);
  }

  /// Returns the ids of the documents matching the given search query among the first `numDocs` documents, see
  /// [IndexReader].
  /// This is the legacy entry point retained for backward compatibility.
  MutableRoaringBitmap getDocIds(String searchQuery, int numDocs);

  /// Returns the matching document ids for the given search query with options string.
  /// This method allows passing options as a string parameter that will be parsed internally.
  /// Lucene-based text index readers should implement this method.
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  /// @param numDocs Number of documents the caller counted
  /// @return Matching document ids
  default MutableRoaringBitmap getDocIds(String searchQuery, @Nullable String optionsString, int numDocs) {
    // Default implementation falls back to the legacy method for backward compatibility.
    return getDocIds(searchQuery, numDocs);
  }

  /// Returns the matching document ids, reusing a query-scoped parse when the implementation supports it.
  ///
  /// Parsing a search string depends only on the string and the column's index configuration, so every
  /// segment of one request would otherwise repeat identical work. Implementations that parse should
  /// derive their cache key from the search string, the options and the configuration that affects
  /// parsing. A `null` cache means "do not share", and must behave exactly like the two-argument form.
  ///
  /// Only the *parsed query* is shared. Doc ids are per-segment and must never be cached across readers.
  default MutableRoaringBitmap getDocIds(String searchQuery, @Nullable String optionsString,
      @Nullable QueryScopedCache queryScopedCache, int numDocs) {
    return getDocIds(searchQuery, optionsString, numDocs);
  }

  /// Returns the number of documents matching the given search query, without materializing the matching
  /// document ids.
  ///
  /// A `count(*)` with a text-match filter only needs the size of the match set, not its contents. Building a
  /// full bitmap of matching doc ids first is wasted work that grows with the number of matches, which on a
  /// high-frequency term over a large segment is most of the query cost. Implementations backed by an inverted
  /// index can usually read the count from index metadata instead.
  ///
  /// The default implementation falls back to materializing the doc ids, so an implementation that cannot do
  /// better keeps its current behaviour.
  ///
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  /// @param numDocs Number of documents the caller counted
  /// @return the number of matching documents
  default int getNumMatchingDocs(String searchQuery, @Nullable String optionsString, int numDocs) {
    return getDocIds(searchQuery, optionsString, numDocs).getCardinality();
  }

  /// Counting counterpart of [#getDocIds(String, String, QueryScopedCache, int)].
  default int getNumMatchingDocs(String searchQuery, @Nullable String optionsString,
      @Nullable QueryScopedCache queryScopedCache, int numDocs) {
    return getNumMatchingDocs(searchQuery, optionsString, numDocs);
  }

  /// Returns a relevance score for every document matching the given search query among the first `numDocs`
  /// documents, keyed by Pinot doc id, see [IndexReader].
  ///
  /// Lucene-based readers score with the searcher's similarity (BM25 with `k1 = 1.2`, `b = 0.75` by default).
  /// Documents that do not match are absent from the returned map. Scores are computed from the statistics of
  /// this index only (document frequency, average field length), so they are comparable within one segment but
  /// not across segments.
  ///
  /// Lucene readers use the parser and options from [#getDocIds(String, String, int)]. Field references must resolve
  /// to the scoring column. Queries whose fields cannot be determined are rejected.
  ///
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  /// @param numDocs Number of documents the caller counted
  /// @return map from Pinot doc id to score, containing only matching documents
  default Int2FloatMap getDocScores(String searchQuery, @Nullable String optionsString, int numDocs) {
    throw new UnsupportedOperationException(
        "Relevance scoring is not supported by text index reader: " + getClass().getSimpleName());
  }

  /// Like [#getDocScores(String, String, int)], but when `globalStats` is given the similarity uses those corpus
  /// statistics (document count, average field length, per-term document frequency) instead of this index's own,
  /// so that scores are comparable across segments. Merge [#getTextScoreStats] over every segment for the same query.
  /// Lucene readers use local statistics when the supplied result contains no fields. With nonempty statistics,
  /// scoring fails if required counters are missing or inconsistent with the local index.
  ///
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  /// @param globalStats corpus statistics to score with, or `null` to use this index's statistics
  /// @param numDocs Number of documents the caller counted
  /// @return map from Pinot doc id to score, containing only matching documents
  default Int2FloatMap getDocScores(String searchQuery, @Nullable String optionsString,
      @Nullable TextScoreStats globalStats, int numDocs) {
    if (globalStats == null) {
      return getDocScores(searchQuery, optionsString, numDocs);
    }
    throw new UnsupportedOperationException(
        "Relevance scoring with global statistics is not supported by text index reader: "
            + getClass().getSimpleName());
  }

  /// Per-query relevance scorer that computes scores on demand for each block of Pinot document IDs.
  ///
  /// Not thread-safe: like transform functions, one instance serves one segment on a single thread.
  /// Implementations must hold no closeable or pooled resources because transform functions have no close hook.
  @FunctionalInterface
  interface DocScorer {
    /// Writes the relevance score of `docIds[0 .. length - 1]` into `scores[0 .. length - 1]`.
    /// Non-matching documents receive `0.0`.
    ///
    /// @param docIds Pinot document IDs for the current block (only indices `[0, length)` are read)
    /// @param length number of documents in the block
    /// @param scores output array of length at least `length`
    void scoreDocs(int[] docIds, int length, double[] scores);
  }

  /// Creates a block-level [DocScorer] for `searchQuery` among the first `numDocs` documents, avoiding materializing
  /// scores for the entire segment when only a subset of documents is requested.
  ///
  /// The default implementation eagerly calls [#getDocScores(String, String, TextScoreStats, int)] so existing
  /// implementations keep their current behavior (including single-snapshot consistency for consuming segments).
  /// Subclasses of a reader that overrides this method (such as `LuceneTextIndexReader`) must also override
  /// `createDocScorer` if they override `getDocScores`.
  ///
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  /// @param globalStats corpus statistics to score with, or `null` to use this index's statistics
  /// @param numDocs Number of documents the caller counted
  /// @return a single-threaded, resource-free [DocScorer] for this segment
  default DocScorer createDocScorer(String searchQuery, @Nullable String optionsString,
      @Nullable TextScoreStats globalStats, int numDocs) {
    Int2FloatMap scores = getDocScores(searchQuery, optionsString, globalStats, numDocs);
    return (docIds, length, output) -> {
      for (int i = 0; i < length; i++) {
        output[i] = scores.getOrDefault(docIds[i], 0f);
      }
    };
  }

  /// Returns this index's statistics for the terms of `searchQuery`, parsed and analyzed exactly as
  /// [#getDocScores(String, String, int)] parses it: per queried field the collection statistics, and per query term
  /// its document frequency and total term frequency. Merging the result of every segment gives the statistics of
  /// the whole corpus, to pass to [#getDocScores(String, String, TextScoreStats, int)]. Lucene supports term and
  /// phrase queries, Boolean and boosted combinations, and uncapped constant-score multi-term queries.
  /// Index-dependent scoring rewrites such as fuzzy or synonym expansion require local scoring.
  ///
  /// @param searchQuery The search query string
  /// @param optionsString Options string in format "key1=value1,key2=value2", can be null
  default TextScoreStats getTextScoreStats(String searchQuery, @Nullable String optionsString) {
    throw new UnsupportedOperationException(
        "Text score statistics are not supported by text index reader: " + getClass().getSimpleName());
  }

  /// Marker method that allows to differentiate between single-column and multi-column text index reader .
  default boolean isMultiColumn() {
    return false;
  }

  /// Whether this text index was built over the column dictionary (one entry per distinct value) rather than per row.
  /// When true, [#getDictIds(String, String)] returns matching dictionary ids, which callers resolve to rows.
  /// [#getDocIds(String, int)] and [#getNumMatchingDocs(String, String, int)] are only supported for per-row indexes.
  default boolean isBuildOnDictionary() {
    return false;
  }

  /// Returns the number of documents that are searchable in the index. For near-realtime indexes
  /// (e.g. Lucene on consuming segments), this may be less than the total segment doc count because
  /// recently ingested documents may not yet be visible to the index searcher. For offline/completed
  /// segments, this returns -1 (meaning all docs are searchable).
  ///
  /// This is used to implement the "searchable doc fence" for NOT filters: when inverting a
  /// text match result, only docs within \[0, searchableDocCount) are considered, preventing
  /// unindexed documents from appearing as false positives.
  ///
  /// @return the number of searchable documents, or -1 if all documents are searchable
  default int getSearchableDocCount() {
    return -1;
  }
}
