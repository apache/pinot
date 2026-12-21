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
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.segment.spi.index.IndexReader;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


/// Reader for json index.
public interface JsonIndexReader extends IndexReader {

  /// Returns the matching document ids for the given filter string.
  ///
  /// The returned bitmap MUST be treated as read-only. It may be a borrowed view backed by the index's underlying
  /// (possibly memory-mapped) storage, so it is valid only while the segment/index is held open and must not be
  /// mutated. Callers that need to mutate the result should first copy it via
  /// [ImmutableRoaringBitmap#toMutableRoaringBitmap()]. Stock readers still return a freshly-allocated bitmap; an
  /// mmap-backed reader may return the posting list directly to avoid a per-call copy.
  ImmutableRoaringBitmap getMatchingDocIds(String filterString);

  /// Returns the matching document ids for the given filter context. See [#getMatchingDocIds(String)] for the
  /// read-only borrowed-bitmap contract.
  ImmutableRoaringBitmap getMatchingDocIds(Object filterCtx);

  /// Returns the matching document ids for the given filter. See [#getMatchingDocIds(String)] for the read-only
  /// borrowed-bitmap contract.
  ///
  /// @param flatDocCountFilter predicate used to filter results based on number of matched flattened document
  default ImmutableRoaringBitmap getMatchingDocIds(String documentFilter, String flatDocCountFilter) {
    return getMatchingDocIds(documentFilter);
  }

  /// For an array of docIds and context specific to a JSON key, returns the corresponding sv value for each docId.
  /// @param docIds array of docIds
  /// @param length length of the array
  /// @param matchingValueToDocs Map from each unique value for the jsonPathKey value to the flattened docId
  ///                                     posting list
  /// @param isFlattenedDocIds whether the docIds are flattened or unflattened
  /// @return String\[\] where String\[i\] is the sv value for docIds\[i\]
  String[] getValuesSV(int[] docIds, int length, Map<String, RoaringBitmap> matchingValueToDocs,
      boolean isFlattenedDocIds);

  /// For an array of docIds and context specific to a JSON key, returns the corresponding mv array for each docId.
  /// @param docIds array of docIds
  /// @param length length of the array
  /// @param matchingValueToFlattenedDocs Map from each unique value for the jsonPathKey value to the flattened docId
  ///                                     posting list
  /// @return String\[\]\[\] where String\[i\] is the mv array for docIds\[i\]
  String[][] getValuesMV(int[] docIds, int length, Map<String, RoaringBitmap> matchingValueToFlattenedDocs);

  /// For a JSON key, returns a Map from each value to the flattened docId posting list. This map should be used to
  /// avoid reading and converting the posting list of flattened docIds to real docIds
  Map<String, RoaringBitmap> getMatchingFlattenedDocsMap(String key, @Nullable String filterJsonString);

  /// Converts the flattened docIds to real docIds using the map returned by getMatchingFlattenedDocsMap
  void convertFlattenedDocIdsToDocIds(Map<String, RoaringBitmap> flattenedDocIdsMap);

  /// Returns only the distinct value strings for the given key that match the optional filter, without materializing
  /// per-value posting list bitmaps or converting flattened doc IDs. This is significantly faster than
  /// [#getMatchingFlattenedDocsMap] followed by [#convertFlattenedDocIdsToDocIds] when only the distinct
  /// values are needed (e.g. fully-pushed-down DISTINCT queries).
  ///
  /// The default implementation delegates to [#getMatchingFlattenedDocsMap] and returns its key set.
  /// Implementations should override for better performance.
  default Set<String> getMatchingDistinctValues(String key, @Nullable String filterJsonString) {
    return getMatchingFlattenedDocsMap(key, filterJsonString).keySet();
  }

  /// Returns true if the given JSON path is indexed and can be used for index-based operations
  /// (e.g. getMatchingFlattenedDocsMap, JsonIndexDistinctOperator).
  /// OSS JSON index indexes all paths, so always returns true. Composite JSON index with
  /// selective indexing returns true only for paths in invertedIndexConfigs.
  default boolean isPathIndexed(String jsonPath) {
    return true;
  }

  /// Returns the sub-index that answers each predicate of the given filter, as `(JSON path, sub-index)` pairs in filter
  /// order, for EXPLAIN output, or null when the reader has no sub-indexes to report (the default). E.g. a composite
  /// JSON index can report `($.city, fst)`. A path can repeat when several predicates use it.
  @Nullable
  default List<Pair<String, String>> explainSubIndexes(String filterString) {
    return null;
  }
}
