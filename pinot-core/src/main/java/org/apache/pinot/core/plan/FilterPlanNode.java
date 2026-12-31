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
package org.apache.pinot.core.plan;

import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.predicate.JsonMatchPredicate;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.request.context.predicate.TextMatchPredicate;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityPredicate;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityRadiusPredicate;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.core.geospatial.transform.function.StDistanceFunction;
import org.apache.pinot.core.operator.docidsets.AndRestrictionPushdown.Strategy;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.BitmapBasedFilterOperator;
import org.apache.pinot.core.operator.filter.BitmapCollection;
import org.apache.pinot.core.operator.filter.EmptyFilterOperator;
import org.apache.pinot.core.operator.filter.ExactVectorScanFilterOperator;
import org.apache.pinot.core.operator.filter.ExpressionFilterOperator;
import org.apache.pinot.core.operator.filter.FilterOperatorUtils;
import org.apache.pinot.core.operator.filter.H3InclusionIndexFilterOperator;
import org.apache.pinot.core.operator.filter.H3IndexFilterOperator;
import org.apache.pinot.core.operator.filter.InvertedIndexFilterOperator;
import org.apache.pinot.core.operator.filter.JsonMatchFilterOperator;
import org.apache.pinot.core.operator.filter.MapFilterOperator;
import org.apache.pinot.core.operator.filter.MatchAllFilterOperator;
import org.apache.pinot.core.operator.filter.RangeIndexBasedFilterOperator;
import org.apache.pinot.core.operator.filter.RowLevelSecurityFilterOperator;
import org.apache.pinot.core.operator.filter.SortedIndexBasedFilterOperator;
import org.apache.pinot.core.operator.filter.TextMatchFilterOperator;
import org.apache.pinot.core.operator.filter.VectorDistanceUtils;
import org.apache.pinot.core.operator.filter.VectorRadiusFilterOperator;
import org.apache.pinot.core.operator.filter.VectorSearchDistances;
import org.apache.pinot.core.operator.filter.VectorSearchMode;
import org.apache.pinot.core.operator.filter.VectorSearchParams;
import org.apache.pinot.core.operator.filter.VectorSearchStrategy;
import org.apache.pinot.core.operator.filter.VectorSimilarityFilterOperator;
import org.apache.pinot.core.operator.filter.predicate.DictIdSetPredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.DictionaryExpressionPredicateEvaluatorFactory;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluatorProvider;
import org.apache.pinot.core.operator.filter.predicate.TextMatchDictIdPredicateEvaluatorFactory;
import org.apache.pinot.core.operator.transform.function.ItemTransformFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.QueryContext.SegmentRowFilter;
import org.apache.pinot.core.query.request.context.utils.QueryContextUtils;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.creator.VectorBackendType;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.multicolumntext.MultiColumnTextMetadata;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.FilterAwareVectorIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.segment.spi.index.reader.VectorIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.CommonConstants.Server.ExpressionDictFilterMode;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


public class FilterPlanNode implements PlanNode {
  /// In [ExpressionDictFilterMode#AUTO], a predicate on a function of one column keeps the per-row path when the
  /// index-based siblings in its AND match fewer than this many documents per value of the dictionary of the column.
  private static final int MIN_CANDIDATE_DOCS_PER_DICT_ID = 4;

  private final IndexSegment _indexSegment;
  private final SegmentContext _segmentContext;
  private final QueryContext _queryContext;
  private final FilterContext _filter;
  /// The row-level security filter to apply before [#_filter], or `null`. Only the main filter of the query applies it:
  /// the sub-filter of a filtered aggregation is ANDed with the main filter, which already applies it.
  @Nullable
  private final FilterContext _rowFilter;
  /// Documents a vector predicate may consider as candidates for this query, or null when the query places no such
  /// restriction. Held by reference; the snapshot is not modified while the plan executes.
  @Nullable
  private ImmutableRoaringBitmap _requiredVectorDocIds;
  /// Number of documents the filter covers, or -1 until the plan runs and reads it from the segment.
  private int _numDocs;
  /// The plan this one was created from, whose result is combined with the result of this plan, or `null`. The number
  /// of searchable documents of a text index is taken from it.
  @Nullable
  private final FilterPlanNode _mainFilterPlan;
  /// Number of searchable documents of each text index a predicate was planned on, or `null` until the first one is
  /// read. A consuming segment can refresh an index while the filters are planned, so the number is read once per
  /// index for the predicates on it to search the same documents.
  @Nullable
  private Map<TextIndexReader, Integer> _numSearchableDocs;

  // Cache the predicate evaluators
  private final List<Pair<Predicate, PredicateEvaluator>> _predicateEvaluators = new ArrayList<>(4);

  public FilterPlanNode(SegmentContext segmentContext, QueryContext queryContext) {
    this(segmentContext, queryContext, null);
  }

  public FilterPlanNode(SegmentContext segmentContext, QueryContext queryContext, @Nullable FilterContext filter) {
    this(segmentContext, queryContext, filter, -1);
  }

  /// Creates a plan whose filter covers the first `numDocs` documents of the segment, or, when `numDocs` is -1, the
  /// documents the segment holds when the plan runs.
  public FilterPlanNode(SegmentContext segmentContext, QueryContext queryContext, @Nullable FilterContext filter,
      int numDocs) {
    this(segmentContext, queryContext, filter, numDocs, null);
  }

  /// Creates a plan for a filter whose result is combined with the result of the given plan, which has run. A
  /// consuming segment keeps indexing and refreshes its indexes between the two plans, so this plan covers the
  /// documents the given plan covers and searches the same documents of each text index.
  public FilterPlanNode(FilterPlanNode mainFilterPlan, FilterContext filter) {
    this(mainFilterPlan._segmentContext, mainFilterPlan._queryContext, filter, mainFilterPlan._numDocs, mainFilterPlan);
  }

  private FilterPlanNode(SegmentContext segmentContext, QueryContext queryContext, @Nullable FilterContext filter,
      int numDocs, @Nullable FilterPlanNode mainFilterPlan) {
    _indexSegment = segmentContext.getIndexSegment();
    _segmentContext = segmentContext;
    _queryContext = queryContext;
    _filter = filter != null ? filter : _queryContext.getFilter();
    _rowFilter = filter != null ? null : _queryContext.getRowFilter(_indexSegment);
    _numDocs = numDocs;
    _mainFilterPlan = mainFilterPlan;
  }

  @Override
  public BaseFilterOperator run() {
    if (_filter != null && _queryContext.getSegmentRowFilter(_indexSegment) != null
        && containsVectorPredicate(_filter)) {
      // Top-K candidate generation must be restricted by the policy, not just its returned document IDs.
      throw new BadQueryRequestException("Vector top-K is not supported with logical-table row-level security");
    }
    // Read the snapshot before the document count, never the other way round. Under a consistent upsert view, a
    // consuming segment publishes a row by adding it, then raising the count, then marking it valid, so reading the
    // count last keeps every valid document of the snapshot below it. See FilterPlanNodeTest#testConsistentSnapshot.
    MutableRoaringBitmap docIdsSnapshot = _segmentContext.getDocIdsSnapshot();
    if (_numDocs < 0) {
      _numDocs = _indexSegment.getSegmentMetadata().getTotalDocs();
    }
    int numDocs = _numDocs;
    if (docIdsSnapshot != null) {
      // Without a consistent upsert view, the segment marks a row valid before adding it, so the snapshot can hold
      // documents past the count. Such a snapshot is a copy made for this query. The snapshot of a consistent view is
      // shared by the queries, but holds no such document, so truncating never modifies it.
      RoaringBitmapUtils.truncate(docIdsSnapshot, numDocs);
      // A snapshot that has every document restricts nothing, so drop it to plan the segment like one without a
      // snapshot. A consuming segment keeps it, because its dictionary and metadata can describe a newer document that
      // replaces one in the snapshot.
      if (docIdsSnapshot.getCardinality() == numDocs && !_indexSegment.getSegmentMetadata().isMutableSegment()) {
        docIdsSnapshot = null;
      }
    }
    // Vector top-K is not monotonic, so a restricted visible-document set must reach candidate generation instead of
    // only being intersected with the result. Test the snapshot first so ordinary queries skip the filter tree walk.
    _requiredVectorDocIds = docIdsSnapshot != null && _filter != null && containsVectorPredicate(_filter)
        ? docIdsSnapshot : null;

    // Candidate generation and the outer valid-document AND must observe the same document set for this query.
    ImmutableRoaringBitmap outerDocIdsSnapshot = docIdsSnapshot;

    if (_rowFilter != null && _queryContext.getAndRestrictionPushdown().getStrategy() == Strategy.STREAMING) {
      FilterContext streamingPredicate = QueryContextUtils.getRlsStreamingPredicate(_queryContext);
      if (streamingPredicate != null) {
        BaseFilterOperator rowFilterOperator = constructRowFilterOperator(numDocs);
        if (rowFilterOperator.isResultEmpty()) {
          return EmptyFilterOperator.getInstance();
        }
        BaseFilterOperator userFilterOperator = constructPhysicalOperator(streamingPredicate, numDocs);
        if (userFilterOperator.isResultEmpty()) {
          return userFilterOperator;
        }
        // Retain the same candidate boundary when the policy matches every document in this segment.
        return new RowLevelSecurityFilterOperator(rowFilterOperator, userFilterOperator, outerDocIdsSnapshot,
            _queryContext, numDocs);
      }
    }

    BaseFilterOperator filterOperator = _filter != null ? constructPhysicalOperator(_filter, numDocs) : null;
    if (_rowFilter != null && (filterOperator == null || !filterOperator.isResultEmpty())) {
      BaseFilterOperator rowFilterOperator = constructRowFilterOperator(numDocs);
      if (rowFilterOperator.isResultEmpty()) {
        return EmptyFilterOperator.getInstance();
      }
      if (!rowFilterOperator.isResultMatchingAll()) {
        return new RowLevelSecurityFilterOperator(rowFilterOperator,
            filterOperator != null ? filterOperator : new MatchAllFilterOperator(numDocs), outerDocIdsSnapshot,
            _queryContext, numDocs);
      }
      // The RLS filter matches every document of the segment, so the user filter runs as without RLS
    }

    if (filterOperator != null) {
      if (outerDocIdsSnapshot != null) {
        BaseFilterOperator validDocFilter =
            new BitmapBasedFilterOperator(outerDocIdsSnapshot, false, numDocs);
        return FilterOperatorUtils.getAndFilterOperator(_queryContext, Arrays.asList(filterOperator, validDocFilter),
            numDocs);
      } else {
        return filterOperator;
      }
    } else if (outerDocIdsSnapshot != null) {
      return new BitmapBasedFilterOperator(outerDocIdsSnapshot, false, numDocs);
    } else {
      return new MatchAllFilterOperator(numDocs);
    }
  }

  /// Builds the operator of the row-level security filter. Its predicate evaluators are not added to
  /// [#getPredicateEvaluators()]: that list describes only [#_filter].
  private BaseFilterOperator constructRowFilterOperator(int numDocs) {
    int numPredicateEvaluators = _predicateEvaluators.size();
    SegmentRowFilter segmentRowFilter = _queryContext.getSegmentRowFilter(_indexSegment);
    Schema schema = segmentRowFilter != null ? segmentRowFilter.schema() : _queryContext.getSchema();
    BaseFilterOperator rowFilterOperator =
        constructPhysicalOperator(_rowFilter, numDocs, schema, Integer.MAX_VALUE);
    _predicateEvaluators.subList(numPredicateEvaluators, _predicateEvaluators.size()).clear();
    return rowFilterOperator;
  }

  /// Returns the number of documents the given text index searches, which is read once per index.
  private int getNumSearchableDocs(TextIndexReader textIndexReader, int numDocs) {
    if (_mainFilterPlan != null) {
      return _mainFilterPlan.getNumSearchableDocs(textIndexReader, numDocs);
    }
    if (_numSearchableDocs == null) {
      _numSearchableDocs = new IdentityHashMap<>(2);
    }
    return _numSearchableDocs.computeIfAbsent(textIndexReader,
        k -> TextMatchFilterOperator.getNumSearchableDocs(k, numDocs));
  }

  /// Returns a mapping from predicates to their evaluators.
  public List<Pair<Predicate, PredicateEvaluator>> getPredicateEvaluators() {
    return _predicateEvaluators;
  }

  /// Returns whether a query can read the values of a column from its dictionary or metadata (e.g. min/max value)
  /// instead of scanning the documents matched by the given filter operator, which must be the one returned by
  /// [#run()].
  ///
  /// The dictionary and the metadata describe every document, so the operator must match every document. On a consuming
  /// segment they are read after the operator is planned, when they can also describe newer documents:
  /// - Without a query filter or row-level security filter, those documents belong in the result as well, so the values
  ///   can be read. The result can then hold values of documents that the operator does not cover. An upsert snapshot
  ///   keeps the operator from matching every document, because a newer document can replace an older one.
  /// - With either filter, those documents may not match it, so the values cannot be read.
  public boolean canUseColumnMetadata(BaseFilterOperator filterOperator) {
    if (!filterOperator.isResultMatchingAll()) {
      return false;
    }
    return (_filter == null && _rowFilter == null) || !_indexSegment.getSegmentMetadata().isMutableSegment();
  }

  /// Returns the number of documents the filter covers, read from the segment when the plan runs unless given at
  /// construction.
  public int getNumDocs() {
    return _numDocs;
  }

  /// H3 index can be applied on ST_Distance iff:
  ///
  /// - Predicate is of type RANGE
  /// - Left-hand-side of the predicate is an ST_Distance function
  /// - One argument of the ST_Distance function is an identifier, the other argument is an literal
  /// - The identifier column has H3 index
  private boolean canApplyH3IndexForDistanceCheck(Predicate predicate, FunctionContext function) {
    if (predicate.getType() != Predicate.Type.RANGE) {
      return false;
    }
    String functionName = function.getFunctionName();
    if (!functionName.equals("st_distance") && !functionName.equals("stdistance")) {
      return false;
    }
    List<ExpressionContext> arguments = function.getArguments();
    if (arguments.size() != 2) {
      throw new BadQueryRequestException("Expect 2 arguments for function: " + StDistanceFunction.FUNCTION_NAME);
    }
    // TODO: handle nested geography/geometry conversion functions
    String columnName = null;
    boolean findLiteral = false;
    for (ExpressionContext argument : arguments) {
      if (argument.getType() == ExpressionContext.Type.IDENTIFIER) {
        columnName = argument.getIdentifier();
      } else if (argument.getType() == ExpressionContext.Type.LITERAL) {
        findLiteral = true;
      }
    }
    if (columnName == null || !findLiteral) {
      return false;
    }
    DataSource dataSource = _indexSegment.getDataSourceNullable(columnName);
    return dataSource != null && dataSource.getH3Index() != null && _queryContext.isIndexUseAllowed(columnName,
        FieldConfig.IndexType.H3);
  }

  /// H3 index can be applied for inclusion check iff:
  ///
  /// - Predicate is of type EQ
  /// - Left-hand-side of the predicate is an ST_Within or ST_Contains function
  /// - For ST_Within, the first argument is an identifier, the second argument is literal
  /// - For ST_Contains function the first argument is literal, the second argument is an identifier
  /// - The identifier column has H3 index
  private boolean canApplyH3IndexForInclusionCheck(Predicate predicate, FunctionContext function) {
    if (predicate.getType() != Predicate.Type.EQ) {
      return false;
    }
    String functionName = function.getFunctionName();
    if (!functionName.equals("stwithin") && !functionName.equals("stcontains")) {
      return false;
    }
    List<ExpressionContext> arguments = function.getArguments();
    if (arguments.size() != 2) {
      throw new BadQueryRequestException("Expect 2 arguments for function: " + functionName);
    }
    // TODO: handle nested geography/geometry conversion functions
    if (functionName.equals("stwithin")) {
      if (arguments.get(0).getType() == ExpressionContext.Type.IDENTIFIER
          && arguments.get(1).getType() == ExpressionContext.Type.LITERAL) {
        String columnName = arguments.get(0).getIdentifier();
        DataSource dataSource = _indexSegment.getDataSourceNullable(columnName);
        return dataSource != null && dataSource.getH3Index() != null && _queryContext.isIndexUseAllowed(columnName,
            FieldConfig.IndexType.H3);
      }
      return false;
    } else {
      if (arguments.get(1).getType() == ExpressionContext.Type.IDENTIFIER
          && arguments.get(0).getType() == ExpressionContext.Type.LITERAL) {
        String columnName = arguments.get(1).getIdentifier();
        DataSource dataSource = _indexSegment.getDataSourceNullable(columnName);
        return dataSource != null && dataSource.getH3Index() != null && _queryContext.isIndexUseAllowed(columnName,
            FieldConfig.IndexType.H3);
      }
      return false;
    }
  }

  private boolean canApplyMapFilter(Predicate predicate) {
    // Get column name and key name from function arguments
    FunctionContext function = predicate.getLhs().getFunction();

    // Check if the function is an ItemTransformFunction
    return function.getFunctionName().equals(ItemTransformFunction.FUNCTION_NAME);
  }

  /// Builds the filter operator of a predicate on a function of one dictionary-encoded column by evaluating the
  /// function once per dictionary value, or returns null when that does not apply (see
  /// [DictionaryExpressionPredicateEvaluatorFactory]). The evaluator then takes the path of a predicate on the column.
  ///
  /// Only immutable segments use it: the dictionary of a consuming segment grows while the query runs. A query with
  /// row-level security, including the per-segment policies of a logical table, keeps the per-row path, so that no user
  /// expression runs on the values of hidden rows.
  ///
  /// In [ExpressionDictFilterMode#AUTO], an index-based sibling in the parent AND that matches fewer than
  /// `MIN_CANDIDATE_DOCS_PER_DICT_ID` documents per dictionary value (`maxCandidateDocs`) also keeps the per-row path.
  /// The dictionary path evaluates every value and then reads the rows of the matching values, often through an OR of
  /// inverted-index bitmaps, whatever the number of candidates.
  @Nullable
  private BaseFilterOperator constructDictionaryExpressionFilterOperator(Predicate predicate, int numDocs,
      Schema schema, int maxCandidateDocs) {
    ExpressionDictFilterMode mode = _queryContext.getExpressionDictFilterMode();
    if (mode == ExpressionDictFilterMode.OFF || _queryContext.getExpressionDictSizeThreshold() <= 0
        || _indexSegment.getSegmentMetadata().isMutableSegment() || _queryContext.hasRowFilter()) {
      return null;
    }
    Set<String> columns = new HashSet<>();
    predicate.getLhs().getColumns(columns);
    if (columns.size() != 1) {
      return null;
    }
    String column = columns.iterator().next();
    DataSource dataSource = _indexSegment.getDataSource(column, schema);
    Dictionary dictionary = dataSource.getDictionary();
    if (mode == ExpressionDictFilterMode.AUTO && dictionary != null
        && maxCandidateDocs < (long) dictionary.length() * MIN_CANDIDATE_DOCS_PER_DICT_ID) {
      return null;
    }
    DictIdSetPredicateEvaluator predicateEvaluator =
        DictionaryExpressionPredicateEvaluatorFactory.newPredicateEvaluator(predicate, column, dataSource, numDocs,
            _queryContext);
    if (predicateEvaluator == null) {
      return null;
    }
    BaseFilterOperator filterOperator =
        FilterOperatorUtils.getDictionaryExpressionLeafFilterOperator(_queryContext, predicateEvaluator, dataSource,
            numDocs, mode);
    _predicateEvaluators.add(Pair.of(predicate, predicateEvaluator));
    return filterOperator;
  }

  private static boolean isPredicateOnFunction(FilterContext filter) {
    return filter.getType() == FilterContext.Type.PREDICATE
        && filter.getPredicate().getLhs().getType() == ExpressionContext.Type.FUNCTION;
  }

  /// Returns whether the operator counts its matching documents from index metadata or the cardinalities of index
  /// bitmaps, without evaluating the filter: a sorted index, a bitmap, an inverted index on a single-value column, and
  /// an exact range index. An inverted index on a multi-value column is excluded: its per-value bitmaps overlap, so the
  /// count materializes their union, and the execution builds the union again. A range index that is not exact must
  /// scan its partial matches to count them. Other indexes, such as text and JSON indexes, run their whole query to
  /// count.
  private boolean hasCheapCount(FilterContext filter, BaseFilterOperator filterOperator, Schema schema) {
    if (filterOperator instanceof InvertedIndexFilterOperator) {
      if (filter.getType() != FilterContext.Type.PREDICATE) {
        return false;
      }
      ExpressionContext lhs = filter.getPredicate().getLhs();
      return lhs.getType() == ExpressionContext.Type.IDENTIFIER
          && _indexSegment.getDataSource(lhs.getIdentifier(), schema).getDataSourceMetadata().isSingleValue();
    }
    if (filterOperator instanceof RangeIndexBasedFilterOperator) {
      return filterOperator.canOptimizeCount();
    }
    return filterOperator instanceof SortedIndexBasedFilterOperator
        || filterOperator instanceof BitmapBasedFilterOperator;
  }

  /// Returns the predicate of a filter that is a `TEXT_MATCH` predicate on a column or the negation of one, `null` for
  /// any other filter.
  @Nullable
  private static TextMatchPredicate getTextMatchPredicate(FilterContext filter) {
    if (filter.getType() == FilterContext.Type.NOT) {
      filter = filter.getChildren().get(0);
    }
    if (filter.getType() == FilterContext.Type.PREDICATE) {
      Predicate predicate = filter.getPredicate();
      if (predicate.getType() == Predicate.Type.TEXT_MATCH
          && predicate.getLhs().getType() == ExpressionContext.Type.IDENTIFIER) {
        return (TextMatchPredicate) predicate;
      }
    }
    return null;
  }

  /// Returns the text index that evaluates `TEXT_MATCH` on the given column: the text index of the column, or else the
  /// multi-column text index of the segment when it covers the column.
  private TextIndexReader getTextIndexReader(String column, DataSource dataSource) {
    TextIndexReader textIndexReader = dataSource.getTextIndex();
    if (textIndexReader == null) {
      MultiColumnTextMetadata meta = _indexSegment.getSegmentMetadata().getMultiColumnTextMetadata();
      if (meta != null && meta.getColumns().contains(column)) {
        textIndexReader = _indexSegment.getMultiColumnTextIndex();
      }
    }
    Preconditions.checkState(textIndexReader != null, "Cannot apply TEXT_MATCH on column: %s without text index",
        column);
    return textIndexReader;
  }

  /// Returns whether at least two of the given filters are a `TEXT_MATCH` predicate on a column or the negation of
  /// one.
  private static boolean hasMultipleTextMatchFilters(List<FilterContext> filters) {
    boolean found = false;
    for (FilterContext filter : filters) {
      if (getTextMatchPredicate(filter) != null) {
        if (found) {
          return true;
        }
        found = true;
      }
    }
    return false;
  }

  /// Plans the `TEXT_MATCH` predicates on one column among the children of an AND, negated or not, as a single
  /// [TextMatchFilterOperator], which has the text index evaluate them as a whole instead of once per predicate. The
  /// predicates are the one of the child at `index` and the ones on the same column of the children after it. They
  /// are planned this way when there are at least two of them, at least one of them is not negated, and the text
  /// index is not built on the dictionary: such an index is evaluated per predicate, through a predicate evaluator.
  ///
  /// @param covered the children covered by the operator of an earlier child, to which this method adds the children
  ///                after `index` that the returned operator covers
  /// @return the operator, or `null` when the child at `index` is to be planned on its own
  @Nullable
  private TextMatchFilterOperator constructTextMatchConjunctionOperator(List<FilterContext> childFilters, int index,
      boolean[] covered, int numDocs, Schema schema) {
    TextMatchPredicate firstPredicate = getTextMatchPredicate(childFilters.get(index));
    if (firstPredicate == null) {
      return null;
    }
    String column = firstPredicate.getLhs().getIdentifier();
    List<TextMatchPredicate> predicates = new ArrayList<>();
    List<TextMatchPredicate> negatedPredicates = new ArrayList<>();
    IntArrayList indexes = new IntArrayList();
    int numChildFilters = childFilters.size();
    for (int i = index; i < numChildFilters; i++) {
      FilterContext childFilter = childFilters.get(i);
      TextMatchPredicate predicate = getTextMatchPredicate(childFilter);
      if (predicate != null && predicate.getLhs().getIdentifier().equals(column)) {
        if (childFilter.getType() == FilterContext.Type.NOT) {
          negatedPredicates.add(predicate);
        } else {
          predicates.add(predicate);
        }
        indexes.add(i);
      }
    }
    int numPredicates = indexes.size();
    if (numPredicates < 2 || predicates.isEmpty()) {
      return null;
    }
    TextIndexReader textIndexReader = getTextIndexReader(column, _indexSegment.getDataSource(column, schema));
    if (textIndexReader.isBuildOnDictionary()) {
      return null;
    }
    for (int i = 1; i < numPredicates; i++) {
      covered[indexes.getInt(i)] = true;
    }
    return new TextMatchFilterOperator(textIndexReader.isMultiColumn() ? column : null, textIndexReader, predicates,
        negatedPredicates, numDocs, getNumSearchableDocs(textIndexReader, numDocs), _queryContext);
  }

  /// Helper method to build the operator tree from the filter.
  private BaseFilterOperator constructPhysicalOperator(FilterContext filter, int numDocs) {
    return constructPhysicalOperator(filter, numDocs, _queryContext.getSchema(), Integer.MAX_VALUE);
  }

  /// @param maxCandidateDocs an upper bound of the documents that the parent AND hands to a predicate on a function.
  ///                         The dictionary evaluation of such a predicate is skipped when the bound is below the
  ///                         length of the dictionary, see [#constructDictionaryExpressionFilterOperator].
  private BaseFilterOperator constructPhysicalOperator(FilterContext filter, int numDocs, Schema schema,
      int maxCandidateDocs) {
    List<FilterContext> childFilters;
    List<BaseFilterOperator> childFilterOperators;
    switch (filter.getType()) {
      case AND:
        childFilters = filter.getChildren();
        int numChildFilters = childFilters.size();
        // Build the predicates on a function last, so that the cheap counts of their index-based siblings bound the
        // documents they can match, and so that an empty sibling skips their dictionary evaluation
        BaseFilterOperator[] childFilterOperatorArray = new BaseFilterOperator[numChildFilters];
        // The TEXT_MATCH predicates on one column share an operator, which is built in the place of the first of them
        boolean[] inTextMatchConjunction =
            hasMultipleTextMatchFilters(childFilters) ? new boolean[numChildFilters] : null;
        boolean boundCandidateDocs = false;
        if (_queryContext.getExpressionDictFilterMode() == ExpressionDictFilterMode.AUTO
            && _queryContext.getExpressionDictSizeThreshold() > 0) {
          for (FilterContext childFilter : childFilters) {
            boundCandidateDocs |= isPredicateOnFunction(childFilter);
          }
        }
        int siblingMaxCandidateDocs = Integer.MAX_VALUE;
        for (int pass = 0; pass < 2; pass++) {
          for (int i = 0; i < numChildFilters; i++) {
            FilterContext childFilter = childFilters.get(i);
            if (isPredicateOnFunction(childFilter) != (pass == 1)) {
              continue;
            }
            if (inTextMatchConjunction != null && inTextMatchConjunction[i]) {
              continue;
            }
            TextMatchFilterOperator textMatchConjunctionOperator = inTextMatchConjunction != null
                ? constructTextMatchConjunctionOperator(childFilters, i, inTextMatchConjunction, numDocs, schema)
                : null;
            BaseFilterOperator childFilterOperator;
            if (textMatchConjunctionOperator != null) {
              childFilterOperator = textMatchConjunctionOperator;
            } else if (isVectorSimilarityFilter(childFilter) && hasSafeMetadataSibling(childFilters)) {
              // Pass filtered context so vector operator reports correct execution mode
              childFilterOperator = constructFilteredVectorOperator(childFilter, numDocs, schema);
            } else {
              childFilterOperator =
                  constructPhysicalOperator(childFilter, numDocs, schema, siblingMaxCandidateDocs);
            }
            if (childFilterOperator.isResultEmpty()) {
              // Return empty filter operator if any of the child filter operator's result is empty
              return EmptyFilterOperator.getInstance();
            }
            if (pass == 0 && boundCandidateDocs && hasCheapCount(childFilter, childFilterOperator, schema)) {
              siblingMaxCandidateDocs = Math.min(siblingMaxCandidateDocs, childFilterOperator.getNumMatchingDocs());
            }
            childFilterOperatorArray[i] = childFilterOperator;
          }
        }
        childFilterOperators = new ArrayList<>(numChildFilters);
        List<FilterContext> retainedChildFilters = new ArrayList<>(numChildFilters);
        for (int i = 0; i < numChildFilters; i++) {
          // Remove child filter operators that match all records. A child without an operator is covered by the
          // operator of a TEXT_MATCH conjunction.
          if (childFilterOperatorArray[i] != null && !childFilterOperatorArray[i].isResultMatchingAll()) {
            childFilterOperators.add(childFilterOperatorArray[i]);
            retainedChildFilters.add(childFilters.get(i));
          }
        }
        // Wire pre-filter bitmaps for filter-aware ANN: if an AND contains a
        // VectorSimilarityFilterOperator alongside other filter children, evaluate the
        // non-vector filters first and pass the resulting bitmap to the vector operator
        // so it can restrict HNSW graph traversal to the pre-filtered document set.
        wirePreFilterForVectorOperators(retainedChildFilters, childFilterOperators, numDocs);
        return FilterOperatorUtils.getAndFilterOperator(_queryContext, childFilterOperators, numDocs);
      case OR:
        childFilters = filter.getChildren();
        childFilterOperators = new ArrayList<>(childFilters.size());
        for (FilterContext childFilter : childFilters) {
          BaseFilterOperator childFilterOperator =
              constructPhysicalOperator(childFilter, numDocs, schema, Integer.MAX_VALUE);
          if (childFilterOperator.isResultMatchingAll()) {
            // Return match all filter operator if any of the child filter operator matches all records
            return new MatchAllFilterOperator(numDocs);
          } else if (!childFilterOperator.isResultEmpty()) {
            // Remove child filter operators whose result is empty
            childFilterOperators.add(childFilterOperator);
          }
        }
        return FilterOperatorUtils.getOrFilterOperator(_queryContext, childFilterOperators, numDocs);
      case NOT:
        childFilters = filter.getChildren();
        assert childFilters.size() == 1;
        BaseFilterOperator childFilterOperator =
            constructPhysicalOperator(childFilters.get(0), numDocs, schema, Integer.MAX_VALUE);
        return FilterOperatorUtils.getNotFilterOperator(_queryContext, childFilterOperator, numDocs);
      case PREDICATE:
        Predicate predicate = filter.getPredicate();
        ExpressionContext lhs = predicate.getLhs();
        if (lhs.getType() == ExpressionContext.Type.FUNCTION) {
          if (canApplyH3IndexForDistanceCheck(predicate, lhs.getFunction())) {
            return new H3IndexFilterOperator(_indexSegment, _queryContext, predicate, numDocs);
          } else if (canApplyH3IndexForInclusionCheck(predicate, lhs.getFunction())) {
            return new H3InclusionIndexFilterOperator(_indexSegment, _queryContext, predicate, numDocs);
          } else if (canApplyMapFilter(predicate)) {
            return new MapFilterOperator(_indexSegment, predicate, _queryContext, numDocs, schema);
          } else {
            BaseFilterOperator dictionaryExpressionFilterOperator =
                constructDictionaryExpressionFilterOperator(predicate, numDocs, schema, maxCandidateDocs);
            if (dictionaryExpressionFilterOperator != null) {
              return dictionaryExpressionFilterOperator;
            }
            // TODO: ExpressionFilterOperator does not support predicate types without PredicateEvaluator (TEXT_MATCH)
            return new ExpressionFilterOperator(_indexSegment, _queryContext, predicate, numDocs, schema);
          }
        } else {
          String column = lhs.getIdentifier();
          DataSource dataSource = _indexSegment.getDataSource(column, schema);
          PredicateEvaluator predicateEvaluator;
          TextIndexReader textIndexReader;
          switch (predicate.getType()) {
            case TEXT_MATCH:
              textIndexReader = getTextIndexReader(column, dataSource);
              if (textIndexReader.isBuildOnDictionary()) {
                // Dictionary-based text index: search returns matching dictIds, resolved to docIds by the standard
                // dictionary-based filter operators (inverted index / scan), exactly like FST/REGEXP_LIKE.
                TextMatchPredicate textMatchPredicate = (TextMatchPredicate) predicate;
                predicateEvaluator = TextMatchDictIdPredicateEvaluatorFactory.newPredicateEvaluator(
                    textMatchPredicate, textIndexReader, dataSource, _queryContext);
                _predicateEvaluators.add(Pair.of(predicate, predicateEvaluator));
                return FilterOperatorUtils.getLeafFilterOperator(_queryContext, predicateEvaluator, dataSource,
                    numDocs);
              }

              return new TextMatchFilterOperator(textIndexReader.isMultiColumn() ? column : null, textIndexReader,
                  (TextMatchPredicate) predicate, numDocs, getNumSearchableDocs(textIndexReader, numDocs),
                  _queryContext);
            case REGEXP_LIKE:
              // PredicateEvaluatorProvider handles FST/IFST upgrade internally when the dictionary is usable for
              // filtering and a matching text index exists on the data source.
              predicateEvaluator =
                  PredicateEvaluatorProvider.getPredicateEvaluator(predicate, dataSource, _queryContext);
              _predicateEvaluators.add(Pair.of(predicate, predicateEvaluator));
              return FilterOperatorUtils.getLeafFilterOperator(_queryContext, predicateEvaluator, dataSource, numDocs);
            case JSON_MATCH:
              JsonIndexReader jsonIndex = dataSource.getJsonIndex();
              if (jsonIndex == null) { //TODO: rework
                Optional<IndexType<?, ?, ?>> compositeIndex =
                    IndexService.getInstance().getOptional("composite_json_index");
                if (compositeIndex.isPresent()) {
                  jsonIndex =
                      (JsonIndexReader) dataSource.getIndex(compositeIndex.get());
                }
              }
              Preconditions.checkState(jsonIndex != null, "Cannot apply JSON_MATCH on column: %s without json index",
                  column);
              return new JsonMatchFilterOperator(jsonIndex, (JsonMatchPredicate) predicate, numDocs);
            case VECTOR_SIMILARITY:
              return constructVectorSimilarityOperator(dataSource, (VectorSimilarityPredicate) predicate, column,
                  numDocs, false);
            case VECTOR_SIMILARITY_RADIUS:
              return constructVectorRadiusOperator(dataSource,
                  (VectorSimilarityRadiusPredicate) predicate, column, numDocs);
            // A column without any null row gives the null checks a constant answer, whether the segment has no null
            // value vector for it or an empty one. Returning the constant operator instead of an operator over the
            // empty bitmap lets the callers that test for a match-all or empty filter see it (AND/OR simplification,
            // dictionary/metadata based aggregation, fast filtered count).
            case IS_NULL: {
              ImmutableRoaringBitmap nullBitmap = FilterOperatorUtils.getNullBitmap(dataSource, numDocs);
              if (nullBitmap != null) {
                return new BitmapBasedFilterOperator(nullBitmap, false, numDocs);
              } else {
                return EmptyFilterOperator.getInstance();
              }
            }
            case IS_NOT_NULL: {
              ImmutableRoaringBitmap nullBitmap = FilterOperatorUtils.getNullBitmap(dataSource, numDocs);
              if (nullBitmap != null) {
                return new BitmapBasedFilterOperator(nullBitmap, true, numDocs);
              } else {
                return new MatchAllFilterOperator(numDocs);
              }
            }
            default:
              predicateEvaluator =
                  PredicateEvaluatorProvider.getPredicateEvaluator(predicate, dataSource, _queryContext);
              _predicateEvaluators.add(Pair.of(predicate, predicateEvaluator));
              return FilterOperatorUtils.getLeafFilterOperator(_queryContext, predicateEvaluator, dataSource, numDocs);
          }
        }
      case CONSTANT:
        return filter.isConstantTrue() ? new MatchAllFilterOperator(numDocs) : EmptyFilterOperator.getInstance();
      default:
        throw new IllegalStateException();
    }
  }

  /// Constructs the appropriate vector similarity filter operator based on index availability.
  ///
  /// Decision tree:
  ///
  /// 1. If the segment has a vector index for the column, use [VectorSimilarityFilterOperator]
  ///       with query options (nprobe, rerank, maxCandidates).
  /// 2. If no vector index exists, fall back to [ExactVectorScanFilterOperator] which
  ///       performs brute-force scan of the forward index.
  ///
  /// @param hasMetadataFilter true if this vector predicate is combined with metadata filters (AND)
  private BaseFilterOperator constructVectorSimilarityOperator(DataSource dataSource,
      VectorSimilarityPredicate predicate, String column, int numDocs, boolean hasMetadataFilter) {
    VectorIndexReader vectorIndex = dataSource.getVectorIndex();
    VectorIndexConfig vectorIndexConfig = dataSource.getVectorIndexConfig();
    boolean isMutableSegment = _indexSegment.getSegmentMetadata().isMutableSegment();
    VectorSearchParams searchParams = VectorSearchParams.fromQueryOptions(_queryContext.getQueryOptions());

    // Nothing in this segment is visible to the query, so no candidate generation is needed and no reader
    // capability is required. The outer valid-document AND would discard any result anyway.
    if (_requiredVectorDocIds != null && _requiredVectorDocIds.isEmpty()) {
      return EmptyFilterOperator.getInstance();
    }

    if (vectorIndex != null) {
      VectorBackendType backendType = VectorDistanceUtils.resolveBackendType(vectorIndexConfig);
      // A required candidate scope can only be honored by a reader that does filtered search. When it cannot, the
      // ANN index is unusable for this query and an exact scan over the allowed documents is the correct plan --
      // decided here, where both the reader capability and the forward index availability are known.
      if (_requiredVectorDocIds != null && !supportsPreFilter(vectorIndex)) {
        ForwardIndexReader<?> exactScanReader = dataSource.getForwardIndex();
        Preconditions.checkState(exactScanReader != null,
            "Cannot honor required candidate doc IDs on vector column: %s -- vector index reader does not support "
                + "filtered search and no forward index is available", column);
        return new ExactVectorScanFilterOperator(exactScanReader, predicate, column, numDocs, vectorIndexConfig,
            getFilteredSearchUnsupportedReason(isMutableSegment), searchParams, _requiredVectorDocIds);
      }

      // Mutable HNSW filtered search materializes the full NumericDocValues view before applying the bitmap. For a
      // selective required scope, scanning only the visible forward-index rows is both exact and substantially
      // cheaper. Preserve correctness for the other strategy outcomes by continuing to pass the required scope to
      // candidate generation -- a required scope must never be applied as a post-filter. If the forward index is
      // disabled, retain filtered ANN so this optimization does not make a previously executable query fail.
      if (_requiredVectorDocIds != null && isMutableSegment) {
        VectorSearchMode mode = VectorSearchStrategy.decideMode(numDocs,
            _requiredVectorDocIds.getCardinality(),
            /* hasVectorIndex= */ true,
            /* indexSupportsPreFilter= */ true,
            /* isMutableSegment= */ true,
            backendType, searchParams);
        if (mode == VectorSearchMode.EXACT_SCAN) {
          ForwardIndexReader<?> exactScanReader = dataSource.getForwardIndex();
          if (exactScanReader != null) {
            return new ExactVectorScanFilterOperator(exactScanReader, predicate, column, numDocs, vectorIndexConfig,
                "required_doc_ids_strategy_exact_scan", searchParams, _requiredVectorDocIds);
          }
        }
      }

      // ANN index path: pass the forward index when rerank or threshold needs exact distances.
      ForwardIndexReader<?> forwardIndexReader = null;
      if (searchParams.isExactRerank(backendType) || searchParams.hasDistanceThreshold()) {
        forwardIndexReader = dataSource.getForwardIndex();
        Preconditions.checkState(!searchParams.hasDistanceThreshold() || forwardIndexReader != null,
            "Cannot apply vectorDistanceThreshold on column: %s -- forward index required for threshold refinement",
            column);
      }
      VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(vectorIndex, predicate, numDocs,
          searchParams, forwardIndexReader, vectorIndexConfig, hasMetadataFilter, _requiredVectorDocIds);
      if (VectorSearchDistances.isEnabled(_queryContext)) {
        operator.setSearchDistances(VectorSearchDistances.of(_queryContext));
      }
      return operator;
    }

    // Exact scan fallback: no vector index on this segment
    ForwardIndexReader<?> forwardIndexReader = dataSource.getForwardIndex();
    Preconditions.checkState(forwardIndexReader != null,
        "Cannot apply VECTOR_SIMILARITY on column: %s -- no vector index and no forward index available", column);
    return new ExactVectorScanFilterOperator(forwardIndexReader, predicate, column, numDocs, vectorIndexConfig,
        getVectorFallbackReason(vectorIndexConfig, isMutableSegment), searchParams, _requiredVectorDocIds);
  }

  /// Constructs a vector operator for a VECTOR_SIMILARITY predicate that is part of an AND
  /// with metadata filters. This sets the hasMetadataFilter flag so the operator reports
  /// the correct filtered ANN execution mode.
  private BaseFilterOperator constructFilteredVectorOperator(FilterContext filter, int numDocs, Schema schema) {
    Predicate predicate = filter.getPredicate();
    String column = predicate.getLhs().getIdentifier();
    DataSource dataSource = _indexSegment.getDataSource(column, schema);
    return constructVectorSimilarityOperator(dataSource, (VectorSimilarityPredicate) predicate, column,
        numDocs, true);
  }

  /// Returns true if the child list contains at least one sibling subtree with no vector predicate.
  private static boolean hasSafeMetadataSibling(List<FilterContext> childFilters) {
    for (FilterContext child : childFilters) {
      if (!containsVectorPredicate(child)) {
        return true;
      }
    }
    return false;
  }

  /// Returns true if the filter is a VECTOR_SIMILARITY predicate.
  private static boolean isVectorSimilarityFilter(FilterContext filter) {
    return filter.getType() == FilterContext.Type.PREDICATE
        && filter.getPredicate().getType() == Predicate.Type.VECTOR_SIMILARITY;
  }

  /// Returns true when any node in the subtree is a vector top-K predicate. Such a subtree must never be
  /// materialized as metadata for another vector predicate because doing so executes candidate generation out of its
  /// original boolean context and can incorrectly push candidate results into a sibling.
  private static boolean containsVectorPredicate(FilterContext filter) {
    if (filter.getType() == FilterContext.Type.PREDICATE) {
      return filter.getPredicate().getType() == Predicate.Type.VECTOR_SIMILARITY;
    }
    if (filter.getType() == FilterContext.Type.AND || filter.getType() == FilterContext.Type.OR
        || filter.getType() == FilterContext.Type.NOT) {
      for (FilterContext child : filter.getChildren()) {
        if (containsVectorPredicate(child)) {
          return true;
        }
      }
    }
    return false;
  }

  /// Constructs the vector radius filter operator based on index availability.
  ///
  /// The radius operator always needs the forward index for exact distance computation.
  /// When a vector index is available, it is used for candidate retrieval before exact filtering.
  private BaseFilterOperator constructVectorRadiusOperator(DataSource dataSource,
      VectorSimilarityRadiusPredicate predicate, String column, int numDocs) {
    ForwardIndexReader<?> forwardIndexReader = dataSource.getForwardIndex();
    Preconditions.checkState(forwardIndexReader != null,
        "Cannot apply VECTOR_SIMILARITY_RADIUS on column: %s -- no forward index available", column);
    VectorIndexReader vectorIndex = dataSource.getVectorIndex();
    VectorIndexConfig vectorIndexConfig = dataSource.getVectorIndexConfig();
    return new VectorRadiusFilterOperator(forwardIndexReader, vectorIndex, predicate, column, numDocs,
        vectorIndexConfig);
  }

  /// Wires metadata bitmaps when an AND node contains both vector similarity operators and non-vector filters.
  ///
  /// The existing adaptive behavior is preserved: only bitmap-producing filters are considered, and
  /// [VectorSearchStrategy] decides whether the filter-aware reader should receive the bitmap.
  ///
  /// **Trade-off: eager filter evaluation.** The non-vector filter predicates are materialized
  /// into bitmaps before the vector search begins. This is intentional because the filter bitmap must
  /// be fully materialized before it can be passed to the vector index for pre-filtered ANN search.
  /// The [VectorSearchStrategy] selectivity check below ensures queries only pay this cost when the estimated
  /// cardinality suggests pre-filtering is worthwhile.
  ///
  /// If no vector operators are found, this method is a no-op. A query whose reader does not support pre-filtering
  /// retains the default post-filter path.
  ///
  /// @param childOperators the list of child filter operators under an AND node
  /// @param numDocs total documents in the segment
  private void wirePreFilterForVectorOperators(List<FilterContext> childFilters,
      List<BaseFilterOperator> childOperators, int numDocs) {
    if (childOperators.size() < 2) {
      return;
    }

    // Find indexed vector similarity operators and non-vector metadata siblings.
    List<VectorSimilarityFilterOperator> vectorOps = new ArrayList<>();
    List<BaseFilterOperator> nonVectorOps = new ArrayList<>();
    for (int i = 0; i < childOperators.size(); i++) {
      FilterContext childFilter = childFilters.get(i);
      BaseFilterOperator op = childOperators.get(i);
      if (isVectorSimilarityFilter(childFilter) && op instanceof VectorSimilarityFilterOperator) {
        vectorOps.add((VectorSimilarityFilterOperator) op);
      } else if (!containsVectorPredicate(childFilter)) {
        nonVectorOps.add(op);
      }
    }

    if (vectorOps.isEmpty() || nonVectorOps.isEmpty()) {
      return;
    }

    // Early exit: only proceed if at least one vector operator actually supports pre-filtering.
    // This avoids eagerly materializing non-vector filter bitmaps when they can't be used.
    boolean anySupportsPreFilter = false;
    for (VectorSimilarityFilterOperator vectorOp : vectorOps) {
      if (vectorOp.supportsPreFilter()) {
        anySupportsPreFilter = true;
        break;
      }
    }
    if (!anySupportsPreFilter) {
      return;
    }

    // Evaluate non-vector filters and combine their bitmaps to produce a pre-filter.
    // Only do this if the non-vector operators can produce bitmaps efficiently.
    boolean allCanProduceBitmaps = true;
    for (BaseFilterOperator op : nonVectorOps) {
      if (!op.canProduceBitmaps()) {
        allCanProduceBitmaps = false;
        break;
      }
    }

    if (!allCanProduceBitmaps) {
      return;
    }

    // Combine non-vector filter bitmaps via AND.
    // Bitmap-producing filters are cheap to evaluate again when the final AND executes.
    MutableRoaringBitmap combinedBitmap = null;
    for (BaseFilterOperator op : nonVectorOps) {
      BitmapCollection bitmapCollection = op.getBitmaps();
      org.roaringbitmap.buffer.ImmutableRoaringBitmap reduced = bitmapCollection.reduce();
      if (combinedBitmap == null) {
        combinedBitmap = reduced.toMutableRoaringBitmap();
      } else {
        combinedBitmap.and(reduced);
      }
    }

    if (combinedBitmap == null || combinedBitmap.isEmpty()) {
      return;
    }

    // Use VectorSearchStrategy to decide whether pre-filtering is worthwhile based on
    // the estimated selectivity. Only pass the bitmap if the strategy recommends
    // FILTER_THEN_ANN; otherwise fall back to the default post-filter path.
    int estimatedFilteredDocs = combinedBitmap.getCardinality();
    // backendType and searchParams are passed as null here because at the pre-filter wiring
    // stage we are deciding whether to activate pre-filtering at all, not per-backend tuning.
    // The strategy currently uses only selectivity (numDocs, estimatedFilteredDocs) for this
    // decision. Per-backend and per-query-option tuning is handled later inside the operator.
    VectorSearchMode mode = VectorSearchStrategy.decideMode(
        numDocs, estimatedFilteredDocs,
        /* hasVectorIndex= */ true,
        /* indexSupportsPreFilter= */ true,
        /* isMutableSegment= */ false,
        /* backendType= */ null,
        /* searchParams= */ null);

    if (mode != VectorSearchMode.FILTER_THEN_ANN) {
      return;
    }

    // Pass the pre-filter bitmap only to vector operators that support pre-filtering
    for (VectorSimilarityFilterOperator vectorOp : vectorOps) {
      if (vectorOp.supportsPreFilter()) {
        vectorOp.setPreFilterBitmap(combinedBitmap);
      }
    }
  }

  private static boolean supportsPreFilter(VectorIndexReader vectorIndex) {
    return vectorIndex instanceof FilterAwareVectorIndexReader
        && ((FilterAwareVectorIndexReader) vectorIndex).supportsPreFilter();
  }

  /// Reason reported by [ExactVectorScanFilterOperator] when a vector index exists but cannot restrict its search to
  /// the documents the query is allowed to see.
  private static String getFilteredSearchUnsupportedReason(boolean isMutableSegment) {
    return isMutableSegment ? "mutable_vector_index_not_filter_aware"
        : "vector_index_not_filter_aware";
  }

  private static String getVectorFallbackReason(@Nullable VectorIndexConfig vectorIndexConfig,
      boolean isMutableSegment) {
    if (vectorIndexConfig == null || vectorIndexConfig.isDisabled()) {
      return isMutableSegment ? "vector_index_missing_on_mutable_segment" : "vector_index_missing";
    }
    VectorBackendType backendType = vectorIndexConfig.resolveBackendType();
    if (isMutableSegment && !backendType.supportsMutableSegments()) {
      return backendType.name().toLowerCase() + "_mutable_segment_unavailable";
    }
    return backendType.supportsMutableSegments() ? "vector_index_missing"
        : backendType.name().toLowerCase() + "_index_unavailable";
  }
}
