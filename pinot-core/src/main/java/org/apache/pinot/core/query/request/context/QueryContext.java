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
package org.apache.pinot.core.query.request.context;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.OrderByExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.operator.docidsets.AndRestrictionPushdown;
import org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionFactory;
import org.apache.pinot.core.query.aggregation.function.DistinctCountAggregationFunction;
import org.apache.pinot.core.util.GroupByUtils;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.QueryScopedCache;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.CommonConstants.Server.ExpressionDictFilterMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.SortedSelectionMergeMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `QueryContext` class encapsulates all the query related information extracted from the wiring Object.
///
/// The query engine should work on the QueryContext instead of the wiring Object for the following benefits:
///
/// - Execution layer can be decoupled from the wiring layer, so that changes for one layer won't affect the other
///   layer.
/// - It is very hard to change wiring Object because it involves protocol change, so we should make it as generic as
///   possible to support future features. Instead, QueryContext is extracted from the wiring Object within each
///   Broker/Server, and changing it won't cause any protocol change, so we can upgrade it along with the new feature
///   support in query engine as needed. Also, because of this, we don't have to make QueryContext very generic, which
///   can help save the overhead of handling generic Objects (e.g. we can pre-compute the Predicates instead of the
///   using the generic Expressions).
/// - In case we need to change the wiring Object (e.g. switch from Thrift to Protobuf), we don't need to change the
///   whole query engine.
/// - We can also add some helper variables or methods in the context classes which can be shared for all segments to
///   reduce the repetitive work for each segment.
@SuppressWarnings({"rawtypes", "unchecked"})
public class QueryContext implements QueryScopedCache {
  private static final Logger LOGGER = LoggerFactory.getLogger(QueryContext.class);

  private final String _tableName;
  private final QueryContext _subquery;
  private final List<ExpressionContext> _selectExpressions;
  private final boolean _distinct;
  private final List<String> _aliasList;
  private final FilterContext _filter;
  @Nullable
  private final Expression _rowFilterExpression;
  @Nullable
  private FilterContext _rowFilter;
  private Map<IndexSegment, SegmentRowFilter> _segmentRowFilters = Map.of();
  @Nullable
  private Map<Expression, Expression> _rowFilterExpressionOverrideMap;
  private final List<ExpressionContext> _groupByExpressions;
  private final FilterContext _havingFilter;
  private final List<OrderByExpressionContext> _orderByExpressions;
  private final int _limit;
  private final int _offset;
  private final Map<String, String> _queryOptions;
  private final Map<ExpressionContext, ExpressionContext> _expressionOverrideHints;
  private final ExplainMode _explain;
  // Supplied by the server transport, independently of query options.
  private final boolean _groovyDisabled;

  // Values that the segments of the query share, by value type. The query context owns the map, so the values can be
  // collected with it. A ClassValue would keep each value in its type's cache until later queries clear it.
  private final ConcurrentHashMap<Class<?>, ConcurrentHashMap<?, ?>> _sharedValues = new ConcurrentHashMap<>();

  // Pre-calculate the aggregation functions and columns for the query so that it can be shared across all the segments
  private AggregationFunction[] _aggregationFunctions;
  private List<FingerprintedDistinctCount> _fingerprintedDistinctCounts = List.of();
  private List<Pair<AggregationFunction, FilterContext>> _filteredAggregationFunctions;
  private Map<Pair<FunctionContext, FilterContext>, Integer> _filteredAggregationsIndexMap;
  // Logical aggregation slots are fixed before expression rewrites to preserve the broker/server result layout.
  private List<Pair<FunctionContext, FilterContext>> _aggregationFunctionContexts;
  private boolean _hasFilteredAggregations;
  // Set by the instance planner after bounding all local BASE and derived grouping-set keys.
  private boolean _groupingSetsBaseAggregationAllowed = true;
  private Set<String> _columns;

  // Other properties to be shared across all the segments
  // Latest table schema at query time
  private Schema _schema;
  // End time in milliseconds for the query
  private long _endTimeMs;
  // Whether to enable prefetch for the query
  private boolean _enablePrefetch;
  // Whether to skip upsert for the query
  private boolean _skipUpsert;
  // Whether to skip star-tree index for the query
  private boolean _skipStarTree;
  // Whether to skip reordering scan filters for the query
  private boolean _skipScanFilterReorder;
  // Time spent to materialize the row-level security bitmap, summed over the segments. The segments run on several
  // threads, so the sum is a LongAdder.
  private final LongAdder _rowFilterTimeNs = new LongAdder();
  // Entries scanned to materialize the row-level security bitmap, summed over the segments. Kept out of the response.
  private final LongAdder _rowFilterNumEntriesScanned = new LongAdder();
  // How an AND pushes the document ids it has matched into its children.
  // Resolved from the query option and the server default by InstancePlanMakerImplV2#applyQueryOptions.
  private AndRestrictionPushdown _andRestrictionPushdown = AndRestrictionPushdown.OFF;
  // Maximum number of threads used to execute the query
  private int _maxExecutionThreads = Server.DEFAULT_QUERY_EXECUTOR_MAX_EXECUTION_THREADS;
  // The following properties apply to group-by queries
  // Maximum initial capacity of the group-by result holder
  private int _maxInitialResultHolderCapacity = Server.DEFAULT_QUERY_EXECUTOR_MAX_INITIAL_RESULT_HOLDER_CAPACITY;
  // Initial capacity of the indexed table
  private int _minInitialIndexedTableCapacity = Server.DEFAULT_QUERY_EXECUTOR_MIN_INITIAL_INDEXED_TABLE_CAPACITY;
  // Limit of number of groups stored in each segment
  private int _numGroupsLimit = Server.DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_LIMIT;
  // Warning threshold of number of groups stored in each segment
  private int _numGroupsWarningLimit = Server.DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_WARN_LIMIT;
  // Minimum number of groups to keep per segment when trimming groups for SQL GROUP BY
  private int _minSegmentGroupTrimSize = Server.DEFAULT_QUERY_EXECUTOR_MIN_SEGMENT_GROUP_TRIM_SIZE;
  // Minimum number of groups to keep across segments when trimming groups for SQL GROUP BY
  private int _minServerGroupTrimSize = Server.DEFAULT_QUERY_EXECUTOR_MIN_SERVER_GROUP_TRIM_SIZE;
  // Trim threshold to use for server combine for SQL GROUP BY
  private int _groupTrimThreshold = Server.DEFAULT_QUERY_EXECUTOR_GROUPBY_TRIM_THRESHOLD;
  private boolean _optimizeMaxInitialResultHolderCapacity;
  // Number of threads to use for final reduce
  private int _numThreadsExtractFinalResult = InstancePlanMakerImplV2.DEFAULT_NUM_THREADS_EXTRACT_FINAL_RESULT;
  // Parallel chunk size for final reduce
  private int _chunkSizeExtractFinalResult = InstancePlanMakerImplV2.DEFAULT_CHUNK_SIZE_EXTRACT_FINAL_RESULT;
  // Threshold to use sort aggregate for safeTrim case when LIMIT is below this
  private int _sortAggregateLimitThreshold = Server.DEFAULT_SORT_AGGREGATE_LIMIT_THRESHOLD;
  // Threshold of number of segments to combine to use single-threaded sequential combine instead pair-wise
  private int _sortAggregateSequentialCombineNumSegmentsThreshold =
      Server.DEFAULT_SORT_AGGREGATE_SEQUENTIAL_COMBINE_NUM_SEGMENTS_THRESHOLD;
  // Segment trim size for group by operator
  private int _effectiveSegmentGroupTrimSize;
  // Flush threshold for streaming group-by (0 = disabled)
  private int _streamingGroupByFlushThreshold;
  // Flush threshold for streaming distinct (0 = disabled)
  private int _streamingDistinctFlushThreshold;
  /// Selects the streaming k-way-merge selection ORDER BY combine over sorted segments. `AUTO` is resolved to `ON`
  /// or `OFF` by the plan maker before any plan node is built, so the plan-node gates only ever see a decided value.
  private SortedSelectionMergeMode _sortedSelectionMergeMode = Server.DEFAULT_SORTED_SELECTION_MERGE_MODE;
  /// Minimum fraction of sorted segments for `AUTO` to resolve to `ON`
  private double _sortedSelectionMergeAutoMinSortedRatio =
      Server.DEFAULT_SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO;
  /// Output block size (rows) for the streaming selection ORDER BY combine
  private int _sortedSelectionMergeBlockSize = Server.DEFAULT_SORTED_SELECTION_MERGE_BLOCK_SIZE;
  /// Largest dictionary on which a filter expression is evaluated once per dictionary value; 0 turns it off
  private int _expressionDictSizeThreshold = Server.DEFAULT_EXPRESSION_DICT_SIZE_THRESHOLD;
  /// How a filter expression on one dictionary-encoded column is evaluated
  private ExpressionDictFilterMode _expressionDictFilterMode = Server.DEFAULT_EXPRESSION_DICT_FILTER_MODE;
  // Guards the one-time warning in isSortedSelectionMergeEnabled() so that an unresolved AUTO does not log once per
  // segment/combine call for the same query.
  private volatile boolean _unresolvedSortedSelectionMergeModeWarned;

  // Whether null handling is enabled
  private boolean _nullHandlingEnabled;
  // Whether server returns the final result
  private boolean _serverReturnFinalResult;
  // Whether server returns the final result with unpartitioned group key
  private boolean _serverReturnFinalResultKeyUnpartitioned;
  private boolean _accurateGroupByWithoutOrderBy;
  private boolean _isUnsafeTrim;
  /// Grouping sets for GROUP BY GROUPING SETS / ROLLUP / CUBE, as sorted column indexes into
  /// _groupByExpressions (the union of all grouping columns). Null for a plain GROUP BY (or non-group-by)
  /// query. Each entry is one grouping set; an empty array denotes the grand-total set ().
  private List<int[]> _groupingSets;
  // Collection of index types to skip per column
  private Map<String, Set<FieldConfig.IndexType>> _skipIndexes;

  private QueryContext(@Nullable String tableName, @Nullable QueryContext subquery,
      List<ExpressionContext> selectExpressions, boolean distinct, List<String> aliasList,
      @Nullable FilterContext filter, @Nullable Expression rowFilterExpression, @Nullable FilterContext rowFilter,
      @Nullable List<ExpressionContext> groupByExpressions, @Nullable FilterContext havingFilter,
      @Nullable List<OrderByExpressionContext> orderByExpressions, int limit, int offset,
      Map<String, String> queryOptions, @Nullable Map<ExpressionContext, ExpressionContext> expressionOverrideHints,
      ExplainMode explain, boolean groovyDisabled) {
    _tableName = tableName;
    _subquery = subquery;
    _selectExpressions = selectExpressions;
    _distinct = distinct;
    _aliasList = Collections.unmodifiableList(aliasList);
    _filter = filter;
    _rowFilterExpression = rowFilterExpression;
    _rowFilter = rowFilter;
    _groupByExpressions = groupByExpressions;
    _havingFilter = havingFilter;
    _orderByExpressions = orderByExpressions;
    _limit = limit;
    _offset = offset;
    _queryOptions = queryOptions;
    _expressionOverrideHints = expressionOverrideHints;
    _explain = explain;
    _groovyDisabled = groovyDisabled;
  }

  private boolean isSameOrderAndGroupByColumns(QueryContext context) {
    List<ExpressionContext> groupByKeys = context.getGroupByExpressions();
    List<OrderByExpressionContext> orderByKeys = context.getOrderByExpressions();

    if (groupByKeys == null || groupByKeys.isEmpty()) {
      return orderByKeys == null || orderByKeys.isEmpty();
    } else if (orderByKeys == null || orderByKeys.isEmpty()) {
      return false;
    }

    if (groupByKeys.size() == 1 && orderByKeys.size() == 1) {
      return groupByKeys.get(0).equals(orderByKeys.get(0).getExpression());
    }
    Set<ExpressionContext> groupByKeyIdentSet = new HashSet<>(groupByKeys);
    Set<ExpressionContext> orderByKeyIdentSet = new HashSet<>();
    orderByKeys.forEach(key -> orderByKeyIdentSet.add(key.getExpression()));
    return groupByKeyIdentSet.equals(orderByKeyIdentSet);
  }

  /// Returns the table name.
  /// NOTE: on the broker side, table name might be `null` when subquery is available.
  public String getTableName() {
    return _tableName;
  }

  /// Returns the subquery.
  @Nullable
  public QueryContext getSubquery() {
    return _subquery;
  }

  public boolean isGroovyDisabled() {
    return _groovyDisabled;
  }

  /// Returns a list of expressions in the SELECT clause.
  public List<ExpressionContext> getSelectExpressions() {
    return _selectExpressions;
  }

  /// Returns whether the query is a DISTINCT query.
  public boolean isDistinct() {
    return _distinct;
  }

  /// Returns an unmodifiable list from the expression to its alias.
  public List<String> getAliasList() {
    return _aliasList;
  }

  /// Returns the filter in the WHERE clause, or `null` if there is no WHERE clause.
  @Nullable
  public FilterContext getFilter() {
    return _filter;
  }

  /// Returns the row-level security (RLS) filter of the table, or `null` if the query has no RLS filter.
  ///
  /// The broker also ANDs this filter into the WHERE clause, so [#getFilter()] includes it. The server evaluates this
  /// filter first, per segment, and evaluates the WHERE clause only on the documents that match it. Then no user
  /// expression runs on a row that the RLS filter hides.
  @Nullable
  public FilterContext getRowFilter() {
    return _rowFilter;
  }

  /// Returns the policy for this segment, including a single-table query's shared policy.
  @Nullable
  public FilterContext getRowFilter(IndexSegment segment) {
    if (_segmentRowFilters.isEmpty()) {
      return _rowFilter;
    }
    SegmentRowFilter rowFilter = _segmentRowFilters.get(segment);
    return rowFilter != null ? rowFilter.filter() : null;
  }

  /// Returns a backing table policy and the schema used to resolve virtual columns in it.
  @Nullable
  public SegmentRowFilter getSegmentRowFilter(IndexSegment segment) {
    return _segmentRowFilters.get(segment);
  }

  /// Returns whether any scan in this query has a row-level security filter.
  public boolean hasRowFilter() {
    return _rowFilter != null || !_segmentRowFilters.isEmpty();
  }

  public boolean hasSegmentRowFilters() {
    return !_segmentRowFilters.isEmpty();
  }

  /// Sets the policies for a logical table before planning, keyed by acquired segment identity.
  public void setSegmentRowFilters(Map<IndexSegment, SegmentRowFilter> segmentRowFilters) {
    _segmentRowFilters = Collections.unmodifiableMap(segmentRowFilters);
  }

  /// The compiled policy and its physical table schema. Both are shared read-only during execution.
  public record SegmentRowFilter(FilterContext filter, Schema schema) {
  }

  /// Returns the row-level security (RLS) filter as the broker sent it, before any optimization, or `null` if the
  /// query has no RLS filter.
  @Nullable
  public Expression getRowFilterExpression() {
    return _rowFilterExpression;
  }

  /// Replaces the row-level security filter with an equivalent one, for example the result of the query optimizer.
  /// See [#getRowFilter()].
  public void setRowFilter(FilterContext rowFilter) {
    _rowFilter = rowFilter;
  }

  /// Returns the physical table overrides for the independent RLS policy. The broker already applies them to the
  /// WHERE clause; the server must apply the same overrides to its policy copy before materializing it.
  @Nullable
  public Map<Expression, Expression> getRowFilterExpressionOverrideMap() {
    return _rowFilterExpressionOverrideMap;
  }

  public void setRowFilterExpressionOverrideMap(@Nullable Map<Expression, Expression> expressionOverrideMap) {
    _rowFilterExpressionOverrideMap = expressionOverrideMap;
  }

  /// Adds the time spent to materialize the row-level security bitmap of one segment. Thread-safe.
  public void addRowFilterTimeNs(long rowFilterTimeNs) {
    _rowFilterTimeNs.add(rowFilterTimeNs);
  }

  /// Returns the time spent to materialize the row-level security bitmap, summed over the segments.
  public long getRowFilterTimeNs() {
    return _rowFilterTimeNs.sum();
  }

  /// Adds the entries scanned to materialize the row-level security bitmap of one segment. Thread-safe.
  public void addRowFilterNumEntriesScanned(long numEntriesScanned) {
    _rowFilterNumEntriesScanned.add(numEntriesScanned);
  }

  /// Returns the entries scanned to materialize the row-level security bitmap, summed over the segments. The server
  /// query log and metrics count them in `numEntriesScannedInFilter`, the response does not.
  public long getRowFilterNumEntriesScanned() {
    return _rowFilterNumEntriesScanned.sum();
  }

  /// Returns a list of expressions in the GROUP-BY clause (aggregation keys), or `null` if there is no GROUP-BY
  /// clause.
  @Nullable
  public List<ExpressionContext> getGroupByExpressions() {
    return _groupByExpressions;
  }

  /// Returns the grouping sets for a GROUP BY GROUPING SETS / ROLLUP / CUBE query, or `null` for a
  /// plain GROUP BY (or non-group-by) query. Each entry is the sorted list of column indexes into
  /// [#getGroupByExpressions()] (the union of all grouping columns) that participate in that set; an
  /// empty array denotes the grand-total set ().
  @Nullable
  public List<int[]> getGroupingSets() {
    return _groupingSets;
  }

  public void setGroupingSets(@Nullable List<int[]> groupingSets) {
    _groupingSets = groupingSets;
  }

  /// Returns whether this is a GROUP BY GROUPING SETS / ROLLUP / CUBE query.
  public boolean isGroupingSets() {
    return _groupingSets != null;
  }

  /// Returns the number of synthetic key columns appended after the group-by (union) columns: 1 for a
  /// grouping-set query (the `$groupingId` discriminator column), 0 otherwise.
  public int getNumExtraGroupByKeyColumns() {
    return isGroupingSets() ? 1 : 0;
  }

  /// Returns whether grouping-set queries should aggregate the base grouping (union columns) once per segment
  /// and derive the individual grouping-set records from those base groups, instead of expanding every input
  /// row into one group per grouping set. Disabled by default (opt in with `groupingSetsBaseAggregation=true`):
  /// the derive can be slower than expansion for expensive-to-merge intermediates (sketches). See
  /// [CommonConstants.Broker.Request.QueryOptionKey#GROUPING_SETS_BASE_AGGREGATION].
  ///
  /// Even when opted in, base aggregation is disabled when:
  /// - any aggregation function cannot merge intermediates across groups (the derive merges base groups of the
  ///   same segment into coarser sets; e.g. SEGMENTPARTITIONEDDISTINCTCOUNT and partitioned FUNNELCOUNT keep
  ///   per-segment-final counts and would double-count) -- see
  ///   [AggregationFunction#canMergeIntermediatesAcrossGroups];
  /// - a combine path other than the standard
  ///   [org.apache.pinot.core.operator.combine.GroupByCombineOperator] would run, since only it performs the
  ///   merge-time derive: filtered aggregations (distinct shared group-key generator), the streaming combine
  ///   used on MSE leaf stages (`streamingGroupByFlushThreshold > 0`), and the sorted-aggregate combine
  ///   ([#shouldSortAggregateUnderSafeTrim()]). In all these cases the segment expands per row so the emitted
  ///   rows already carry the $groupingId discriminator.
  /// - the instance planner cannot prove that all local base and derived groups fit within `numGroupsLimit`.
  ///   The expansion path preserves the normal ordering and group-limit semantics in that case.
  public boolean isGroupingSetsBaseAggregation() {
    if (!_groupingSetsBaseAggregationAllowed || _hasFilteredAggregations || _streamingGroupByFlushThreshold > 0
        || shouldSortAggregateUnderSafeTrim()) {
      return false;
    }
    String option = _queryOptions.get(CommonConstants.Broker.Request.QueryOptionKey.GROUPING_SETS_BASE_AGGREGATION);
    if (option == null || !Boolean.parseBoolean(option)) {
      return false;
    }
    if (_aggregationFunctions != null) {
      for (AggregationFunction aggregationFunction : _aggregationFunctions) {
        if (!aggregationFunction.canMergeIntermediatesAcrossGroups()) {
          return false;
        }
      }
    }
    return true;
  }

  /// Called before building segment operators; a false value makes every local segment use per-row expansion.
  public void setGroupingSetsBaseAggregationAllowed(boolean allowed) {
    _groupingSetsBaseAggregationAllowed = allowed;
  }

  /// Returns the total number of group-by key columns in the server result / reducer row layout: the union
  /// group-by columns plus any synthetic key columns ([#getNumExtraGroupByKeyColumns()]).
  public int getNumGroupByKeyColumns() {
    int numGroupByExpressions = _groupByExpressions != null ? _groupByExpressions.size() : 0;
    return numGroupByExpressions + getNumExtraGroupByKeyColumns();
  }

  /// Returns whether group-by key columns must be compared and filtered null-aware, i.e. whether ORDER BY
  /// comparators and HAVING predicates over group keys have to treat `null` as a distinct value rather than as the
  /// type's default. True when the user enabled null handling, or for grouping-set queries, which produce NULL keys
  /// for rolled-up columns regardless of the user's null-handling option.
  ///
  /// NOTE: This does not gate serialization -- [org.apache.pinot.core.common.datatable.DataTableBuilder] always
  /// supports nulls, so a null key or intermediate result round-trips through a DataTable in either mode.
  public boolean requiresNullAwareKeyEvaluation() {
    return isNullHandlingEnabled() || isGroupingSets();
  }

  /// Returns the filter in the HAVING clause, or `null` if there is no HAVING clause.
  @Nullable
  public FilterContext getHavingFilter() {
    return _havingFilter;
  }

  /// Returns a list of order-by expressions in the ORDER-BY clause, or `null` if there is no ORDER-BY clause.
  @Nullable
  public List<OrderByExpressionContext> getOrderByExpressions() {
    return _orderByExpressions;
  }

  /// Returns the limit of the query.
  public int getLimit() {
    return _limit;
  }

  /// Returns the offset of the query.
  public int getOffset() {
    return _offset;
  }

  /// Returns the query options of the query.
  public Map<String, String> getQueryOptions() {
    return _queryOptions;
  }

  /// Returns the expression override hints.
  public Map<ExpressionContext, ExpressionContext> getExpressionOverrideHints() {
    return _expressionOverrideHints;
  }

  /// Prepares derived execution state after logical expressions change, before fetch or segment planning.
  /// Reuses compiled aggregations whose input trees did not change. The supplied set uses function identity because
  /// expression rewrites can mutate function arguments, including their hash codes, in place.
  public void prepareForExecution(Set<FunctionContext> changedFunctions) {
    int numAggregations = _aggregationFunctionContexts.size();
    if (numAggregations > 0) {
      boolean initialPreparation = _aggregationFunctions == null;
      if (initialPreparation) {
        _aggregationFunctions = new AggregationFunction[numAggregations];
        _filteredAggregationFunctions = new ArrayList<>(numAggregations);
        _filteredAggregationsIndexMap = new HashMap<>();
      } else {
        // FILTER-only changes can mutate keys even when no aggregation function is recompiled.
        _filteredAggregationsIndexMap.clear();
      }
      List<FingerprintedDistinctCount> fingerprints = null;
      for (int i = 0; i < numAggregations; i++) {
        Pair<FunctionContext, FilterContext> context = _aggregationFunctionContexts.get(i);
        if (initialPreparation || changedFunctions.contains(context.getLeft())) {
          AggregationFunction function =
              AggregationFunctionFactory.getAggregationFunction(context.getLeft(), _nullHandlingEnabled);
          if (initialPreparation) {
            _filteredAggregationFunctions.add(Pair.of(function, context.getRight()));
            _hasFilteredAggregations |= context.getRight() != null;
          } else if (function != _aggregationFunctions[i]) {
            _filteredAggregationFunctions.set(i, Pair.of(function, context.getRight()));
          }
          _aggregationFunctions[i] = function;
        }
        _filteredAggregationsIndexMap.put(context, i);
        if (_aggregationFunctions[i].getClass() == DistinctCountAggregationFunction.class) {
          FingerprintedDistinctCount fingerprint = FingerprintedDistinctCount.from(i, context.getLeft());
          if (fingerprint != null) {
            if (fingerprints == null) {
              fingerprints = new ArrayList<>();
            }
            fingerprints.add(fingerprint);
          }
        }
      }
      _fingerprintedDistinctCounts = fingerprints == null ? List.of() : List.copyOf(fingerprints);
    }
    Builder.extractColumns(this);
    if (_groupByExpressions != null) {
      _isUnsafeTrim = isGroupingSets() || _havingFilter != null || !isSameOrderAndGroupByColumns(this);
      _effectiveSegmentGroupTrimSize = calculateEffectiveSegmentGroupTrimSize();
    }
  }

  /// Returns `true` if the query is an EXPLAIN query, `false` otherwise.
  public boolean isExplain() {
    return _explain != ExplainMode.NONE;
  }

  /// Returns the explain mode of the query.
  public ExplainMode getExplain() {
    return _explain;
  }

  public boolean isAccurateGroupByWithoutOrderBy() {
    return _accurateGroupByWithoutOrderBy;
  }

  public void setAccurateGroupByWithoutOrderBy(boolean enable) {
    _accurateGroupByWithoutOrderBy = enable;
  }

  /// Returns the aggregation functions for the query, or `null` if the query does not have any aggregation.
  @Nullable
  public AggregationFunction[] getAggregationFunctions() {
    return _aggregationFunctions;
  }

  /// A DISTINCTCOUNT over a canonical XXH3-128 scalar projection that can consume a physical column's dictionary.
  public record FingerprintedDistinctCount(int index, ExpressionContext column, DataType type) {
    @Nullable
    static FingerprintedDistinctCount from(int index, FunctionContext distinctCount) {
      ExpressionContext bytes = unaryTransformInput(distinctCount.getArguments().get(0), "xxh3128");
      if (bytes == null) {
        return null;
      }
      ExpressionContext string = unaryTransformInput(bytes, "toutf8");
      ExpressionContext column = string == null ? bytes : string;
      return column.getType() == ExpressionContext.Type.IDENTIFIER
          ? new FingerprintedDistinctCount(index, column, string == null ? DataType.BYTES : DataType.STRING)
          : null;
    }

    @Nullable
    private static ExpressionContext unaryTransformInput(ExpressionContext expression, String name) {
      FunctionContext function = expression.getFunction();
      if (function != null && function.getType() == FunctionContext.Type.TRANSFORM
          && function.getArguments().size() == 1
          && FunctionRegistry.canonicalize(function.getFunctionName()).equals(name)) {
        return function.getArguments().get(0);
      }
      return null;
    }
  }

  public List<FingerprintedDistinctCount> getFingerprintedDistinctCounts() {
    return _fingerprintedDistinctCounts;
  }

  /// Returns the filtered aggregation functions for a query, or `null` if the query does not have any
  /// aggregation.
  @Nullable
  public List<Pair<AggregationFunction, FilterContext>> getFilteredAggregationFunctions() {
    return _filteredAggregationFunctions;
  }

  /// Returns a map from the filtered aggregation (pair of AGGREGATION FunctionContext and FILTER FilterContext) to the
  /// index of corresponding AggregationFunction in the aggregation functions array.
  @Nullable
  public Map<Pair<FunctionContext, FilterContext>, Integer> getFilteredAggregationsIndexMap() {
    return _filteredAggregationsIndexMap;
  }

  /// Returns whether any aggregation in the query carries a FILTER clause, no matter whether it is referenced in the
  /// SELECT list, the HAVING clause or the ORDER-BY clause.
  public boolean hasFilteredAggregations() {
    return _hasFilteredAggregations;
  }

  /// Returns the columns (IDENTIFIER expressions) in the query.
  public Set<String> getColumns() {
    return _columns;
  }

  public Schema getSchema() {
    return _schema;
  }

  public void setSchema(Schema schema) {
    _schema = schema;
  }

  public long getEndTimeMs() {
    return _endTimeMs;
  }

  public void setEndTimeMs(long endTimeMs) {
    _endTimeMs = endTimeMs;
  }

  public boolean isEnablePrefetch() {
    return _enablePrefetch;
  }

  public void setEnablePrefetch(boolean enablePrefetch) {
    _enablePrefetch = enablePrefetch;
  }

  public boolean isSkipUpsert() {
    return _skipUpsert;
  }

  public void setSkipUpsert(boolean skipUpsert) {
    _skipUpsert = skipUpsert;
  }

  public boolean isSkipStarTree() {
    // Planners that do not verify segment policy coverage must skip star-tree.
    return _skipStarTree || hasSegmentRowFilters();
  }

  /// Returns the requested skip setting for a planner that also verifies any segment policy.
  public boolean isStarTreeDisabledByQueryOption() {
    return _skipStarTree;
  }

  public void setSkipStarTree(boolean skipStarTree) {
    _skipStarTree = skipStarTree;
  }

  public boolean isSkipScanFilterReorder() {
    return _skipScanFilterReorder;
  }

  public void setSkipScanFilterReorder(boolean skipScanFilterReorder) {
    _skipScanFilterReorder = skipScanFilterReorder;
  }

  /// How an AND hands the document ids matched by its index-based children to its other children, so that a
  /// scan-based predicate, also one nested inside an OR, is only evaluated on the documents that can still match. See
  /// [org.apache.pinot.spi.utils.CommonConstants.Server.AndRestrictionPushdownMode].
  ///
  /// Never [AndRestrictionPushdown#OFF] for a query with a row-level security filter, whatever the query option and
  /// the server default say: every nested AND must restrict its composite children to the documents the RLS filter
  /// matches, so that no user expression is evaluated on a row the RLS filter hides. The plan maker picks the
  /// strategy; if it did not, this falls back to [AndRestrictionPushdown#EAGER].
  public AndRestrictionPushdown getAndRestrictionPushdown() {
    AndRestrictionPushdown andRestrictionPushdown = _andRestrictionPushdown;
    return hasRowFilter() && !andRestrictionPushdown.isEnabled() ? AndRestrictionPushdown.EAGER
        : andRestrictionPushdown;
  }

  /// Whether an AND may hand its matched document ids to its composite children. See [#getAndRestrictionPushdown()].
  public boolean isAndRestrictionPushdownEnabled() {
    return getAndRestrictionPushdown().isEnabled();
  }

  public void setAndRestrictionPushdown(AndRestrictionPushdown andRestrictionPushdown) {
    _andRestrictionPushdown = andRestrictionPushdown;
  }

  /// Sets [AndRestrictionPushdown#EAGER] for `true` and [AndRestrictionPushdown#OFF] for `false`.
  public void setAndRestrictionPushdownEnabled(boolean andRestrictionPushdownEnabled) {
    setAndRestrictionPushdown(AndRestrictionPushdown.of(andRestrictionPushdownEnabled));
  }

  public int getMaxExecutionThreads() {
    return _maxExecutionThreads;
  }

  public void setMaxExecutionThreads(int maxExecutionThreads) {
    _maxExecutionThreads = maxExecutionThreads;
  }

  public int getMaxInitialResultHolderCapacity() {
    return _maxInitialResultHolderCapacity;
  }

  public void setMaxInitialResultHolderCapacity(int maxInitialResultHolderCapacity) {
    _maxInitialResultHolderCapacity = maxInitialResultHolderCapacity;
  }

  public int getMinInitialIndexedTableCapacity() {
    return _minInitialIndexedTableCapacity;
  }

  public void setMinInitialIndexedTableCapacity(int minInitialIndexedTableCapacity) {
    _minInitialIndexedTableCapacity = minInitialIndexedTableCapacity;
  }

  public int getNumGroupsLimit() {
    return _numGroupsLimit;
  }

  public void setNumGroupsLimit(int numGroupsLimit) {
    _numGroupsLimit = numGroupsLimit;
  }

  public int getNumGroupsWarningLimit() {
    return _numGroupsWarningLimit;
  }

  public void setNumGroupsWarningLimit(int numGroupsWarningLimit) {
    _numGroupsWarningLimit = numGroupsWarningLimit;
  }

  public int getMinSegmentGroupTrimSize() {
    return _minSegmentGroupTrimSize;
  }

  public void setMinSegmentGroupTrimSize(int minSegmentGroupTrimSize) {
    _minSegmentGroupTrimSize = minSegmentGroupTrimSize;
    _effectiveSegmentGroupTrimSize = calculateEffectiveSegmentGroupTrimSize();
  }

  public void setEffectiveSegmentGroupTrimSize(int effectiveSegmentGroupTrimSize) {
    _effectiveSegmentGroupTrimSize = effectiveSegmentGroupTrimSize;
  }

  public int getMinServerGroupTrimSize() {
    return _minServerGroupTrimSize;
  }

  public void setMinServerGroupTrimSize(int minServerGroupTrimSize) {
    _minServerGroupTrimSize = minServerGroupTrimSize;
  }

  public int getGroupTrimThreshold() {
    return _groupTrimThreshold;
  }

  public void setGroupTrimThreshold(int groupTrimThreshold) {
    _groupTrimThreshold = groupTrimThreshold;
  }

  public boolean isOptimizeMaxInitialResultHolderCapacity() {
    return _optimizeMaxInitialResultHolderCapacity;
  }

  public void setOptimizeMaxInitialResultHolderCapacity(boolean optimizeMaxInitialResultHolderCapacity) {
    _optimizeMaxInitialResultHolderCapacity = optimizeMaxInitialResultHolderCapacity;
  }


  public int getNumThreadsExtractFinalResult() {
    return _numThreadsExtractFinalResult;
  }

  public void setNumThreadsExtractFinalResult(int numThreadsExtractFinalResult) {
    _numThreadsExtractFinalResult = numThreadsExtractFinalResult;
  }

  public int getChunkSizeExtractFinalResult() {
    return _chunkSizeExtractFinalResult;
  }

  public void setChunkSizeExtractFinalResult(int chunkSizeExtractFinalResult) {
    _chunkSizeExtractFinalResult = chunkSizeExtractFinalResult;
  }

  public int getStreamingGroupByFlushThreshold() {
    return _streamingGroupByFlushThreshold;
  }

  public void setStreamingGroupByFlushThreshold(int streamingGroupByFlushThreshold) {
    _streamingGroupByFlushThreshold = streamingGroupByFlushThreshold;
  }

  public int getStreamingDistinctFlushThreshold() {
    return _streamingDistinctFlushThreshold;
  }

  public void setStreamingDistinctFlushThreshold(int streamingDistinctFlushThreshold) {
    _streamingDistinctFlushThreshold = streamingDistinctFlushThreshold;
  }

  public SortedSelectionMergeMode getSortedSelectionMergeMode() {
    return _sortedSelectionMergeMode;
  }

  public void setSortedSelectionMergeMode(SortedSelectionMergeMode sortedSelectionMergeMode) {
    _sortedSelectionMergeMode = sortedSelectionMergeMode;
  }

  /// Whether the plan should use the streaming selection ORDER BY merge.
  ///
  /// `AUTO` is a request for a decision, not a decision, and collapsing it to "enabled" would force the merge
  /// unconditionally while silently ignoring [#getSortedSelectionMergeAutoMinSortedRatio()] -- the half-honored
  /// failure the single-resolution design exists to prevent. The plan maker resolves it against segment metadata
  /// before any plan node is built (see [org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2]), so this
  /// accessor should normally only observe `ON` or `OFF`. If it is reached with the mode still `AUTO` -- meaning
  /// the gate was reached out of order, before resolution -- it logs a warning and falls back to `OFF` rather than
  /// failing the query. Callers that legitimately run before resolution must read
  /// [#getSortedSelectionMergeMode()] instead.
  public boolean isSortedSelectionMergeEnabled() {
    if (_sortedSelectionMergeMode == SortedSelectionMergeMode.AUTO) {
      // This accessor is called once per segment (and again for the combine), so warn only once per query rather
      // than flooding the log if the "should never happen" unresolved AUTO is ever actually hit.
      if (!_unresolvedSortedSelectionMergeModeWarned) {
        _unresolvedSortedSelectionMergeModeWarned = true;
        LOGGER.warn("Sorted selection merge mode was read before the plan maker resolved it from AUTO; "
            + "treating as OFF");
      }
      return false;
    }
    return _sortedSelectionMergeMode != SortedSelectionMergeMode.OFF;
  }

  public double getSortedSelectionMergeAutoMinSortedRatio() {
    return _sortedSelectionMergeAutoMinSortedRatio;
  }

  public void setSortedSelectionMergeAutoMinSortedRatio(double sortedSelectionMergeAutoMinSortedRatio) {
    _sortedSelectionMergeAutoMinSortedRatio = sortedSelectionMergeAutoMinSortedRatio;
  }

  public int getSortedSelectionMergeBlockSize() {
    return _sortedSelectionMergeBlockSize;
  }

  public void setSortedSelectionMergeBlockSize(int sortedSelectionMergeBlockSize) {
    _sortedSelectionMergeBlockSize = sortedSelectionMergeBlockSize;
  }

  public int getExpressionDictSizeThreshold() {
    return _expressionDictSizeThreshold;
  }

  public void setExpressionDictSizeThreshold(int expressionDictSizeThreshold) {
    _expressionDictSizeThreshold = expressionDictSizeThreshold;
  }

  public ExpressionDictFilterMode getExpressionDictFilterMode() {
    return _expressionDictFilterMode;
  }

  public void setExpressionDictFilterMode(ExpressionDictFilterMode expressionDictFilterMode) {
    _expressionDictFilterMode = expressionDictFilterMode;
  }

  public boolean isNullHandlingEnabled() {
    return _nullHandlingEnabled;
  }

  public void setNullHandlingEnabled(boolean nullHandlingEnabled) {
    _nullHandlingEnabled = nullHandlingEnabled;
  }

  public boolean isServerReturnFinalResult() {
    return _serverReturnFinalResult;
  }

  public void setServerReturnFinalResult(boolean serverReturnFinalResult) {
    _serverReturnFinalResult = serverReturnFinalResult;
  }

  public boolean isServerReturnFinalResultKeyUnpartitioned() {
    return _serverReturnFinalResultKeyUnpartitioned;
  }

  public void setServerReturnFinalResultKeyUnpartitioned(boolean serverReturnFinalResultKeyUnpartitioned) {
    _serverReturnFinalResultKeyUnpartitioned = serverReturnFinalResultKeyUnpartitioned;
  }

  public void setSortAggregateLimitThreshold(int sortAggregateLimitThreshold) {
    _sortAggregateLimitThreshold = sortAggregateLimitThreshold;
  }

  public int getSortAggregateLimitThreshold() {
    return _sortAggregateLimitThreshold;
  }

  public void setSortAggregateSequentialCombineNumSegmentsThreshold(
      int sortAggregateSequentialCombineNumSegmentsThreshold) {
    _sortAggregateSequentialCombineNumSegmentsThreshold =
        sortAggregateSequentialCombineNumSegmentsThreshold;
  }

  public int getSortAggregateSequentialCombineNumSegmentsThreshold() {
    return _sortAggregateSequentialCombineNumSegmentsThreshold;
  }

  @Override
  public <K, V> V getOrComputeSharedValue(Class<V> type, K key, Function<K, V> mapper) {
    return ((ConcurrentHashMap<K, V>) _sharedValues.computeIfAbsent(type, k -> new ConcurrentHashMap<>()))
        .computeIfAbsent(key, mapper);
  }

  public int getEffectiveSegmentGroupTrimSize() {
    return _effectiveSegmentGroupTrimSize;
  }

  /// Returns the PER-grouping-set segment group-trim size for a grouping-set query, or -1 to disable
  /// per-segment trim (no ORDER BY, or trimming disabled). Unlike the global [#getEffectiveSegmentGroupTrimSize()]
  /// (which is -1 for grouping sets), the per-segment trim for grouping
  /// sets keeps up to this many groups WITHIN each grouping set (bucketed by the discriminator), so a global
  /// top-K cannot starve low-magnitude sets such as the grand total. The broker still applies the final
  /// ORDER BY + LIMIT across all sets.
  public int getGroupingSetSegmentTrimSize() {
    if (!isGroupingSets()) {
      return -1;
    }
    int minGroupTrimSize = getMinSegmentGroupTrimSize();
    if (getOrderByExpressions() != null && minGroupTrimSize > 0) {
      return GroupByUtils.getTableCapacity(getLimit(), minGroupTrimSize);
    }
    return -1;
  }

  /// Returns the secondary per-segment base-group estimate gate. The instance planner separately requires all
  /// local base and derived grouping-set keys to fit `numGroupsLimit`; raising this option cannot bypass that
  /// hard bound. Defaults to `numGroupsLimit` when unset. See
  /// [CommonConstants.Broker.Request.QueryOptionKey#GROUPING_SETS_BASE_AGGREGATION_MAX_GROUPS].
  public int getGroupingSetsBaseAggregationMaxGroups() {
    Integer maxGroups = QueryOptionsUtils.getGroupingSetsBaseAggregationMaxGroups(_queryOptions);
    return maxGroups != null ? maxGroups : _numGroupsLimit;
  }

  /// Returns the effective PER-grouping-set server-side keep size for a base-aggregation grouping-set query
  /// (`max(5 * LIMIT, groupingSetsMinServerTrimSize)`, mirroring `minServerGroupTrimSize` semantics), or -1 to
  /// disable (no ORDER BY, or the option is unset/non-positive). When enabled, the server keeps that many groups
  /// WITHIN each grouping set after deriving them (bucketed by the $groupingId discriminator), bounding each
  /// server's derived output without starving low-magnitude sets. The broker still applies the final ORDER BY +
  /// LIMIT. See [CommonConstants.Broker.Request.QueryOptionKey#GROUPING_SETS_MIN_SERVER_TRIM_SIZE].
  public int getGroupingSetServerTrimSize() {
    if (!isGroupingSets() || getOrderByExpressions() == null) {
      return -1;
    }
    Integer minGroupTrimSize = QueryOptionsUtils.getGroupingSetsMinServerTrimSize(_queryOptions);
    if (minGroupTrimSize == null || minGroupTrimSize <= 0) {
      return -1;
    }
    return GroupByUtils.getTableCapacity(getLimit(), minGroupTrimSize);
  }

  private int calculateEffectiveSegmentGroupTrimSize() {
    /// Grouping sets expand each input row into one group per set; a global per-segment top-K could drop
    /// groups belonging to low-magnitude sets (e.g. the grand-total set) before they are merged. Grouping-set
    /// queries therefore use the per-set bucketed trim (getGroupingSetSegmentTrimSize()) instead of this
    /// global trim, which is disabled for them here.
    if (isGroupingSets()) {
      return -1;
    }
    int minGroupTrimSize = getMinSegmentGroupTrimSize();
    List<OrderByExpressionContext> orderByExpressions = getOrderByExpressions();
    if (!isUnsafeTrim()) {
      // if orderby key is groupby key, and there's no having clause, and there's no filtered aggr,
      // keep at most `limit` rows only
      return getLimit();
    } else if (orderByExpressions != null && minGroupTrimSize > 0) {
      // otherwise trim to max(minSegmentGroupTrimSize, 5 * LIMIT)
      return GroupByUtils.getTableCapacity(getLimit(), minGroupTrimSize);
    }
    return -1;
  }

  /// NOTE: For debugging only.
  @Override
  public String toString() {
    return "QueryContext{" + "_tableName='" + _tableName + '\'' + ", _subquery=" + _subquery + ", _selectExpressions="
        + _selectExpressions + ", _distinct=" + _distinct + ", _aliasList=" + _aliasList + ", _filter=" + _filter
        + ", _groupByExpressions=" + _groupByExpressions + ", _havingFilter=" + _havingFilter + ", _orderByExpressions="
        + _orderByExpressions + ", _limit=" + _limit + ", _offset=" + _offset + ", _queryOptions=" + _queryOptions
        + ", _expressionOverrideHints=" + _expressionOverrideHints + ", _explain=" + _explain + '}';
  }

  public void setSkipIndexes(Map<String, Set<FieldConfig.IndexType>> skipIndexes) {
    _skipIndexes = skipIndexes;
  }

  public boolean isIndexUseAllowed(String columnName, FieldConfig.IndexType indexType) {
    if (_skipIndexes == null) {
      return true;
    }
    return !_skipIndexes.getOrDefault(columnName, Collections.EMPTY_SET).contains(indexType);
  }

  public boolean isIndexUseAllowed(DataSource dataSource, FieldConfig.IndexType indexType) {
    return isIndexUseAllowed(dataSource.getColumnName(), indexType);
  }

  public boolean isUnsafeTrim() {
    return _isUnsafeTrim;
  }

  /// do sort aggregate when is safeTrim (order by group keys with no having clause)
  /// and limit is smaller than threshold
  /// TODO: we also want to do sort aggregate under order by group key with having case,
  ///   in this case we can check if the calculated Server trimSize is < sortAggregateLimitThreshold
  ///   if so, we do sort aggregate and trim to trimSize during combine.
  ///   This requires extracting Server trimSize calculation logic into QueryContext as pre-req
  public boolean shouldSortAggregateUnderSafeTrim() {
    return !isUnsafeTrim() && getLimit() < getSortAggregateLimitThreshold();
  }

  public static class Builder {
    private String _tableName;
    private QueryContext _subquery;
    private List<ExpressionContext> _selectExpressions;
    private boolean _distinct;
    private List<String> _aliasList;
    private FilterContext _filter;
    private Expression _rowFilterExpression;
    private FilterContext _rowFilter;
    private List<ExpressionContext> _groupByExpressions;
    private List<int[]> _groupingSets;
    private FilterContext _havingFilter;
    private List<OrderByExpressionContext> _orderByExpressions;
    private int _limit;
    private int _offset;
    private Map<String, String> _queryOptions;
    private Map<ExpressionContext, ExpressionContext> _expressionOverrideHints;
    private ExplainMode _explain = ExplainMode.NONE;
    private boolean _groovyDisabled;

    public Builder() {
      _selectExpressions = List.of();
      _aliasList = List.of();
    }

    public Builder setTableName(String tableName) {
      _tableName = tableName;
      return this;
    }

    public Builder setSubquery(QueryContext subquery) {
      _subquery = subquery;
      return this;
    }

    public Builder setSelectExpressions(List<ExpressionContext> selectExpressions) {
      _selectExpressions = selectExpressions;
      return this;
    }

    public Builder setDistinct(boolean distinct) {
      _distinct = distinct;
      return this;
    }

    public Builder setAliasList(List<String> aliasList) {
      _aliasList = aliasList;
      return this;
    }

    public Builder setFilter(FilterContext filter) {
      _filter = filter;
      return this;
    }

    /// Sets the row-level security filter: the expression that the broker sent, and the filter built from it. See
    /// [QueryContext#getRowFilter()] and [QueryContext#getRowFilterExpression()].
    public Builder setRowFilter(@Nullable Expression rowFilterExpression, @Nullable FilterContext rowFilter) {
      _rowFilterExpression = rowFilterExpression;
      _rowFilter = rowFilter;
      return this;
    }

    public Builder setGroupByExpressions(List<ExpressionContext> groupByExpressions) {
      _groupByExpressions = groupByExpressions;
      return this;
    }

    /// Sets the grouping sets for a GROUP BY GROUPING SETS / ROLLUP / CUBE query. Each entry is the sorted
    /// list of column indexes into `groupByExpressions` (the union of all grouping columns); an empty
    /// array denotes the grand-total set (). Leave unset (null) for a plain GROUP BY query.
    public Builder setGroupingSets(@Nullable List<int[]> groupingSets) {
      _groupingSets = groupingSets;
      return this;
    }

    public Builder setHavingFilter(FilterContext havingFilter) {
      _havingFilter = havingFilter;
      return this;
    }

    public Builder setOrderByExpressions(List<OrderByExpressionContext> orderByExpressions) {
      _orderByExpressions = orderByExpressions;
      return this;
    }

    public Builder setLimit(int limit) {
      _limit = limit;
      return this;
    }

    public Builder setOffset(int offset) {
      _offset = offset;
      return this;
    }

    public Builder setQueryOptions(Map<String, String> queryOptions) {
      _queryOptions = queryOptions;
      return this;
    }

    public Builder setExpressionOverrideHints(Map<ExpressionContext, ExpressionContext> expressionOverrideHints) {
      _expressionOverrideHints = expressionOverrideHints;
      return this;
    }

    public Builder setExplain(ExplainMode explain) {
      _explain = explain;
      return this;
    }

    public Builder setGroovyDisabled(boolean groovyDisabled) {
      _groovyDisabled = groovyDisabled;
      return this;
    }

    public QueryContext build() {
      // TODO: Add validation logic here

      if (_queryOptions == null) {
        _queryOptions = Map.of();
      }
      QueryContext queryContext =
          new QueryContext(_tableName, _subquery, _selectExpressions, _distinct, _aliasList,
              _filter, _rowFilterExpression, _rowFilter, _groupByExpressions, _havingFilter, _orderByExpressions,
              _limit, _offset, _queryOptions, _expressionOverrideHints, _explain, _groovyDisabled);
      queryContext.setNullHandlingEnabled(QueryOptionsUtils.isNullHandlingEnabled(_queryOptions));
      queryContext.setServerReturnFinalResult(QueryOptionsUtils.isServerReturnFinalResult(_queryOptions));
      queryContext.setServerReturnFinalResultKeyUnpartitioned(
          QueryOptionsUtils.isServerReturnFinalResultKeyUnpartitioned(_queryOptions));
      queryContext.setGroupingSets(_groupingSets);
      if (queryContext.isGroupingSets()) {
        /// Phase 1: grouping-set queries always use the intermediate-result merge path. The final-result
        /// reduce path (server.returnFinalResult) does not restore the NULL group keys that grouping sets
        /// produce, so disable that optimization here.
        queryContext.setServerReturnFinalResult(false);
        queryContext.setServerReturnFinalResultKeyUnpartitioned(false);
      }

      // Pre-calculate the aggregation functions and columns for the query
      extractAggregationFunctionContexts(queryContext);

      // Pre-calculate group-by configs
      if (queryContext.getGroupByExpressions() != null) {
        Integer sortAggregateLimitThreshold = QueryOptionsUtils.getSortAggregateLimitThreshold(_queryOptions);
        if (sortAggregateLimitThreshold != null) {
          queryContext.setSortAggregateLimitThreshold(sortAggregateLimitThreshold);
        }

        // sortAggregateSequentialCombineNumSegmentsThreshold is defaulted to hardware concurrency
        // if not specified. this allows one more parallel thread (the main thread) to do only combine
        // while other worker threads process segments
        Integer sortAggregateSequentialCombineNumSegmentsThreshold =
            QueryOptionsUtils.getSortAggregateSequentialCombineNumSegmentsThreshold(_queryOptions);
        if (sortAggregateSequentialCombineNumSegmentsThreshold != null) {
          queryContext.setSortAggregateSequentialCombineNumSegmentsThreshold(
              sortAggregateSequentialCombineNumSegmentsThreshold);
        }
      }

      queryContext.prepareForExecution(Set.of());
      return queryContext;
    }

    /// Captures logical aggregation slots before rewriting; execution preparation must not deduplicate them again.
    private void extractAggregationFunctionContexts(QueryContext queryContext) {
      List<Pair<FunctionContext, FilterContext>> contexts = new ArrayList<>();
      // SELECT duplicates are protocol-visible and must retain independent result slots.
      for (ExpressionContext selectExpression : queryContext._selectExpressions) {
        getAggregations(selectExpression, contexts);
      }
      if (queryContext._havingFilter != null || queryContext._orderByExpressions != null) {
        List<Pair<FunctionContext, FilterContext>> otherAggregations = new ArrayList<>();
        if (queryContext._havingFilter != null) {
          getAggregations(queryContext._havingFilter, otherAggregations);
        }
        if (queryContext._orderByExpressions != null) {
          for (OrderByExpressionContext orderByExpression : queryContext._orderByExpressions) {
            getAggregations(orderByExpression.getExpression(), otherAggregations);
          }
        }
        if (!otherAggregations.isEmpty()) {
          Set<Pair<FunctionContext, FilterContext>> existing = new HashSet<>(contexts);
          for (Pair<FunctionContext, FilterContext> context : otherAggregations) {
            if (existing.add(context)) {
              contexts.add(context);
            }
          }
        }
      }
      queryContext._aggregationFunctionContexts = contexts;
    }

    /// Helper method to extract AGGREGATION FunctionContexts and FILTER FilterContexts from the given expression.
    private static void getAggregations(ExpressionContext expression,
        List<Pair<FunctionContext, FilterContext>> filteredAggregations) {
      FunctionContext function = expression.getFunction();
      if (function == null) {
        return;
      }
      if (function.getType() == FunctionContext.Type.AGGREGATION) {
        // Aggregation
        filteredAggregations.add(Pair.of(function, null));
      } else {
        List<ExpressionContext> arguments = function.getArguments();
        if (function.getFunctionName().equalsIgnoreCase("filter")) {
          // Filtered aggregation
          Preconditions.checkState(arguments.size() == 2, "FILTER must contain 2 arguments");
          FunctionContext aggregation = arguments.get(0).getFunction();
          Preconditions.checkState(aggregation != null && aggregation.getType() == FunctionContext.Type.AGGREGATION,
              "First argument of FILTER must be an aggregation function");
          ExpressionContext filterExpression = arguments.get(1);
          FilterContext filter = RequestContextUtils.getFilter(filterExpression);
          filteredAggregations.add(Pair.of(aggregation, filter));
        } else {
          // Transform
          for (ExpressionContext argument : arguments) {
            getAggregations(argument, filteredAggregations);
          }
        }
      }
    }

    /// Helper method to extract AGGREGATION FunctionContexts and FILTER FilterContexts from the given filter.
    private static void getAggregations(FilterContext filter,
        List<Pair<FunctionContext, FilterContext>> filteredAggregations) {
      List<FilterContext> children = filter.getChildren();
      if (children != null) {
        for (FilterContext child : children) {
          getAggregations(child, filteredAggregations);
        }
      } else {
        getAggregations(filter.getPredicate().getLhs(), filteredAggregations);
      }
    }

    /// Helper method to extract the columns (IDENTIFIER expressions) for the query.
    private static void extractColumns(QueryContext query) {
      Set<String> columns = new HashSet<>();

      for (ExpressionContext expression : query._selectExpressions) {
        expression.getColumns(columns);
      }
      if (query._filter != null) {
        query._filter.getColumns(columns);
      }
      if (query._rowFilter != null) {
        query._rowFilter.getColumns(columns);
      }
      if (query._groupByExpressions != null) {
        for (ExpressionContext expression : query._groupByExpressions) {
          expression.getColumns(columns);
        }
      }
      if (query._havingFilter != null) {
        query._havingFilter.getColumns(columns);
      }
      if (query._orderByExpressions != null) {
        for (OrderByExpressionContext orderByExpression : query._orderByExpressions) {
          orderByExpression.getColumns(columns);
        }
      }

      // NOTE: Also gather columns from the input expressions of the aggregation functions because for certain types of
      //       aggregation (e.g. DistinctCountThetaSketch), some input expressions are compiled while constructing the
      //       aggregation function.
      if (query._aggregationFunctions != null) {
        for (AggregationFunction aggregationFunction : query._aggregationFunctions) {
          List<ExpressionContext> inputExpressions = aggregationFunction.getInputExpressions();
          for (ExpressionContext expression : inputExpressions) {
            expression.getColumns(columns);
          }
        }
      }

      query._columns = columns;
    }
  }
}
