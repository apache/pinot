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
package org.apache.pinot.core.query.aggregation.function;

import com.clearspring.analytics.hash.MurmurHash;
import com.clearspring.analytics.stream.cardinality.HyperLogLog;
import com.clearspring.analytics.stream.cardinality.HyperLogLogPlus;
import com.dynatrace.hash4j.distinctcount.UltraLogLog;
import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.doubles.DoubleOpenHashSet;
import it.unimi.dsi.fastutil.floats.FloatOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.objects.ObjectOpenHashSet;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.RoaringBitmapUnion;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.datatable.DataTableBuilder;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.CombinedFilterOperator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.FilterPlanNode;
import org.apache.pinot.core.plan.ProjectPlanNode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.startree.StarTreePreAggregatedBlockValSet;
import org.apache.pinot.core.startree.StarTreeUtils;
import org.apache.pinot.segment.local.customobject.MinMaxRangePair;
import org.apache.pinot.segment.local.utils.HyperLogLogPlusUtils;
import org.apache.pinot.segment.local.utils.ObjectSerDeUtils;
import org.apache.pinot.segment.local.utils.UltraLogLogUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.startree.AggregationFunctionColumnPair;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.UuidUtils;
import org.roaringbitmap.RoaringBitmap;


/// The `AggregationFunctionUtils` class provides utility methods for aggregation function.
@SuppressWarnings({"rawtypes", "unchecked"})
public class AggregationFunctionUtils {

  private AggregationFunctionUtils() {
  }

  /// (For Star-Tree) Resolves the [AggregationFunctionColumnPair] stored by a regular star-tree, or by a null-aware
  /// one when `nullHandlingEnabled` is `true`. Returns `null` if the [AggregationFunction] cannot be represented as a
  /// pair (e.g. has multiple arguments, argument is not a column etc.).
  ///
  /// The two only differ for `COUNT`: a regular star-tree stores a single `count__*` of every row, while a null-aware
  /// star-tree stores a `count__column` holding the count of that column's non-null values.
  @Nullable
  public static AggregationFunctionColumnPair getStoredFunctionColumnPair(AggregationFunction aggregationFunction,
      boolean nullHandlingEnabled) {
    AggregationFunctionType functionType = aggregationFunction.getType();
    List<ExpressionContext> inputExpressions = aggregationFunction.getInputExpressions();
    if (functionType == AggregationFunctionType.COUNT) {
      // CountAggregationFunction only reports an input expression when null handling is enabled and the argument is a
      // non-star identifier or function, which is exactly when nulls have to be excluded from the count. Everything
      // else counts every row and maps to COUNT(*).
      if (!nullHandlingEnabled || inputExpressions.size() != 1
          || inputExpressions.get(0).getType() != ExpressionContext.Type.IDENTIFIER) {
        return AggregationFunctionColumnPair.COUNT_STAR;
      }
      return AggregationFunctionColumnPair.countColumn(inputExpressions.get(0).getIdentifier());
    }
    if (inputExpressions.size() == 1) {
      ExpressionContext inputExpression = inputExpressions.get(0);
      if (inputExpression.getType() == ExpressionContext.Type.IDENTIFIER) {
        return new AggregationFunctionColumnPair(AggregationFunctionColumnPair.getStoredType(functionType),
            inputExpression.getIdentifier());
      }
    }
    return null;
  }

  /// Collects all transform expressions required for aggregation/group-by queries.
  ///
  /// NOTE: We don't need to consider order-by columns here as the ordering is only allowed for aggregation functions
  ///          or group-by expressions.
  public static Set<ExpressionContext> collectExpressionsToTransform(AggregationFunction[] aggregationFunctions,
      @Nullable List<ExpressionContext> groupByExpressions) {
    Set<ExpressionContext> expressions = new HashSet<>();
    for (AggregationFunction aggregationFunction : aggregationFunctions) {
      expressions.addAll(aggregationFunction.getInputExpressions());
    }
    if (groupByExpressions != null) {
      expressions.addAll(groupByExpressions);
    }
    return expressions;
  }

  /// Merges a serialized intermediate result into `intermediateResult` (see
  /// [AggregationFunction#mergeSerializedIntermediateResult]). A `null` serialized value does not change the result.
  @Nullable
  public static <I> I mergeSerialized(AggregationFunction<I, ?> aggregationFunction, @Nullable I intermediateResult,
      @Nullable CustomObject serialized) {
    if (serialized == null) {
      return intermediateResult;
    }
    return aggregationFunction.mergeSerializedIntermediateResult(intermediateResult, serialized);
  }

  /// Merges two intermediate results, either of which may be `null`.
  ///
  /// A `null` intermediate result means nothing was aggregated, and is thus the identity of merging, which means the
  /// same thing for every aggregation. Resolving it here keeps that out of the implementations, so
  /// [AggregationFunction#merge] only ever sees two real values. See the null contract on [AggregationFunction].
  @Nullable
  public static <I> I merge(AggregationFunction<I, ?> aggregationFunction, @Nullable I intermediateResult1,
      @Nullable I intermediateResult2) {
    if (intermediateResult1 == null) {
      return intermediateResult2;
    }
    if (intermediateResult2 == null) {
      return intermediateResult1;
    }
    return aggregationFunction.merge(intermediateResult1, intermediateResult2);
  }

  /// Merges two final results, either of which may be `null`, on the same terms as [#merge].
  @Nullable
  public static <F> F mergeFinalResult(AggregationFunction<?, F> aggregationFunction,
      @Nullable F finalResult1, @Nullable F finalResult2) {
    if (finalResult1 == null) {
      return finalResult2;
    }
    if (finalResult2 == null) {
      return finalResult1;
    }
    return aggregationFunction.mergeFinalResult(finalResult1, finalResult2);
  }

  /// Returns whether any of the functions has returned an approximate final result, see
  /// [AggregationFunction#hasApproximatedResult()].
  public static boolean hasApproximatedResult(@Nullable AggregationFunction[] aggregationFunctions) {
    if (aggregationFunctions == null) {
      return false;
    }
    for (AggregationFunction aggregationFunction : aggregationFunctions) {
      if (aggregationFunction.hasApproximatedResult()) {
        return true;
      }
    }
    return false;
  }

  /// Returns whether any of the functions has a text filter argument that calls Groovy. Such filters require
  /// `disableGroovy` to be `false` in the query config of the queried table.
  public static boolean hasGroovyInTextFilters(@Nullable AggregationFunction[] aggregationFunctions) {
    if (aggregationFunctions == null) {
      return false;
    }
    for (AggregationFunction aggregationFunction : aggregationFunctions) {
      if (aggregationFunction instanceof DistinctCountThetaSketchAggregationFunction thetaSketchFunction
          && thetaSketchFunction.hasGroovyInTextFilters()) {
        return true;
      }
    }
    return false;
  }

  /// Creates a map from expression required by the [AggregationFunction] to [BlockValSet] fetched from the
  /// [ValueBlock].
  public static Map<ExpressionContext, BlockValSet> getBlockValSetMap(AggregationFunction aggregationFunction,
      ValueBlock valueBlock) {
    //noinspection unchecked
    List<ExpressionContext> expressions = aggregationFunction.getInputExpressions();
    int numExpressions = expressions.size();
    if (numExpressions == 0) {
      return Map.of();
    }
    if (numExpressions == 1) {
      ExpressionContext expression = expressions.get(0);
      return Map.of(expression, valueBlock.getBlockValueSet(expression));
    }
    Map<ExpressionContext, BlockValSet> blockValSetMap = new HashMap<>();
    for (ExpressionContext expression : expressions) {
      blockValSetMap.put(expression, valueBlock.getBlockValueSet(expression));
    }
    return blockValSetMap;
  }

  /// (For Star-Tree) Creates a map from expression required by the [AggregationFunctionColumnPair] to
  /// [BlockValSet] fetched from the [ValueBlock].
  ///
  /// NOTE: We construct the map with original column name as the key but fetch BlockValSet with the aggregation
  ///          function pair so that the aggregation result column name is consistent with or without star-tree.
  ///
  /// For ARRAYAGG, the BlockValSet is wrapped in [StarTreePreAggregatedBlockValSet] so the function can recognize a
  /// pre-aggregated column by provenance rather than by sniffing the block's value type, which is ambiguous when the
  /// raw input type is also BYTES (e.g. distinct arrayAgg over a BYTES column). Other aggregations do not inspect the
  /// marker, so they get the unwrapped BlockValSet.
  public static Map<ExpressionContext, BlockValSet> getBlockValSetMap(
      AggregationFunctionColumnPair aggregationFunctionColumnPair, ValueBlock valueBlock) {
    // A COUNT column holds pre-aggregated counts that have to be summed rather than counted, which
    // CountAggregationFunction recognizes from the STAR identifier. This also applies to the per-column COUNT of a
    // null-aware star-tree, so the key is STAR there as well.
    String column = aggregationFunctionColumnPair.getFunctionType() == AggregationFunctionType.COUNT
        ? AggregationFunctionColumnPair.STAR
        : aggregationFunctionColumnPair.getColumn();
    ExpressionContext expression = ExpressionContext.forIdentifier(column);
    BlockValSet blockValSet = valueBlock.getBlockValueSet(aggregationFunctionColumnPair.toColumnName());
    if (aggregationFunctionColumnPair.getFunctionType() == AggregationFunctionType.ARRAYAGG) {
      blockValSet = new StarTreePreAggregatedBlockValSet(blockValSet);
    }
    return Map.of(expression, blockValSet);
  }

  /// Reads the intermediate result from the [DataTable].
  @Nullable
  public static Object getIntermediateResult(AggregationFunction aggregationFunction, DataTable dataTable,
      ColumnDataType columnDataType, int rowId, int colId) {
    switch (columnDataType.getStoredType()) {
      case INT:
        return dataTable.getInt(rowId, colId);
      case LONG:
        return dataTable.getLong(rowId, colId);
      case DOUBLE:
        return dataTable.getDouble(rowId, colId);
      case STRING:
        return dataTable.getString(rowId, colId);
      case FLOAT:
        return dataTable.getFloat(rowId, colId);
      case BIG_DECIMAL:
        return dataTable.getBigDecimal(rowId, colId);
      case BYTES:
        return dataTable.getBytes(rowId, colId);
      case OBJECT:
        CustomObject customObject = dataTable.getCustomObject(rowId, colId);
        return customObject != null ? aggregationFunction.deserializeIntermediateResult(customObject) : null;
      default:
        throw new IllegalStateException("Illegal column data type in intermediate result: " + columnDataType);
    }
  }

  /// Writes a non-OBJECT intermediate result into the [DataTableBuilder] at the given column.
  /// Counterpart of [#getIntermediateResult]. OBJECT columns are handled by the caller via
  /// [AggregationFunction#serializeIntermediateResult], since they need the aggregation function.
  public static void setIntermediateResult(DataTableBuilder dataTableBuilder, ColumnDataType columnDataType, int colId,
      Object result)
      throws IOException {
    switch (columnDataType) {
      case INT:
        dataTableBuilder.setColumn(colId, (int) result);
        break;
      case LONG:
        dataTableBuilder.setColumn(colId, (long) result);
        break;
      case FLOAT:
        dataTableBuilder.setColumn(colId, (float) result);
        break;
      case DOUBLE:
        dataTableBuilder.setColumn(colId, (double) result);
        break;
      case BIG_DECIMAL:
        dataTableBuilder.setColumn(colId, (BigDecimal) result);
        break;
      case STRING:
        dataTableBuilder.setColumn(colId, result.toString());
        break;
      case BYTES:
        dataTableBuilder.setColumn(colId, (ByteArray) result);
        break;
      default:
        throw new IllegalStateException("Illegal column data type in intermediate result: " + columnDataType);
    }
  }

  /// Reads the final result from the [DataTable]. The final result is the stored value, see
  /// [AggregationFunction#extractFinalResult].
  public static Object getFinalResult(DataTable dataTable, ColumnDataType columnDataType, int rowId, int colId) {
    switch (columnDataType.getStoredType()) {
      case INT:
        return dataTable.getInt(rowId, colId);
      case LONG:
        return dataTable.getLong(rowId, colId);
      case FLOAT:
        return dataTable.getFloat(rowId, colId);
      case DOUBLE:
        return dataTable.getDouble(rowId, colId);
      case BIG_DECIMAL:
        return dataTable.getBigDecimal(rowId, colId);
      case STRING:
        return dataTable.getString(rowId, colId);
      case BYTES:
        return dataTable.getBytes(rowId, colId);
      case INT_ARRAY:
        return dataTable.getIntArray(rowId, colId);
      case LONG_ARRAY:
        return dataTable.getLongArray(rowId, colId);
      case FLOAT_ARRAY:
        return dataTable.getFloatArray(rowId, colId);
      case DOUBLE_ARRAY:
        return dataTable.getDoubleArray(rowId, colId);
      case BIG_DECIMAL_ARRAY:
        return dataTable.getBigDecimalArray(rowId, colId);
      case STRING_ARRAY:
        return dataTable.getStringArray(rowId, colId);
      case BYTES_ARRAY:
        return dataTable.getBytesArray(rowId, colId);
      default:
        throw new IllegalStateException("Illegal column data type in final result: " + columnDataType);
    }
  }

  /// Reads the converted final result from the [DataTable]. It should be equivalent to running
  /// [#getFinalResult] and [ColumnDataType#convert].
  public static Object getConvertedFinalResult(DataTable dataTable, ColumnDataType columnDataType, int rowId,
      int colId) {
    switch (columnDataType) {
      case INT:
        return dataTable.getInt(rowId, colId);
      case LONG:
        return dataTable.getLong(rowId, colId);
      case FLOAT:
        return dataTable.getFloat(rowId, colId);
      case DOUBLE:
        return dataTable.getDouble(rowId, colId);
      case BIG_DECIMAL:
        return dataTable.getBigDecimal(rowId, colId);
      case BOOLEAN:
        return dataTable.getInt(rowId, colId) == 1;
      case TIMESTAMP:
        return new Timestamp(dataTable.getLong(rowId, colId));
      case STRING:
      case JSON:
        return dataTable.getString(rowId, colId);
      case BYTES:
        return dataTable.getBytes(rowId, colId).getBytes();
      case UUID:
        return UuidUtils.toUUID(dataTable.getBytes(rowId, colId));
      case INT_ARRAY:
        return dataTable.getIntArray(rowId, colId);
      case LONG_ARRAY:
        return dataTable.getLongArray(rowId, colId);
      case FLOAT_ARRAY:
        return dataTable.getFloatArray(rowId, colId);
      case DOUBLE_ARRAY:
        return dataTable.getDoubleArray(rowId, colId);
      case BIG_DECIMAL_ARRAY:
        return dataTable.getBigDecimalArray(rowId, colId);
      case BOOLEAN_ARRAY: {
        int[] intValues = dataTable.getIntArray(rowId, colId);
        int numValues = intValues.length;
        boolean[] booleanValues = new boolean[numValues];
        for (int i = 0; i < numValues; i++) {
          booleanValues[i] = intValues[i] == 1;
        }
        return booleanValues;
      }
      case TIMESTAMP_ARRAY: {
        long[] longValues = dataTable.getLongArray(rowId, colId);
        int numValues = longValues.length;
        Timestamp[] timestampValues = new Timestamp[numValues];
        for (int i = 0; i < numValues; i++) {
          timestampValues[i] = new Timestamp(longValues[i]);
        }
        return timestampValues;
      }
      case STRING_ARRAY:
        return dataTable.getStringArray(rowId, colId);
      case BYTES_ARRAY:
        return dataTable.getBytesArray(rowId, colId);
      default:
        throw new IllegalStateException("Illegal column data type in final result: " + columnDataType);
    }
  }

  public static class AggregationInfo {
    private final AggregationFunction[] _functions;
    private final BaseProjectOperator<?> _projectOperator;
    @Nullable
    private final AggregationFunctionColumnPair[] _starTreeFunctionColumnPairs;

    /// Creates the info for aggregations that do not read a star-tree.
    public AggregationInfo(AggregationFunction[] functions, BaseProjectOperator<?> projectOperator) {
      this(functions, projectOperator, null);
    }

    /// Creates the info for aggregations that read the star-tree the given pairs were resolved against, or for
    /// aggregations that do not read one at all when `starTreeFunctionColumnPairs` is `null`.
    public AggregationInfo(AggregationFunction[] functions, BaseProjectOperator<?> projectOperator,
        @Nullable AggregationFunctionColumnPair[] starTreeFunctionColumnPairs) {
      _functions = functions;
      _projectOperator = projectOperator;
      _starTreeFunctionColumnPairs = starTreeFunctionColumnPairs;
    }

    public AggregationFunction[] getFunctions() {
      return _functions;
    }

    public BaseProjectOperator<?> getProjectOperator() {
      return _projectOperator;
    }

    /// Returns the function-column pairs projected from the star-tree, or `null` when star-tree is not used.
    ///
    /// These are resolved against the specific star-tree the query was routed to, so the aggregation executors must
    /// use them rather than re-deriving the pairs, which cannot tell a regular star-tree from a null-aware one.
    @Nullable
    public AggregationFunctionColumnPair[] getStarTreeFunctionColumnPairs() {
      return _starTreeFunctionColumnPairs;
    }
  }

  /// Builds [AggregationInfo] for aggregations.
  public static AggregationInfo buildAggregationInfo(SegmentContext segmentContext, QueryContext queryContext,
      AggregationFunction[] aggregationFunctions, @Nullable FilterContext filter, BaseFilterOperator filterOperator,
      List<Pair<Predicate, PredicateEvaluator>> predicateEvaluators) {
    // TODO: Create a short-circuit ProjectOperator when filter result is empty
    AggregationInfo aggregationInfo =
        buildAggregationInfoWithStarTree(segmentContext, queryContext, aggregationFunctions, filter, filterOperator,
            predicateEvaluators);
    return aggregationInfo != null ? aggregationInfo
        : buildAggregationInfoWithoutStarTree(segmentContext, queryContext, aggregationFunctions, filterOperator);
  }

  /// Builds [AggregationInfo] for aggregations using star-tree index. Returns `null` if star-tree index
  /// cannot be used.
  @Nullable
  public static AggregationInfo buildAggregationInfoWithStarTree(SegmentContext segmentContext,
      QueryContext queryContext, AggregationFunction[] aggregationFunctions, @Nullable FilterContext filter,
      BaseFilterOperator filterOperator, List<Pair<Predicate, PredicateEvaluator>> predicateEvaluators) {
    /// Star-tree stores pre-aggregated values per group key and cannot expand a row across multiple grouping
    /// sets, so it cannot serve GROUP BY GROUPING SETS / ROLLUP / CUBE queries. Fall back to the regular path.
    if (queryContext.isGroupingSets()) {
      return null;
    }
    if (filterOperator.isResultEmpty()) {
      return null;
    }
    return StarTreeUtils.createStarTreeBasedAggregationInfo(segmentContext, queryContext, aggregationFunctions, filter,
        predicateEvaluators);
  }

  /// Builds [AggregationInfo] for aggregations without using star-tree index.
  public static AggregationInfo buildAggregationInfoWithoutStarTree(SegmentContext segmentContext,
      QueryContext queryContext, AggregationFunction[] aggregationFunctions, BaseFilterOperator filterOperator) {
    Set<ExpressionContext> expressionsToTransform =
        AggregationFunctionUtils.collectExpressionsToTransform(aggregationFunctions,
            queryContext.getGroupByExpressions());
    BaseProjectOperator<?> projectOperator =
        new ProjectPlanNode(segmentContext, queryContext, expressionsToTransform, DocIdSetPlanNode.MAX_DOC_PER_CALL,
            filterOperator).run();
    return new AggregationInfo(aggregationFunctions, projectOperator);
  }

  /// Builds {@link AggregationInfo} for aggregations without using star-tree index, projecting only the columns
  /// required by {@code projectionFunctions} (a subset of {@code allFunctions}). The partial metadata path passes just
  /// the scanned functions here so that columns used solely by metadata-resolved functions are excluded from the scan,
  /// while {@link AggregationInfo} still carries the full function set. For a full scan the two arrays are identical.
  public static AggregationInfo buildAggregationInfoWithoutStarTree(SegmentContext segmentContext,
      QueryContext queryContext, AggregationFunction[] allFunctions, AggregationFunction[] projectionFunctions,
      BaseFilterOperator filterOperator) {
    Set<ExpressionContext> expressionsToTransform =
        collectExpressionsToTransform(projectionFunctions, queryContext.getGroupByExpressions());
    BaseProjectOperator<?> projectOperator =
        new ProjectPlanNode(segmentContext, queryContext, expressionsToTransform, DocIdSetPlanNode.MAX_DOC_PER_CALL,
            filterOperator).run();
    return new AggregationInfo(allFunctions, projectOperator);
  }


  /// One segment's filter operators and their predicate evaluators. A rejected shared projection must reuse both
  /// on fallback, since planning a filter can itself scan an entire dictionary. Keep WHERE separate because it can
  /// include a row policy even when its SQL expression is identical to a FILTER clause.
  public static final class FilteredAggregationPlan {
    private final SegmentContext _segmentContext;
    private final QueryContext _queryContext;
    private final FilterPlanNode _mainFilterPlan;
    private final BaseFilterOperator _mainFilter;
    @Nullable
    private Map<FilterContext, PlannedFilter> _filters;

    public FilteredAggregationPlan(SegmentContext segmentContext, QueryContext queryContext) {
      _segmentContext = segmentContext;
      _queryContext = queryContext;
      _mainFilterPlan = new FilterPlanNode(segmentContext, queryContext);
      _mainFilter = _mainFilterPlan.run();
    }

    public int getNumDocs() {
      return _mainFilterPlan.getNumDocs();
    }

    public BaseFilterOperator getMainFilter() {
      return _mainFilter;
    }

    public BaseFilterOperator getFilter(FilterContext filter) {
      if (_filters == null) {
        _filters = new HashMap<>();
      }
      return _filters.computeIfAbsent(filter, this::planFilter).operator();
    }

    private PlannedFilter planFilter(FilterContext filter) {
      // Share the segment count and each text index's searchable count across WHERE and all FILTER clauses.
      FilterPlanNode node = new FilterPlanNode(_mainFilterPlan, filter);
      return new PlannedFilter(node.run(), node.getPredicateEvaluators());
    }

    private PlannedFilter getOrPlan(FilterContext filter) {
      // Independent projections already group by FILTER, so there is no need to cache a miss.
      PlannedFilter planned = _filters != null ? _filters.get(filter) : null;
      return planned != null ? planned : planFilter(filter);
    }

    private record PlannedFilter(BaseFilterOperator operator, List<Pair<Predicate, PredicateEvaluator>> evaluators) {
    }
  }

  /// Builds swim-lanes (list of {@link AggregationInfo}) for filtered aggregations.
  public static List<AggregationInfo> buildFilteredAggregationInfos(SegmentContext segmentContext,
      QueryContext queryContext) {
    return buildFilteredAggregationInfos(new FilteredAggregationPlan(segmentContext, queryContext));
  }

  /// Builds independent projections, reusing any filters already planned for this segment.
  public static List<AggregationInfo> buildFilteredAggregationInfos(FilteredAggregationPlan plan) {
    SegmentContext segmentContext = plan._segmentContext;
    QueryContext queryContext = plan._queryContext;
    assert queryContext.getAggregationFunctions() != null && queryContext.getFilteredAggregationFunctions() != null;

    BaseFilterOperator mainFilterOperator = plan.getMainFilter();
    List<Pair<Predicate, PredicateEvaluator>> mainPredicateEvaluators = plan._mainFilterPlan.getPredicateEvaluators();

    // No need to process sub-filters when main filter has empty result
    if (mainFilterOperator.isResultEmpty()) {
      AggregationFunction[] aggregationFunctions = queryContext.getAggregationFunctions();
      Set<ExpressionContext> expressions =
          collectExpressionsToTransform(aggregationFunctions, queryContext.getGroupByExpressions());
      BaseProjectOperator<?> projectOperator =
          new ProjectPlanNode(segmentContext, queryContext, expressions, DocIdSetPlanNode.MAX_DOC_PER_CALL,
              mainFilterOperator).run();
      return List.of(new AggregationInfo(aggregationFunctions, projectOperator));
    }

    // For each aggregation function, check if the aggregation function is a filtered aggregate. If so, populate the
    // corresponding filter operator.
    Map<FilterContext, FilteredAggregationContext> filteredAggregationContexts = new HashMap<>();
    List<AggregationFunction> nonFilteredFunctions = new ArrayList<>();
    FilterContext mainFilter = queryContext.getFilter();
    for (Pair<AggregationFunction, FilterContext> functionFilterPair : queryContext.getFilteredAggregationFunctions()) {
      AggregationFunction aggregationFunction = functionFilterPair.getLeft();
      FilterContext filter = functionFilterPair.getRight();
      if (filter != null) {
        filteredAggregationContexts.computeIfAbsent(filter, k -> {
          FilterContext combinedFilter;
          if (mainFilter == null) {
            combinedFilter = filter;
          } else {
            combinedFilter = FilterContext.forAnd(List.of(mainFilter, filter));
          }

          var subFilterPlan = plan.getOrPlan(filter);
          BaseFilterOperator subFilterOperator = subFilterPlan.operator();
          BaseFilterOperator combinedFilterOperator;
          if (mainFilterOperator.isResultMatchingAll() || subFilterOperator.isResultEmpty()) {
            combinedFilterOperator = subFilterOperator;
          } else if (subFilterOperator.isResultMatchingAll()) {
            combinedFilterOperator = mainFilterOperator;
          } else {
            combinedFilterOperator =
                new CombinedFilterOperator(mainFilterOperator, subFilterOperator, queryContext.getQueryOptions(),
                    queryContext.getAndRestrictionPushdown());
          }

          List<Pair<Predicate, PredicateEvaluator>> subPredicateEvaluators = subFilterPlan.evaluators();
          List<Pair<Predicate, PredicateEvaluator>> combinedPredicateEvaluators =
              new ArrayList<>(mainPredicateEvaluators.size() + subPredicateEvaluators.size());
          combinedPredicateEvaluators.addAll(mainPredicateEvaluators);
          combinedPredicateEvaluators.addAll(subPredicateEvaluators);

          return new FilteredAggregationContext(combinedFilter, combinedFilterOperator, combinedPredicateEvaluators);
        })._aggregationFunctions.add(aggregationFunction);
      } else {
        nonFilteredFunctions.add(aggregationFunction);
      }
    }

    List<AggregationInfo> aggregationInfos = new ArrayList<>();
    for (FilteredAggregationContext filteredAggregationContext : filteredAggregationContexts.values()) {
      BaseFilterOperator filterOperator = filteredAggregationContext._filterOperator;
      if (filterOperator == mainFilterOperator) {
        // This can happen when the sub filter matches all documents, and we can treat the function as non-filtered
        nonFilteredFunctions.addAll(filteredAggregationContext._aggregationFunctions);
      } else {
        AggregationFunction[] aggregationFunctions =
            filteredAggregationContext._aggregationFunctions.toArray(new AggregationFunction[0]);
        aggregationInfos.add(
            buildAggregationInfo(segmentContext, queryContext, aggregationFunctions, filteredAggregationContext._filter,
                filteredAggregationContext._filterOperator, filteredAggregationContext._predicateEvaluators));
      }
    }

    if (!nonFilteredFunctions.isEmpty() || ((queryContext.getGroupByExpressions() != null)
        && !QueryOptionsUtils.isFilteredAggregationsSkipEmptyGroups(queryContext.getQueryOptions()))) {
      // If there are no non-filtered aggregation functions for a group by query, we still add a new AggregationInfo
      // with an empty AggregationFunction array and the main query filter so that the GroupByExecutor will compute all
      // the groups (from the result of applying the main query filter) but no unnecessary additional aggregation will
      // be done since the AggregationFunction array is empty. However, if the query option to skip empty groups is
      // enabled, we don't do this in order to avoid unnecessary computation of empty groups (which can be very
      // expensive if the main filter has high selectivity).
      AggregationFunction[] aggregationFunctions = nonFilteredFunctions.toArray(new AggregationFunction[0]);
      aggregationInfos.add(
          buildAggregationInfo(segmentContext, queryContext, aggregationFunctions, mainFilter, mainFilterOperator,
              mainPredicateEvaluators));
    }

    return aggregationInfos;
  }

  private static class FilteredAggregationContext {
    final FilterContext _filter;
    final BaseFilterOperator _filterOperator;
    final List<Pair<Predicate, PredicateEvaluator>> _predicateEvaluators;
    final List<AggregationFunction> _aggregationFunctions = new ArrayList<>();

    public FilteredAggregationContext(FilterContext filter, BaseFilterOperator filterOperator,
        List<Pair<Predicate, PredicateEvaluator>> predicateEvaluators) {
      _filter = filter;
      _filterOperator = filterOperator;
      _predicateEvaluators = predicateEvaluators;
    }
  }

  public static String getResultColumnName(AggregationFunction aggregationFunction, @Nullable FilterContext filter) {
    String columnName = aggregationFunction.getResultColumnName();
    if (filter != null) {
      columnName += " FILTER(WHERE " + filter + ")";
    }
    return columnName;
  }

  /// Resolves the result of the given aggregation function from the column dictionary or metadata, without scanning the
  /// segment. This is used by the non-scan based aggregation operator and by the partial metadata-based path in
  /// {@link org.apache.pinot.core.operator.query.AggregationOperator} to resolve metadata-eligible functions.
  /// <p>
  /// {@code COUNT} is resolved directly from {@code numTotalDocs}. Every other supported function reads its result from
  /// the column dictionary or metadata and therefore requires a non-null {@code dataSource}. Callers must only invoke
  /// this method for functions that are metadata/dictionary eligible (as determined by the fitness check in
  /// {@link org.apache.pinot.core.plan.AggregationPlanNode}); unsupported function types cause an
  /// {@link IllegalStateException}.
  ///
  /// @param aggregationFunction aggregation function to resolve
  /// @param dataSource data source of the function argument; may be {@code null} only for {@code COUNT}
  /// @param numTotalDocs total number of documents in the segment, used to resolve {@code COUNT}
  /// @param explainPlanName explain-plan name used for periodic query termination checks
  /// @return the result resolved from dictionary/metadata for the function
  /// @throws IllegalStateException if the function type cannot be resolved from dictionary or metadata
  public static Object getAggregationResult(AggregationFunction aggregationFunction, @Nullable DataSource dataSource,
      int numTotalDocs, String explainPlanName) {
    AggregationFunctionType functionType = aggregationFunction.getType();
    if (functionType == AggregationFunctionType.COUNT) {
      return (long) numTotalDocs;
    }
    // Every other supported function resolves its result from the column dictionary or metadata, all of which require
    // a non-null data source.
    Objects.requireNonNull(dataSource, "DataSource is null for aggregation function: " + functionType);

    Object result;
    switch (functionType) {
      case TEXTSCORESTATS:
        result = ((TextScoreStatsAggregationFunction) aggregationFunction).getSegmentStats(dataSource);
        break;
      case MIN:
      case MINMV:
        result = getMinValueNumeric(dataSource);
        break;
      case MINLONG:
        result = getMinValueLong(dataSource);
        break;
      case MINSTRING:
        assert dataSource.getDictionary() != null;
        result = dataSource.getDictionary().getMinVal();
        break;
      case MAX:
      case MAXMV:
        result = getMaxValueNumeric(dataSource);
        break;
      case MAXLONG:
        result = getMaxValueLong(dataSource);
        break;
      case MAXSTRING:
        assert dataSource.getDictionary() != null;
        result = dataSource.getDictionary().getMaxVal();
        break;
      case MINMAXRANGE:
      case MINMAXRANGEMV:
        result = new MinMaxRangePair(getMinValueNumeric(dataSource), getMaxValueNumeric(dataSource));
        break;
      case DISTINCTCOUNT:
      case DISTINCTSUM:
      case DISTINCTAVG:
      case DISTINCTCOUNTMV:
      case DISTINCTSUMMV:
      case DISTINCTAVGMV:
        result = getDistinctValueSet(Objects.requireNonNull(dataSource.getDictionary()), explainPlanName);
        break;
      case DISTINCTCOUNTOFFHEAP:
        result = ((DistinctCountOffHeapAggregationFunction) aggregationFunction).extractAggregationResult(
            Objects.requireNonNull(dataSource.getDictionary()));
        break;
      case DISTINCTCOUNTBITMAP:
      case DISTINCTCOUNTBITMAPMV:
        result = getDistinctCountBitmapResult(dataSource, explainPlanName);
        break;
      case DISTINCTCOUNTHLL:
      case DISTINCTCOUNTHLLMV:
        result = getDistinctCountHLLResult(dataSource,
            (DistinctCountHLLAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTRAWHLL:
      case DISTINCTCOUNTRAWHLLMV:
        result = getDistinctCountHLLResult(dataSource,
            ((DistinctCountRawHLLAggregationFunction) aggregationFunction).getDistinctCountHLLAggregationFunction(),
            explainPlanName);
        break;
      case DISTINCTCOUNTHLLPLUS:
      case DISTINCTCOUNTHLLPLUSMV:
        result = getDistinctCountHLLPlusResult(dataSource,
            (DistinctCountHLLPlusAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTRAWHLLPLUS:
      case DISTINCTCOUNTRAWHLLPLUSMV:
        result = getDistinctCountHLLPlusResult(dataSource,
            ((DistinctCountRawHLLPlusAggregationFunction) aggregationFunction)
                .getDistinctCountHLLPlusAggregationFunction(), explainPlanName);
        break;
      case SEGMENTPARTITIONEDDISTINCTCOUNT:
        result = (long) Objects.requireNonNull(dataSource.getDictionary()).length();
        break;
      case DISTINCTCOUNTSMARTHLL:
        result = getDistinctCountSmartHLLResult(Objects.requireNonNull(dataSource.getDictionary()),
            (DistinctCountSmartHLLAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTSMARTHLLPLUS:
        result = getDistinctCountSmartHLLPlusResult(Objects.requireNonNull(dataSource.getDictionary()),
            (DistinctCountSmartHLLPlusAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTULL:
        result = getDistinctCountULLResult(dataSource,
            (DistinctCountULLAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTSMARTULL:
        result = getDistinctCountSmartULLResult(Objects.requireNonNull(dataSource.getDictionary()),
            (DistinctCountSmartULLAggregationFunction) aggregationFunction, explainPlanName);
        break;
      case DISTINCTCOUNTRAWULL:
        result = getDistinctCountULLResult(dataSource,
            (DistinctCountULLAggregationFunction) aggregationFunction, explainPlanName);
        break;
      default:
        throw new IllegalStateException(
            "Non-scan based aggregation operator does not support function type: " + functionType);
    }

    return result;
  }

  private static Double getMinValueNumeric(DataSource dataSource) {
    Dictionary dictionary = dataSource.getDictionary();
    if (dictionary != null) {
      return toDouble(dictionary.getMinVal());
    }
    return toDouble(dataSource.getDataSourceMetadata().getMinValue());
  }

  private static Long getMinValueLong(DataSource dataSource) {
    DataType dataType = dataSource.getDataSourceMetadata().getDataType().getStoredType();
    Preconditions.checkArgument(
        dataType == DataType.LONG || dataType == DataType.INT,
        "MINLONG aggregation function can only be applied to columns of integer types");
    Dictionary dictionary = dataSource.getDictionary();
    if (dictionary != null) {
      return ((Number) dictionary.getMinVal()).longValue();
    }
    return ((Number) dataSource.getDataSourceMetadata().getMinValue()).longValue();
  }

  private static Double getMaxValueNumeric(DataSource dataSource) {
    Dictionary dictionary = dataSource.getDictionary();
    if (dictionary != null) {
      return toDouble(dictionary.getMaxVal());
    }
    return toDouble(dataSource.getDataSourceMetadata().getMaxValue());
  }

  private static Long getMaxValueLong(DataSource dataSource) {
    DataType dataType = dataSource.getDataSourceMetadata().getDataType().getStoredType();
    Preconditions.checkArgument(
        dataType == DataType.LONG || dataType == DataType.INT,
        "MAXLONG aggregation function can only be applied to columns of integer types");
    Dictionary dictionary = dataSource.getDictionary();
    if (dictionary != null) {
      return ((Number) dictionary.getMaxVal()).longValue();
    }
    return ((Number) dataSource.getDataSourceMetadata().getMaxValue()).longValue();
  }

  /// Converts the given dictionary/metadata min/max value to a `double`, for the numeric MIN/MAX/MINMAXRANGE
  /// dictionary/metadata based resolution (see [#getMinValueNumeric] and [#getMaxValueNumeric]).
  ///
  /// @throws BadQueryRequestException if `value` is not a [Number] and cannot be parsed as one, which happens when
  /// MIN/MAX is applied to a non-numeric (e.g. STRING) column; the message points the caller to MINSTRING/MAXSTRING
  /// and the `autoRewriteAggregationType` query option instead of surfacing a raw [NumberFormatException].
  private static Double toDouble(Comparable<?> value) {
    if (value instanceof Double) {
      return (Double) value;
    } else if (value instanceof Number) {
      return ((Number) value).doubleValue();
    }
    try {
      return Double.parseDouble(value.toString());
    } catch (NumberFormatException e) {
      throw new BadQueryRequestException(
          "Cannot compute MIN/MAX on non-numeric value: \"" + value + "\". MIN/MAX only support numeric columns; "
              + "use MINSTRING/MAXSTRING for string columns, or set the query option "
              + "'autoRewriteAggregationType=true' to automatically rewrite MIN/MAX to MINSTRING/MAXSTRING on "
              + "string columns.", e);
    }
  }

  private static Set getDistinctValueSet(Dictionary dictionary, String explainPlanName) {
    int dictionarySize = dictionary.length();
    switch (dictionary.getValueType()) {
      case INT:
        IntOpenHashSet intSet = new IntOpenHashSet(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          intSet.add(dictionary.getIntValue(dictId));
        }
        return intSet;
      case LONG:
        LongOpenHashSet longSet = new LongOpenHashSet(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          longSet.add(dictionary.getLongValue(dictId));
        }
        return longSet;
      case FLOAT:
        FloatOpenHashSet floatSet = new FloatOpenHashSet(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          floatSet.add(dictionary.getFloatValue(dictId));
        }
        return floatSet;
      case DOUBLE:
        DoubleOpenHashSet doubleSet = new DoubleOpenHashSet(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          doubleSet.add(dictionary.getDoubleValue(dictId));
        }
        return doubleSet;
      case BIG_DECIMAL:
        ObjectOpenHashSet<BigDecimal> bigDecimalSet = new ObjectOpenHashSet<>(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          bigDecimalSet.add(dictionary.getBigDecimalValue(dictId));
        }
        return bigDecimalSet;
      case STRING:
        ObjectOpenHashSet<String> stringSet = new ObjectOpenHashSet<>(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          stringSet.add(dictionary.getStringValue(dictId));
        }
        return stringSet;
      case BYTES:
        ObjectOpenHashSet<ByteArray> bytesSet = new ObjectOpenHashSet<>(dictionarySize);
        for (int dictId = 0; dictId < dictionarySize; dictId++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(dictId, explainPlanName);
          bytesSet.add(new ByteArray(dictionary.getBytesValue(dictId)));
        }
        return bytesSet;
      default:
        throw new IllegalStateException();
    }
  }

  /// Resolves DISTINCTCOUNTBITMAP from the dictionary, which holds every value of the column exactly once. Reading it
  /// instead of the rows keeps the work proportional to the number of distinct values.
  private static RoaringBitmap getDistinctCountBitmapResult(DataSource dataSource, String explainPlanName) {
    Dictionary dictionary = dataSource.getDictionary();
    assert dictionary != null;
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    if (metadata.getDataType() == DataType.BYTES && metadata.isSingleValue()) {
      // Logical single-value BYTES dictionary entries are serialized RoaringBitmap objects.
      RoaringBitmapUnion union = new RoaringBitmapUnion();
      int numBitmaps = dictionary.length();
      for (int i = 0; i < numBitmaps; i++) {
        QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
        union.add(RoaringBitmapUtils.deserialize(dictionary.getBytesValue(i)));
      }
      return union.take();
    }
    // Convert the dictionary in ranges, to check for termination as often as the other dictionary loops do
    int length = dictionary.length();
    int rangeSize = QueryThreadContext.CHECK_TERMINATION_AND_SAMPLE_USAGE_RECORD_MASK + 1;
    RoaringBitmap valueBitmap = new RoaringBitmap();
    int fromDictId = 0;
    while (fromDictId < length) {
      QueryThreadContext.checkTerminationAndSampleUsage(explainPlanName);
      int toDictId = (int) Math.min((long) fromDictId + rangeSize, length);
      DistinctCountBitmapAggregationFunction.addDictionaryValues(dictionary, fromDictId, toDictId, valueBitmap);
      fromDictId = toDictId;
    }
    return valueBitmap;
  }

  private static HyperLogLog getDistinctValueHLL(Dictionary dictionary, int log2m, String explainPlanName) {
    HyperLogLog hll = new HyperLogLog(log2m);
    int length = dictionary.length();
    // HyperLogLog.offer(Object) hashes a boxed number with MurmurHash.hashLong(). Offering that hash for the primitive
    // value gives the same sketch without allocating an object per dictionary entry.
    switch (dictionary.getValueType()) {
      case INT:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.offerHashed(MurmurHash.hashLong(dictionary.getIntValue(i)));
        }
        break;
      case LONG:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.offerHashed(MurmurHash.hashLong(dictionary.getLongValue(i)));
        }
        break;
      case FLOAT:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.offerHashed(MurmurHash.hashLong(Float.floatToRawIntBits(dictionary.getFloatValue(i))));
        }
        break;
      case DOUBLE:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.offerHashed(MurmurHash.hashLong(Double.doubleToRawLongBits(dictionary.getDoubleValue(i))));
        }
        break;
      default:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.offer(dictionary.get(i));
        }
        break;
    }
    return hll;
  }

  private static UltraLogLog getDistinctValueULL(Dictionary dictionary, int p, String explainPlanName) {
    UltraLogLog ull = UltraLogLog.create(p);
    int length = dictionary.length();
    // UltraLogLogUtils.hashObject() boxes the value and the hash. Hashing the primitive value gives the same sketch
    // without allocating objects per dictionary entry.
    switch (dictionary.getValueType()) {
      case INT:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          ull.add(UltraLogLogUtils.hashInt(dictionary.getIntValue(i)));
        }
        break;
      case LONG:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          ull.add(UltraLogLogUtils.hashLong(dictionary.getLongValue(i)));
        }
        break;
      case FLOAT:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          ull.add(UltraLogLogUtils.hashFloat(dictionary.getFloatValue(i)));
        }
        break;
      case DOUBLE:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          ull.add(UltraLogLogUtils.hashDouble(dictionary.getDoubleValue(i)));
        }
        break;
      default:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          UltraLogLogUtils.hashObject(dictionary.get(i)).ifPresent(ull::add);
        }
        break;
    }
    return ull;
  }

  private static HyperLogLogPlus getDistinctValueHLLPlus(Dictionary dictionary, int p, int sp, String explainPlanName) {
    HyperLogLogPlus hllPlus = new HyperLogLogPlus(p, sp);
    int length = dictionary.length();
    // HyperLogLogPlus.offer(Object) hashes a boxed number through the bytes of its toString(). Hashing the digits of
    // the primitive value gives the same sketch without allocating objects per dictionary entry. FLOAT and DOUBLE keep
    // the boxed path because their string form is not simple to reproduce.
    switch (dictionary.getValueType()) {
      case INT: {
        byte[] buffer = new byte[HyperLogLogPlusUtils.HASH_BUFFER_SIZE];
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hllPlus.offerHashed(HyperLogLogPlusUtils.hashLong(dictionary.getIntValue(i), buffer));
        }
        break;
      }
      case LONG: {
        byte[] buffer = new byte[HyperLogLogPlusUtils.HASH_BUFFER_SIZE];
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hllPlus.offerHashed(HyperLogLogPlusUtils.hashLong(dictionary.getLongValue(i), buffer));
        }
        break;
      }
      default:
        for (int i = 0; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hllPlus.offer(dictionary.get(i));
        }
        break;
    }
    return hllPlus;
  }

  private static HyperLogLog getDistinctCountHLLResult(DataSource dataSource,
      DistinctCountHLLAggregationFunction function, String explainPlanName) {
    Dictionary dictionary = dataSource.getDictionary();
    assert dictionary != null;
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    if (metadata.getDataType() == DataType.BYTES) {
      // Logical BYTES dictionary entries are serialized HyperLogLog objects.
      try {
        QueryThreadContext.checkTerminationAndSampleUsage(explainPlanName);
        HyperLogLog hll = ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(dictionary.getBytesValue(0));
        int length = dictionary.length();
        for (int i = 1; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hll.addAll(ObjectSerDeUtils.HYPER_LOG_LOG_SER_DE.deserialize(dictionary.getBytesValue(i)));
        }
        return hll;
      } catch (Exception e) {
        throw new RuntimeException("Caught exception while merging HyperLogLogs", e);
      }
    } else {
      return getDistinctValueHLL(dictionary, function.getLog2m(), explainPlanName);
    }
  }

  private static HyperLogLogPlus getDistinctCountHLLPlusResult(DataSource dataSource,
      DistinctCountHLLPlusAggregationFunction function, String explainPlanName) {
    Dictionary dictionary = dataSource.getDictionary();
    assert dictionary != null;
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    if (metadata.getDataType() == DataType.BYTES) {
      // Logical BYTES dictionary entries are serialized HyperLogLogPlus objects.
      try {
        QueryThreadContext.checkTerminationAndSampleUsage(explainPlanName);
        HyperLogLogPlus hllplus = ObjectSerDeUtils.HYPER_LOG_LOG_PLUS_SER_DE.deserialize(dictionary.getBytesValue(0));
        int length = dictionary.length();
        for (int i = 1; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          hllplus.addAll(ObjectSerDeUtils.HYPER_LOG_LOG_PLUS_SER_DE.deserialize(dictionary.getBytesValue(i)));
        }
        return hllplus;
      } catch (Exception e) {
        throw new RuntimeException("Caught exception while merging HyperLogLogPluses", e);
      }
    } else {
      return getDistinctValueHLLPlus(dictionary, function.getP(), function.getSp(), explainPlanName);
    }
  }

  private static Object getDistinctCountSmartHLLResult(Dictionary dictionary,
      DistinctCountSmartHLLAggregationFunction function, String explainPlanName) {
    if (dictionary.length() > function.getThreshold()) {
      // Store values into a HLL when the dictionary size exceeds the conversion threshold
      return getDistinctValueHLL(dictionary, function.getLog2m(), explainPlanName);
    } else {
      return getDistinctValueSet(dictionary, explainPlanName);
    }
  }

  private static Object getDistinctCountSmartHLLPlusResult(Dictionary dictionary,
      DistinctCountSmartHLLPlusAggregationFunction function, String explainPlanName) {
    if (dictionary.length() > function.getThreshold()) {
      // Store values into a HLLPlus when the dictionary size exceeds the conversion threshold
      return getDistinctValueHLLPlus(dictionary, function.getP(), function.getSp(), explainPlanName);
    } else {
      return getDistinctValueSet(dictionary, explainPlanName);
    }
  }

  private static UltraLogLog getDistinctCountULLResult(DataSource dataSource,
      DistinctCountULLAggregationFunction function, String explainPlanName) {
    Dictionary dictionary = dataSource.getDictionary();
    assert dictionary != null;
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    if (metadata.getDataType() == DataType.BYTES) {
      // Logical BYTES dictionary entries are serialized UltraLogLog objects.
      try {
        QueryThreadContext.checkTerminationAndSampleUsage(explainPlanName);
        UltraLogLog ull = ObjectSerDeUtils.ULTRA_LOG_LOG_SER_DE.deserialize(dictionary.getBytesValue(0));
        int length = dictionary.length();
        for (int i = 1; i < length; i++) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(i, explainPlanName);
          ull.add(ObjectSerDeUtils.ULTRA_LOG_LOG_SER_DE.deserialize(dictionary.getBytesValue(i)));
        }
        return ull;
      } catch (Exception e) {
        throw new RuntimeException("Caught exception while merging UltraLogLogs", e);
      }
    } else {
      return getDistinctValueULL(dictionary, function.getP(), explainPlanName);
    }
  }

  private static Object getDistinctCountSmartULLResult(Dictionary dictionary,
      DistinctCountSmartULLAggregationFunction function, String explainPlanName) {
    if (dictionary.length() > function.getThreshold()) {
      return getDistinctValueULL(dictionary, function.getP(), explainPlanName);
    } else {
      return getDistinctValueSet(dictionary, explainPlanName);
    }
  }
}
