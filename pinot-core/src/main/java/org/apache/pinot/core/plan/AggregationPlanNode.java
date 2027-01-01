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
import java.util.EnumSet;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.FilterOperatorUtils;
import org.apache.pinot.core.operator.query.AggregationOperator;
import org.apache.pinot.core.operator.query.EmptyAggregationOperator;
import org.apache.pinot.core.operator.query.FastFilteredCountOperator;
import org.apache.pinot.core.operator.query.FilteredAggregationOperator;
import org.apache.pinot.core.operator.query.NonScanBasedAggregationOperator;
import org.apache.pinot.core.operator.transform.function.ItemTransformFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils.AggregationInfo;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.OpenStructDataSource;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;

import static org.apache.pinot.segment.spi.AggregationFunctionType.*;


/// The `AggregationPlanNode` class provides the execution plan for aggregation only query on a single
/// segment.
@SuppressWarnings("rawtypes")
public class AggregationPlanNode implements PlanNode {
  private static final EnumSet<AggregationFunctionType> DICTIONARY_BASED_FUNCTIONS =
      EnumSet.of(MIN, MINMV, MINLONG, MINSTRING, MAX, MAXMV, MAXLONG, MAXSTRING, MINMAXRANGE, MINMAXRANGEMV,
          DISTINCTCOUNT, DISTINCTCOUNTMV, DISTINCTSUM, DISTINCTSUMMV, DISTINCTAVG, DISTINCTAVGMV, DISTINCTCOUNTOFFHEAP,
          DISTINCTCOUNTBITMAP, DISTINCTCOUNTBITMAPMV, DISTINCTCOUNTHLL, DISTINCTCOUNTHLLMV, DISTINCTCOUNTRAWHLL,
          DISTINCTCOUNTRAWHLLMV, DISTINCTCOUNTHLLPLUS, DISTINCTCOUNTHLLPLUSMV, DISTINCTCOUNTRAWHLLPLUS,
          DISTINCTCOUNTRAWHLLPLUSMV, DISTINCTCOUNTULL, DISTINCTCOUNTRAWULL, SEGMENTPARTITIONEDDISTINCTCOUNT,
          DISTINCTCOUNTSMARTHLL, DISTINCTCOUNTSMARTHLLPLUS, DISTINCTCOUNTSMARTULL);

  // DISTINCTCOUNT excluded because consuming segment metadata contains unknown cardinality when there is no dictionary
  // MINSTRING / MAXSTRING excluded because of string column metadata issues (see discussion in
  // https://github.com/apache/pinot/pull/16983)
  private static final EnumSet<AggregationFunctionType> METADATA_BASED_FUNCTIONS =
      EnumSet.of(COUNT, MIN, MINMV, MINLONG, MAX, MAXMV, MAXLONG, MINMAXRANGE, MINMAXRANGEMV);

  // MIN/MAX/MINMAXRANGE derive their result numerically from the column min/max, so they can only be resolved from
  // metadata/dictionary for numeric columns. Non-numeric columns (e.g. BYTES) store min/max as raw values that cannot
  // be parsed as numbers.
  private static final EnumSet<AggregationFunctionType> NUMERIC_METADATA_FUNCTIONS =
      EnumSet.of(MIN, MINMV, MINLONG, MAX, MAXMV, MAXLONG, MINMAXRANGE, MINMAXRANGEMV);

  private final IndexSegment _indexSegment;
  private final SegmentContext _segmentContext;
  private final QueryContext _queryContext;
  private final AggregationFunction[] _aggregationFunctions;

  public AggregationPlanNode(SegmentContext segmentContext, QueryContext queryContext) {
    this(segmentContext, queryContext, queryContext.getAggregationFunctions());
  }

  public AggregationPlanNode(SegmentContext segmentContext, QueryContext queryContext,
      AggregationFunction[] aggregationFunctions) {
    _indexSegment = segmentContext.getIndexSegment();
    _segmentContext = segmentContext;
    _queryContext = queryContext;
    _aggregationFunctions = aggregationFunctions;
  }

  /// Returns `true` if the given function may be answered from a column's dictionary or metadata, without scanning the
  /// segment, once the filter matches all documents. Every function this node answers that way passes this check, so
  /// `false` means the function is never answered from the dictionary or metadata. `true` does not promise it: that
  /// also depends on the column and the query (e.g. the column type, or null handling).
  ///
  /// `TEXT_SCORE_STATS` returns `false`. It skips the scan too, but reads the text index and ignores the filter.
  public static boolean isDictionaryOrMetadataBased(AggregationFunctionType functionType) {
    return DICTIONARY_BASED_FUNCTIONS.contains(functionType) || METADATA_BASED_FUNCTIONS.contains(functionType);
  }

  @Override
  public Operator<AggregationResultsBlock> run() {
    assert _aggregationFunctions != null;

    if (_queryContext.getLimit() == 0) {
      return new EmptyAggregationOperator(_queryContext, _indexSegment.getSegmentMetadata().getTotalDocs());
    }

    Operator<AggregationResultsBlock> textScoreStatsOperator = buildTextScoreStatsOperator();
    if (textScoreStatsOperator != null) {
      return textScoreStatsOperator;
    }

    return _queryContext.hasFilteredAggregations() ? buildFilteredAggOperator() : buildNonFilteredAggOperator();
  }

  /// `TEXT_SCORE_STATS` reads corpus statistics straight from the text index, without scanning documents. The
  /// statistics describe the whole segment (the filter is not applied, like Elasticsearch's DFS phase), so the query is
  /// answered by the non-scan operator. That includes filters Pinot adds itself, such as the hybrid-table time
  /// boundary and upsert valid-doc filtering (see `TextScoreStatsAggregationFunction`). Returns `null` when the query
  /// has no `TEXT_SCORE_STATS`.
  ///
  /// @throws IllegalArgumentException if `TEXT_SCORE_STATS` is mixed with other aggregation functions
  @Nullable
  private Operator<AggregationResultsBlock> buildTextScoreStatsOperator() {
    AggregationFunction[] aggregationFunctions = _aggregationFunctions;
    assert aggregationFunctions != null;
    int numTextScoreStats = 0;
    for (AggregationFunction<?, ?> aggregationFunction : aggregationFunctions) {
      if (aggregationFunction.getType() == TEXTSCORESTATS) {
        numTextScoreStats++;
      }
    }
    if (numTextScoreStats == 0) {
      return null;
    }
    Preconditions.checkArgument(numTextScoreStats == aggregationFunctions.length,
        "TEXT_SCORE_STATS cannot be combined with other aggregation functions");
    // Corpus statistics include every indexed document. They cannot be restricted to rows visible to this caller.
    Preconditions.checkArgument(!_queryContext.hasRowFilter(),
        "TEXT_SCORE_STATS is not supported when row-level security filters apply");
    // The statistics describe the whole segment, so a FILTER clause would be silently ignored
    Preconditions.checkArgument(!_queryContext.hasFilteredAggregations(),
        "TEXT_SCORE_STATS does not support a FILTER clause");
    DataSource[] dataSources = new DataSource[aggregationFunctions.length];
    for (int i = 0; i < aggregationFunctions.length; i++) {
      dataSources[i] = getDataSourceForAggregationFunction(aggregationFunctions[i]);
    }
    return new NonScanBasedAggregationOperator(_queryContext, aggregationFunctions, dataSources,
        _indexSegment.getSegmentMetadata().getTotalDocs());
  }

  /// Build the operator to be used for filtered aggregations
  private FilteredAggregationOperator buildFilteredAggOperator() {
    return new FilteredAggregationOperator(_queryContext, _aggregationFunctions,
        AggregationFunctionUtils.buildFilteredAggregationInfos(_segmentContext, _queryContext, _aggregationFunctions),
        _indexSegment.getSegmentMetadata().getTotalDocs());
  }

  /// Processing workhorse for non filtered aggregates. Note that this code path is invoked only
  /// if the query has no filtered aggregates at all. If a query has mixed aggregates, filtered
  /// aggregates code will be invoked
  public Operator<AggregationResultsBlock> buildNonFilteredAggOperator() {
    AggregationFunction[] aggregationFunctions = _aggregationFunctions;
    assert aggregationFunctions != null;

    int numTotalDocs = _indexSegment.getSegmentMetadata().getTotalDocs();
    FilterPlanNode filterPlanNode = new FilterPlanNode(_segmentContext, _queryContext);
    BaseFilterOperator filterOperator = filterPlanNode.run();

    // Priority 1: Check if star-tree based aggregation is feasible
    AggregationInfo aggregationInfo = AggregationFunctionUtils.buildAggregationInfoWithStarTree(_segmentContext,
        _queryContext, aggregationFunctions, _queryContext.getFilter(), filterOperator,
        filterPlanNode.getPredicateEvaluators());
    if (aggregationInfo != null) {
      return new AggregationOperator(_queryContext, aggregationInfo, numTotalDocs);
    }

    boolean hasNullValues =
        _queryContext.isNullHandlingEnabled() && hasNullValues(aggregationFunctions, filterPlanNode.getNumDocs());
    if (!hasNullValues) {
      // when the filter matches all documents, resolve as many functions as possible from the column
      // dictionary/metadata without scanning the segment. Eligibility is evaluated once per function here
      // and reused for both the fully non-scan path (all functions resolvable) and
      // the partial path (some functions resolvable).
      if (filterOperator.isResultMatchingAll()) {
        // Resolve COUNT from the filter instead of `numTotalDocs`, so that it covers the same documents as the scanned
        // functions: on a consuming segment, more documents can be indexed before the filter is planned.
        int numMatchingDocs = filterOperator.getNumMatchingDocs();
        boolean canUseColumnMetadata = filterPlanNode.canUseColumnMetadata(filterOperator);
        boolean[] nonScanResolvable = new boolean[aggregationFunctions.length];
        DataSource[] dataSources = new DataSource[aggregationFunctions.length];
        int numResolved = 0;
        for (int i = 0; i < aggregationFunctions.length; i++) {
          DataSource dataSource = getDataSourceForAggregationFunction(aggregationFunctions[i]);
          if (isFitForNonScanBasedPlan(aggregationFunctions[i], dataSource, canUseColumnMetadata)) {
            nonScanResolvable[i] = true;
            dataSources[i] = dataSource;
            numResolved++;
          }
        }

        if (numResolved == aggregationFunctions.length) {
          // Priority 2: all functions can be resolved from dictionary/metadata -> fully non-scan based execution
          return new NonScanBasedAggregationOperator(_queryContext, aggregationFunctions, dataSources,
              numMatchingDocs);
        }
        if (numResolved > 0) {
          // Some functions are resolved from dictionary/metadata; the rest are scanned by the AggregationOperator.
          // Project only the scanned functions' columns so a column that is resolved by metadata is not counted as
          // scanned (keeps it out of numEntriesScannedPostFilter).
          AggregationFunction[] scannedFunctions = new AggregationFunction[aggregationFunctions.length - numResolved];
          for (int i = 0, j = 0; i < aggregationFunctions.length; i++) {
            if (!nonScanResolvable[i]) {
              scannedFunctions[j++] = aggregationFunctions[i];
            }
          }
          aggregationInfo = AggregationFunctionUtils.buildAggregationInfoWithoutStarTree(_segmentContext, _queryContext,
              aggregationFunctions, scannedFunctions, filterOperator);
          return new AggregationOperator(_queryContext, aggregationInfo, numMatchingDocs, nonScanResolvable,
              dataSources);
        }
      }

      // Priority 3: Check if fast filtered count can be used
      if (canOptimizeFilteredCount(filterOperator, aggregationFunctions)) {
        return new FastFilteredCountOperator(_queryContext, filterOperator, _indexSegment.getSegmentMetadata());
      }
    }

    // Default:
    aggregationInfo = AggregationFunctionUtils.buildAggregationInfoWithoutStarTree(_segmentContext, _queryContext,
        aggregationFunctions, filterOperator);
    return new AggregationOperator(_queryContext, aggregationInfo, numTotalDocs);
  }

  /// Returns `true` if any of the aggregation functions have null values, `false` otherwise. `numDocs` is the number of
  /// documents the filter covers.
  ///
  /// The current implementation is pessimistic and returns `true` if any of the arguments to the aggregation
  /// functions is of function type. This is because we do not have a way to determine if the function will return null
  /// values without actually evaluating it.
  private boolean hasNullValues(AggregationFunction[] aggregationFunctions, int numDocs) {
    for (AggregationFunction<?, ?> aggregationFunction : aggregationFunctions) {
      AggregationFunctionType functionType = aggregationFunction.getType();
      for (ExpressionContext argument : aggregationFunction.getInputExpressions()) {
        switch (argument.getType()) {
          case IDENTIFIER:
            DataSource dataSource = _indexSegment.getDataSource(argument.getIdentifier(), _queryContext.getSchema());
            if (hasNulls(functionType, dataSource, numDocs)) {
              return true;
            }
            break;
          case LITERAL:
            if (argument.getLiteral().isNull()) {
              return true;
            }
            break;
          case FUNCTION:
            DataSource resolvedDs = resolveDataSource(argument);
            // The scalar fingerprint preserves nulls. Check its source only for nullability, never for dictionary
            // resolution of the scalar result. A raw sibling must not force dictionary-only columns to scan.
            if (resolvedDs == null && functionType == DISTINCTCOUNT) {
              for (QueryContext.FingerprintedDistinctCount candidate : _queryContext.getFingerprintedDistinctCounts()) {
                if (_queryContext.getAggregationFunctions()[candidate.index()] == aggregationFunction) {
                  resolvedDs = resolveDataSource(candidate.column());
                  break;
                }
              }
            }
            if (resolvedDs == null) {
              return true;
            }
            if (hasNulls(functionType, resolvedDs, numDocs)) {
              return true;
            }
            break;
          default:
            return true;
        }
      }
    }
    return false;
  }

  /// Returns whether the column an aggregation function reads can hold a null value. `COUNT` is resolved from the
  /// number of documents alone, so its column holds nulls only when one of the first `numDocs` documents is null. The
  /// other functions can be resolved from the column dictionary and min/max, which [FilterOperatorUtils#hasNulls]
  /// answers for.
  private boolean hasNulls(AggregationFunctionType functionType, DataSource dataSource, int numDocs) {
    return functionType == COUNT
        ? FilterOperatorUtils.getNullBitmap(dataSource, numDocs) != null
        : FilterOperatorUtils.hasNulls(_indexSegment, dataSource);
  }

  /// Returns `true` if the given aggregation function can be resolved from the column dictionary or metadata (without
  /// scanning the segment), `false` otherwise. `COUNT` is always eligible, since it only needs the number of documents.
  /// Functions whose result is derived numerically from the column min/max (e.g. MIN, MAX, MINMAXRANGE) are only
  /// eligible for numeric columns, since non-numeric columns (e.g. BYTES) store min/max as raw values that cannot be
  /// parsed as numbers.
  ///
  /// @param aggregationFunction aggregation function to test
  /// @param dataSource the function argument's data source (see [#getDataSourceForAggregationFunction])
  /// @param canUseColumnMetadata whether the filter allows the column dictionary and metadata to be used (see
  ///                             [FilterPlanNode#canUseColumnMetadata])
  private boolean isFitForNonScanBasedPlan(AggregationFunction<?, ?> aggregationFunction,
      @Nullable DataSource dataSource, boolean canUseColumnMetadata) {
    AggregationFunctionType functionType = aggregationFunction.getType();
    // Callers outside this class rely on this check covering every function answered below
    if (!isDictionaryOrMetadataBased(functionType)) {
      return false;
    }

    if (functionType == COUNT) {
      return true;
    }

    if (!canUseColumnMetadata) {
      return false;
    }

    if (dataSource == null) {
      // Aggregation function does not have a single identifier argument (e.g. SUM(1)),
      // so it cannot be resolved from metadata
      return false;
    }

    // MIN/MAX/MINMAXRANGE derive their result numerically from the column min/max, which is only valid for numeric
    // columns. Non-numeric columns (e.g. BYTES) store min/max as raw values that cannot be parsed as numbers.
    if (NUMERIC_METADATA_FUNCTIONS.contains(functionType)
        && !dataSource.getDataSourceMetadata().getDataType().getStoredType().isNumeric()) {
      return false;
    }

    // The dictionary/metadata resolver supports MINLONG/MAXLONG only on INT/LONG columns (it throws for e.g. DOUBLE)
    // and MINSTRING/MAXSTRING only on STRING columns (it would return the raw dictionary value for e.g. INT). Leave
    // other types to the scan, which converts numeric input for MINLONG/MAXLONG and rejects it for MINSTRING/MAXSTRING.
    DataType storedType = dataSource.getDataSourceMetadata().getDataType().getStoredType();
    if ((functionType == MINLONG || functionType == MAXLONG) && storedType != DataType.INT
        && storedType != DataType.LONG) {
      return false;
    }
    if ((functionType == MINSTRING || functionType == MAXSTRING) && storedType != DataType.STRING) {
      return false;
    }

    if (dataSource.getDictionary() != null && DICTIONARY_BASED_FUNCTIONS.contains(functionType)) {
      return true;
    }

    return METADATA_BASED_FUNCTIONS.contains(functionType)
        && dataSource.getDataSourceMetadata().getMaxValue() != null
        && dataSource.getDataSourceMetadata().getMinValue() != null;
  }

  private static boolean canOptimizeFilteredCount(BaseFilterOperator filterOperator,
      AggregationFunction[] aggregationFunctions) {
    return (aggregationFunctions.length == 1 && aggregationFunctions[0].getType() == COUNT)
        && filterOperator.canOptimizeCount();
  }

  /// Returns the data source for the given aggregation function's argument, or {@code null} if the function has no
  /// argument (e.g. {@code COUNT(*)}) or its argument cannot be resolved to a single column-like data source (e.g.
  /// {@code COUNT(1)} or an arbitrary transform expression), in which case it cannot be resolved from
  /// dictionary/metadata. An `item(mapColumn, 'key')` argument resolves to the per-key data source when the column
  /// materializes that key.
  ///
  /// @param aggregationFunction aggregation function whose argument data source is resolved
  /// @return the argument's data source, or {@code null} if it cannot be resolved
  @Nullable
  private DataSource getDataSourceForAggregationFunction(AggregationFunction<?, ?> aggregationFunction) {
    List<ExpressionContext> inputExpressions = aggregationFunction.getInputExpressions();
    if (!inputExpressions.isEmpty()) {
      return resolveDataSource(inputExpressions.get(0));
    }

    return null;
  }

  @Nullable
  private DataSource resolveDataSource(ExpressionContext expression) {
    return resolveDataSource(expression, _indexSegment, _queryContext.getSchema());
  }

  @Nullable
  static DataSource resolveDataSource(ExpressionContext expression, IndexSegment segment,
      @Nullable Schema schema) {
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      return segment.getDataSource(expression.getIdentifier(), schema);
    }
    if (expression.getType() == ExpressionContext.Type.FUNCTION) {
      return tryResolveKeyedDataSource(expression, segment, schema);
    }
    return null;
  }

  @Nullable
  static DataSource tryResolveKeyedDataSource(ExpressionContext expression, IndexSegment segment,
      @Nullable Schema schema) {
    FunctionContext function = expression.getFunction();
    if (function == null
        || !ItemTransformFunction.FUNCTION_NAME.equals(function.getFunctionName())) {
      return null;
    }
    List<ExpressionContext> args = function.getArguments();
    if (args.size() != 2
        || args.get(0).getType() != ExpressionContext.Type.IDENTIFIER
        || args.get(1).getType() != ExpressionContext.Type.LITERAL) {
      return null;
    }
    String columnName = args.get(0).getIdentifier();
    String key = args.get(1).getLiteral().getStringValue();
    DataSource columnDs = segment.getDataSource(columnName, schema);
    if (columnDs instanceof OpenStructDataSource) {
      OpenStructDataSource osDs = (OpenStructDataSource) columnDs;
      if (!osDs.isMaterialized(key)) {
        return null;
      }
      // A consuming key column's dictionary can contain a phantom entry (the reserved default,
      // never observed in any doc); dictionary-based aggregation over it would diverge from the
      // sealed segment. The segment layer owns that invariant — force the scan path when the
      // dictionary is not exact.
      return osDs.isKeyDictionaryExact(key) ? osDs.getDataSource(key) : null;
    }
    return null;
  }
}
