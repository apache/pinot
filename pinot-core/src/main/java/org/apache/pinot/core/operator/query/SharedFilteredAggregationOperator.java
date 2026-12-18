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
package org.apache.pinot.core.operator.query;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.function.FunctionRegistry.ArgumentCountBasedScalarFunction;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.core.common.BlockDocIdIterator;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.dociditerators.SortedDocIdIterator;
import org.apache.pinot.core.operator.docvalsets.TransformBlockValSet;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.operator.transform.function.BaseTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.ProjectPlanNode;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils.FilteredAggregationPlan;
import org.apache.pinot.core.query.aggregation.function.DistinctCountAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinAggregationFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.apache.pinot.spi.utils.Pairs.IntPair;


/// Projects one single-valued LONG expression once per block for a mixture of filtered and unfiltered aggregates.
/// The unfiltered aggregate already needs every row selected by WHERE. Each FILTER independently selects a subset
/// of those rows, so overlap is preserved and no additional rows are evaluated. State belongs to one segment worker.
@SuppressWarnings("rawtypes")
public final class SharedFilteredAggregationOperator extends BaseOperator<AggregationResultsBlock> {
  private final QueryContext _queryContext;
  private final ExpressionContext _expression;
  private final BaseProjectOperator<?> _project;
  private final List<Group> _groups;
  private final int _totalDocs;
  private long _numDocsScanned;

  private SharedFilteredAggregationOperator(QueryContext queryContext, ExpressionContext expression,
      BaseProjectOperator<?> project, List<Group> groups, int totalDocs) {
    _queryContext = queryContext;
    _expression = expression;
    _project = project;
    _groups = groups;
    _totalDocs = totalDocs;
  }

  /// Returns null for shapes that need independent projections, including star-trees and nullable values.
  @Nullable
  public static SharedFilteredAggregationOperator tryCreate(SegmentContext segmentContext, QueryContext queryContext,
      FilteredAggregationPlan plan) {
    List<Pair<AggregationFunction, FilterContext>> aggregates = queryContext.getFilteredAggregationFunctions();
    if (queryContext.isNullHandlingEnabled() || aggregates == null || aggregates.size() < 2) {
      return null;
    }
    ExpressionContext expression = null;
    for (int i = 0; i < aggregates.size(); i++) {
      AggregationFunction<?, ?> function = aggregates.get(i).getLeft();
      if (function.getClass() != DistinctCountAggregationFunction.class
          && function.getClass() != MinAggregationFunction.class) {
        return null;
      }
      ExpressionContext input = function.getInputExpressions().getFirst();
      if (expression != null && !expression.equals(input)) {
        return null;
      }
      expression = input;
    }

    // Group only eligible functions and bound the number of cursors kept live.
    Map<FilterContext, List<Integer>> byFilter = new LinkedHashMap<>();
    for (int i = 0; i < aggregates.size(); i++) {
      byFilter.computeIfAbsent(aggregates.get(i).getRight(), key -> new ArrayList<>()).add(i);
    }
    IndexSegment segment = segmentContext.getIndexSegment();
    if (!byFilter.containsKey(null) || byFilter.size() < 2 || byFilter.size() > 3
        || !isSharedLong(expression, segment, queryContext)
        || (segment.getStarTrees() != null && !queryContext.isStarTreeDisabledByQueryOption())) {
      return null;
    }
    BaseFilterOperator main = plan.getFilter(null);
    if (main.isResultEmpty() || (!main.isResultMatchingAll() && !main.canProduceBitmaps())) {
      return null;
    }
    List<Group> groups = new ArrayList<>(byFilter.size());
    for (var entry : byFilter.entrySet()) {
      BaseFilterOperator filter = null;
      if (entry.getKey() != null) {
        filter = plan.getFilter(entry.getKey());
        if (!filter.canProduceBitmaps() && !filter.isResultEmpty() && !filter.isResultMatchingAll()) {
          return null;
        }
      }
      groups.add(new Group(filter, entry.getValue().stream().mapToInt(Integer::intValue).toArray()));
    }
    BaseProjectOperator<?> project = new ProjectPlanNode(segmentContext, queryContext, Set.of(expression),
        DocIdSetPlanNode.MAX_DOC_PER_CALL, main).run();
    return new SharedFilteredAggregationOperator(queryContext, expression, project, groups,
        segment.getSegmentMetadata().getTotalDocs());
  }

  private static boolean isSharedLong(ExpressionContext expression, IndexSegment segment, QueryContext queryContext) {
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      DataSource source = segment.getDataSource(expression.getIdentifier(), queryContext.getSchema());
      return source != null && source.getDataSourceMetadata().isSingleValue()
          && source.getDataSourceMetadata().getDataType() == DataType.LONG
          && source.getDictionary() == null;
    }
    return expression.getType() == ExpressionContext.Type.FUNCTION && isImmutableScalar(expression, true);
  }

  /// Match the factory's resolution order. Never infer purity from a name if a transform shadows the scalar or a
  /// type-specific overload could be selected.
  private static boolean isImmutableScalar(ExpressionContext expression, boolean root) {
    if (expression.getType() != ExpressionContext.Type.FUNCTION) {
      return true;
    }
    FunctionContext function = expression.getFunction();
    String name = TransformFunctionFactory.canonicalize(function.getFunctionName());
    if (TransformFunctionFactory.getAllFunctions().containsKey(name)
        || !(FunctionRegistry.getFunctions().get(name) instanceof ArgumentCountBasedScalarFunction f)) {
      return false;
    }
    FunctionInfo info = f.getFunctionInfo(function.getArguments().size());
    if (info == null || info.getVolatility() != FunctionVolatility.IMMUTABLE
        || (root && info.getMethod().getReturnType() != long.class)) {
      return false;
    }
    for (ExpressionContext argument : function.getArguments()) {
      if (!isImmutableScalar(argument, false)) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected AggregationResultsBlock getNextBlock() {
    AggregationFunction[] functions = _queryContext.getAggregationFunctions();
    AggregationResultHolder[] holders = new AggregationResultHolder[functions.length];
    for (int i = 0; i < functions.length; i++) {
      holders[i] = functions[i].createAggregationResultHolder();
    }
    // Like CombinedFilterOperator, skip FILTER lookups entirely if WHERE produces no documents.
    ValueBlock block = _project.nextBlock();
    if (block != null) {
      FilterCursor[] cursors = new FilterCursor[_groups.size()];
      try {
        for (int i = 0; i < cursors.length; i++) {
          BaseFilterOperator filter = _groups.get(i).filter();
          if (filter != null && !filter.isResultMatchingAll()) {
            // nextBlock checks cancellation between lookups. Its iterator also enforces the document limit captured
            // by TEXT_MATCH during planning, even when the reader has refreshed since then.
            cursors[i] = new FilterCursor(filter.nextBlock().getBlockDocIdSet().iterator());
          }
        }
        aggregate(block, cursors, functions, holders);
      } finally {
        for (FilterCursor cursor : cursors) {
          if (cursor != null) {
            cursor._iterator.close();
          }
        }
      }
    }
    Object[] result = new Object[functions.length];
    for (int i = 0; i < functions.length; i++) {
      result[i] = functions[i].extractAggregationResult(holders[i]);
    }
    return new AggregationResultsBlock(functions, Arrays.asList(result), _queryContext);
  }

  private void aggregate(ValueBlock block, FilterCursor[] cursors, AggregationFunction<?, ?>[] functions,
      AggregationResultHolder[] holders) {
    ProjectedLongValues selected = new ProjectedLongValues();
    QueryScanCostContext scanCost = getScanCostContext();
    do {
      int length = block.getNumDocs();
      _numDocsScanned += length;
      if (scanCost != null) {
        scanCost.addDocsScanned(length);
        scanCost.addEntriesScannedPostFilter((long) length * _project.getNumColumnsProjected());
      }
      long[] values = block.getBlockValueSet(_expression).getLongValuesSV();
      Map<ExpressionContext, BlockValSet> input = Map.of(_expression, new TransformBlockValSet(block, selected));
      for (int i = 0; i < cursors.length; i++) {
        int count = selected.select(values, block.getDocIds(), length, cursors[i]);
        if (count > 0) {
          for (int index : _groups.get(i).indices()) {
            functions[index].aggregate(count, holders[index], input);
          }
        }
      }
    } while ((block = _project.nextBlock()) != null);
  }

  @Override
  public List<Operator> getChildOperators() {
    List<Operator> children = new ArrayList<>();
    children.add(_project);
    for (Group group : _groups) {
      if (group.filter() != null) {
        children.add(group.filter());
      }
    }
    return children;
  }

  @Override
  public ExecutionStatistics getExecutionStatistics() {
    return new ExecutionStatistics(_numDocsScanned, _project.getExecutionStatistics().getNumEntriesScannedInFilter(),
        _numDocsScanned * _project.getNumColumnsProjected(), _totalDocs);
  }

  @Override
  public String toExplainString() {
    return "AGGREGATE_FILTERED_SHARED";
  }

  @Override
  protected void explainAttributes(ExplainAttributeBuilder attributeBuilder) {
    attributeBuilder.putStringList("aggregations", Arrays.stream(_queryContext.getAggregationFunctions())
        .map(AggregationFunction::toExplainString).toList());
  }

  /// Functions with the same filter consume the same compacted values.
  private record Group(@Nullable BaseFilterOperator filter, int[] indices) {
  }

  /// Each FILTER keeps the first unconsumed match between ascending projection blocks.
  private static final class FilterCursor {
    private final BlockDocIdIterator _iterator;
    private int _nextDocId = -1;

    FilterCursor(BlockDocIdIterator iterator) {
      _iterator = iterator;
    }
  }

  /// Exposes the selected prefix to the existing aggregation functions. The buffer is consumed synchronously before
  /// the next group may overwrite it. The original values always remain intact for overlapping filters.
  private static final class ProjectedLongValues extends BaseTransformFunction {
    private long[] _buffer;

    int select(long[] values, int[] docIds, int length, @Nullable FilterCursor cursor) {
      if (cursor == null) {
        _longValuesSV = values;
        return length;
      }
      int first = docIds[0];
      int last = docIds[length - 1];
      boolean contiguous = last - first == length - 1;
      if (contiguous && cursor._iterator instanceof SortedDocIdIterator sorted && sorted.getDocIdRanges().size() == 1) {
        // A single sorted range intersects this block in a slice. Reuse the original prefix whenever possible.
        IntPair range = sorted.getDocIdRanges().getFirst();
        int start = Math.max(first, range.getLeft());
        int count = Math.min(last, range.getRight()) - start + 1;
        if (count <= 0) {
          return 0;
        }
        if (start == first) {
          _longValuesSV = values;
        } else {
          useBuffer(count);
          System.arraycopy(values, start - first, _buffer, 0, count);
        }
        return count;
      }
      int match = cursor._nextDocId;
      if (match != Constants.EOF && match < first) {
        match = cursor._iterator.advance(first);
      }
      if (match == Constants.EOF || match > last) {
        cursor._nextDocId = match;
        return 0;
      }
      useBuffer(length);
      int count = 0;
      if (contiguous) {
        // For a contiguous WHERE block the document id gives the offset directly, even for a single hit.
        do {
          _buffer[count++] = values[match - first];
          match = cursor._iterator.next();
        } while (match != Constants.EOF && match <= last);
      } else {
        // Intersect two ordered streams. Seek over gaps in WHERE without walking the intervening FILTER hits.
        int i = 0;
        while (i < length && match != Constants.EOF && match <= last) {
          if (match < docIds[i]) {
            match = cursor._iterator.advance(docIds[i]);
          } else {
            if (match == docIds[i]) {
              _buffer[count++] = values[i];
              match = cursor._iterator.next();
            }
            i++;
          }
        }
      }
      cursor._nextDocId = match;
      return count;
    }

    private void useBuffer(int length) {
      if (_buffer == null || _buffer.length < length) {
        _buffer = new long[length];
      }
      _longValuesSV = _buffer;
    }

    @Override
    public String getName() {
      return "filteredLongValues";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return LONG_SV_NO_DICTIONARY_METADATA;
    }

    @Override
    public long[] transformToLongValuesSV(ValueBlock block) {
      return _longValuesSV;
    }
  }
}
