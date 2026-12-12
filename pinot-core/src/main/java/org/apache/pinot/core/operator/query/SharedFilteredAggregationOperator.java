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
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.docvalsets.TransformBlockValSet;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.operator.transform.function.BaseTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.FilterPlanNode;
import org.apache.pinot.core.plan.ProjectPlanNode;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.DistinctCountAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinAggregationFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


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
  public static SharedFilteredAggregationOperator tryCreate(SegmentContext segmentContext, QueryContext queryContext) {
    List<Pair<AggregationFunction, FilterContext>> aggregates = queryContext.getFilteredAggregationFunctions();
    if (queryContext.isNullHandlingEnabled() || aggregates == null || aggregates.size() < 2) {
      return null;
    }
    ExpressionContext expression = null;
    Map<FilterContext, List<Integer>> byFilter = new LinkedHashMap<>();
    for (int i = 0; i < aggregates.size(); i++) {
      Pair<AggregationFunction, FilterContext> pair = aggregates.get(i);
      AggregationFunction<?, ?> function = pair.getLeft();
      if (function.getClass() != DistinctCountAggregationFunction.class
          && function.getClass() != MinAggregationFunction.class) {
        return null;
      }
      ExpressionContext input = function.getInputExpressions().getFirst();
      if (expression != null && !expression.equals(input)) {
        return null;
      }
      expression = input;
      byFilter.computeIfAbsent(pair.getRight(), key -> new ArrayList<>()).add(i);
    }
    IndexSegment segment = segmentContext.getIndexSegment();
    // Bound the number of masks kept live. The ordinary filtered operator fully drains one projection at a time.
    if (!byFilter.containsKey(null) || byFilter.size() < 2 || byFilter.size() > 3
        || !isSharedLong(expression, segment, queryContext)
        || (segment.getStarTrees() != null && !queryContext.isStarTreeDisabledByQueryOption())) {
      return null;
    }
    BaseFilterOperator main = new FilterPlanNode(segmentContext, queryContext).run();
    if (main.isResultEmpty() || (!main.isResultMatchingAll() && !main.canProduceBitmaps())) {
      return null;
    }
    List<Group> groups = new ArrayList<>(byFilter.size());
    for (var entry : byFilter.entrySet()) {
      BaseFilterOperator filter = null;
      if (entry.getKey() != null) {
        filter = new FilterPlanNode(segmentContext, queryContext, entry.getKey()).run();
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
    ImmutableRoaringBitmap[] masks = new ImmutableRoaringBitmap[_groups.size()];
    for (int i = 0; i < _groups.size(); i++) {
      BaseFilterOperator filter = _groups.get(i).filter();
      if (filter != null) {
        checkTermination();
        // Keep reduced masks local to this execution. A cached mask on the operator would outlive the segment scan.
        masks[i] = filter.canProduceBitmaps() ? filter.getBitmaps().reduce() : filter.getFilteredDocIds().getDocIds();
      }
    }
    ProjectedLongValues selected = new ProjectedLongValues();
    QueryScanCostContext scanCost = getScanCostContext();
    ValueBlock block;
    while ((block = _project.nextBlock()) != null) {
      int length = block.getNumDocs();
      _numDocsScanned += length;
      if (scanCost != null) {
        scanCost.addDocsScanned(length);
        scanCost.addEntriesScannedPostFilter((long) length * _project.getNumColumnsProjected());
      }
      long[] values = block.getBlockValueSet(_expression).getLongValuesSV();
      Map<ExpressionContext, BlockValSet> input = Map.of(_expression, new TransformBlockValSet(block, selected));
      for (int i = 0; i < masks.length; i++) {
        int count = selected.select(values, block.getDocIds(), length, masks[i]);
        if (count > 0) {
          for (int index : _groups.get(i).indices()) {
            functions[index].aggregate(count, holders[index], input);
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

  /// Exposes the selected prefix to the existing aggregation functions. The buffer is consumed synchronously before
  /// the next group may overwrite it. The original values always remain intact for overlapping masks.
  private static final class ProjectedLongValues extends BaseTransformFunction {
    private long[] _buffer;

    int select(long[] values, int[] docIds, int length, @Nullable ImmutableRoaringBitmap mask) {
      if (mask == null) {
        _longValuesSV = values;
        return length;
      }
      if (_buffer == null || _buffer.length < length) {
        _buffer = new long[length];
      }
      _longValuesSV = _buffer;
      int count = 0;
      for (int i = 0; i < length; i++) {
        if (mask.contains(docIds[i])) {
          _buffer[count++] = values[i];
        }
      }
      return count;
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
