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

import java.lang.reflect.Array;
import java.math.BigDecimal;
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
import org.apache.pinot.common.function.FunctionUtils;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.BlockDocIdIterator;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ColumnContext;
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
import org.apache.pinot.core.query.aggregation.DefaultAggregationExecutor;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils.FilteredAggregationPlan;
import org.apache.pinot.core.query.aggregation.function.AvgAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.CountAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.DistinctAvgAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.DistinctCountAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.DistinctSumAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MaxAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MaxLongAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MaxStringAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinLongAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinMaxRangeAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.MinStringAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.Sum0AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.SumAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.SumIntAggregationFunction;
import org.apache.pinot.core.query.aggregation.function.SumLongAggregationFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.apache.pinot.spi.utils.Pairs.IntPair;


/// Projects one single-valued expression once per block for a mixture of filtered and unfiltered aggregates.
/// The unfiltered aggregate already needs every row selected by WHERE. Each FILTER independently selects a subset
/// of those rows, so overlap is preserved and no additional rows are evaluated. State belongs to one segment worker.
@SuppressWarnings("rawtypes")
public final class SharedFilteredAggregationOperator extends BaseOperator<AggregationResultsBlock> {
  // Check implementations, since a provider can override a built-in aggregate with different input requirements.
  private static final Set<Class<?>> NUMERIC_FUNCTIONS = Set.of(MinAggregationFunction.class,
      MaxAggregationFunction.class, SumAggregationFunction.class, Sum0AggregationFunction.class,
      AvgAggregationFunction.class, MinMaxRangeAggregationFunction.class, DistinctCountAggregationFunction.class,
      DistinctSumAggregationFunction.class, DistinctAvgAggregationFunction.class);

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
    IndexSegment segment = segmentContext.getIndexSegment();
    ExpressionContext expression = null;
    DataType type = null;
    boolean unfilteredInput = false;
    boolean filteredInput = false;
    for (var pair : aggregates) {
      AggregationFunction<?, ?> function = pair.getLeft();
      // COUNT needs only the number of rows. It can join a shared projection but cannot justify evaluating an
      // expression on rows that would otherwise be filtered out.
      if (function.getClass() != CountAggregationFunction.class) {
        List<ExpressionContext> inputs = function.getInputExpressions();
        if (inputs.size() != 1) {
          return null;
        }
        if (expression == null) {
          expression = inputs.getFirst();
          type = sharedType(expression, segment, queryContext);
          if (type == null) {
            return null;
          }
        } else if (!expression.equals(inputs.getFirst())) {
          return null;
        }
        if (!supports(function.getClass(), type)) {
          return null;
        }
        unfilteredInput |= pair.getRight() == null;
        filteredInput |= pair.getRight() != null;
      }
    }
    if (!unfilteredInput || !filteredInput
        || (segment.getStarTrees() != null && !queryContext.isStarTreeDisabledByQueryOption())) {
      return null;
    }
    BaseFilterOperator main = plan.getMainFilter();
    if (main.isResultEmpty() || (!main.isResultMatchingAll() && !main.canProduceBitmaps())) {
      return null;
    }
    // Keep at most two filter cursors and their pending batches live.
    Map<FilterContext, List<Integer>> byFilter = new LinkedHashMap<>();
    for (int i = 0; i < aggregates.size(); i++) {
      byFilter.computeIfAbsent(aggregates.get(i).getRight(), key -> new ArrayList<>()).add(i);
      if (byFilter.size() > 3) {
        return null;
      }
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
    return new SharedFilteredAggregationOperator(queryContext, expression, project, groups, plan.getNumDocs());
  }

  /// Only single-input functions that consume the selected prefix without modifying or retaining the input array.
  private static boolean supports(Class<?> function, DataType type) {
    if (type == DataType.STRING) {
      return function == MinStringAggregationFunction.class || function == MaxStringAggregationFunction.class
          || function == DistinctCountAggregationFunction.class;
    }
    if (type.isNumeric() && NUMERIC_FUNCTIONS.contains(function)) {
      return true;
    }
    return switch (type) {
      case INT -> function == SumIntAggregationFunction.class;
      case LONG -> function == MinLongAggregationFunction.class || function == MaxLongAggregationFunction.class
          || function == SumLongAggregationFunction.class;
      default -> false;
    };
  }

  @Nullable
  private static DataType sharedType(ExpressionContext expression, IndexSegment segment, QueryContext queryContext) {
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      DataSource source = segment.getDataSource(expression.getIdentifier(), queryContext.getSchema());
      if (source == null || !source.getDataSourceMetadata().isSingleValue() || source.getForwardIndex() == null) {
        return null;
      }
      return source.getDataSourceMetadata().getDataType();
    }
    if (expression.getType() != ExpressionContext.Type.FUNCTION) {
      return null;
    }
    FunctionInfo info = immutableScalar(expression.getFunction());
    if (info == null) {
      return null;
    }
    ColumnDataType type = FunctionUtils.getColumnDataType(info.getMethod().getReturnType());
    return type != null && (type.isNumber() || type == ColumnDataType.STRING) ? type.toDataType() : null;
  }

  /// Match the factory's resolution order. Never infer purity from a name if a transform shadows the scalar or a
  /// type-specific overload could be selected.
  @Nullable
  private static FunctionInfo immutableScalar(FunctionContext function) {
    String name = TransformFunctionFactory.canonicalize(function.getFunctionName());
    if (TransformFunctionFactory.getAllFunctions().containsKey(name)
        || !(FunctionRegistry.getFunctions().get(name) instanceof ArgumentCountBasedScalarFunction f)) {
      return null;
    }
    FunctionInfo info = f.getFunctionInfo(function.getArguments().size());
    if (info == null || info.getVolatility() != FunctionVolatility.IMMUTABLE) {
      return null;
    }
    for (ExpressionContext argument : function.getArguments()) {
      if (argument.getType() == ExpressionContext.Type.FUNCTION && immutableScalar(argument.getFunction()) == null) {
        return null;
      }
    }
    return info;
  }

  @Override
  protected AggregationResultsBlock getNextBlock() {
    AggregationFunction[] functions = _queryContext.getAggregationFunctions();
    DefaultAggregationExecutor[] executors = new DefaultAggregationExecutor[_groups.size()];
    for (int i = 0; i < executors.length; i++) {
      int[] indices = _groups.get(i).indices();
      AggregationFunction[] groupFunctions = new AggregationFunction[indices.length];
      for (int j = 0; j < indices.length; j++) {
        groupFunctions[j] = functions[indices[j]];
      }
      executors[i] = new DefaultAggregationExecutor(groupFunctions);
    }
    // Like CombinedFilterOperator, skip FILTER lookups entirely if WHERE produces no documents.
    ValueBlock block = _project.nextBlock();
    if (block != null) {
      FilterCursor[] cursors = new FilterCursor[_groups.size()];
      try {
        for (int i = 0; i < cursors.length; i++) {
          BaseFilterOperator filter = _groups.get(i).filter();
          if (filter != null && !filter.isResultMatchingAll()) {
            // nextBlock checks cancellation between lookups and TEXT_MATCH passes its captured limit to the reader.
            cursors[i] = new FilterCursor(filter.nextBlock().getBlockDocIdSet().iterator(), block.getNumDocs());
          }
        }
        aggregate(block, cursors, executors);
      } finally {
        for (FilterCursor cursor : cursors) {
          if (cursor != null) {
            cursor._iterator.close();
          }
        }
      }
    }
    Object[] result = new Object[functions.length];
    for (int i = 0; i < executors.length; i++) {
      int[] indices = _groups.get(i).indices();
      List<Object> results = executors[i].getResult();
      for (int j = 0; j < indices.length; j++) {
        result[indices[j]] = results.get(j);
      }
    }
    return new AggregationResultsBlock(functions, Arrays.asList(result), _queryContext);
  }

  private void aggregate(ValueBlock block, FilterCursor[] cursors, DefaultAggregationExecutor[] executors) {
    SelectedBlock selected = new SelectedBlock(_project.getResultColumnContext(_expression));
    QueryScanCostContext scanCost = getScanCostContext();
    do {
      int length = block.getNumDocs();
      _numDocsScanned += length;
      if (scanCost != null) {
        scanCost.addDocsScanned(length);
        scanCost.addEntriesScannedPostFilter((long) length * _project.getNumColumnsProjected());
      }
      Object values = selected.read(block.getBlockValueSet(_expression));
      for (int i = 0; i < cursors.length; i++) {
        if (cursors[i] == null) {
          selected.aggregate(executors[i], values, length);
        } else {
          cursors[i].append(block.getDocIds(), length, values, selected, executors[i]);
        }
      }
    } while ((block = _project.nextBlock()) != null);
    for (int i = 0; i < cursors.length; i++) {
      if (cursors[i] != null && cursors[i]._size > 0) {
        selected.aggregate(executors[i], cursors[i]._buffer, cursors[i]._size);
      }
    }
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

  /// Each FILTER keeps the next match and at most one batch of values. Flush at the same boundaries as an
  /// independent projection, since SUM and AVG round their subtotals once per batch.
  private static final class FilterCursor {
    private final BlockDocIdIterator _iterator;
    private final int _capacity;
    private int _nextDocId = -1;
    private Object _buffer;
    private int _size;

    FilterCursor(BlockDocIdIterator iterator, int capacity) {
      _iterator = iterator;
      // A short first batch already contains every row selected by WHERE.
      _capacity = capacity;
    }

    void append(int[] docIds, int length, Object values, SelectedBlock selected, DefaultAggregationExecutor executor) {
      int first = docIds[0];
      int last = docIds[length - 1];
      boolean contiguous = last - first == length - 1;
      if (contiguous && _iterator instanceof SortedDocIdIterator sorted && sorted.getDocIdRanges().size() == 1) {
        IntPair range = sorted.getDocIdRanges().getFirst();
        int start = Math.max(first, range.getLeft());
        int count = Math.min(last, range.getRight()) - start + 1;
        if (count > 0) {
          appendRange(values, start - first, count, selected, executor);
        }
        return;
      }
      int match = _nextDocId;
      if (match != Constants.EOF && match < first) {
        match = _iterator.advance(first);
      }
      // Copy runs of adjacent projected rows together. Gaps in WHERE need not split a run.
      int i = 0;
      int start = 0;
      int end = 0;
      while (match != Constants.EOF && match <= last) {
        if (contiguous) {
          i = match - first;
        } else {
          while (docIds[i] < match) {
            i++;
          }
          if (match < docIds[i]) {
            match = _iterator.advance(docIds[i]);
            continue;
          }
        }
        if (i != end) {
          if (end > start) {
            appendRange(values, start, end - start, selected, executor);
          }
          start = i;
        }
        end = i + 1;
        match = _iterator.next();
      }
      if (end > start) {
        appendRange(values, start, end - start, selected, executor);
      }
      _nextDocId = match;
    }

    private void appendRange(Object values, int offset, int count, SelectedBlock selected,
        DefaultAggregationExecutor executor) {
      if (_size == 0 && offset == 0 && count == _capacity) {
        selected.aggregate(executor, values, count);
        return;
      }
      if (_buffer == null) {
        _buffer = Array.newInstance(values.getClass().getComponentType(), _capacity);
      }
      int copied = Math.min(count, _capacity - _size);
      System.arraycopy(values, offset, _buffer, _size, copied);
      _size += copied;
      if (_size == _capacity) {
        selected.aggregate(executor, _buffer, _size);
        _size = count - copied;
        if (_size > 0) {
          System.arraycopy(values, offset + copied, _buffer, 0, _size);
        }
      }
    }
  }

  /// A synchronous view of a single selected batch. The length also bounds dictionary decoding and conversions.
  private static final class SelectedBlock implements ValueBlock {
    private final ProjectedValues _projection;
    private final BlockValSet _valueSet;
    private int _length;

    SelectedBlock(ColumnContext source) {
      _projection = new ProjectedValues(source);
      _valueSet = new TransformBlockValSet(this, _projection);
    }

    Object read(BlockValSet source) {
      if (_projection.getDictionary() != null) {
        return source.getDictionaryIdsSV();
      }
      return switch (source.getValueType()) {
        case INT -> source.getIntValuesSV();
        case LONG -> source.getLongValuesSV();
        case FLOAT -> source.getFloatValuesSV();
        case DOUBLE -> source.getDoubleValuesSV();
        case BIG_DECIMAL -> source.getBigDecimalValuesSV();
        case STRING -> source.getStringValuesSV();
        default -> throw new IllegalStateException("Unexpected projection type: " + source.getValueType());
      };
    }

    void aggregate(DefaultAggregationExecutor executor, Object values, int length) {
      _length = length;
      _projection.setValues(values);
      executor.aggregate(this);
    }

    @Override
    public int getNumDocs() {
      return _length;
    }

    @Nullable
    @Override
    public int[] getDocIds() {
      return null;
    }

    @Override
    public BlockValSet getBlockValueSet(ExpressionContext expression) {
      return _valueSet;
    }

    @Override
    public BlockValSet getBlockValueSet(String column) {
      return _valueSet;
    }

    @Override
    public BlockValSet getBlockValueSet(String[] paths) {
      throw new UnsupportedOperationException();
    }
  }

  /// Preserve dictionary ids and native values (including LONGs beyond double precision). Delegate conversions
  /// such as AVG on an INT column to the standard transform implementation.
  private static final class ProjectedValues extends BaseTransformFunction {
    private final TransformResultMetadata _metadata;
    @Nullable
    private final Dictionary _dictionary;
    private int[] _dictIds;
    private Object _nativeValues;
    private double[] _doubles;

    ProjectedValues(ColumnContext source) {
      _dictionary = source.isDictionaryEncoded() ? source.getDictionary() : null;
      _metadata = new TransformResultMetadata(source.getDataType(), true, _dictionary != null);
    }

    // Decode each requested representation at most once for all aggregates sharing this batch.
    void setValues(Object values) {
      _dictIds = _dictionary != null ? (int[]) values : null;
      _nativeValues = _dictionary == null ? values : null;
      _doubles = values instanceof double[] doubles ? doubles : null;
    }

    @Override
    public String getName() {
      return "filteredValues";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return _metadata;
    }

    @Nullable
    @Override
    public Dictionary getDictionary() {
      return _dictionary;
    }

    @Override
    public int[] transformToDictIdsSV(ValueBlock block) {
      return _dictIds;
    }

    @Override
    public int[] transformToIntValuesSV(ValueBlock block) {
      if (_nativeValues == null) {
        _nativeValues = super.transformToIntValuesSV(block);
      }
      return (int[]) _nativeValues;
    }

    @Override
    public long[] transformToLongValuesSV(ValueBlock block) {
      if (_nativeValues == null) {
        _nativeValues = super.transformToLongValuesSV(block);
      }
      return (long[]) _nativeValues;
    }

    @Override
    public float[] transformToFloatValuesSV(ValueBlock block) {
      if (_nativeValues == null) {
        _nativeValues = super.transformToFloatValuesSV(block);
      }
      return (float[]) _nativeValues;
    }

    @Override
    public double[] transformToDoubleValuesSV(ValueBlock block) {
      if (_doubles == null) {
        _doubles = super.transformToDoubleValuesSV(block);
      }
      return _doubles;
    }

    @Override
    public BigDecimal[] transformToBigDecimalValuesSV(ValueBlock block) {
      if (_nativeValues == null) {
        _nativeValues = super.transformToBigDecimalValuesSV(block);
      }
      return (BigDecimal[]) _nativeValues;
    }

    @Override
    public String[] transformToStringValuesSV(ValueBlock block) {
      if (_nativeValues == null) {
        _nativeValues = super.transformToStringValuesSV(block);
      }
      return (String[]) _nativeValues;
    }
  }
}
