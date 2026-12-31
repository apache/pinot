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
import java.util.HashMap;
import java.util.HashSet;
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
import org.apache.pinot.core.operator.DocIdSetOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.ProjectionOperatorUtils;
import org.apache.pinot.core.operator.blocks.DocIdSetBlock;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.dociditerators.BitmapDocIdIterator;
import org.apache.pinot.core.operator.dociditerators.SortedDocIdIterator;
import org.apache.pinot.core.operator.docvalsets.FilteredBlockValSet;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.InvertedIndexFilterOperator;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.ProjectPlanNode;
import org.apache.pinot.core.query.aggregation.DefaultAggregationExecutor;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils.FilteredAggregationPlan;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.apache.pinot.spi.utils.Pairs.IntPair;


/// Shares single-valued argument expressions across unfiltered and filtered aggregates on one segment worker.
/// The unfiltered aggregates already need every row selected by WHERE. Each FILTER reuses the matching rows
/// for common inputs and projects its other arguments independently on exactly those document ids.
@SuppressWarnings("rawtypes")
public final class SharedFilteredAggregationOperator extends BaseOperator<AggregationResultsBlock> {
  private final QueryContext _queryContext;
  private final BaseProjectOperator<?> _project;
  private final Set<ExpressionContext> _shared;
  private final Group _unfiltered;
  private final List<Group> _filtered;
  private final int _totalDocs;
  private long _numDocsScanned;
  private long _numEntriesScannedPostFilter;

  private SharedFilteredAggregationOperator(QueryContext queryContext, BaseProjectOperator<?> project,
      Set<ExpressionContext> shared, Group unfiltered, List<Group> filtered, int totalDocs) {
    _queryContext = queryContext;
    _project = project;
    _shared = shared;
    _unfiltered = unfiltered;
    _filtered = filtered;
    _totalDocs = totalDocs;
  }

  /// Returns null for shapes that need independent projections, including star-trees and nullable values.
  @Nullable
  public static SharedFilteredAggregationOperator tryCreate(SegmentContext segmentContext, QueryContext queryContext,
      FilteredAggregationPlan plan) {
    List<Pair<AggregationFunction, FilterContext>> aggregates = queryContext.getFilteredAggregationFunctions();
    if (queryContext.isNullHandlingEnabled() || aggregates == null || aggregates.size() < 2
        || !ProjectionOperatorUtils.isDefaultImplementation()) {
      return null;
    }
    IndexSegment segment = segmentContext.getIndexSegment();
    BaseFilterOperator main = plan.getMainFilter();
    if (main.isResultEmpty() || (!main.isResultMatchingAll() && !main.canProduceBitmaps())
        || (segment.getStarTrees() != null && !queryContext.isStarTreeDisabledByQueryOption())) {
      return null;
    }

    Group unfiltered = new Group();
    Map<FilterContext, Group> filtered = new LinkedHashMap<>();
    for (int i = 0; i < aggregates.size(); i++) {
      var pair = aggregates.get(i);
      FilterContext filter = pair.getRight();
      Group group = filter == null ? unfiltered : filtered.computeIfAbsent(filter, key -> new Group());
      // Keep at most two filter cursors and their pending batches live.
      if (filtered.size() > 2) {
        return null;
      }
      AggregationFunction<?, ?> function = pair.getLeft();
      group._indices.add(i);
      group._inputs.addAll(function.getInputExpressions());
    }
    Set<ExpressionContext> shared = new HashSet<>();
    for (Group group : filtered.values()) {
      shared.addAll(group._inputs);
    }
    shared.retainAll(unfiltered._inputs);
    shared.removeIf(expression -> !canShare(expression, segment, queryContext));
    if (shared.isEmpty()) {
      return null;
    }
    for (var entry : filtered.entrySet()) {
      BaseFilterOperator filter = plan.getFilter(entry.getKey());
      if (!filter.canProduceBitmaps() && !filter.isResultEmpty() && !filter.isResultMatchingAll()) {
        return null;
      }
      // For one shared column and one inverted-index pair, let AndDocIdSet intersect the bitmaps directly.
      // Seeking once per WHERE candidate can cost more than the extra column read, especially for disjoint sets.
      if (main instanceof InvertedIndexFilterOperator && filter instanceof InvertedIndexFilterOperator
          && filtered.size() == 1 && shared.size() == 1
          && shared.iterator().next().getType() == ExpressionContext.Type.IDENTIFIER) {
        return null;
      }
      entry.getValue()._filter = filter;
    }
    BaseProjectOperator<?> project = new ProjectPlanNode(segmentContext, queryContext, unfiltered._inputs,
        DocIdSetPlanNode.MAX_DOC_PER_CALL, main).run();
    for (Group group : filtered.values()) {
      Set<ExpressionContext> other = new HashSet<>(group._inputs);
      other.removeAll(shared);
      group._docIds = new SelectedDocIds(group._filter);
      if (!other.isEmpty()) {
        group._project = new ProjectPlanNode(segmentContext, queryContext, other, DocIdSetPlanNode.MAX_DOC_PER_CALL,
            group._filter).run(group._docIds);
      }
      // An unfiltered aggregate can skip an argument. Only open this projection for batches missing that input.
      if (other.size() < group._inputs.size()) {
        group._fallbackPlan = new ProjectPlanNode(segmentContext, queryContext, group._inputs,
            DocIdSetPlanNode.MAX_DOC_PER_CALL, group._filter);
      }
    }
    return new SharedFilteredAggregationOperator(queryContext, project, shared, unfiltered,
        List.copyOf(filtered.values()), plan.getNumDocs());
  }

  private static boolean canShare(ExpressionContext expression, IndexSegment segment, QueryContext queryContext) {
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      DataSource source = segment.getDataSource(expression.getIdentifier(), queryContext.getSchema());
      if (source == null || !source.getDataSourceMetadata().isSingleValue() || source.getForwardIndex() == null) {
        return false;
      }
      DataType type = source.getDataSourceMetadata().getDataType().getStoredType();
      return type.isNumeric() || type == DataType.STRING || type == DataType.BYTES;
    }
    if (expression.getType() != ExpressionContext.Type.FUNCTION) {
      return false;
    }
    FunctionInfo info = immutableScalar(expression.getFunction());
    if (info == null) {
      return false;
    }
    ColumnDataType type = FunctionUtils.getColumnDataType(info.getMethod().getReturnType());
    if (type == null) {
      return false;
    }
    ColumnDataType storedType = type.getStoredType();
    return storedType.isNumber() || storedType == ColumnDataType.STRING || storedType == ColumnDataType.BYTES;
  }

  /// Match the factory's resolution order. Never infer purity from a name if a transform shadows the scalar or a
  /// type-specific overload could be selected.
  @Nullable
  private static FunctionInfo immutableScalar(FunctionContext function) {
    String name = TransformFunctionFactory.canonicalize(function.getFunctionName());
    if (TransformFunctionFactory.getAllFunctions().containsKey(name)) {
      return null;
    }
    // A plugin subclass can override typed dispatch independently of its arity lookup.
    var scalar = FunctionRegistry.getFunctions().get(name);
    if (scalar == null || scalar.getClass() != ArgumentCountBasedScalarFunction.class) {
      return null;
    }
    FunctionInfo info = scalar.getFunctionInfo(function.getArguments().size());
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
    // The combine operator retains segment operators after merging their results. Keep holders local to this call.
    DefaultAggregationExecutor unfiltered = _unfiltered.newExecutor(functions);
    DefaultAggregationExecutor[] filtered = new DefaultAggregationExecutor[_filtered.size()];
    for (int i = 0; i < filtered.length; i++) {
      filtered[i] = _filtered.get(i).newExecutor(functions);
    }
    // Like CombinedFilterOperator, skip FILTER lookups entirely if WHERE produces no documents.
    ValueBlock block = _project.nextBlock();
    if (block != null) {
      SelectedBlock source = new SelectedBlock(_shared);
      List<FilterCursor> cursors = new ArrayList<>(_filtered.size());
      try {
        for (int i = 0; i < filtered.length; i++) {
          cursors.add(new FilterCursor(_filtered.get(i), filtered[i], source, block.getNumDocs()));
        }
        do {
          int length = block.getNumDocs();
          recordScan(_project, length);
          source._length = length;
          source._other = block;
          for (var entry : source._values.entrySet()) {
            entry.getValue().bind(block.getBlockValueSet(entry.getKey()));
          }
          unfiltered.aggregate(source);
          for (FilterCursor cursor : cursors) {
            cursor.append(block.getDocIds(), length);
          }
        } while ((block = _project.nextBlock()) != null);
        for (FilterCursor cursor : cursors) {
          cursor.finish();
        }
      } finally {
        for (FilterCursor cursor : cursors) {
          cursor.close();
        }
      }
    }
    Object[] result = new Object[functions.length];
    _unfiltered.collect(unfiltered, result);
    for (int i = 0; i < filtered.length; i++) {
      _filtered.get(i).collect(filtered[i], result);
    }
    return new AggregationResultsBlock(functions, Arrays.asList(result), _queryContext);
  }

  private void recordScan(BaseProjectOperator<?> project, int length) {
    long entries = (long) length * project.getNumColumnsProjected();
    _numDocsScanned += length;
    _numEntriesScannedPostFilter += entries;
    QueryScanCostContext scanCost = getScanCostContext();
    if (scanCost != null) {
      scanCost.addDocsScanned(length);
      scanCost.addEntriesScannedPostFilter(entries);
    }
  }

  @Override
  public List<Operator> getChildOperators() {
    List<Operator> children = new ArrayList<>();
    children.add(_project);
    for (Group group : _filtered) {
      children.add(group._project != null ? group._project : group._filter);
    }
    return children;
  }

  @Override
  public ExecutionStatistics getExecutionStatistics() {
    return new ExecutionStatistics(_numDocsScanned, _project.getExecutionStatistics().getNumEntriesScannedInFilter(),
        _numEntriesScannedPostFilter, _totalDocs);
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

  /// One executor per filter. Preserve query ordinals even when the expressions in a group differ.
  private static final class Group {
    private final List<Integer> _indices = new ArrayList<>();
    private final Set<ExpressionContext> _inputs = new HashSet<>();
    private BaseFilterOperator _filter;
    private SelectedDocIds _docIds;
    private BaseProjectOperator<?> _project;
    private ProjectPlanNode _fallbackPlan;
    private BaseProjectOperator<?> _fallback;

    DefaultAggregationExecutor newExecutor(AggregationFunction[] functions) {
      return new DefaultAggregationExecutor(_indices.stream().map(i -> functions[i])
          .toArray(AggregationFunction[]::new));
    }

    void collect(DefaultAggregationExecutor executor, Object[] result) {
      List<Object> results = executor.getResult();
      for (int i = 0; i < _indices.size(); i++) {
        result[_indices.get(i)] = results.get(i);
      }
    }
  }

  /// Feed the independent projection the cursor's document ids without rerunning FILTER or overwriting
  /// DocIdSetOperator's thread-local WHERE buffer. The default projection consumes one block per call.
  private static final class SelectedDocIds extends DocIdSetOperator {
    private DocIdSetBlock _next;

    SelectedDocIds(BaseFilterOperator filter) {
      super(filter, DocIdSetPlanNode.MAX_DOC_PER_CALL);
    }

    @Override
    @Nullable
    protected DocIdSetBlock getNextBlock() {
      DocIdSetBlock next = _next;
      _next = null;
      return next;
    }
  }

  /// Resolve the two ends once per argument, outside the loop over matching row ranges.
  private record ColumnCopy(FilteredBlockValSet source, FilteredBlockValSet target) {
  }

  /// Each FILTER keeps the next match and at most one batch of values. Flush at the same boundaries as an
  /// independent projection, since SUM and AVG round their subtotals once per batch.
  private final class FilterCursor {
    private final Group _group;
    private final DefaultAggregationExecutor _executor;
    private final SelectedBlock _source;
    private final SelectedBlock _selected;
    private final ColumnCopy[] _copies;
    private final BlockDocIdIterator _iterator;
    private final int _capacity;
    private final int[] _docIds;
    private int _nextDocId = -1;
    private int _size;

    FilterCursor(Group group, DefaultAggregationExecutor executor, SelectedBlock source, int capacity) {
      _group = group;
      _executor = executor;
      _source = source;
      _selected = new SelectedBlock(group._inputs);
      _copies = _selected._values.entrySet().stream()
          .map(entry -> new ColumnCopy(source._values.get(entry.getKey()), entry.getValue()))
          .toArray(ColumnCopy[]::new);
      // A short first batch already contains every row selected by WHERE.
      _capacity = capacity;
      _docIds = group._project != null || group._fallbackPlan != null ? new int[capacity] : null;
      // nextBlock checks cancellation between lookups and TEXT_MATCH passes its captured limit to the reader.
      _iterator = group._filter.isResultMatchingAll() ? null : group._filter.nextBlock().getBlockDocIdSet().iterator();
    }

    void append(int[] docIds, int length) {
      if (_iterator == null) {
        appendRange(docIds, 0, length);
        return;
      }
      int first = docIds[0];
      int last = docIds[length - 1];
      boolean contiguous = last - first == length - 1;
      if (contiguous && _iterator instanceof SortedDocIdIterator sorted && sorted.getDocIdRanges().size() == 1) {
        IntPair range = sorted.getDocIdRanges().getFirst();
        int start = Math.max(first, range.getLeft());
        int count = Math.min(last, range.getRight()) - start + 1;
        if (count > 0) {
          appendRange(docIds, start - first, count);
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
            appendRange(docIds, start, end - start);
          }
          start = i;
        }
        end = i + 1;
        // A NOT iterator can walk the entire excluded tail looking for one more match. Wait for another candidate.
        if (end == length) {
          match = -1;
          break;
        }
        // A bitmap can return its next set bit directly. Avoid seeking at every gap in WHERE.
        match = contiguous || _iterator instanceof BitmapDocIdIterator || docIds[end] == match + 1
            ? _iterator.next()
            : _iterator.advance(docIds[end]);
      }
      if (end > start) {
        appendRange(docIds, start, end - start);
      }
      _nextDocId = match;
    }

    private void appendRange(int[] docIds, int offset, int count) {
      if (_size == 0 && offset == 0 && count == _capacity && _group._project == null) {
        _executor.aggregate(_source);
        return;
      }
      while (count > 0) {
        int copied = Math.min(count, _capacity - _size);
        for (ColumnCopy copy : _copies) {
          copy.target().copyFrom(copy.source(), offset, _size, copied, _capacity);
        }
        if (_docIds != null) {
          System.arraycopy(docIds, offset, _docIds, _size, copied);
        }
        offset += copied;
        count -= copied;
        _size += copied;
        if (_size == _capacity) {
          flush();
        }
      }
    }

    void flush() {
      if (_size == 0) {
        return;
      }
      _selected._length = _size;
      BaseProjectOperator<?> project = _group._project;
      for (ColumnCopy copy : _copies) {
        if (!copy.target().isAvailable()) {
          if (_group._fallback == null) {
            _group._fallback = _group._fallbackPlan.run(_group._docIds);
          }
          project = _group._fallback;
          break;
        }
      }
      if (project != null) {
        _group._docIds._next = new DocIdSetBlock(_docIds, _size);
        _selected._other = project.nextBlock();
        recordScan(project, _size);
      }
      _executor.aggregate(_selected);
      _size = 0;
    }

    void finish() {
      flush();
      if (_group._project != null) {
        // A final pull with no staged ids releases the independent projection's reader contexts.
        _group._project.nextBlock();
      }
      if (_group._fallback != null) {
        _group._fallback.nextBlock();
      }
    }

    void close() {
      if (_iterator != null) {
        _iterator.close();
      }
    }
  }

  /// Resolves each argument independently. Shared inputs are cached and the rest use their normal projection.
  private final class SelectedBlock implements ValueBlock {
    private final Map<ExpressionContext, FilteredBlockValSet> _values = new HashMap<>();
    private ValueBlock _other;
    private int _length;

    SelectedBlock(Set<ExpressionContext> inputs) {
      for (ExpressionContext expression : inputs) {
        if (_shared.contains(expression)) {
          ColumnContext column = expression.getType() == ExpressionContext.Type.IDENTIFIER
              ? _project.getSourceColumnContextMap().get(expression.getIdentifier())
              : _project.getResultColumnContext(expression);
          _values.put(expression, new FilteredBlockValSet(this, column));
        }
      }
    }

    @Override
    public int getNumDocs() {
      return _length;
    }

    @Nullable
    @Override
    public int[] getDocIds() {
      return _other != null ? _other.getDocIds() : null;
    }

    @Override
    public BlockValSet getBlockValueSet(ExpressionContext expression) {
      FilteredBlockValSet values = _values.get(expression);
      return values != null && values.isAvailable() ? values : _other.getBlockValueSet(expression);
    }

    @Override
    public BlockValSet getBlockValueSet(String column) {
      return getBlockValueSet(ExpressionContext.forIdentifier(column));
    }

    @Override
    public BlockValSet getBlockValueSet(String[] paths) {
      throw new UnsupportedOperationException();
    }
  }
}
