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
package org.apache.pinot.query.runtime.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.BiFunction;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.common.datablock.DataBlock;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.aggregation.function.AnyValueAggregationFunction;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupKeyGenerator;
import org.apache.pinot.core.util.DataBlockExtractUtils;
import org.apache.pinot.query.planner.plannode.AggregateNode.AggType;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.operator.groupby.GroupIdGenerator;
import org.apache.pinot.query.runtime.operator.groupby.GroupIdGeneratorFactory;
import org.apache.pinot.query.runtime.operator.utils.SortUtils;
import org.apache.pinot.query.runtime.operator.utils.TypeUtils;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.RoaringBitmap;


/// Class that executes the keyed group by aggregations for the multistage AggregateOperator and MvAggregateOperator.
///
/// In the MV mode (non-empty `mvKeyIndexes`), the keys at those positions hold arrays. Each input row then
/// contributes to the group of every combination of its MV key elements, with the single-stage engine semantics: a
/// `null` value is one `null` element, an empty array gives no group, a repeated element counts once per copy, and
/// several MV keys give the cartesian product. The MV mode only accepts raw input (LEAF and DIRECT aggregations).
@SuppressWarnings({"rawtypes", "unchecked"})
public class MultistageGroupByExecutor {
  private static final String EXPORT_SPILL_ROWS_SCOPE = "MultistageGroupByExecutor#getIntermediateResultIterator";

  private static final Object UNINITIALIZED_SORT_VALUE = new Object();

  private static final int[] NO_GROUP_IDS = new int[0];
  /// The default maximum number of MV group ids that one batch creates and keeps: 4 MB of ids.
  static final int DEFAULT_MAX_GROUP_IDS_PER_BATCH = 1 << 20;
  private static final String MV_AGGREGATE_SCOPE = "MultistageGroupByExecutor#processMvAggregate";

  private final int[] _groupKeyIds;
  /// For each group key, whether it is an MV key. `null` when there is no MV key.
  @Nullable
  private final boolean[] _isMvKey;
  private final AggregationFunction[] _aggFunctions;
  private final int[] _filterArgIds;
  private final int _maxFilterArgId;
  private final AggType _aggType;
  private final boolean _leafReturnFinalResult;
  private final DataSchema _resultSchema;
  private int _rowsProcessed;
  private final int _numGroupsLimit;
  private int _maxGroupIdsPerBatch = DEFAULT_MAX_GROUP_IDS_PER_BATCH;
  private final int _numGroupsWarningLimit;
  private final boolean _filteredAggregationsSkipEmptyGroups;

  // Group By Result holders for each mode
  private final GroupByResultHolder[] _aggregateResultHolders;
  private final List<Object[]> _mergeResultHolder;

  // Mapping from the row-key to a zero based integer index. This is used when we invoke the v1 aggregation functions
  // because they use the zero based integer indexes to store results.
  private final GroupIdGenerator _groupIdGenerator;

  public MultistageGroupByExecutor(int[] groupKeyIds, AggregationFunction[] aggFunctions, int[] filterArgIds,
      int maxFilterArgId, AggType aggType, boolean leafReturnFinalResult, DataSchema resultSchema,
      Map<String, String> opChainMetadata, @Nullable PlanNode.NodeHint nodeHint) {
    this(groupKeyIds, new int[0], aggFunctions, filterArgIds, maxFilterArgId, aggType, leafReturnFinalResult,
        resultSchema, opChainMetadata, nodeHint);
  }

  /// @param mvKeyIndexes the positions in `groupKeyIds` of the MV keys, empty when there is no MV key
  public MultistageGroupByExecutor(int[] groupKeyIds, int[] mvKeyIndexes, AggregationFunction[] aggFunctions,
      int[] filterArgIds, int maxFilterArgId, AggType aggType, boolean leafReturnFinalResult, DataSchema resultSchema,
      Map<String, String> opChainMetadata, @Nullable PlanNode.NodeHint nodeHint) {
    _groupKeyIds = groupKeyIds;
    if (mvKeyIndexes.length == 0) {
      _isMvKey = null;
    } else {
      Preconditions.checkState(!aggType.isInputIntermediateFormat(),
          "MV group keys are not supported with aggType: %s", aggType);
      _isMvKey = new boolean[groupKeyIds.length];
      for (int mvKeyIndex : mvKeyIndexes) {
        Preconditions.checkArgument(mvKeyIndex >= 0 && mvKeyIndex < groupKeyIds.length,
            "MV key index %s out of range for %s group keys", mvKeyIndex, groupKeyIds.length);
        _isMvKey[mvKeyIndex] = true;
      }
    }
    _aggFunctions = aggFunctions;
    _filterArgIds = filterArgIds;
    _maxFilterArgId = maxFilterArgId;
    _aggType = aggType;
    _leafReturnFinalResult = leafReturnFinalResult;
    _resultSchema = resultSchema;

    int maxInitialResultHolderCapacity = getResolvedMaxInitialResultHolderCapacity(opChainMetadata, nodeHint);

    _numGroupsLimit = getNumGroupsLimit(opChainMetadata, nodeHint);
    _numGroupsWarningLimit = getNumGroupsWarningLimit(opChainMetadata);

    // By default, we compute all groups for SQL compliant results. However, we allow overriding this behavior via
    // query option for improved performance.
    _filteredAggregationsSkipEmptyGroups = QueryOptionsUtils.isFilteredAggregationsSkipEmptyGroups(opChainMetadata);

    int numFunctions = aggFunctions.length;
    if (!aggType.isInputIntermediateFormat()) {
      _aggregateResultHolders = new GroupByResultHolder[numFunctions];
      for (int i = 0; i < numFunctions; i++) {
        _aggregateResultHolders[i] =
            _aggFunctions[i].createGroupByResultHolder(maxInitialResultHolderCapacity, _numGroupsLimit);
      }
      _mergeResultHolder = null;
    } else {
      _mergeResultHolder = new ArrayList<>(maxInitialResultHolderCapacity);
      _aggregateResultHolders = null;
    }

    _groupIdGenerator =
        GroupIdGeneratorFactory.getGroupIdGenerator(_resultSchema.getStoredColumnDataTypes(), groupKeyIds.length,
            _numGroupsLimit, maxInitialResultHolderCapacity);
  }

  private int getNumGroupsLimit(Map<String, String> opChainMetadata, @Nullable PlanNode.NodeHint nodeHint) {
    if (nodeHint != null) {
      Map<String, String> aggregateOptions = nodeHint.getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
      if (aggregateOptions != null) {
        String numGroupsLimitStr = aggregateOptions.get(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT);
        if (numGroupsLimitStr != null) {
          return Integer.parseInt(numGroupsLimitStr);
        }
      }
    }
    Integer numGroupsLimit = QueryOptionsUtils.getNumGroupsLimit(opChainMetadata);
    return numGroupsLimit != null ? numGroupsLimit : Server.DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_LIMIT;
  }

  private int getNumGroupsWarningLimit(Map<String, String> opChainMetadata) {
    Integer numGroupsWarningLimit = QueryOptionsUtils.getNumGroupsWarningLimit(opChainMetadata);
    return numGroupsWarningLimit != null ? numGroupsWarningLimit : Server.DEFAULT_QUERY_EXECUTOR_NUM_GROUPS_WARN_LIMIT;
  }

  private int getResolvedMaxInitialResultHolderCapacity(Map<String, String> opChainMetadata,
      @Nullable PlanNode.NodeHint nodeHint) {
    Integer mseMaxInitialResultHolderCapacity = getMSEMaxInitialResultHolderCapacity(opChainMetadata, nodeHint);
    return (mseMaxInitialResultHolderCapacity != null) ? mseMaxInitialResultHolderCapacity
        : getMaxInitialResultHolderCapacity(opChainMetadata, nodeHint);
  }

  private int getMaxInitialResultHolderCapacity(Map<String, String> opChainMetadata,
      @Nullable PlanNode.NodeHint nodeHint) {
    if (nodeHint != null) {
      Map<String, String> aggregateOptions = nodeHint.getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
      if (aggregateOptions != null) {
        String maxInitialResultHolderCapacityStr =
            aggregateOptions.get(PinotHintOptions.AggregateOptions.MAX_INITIAL_RESULT_HOLDER_CAPACITY);
        if (maxInitialResultHolderCapacityStr != null) {
          return Integer.parseInt(maxInitialResultHolderCapacityStr);
        }
      }
    }
    Integer maxInitialResultHolderCapacity = QueryOptionsUtils.getMaxInitialResultHolderCapacity(opChainMetadata);
    return maxInitialResultHolderCapacity != null ? maxInitialResultHolderCapacity
        : Server.DEFAULT_QUERY_EXECUTOR_MAX_INITIAL_RESULT_HOLDER_CAPACITY;
  }

  private Integer getMSEMaxInitialResultHolderCapacity(Map<String, String> opChainMetadata,
      @Nullable PlanNode.NodeHint nodeHint) {
    if (nodeHint != null) {
      Map<String, String> aggregateOptions = nodeHint.getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
      if (aggregateOptions != null) {
        String maxInitialMSEResultHolderCapacityStr =
            aggregateOptions.get(PinotHintOptions.AggregateOptions.MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY);
        if (maxInitialMSEResultHolderCapacityStr != null) {
          return Integer.parseInt(maxInitialMSEResultHolderCapacityStr);
        }
      }
    }
    // Don't return default value since null value means we need to fallback to MaxInitialResultHolderCapacity
    return QueryOptionsUtils.getMSEMaxInitialResultHolderCapacity(opChainMetadata);
  }

  public int getNumGroupsLimit() {
    return _numGroupsLimit;
  }

  public int getNumGroupsWarningLimit() {
    return _numGroupsWarningLimit;
  }

  /// Performs group-by aggregation for the data in the block.
  public void processBlock(MseBlock.Data block) {
    if (!_aggType.isInputIntermediateFormat()) {
      processAggregate(block);
    } else {
      processMerge(block, false);
    }
  }

  /// Returns all current groups with mergeable aggregation intermediate states.
  Iterator<Object[]> getIntermediateResultIterator() {
    int numKeys = _groupKeyIds.length;
    int numFunctions = _aggFunctions.length;
    Iterator<GroupIdGenerator.GroupKey> groupKeyIterator =
        _groupIdGenerator.getGroupKeyIterator(numKeys + numFunctions);
    return new Iterator<>() {
      private int _numGroupsProcessed;

      @Override
      public boolean hasNext() {
        return groupKeyIterator.hasNext();
      }

      @Override
      public Object[] next() {
        QueryThreadContext.checkTerminationAndSampleUsagePeriodically(_numGroupsProcessed++,
            EXPORT_SPILL_ROWS_SCOPE);
        GroupIdGenerator.GroupKey groupKey = groupKeyIterator.next();
        Object[] row = groupKey._row;
        int groupId = groupKey._groupId;
        for (int i = 0; i < numFunctions; i++) {
          row[numKeys + i] = _aggregateResultHolders != null
              ? _aggFunctions[i].extractGroupByResult(_aggregateResultHolders[i], groupId)
              : _mergeResultHolder.get(groupId)[i];
        }
        return row;
      }
    };
  }

  DataSchema getSpillSchema() {
    ColumnDataType[] types = _resultSchema.getColumnDataTypes().clone();
    for (int i = 0; i < _aggFunctions.length; i++) {
      // A merge-only ANY_VALUE cannot infer its value type from raw input. Its OBJECT serde carries the type.
      AggregationFunction function = _aggFunctions[i];
      types[_groupKeyIds.length + i] = function instanceof AnyValueAggregationFunction
          ? ColumnDataType.OBJECT
          : function.getIntermediateResultColumnType();
    }
    return new DataSchema(_resultSchema.getColumnNames(), types);
  }

  /// Spill rows always put intermediate states immediately after the keys, regardless of the original input layout.
  void processSpillBlock(MseBlock.Data block) {
    processMerge(block, true);
  }

  /// Select up to `maxRows` groups using `collations` and native final aggregate values for intermediate rows.
  public List<Object[]> getResult(List<RelFieldCollation> collations, int maxRows) {
    int numKeys = _groupKeyIds.length;
    int numCollations = collations.size();
    AggregationFunction[] sortFunctions = new AggregationFunction[numCollations];
    boolean finalizeSortValues = false;
    if (_aggType.isOutputIntermediateFormat() && !_leafReturnFinalResult) {
      if (_groupIdGenerator.getNumGroups() <= maxRows) {
        return getResult(maxRows);
      }
      for (int i = 0; i < numCollations; i++) {
        int index = collations.get(i).getFieldIndex();
        if (index < numKeys) {
          continue;
        }
        AggregationFunction aggFunction = _aggFunctions[index - numKeys];
        if (aggFunction.getIntermediateResultColumnType().getStoredType() != ColumnDataType.OBJECT) {
          continue;
        }
        sortFunctions[i] = aggFunction;
        finalizeSortValues = true;
      }
    }
    if (!finalizeSortValues) {
      return getResult(new SortUtils.SortComparator(collations, true), maxRows, (row, reusable) -> row,
          Function.identity());
    }
    SortUtils.SortComparator[] comparators = new SortUtils.SortComparator[numCollations];
    int[] sortColumnIndexes = new int[numCollations];
    for (int i = 0; i < numCollations; i++) {
      RelFieldCollation collation = collations.get(i);
      sortColumnIndexes[i] = collation.getFieldIndex();
      comparators[i] = new SortUtils.SortComparator(List.of(collation.withFieldIndex(i)), true);
    }
    Comparator<SortedRow> comparator = (r1, r2) -> {
      for (int i = 0; i < numCollations; i++) {
        int index = sortColumnIndexes[i];
        cacheSortValue(r1, i, index, sortFunctions[i]);
        cacheSortValue(r2, i, index, sortFunctions[i]);
        int result = comparators[i].compare(r1._sortKeys, r2._sortKeys);
        if (result != 0) {
          return result;
        }
      }
      return 0;
    };
    return getResult(comparator, maxRows, (row, reusable) -> getSortedRow(row, numCollations, reusable),
        row -> row._row);
  }

  /// Select groups with a shared heap loop; scalar rows use identity functions without allocating heap wrappers.
  private <T> List<Object[]> getResult(Comparator<T> comparator, int maxRows, BiFunction<Object[], T, T> decorate,
      Function<T, Object[]> unwrap) {
    int numGroups = Math.min(_groupIdGenerator.getNumGroups(), maxRows);
    if (numGroups == 0) {
      return List.of();
    }

    PriorityQueue<T> sortedRows = new PriorityQueue<>(numGroups, comparator);
    int numKeys = _groupKeyIds.length;
    int numFunctions = _aggFunctions.length;
    ColumnDataType[] resultStoredTypes = _resultSchema.getStoredColumnDataTypes();
    Iterator<GroupIdGenerator.GroupKey> groupKeyIterator =
        _groupIdGenerator.getGroupKeyIterator(numKeys + numFunctions);

    int idx = 0;
    while (idx < numGroups && groupKeyIterator.hasNext()) {
      T row = decorate.apply(getRow(groupKeyIterator, numKeys, numFunctions, resultStoredTypes), null);
      sortedRows.add(row);
      idx++;
    }

    T reusable = null;
    while (groupKeyIterator.hasNext()) {
      idx++;
      // TODO: allocate new array row only if row enters set
      T row = decorate.apply(getRow(groupKeyIterator, numKeys, numFunctions, resultStoredTypes), reusable);
      if (comparator.compare(sortedRows.peek(), row) < 0) {
        reusable = sortedRows.poll();
        sortedRows.offer(row);
      } else {
        reusable = row;
      }
    }

    _rowsProcessed = idx;

    int resultSize = sortedRows.size();
    ArrayList<Object[]> result = new ArrayList<>(sortedRows.size());
    for (int i = resultSize - 1; i >= 0; i--) {
      result.add(unwrap.apply(sortedRows.poll()));
    }
    // reverse priority queue order because comparators are reversed
    Collections.reverse(result);
    return result;
  }

  private SortedRow getSortedRow(Object[] row, int numCollations, @Nullable SortedRow reusable) {
    if (reusable == null) {
      reusable = new SortedRow(row, new Object[numCollations]);
    } else {
      reusable._row = row;
    }
    // Only rejected or evicted entries are reused; never change a row or cached key while it is in the heap.
    Arrays.fill(reusable._sortKeys, UNINITIALIZED_SORT_VALUE);
    return reusable;
  }

  private void cacheSortValue(SortedRow row, int sortIndex, int columnIndex,
      @Nullable AggregationFunction aggFunction) {
    if (row._sortKeys[sortIndex] == UNINITIALIZED_SORT_VALUE) {
      Object value = row._row[columnIndex];
      // Like SSE, compare native final objects before output conversion (e.g. BigDecimal, SerializedHLL).
      // Extract lazily and retain the intermediate row for merging. Cache null results as well as non-null results.
      row._sortKeys[sortIndex] = aggFunction != null ? aggFunction.extractFinalResult(value) : value;
    }
  }

  /// Query-local heap entry caching ORDER BY values. Its row and cache can be reset only outside the heap.
  private static final class SortedRow {
    private Object[] _row;
    private final Object[] _sortKeys;

    private SortedRow(Object[] row, Object[] sortKeys) {
      _row = row;
      _sortKeys = sortKeys;
    }
  }

  /// Get aggregation result limited to `maxRows` rows.
  public List<Object[]> getResult(int maxRows) {
    int numGroups = Math.min(_groupIdGenerator.getNumGroups(), maxRows);
    if (numGroups == 0) {
      return List.of();
    }

    List<Object[]> rows = new ArrayList<>(numGroups);
    int numKeys = _groupKeyIds.length;
    int numFunctions = _aggFunctions.length;
    ColumnDataType[] resultStoredTypes = _resultSchema.getStoredColumnDataTypes();
    Iterator<GroupIdGenerator.GroupKey> groupKeyIterator =
        _groupIdGenerator.getGroupKeyIterator(numKeys + numFunctions);

    int idx = 0;
    while (groupKeyIterator.hasNext() && idx < numGroups) {
      Object[] row = getRow(groupKeyIterator, numKeys, numFunctions, resultStoredTypes);
      rows.add(row);
      idx++;
    }
    if (groupKeyIterator.hasNext()) {
      _rowsProcessed = idx + 1;
    }
    return rows;
  }

  private Object[] getRow(Iterator<GroupIdGenerator.GroupKey> groupKeyIterator, int numKeys, int numFunctions,
      ColumnDataType[] resultStoredTypes) {
    GroupIdGenerator.GroupKey groupKey = groupKeyIterator.next();
    int groupId = groupKey._groupId;
    Object[] row = groupKey._row;
    int columnId = numKeys;
    for (int i = 0; i < numFunctions; i++) {
      row[columnId++] = getResultValue(i, groupId);
    }
    // Convert the results from AggregationFunction to the desired type
    TypeUtils.convertRow(row, resultStoredTypes);
    return row;
  }

  private Object getResultValue(int functionId, int groupId) {
    AggregationFunction aggFunction = _aggFunctions[functionId];
    switch (_aggType) {
      case LEAF: {
        Object intermediateResult = aggFunction.extractGroupByResult(_aggregateResultHolders[functionId], groupId);
        return _leafReturnFinalResult ? aggFunction.extractFinalResult(intermediateResult) : intermediateResult;
      }
      case INTERMEDIATE:
        return _mergeResultHolder.get(groupId)[functionId];
      case FINAL: {
        Object mergedResult = _mergeResultHolder.get(groupId)[functionId];
        return _leafReturnFinalResult && mergedResult != null
            ? mergedResult
            : aggFunction.extractFinalResult(mergedResult);
      }
      case DIRECT: {
        Object intermediateResult = aggFunction.extractGroupByResult(_aggregateResultHolders[functionId], groupId);
        return aggFunction.extractFinalResult(intermediateResult);
      }
      default:
        throw new IllegalStateException("Unsupported aggType: " + _aggType);
    }
  }

  public int getNumGroups() {
    return _groupIdGenerator.getNumGroups();
  }

  public int getRowsProcessed() {
    return _rowsProcessed;
  }

  @VisibleForTesting
  void setMaxGroupIdsPerBatch(int maxGroupIdsPerBatch) {
    Preconditions.checkArgument(maxGroupIdsPerBatch > 0, "maxGroupIdsPerBatch must be positive");
    _maxGroupIdsPerBatch = maxGroupIdsPerBatch;
  }

  public boolean isNumGroupsLimitReached() {
    return _groupIdGenerator.getNumGroups() == _numGroupsLimit;
  }

  private void processAggregate(MseBlock.Data block) {
    if (_isMvKey != null) {
      processMvAggregate(block);
    } else if (_maxFilterArgId < 0) {
      processAggregateWithoutFilter(block);
    } else {
      processAggregateWithFilter(block);
    }
  }

  private void processAggregateWithoutFilter(MseBlock.Data block) {
    int[] intKeys = generateGroupByKeys(block);
    int numGroups = _groupIdGenerator.getNumGroups();
    for (int i = 0; i < _aggFunctions.length; i++) {
      AggregationFunction aggFunction = _aggFunctions[i];
      Map<ExpressionContext, BlockValSet> blockValSetMap = AggregateOperator.getBlockValSetMap(aggFunction, block);
      GroupByResultHolder groupByResultHolder = _aggregateResultHolders[i];
      groupByResultHolder.ensureCapacity(numGroups);
      aggFunction.aggregateGroupBySV(block.getNumRows(), intKeys, groupByResultHolder, blockValSetMap);
    }
  }

  private void processAggregateWithFilter(MseBlock.Data block) {
    // In the first loop, generate all the group keys, cache the matching rows
    int[] intKeys = _filteredAggregationsSkipEmptyGroups ? null : generateGroupByKeys(block);
    RoaringBitmap[] matchedBitmaps = new RoaringBitmap[_maxFilterArgId + 1];
    int[] numMatchedRowsArray = new int[_maxFilterArgId + 1];
    int[][] filteredIntKeysArray = new int[_maxFilterArgId + 1][];
    for (int filterArgId : _filterArgIds) {
      if (filterArgId < 0) {
        // No filter for this aggregation function
        if (intKeys == null) {
          intKeys = generateGroupByKeys(block);
        }
      } else {
        // Need to filter the block before aggregation
        if (matchedBitmaps[filterArgId] == null) {
          RoaringBitmap matchedBitmap = AggregateOperator.getMatchedBitmap(block, filterArgId);
          matchedBitmaps[filterArgId] = matchedBitmap;
          int numMatchedRows = matchedBitmap.getCardinality();
          numMatchedRowsArray[filterArgId] = numMatchedRows;
          filteredIntKeysArray[filterArgId] = generateGroupByKeys(block, numMatchedRows, matchedBitmap);
        }
      }
    }

    // In the second loop, aggregate the values
    int numGroups = _groupIdGenerator.getNumGroups();
    for (int i = 0; i < _aggFunctions.length; i++) {
      AggregationFunction aggFunction = _aggFunctions[i];
      GroupByResultHolder groupByResultHolder = _aggregateResultHolders[i];
      groupByResultHolder.ensureCapacity(numGroups);
      int filterArgId = _filterArgIds[i];
      if (filterArgId < 0) {
        Map<ExpressionContext, BlockValSet> blockValSetMap = AggregateOperator.getBlockValSetMap(aggFunction, block);
        aggFunction.aggregateGroupBySV(block.getNumRows(), intKeys, groupByResultHolder, blockValSetMap);
      } else {
        Map<ExpressionContext, BlockValSet> blockValSetMap =
            AggregateOperator.getFilteredBlockValSetMap(aggFunction, block, numMatchedRowsArray[filterArgId],
                matchedBitmaps[filterArgId]);
        aggFunction.aggregateGroupBySV(numMatchedRowsArray[filterArgId], filteredIntKeysArray[filterArgId],
            groupByResultHolder, blockValSetMap);
      }
    }
  }

  private void processMerge(MseBlock.Data block, boolean fromSpill) {
    int[] groupByKeys = generateGroupByKeys(block);
    int numFunctions = _aggFunctions.length;
    Object[][] intermediateResults = new Object[numFunctions][];
    // Serialized custom object intermediate results are merged straight from the data block (see mergeSerialized).
    DataBlock[] serializedResults = new DataBlock[numFunctions];
    int[] serializedResultColIds = new int[numFunctions];
    for (int i = 0; i < numFunctions; i++) {
      int colId = fromSpill ? _groupKeyIds.length + i : AggregateOperator.getIntermediateResultColId(_aggFunctions[i]);
      if (!_leafReturnFinalResult) {
        serializedResults[i] = AggregateOperator.getSerializedIntermediateResults(block, colId);
      }
      if (serializedResults[i] != null) {
        serializedResultColIds[i] = colId;
      } else {
        intermediateResults[i] = AggregateOperator.getIntermediateResults(_aggFunctions[i], block, colId);
      }
    }
    int numRows = groupByKeys.length;
    if (_leafReturnFinalResult) {
      for (int i = 0; i < numRows; i++) {
        int groupByKey = groupByKeys[i];
        if (groupByKey == GroupKeyGenerator.INVALID_ID) {
          continue;
        }
        Object[] mergedResults;
        if (_mergeResultHolder.size() == groupByKey) {
          mergedResults = new Object[numFunctions];
          _mergeResultHolder.add(mergedResults);
        } else {
          mergedResults = _mergeResultHolder.get(groupByKey);
        }
        for (int j = 0; j < numFunctions; j++) {
          mergedResults[j] =
              AggregationFunctionUtils.mergeFinalResult(_aggFunctions[j], mergedResults[j], intermediateResults[j][i]);
        }
      }
    } else {
      for (int i = 0; i < numRows; i++) {
        int groupByKey = groupByKeys[i];
        if (groupByKey == GroupKeyGenerator.INVALID_ID) {
          continue;
        }
        Object[] mergedResults;
        if (_mergeResultHolder.size() == groupByKey) {
          mergedResults = new Object[numFunctions];
          _mergeResultHolder.add(mergedResults);
        } else {
          mergedResults = _mergeResultHolder.get(groupByKey);
        }
        for (int j = 0; j < numFunctions; j++) {
          DataBlock serialized = serializedResults[j];
          mergedResults[j] = serialized != null
              ? AggregationFunctionUtils.mergeSerialized(_aggFunctions[j], mergedResults[j],
                  serialized.getCustomObject(i, serializedResultColIds[j]))
              : AggregationFunctionUtils.merge(_aggFunctions[j], mergedResults[j], intermediateResults[j][i]);
        }
      }
    }
  }

  /// Creates the group by key for each row. Converts the key into a 0-index based int value that can be used by
  /// GroupByAggregationResultHolders used in v1 aggregations.
  private int[] generateGroupByKeys(MseBlock.Data block) {
    return block.isRowHeap()
        ? generateGroupByKeys(block.asRowHeap().getRows())
        : generateGroupByKeys(block.asSerialized().getDataBlock());
  }

  private int[] generateGroupByKeys(List<Object[]> rows) {
    int numRows = rows.size();
    int[] intKeys = new int[numRows];
    int numKeys = _groupKeyIds.length;
    if (numKeys == 1) {
      int groupKeyId = _groupKeyIds[0];
      for (int i = 0; i < numRows; i++) {
        intKeys[i] = _groupIdGenerator.getGroupId(rows.get(i)[groupKeyId]);
      }
    } else {
      Object[] key = new Object[numKeys];
      for (int i = 0; i < numRows; i++) {
        Object[] row = rows.get(i);
        for (int j = 0; j < numKeys; j++) {
          key[j] = row[_groupKeyIds[j]];
        }
        intKeys[i] = _groupIdGenerator.getGroupId(key);
      }
    }
    return intKeys;
  }

  private int[] generateGroupByKeys(DataBlock dataBlock) {
    int numRows = dataBlock.getNumberOfRows();
    int[] intKeys = new int[numRows];
    int numKeys = _groupKeyIds.length;
    if (numKeys == 1) {
      Object[] keys = DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[0]);
      for (int i = 0; i < numRows; i++) {
        intKeys[i] = _groupIdGenerator.getGroupId(keys[i]);
      }
    } else {
      Object[][] columns = new Object[numKeys][];
      for (int i = 0; i < numKeys; i++) {
        columns[i] = DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[i]);
      }
      Object[] key = new Object[numKeys];
      for (int rowId = 0; rowId < numRows; rowId++) {
        for (int i = 0; i < numKeys; i++) {
          key[i] = columns[i][rowId];
        }
        intKeys[rowId] = _groupIdGenerator.getGroupId(key);
      }
    }
    return intKeys;
  }

  /// Creates the group by key for each row. Converts the key into a 0-index based int value that can be used by
  /// GroupByAggregationResultHolders used in v1 aggregations.
  private int[] generateGroupByKeys(MseBlock.Data block, int numMatchedRows, RoaringBitmap matchedBitmap) {
    return block.isRowHeap()
        ? generateGroupByKeys(block.asRowHeap().getRows(), numMatchedRows, matchedBitmap)
        : generateGroupByKeys(block.asSerialized().getDataBlock(), numMatchedRows, matchedBitmap);
  }

  private int[] generateGroupByKeys(List<Object[]> rows, int numMatchedRows, RoaringBitmap matchedBitmap) {
    int[] intKeys = new int[numMatchedRows];
    int numKeys = _groupKeyIds.length;
    PeekableIntIterator iterator = matchedBitmap.getIntIterator();
    if (numKeys == 1) {
      int groupKeyId = _groupKeyIds[0];
      for (int i = 0; i < numMatchedRows; i++) {
        intKeys[i] = _groupIdGenerator.getGroupId(rows.get(iterator.next())[groupKeyId]);
      }
    } else {
      Object[] key = new Object[numKeys];
      for (int i = 0; i < numMatchedRows; i++) {
        int rowId = iterator.next();
        Object[] row = rows.get(rowId);
        for (int j = 0; j < numKeys; j++) {
          key[j] = row[_groupKeyIds[j]];
        }
        intKeys[i] = _groupIdGenerator.getGroupId(key);
      }
    }
    return intKeys;
  }

  private int[] generateGroupByKeys(DataBlock dataBlock, int numMatchedRows, RoaringBitmap matchedBitmap) {
    int[] intKeys = new int[numMatchedRows];
    int numKeys = _groupKeyIds.length;
    if (numKeys == 1) {
      Object[] keys = DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[0], numMatchedRows, matchedBitmap);
      for (int i = 0; i < numMatchedRows; i++) {
        intKeys[i] = _groupIdGenerator.getGroupId(keys[i]);
      }
    } else {
      Object[][] columns = new Object[numKeys][];
      for (int i = 0; i < numKeys; i++) {
        columns[i] = DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[i], numMatchedRows, matchedBitmap);
      }
      Object[] key = new Object[numKeys];
      for (int rowId = 0; rowId < numMatchedRows; rowId++) {
        for (int i = 0; i < numKeys; i++) {
          key[i] = columns[i][rowId];
        }
        intKeys[rowId] = _groupIdGenerator.getGroupId(key);
      }
    }
    return intKeys;
  }

  /// Aggregates a block in MV mode. A row creates one group id for each combination of its MV key elements, so a few
  /// rows can create a very large number of group ids. When a block needs more than [#_maxGroupIdsPerBatch] group ids,
  /// the block is processed in batches of at most that many group ids, and termination is checked after each batch.
  private void processMvAggregate(MseBlock.Data block) {
    if (!processMvBatch(block, null, null)) {
      processMvAggregateInBatches(block);
    }
  }

  /// Splits the rows of `block` into batches of at most [#_maxGroupIdsPerBatch] group ids and aggregates each batch. A
  /// row with more combinations than one batch holds is split into ranges of combinations, and each range goes into its
  /// own batch. This is correct because a row that adds its values to the groups of two ranges gives the same result
  /// as a row that adds them to the groups of both ranges at once.
  ///
  /// When only the rows that match a filter create group ids (see [#getRowsWithGroups(MseBlock.Data)]), the batches
  /// contain only those rows.
  private void processMvAggregateInBatches(MseBlock.Data block) {
    RowHeapDataBlock rowHeap = block.asRowHeap();
    DataSchema dataSchema = rowHeap.getDataSchema();
    AggregationFunction[] aggFunctions = rowHeap.getAggFunctions();
    List<Object[]> rows = rowHeap.getRows();
    RoaringBitmap rowsWithGroups = getRowsWithGroups(rowHeap);
    List<Object[]> batchRows = new ArrayList<>();
    IntArrayList batchFroms = new IntArrayList();
    IntArrayList batchTos = new IntArrayList();
    int batchSize = 0;
    int numRows = rows.size();
    for (int rowId = 0; rowId < numRows; rowId++) {
      if (rowsWithGroups != null && !rowsWithGroups.contains(rowId)) {
        continue;
      }
      Object[] row = rows.get(rowId);
      int numCombinations = countMvCombinations(row);
      int from = 0;
      while (from < numCombinations) {
        int to = from + Math.min(numCombinations - from, _maxGroupIdsPerBatch - batchSize);
        batchRows.add(row);
        batchFroms.add(from);
        batchTos.add(to);
        batchSize += to - from;
        from = to;
        if (batchSize == _maxGroupIdsPerBatch) {
          processMvBatchAndCheckTermination(new RowHeapDataBlock(batchRows, dataSchema, aggFunctions), batchFroms,
              batchTos);
          batchRows = new ArrayList<>();
          batchFroms.clear();
          batchTos.clear();
          batchSize = 0;
        }
      }
    }
    if (!batchRows.isEmpty()) {
      processMvBatchAndCheckTermination(new RowHeapDataBlock(batchRows, dataSchema, aggFunctions), batchFroms,
          batchTos);
    }
  }

  /// Returns the rows of `block` that create group ids, or `null` when every row creates group ids.
  ///
  /// When [#_filteredAggregationsSkipEmptyGroups] is set and every aggregation has a filter, a row creates group ids
  /// only when it matches at least one of the filters. The other rows do not change the result, so the batches skip
  /// them. This also keeps a row that matches no filter from causing an overflow error when its combinations are
  /// counted.
  @Nullable
  private RoaringBitmap getRowsWithGroups(MseBlock.Data block) {
    if (!_filteredAggregationsSkipEmptyGroups || _maxFilterArgId < 0) {
      return null;
    }
    RoaringBitmap rowsWithGroups = new RoaringBitmap();
    boolean[] seen = new boolean[_maxFilterArgId + 1];
    for (int filterArgId : _filterArgIds) {
      if (filterArgId < 0) {
        return null;
      }
      if (!seen[filterArgId]) {
        seen[filterArgId] = true;
        rowsWithGroups.or(AggregateOperator.getMatchedBitmap(block, filterArgId));
      }
    }
    return rowsWithGroups;
  }

  private void processMvBatchAndCheckTermination(MseBlock.Data batch, IntArrayList froms, IntArrayList tos) {
    boolean processed = processMvBatch(batch, froms.toIntArray(), tos.toIntArray());
    assert processed;
    QueryThreadContext.checkTerminationAndSampleUsage(MV_AGGREGATE_SCOPE);
  }

  /// Aggregates `block` in MV mode.
  ///
  /// @param froms for each row of `block`, the first combination of its MV key elements to aggregate, or `null` for
  ///              every combination of every row
  /// @param tos for each row of `block`, the end (exclusive) of its combinations to aggregate, or `null`
  /// @return `false`, with no aggregation done, when `froms` is `null` and the block needs more than
  ///         [#_maxGroupIdsPerBatch] group ids
  private boolean processMvBatch(MseBlock.Data block, @Nullable int[] froms, @Nullable int[] tos) {
    return _maxFilterArgId < 0 ? processMvAggregateWithoutFilter(block, froms, tos)
        : processMvAggregateWithFilter(block, froms, tos);
  }

  private boolean processMvAggregateWithoutFilter(MseBlock.Data block, @Nullable int[] froms, @Nullable int[] tos) {
    int[][] mvKeys = generateMvGroupByKeys(block, null, froms, tos);
    if (mvKeys == null) {
      return false;
    }
    int numGroups = _groupIdGenerator.getNumGroups();
    for (int i = 0; i < _aggFunctions.length; i++) {
      AggregationFunction aggFunction = _aggFunctions[i];
      Map<ExpressionContext, BlockValSet> blockValSetMap = AggregateOperator.getBlockValSetMap(aggFunction, block);
      GroupByResultHolder groupByResultHolder = _aggregateResultHolders[i];
      groupByResultHolder.ensureCapacity(numGroups);
      aggFunction.aggregateGroupByMV(block.getNumRows(), mvKeys, groupByResultHolder, blockValSetMap);
    }
    return true;
  }

  /// The MV counterpart of [#processAggregateWithFilter(MseBlock.Data)]: a filtered aggregation receives the group
  /// ids of the matched rows only, in matched order.
  ///
  /// Each row gets its group ids once, and the filtered aggregations share these arrays, so the bound of
  /// [#_maxGroupIdsPerBatch] applies to the block and not to each filter. When only the rows that match a filter
  /// create group ids (see [#getRowsWithGroups(MseBlock.Data)]), only the rows that match at least one filter get
  /// group ids.
  private boolean processMvAggregateWithFilter(MseBlock.Data block, @Nullable int[] froms, @Nullable int[] tos) {
    RoaringBitmap[] matchedBitmaps = new RoaringBitmap[_maxFilterArgId + 1];
    boolean allRowsHaveGroups = !_filteredAggregationsSkipEmptyGroups;
    for (int filterArgId : _filterArgIds) {
      if (filterArgId < 0) {
        allRowsHaveGroups = true;
      } else if (matchedBitmaps[filterArgId] == null) {
        matchedBitmaps[filterArgId] = AggregateOperator.getMatchedBitmap(block, filterArgId);
      }
    }
    RoaringBitmap rowsWithGroups = null;
    if (!allRowsHaveGroups) {
      rowsWithGroups = new RoaringBitmap();
      for (RoaringBitmap matchedBitmap : matchedBitmaps) {
        if (matchedBitmap != null) {
          rowsWithGroups.or(matchedBitmap);
        }
      }
    }
    // For each row in rowsWithGroups (every row when it is null), in order, its group ids
    int[][] mvKeys = generateMvGroupByKeys(block, rowsWithGroups, froms, tos);
    if (mvKeys == null) {
      return false;
    }

    int[][][] filteredMvKeysArray = new int[_maxFilterArgId + 1][][];
    int numGroups = _groupIdGenerator.getNumGroups();
    for (int i = 0; i < _aggFunctions.length; i++) {
      AggregationFunction aggFunction = _aggFunctions[i];
      GroupByResultHolder groupByResultHolder = _aggregateResultHolders[i];
      groupByResultHolder.ensureCapacity(numGroups);
      int filterArgId = _filterArgIds[i];
      if (filterArgId < 0) {
        // rowsWithGroups is null here, so mvKeys has every row
        Map<ExpressionContext, BlockValSet> blockValSetMap = AggregateOperator.getBlockValSetMap(aggFunction, block);
        aggFunction.aggregateGroupByMV(block.getNumRows(), mvKeys, groupByResultHolder, blockValSetMap);
      } else {
        RoaringBitmap matchedBitmap = matchedBitmaps[filterArgId];
        int[][] filteredMvKeys = filteredMvKeysArray[filterArgId];
        if (filteredMvKeys == null) {
          filteredMvKeys = selectMvKeys(mvKeys, rowsWithGroups, matchedBitmap);
          filteredMvKeysArray[filterArgId] = filteredMvKeys;
        }
        Map<ExpressionContext, BlockValSet> blockValSetMap =
            AggregateOperator.getFilteredBlockValSetMap(aggFunction, block, filteredMvKeys.length, matchedBitmap);
        aggFunction.aggregateGroupByMV(filteredMvKeys.length, filteredMvKeys, groupByResultHolder, blockValSetMap);
      }
    }
    return true;
  }

  /// Returns the group ids of the rows in `matchedBitmap`, in order. The arrays are the ones of `mvKeys`, not copies.
  ///
  /// @param mvKeys for each row in `rowsWithGroups`, in order, its group ids
  /// @param rowsWithGroups the rows of `mvKeys`, or `null` for every row of the block. It contains `matchedBitmap`.
  private static int[][] selectMvKeys(int[][] mvKeys, @Nullable RoaringBitmap rowsWithGroups,
      RoaringBitmap matchedBitmap) {
    int[][] selected = new int[matchedBitmap.getCardinality()][];
    PeekableIntIterator iterator = matchedBitmap.getIntIterator();
    for (int i = 0; i < selected.length; i++) {
      int rowId = iterator.next();
      selected[i] = mvKeys[rowsWithGroups == null ? rowId : rowsWithGroups.rank(rowId) - 1];
    }
    return selected;
  }

  /// Creates the group ids of each row in MV mode: one id per combination of the row's MV key elements.
  ///
  /// @param matchedBitmap the rows to read, or `null` for every row of the block
  /// @param froms for each row of the block (not only the matched rows), the first combination to create, or `null`
  ///              for every combination
  /// @param tos for each row of the block, the end (exclusive) of the combinations to create, or `null`
  /// @return for each selected row, in order, its group ids ([GroupIdGenerator#INVALID_ID] when the groups limit is
  ///         reached), or an empty array when one of its MV keys is an empty array. Returns `null`, before any group id
  ///         is created, when `froms` is `null` and the rows need more than [#_maxGroupIdsPerBatch] group ids.
  @Nullable
  private int[][] generateMvGroupByKeys(MseBlock.Data block, @Nullable RoaringBitmap matchedBitmap,
      @Nullable int[] froms, @Nullable int[] tos) {
    int numKeys = _groupKeyIds.length;
    int numRows = matchedBitmap == null ? block.getNumRows() : matchedBitmap.getCardinality();
    Object[][] columns = new Object[numKeys][];
    if (block.isRowHeap()) {
      List<Object[]> rows = block.asRowHeap().getRows();
      for (int i = 0; i < numKeys; i++) {
        columns[i] = new Object[numRows];
      }
      if (matchedBitmap == null) {
        for (int rowId = 0; rowId < numRows; rowId++) {
          Object[] row = rows.get(rowId);
          for (int i = 0; i < numKeys; i++) {
            columns[i][rowId] = row[_groupKeyIds[i]];
          }
        }
      } else {
        PeekableIntIterator iterator = matchedBitmap.getIntIterator();
        for (int matchedRowId = 0; matchedRowId < numRows; matchedRowId++) {
          Object[] row = rows.get(iterator.next());
          for (int i = 0; i < numKeys; i++) {
            columns[i][matchedRowId] = row[_groupKeyIds[i]];
          }
        }
      }
    } else {
      DataBlock dataBlock = block.asSerialized().getDataBlock();
      for (int i = 0; i < numKeys; i++) {
        columns[i] = matchedBitmap == null
            ? DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[i])
            : DataBlockExtractUtils.extractKey(dataBlock, _groupKeyIds[i], numRows, matchedBitmap);
      }
    }

    if (froms == null) {
      // Bound the number of group ids before creating any of them.
      long numGroupIds = 0;
      for (int rowId = 0; rowId < numRows; rowId++) {
        numGroupIds += countMvCombinations(columns, rowId);
        if (numGroupIds > _maxGroupIdsPerBatch) {
          return null;
        }
      }
    }

    int[][] mvKeys = new int[numRows][];
    Object[][] elements = new Object[numKeys][];
    Object[] key = numKeys > 1 ? new Object[numKeys] : null;
    if (froms == null) {
      for (int rowId = 0; rowId < numRows; rowId++) {
        mvKeys[rowId] = getMvGroupIds(columns, rowId, elements, key, 0, -1);
      }
    } else {
      assert tos != null;
      PeekableIntIterator iterator = matchedBitmap != null ? matchedBitmap.getIntIterator() : null;
      for (int rowId = 0; rowId < numRows; rowId++) {
        int blockRowId = iterator != null ? iterator.next() : rowId;
        mvKeys[rowId] = getMvGroupIds(columns, rowId, elements, key, froms[blockRowId], tos[blockRowId]);
      }
    }
    return mvKeys;
  }

  private int countMvKeys() {
    int numMvKeys = 0;
    for (boolean isMvKey : _isMvKey) {
      if (isMvKey) {
        numMvKeys++;
      }
    }
    return numMvKeys;
  }

  /// Returns the number of combinations of the MV key elements of one row of `columns`, 0 when one of its MV keys is an
  /// empty array.
  private int countMvCombinations(Object[][] columns, int rowId) {
    // An empty MV key gives no combination, so look for one before multiplying, which can overflow
    for (int i = 0; i < columns.length; i++) {
      if (_isMvKey[i] && MvKeyExpander.numElements(columns[i][rowId]) == 0) {
        return 0;
      }
    }
    int numCombinations = 1;
    for (int i = 0; i < columns.length; i++) {
      if (_isMvKey[i]) {
        numCombinations = multiplyCombinations(numCombinations, MvKeyExpander.numElements(columns[i][rowId]));
      }
    }
    return numCombinations;
  }

  /// Returns the number of combinations of the MV key elements of an input row, 0 when one of its MV keys is an empty
  /// array.
  private int countMvCombinations(Object[] row) {
    // An empty MV key gives no combination, so look for one before multiplying, which can overflow
    for (int i = 0; i < _groupKeyIds.length; i++) {
      if (_isMvKey[i] && MvKeyExpander.numElements(row[_groupKeyIds[i]]) == 0) {
        return 0;
      }
    }
    int numCombinations = 1;
    for (int i = 0; i < _groupKeyIds.length; i++) {
      if (_isMvKey[i]) {
        numCombinations = multiplyCombinations(numCombinations, MvKeyExpander.numElements(row[_groupKeyIds[i]]));
      }
    }
    return numCombinations;
  }

  private int multiplyCombinations(int numCombinations, int numElements) {
    try {
      return Math.multiplyExact(numCombinations, numElements);
    } catch (ArithmeticException e) {
      throw QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED.asException(
          "Too many MV group key combinations in one row: more than " + Integer.MAX_VALUE + " for " + countMvKeys()
              + " MV keys", e);
    }
  }

  /// Returns the group ids of the combinations `[from, to)` of one row. The combinations are numbered as in the
  /// single-stage engine (`DictionaryBasedGroupKeyGenerator.getIntRawKeys`): the last key varies fastest, the first
  /// key slowest. This order is an implementation detail, not a contract: without ORDER BY, the groups that survive the
  /// groups limit are not defined.
  ///
  /// @param elements scratch storage for the elements of each MV key
  /// @param key scratch storage for a multi-column key, `null` when there is one key
  /// @param to the end (exclusive) of the combinations, or -1 for every combination
  private int[] getMvGroupIds(Object[][] columns, int rowId, Object[][] elements, @Nullable Object[] key, int from,
      int to) {
    int numKeys = columns.length;
    for (int i = 0; i < numKeys; i++) {
      if (_isMvKey[i]) {
        Object[] keyElements = MvKeyExpander.elements(columns[i][rowId]);
        if (keyElements.length == 0) {
          return NO_GROUP_IDS;
        }
        elements[i] = keyElements;
      }
    }
    // An empty MV key gives no combination, so multiply only after the check above, as the product can overflow
    int numCombinations = 1;
    for (int i = 0; i < numKeys; i++) {
      if (_isMvKey[i]) {
        numCombinations = multiplyCombinations(numCombinations, elements[i].length);
      }
    }
    int end = to < 0 ? numCombinations : to;
    int[] groupIds = new int[end - from];
    if (key == null) {
      // A single key, which is the MV key
      Object[] keyElements = elements[0];
      for (int j = from; j < end; j++) {
        groupIds[j - from] = _groupIdGenerator.getGroupId(keyElements[j]);
      }
      return groupIds;
    }
    for (int j = from; j < end; j++) {
      int remainder = j;
      for (int i = numKeys - 1; i >= 0; i--) {
        if (_isMvKey[i]) {
          Object[] keyElements = elements[i];
          int numElements = keyElements.length;
          key[i] = keyElements[remainder % numElements];
          remainder /= numElements;
        } else {
          key[i] = columns[i][rowId];
        }
      }
      groupIds[j - from] = _groupIdGenerator.getGroupId(key);
    }
    return groupIds;
  }
}
