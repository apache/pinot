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

import com.google.common.base.CaseFormat;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.OrderByExpressionContext;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.common.RowBasedBlockValueFetcher;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.BitmapDocIdSetOperator;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.ProjectionOperator;
import org.apache.pinot.core.operator.ProjectionOperatorUtils;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.blocks.results.SelectionResultsBlock;
import org.apache.pinot.core.operator.transform.TransformOperator;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.selection.SelectionOperatorUtils;
import org.apache.pinot.core.query.utils.OrderByComparatorFactory;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.datasource.OpenStructDataSource;
import org.apache.pinot.spi.query.QueryScanCostContext;
import org.roaringbitmap.RoaringBitmap;


/// Operator for selection order-by queries.
///
/// The operator uses a priority queue to sort the rows and return the top rows based on the order-by expressions.
///
/// It is optimized to fetch only the values needed for the ordering purpose and the final result:
///
/// - When all the output expressions are ordered, the operator fetches all the output expressions and insert them
///   into the priority queue because all the values are needed for ordering.
/// - Otherwise, the operator fetches only the order-by expressions and the virtual document id column and insert
///   them into the priority queue. After getting the top rows, the operator does a second round scan only on the
///   document ids for the top rows for the non-order-by output expressions. This optimization can significantly
///   reduce the scanning and improve the query performance when most/all of the output expressions are not ordered
///   (e.g. SELECT \* FROM table ORDER BY col).
public class SelectionOrderByOperator extends BaseOperator<SelectionResultsBlock> {
  private static final String EXPLAIN_NAME = "SELECT_ORDERBY";

  private final IndexSegment _indexSegment;
  private final QueryContext _queryContext;
  private final boolean _nullHandlingEnabled;
  // Deduped order-by expressions followed by output expressions from SelectionOperatorUtils.extractExpressions()
  private final List<ExpressionContext> _expressions;
  private final BaseProjectOperator<?> _projectOperator;
  private final List<OrderByExpressionContext> _orderByExpressions;
  private final ColumnContext[] _orderByColumnContexts;
  private final int _numRowsToKeep;
  private final Comparator<Object[]> _comparator;
  private final PriorityQueue<Object[]> _rows;

  private boolean _deferTextScoreProjection;
  private int _numDocsScanned = 0;
  private long _numEntriesScannedPostFilter = 0;

  public SelectionOrderByOperator(IndexSegment indexSegment, QueryContext queryContext,
      List<ExpressionContext> expressions, BaseProjectOperator<?> projectOperator) {
    _indexSegment = indexSegment;
    _queryContext = queryContext;
    _nullHandlingEnabled = queryContext.isNullHandlingEnabled();
    _expressions = expressions;
    _projectOperator = projectOperator;

    _orderByExpressions = queryContext.getOrderByExpressions();
    assert _orderByExpressions != null;
    int numOrderByExpressions = _orderByExpressions.size();
    _orderByColumnContexts = new ColumnContext[numOrderByExpressions];
    for (int i = 0; i < numOrderByExpressions; i++) {
      ExpressionContext expression = _orderByExpressions.get(i).getExpression();
      _orderByColumnContexts[i] = _projectOperator.getResultColumnContext(expression);
    }

    _numRowsToKeep = queryContext.getOffset() + queryContext.getLimit();
    _comparator =
        OrderByComparatorFactory.getComparator(_orderByExpressions, _orderByColumnContexts, _nullHandlingEnabled);
    _rows = new PriorityQueue<>(Math.min(_numRowsToKeep, SelectionOperatorUtils.MAX_ROW_HOLDER_INITIAL_CAPACITY),
        _comparator.reversed());
  }

  @Override
  public String toExplainString() {
    StringBuilder stringBuilder = new StringBuilder(EXPLAIN_NAME).append("(selectList:");
    if (!_expressions.isEmpty()) {
      stringBuilder.append(_expressions.get(0));
      for (int i = 1; i < _expressions.size(); i++) {
        stringBuilder.append(", ").append(_expressions.get(i));
      }
    }
    return stringBuilder.append(')').toString();
  }

  @Override
  protected String getExplainName() {
    return CaseFormat.UPPER_UNDERSCORE.to(CaseFormat.UPPER_CAMEL, EXPLAIN_NAME);
  }

  @Override
  protected void explainAttributes(ExplainAttributeBuilder attributeBuilder) {
    super.explainAttributes(attributeBuilder);
    if (_expressions.isEmpty()) {
      return;
    }
    attributeBuilder.putStringList("selectList",
        _expressions.stream().map(ExpressionContext::toString).collect(Collectors.toList()));
  }

  @Override
  protected SelectionResultsBlock getNextBlock() {
    if (_expressions.size() == _orderByExpressions.size()) {
      return computeAllOrdered();
    } else {
      return computePartiallyOrdered();
    }
  }

  /// Helper method to compute the result when all the output expressions are ordered.
  private SelectionResultsBlock computeAllOrdered() {
    int numExpressions = _expressions.size();

    // Fetch all the expressions and insert them into the priority queue
    BlockValSet[] blockValSets = new BlockValSet[numExpressions];
    int numColumnsProjected = _projectOperator.getNumColumnsProjected();
    ValueBlock valueBlock;
    while ((valueBlock = _projectOperator.nextBlock()) != null) {
      for (int i = 0; i < numExpressions; i++) {
        ExpressionContext expression = _expressions.get(i);
        blockValSets[i] = valueBlock.getBlockValueSet(expression);
      }
      RowBasedBlockValueFetcher blockValueFetcher = new RowBasedBlockValueFetcher(blockValSets);
      int numDocsFetched = valueBlock.getNumDocs();
      if (_nullHandlingEnabled) {
        RoaringBitmap[] nullBitmaps = new RoaringBitmap[numExpressions];
        for (int i = 0; i < numExpressions; i++) {
          nullBitmaps[i] = blockValSets[i].getNullBitmap();
        }
        for (int rowId = 0; rowId < numDocsFetched; rowId++) {
          // Note: Everytime blockValueFetcher.getRow is called, a new row instance is created.
          Object[] row = blockValueFetcher.getRow(rowId);
          for (int colId = 0; colId < numExpressions; colId++) {
            if (nullBitmaps[colId] != null && nullBitmaps[colId].contains(rowId)) {
              row[colId] = null;
            }
          }
          SelectionOperatorUtils.addToPriorityQueue(row, _rows, _numRowsToKeep);
        }
      } else {
        for (int i = 0; i < numDocsFetched; i++) {
          SelectionOperatorUtils.addToPriorityQueue(blockValueFetcher.getRow(i), _rows, _numRowsToKeep);
        }
      }
      _numDocsScanned += numDocsFetched;
      QueryScanCostContext scanCost = getScanCostContext();
      if (scanCost != null) {
        scanCost.addDocsScanned(numDocsFetched);
        scanCost.addEntriesScannedPostFilter((long) numDocsFetched * numColumnsProjected);
      }
    }
    _numEntriesScannedPostFilter = (long) _numDocsScanned * numColumnsProjected;

    // Create the data schema
    String[] columnNames = new String[numExpressions];
    DataSchema.ColumnDataType[] columnDataTypes = new DataSchema.ColumnDataType[numExpressions];
    for (int i = 0; i < numExpressions; i++) {
      columnNames[i] = _expressions.get(i).toString();
      columnDataTypes[i] = DataSchema.ColumnDataType.fromDataType(_orderByColumnContexts[i].getDataType(),
          _orderByColumnContexts[i].isSingleValue());
    }
    DataSchema dataSchema = new DataSchema(columnNames, columnDataTypes);

    return new SelectionResultsBlock(dataSchema, getSortedRows(), _comparator, _queryContext);
  }

  /// Helper method to compute the result when not all the output expressions are ordered.
  private SelectionResultsBlock computePartiallyOrdered() {
    int numExpressions = _expressions.size();
    int numOrderByExpressions = _orderByExpressions.size();

    // Fetch the order-by expressions and docIds and insert them into the priority queue
    BlockValSet[] blockValSets = new BlockValSet[numOrderByExpressions];
    int numColumnsProjected = _projectOperator.getNumColumnsProjected();
    ValueBlock valueBlock;
    while ((valueBlock = _projectOperator.nextBlock()) != null) {
      for (int i = 0; i < numOrderByExpressions; i++) {
        ExpressionContext expression = _orderByExpressions.get(i).getExpression();
        blockValSets[i] = valueBlock.getBlockValueSet(expression);
      }
      RowBasedBlockValueFetcher blockValueFetcher = new RowBasedBlockValueFetcher(blockValSets);
      int numDocsFetched = valueBlock.getNumDocs();
      int[] docIds = valueBlock.getDocIds();
      if (_nullHandlingEnabled) {
        RoaringBitmap[] nullBitmaps = new RoaringBitmap[numOrderByExpressions];
        for (int i = 0; i < numOrderByExpressions; i++) {
          nullBitmaps[i] = blockValSets[i].getNullBitmap();
        }
        for (int rowId = 0; rowId < numDocsFetched; rowId++) {
          Object[] row = new Object[numExpressions];
          blockValueFetcher.getRow(rowId, row, 0);
          row[numOrderByExpressions] = docIds[rowId];
          for (int colId = 0; colId < numOrderByExpressions; colId++) {
            if (nullBitmaps[colId] != null && nullBitmaps[colId].contains(rowId)) {
              row[colId] = null;
            }
          }
          SelectionOperatorUtils.addToPriorityQueue(row, _rows, _numRowsToKeep);
        }
      } else {
        for (int i = 0; i < numDocsFetched; i++) {
          // NOTE: We pre-allocate the complete row so that we can fill up the non-order-by output expression values
          // later
          //       without creating extra rows or re-constructing the priority queue. We can change the values in-place
          //       because the comparator only compare the values for the order-by expressions.
          Object[] row = new Object[numExpressions];
          blockValueFetcher.getRow(i, row, 0);
          row[numOrderByExpressions] = docIds[i];
          SelectionOperatorUtils.addToPriorityQueue(row, _rows, _numRowsToKeep);
        }
      }
      _numDocsScanned += numDocsFetched;
      QueryScanCostContext scanCost2 = getScanCostContext();
      if (scanCost2 != null) {
        scanCost2.addDocsScanned(numDocsFetched);
        scanCost2.addEntriesScannedPostFilter((long) numDocsFetched * numColumnsProjected);
      }
    }
    _numEntriesScannedPostFilter = (long) _numDocsScanned * numColumnsProjected;

    if (_deferTextScoreProjection) {
      DataSchema schema = deferredSchema();
      List<Object[]> rows = getSortedRows();
      for (Object[] row : rows) {
        row[1] = new TextScoreProjection.Candidate(this, (int) row[1]);
      }
      return new SelectionResultsBlock(schema, rows, _comparator, _queryContext);
    }
    DataSchema schema = projectRows(new ArrayList<>(_rows));
    return new SelectionResultsBlock(schema, getSortedRows(), _comparator, _queryContext);
  }

  boolean canDeferTextScoreProjection() {
    return _orderByExpressions.size() == 1 && _expressions.size() > 1
        && _expressions.subList(1, _expressions.size()).stream()
            .allMatch(expression -> expression.getType() == ExpressionContext.Type.IDENTIFIER);
  }

  void deferTextScoreProjection() {
    _deferTextScoreProjection = true;
  }

  /// All payload expressions are identifiers. Keep schema checks on losing segments without constructing a
  /// projection, opening dictionary readers, allocating MV buffers or triggering a custom projection's prefetch.
  private DataSchema deferredSchema() {
    int size = _expressions.size();
    String[] names = new String[size];
    DataSchema.ColumnDataType[] types = new DataSchema.ColumnDataType[size];
    names[0] = _expressions.get(0).toString();
    ColumnContext score = _orderByColumnContexts[0];
    types[0] = DataSchema.ColumnDataType.fromDataType(score.getDataType(), score.isSingleValue());
    for (int i = 1; i < size; i++) {
      ExpressionContext expression = _expressions.get(i);
      String column = expression.getIdentifier();
      DataSource source = _indexSegment.getDataSource(column, _queryContext.getSchema());
      // Match DataFetcher's validation, including virtual OPEN_STRUCT parents that have no forward reader.
      Preconditions.checkState(source instanceof OpenStructDataSource || source.getForwardIndex() != null,
          "Forward index disabled for column: %s, cannot create DataFetcher!", column);
      DataSourceMetadata metadata = source.getDataSourceMetadata();
      names[i] = expression.toString();
      types[i] = DataSchema.ColumnDataType.fromDataType(metadata.getDataType(), metadata.isSingleValue());
    }
    return new DataSchema(names, types);
  }

  /// Sort a shallow copy by document ID. Writes to the shared row arrays preserve their original rank order.
  DataSchema projectRows(List<Object[]> rowList) {
    int numExpressions = _expressions.size();
    int numOrderByExpressions = _orderByExpressions.size();
    int numRows = rowList.size();
    RoaringBitmap docIds = new RoaringBitmap();
    for (Object[] row : rowList) {
      int docId = (int) row[numOrderByExpressions];
      docIds.add(docId);
    }

    // Sort the rows with docIds to match the order of the bitmap (bitmap always returns values in ascending order)
    rowList.sort(Comparator.comparingInt(o -> (int) o[numOrderByExpressions]));

    // Construct a new TransformOperator to fetch the non-order-by expressions for the top rows
    List<ExpressionContext> nonOrderByExpressions = _expressions.subList(numOrderByExpressions, numExpressions);
    Set<String> columns = new HashSet<>();
    for (ExpressionContext expressionContext : nonOrderByExpressions) {
      expressionContext.getColumns(columns);
    }
    int numColumns = columns.size();
    Map<String, DataSource> dataSourceMap = new HashMap<>();
    for (String column : columns) {
      dataSourceMap.put(column, _indexSegment.getDataSource(column, _queryContext.getSchema()));
    }

    BitmapDocIdSetOperator docIdOperator = BitmapDocIdSetOperator.ascending(docIds, numRows);
    try (ProjectionOperator projectionOperator =
        ProjectionOperatorUtils.getProjectionOperator(dataSourceMap, docIdOperator, _queryContext)) {
      TransformOperator transformOperator =
          new TransformOperator(_queryContext, projectionOperator, nonOrderByExpressions);

      // Fill the non-order-by expression values
      int numNonOrderByExpressions = nonOrderByExpressions.size();
      BlockValSet[] blockValSets = new BlockValSet[numNonOrderByExpressions];
      ValueBlock valueBlock;
      int rowBaseId = 0;
      while ((valueBlock = transformOperator.nextBlock()) != null) {
        for (int i = 0; i < numNonOrderByExpressions; i++) {
          ExpressionContext expression = nonOrderByExpressions.get(i);
          blockValSets[i] = valueBlock.getBlockValueSet(expression);
        }
        RowBasedBlockValueFetcher blockValueFetcher = new RowBasedBlockValueFetcher(blockValSets);
        int numDocsFetched = valueBlock.getNumDocs();
        for (int i = 0; i < numDocsFetched; i++) {
          blockValueFetcher.getRow(i, rowList.get(rowBaseId + i), numOrderByExpressions);
        }
        if (_nullHandlingEnabled) {
          RoaringBitmap[] nullBitmaps = new RoaringBitmap[numNonOrderByExpressions];
          for (int i = 0; i < numNonOrderByExpressions; i++) {
            nullBitmaps[i] = blockValSets[i].getNullBitmap();
          }
          for (int i = 0; i < numDocsFetched; i++) {
            Object[] values = rowList.get(rowBaseId + i);
            for (int colId = 0; colId < numNonOrderByExpressions; colId++) {
              if (nullBitmaps[colId] != null && nullBitmaps[colId].contains(i)) {
                int valueColId = numOrderByExpressions + colId;
                values[valueColId] = null;
              }
            }
          }
        }
        // Charge the same physical payload reads to execution statistics and the live scan limit in both modes.
        long entries = (long) numDocsFetched * numColumns;
        _numEntriesScannedPostFilter += entries;
        QueryScanCostContext scanCost = getScanCostContext();
        if (scanCost != null) {
          scanCost.addEntriesScannedPostFilter(entries);
        }
        rowBaseId += numDocsFetched;
      }
      Preconditions.checkState(rowBaseId == numRows, "Expected %s projected rows, got %s", numRows, rowBaseId);

      // Create the data schema
      String[] columnNames = new String[numExpressions];
      DataSchema.ColumnDataType[] columnDataTypes = new DataSchema.ColumnDataType[numExpressions];
      for (int i = 0; i < numExpressions; i++) {
        columnNames[i] = _expressions.get(i).toString();
      }
      for (int i = 0; i < numOrderByExpressions; i++) {
        columnDataTypes[i] = DataSchema.ColumnDataType.fromDataType(_orderByColumnContexts[i].getDataType(),
            _orderByColumnContexts[i].isSingleValue());
      }
      for (int i = 0; i < numNonOrderByExpressions; i++) {
        ColumnContext columnContext = transformOperator.getResultColumnContext(nonOrderByExpressions.get(i));
        columnDataTypes[numOrderByExpressions + i] =
            DataSchema.ColumnDataType.fromDataType(columnContext.getDataType(), columnContext.isSingleValue());
      }
      return new DataSchema(columnNames, columnDataTypes);
    }
  }

  private List<Object[]> getSortedRows() {
    int numRows = _rows.size();
    Object[][] sortedRows = new Object[numRows][];
    for (int i = numRows - 1; i >= 0; i--) {
      sortedRows[i] = _rows.poll();
    }
    return Arrays.asList(sortedRows);
  }

  @Override
  public List<Operator> getChildOperators() {
    return List.of(_projectOperator);
  }

  @Override
  public IndexSegment getIndexSegment() {
    return _indexSegment;
  }

  @Override
  public ExecutionStatistics getExecutionStatistics() {
    long numEntriesScannedInFilter = _projectOperator.getExecutionStatistics().getNumEntriesScannedInFilter();
    int numTotalDocs = _indexSegment.getSegmentMetadata().getTotalDocs();
    return new ExecutionStatistics(_numDocsScanned, numEntriesScannedInFilter, _numEntriesScannedPostFilter,
        numTotalDocs);
  }
}
