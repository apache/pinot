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

import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ExecutionStatistics;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.blocks.results.DistinctResultsBlock;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.BitmapBasedFilterOperator;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.ProjectPlanNode;
import org.apache.pinot.core.query.distinct.DistinctExecutor;
import org.apache.pinot.core.query.distinct.DistinctExecutorFactory;
import org.apache.pinot.core.query.distinct.table.MultiColumnDistinctTable;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.SortedIndexReader;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


/// Answers `SELECT DISTINCT a, b[, ...]` over low-cardinality dictionary-encoded columns from their inverted indexes.
///
/// The operator walks the value combinations column by column, intersecting the filter bitmap with each value's posting
/// list and pruning a branch as soon as the running intersection is empty. It never reads the columns' forward indexes,
/// so its cost depends on the dictionary sizes rather than on the number of matching documents. When the filter cannot
/// produce a bitmap cheaply, or when the matching documents are fewer than the value combinations, it falls back to the
/// regular projection-based distinct.
///
/// Enabled with the `useIndexBasedDistinctOperator` query option, like [InvertedIndexDistinctOperator].
public class MultiColumnInvertedIndexDistinctOperator extends BaseOperator<DistinctResultsBlock> {
  private static final String EXPLAIN_NAME = "DISTINCT_MULTI_COLUMN_INVERTED_INDEX";
  private static final String EXPLAIN_NAME_SCAN_FALLBACK = "DISTINCT";
  /// Upper bound on the product of the dictionary sizes; above it the walk can cost more than a scan.
  public static final long MAX_VALUE_COMBINATIONS = 10_000;

  private final IndexSegment _indexSegment;
  private final int _totalDocs;
  private final SegmentContext _segmentContext;
  private final QueryContext _queryContext;
  private final BaseFilterOperator _filterOperator;
  private final Dictionary[] _dictionaries;
  private final InvertedIndexReader<?>[] _invertedIndexReaders;
  private final DataSchema _dataSchema;
  private final long _numValueCombinations;

  private BaseProjectOperator<?> _projectOperator;
  private int _numDocsScanned;
  private long _numEntriesScannedInFilter;
  private int _numEntriesExaminedPostFilter;

  public MultiColumnInvertedIndexDistinctOperator(IndexSegment indexSegment, SegmentContext segmentContext,
      QueryContext queryContext, BaseFilterOperator filterOperator, List<DataSource> dataSources) {
    _indexSegment = indexSegment;
    _totalDocs = indexSegment.getSegmentMetadata().getTotalDocs();
    _segmentContext = segmentContext;
    _queryContext = queryContext;
    _filterOperator = filterOperator;
    int numColumns = dataSources.size();
    _dictionaries = new Dictionary[numColumns];
    _invertedIndexReaders = new InvertedIndexReader[numColumns];
    String[] columnNames = new String[numColumns];
    ColumnDataType[] columnTypes = new ColumnDataType[numColumns];
    long numCombinations = 1;
    List<ExpressionContext> expressions = queryContext.getSelectExpressions();
    for (int i = 0; i < numColumns; i++) {
      DataSource dataSource = dataSources.get(i);
      _dictionaries[i] = dataSource.getDictionary();
      _invertedIndexReaders[i] = dataSource.getInvertedIndex();
      columnNames[i] = expressions.get(i).toString();
      columnTypes[i] = ColumnDataType.fromDataTypeSV(dataSource.getDataSourceMetadata().getDataType());
      numCombinations *= _dictionaries[i].length();
    }
    _dataSchema = new DataSchema(columnNames, columnTypes);
    _numValueCombinations = numCombinations;
  }

  /// Whether the given columns can be answered by this operator: every column is a single-value identifier with a
  /// dictionary and a bitmap inverted index, of a type whose dictionary values are the distinct table's stored values,
  /// and the dictionaries are small enough together.
  public static boolean canUse(QueryContext queryContext, List<DataSource> dataSources) {
    if (dataSources.size() < 2 || queryContext.isNullHandlingEnabled()) {
      return false;
    }
    long numCombinations = 1;
    for (DataSource dataSource : dataSources) {
      if (dataSource == null || !dataSource.getDataSourceMetadata().isSingleValue()
          || dataSource.getDictionary() == null || dataSource.getInvertedIndex() == null
          || dataSource.getInvertedIndex() instanceof SortedIndexReader) {
        return false;
      }
      DataType storedType = dataSource.getDataSourceMetadata().getDataType().getStoredType();
      if (storedType != DataType.INT && storedType != DataType.LONG && storedType != DataType.FLOAT
          && storedType != DataType.DOUBLE && storedType != DataType.STRING) {
        return false;
      }
      numCombinations *= Math.max(1, dataSource.getDictionary().length());
      if (numCombinations > MAX_VALUE_COMBINATIONS) {
        return false;
      }
    }
    return true;
  }

  @Override
  protected DistinctResultsBlock getNextBlock() {
    if (_filterOperator.isResultEmpty()) {
      return new DistinctResultsBlock(newTable(), _queryContext);
    }
    ImmutableRoaringBitmap filteredDocIds = null;
    int numMatchingDocs;
    if (_filterOperator.isResultMatchingAll()) {
      numMatchingDocs = _totalDocs;
    } else if (_filterOperator.canProduceBitmaps()) {
      filteredDocIds = _filterOperator.getBitmaps().reduce();
      numMatchingDocs = filteredDocIds.getCardinality();
    } else {
      return executeScanPath(null);
    }
    if (numMatchingDocs == 0) {
      return new DistinctResultsBlock(newTable(), _queryContext);
    }
    if (numMatchingDocs < _numValueCombinations) {
      return executeScanPath(filteredDocIds);
    }
    _numDocsScanned = numMatchingDocs;
    MultiColumnDistinctTable table = newTable();
    walk(table, 0, filteredDocIds, new Object[_dictionaries.length]);
    return new DistinctResultsBlock(table, _queryContext);
  }

  private MultiColumnDistinctTable newTable() {
    return new MultiColumnDistinctTable(_dataSchema, _queryContext.getLimit(), false,
        _queryContext.getOrderByExpressions());
  }

  /// Returns true when the table is full and the walk can stop.
  private boolean walk(MultiColumnDistinctTable table, int column, @Nullable ImmutableRoaringBitmap docIds,
      Object[] values) {
    Dictionary dictionary = _dictionaries[column];
    InvertedIndexReader<?> invertedIndexReader = _invertedIndexReaders[column];
    boolean lastColumn = column == _dictionaries.length - 1;
    int cardinality = dictionary.length();
    for (int dictId = 0; dictId < cardinality; dictId++) {
      QueryThreadContext.checkTerminationAndSampleUsagePeriodically(_numEntriesExaminedPostFilter++, EXPLAIN_NAME);
      ImmutableRoaringBitmap postings = (ImmutableRoaringBitmap) invertedIndexReader.getDocIds(dictId);
      if (lastColumn) {
        boolean present = docIds == null ? !postings.isEmpty() : ImmutableRoaringBitmap.intersects(docIds, postings);
        if (present) {
          values[column] = dictionary.get(dictId);
          if (addRecord(table, values.clone())) {
            return true;
          }
        }
      } else {
        ImmutableRoaringBitmap next = docIds == null ? postings : ImmutableRoaringBitmap.and(docIds, postings);
        if (!next.isEmpty()) {
          values[column] = dictionary.get(dictId);
          if (walk(table, column + 1, next, values)) {
            return true;
          }
        }
      }
    }
    return false;
  }

  private static boolean addRecord(MultiColumnDistinctTable table, Object[] values) {
    Record record = new Record(values);
    if (table.hasOrderBy()) {
      table.addWithOrderBy(record);
      return false;
    }
    return table.addWithoutOrderBy(record);
  }

  private DistinctResultsBlock executeScanPath(@Nullable ImmutableRoaringBitmap filteredDocIds) {
    BaseFilterOperator filterOperator =
        filteredDocIds != null ? new BitmapBasedFilterOperator(filteredDocIds, false, _totalDocs) : _filterOperator;
    _projectOperator = new ProjectPlanNode(_segmentContext, _queryContext, _queryContext.getSelectExpressions(),
        DocIdSetPlanNode.MAX_DOC_PER_CALL, filterOperator).run();
    DistinctExecutor executor = DistinctExecutorFactory.getDistinctExecutor(_projectOperator, _queryContext);
    ValueBlock valueBlock;
    while ((valueBlock = _projectOperator.nextBlock()) != null) {
      _numDocsScanned += valueBlock.getNumDocs();
      if (executor.process(valueBlock)) {
        break;
      }
    }
    return new DistinctResultsBlock(executor.getResult(), _queryContext);
  }

  @Override
  public List<? extends Operator> getChildOperators() {
    return _projectOperator != null ? List.of(_projectOperator) : List.of(_filterOperator);
  }

  @Override
  public IndexSegment getIndexSegment() {
    return _indexSegment;
  }

  @Override
  public ExecutionStatistics getExecutionStatistics() {
    if (_projectOperator == null) {
      return new ExecutionStatistics(_numDocsScanned, _numEntriesScannedInFilter, _numEntriesExaminedPostFilter,
          _totalDocs);
    }
    return new ExecutionStatistics(_numDocsScanned,
        _projectOperator.getExecutionStatistics().getNumEntriesScannedInFilter(),
        (long) _numDocsScanned * _dictionaries.length, _totalDocs);
  }

  @Override
  public String toExplainString() {
    StringBuilder builder =
        new StringBuilder(_projectOperator != null ? EXPLAIN_NAME_SCAN_FALLBACK : EXPLAIN_NAME).append("(keyColumns:");
    List<ExpressionContext> expressions = _queryContext.getSelectExpressions();
    for (int i = 0; i < expressions.size(); i++) {
      builder.append(i == 0 ? "" : ", ").append(expressions.get(i));
    }
    return builder.append(')').toString();
  }

  @Override
  protected String getExplainName() {
    return _projectOperator != null ? "Distinct" : "DistinctMultiColumnInvertedIndex";
  }
}
