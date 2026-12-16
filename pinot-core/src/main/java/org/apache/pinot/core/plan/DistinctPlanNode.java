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

import java.util.ArrayList;
import java.util.List;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.blocks.results.DistinctResultsBlock;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.query.DictionaryBasedDistinctOperator;
import org.apache.pinot.core.operator.query.DistinctOperator;
import org.apache.pinot.core.operator.query.InvertedIndexDistinctOperator;
import org.apache.pinot.core.operator.query.JsonIndexDistinctOperator;
import org.apache.pinot.core.operator.query.MultiColumnInvertedIndexDistinctOperator;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;
import org.apache.pinot.segment.spi.index.reader.SortedIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;


/// Execution plan for distinct queries on a single segment.
public class DistinctPlanNode implements PlanNode {
  private final IndexSegment _indexSegment;
  private final SegmentContext _segmentContext;
  private final QueryContext _queryContext;

  public DistinctPlanNode(SegmentContext segmentContext, QueryContext queryContext) {
    _indexSegment = segmentContext.getIndexSegment();
    _segmentContext = segmentContext;
    _queryContext = queryContext;
  }

  @Override
  public Operator<DistinctResultsBlock> run() {
    List<ExpressionContext> expressions = _queryContext.getSelectExpressions();
    FilterPlanNode filterPlanNode = new FilterPlanNode(_segmentContext, _queryContext);
    BaseFilterOperator filterOperator = filterPlanNode.run();

    // Use dictionary to solve the query if possible
    if (expressions.size() == 1 && filterPlanNode.canUseColumnMetadata(filterOperator)) {
      String column = expressions.get(0).getIdentifier();
      if (column != null) {
        DataSource dataSource = _indexSegment.getDataSource(column, _queryContext.getSchema());
        if (dataSource.getDictionary() != null) {
          if (!_queryContext.isNullHandlingEnabled()) {
            return new DictionaryBasedDistinctOperator(dataSource, _queryContext);
          }
          // If nullHandlingEnabled is set to true, and the column contains null values, call DistinctOperator instead
          // of DictionaryBasedDistinctOperator since nullValueVectorReader is a form of a filter.
          // TODO: reserve special value in dictionary (e.g. -1) for null in the future so
          //  DictionaryBasedDistinctOperator can be reused since it is more efficient than DistinctOperator for
          //  dictionary-encoded columns.
          NullValueVectorReader nullValueReader = dataSource.getNullValueVector();
          if (nullValueReader == null || nullValueReader.getNullBitmap().isEmpty()) {
            return new DictionaryBasedDistinctOperator(dataSource, _queryContext);
          }
        }
      }
    }

    // Use index-based distinct operators when opted in via query option, or when there is no forward index to scan
    if (expressions.size() == 1) {
      ExpressionContext expr = expressions.get(0);
      boolean useIndexBasedDistinctOperator =
          QueryOptionsUtils.isUseIndexBasedDistinctOperator(_queryContext.getQueryOptions());

      // JSON index path
      if (useIndexBasedDistinctOperator && JsonIndexDistinctOperator.canUseJsonIndexDistinct(expr)) {
        return new JsonIndexDistinctOperator(_indexSegment, _queryContext, filterOperator);
      }

      // Inverted/sorted index path. For unsorted dictionaries the operator still avoids the scan/projection path,
      // but ORDER BY pruning is disabled and ordering is maintained with the typed distinct table instead.
      String column = expr.getIdentifier();
      if (column != null) {
        DataSource dataSource = _indexSegment.getDataSource(column, _queryContext.getSchema());
        InvertedIndexReader<?> invertedIndexReader = dataSource.getInvertedIndex();
        if ((useIndexBasedDistinctOperator || dataSource.getForwardIndex() == null)
            && dataSource.getDictionary() != null
            && invertedIndexReader != null) {
          FieldConfig.IndexType indexType =
              invertedIndexReader instanceof SortedIndexReader ? FieldConfig.IndexType.SORTED
                  : FieldConfig.IndexType.INVERTED;
          if (_queryContext.isIndexUseAllowed(column, indexType)) {
            return new InvertedIndexDistinctOperator(_indexSegment, _segmentContext, _queryContext, filterOperator,
                dataSource);
          }
        }
      }
    }

    // Multi-column distinct over low-cardinality columns with inverted indexes, opted in by the same query option
    if (expressions.size() > 1 && QueryOptionsUtils.isUseIndexBasedDistinctOperator(_queryContext.getQueryOptions())) {
      List<DataSource> dataSources = new ArrayList<>(expressions.size());
      for (ExpressionContext expression : expressions) {
        String column = expression.getIdentifier();
        if (column == null || !_queryContext.isIndexUseAllowed(column, FieldConfig.IndexType.INVERTED)) {
          dataSources = null;
          break;
        }
        dataSources.add(_indexSegment.getDataSource(column, _queryContext.getSchema()));
      }
      if (dataSources != null && MultiColumnInvertedIndexDistinctOperator.canUse(_queryContext, dataSources)) {
        BaseFilterOperator filterOperator = new FilterPlanNode(_segmentContext, _queryContext).run();
        return new MultiColumnInvertedIndexDistinctOperator(_indexSegment, _segmentContext, _queryContext,
            filterOperator, dataSources);
      }
    }

    BaseProjectOperator<?> projectOperator =
        new ProjectPlanNode(_segmentContext, _queryContext, expressions, DocIdSetPlanNode.MAX_DOC_PER_CALL,
            filterOperator).run();
    return new DistinctOperator(_indexSegment, _queryContext, projectOperator);
  }
}
