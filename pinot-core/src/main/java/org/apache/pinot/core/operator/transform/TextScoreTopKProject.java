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
package org.apache.pinot.core.operator.transform;

import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.OrderByExpressionContext;
import org.apache.pinot.common.request.context.predicate.TextMatchPredicate;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.BaseProjectOperator;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.DocIdSetOperator;
import org.apache.pinot.core.operator.ProjectionOperator;
import org.apache.pinot.core.operator.ProjectionOperatorUtils;
import org.apache.pinot.core.operator.docidsets.BitmapDocIdSet;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.TextMatchFilterOperator;
import org.apache.pinot.core.operator.transform.function.TextScoreTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.plan.FilterPlanNode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextIndexReader;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Pushes a single descending text score and an eligible text predicate into the same immutable Lucene index.
/// The usual selection operator projects the winners and merges them across segments.
public final class TextScoreTopKProject {
  private TextScoreTopKProject() {
  }

  @Nullable
  public static BaseProjectOperator<?> tryCreate(SegmentContext segment, QueryContext context,
      @Nullable TextScoreCandidateAdmission admission) {
    List<OrderByExpressionContext> order = context.getOrderByExpressions();
    long keep = (long) context.getLimit() + context.getOffset();
    if (order == null || order.size() != 1 || order.get(0).isAsc() || keep <= 0
        || keep > DocIdSetPlanNode.MAX_DOC_PER_CALL || context.hasRowFilter()
        || context.isNullHandlingEnabled() || segment.getDocIdsSnapshot() != null || context.getFilter() == null
        || !(context.getFilter().getPredicate() instanceof TextMatchPredicate filter)) {
      return null;
    }
    ExpressionContext expression = order.get(0).getExpression();
    if (expression.getType() != ExpressionContext.Type.FUNCTION
        || !TextScoreTransformFunction.FUNCTION_NAME.equalsIgnoreCase(expression.getFunction().getFunctionName())) {
      return null;
    }
    // A non-ordering transform may fail or be nondeterministic. Tied scores can choose different rows
    // when Lucene's internal doc IDs are translated, so retain the regular selection path for such projections.
    for (ExpressionContext selected : context.getSelectExpressions()) {
      if (selected.getType() == ExpressionContext.Type.FUNCTION && !selected.equals(expression)) {
        return null;
      }
    }
    List<ExpressionContext> args = expression.getFunction().getArguments();
    if (args.isEmpty() || args.get(0).getType() != ExpressionContext.Type.IDENTIFIER
        || !args.get(0).equals(filter.getLhs())) {
      return null;
    }
    String column = args.get(0).getIdentifier();
    DataSource source = segment.getIndexSegment().getDataSource(column, context.getSchema());
    if (!(source.getTextIndex() instanceof LuceneTextIndexReader reader)) {
      return null;
    }
    BaseFilterOperator regularFilter = new FilterPlanNode(segment, context).run();
    if (!(regularFilter instanceof TextMatchFilterOperator)) {
      return null;
    }

    TransformFunction function = TransformFunctionFactory.get(expression,
        Map.of(column, ColumnContext.fromDataSource(source)), context);
    if (!(function instanceof TextScoreTransformFunction score)) {
      return null;
    }
    int docs = segment.getIndexSegment().getSegmentMetadata().getTotalDocs();
    BaseFilterOperator filterOperator = new BaseFilterOperator(docs, false) {
      @Nullable
      private BlockDocIdSet _candidates;

      @Override
      protected BlockDocIdSet getTrues() {
        if (_candidates != null) {
          return _candidates;
        }
        Int2FloatMap hits;
        try {
          float floor = admission == null ? 0f : admission.minCompetitiveScore();
          hits = score.collectTopDocScores(reader, filter.getValue(), filter.getOptions(), (int) keep, context, floor);
        } catch (RuntimeException e) {
          if (e instanceof QueryException queryError && queryError.getErrorCode() != QueryErrorCode.QUERY_VALIDATION) {
            throw e;
          }
          // Preserve the ordinary error order: evaluate the filter first and initialize scores only for a nonempty
          // block. In particular a malformed scoring expression behind an empty filter must still return no rows.
          _candidates = regularFilter.nextBlock().getBlockDocIdSet();
          return _candidates;
        }
        int[] ids = admission == null ? hits.keySet().toIntArray() : admission.admit(hits);
        _candidates = BitmapDocIdSet.create(MutableRoaringBitmap.bitmapOf(ids), docs);
        return _candidates;
      }

      @Override
      public String toExplainString() {
        return "FILTER_TEXT_SCORE_TOP_K(limit:" + keep + (admission == null ? ")" : ",serverAdmission:true)");
      }

      @Override
      public List<Operator> getChildOperators() {
        return List.of();
      }
    };
    ProjectionOperator projection = ProjectionOperatorUtils.getProjectionOperator(Map.of(),
        new DocIdSetOperator(filterOperator, (int) keep), context);
    return new TransformOperator(projection, Map.of(expression, score));
  }
}
