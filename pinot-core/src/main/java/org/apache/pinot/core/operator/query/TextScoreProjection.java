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
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.OrderByExpressionContext;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.transform.function.TextScoreTransformFunction;
import org.apache.pinot.core.plan.DocIdSetPlanNode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;


/// Opt-in server-level projection for a bounded text ranking. All leaves must support it before any are changed.
/// The merge thread partitions the winners by their originating operator. Each worker then owns a disjoint set of
/// row arrays until the server returns the fully materialized block.
@SuppressWarnings("rawtypes")
public final class TextScoreProjection {
  private TextScoreProjection() {
  }

  /// The first payload slot carries this reference only between the two local phases. The comparator reads score only.
  record Candidate(SelectionOrderByOperator operator, int docId) {
  }

  public static boolean enableIfEligible(List<? extends Operator> operators, QueryContext context) {
    if (operators.size() < 2 || !Boolean.parseBoolean(context.getQueryOptions().get(
        QueryOptionKey.USE_LATE_TEXT_SCORE_PROJECTION))) {
      return false;
    }
    List<OrderByExpressionContext> order = context.getOrderByExpressions();
    if (order == null || order.size() != 1 || order.get(0).isAsc() || context.isNullHandlingEnabled()
        || context.hasRowFilter() || context.getLimit() <= 0
        || (long) context.getLimit() + context.getOffset() > DocIdSetPlanNode.MAX_DOC_PER_CALL) {
      return false;
    }
    ExpressionContext key = order.get(0).getExpression();
    if (key.getType() != ExpressionContext.Type.FUNCTION
        || !TextScoreTransformFunction.FUNCTION_NAME.equalsIgnoreCase(key.getFunction().getFunctionName())) {
      return false;
    }

    // In particular, an acquire/release wrapper may release column buffers after the first phase.
    for (Operator operator : operators) {
      if (operator.getClass() != SelectionOrderByOperator.class
          || !(operator.getIndexSegment() instanceof ImmutableSegment)
          || !((SelectionOrderByOperator) operator).canDeferTextScoreProjection()) {
        return false;
      }
    }
    for (Operator operator : operators) {
      ((SelectionOrderByOperator) operator).deferTextScoreProjection();
    }
    return true;
  }

  /// Each task materializes disjoint rows and retains its operator for segment-level error reporting.
  public record Task(SelectionOrderByOperator operator, List<Object[]> winners) implements Runnable {
    @Override
    public void run() {
      operator.projectRows(winners);
    }
  }

  public static List<Task> tasks(List<Object[]> rows) {
    Map<SelectionOrderByOperator, List<Object[]>> groups = new IdentityHashMap<>();
    for (Object[] row : rows) {
      Candidate candidate = (Candidate) row[1];
      row[1] = candidate.docId();
      groups.computeIfAbsent(candidate.operator(), ignored -> new ArrayList<>()).add(row);
    }
    List<Task> tasks = new ArrayList<>(groups.size());
    groups.forEach((operator, winners) -> tasks.add(new Task(operator, winners)));
    return tasks;
  }
}
