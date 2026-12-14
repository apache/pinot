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
package org.apache.pinot.core.operator.combine;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.SelectionResultsBlock;
import org.apache.pinot.core.operator.combine.merger.SelectionOrderByResultsBlockMerger;
import org.apache.pinot.core.operator.query.TextScoreProjection;
import org.apache.pinot.core.query.request.context.QueryContext;

/// Combine operator for selection order-by queries.
///
/// When the first order-by expression is an identifier (column), try to use
/// [org.apache.pinot.core.operator.combine.MinMaxValueBasedSelectionOrderByCombineOperator] first, which will
/// skip processing some segments based on the column min/max value. Otherwise fall back to the default combine
/// (process all segments).
@SuppressWarnings("rawtypes")
public class SelectionOrderByCombineOperator extends BaseSingleBlockCombineOperator<SelectionResultsBlock> {
  private static final String EXPLAIN_NAME = "COMBINE_SELECT_ORDERBY";

  private final boolean _lateTextScoreProjection;

  public SelectionOrderByCombineOperator(List<Operator> operators, QueryContext queryContext,
      ExecutorService executorService) {
    super(new SelectionOrderByResultsBlockMerger(queryContext), operators, queryContext, executorService);
    _lateTextScoreProjection = TextScoreProjection.enableIfEligible(operators, queryContext);
  }

  @Override
  protected BaseResultsBlock mergeResults()
      throws Exception {
    BaseResultsBlock merged = super.mergeResults();
    if (!_lateTextScoreProjection || !(merged instanceof SelectionResultsBlock block) || block.getNumRows() == 0) {
      return merged;
    }

    // A schema mismatch only drops the incompatible block. Materialize the retained rows alongside the merge error.
    // Every segment has published its block. The queue is now empty and can carry projection completions or errors.
    List<TextScoreProjection.Task> tasks = TextScoreProjection.tasks(block.getRows());
    long deadline = _queryContext.getEndTimeMs();
    if (System.currentTimeMillis() >= deadline) {
      return getTimeoutResultsBlock(0);
    }
    AtomicInteger next = new AtomicInteger();
    Future<?>[] workers = new Future<?>[Math.min(_numTasks, tasks.size())];
    try {
      submitWorkers(workers, () -> {
        int index;
        while (_processingException.get() == null && (index = next.getAndIncrement()) < tasks.size()) {
          TextScoreProjection.Task task = tasks.get(index);
          try {
            task.run();
          } catch (RuntimeException e) {
            throw wrapOperatorException(task.operator(), e);
          }
          _blockingQueue.offer(block);
        }
      });
      for (int i = 0; i < tasks.size(); i++) {
        BaseResultsBlock result = pollResultsBlock(_blockingQueue, deadline);
        if (result == null || System.currentTimeMillis() >= deadline) {
          return getTimeoutResultsBlock(i);
        }
        if (result != block) {
          return result;
        }
      }
      return block;
    } finally {
      for (Future<?> worker : workers) {
        if (worker != null && !worker.isDone()) {
          worker.cancel(true);
        }
      }
    }
  }

  @Override
  public String toExplainString() {
    return _lateTextScoreProjection ? EXPLAIN_NAME + "(lateTextScoreProjection:true)" : EXPLAIN_NAME;
  }
}
