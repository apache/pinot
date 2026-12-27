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
package org.apache.pinot.core.operator.streaming;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.AcquireReleaseColumnsSegmentOperator;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.ExceptionResultsBlock;
import org.apache.pinot.core.operator.blocks.results.MetadataResultsBlock;
import org.apache.pinot.core.operator.combine.BaseCombineOperator;
import org.apache.pinot.core.operator.combine.merger.ResultsBlockMerger;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.spi.exception.EarlyTerminationException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryErrorMessage;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Base class of the combine operators that stream their results block by block instead of merging them into one.
///
/// A streaming combine returns its data blocks first and then a single [MetadataResultsBlock]. The final block is the
/// only one whose metadata reaches the instance response: [StreamingInstanceResponseOperator] streams the data
/// blocks without their metadata, and builds the response from the final block. So the final block must carry all
/// the metadata of the query, merged over every segment: the execution stats and anything a subclass reports, such
/// as the group flags of [StreamingGroupByCombineOperator].
@SuppressWarnings({"rawtypes", "unchecked"})
public abstract class BaseStreamingCombineOperator<T extends BaseResultsBlock> extends BaseCombineOperator<T> {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseStreamingCombineOperator.class);

  // Use a special results block to indicate that this is the last results block for a child operator in the list
  public static final MetadataResultsBlock LAST_RESULTS_BLOCK = new MetadataResultsBlock();

  // Use a limit-sized BlockingQueue to store the results blocks and apply back pressure to the worker threads
  protected final BlockingQueue<BaseResultsBlock> _blockingQueue;

  protected final Object _querySatisfiedTracker;

  protected boolean _querySatisfied;
  protected int _numOperatorsFinished;

  public BaseStreamingCombineOperator(ResultsBlockMerger<T> resultsBlockMerger, List<Operator> operators,
      QueryContext queryContext, ExecutorService executorService) {
    super(resultsBlockMerger, operators, queryContext, executorService);
    Integer maxStreamingPendingBlocks = QueryOptionsUtils.getMaxStreamingPendingBlocks(queryContext.getQueryOptions());
    _blockingQueue = new ArrayBlockingQueue<>(maxStreamingPendingBlocks != null ? maxStreamingPendingBlocks
        : CommonConstants.Broker.Request.QueryOptionValue.DEFAULT_MAX_STREAMING_PENDING_BLOCKS);
    _querySatisfiedTracker = createQuerySatisfiedTracker();
  }

  /// @inheritDoc
  ///
  /// When all the results blocks are returned, returns a final metadata block. Caller shouldn't call this method after
  /// it returns the metadata block or exception block.
  /// Handles exceptions here so that execution stats can be attached.
  @Override
  protected BaseResultsBlock getNextBlock() {
    long endTimeMs = _queryContext.getEndTimeMs();
    try {
      while (!_querySatisfied && _numOperatorsFinished < _numOperators) {
        QueryThreadContext.checkTermination(this::getExplainName);
        BaseResultsBlock resultsBlock = pollResultsBlock(_blockingQueue, endTimeMs);
        if (resultsBlock == null) {
          // Query times out, skip streaming the remaining results blocks
          throw QueryErrorCode.EXECUTION_TIMEOUT.asException("Timed out while polling results block");
        }
        if (resultsBlock instanceof ExceptionResultsBlock) {
          // Caught exception while processing segment, skip streaming the remaining results blocks and directly return
          // the exception
          return checkTerminateExceptionAndAttachExecutionStats(resultsBlock);
        }
        if (resultsBlock == LAST_RESULTS_BLOCK) {
          // Caught LAST_RESULTS_BLOCK from a specific task, indicated it has finished.
          // Skip returning this metadata block and continue to process the next from the _blockingQueue.
          _numOperatorsFinished++;
          continue;
        }
        _querySatisfied = isQuerySatisfied((T) resultsBlock, _querySatisfiedTracker);
        return resultsBlock;
      }
    } catch (Exception e) {
      return createExceptionResultsBlockAndAttachExecutionStats(e, "streaming results blocks");
    }
    // After all results blocks are returned, return a final metadata block with execution stats
    return attachExecutionStats(new MetadataResultsBlock());
  }

  @Override
  protected void processSegments() {
    int operatorId;
    Object tracker = createQuerySatisfiedTracker();
    while (_processingException.get() == null && (operatorId = _nextOperatorId.getAndIncrement()) < _numOperators) {
      Operator<T> operator = _operators.get(operatorId);
      try {
        if (operator instanceof AcquireReleaseColumnsSegmentOperator) {
          ((AcquireReleaseColumnsSegmentOperator) operator).acquire();
        }
        if (isChildOperatorSingleBlock()) {
          T resultsBlock = detachFromWorkerThreadState(operator.nextBlock());
          addResultsBlock(resultsBlock);
          // When query is satisfied, skip processing the remaining segments
          if (isQuerySatisfied(resultsBlock, tracker)) {
            _nextOperatorId.set(_numOperators);
            return;
          }
        } else {
          T resultsBlock;
          while ((resultsBlock = operator.nextBlock()) != null) {
            resultsBlock = detachFromWorkerThreadState(resultsBlock);
            addResultsBlock(resultsBlock);
            // When query is satisfied, skip processing the remaining segments
            if (isQuerySatisfied(resultsBlock, tracker)) {
              _nextOperatorId.set(_numOperators);
              return;
            }
          }
        }
      } catch (RuntimeException e) {
        throw wrapOperatorException(operator, e);
      } finally {
        if (operator instanceof AcquireReleaseColumnsSegmentOperator) {
          ((AcquireReleaseColumnsSegmentOperator) operator).release();
        }
      }
      // offer the LAST_RESULTS_BLOCK indicate finish of the current operator.
      addResultsBlock(LAST_RESULTS_BLOCK);
    }
  }

  /// Hook invoked on the worker thread for each child results block, before it is handed off to the
  /// consumer thread via [#addResultsBlock]. Subclasses override this to eagerly materialize any
  /// per-segment state that is backed by reused worker-thread-local storage (e.g. the group-by
  /// group-key maps), so the consumer thread never reads state the worker may mutate for its next
  /// segment. The default implementation returns the block unchanged.
  protected T detachFromWorkerThreadState(T resultsBlock) {
    return resultsBlock;
  }

  // NOTE: Throw EarlyTerminationException when interrupted or timed out
  private void addResultsBlock(BaseResultsBlock resultsBlock) {
    try {
      if (!_blockingQueue.offer(resultsBlock, _queryContext.getEndTimeMs() - System.currentTimeMillis(),
          TimeUnit.MILLISECONDS)) {
        throw new EarlyTerminationException("Timed out waiting to add results block");
      }
    } catch (InterruptedException e) {
      throw new EarlyTerminationException("Interrupted waiting to add results block");
    }
  }

  @Override
  protected void onProcessSegmentsException(Throwable t) {
    _processingException.compareAndSet(null, t);
    // Clear the blocking queue and add the exception results block to terminate the main thread
    _blockingQueue.clear();
    QueryErrorMessage errorMsg =
        QueryErrorMessage.safeMsg(QueryErrorCode.fromThrowable(t, QueryErrorCode.QUERY_EXECUTION), t.getMessage());
    _blockingQueue.offer(new ExceptionResultsBlock(errorMsg));
  }

  @Override
  protected void onProcessSegmentsFinish() {
  }

  /// Returns whether the child operator returns only a single block.
  protected boolean isChildOperatorSingleBlock() {
    return true;
  }

  /// Creates a tracker object to track if the query is satisfied.
  protected Object createQuerySatisfiedTracker() {
    return null;
  }

  /// Returns `true` if the query is already satisfied with the results block.
  protected boolean isQuerySatisfied(T resultsBlock, Object tracker) {
    return _resultsBlockMerger.isQuerySatisfied(resultsBlock);
  }

  public void start() {
    startProcess();
  }

  public void stop() {
    stopProcess();
  }
}
