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

import com.clearspring.analytics.stream.cardinality.HyperLogLog;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.common.datablock.DataBlock;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.data.table.Table;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock.EarlyTerminationReason;
import org.apache.pinot.core.operator.blocks.results.DistinctResultsBlock;
import org.apache.pinot.core.operator.blocks.results.GroupByResultsBlock;
import org.apache.pinot.core.operator.blocks.results.MetadataResultsBlock;
import org.apache.pinot.core.operator.blocks.results.SelectionResultsBlock;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.funnel.FunnelStepEvent;
import org.apache.pinot.core.query.distinct.table.DistinctTable;
import org.apache.pinot.core.query.executor.QueryExecutor;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.MvAggregateNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.routing.VirtualServerAddress;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.query.runtime.plan.pipeline.PipelineBreakerOperator;
import org.apache.pinot.query.runtime.plan.server.ServerPlanRequestContext;
import org.apache.pinot.spi.exception.EarlyTerminationException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.TerminationException;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.JsonUtils;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


public class LeafOperatorTest {
  private static final DataSchema GROUP_BY_SCHEMA = new DataSchema(new String[]{"intCol", "cnt"},
      new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT, DataSchema.ColumnDataType.LONG});

  private final ExecutorService _executorService = Executors.newCachedThreadPool();
  private final AtomicReference<LeafOperator> _operatorRef = new AtomicReference<>();

  private AutoCloseable _mocks;

  @Mock
  private VirtualServerAddress _serverAddress;

  @BeforeMethod
  public void setUpMethod() {
    _mocks = MockitoAnnotations.openMocks(this);
    when(_serverAddress.toString()).thenReturn(new VirtualServerAddress("mock", 80, 0).toString());
  }

  @AfterMethod
  public void tearDownMethod()
      throws Exception {
    _mocks.close();
  }

  @AfterClass
  public void tearDown() {
    _executorService.shutdown();
  }

  private QueryExecutor mockQueryExecutor(List<BaseResultsBlock> dataBlocks, InstanceResponseBlock metadataBlock) {
    QueryExecutor queryExecutor = mock(QueryExecutor.class);
    when(queryExecutor.execute(any(), any(), any())).thenAnswer(invocation -> {
      LeafOperator operator = _operatorRef.get();
      for (BaseResultsBlock dataBlock : dataBlocks) {
        operator.addResultsBlock(dataBlock);
      }
      return metadataBlock;
    });
    return queryExecutor;
  }

  private List<ServerQueryRequest> mockQueryRequests(int numRequests) {
    ServerQueryRequest queryRequest = mock(ServerQueryRequest.class);
    when(queryRequest.getQueryContext()).thenReturn(mock(QueryContext.class));
    List<ServerQueryRequest> queryRequests = new ArrayList<>(numRequests);
    for (int i = 0; i < numRequests; i++) {
      queryRequests.add(queryRequest);
    }
    return queryRequests;
  }

  private ServerQueryRequest mockQueryRequest(boolean hasSegments) {
    ServerQueryRequest queryRequest = mock(ServerQueryRequest.class);
    when(queryRequest.getQueryContext()).thenReturn(mock(QueryContext.class));
    when(queryRequest.hasSegmentsToQuery()).thenReturn(hasSegments);
    return queryRequest;
  }

  private int idleWorkers(List<ServerQueryRequest> requests) {
    OpChainExecutionContext context = OperatorTestUtil.getTracingContext();
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    try (LeafOperator operator = new LeafOperator(context, requests, schema, mock(QueryExecutor.class),
        _executorService)) {
      // Collected more than once, as the runtime does, so a derivation moved onto the shared stat map would show up
      // here as a doubled count.
      operator.copyStatMaps();
      return operator.copyStatMaps().getInt(LeafOperator.StatKey.NON_ACTIVE_WORKERS);
    }
  }

  /// A leaf operator is idle on the workers that were given no segment to read. This is decided from the request
  /// rather than from anything the query produces, so a worker whose segments are all pruned, or all of whose rows
  /// are filtered out, is not idle.
  ///
  /// Which of the request's two segment representations carries them, and that one of them is null, is
  /// [ServerQueryRequest#hasSegmentsToQuery()]'s business and is stubbed out here.
  @Test
  public void shouldNotReportIdleWorkerWhenSegmentsAreAssigned() {
    assertThat(idleWorkers(List.of(mockQueryRequest(true))))
        .as("expected a worker with a segment assigned not to count as idle")
        .isEqualTo(0);
  }

  @Test
  public void shouldReportIdleWorkerWhenNoSegmentIsAssigned() {
    assertThat(idleWorkers(List.of(mockQueryRequest(false))))
        .as("expected a worker with no segment assigned to be counted as idle")
        .isEqualTo(1);
  }

  /// A hybrid table produces one request per table type; having segments in either of them is enough.
  @Test
  public void shouldNotReportIdleWorkerWhenOnlyTheSecondRequestHasSegments() {
    assertThat(idleWorkers(List.of(mockQueryRequest(false), mockQueryRequest(true))))
        .as("expected segments on any of the requests to keep the worker out of the idle count")
        .isEqualTo(0);
  }

  @Test
  public void shouldReturnDataBlockThenMetadataBlock() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asRowHeap().getRows();
    assertThat(rows).startsWith(new Object[]{"foo", 1}, new Object[]{"", 2});
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading 2 blocks").isTrue();

    operator.close();
  }

  @Test
  public void calculateStatsIsIdempotentWhenFoldingPipelineBreaker() {
    // Regression for a pipeline-breaker leaf whose own operators were duplicated in the flat stats. calculateStats()
    // runs more than once per opchain (the MailboxSendOperator serializing its EOS stats, then again from the
    // scheduler completion callback that feeds the stream-stats listener). The folded pipeline-breaker stats are a
    // shared mutable instance, so LeafOperator.calculateUpstreamStats() must hand back a COPY -- otherwise each call
    // appends this leaf's own LEAF entry again, inflating the flat operator list and breaking the stats-tree encoder
    // with a treeSize != flatSize mismatch.
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT intCol FROM tbl");
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, List.<Object[]>of(new Object[]{1}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);

    // The leaf folds two operators (MAILBOX_RECEIVE + PIPELINE_BREAKER) ahead of its own LEAF entry.
    OpChainExecutionContext context = OperatorTestUtil.getTracingContext();
    MultiStageQueryStats pipelineBreakerStats = new MultiStageQueryStats.Builder(context.getStageId())
        .customizeOpen(open -> open
            .addLastOperator(MultiStageOperator.Type.MAILBOX_RECEIVE,
                new StatMap<>(BaseMailboxReceiveOperator.StatKey.class))
            .addLastOperator(MultiStageOperator.Type.PIPELINE_BREAKER,
                new StatMap<>(PipelineBreakerOperator.StatKey.class)))
        .build();

    LeafOperator operator = new LeafOperator(context, mockQueryRequests(1), schema, queryExecutor, _executorService,
        pipelineBreakerStats);
    _operatorRef.set(operator);

    // Drain so the leaf produces its stats.
    while (!operator.nextBlock().isEos()) {
      // consume blocks
    }

    int firstCount = operator.calculateStats().getCurrentStats().getLastOperatorIndex() + 1;
    int secondCount = operator.calculateStats().getCurrentStats().getLastOperatorIndex() + 1;

    // MAILBOX_RECEIVE + PIPELINE_BREAKER (folded) + LEAF (this operator) = 3. A shared upstream instance would
    // append LEAF a second time on the second call, yielding 4.
    assertThat(firstCount).as("Expected MAILBOX_RECEIVE, PIPELINE_BREAKER, LEAF").isEqualTo(3);
    assertThat(secondCount).as("calculateStats() must be idempotent for a pipeline-breaker leaf").isEqualTo(firstCount);

    operator.close();
  }

  @Test
  public void shouldHandleDesiredDataSchemaConversionCorrectly() {
    // Given:
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT boolCol, tsCol, boolCol AS newNamedBoolCol FROM tbl");
    DataSchema resultSchema = new DataSchema(new String[]{"boolCol", "tsCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.BOOLEAN, DataSchema.ColumnDataType.TIMESTAMP});
    DataSchema desiredSchema =
        new DataSchema(new String[]{"boolCol", "tsCol", "newNamedBoolCol"}, new DataSchema.ColumnDataType[]{
            DataSchema.ColumnDataType.BOOLEAN, DataSchema.ColumnDataType.TIMESTAMP, DataSchema.ColumnDataType.BOOLEAN
        });
    List<BaseResultsBlock> dataBlocks = List.of(new SelectionResultsBlock(resultSchema,
        Arrays.asList(new Object[]{1, 1660000000000L}, new Object[]{0, 1600000000000L}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), desiredSchema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asRowHeap().getRows();
    assertThat(rows).startsWith(new Object[]{1, 1660000000000L, 1}, new Object[]{0, 1600000000000L, 0});
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading 2 blocks").isTrue();

    operator.close();
  }

  @Test
  public void shouldReturnMultipleDataBlockThenMetadataBlock() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = Arrays.asList(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext),
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"bar", 3}, new Object[]{"foo", 4}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock1 = operator.nextBlock();
    MseBlock resultBlock2 = operator.nextBlock();
    MseBlock resultBlock3 = operator.nextBlock();

    // Then:
    List<Object[]> rows1 = ((MseBlock.Data) resultBlock1).asRowHeap().getRows();
    List<Object[]> rows2 = ((MseBlock.Data) resultBlock2).asRowHeap().getRows();
    assertThat(rows1).startsWith(new Object[]{"foo", 1}, new Object[]{"", 2});
    assertThat(rows2).startsWith(new Object[]{"bar", 3}, new Object[]{"foo", 4});
    assertThat(resultBlock3.isEos()).as("Expected EOS after reading 2 blocks").isTrue();

    operator.close();
  }

  @Test
  public void shouldHandleMultipleRequests() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = Arrays.asList(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext),
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"bar", 3}, new Object[]{"foo", 4}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(2), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // Then: the 5th block should be EOS
    assertThat(operator.nextBlock().isData()).isTrue();
    assertThat(operator.nextBlock().isData()).isTrue();
    assertThat(operator.nextBlock().isData()).isTrue();
    assertThat(operator.nextBlock().isData()).isTrue();
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading 5 blocks").isTrue();

    operator.close();
  }

  /// A hybrid table runs one execution per table. When one of them throws, the query must fail instead of returning
  /// the rows of the other table only.
  @Test
  public void shouldGetErrorBlockWhenOneHybridTableExecutionThrows() {
    MseBlock lastBlock = runHybridTableWithOneFailingExecution(new RuntimeException("boom"));

    assertThat(lastBlock.isError()).as("Expected an error block, got: " + lastBlock).isTrue();
    Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) lastBlock).getErrorMessages();
    assertThat(errorMessages).containsOnlyKeys(QueryErrorCode.INTERNAL);
    assertThat(errorMessages.get(QueryErrorCode.INTERNAL)).contains("boom");
  }

  /// A terminated execution of one table of a hybrid table keeps the error code of the termination.
  @Test
  public void shouldKeepTerminationErrorCodeWhenOneHybridTableExecutionIsTerminated() {
    MseBlock lastBlock = runHybridTableWithOneFailingExecution(
        new TerminationException(QueryErrorCode.QUERY_CANCELLATION, "cancelled by test"));

    assertThat(lastBlock.isError()).as("Expected an error block, got: " + lastBlock).isTrue();
    Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) lastBlock).getErrorMessages();
    assertThat(errorMessages).isEqualTo(Map.of(QueryErrorCode.QUERY_CANCELLATION, "cancelled by test"));
  }

  /// When one table of a hybrid table fails, the operator cancels the other one instead of waiting for it. Here the
  /// other execution blocks until it is interrupted, so the query only fails before the timeout if it is cancelled.
  @Test(timeOut = 10_000)
  public void shouldCancelTheOtherHybridTableExecutionWhenOneThrows()
      throws Exception {
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    CountDownLatch blockingExecutionStarted = new CountDownLatch(1);
    CountDownLatch blockingExecutionInterrupted = new CountDownLatch(1);
    AtomicInteger numCalls = new AtomicInteger();
    QueryExecutor queryExecutor = mock(QueryExecutor.class);
    when(queryExecutor.execute(any(), any(), any())).thenAnswer(invocation -> {
      if (numCalls.getAndIncrement() == 0) {
        // Throw only once the other execution runs, so the operator must cancel a running execution
        blockingExecutionStarted.await();
        throw new RuntimeException("boom");
      }
      blockingExecutionStarted.countDown();
      try {
        new CountDownLatch(1).await();
      } catch (InterruptedException e) {
        blockingExecutionInterrupted.countDown();
        throw new EarlyTerminationException("Interrupted");
      }
      throw new AssertionError("Unreachable");
    });
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(2), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);
    try {
      MseBlock block = operator.nextBlock();

      assertThat(block.isError()).as("Expected an error block, got: " + block).isTrue();
      assertThat(((ErrorMseBlock) block).getErrorMessages()).containsOnlyKeys(QueryErrorCode.INTERNAL);
      assertThat(blockingExecutionInterrupted.await(5, TimeUnit.SECONDS))
          .as("The other execution of the hybrid table was not interrupted")
          .isTrue();
    } finally {
      operator.close();
    }
  }

  /// An [Error] (e.g. [StackOverflowError]) thrown by the execution of a single table must fail the query instead of
  /// ending the stream cleanly with no rows.
  @Test
  public void shouldGetErrorBlockWhenExecutionThrowsAnError() {
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    QueryExecutor queryExecutor = mock(QueryExecutor.class);
    when(queryExecutor.execute(any(), any(), any())).thenThrow(new StackOverflowError("deep filter"));
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);
    try {
      MseBlock block = operator.nextBlock();

      assertThat(block.isError()).as("Expected an error block, got: " + block).isTrue();
      Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) block).getErrorMessages();
      assertThat(errorMessages).containsOnlyKeys(QueryErrorCode.INTERNAL);
      assertThat(errorMessages.get(QueryErrorCode.INTERNAL)).contains("deep filter");
    } finally {
      operator.close();
    }
  }

  /// Runs a hybrid table (2 requests) where the first execution throws `failure` and the second one returns a data
  /// block, and returns the first block that is not a data block.
  private MseBlock runHybridTableWithOneFailingExecution(RuntimeException failure) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    BaseResultsBlock dataBlock =
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"bar", 2}), queryContext);
    AtomicInteger numCalls = new AtomicInteger();
    QueryExecutor queryExecutor = mock(QueryExecutor.class);
    when(queryExecutor.execute(any(), any(), any())).thenAnswer(invocation -> {
      if (numCalls.getAndIncrement() == 0) {
        throw failure;
      }
      _operatorRef.get().addResultsBlock(dataBlock);
      return new InstanceResponseBlock(new MetadataResultsBlock());
    });
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(2), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);
    try {
      MseBlock block = operator.nextBlock();
      while (block.isData()) {
        block = operator.nextBlock();
      }
      return block;
    } finally {
      operator.close();
    }
  }

  @Test
  public void shouldGetErrorBlockWhenInstanceResponseContainsError() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext));
    InstanceResponseBlock errorBlock = new InstanceResponseBlock();
    errorBlock.addException(QueryErrorCode.QUERY_EXECUTION, "foobar");
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, errorBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then: error block can be returned as first or second block depending on the sequence of the execution
    if (!resultBlock.isError()) {
      assertThat(operator.nextBlock().isError()).isTrue();
    }

    operator.close();
  }

  @Test
  public void shouldNotErrorOutWhenIncorrectDataSchemaProvidedWithEmptyRowsSelection() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema resultSchema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.STRING});
    DataSchema desiredSchema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of();
    InstanceResponseBlock emptySelectionResponseBlock =
        new InstanceResponseBlock(new SelectionResultsBlock(resultSchema, List.of(), queryContext));
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, emptySelectionResponseBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), desiredSchema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    assertThat(resultBlock.isEos()).isTrue();

    operator.close();
  }

  @Test
  public void closeMethodInterruptsSseTasks() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        spy(new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService));

    _operatorRef.set(operator);

    // When:
    operator.close();

    // Then:
    verify(operator).cancelSseTasks();
  }

  @Test
  public void cancelMethodInterruptsSseTasks() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        spy(new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService));

    _operatorRef.set(operator);

    // When:
    operator.cancel(new RuntimeException("test"));

    // Then:
    verify(operator).cancelSseTasks();
  }

  @Test
  public void earlyTerminateMethodInterruptsSseTasks() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<BaseResultsBlock> dataBlocks = List.of(
        new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}), queryContext));
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        spy(new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService));

    _operatorRef.set(operator);

    // When:
    operator.earlyTerminate();

    // Then:
    verify(operator).cancelSseTasks();
  }

  @Test
  public void executionThreadShouldNotBlockOnLastResultsBlockWhenCancelled()
      throws Exception {
    // Given: operator with queue size 1
    DataSchema schema = new DataSchema(new String[]{"strCol", "intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT strCol, intCol FROM tbl");

    Map<String, String> opChainMetadata = new HashMap<>();
    opChainMetadata.put("maxStreamingPendingBlocks", "1");
    opChainMetadata.put("timeoutMs", "100000");
    OpChainExecutionContext context = OperatorTestUtil.getContext(opChainMetadata);
    CountDownLatch resultsBlockAdded = new CountDownLatch(1);

    ExecutorService executorService = Executors.newSingleThreadExecutor();
    LeafOperator operator =
        new LeafOperator(context, mockQueryRequests(1), schema, mock(QueryExecutor.class), executorService) {
          @Override
          void execute() {
            try {
              // Fill queue and block on second add
              SelectionResultsBlock dataBlock =
                  new SelectionResultsBlock(schema, Arrays.asList(new Object[]{"foo", 1}, new Object[]{"", 2}),
                      queryContext);
              // First data block is consumed by the first call of getNextBlock()
              addResultsBlock(dataBlock);
              // Second data block will remain in the blocking queue and block the third data block
              addResultsBlock(dataBlock);
              resultsBlockAdded.countDown();
              addResultsBlock(dataBlock);
            } catch (Exception e) {
              assertThat(e).isInstanceOf(InterruptedException.class);
            }
          }
        };

    // Main thread read the next block to start the execution
    assertThat(operator.getNextBlock()).isInstanceOf(MseBlock.Data.class);

    // Wait for blocking queue to fill up
    resultsBlockAdded.await();

    // Early terminate the operator, which will also clear the queue and interrupt the child
    operator.earlyTerminate();
    assertThat(operator.getNextBlock()).isSameAs(SuccessMseBlock.INSTANCE);

    // Child thread should exit
    executorService.shutdown();
    assertThat(executorService.awaitTermination(10, TimeUnit.SECONDS)).isTrue();

    operator.close();
  }

  @Test
  public void shouldPropagateDistinctEarlyTerminationReason() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT DISTINCT intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.EARLY_TERMINATION_REASON.getName(),
        EarlyTerminationReason.DISTINCT_MAX_ROWS.name());
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getStringSet(LeafOperator.StatKey.EARLY_TERMINATION_REASONS))
        .containsExactly(EarlyTerminationReason.DISTINCT_MAX_ROWS.name());

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.getEarlyTerminationReasons())
        .containsExactly(EarlyTerminationReason.DISTINCT_MAX_ROWS.name());
    assertThat(brokerResponse.isPartialResult()).isTrue();
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertThat(responseJson.path("earlyTerminationReasons").path(0).asText())
        .isEqualTo(EarlyTerminationReason.DISTINCT_MAX_ROWS.name());
    assertThat(responseJson.has("maxRowsInDistinctReached")).isFalse();
    assertThat(responseJson.has("maxRowsWithoutChangeInDistinctReached")).isFalse();
    assertThat(responseJson.has("maxExecutionTimeInDistinctReached")).isFalse();
    assertThat(responseJson.path("partialResult").asBoolean(false)).isTrue();

    operator.close();
  }

  @Test
  public void shouldPropagateRemoteAccessStats() {
    // Given:
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.NUM_REMOTE_ACCESSES.getName(), "7");
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.REMOTE_ACCESS_BYTES.getName(), "700");
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.NUM_DIRECT_REMOTE_ACCESSES.getName(), "2");
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.DIRECT_REMOTE_ACCESS_BYTES.getName(), "20");
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getLong(LeafOperator.StatKey.NUM_REMOTE_ACCESSES)).isEqualTo(7L);
    assertThat(leafStats.getLong(LeafOperator.StatKey.REMOTE_ACCESS_BYTES)).isEqualTo(700L);
    assertThat(leafStats.getLong(LeafOperator.StatKey.NUM_DIRECT_REMOTE_ACCESSES)).isEqualTo(2L);
    assertThat(leafStats.getLong(LeafOperator.StatKey.DIRECT_REMOTE_ACCESS_BYTES)).isEqualTo(20L);

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.getNumRemoteAccesses()).isEqualTo(7L);
    assertThat(brokerResponse.getRemoteAccessBytes()).isEqualTo(700L);
    assertThat(brokerResponse.getNumDirectRemoteAccesses()).isEqualTo(2L);
    assertThat(brokerResponse.getDirectRemoteAccessBytes()).isEqualTo(20L);
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertThat(responseJson.path("numRemoteAccesses").asLong()).isEqualTo(7L);
    assertThat(responseJson.path("remoteAccessBytes").asLong()).isEqualTo(700L);
    assertThat(responseJson.path("numDirectRemoteAccesses").asLong()).isEqualTo(2L);
    assertThat(responseJson.path("directRemoteAccessBytes").asLong()).isEqualTo(20L);

    operator.close();
  }

  /// A leaf that returns final results reports a function that returned an approximate result.
  @Test
  public void shouldPropagateApproximatedResult() {
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.APPROXIMATED_RESULT.getName(), "true");
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getBoolean(LeafOperator.StatKey.APPROXIMATED_RESULT)).isTrue();

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.isApproximatedResult()).isTrue();
    assertThat(JsonUtils.objectToJsonNode(brokerResponse).path("approximatedResult").asBoolean()).isTrue();
    operator.close();
  }

  @Test
  public void shouldSkipNoneEarlyTerminationReason() {
    assertSkippedEarlyTerminationReason(EarlyTerminationReason.NONE.name());
  }

  @Test
  public void shouldSkipUnknownEarlyTerminationReason() {
    assertSkippedEarlyTerminationReason("UNKNOWN_REASON");
  }

  @Test
  public void shouldSkipEmptyEarlyTerminationReason() {
    assertSkippedEarlyTerminationReason("");
  }

  @Test
  public void shouldSkipNullEarlyTerminationReason() {
    assertSkippedEarlyTerminationReason(null);
  }

  private void assertSkippedEarlyTerminationReason(@Nullable String earlyTerminationReason) {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT DISTINCT intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.EARLY_TERMINATION_REASON.getName(),
        earlyTerminationReason);
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getStringSet(LeafOperator.StatKey.EARLY_TERMINATION_REASONS)).isEmpty();

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.getEarlyTerminationReasons()).isEmpty();
    assertThat(brokerResponse.isPartialResult()).isFalse();

    operator.close();
  }

  @Test
  public void shouldReturnAggregationResultBlock() {
    // Given:
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT COUNT(*), SUM(intCol) FROM tbl");
    AggregationFunction[] aggFunctions = queryContext.getAggregationFunctions();
    AggregationResultsBlock aggBlock =
        new AggregationResultsBlock(aggFunctions, Arrays.asList(2L, 10.0), queryContext);
    DataSchema schema = aggBlock.getDataSchema();
    List<BaseResultsBlock> dataBlocks = List.of(aggBlock);
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asRowHeap().getRows();
    assertThat(rows).containsExactly(new Object[]{2L, 10.0});
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the aggregation block").isTrue();

    operator.close();
  }

  private static Table mockTable(DataSchema schema, List<Record> records) {
    Table table = mock(Table.class);
    when(table.getDataSchema()).thenReturn(schema);
    when(table.size()).thenReturn(records.size());
    when(table.iterator()).thenAnswer(inv -> records.iterator());
    return table;
  }

  @Test
  public void shouldReturnGroupByResultBlock() {
    // Given:
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT strCol, COUNT(*) FROM tbl GROUP BY strCol");
    DataSchema schema = new DataSchema(new String[]{"strCol", "count(*)"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.LONG});
    List<Record> records = List.of(new Record(new Object[]{"a", 3L}), new Record(new Object[]{null, 5L}));
    Table table = mockTable(schema, records);
    GroupByResultsBlock groupByBlock = new GroupByResultsBlock(table, queryContext);
    List<BaseResultsBlock> dataBlocks = List.of(groupByBlock);
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    RowHeapDataBlock rowBlock = ((MseBlock.Data) resultBlock).asRowHeap();
    assertThat(rowBlock.isTableBacked()).isTrue();
    assertThat(rowBlock.getNumRows()).isEqualTo(2);
    verify(table, never()).iterator();
    Iterator<Object[]> iterator = rowBlock.getRowIterator();
    assertThat(iterator.next()).isSameAs(records.get(0).getValues());
    assertThat(iterator.next()).isSameAs(records.get(1).getValues());
    assertThat(iterator).isExhausted();
    assertThat(rowBlock.getRowIterator().next()).isSameAs(records.get(0).getValues());
    List<Object[]> rows = rowBlock.getRows();
    assertThat(rowBlock.isTableBacked()).isFalse();
    assertThat(rows).containsExactly(new Object[]{"a", 3L}, new Object[]{null, 5L});
    assertThat(rows.get(0)).isSameAs(records.get(0).getValues());
    assertThat(rowBlock.getRows()).isSameAs(rows);
    assertThat(rowBlock.getRowIterator().next()).isSameAs(rows.get(0));
    verify(table, times(3)).iterator();
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the group-by block").isTrue();

    operator.close();
  }

  @Test
  public void shouldSerializeAggregationArrayFinalResult() {
    // Given:
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT FUNNELMATCHSTEP(tsCol, 1000, 1, stepCol) FROM tbl");
    queryContext.setServerReturnFinalResult(true);
    AggregationFunction[] aggFunctions = queryContext.getAggregationFunctions();
    PriorityQueue<FunnelStepEvent> stepEvents = new PriorityQueue<>(List.of(new FunnelStepEvent(1L, 0)));
    AggregationResultsBlock aggBlock = new AggregationResultsBlock(aggFunctions, List.of(stepEvents), queryContext);
    DataSchema schema = aggBlock.getDataSchema();
    List<BaseResultsBlock> dataBlocks = List.of(aggBlock);
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    ServerQueryRequest queryRequest = mock(ServerQueryRequest.class);
    when(queryRequest.getQueryContext()).thenReturn(queryContext);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), List.of(queryRequest), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asSerialized().asRowHeap().getRows();
    assertThat(rows).containsExactly(new Object[]{new int[]{1}});
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the aggregation block").isTrue();

    operator.close();
  }

  @Test
  public void shouldSerializeAggregationRawSketchFinalResult() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT DISTINCTCOUNTRAWHLL(col) FROM tbl");
    queryContext.setServerReturnFinalResult(true);
    AggregationFunction[] aggFunctions = queryContext.getAggregationFunctions();
    HyperLogLog hyperLogLog = new HyperLogLog(12);
    hyperLogLog.offer(1);
    AggregationResultsBlock aggBlock = new AggregationResultsBlock(aggFunctions, List.of(hyperLogLog), queryContext);
    DataSchema schema = aggBlock.getDataSchema();
    List<BaseResultsBlock> dataBlocks = List.of(aggBlock);
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    ServerQueryRequest queryRequest = mock(ServerQueryRequest.class);
    when(queryRequest.getQueryContext()).thenReturn(queryContext);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), List.of(queryRequest), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then: the raw sketch final result is stored as the serialized sketch
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asSerialized().asRowHeap().getRows();
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0)[0]).isEqualTo(aggFunctions[0].extractFinalResult(hyperLogLog).toString());
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the aggregation block").isTrue();

    operator.close();
  }

  @Test
  public void shouldSerializeTableBackedGroupByRawSketchFinalResult() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT strCol, DISTINCTCOUNTRAWHLL(intCol) FROM tbl GROUP BY strCol");
    queryContext.setServerReturnFinalResult(true);
    HyperLogLog hyperLogLog = new HyperLogLog(12);
    hyperLogLog.offer(1);
    Object finalResult = queryContext.getAggregationFunctions()[0].extractFinalResult(hyperLogLog);
    DataSchema schema = new DataSchema(new String[]{"strCol", "distinctcountrawhll(intCol)"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.STRING});
    List<Record> records = List.of(new Record(new Object[]{"a", finalResult}), new Record(new Object[]{null, null}));
    Table table = mockTable(schema, records);
    List<ServerQueryRequest> requests = mockQueryRequests(1);
    when(requests.get(0).getQueryContext()).thenReturn(queryContext);
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(new GroupByResultsBlock(table, queryContext)),
        new InstanceResponseBlock(new MetadataResultsBlock()));
    try (LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(), requests, schema, queryExecutor,
        _executorService)) {
      _operatorRef.set(operator);
      RowHeapDataBlock rowBlock = ((MseBlock.Data) operator.nextBlock()).asRowHeap();
      assertThat(rowBlock.isTableBacked()).isFalse();
      List<Object[]> rows = rowBlock.asSerialized().asRowHeap().getRows();
      assertThat(rows.get(0)).containsExactly("a", finalResult.toString());
      assertThat(rows.get(1)).containsExactly(null, null);
      assertThat(operator.nextBlock().isEos()).isTrue();
    }
  }

  @Test
  public void shouldConvertTableBackedGroupByResultsToDesiredSchema() {
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT strCol, COUNT(*) FROM tbl GROUP BY strCol");
    DataSchema inputSchema = new DataSchema(new String[]{"strCol", "count(*)"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.INT});
    DataSchema outputSchema = new DataSchema(new String[]{"strCol", "count(*)"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.LONG});
    List<Record> records = List.of(new Record(new Object[]{"a", 3}), new Record(new Object[]{null, null}));
    Table table = mockTable(inputSchema, records);
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(new GroupByResultsBlock(table, queryContext)),
        new InstanceResponseBlock(new MetadataResultsBlock()));
    try (LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1),
        outputSchema, queryExecutor, _executorService)) {
      _operatorRef.set(operator);
      RowHeapDataBlock rowBlock = ((MseBlock.Data) operator.nextBlock()).asRowHeap();
      assertThat(rowBlock.isTableBacked()).isFalse();
      verify(table).iterator();
      List<Object[]> rows = rowBlock.getRows();
      assertThat(rows.get(0)).containsExactly("a", 3L);
      assertThat(rows.get(1)).containsExactly(null, null);
      assertThat(rows.get(0)).isSameAs(records.get(0).getValues());
      assertThat(rowBlock.getDataSchema()).isEqualTo(outputSchema);
      assertThat(operator.nextBlock().isEos()).isTrue();
    }
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked", "deprecation"})
  public void shouldPreserveOwnedGroupByIntermediateResults() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT strCol, DISTINCTCOUNTBITMAP(intCol) FROM tbl GROUP BY strCol");
    AggregationFunction[] aggFunctions = queryContext.getAggregationFunctions();
    DataSchema schema = new DataSchema(new String[]{"strCol", "distinctcountbitmap(intCol)"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.OBJECT});
    RoaringBitmap bitmap = RoaringBitmap.bitmapOf(1, 2);
    List<Record> records = List.of(new Record(new Object[]{"a", bitmap}), new Record(new Object[]{null, null}));
    Table table = mockTable(schema, records);
    List<ServerQueryRequest> requests = mockQueryRequests(1);
    when(requests.get(0).getQueryContext()).thenReturn(queryContext);
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(new GroupByResultsBlock(table, queryContext)),
        new InstanceResponseBlock(new MetadataResultsBlock()));
    try (LeafOperator operator = new LeafOperator(OperatorTestUtil.getTracingContext(), requests, schema, queryExecutor,
        _executorService)) {
      _operatorRef.set(operator);
      RowHeapDataBlock rowBlock = ((MseBlock.Data) operator.nextBlock()).asRowHeap();
      verify(table, never()).iterator();
      // Hash exchange still relies on the deprecated aggregation-function attachment for intermediate-result serde.
      assertThat(rowBlock.getAggFunctions()).isSameAs(aggFunctions);
      assertThat(rowBlock.getRowIterator().next()[1]).isSameAs(bitmap);
      RowHeapDataBlock copy = rowBlock.copyObjectColumns();
      assertThat(rowBlock.isTableBacked()).isTrue();
      Object[] copiedRow = copy.getRows().get(0);
      assertThat(copiedRow).isNotSameAs(records.get(0).getValues());
      assertThat(copiedRow[1]).isNotSameAs(bitmap).isEqualTo(bitmap);
      bitmap.add(3);
      assertThat(copiedRow[1]).isEqualTo(RoaringBitmap.bitmapOf(1, 2));
      assertThat(copy.getRows().get(1)).containsExactly(null, null);
      DataBlock serialized = rowBlock.asSerialized().getDataBlock();
      assertThat(rowBlock.isTableBacked()).isFalse();
      assertThat(serialized.getNumberOfRows()).isEqualTo(2);
      assertThat(aggFunctions[0].deserializeIntermediateResult(serialized.getCustomObject(0, 1))).isEqualTo(bitmap);
      assertThat(serialized.getNullRowIds(0).contains(1)).isTrue();
      assertThat(serialized.getCustomObject(1, 1)).isNull();
      assertThat(operator.nextBlock().isEos()).isTrue();
    }
  }

  @Test
  public void shouldReturnDistinctResultBlock() {
    // Given:
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext("SELECT DISTINCT intCol FROM tbl");
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    List<Object[]> distinctRows = Arrays.asList(new Object[]{1}, new Object[]{2}, new Object[]{3});
    DistinctTable distinctTable = mock(DistinctTable.class);
    when(distinctTable.getDataSchema()).thenReturn(schema);
    when(distinctTable.size()).thenReturn(distinctRows.size());
    when(distinctTable.getRows()).thenReturn(distinctRows);
    DistinctResultsBlock distinctBlock = new DistinctResultsBlock(distinctTable, queryContext);
    List<BaseResultsBlock> dataBlocks = List.of(distinctBlock);
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(dataBlocks, metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    MseBlock resultBlock = operator.nextBlock();

    // Then:
    List<Object[]> rows = ((MseBlock.Data) resultBlock).asRowHeap().getRows();
    assertThat(rows).containsExactly(new Object[]{1}, new Object[]{2}, new Object[]{3});
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the distinct block").isTrue();

    operator.close();
  }

  @Test
  public void shouldPropagateLiteModeLeafStageLimitReached() {
    // Given:
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.LITE_MODE_LEAF_STAGE_LIMIT_REACHED.getName(),
        "true");
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getBoolean(LeafOperator.StatKey.LITE_MODE_LEAF_STAGE_LIMIT_REACHED)).isTrue();

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.isMseLiteLeafStageLimitReached()).isTrue();
    assertThat(brokerResponse.isPartialResult()).isTrue();
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertThat(responseJson.path("mseLiteLeafStageLimitReached").asBoolean(false)).isTrue();
    assertThat(responseJson.path("partialResult").asBoolean(false)).isTrue();

    operator.close();
  }

  @Test
  public void shouldNotSetLiteModeLeafStageLimitWhenNotReached() {
    // Given:
    DataSchema schema = new DataSchema(new String[]{"intCol"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    QueryExecutor queryExecutor = mockQueryExecutor(List.of(), metadataBlock);
    LeafOperator operator =
        new LeafOperator(OperatorTestUtil.getTracingContext(), mockQueryRequests(1), schema, queryExecutor,
            _executorService);
    _operatorRef.set(operator);

    // When:
    assertThat(operator.nextBlock().isEos()).as("Expected EOS after reading the metadata block").isTrue();

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertThat(leafStats.getBoolean(LeafOperator.StatKey.LITE_MODE_LEAF_STAGE_LIMIT_REACHED)).isFalse();

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertThat(brokerResponse.isMseLiteLeafStageLimitReached()).isFalse();
    assertThat(brokerResponse.isPartialResult()).isFalse();

    operator.close();
  }

  /// The SSE group-by of the leaf reached `numGroupsLimit` and dropped groups. With `errorOnNumGroupsLimit`, the leaf
  /// must fail: the intermediate aggregate cannot detect it when its groups are spread over workers that each stay
  /// under the limit.
  @Test
  public void shouldFailWhenLeafReachesNumGroupsLimitWithErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), null, List.of(),
        numGroupsLimitReachedMetadata());

    assertNumGroupsLimitError(operator.nextBlock());
    operator.close();
  }

  /// The error names the limit of the leaf from the query option when no hint overrides it.
  @Test
  public void shouldNameLeafNumGroupsLimitInError() {
    LeafOperator operator = groupByLeaf(
        Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true", QueryOptionKey.NUM_GROUPS_LIMIT, "10"), null,
        List.of(), numGroupsLimitReachedMetadata());

    MseBlock block = operator.nextBlock();
    assertNumGroupsLimitError(block);
    String message = ((ErrorMseBlock) block).getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertThat(message).contains("stops at 10 groups per segment");
    operator.close();
  }

  /// When the boundary aggregate sets `num_groups_limit`, the leaf uses that limit instead of `numGroupsLimit` and
  /// names it in the error.
  @Test
  public void shouldNameLeafNumGroupsLimitFromHintOverQueryOption() {
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        Map.of(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT, "25")));
    AggregateNode aggBoundary = new AggregateNode(0, GROUP_BY_SCHEMA, nodeHint, List.of(), List.of(), List.of(),
        List.of(0), AggregateNode.AggType.LEAF, false, null, 0);
    LeafOperator aggOperator = groupByLeaf(
        Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true", QueryOptionKey.NUM_GROUPS_LIMIT, "10"), aggBoundary,
        mockQueryExecutor(List.of(), numGroupsLimitReachedMetadata()));

    MseBlock aggBlock = aggOperator.nextBlock();
    assertNumGroupsLimitError(aggBlock);
    String aggMessage =
        ((ErrorMseBlock) aggBlock).getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertThat(aggMessage).contains("stops at 25 groups per segment");
    aggOperator.close();

    MvAggregateNode mvBoundary = new MvAggregateNode(0, GROUP_BY_SCHEMA, nodeHint, List.of(), List.of(), List.of(),
        List.of(0), AggregateNode.AggType.LEAF, false, null, 0, List.of(0));
    LeafOperator mvOperator = groupByLeaf(
        Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true", QueryOptionKey.NUM_GROUPS_LIMIT, "10"), mvBoundary,
        mockQueryExecutor(List.of(), numGroupsLimitReachedMetadata()));

    MseBlock mvBlock = mvOperator.nextBlock();
    assertNumGroupsLimitError(mvBlock);
    String mvMessage = ((ErrorMseBlock) mvBlock).getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertThat(mvMessage).contains("stops at 25 groups per segment");
    mvOperator.close();
  }

  /// A streamed partial block already carries the flag, so the leaf fails before the SSE finishes. The executor
  /// does not return until the leaf has returned the error block.
  @Test
  public void shouldFailOnStreamedBlockThatReachedNumGroupsLimit()
      throws Exception {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT intCol, COUNT(*) FROM tbl GROUP BY intCol");
    GroupByResultsBlock streamed = new GroupByResultsBlock(GROUP_BY_SCHEMA, List.of(), queryContext);
    streamed.setNumGroupsLimitReached(true);
    CountDownLatch errorReturned = new CountDownLatch(1);
    QueryExecutor queryExecutor = mock(QueryExecutor.class);
    when(queryExecutor.execute(any(), any(), any())).thenAnswer(invocation -> {
      _operatorRef.get().addResultsBlock(streamed);
      errorReturned.await(10, TimeUnit.SECONDS);
      return new InstanceResponseBlock(new MetadataResultsBlock());
    });
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"),
        aggregateBoundary(null), queryExecutor);

    MseBlock block = operator.nextBlock();
    assertThat(errorReturned.getCount()).as("The SSE must still be running when the leaf fails").isEqualTo(1);
    errorReturned.countDown();
    assertNumGroupsLimitError(block);
    operator.close();
  }

  @Test
  public void shouldFailWhenMvAggregateLeafReachesNumGroupsLimit() {
    MvAggregateNode mvAggregateNode = new MvAggregateNode(0, GROUP_BY_SCHEMA, PlanNode.NodeHint.EMPTY, List.of(),
        List.of(), List.of(), List.of(0), AggregateNode.AggType.LEAF, false, null, 0, List.of(0));
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), mvAggregateNode,
        mockQueryExecutor(List.of(), numGroupsLimitReachedMetadata()));

    assertNumGroupsLimitError(operator.nextBlock());
    operator.close();
  }

  /// A leaf without an aggregate at its boundary has no group limit, so it ignores the option.
  @Test
  public void shouldIgnoreErrorOnNumGroupsLimitWithoutLeafAggregate() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"),
        mock(PlanNode.class), mockQueryExecutor(List.of(), numGroupsLimitReachedMetadata()));

    assertThat(operator.nextBlock().isEos()).isTrue();
    operator.close();
  }

  /// A failure of the single-stage engine is more specific than the limit, so the leaf reports it.
  @Test
  public void shouldReportSseExceptionOverNumGroupsLimit() {
    InstanceResponseBlock metadataBlock = numGroupsLimitReachedMetadata();
    metadataBlock.addException(QueryErrorCode.SERVER_SEGMENT_MISSING, "segment is missing");
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), null, List.of(),
        metadataBlock);

    MseBlock block = operator.nextBlock();
    assertThat(block.isError()).as("Expected an error block but got: " + block).isTrue();
    assertThat(((ErrorMseBlock) block).getMainErrorCode()).isEqualTo(QueryErrorCode.SERVER_SEGMENT_MISSING);
    operator.close();
  }

  @Test
  public void shouldReportNumGroupsLimitWithoutErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(), null, List.of(), numGroupsLimitReachedMetadata());

    assertThat(operator.nextBlock().isEos()).isTrue();
    assertThat(operator.copyStatMaps().getBoolean(LeafOperator.StatKey.NUM_GROUPS_LIMIT_REACHED)).isTrue();
    operator.close();
  }

  @Test
  public void shouldNotFailBelowNumGroupsLimitWithErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), null, List.of(),
        new InstanceResponseBlock(new MetadataResultsBlock()));

    assertThat(operator.nextBlock().isEos()).isTrue();
    operator.close();
  }

  /// The `error_on_num_groups_limit` hint of the leaf aggregate wins over the query option, as in
  /// [AggregateOperator].
  @Test
  public void shouldLetLeafAggregateHintDisableErrorOnNumGroupsLimitOption() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), "false",
        List.of(), numGroupsLimitReachedMetadata());

    assertThat(operator.nextBlock().isEos()).isTrue();
    operator.close();
  }

  @Test
  public void shouldLetLeafAggregateHintEnableErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(), "true", List.of(), numGroupsLimitReachedMetadata());

    assertNumGroupsLimitError(operator.nextBlock());
    operator.close();
  }

  private static InstanceResponseBlock numGroupsLimitReachedMetadata() {
    InstanceResponseBlock metadataBlock = new InstanceResponseBlock(new MetadataResultsBlock());
    metadataBlock.getResponseMetadata().put(DataTable.MetadataKey.NUM_GROUPS_LIMIT_REACHED.getName(), "true");
    return metadataBlock;
  }

  /// Builds a leaf whose boundary is a leaf [AggregateNode], with an optional `error_on_num_groups_limit` hint.
  private LeafOperator groupByLeaf(Map<String, String> queryOptions, @Nullable String errorOnNumGroupsLimitHint,
      List<BaseResultsBlock> dataBlocks, InstanceResponseBlock metadataBlock) {
    return groupByLeaf(queryOptions, aggregateBoundary(errorOnNumGroupsLimitHint),
        mockQueryExecutor(dataBlocks, metadataBlock));
  }

  private LeafOperator groupByLeaf(Map<String, String> queryOptions, PlanNode boundaryNode,
      QueryExecutor queryExecutor) {
    ServerPlanRequestContext leafStageContext = mock(ServerPlanRequestContext.class);
    when(leafStageContext.getLeafStageBoundaryNode()).thenReturn(boundaryNode);
    OpChainExecutionContext context = OperatorTestUtil.getContext(queryOptions);
    context.setLeafStageContext(leafStageContext);
    LeafOperator operator =
        new LeafOperator(context, mockQueryRequests(1), GROUP_BY_SCHEMA, queryExecutor, _executorService);
    _operatorRef.set(operator);
    return operator;
  }

  private static AggregateNode aggregateBoundary(@Nullable String errorOnNumGroupsLimitHint) {
    PlanNode.NodeHint nodeHint = errorOnNumGroupsLimitHint == null ? PlanNode.NodeHint.EMPTY
        : new PlanNode.NodeHint(Map.of(PinotHintOptions.AGGREGATE_HINT_OPTIONS,
            Map.of(PinotHintOptions.AggregateOptions.ERROR_ON_NUM_GROUPS_LIMIT, errorOnNumGroupsLimitHint)));
    return new AggregateNode(0, GROUP_BY_SCHEMA, nodeHint, List.of(), List.of(), List.of(), List.of(0),
        AggregateNode.AggType.LEAF, false, null, 0);
  }

  private static void assertNumGroupsLimitError(MseBlock block) {
    assertThat(block.isError()).as("Expected an error block but got: " + block).isTrue();
    ErrorMseBlock errorBlock = (ErrorMseBlock) block;
    assertThat(errorBlock.getMainErrorCode()).isEqualTo(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    String message = errorBlock.getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertThat(message)
        .contains("NUM_GROUPS_LIMIT has been reached", "numGroupsLimit query option or the num_groups_limit hint");
  }
}
