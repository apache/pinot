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
import java.util.Set;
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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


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
    assertEquals(idleWorkers(List.of(mockQueryRequest(true))), 0,
        "expected a worker with a segment assigned not to count as idle");
  }

  @Test
  public void shouldReportIdleWorkerWhenNoSegmentIsAssigned() {
    assertEquals(idleWorkers(List.of(mockQueryRequest(false))), 1,
        "expected a worker with no segment assigned to be counted as idle");
  }

  /// A hybrid table produces one request per table type; having segments in either of them is enough.
  @Test
  public void shouldNotReportIdleWorkerWhenOnlyTheSecondRequestHasSegments() {
    assertEquals(idleWorkers(List.of(mockQueryRequest(false), mockQueryRequest(true))), 0,
        "expected segments on any of the requests to keep the worker out of the idle count");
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
    assertEquals(rows.get(0), new Object[]{"foo", 1});
    assertEquals(rows.get(1), new Object[]{"", 2});
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading 2 blocks");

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
    assertEquals(firstCount, 3, "Expected MAILBOX_RECEIVE, PIPELINE_BREAKER, LEAF");
    assertEquals(secondCount, firstCount, "calculateStats() must be idempotent for a pipeline-breaker leaf");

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
    assertEquals(rows.get(0), new Object[]{1, 1660000000000L, 1});
    assertEquals(rows.get(1), new Object[]{0, 1600000000000L, 0});
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading 2 blocks");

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
    assertEquals(rows1.get(0), new Object[]{"foo", 1});
    assertEquals(rows1.get(1), new Object[]{"", 2});
    assertEquals(rows2.get(0), new Object[]{"bar", 3});
    assertEquals(rows2.get(1), new Object[]{"foo", 4});
    assertTrue(resultBlock3.isEos(), "Expected EOS after reading 2 blocks");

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
    assertTrue(operator.nextBlock().isData());
    assertTrue(operator.nextBlock().isData());
    assertTrue(operator.nextBlock().isData());
    assertTrue(operator.nextBlock().isData());
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading 5 blocks");

    operator.close();
  }

  /// A hybrid table runs one execution per table. When one of them throws, the query must fail instead of returning
  /// the rows of the other table only.
  @Test
  public void shouldGetErrorBlockWhenOneHybridTableExecutionThrows() {
    MseBlock lastBlock = runHybridTableWithOneFailingExecution(new RuntimeException("boom"));

    assertTrue(lastBlock.isError(), "Expected an error block, got: " + lastBlock);
    Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) lastBlock).getErrorMessages();
    assertEquals(errorMessages.keySet(), Set.of(QueryErrorCode.INTERNAL));
    assertTrue(errorMessages.get(QueryErrorCode.INTERNAL).contains("boom"));
  }

  /// A terminated execution of one table of a hybrid table keeps the error code of the termination.
  @Test
  public void shouldKeepTerminationErrorCodeWhenOneHybridTableExecutionIsTerminated() {
    MseBlock lastBlock = runHybridTableWithOneFailingExecution(
        new TerminationException(QueryErrorCode.QUERY_CANCELLATION, "cancelled by test"));

    assertTrue(lastBlock.isError(), "Expected an error block, got: " + lastBlock);
    Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) lastBlock).getErrorMessages();
    assertEquals(errorMessages, Map.of(QueryErrorCode.QUERY_CANCELLATION, "cancelled by test"));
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

      assertTrue(block.isError(), "Expected an error block, got: " + block);
      assertEquals(((ErrorMseBlock) block).getErrorMessages().keySet(), Set.of(QueryErrorCode.INTERNAL));
      assertTrue(blockingExecutionInterrupted.await(5, TimeUnit.SECONDS),
          "The other execution of the hybrid table was not interrupted");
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

      assertTrue(block.isError(), "Expected an error block, got: " + block);
      Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) block).getErrorMessages();
      assertEquals(errorMessages.keySet(), Set.of(QueryErrorCode.INTERNAL));
      assertTrue(errorMessages.get(QueryErrorCode.INTERNAL).contains("deep filter"));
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
      assertTrue(operator.nextBlock().isError());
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
    assertTrue(resultBlock.isEos());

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
              assertTrue(e instanceof InterruptedException);
            }
          }
        };

    // Main thread read the next block to start the execution
    assertTrue(operator.getNextBlock() instanceof MseBlock.Data);

    // Wait for blocking queue to fill up
    resultsBlockAdded.await();

    // Early terminate the operator, which will also clear the queue and interrupt the child
    operator.earlyTerminate();
    assertSame(operator.getNextBlock(), SuccessMseBlock.INSTANCE);

    // Child thread should exit
    executorService.shutdown();
    assertTrue(executorService.awaitTermination(10, TimeUnit.SECONDS));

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
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertEquals(List.copyOf(leafStats.getStringSet(LeafOperator.StatKey.EARLY_TERMINATION_REASONS)),
        List.of(EarlyTerminationReason.DISTINCT_MAX_ROWS.name()));

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertEquals(brokerResponse.getEarlyTerminationReasons(), List.of(EarlyTerminationReason.DISTINCT_MAX_ROWS.name()));
    assertTrue(brokerResponse.isPartialResult());
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertEquals(responseJson.path("earlyTerminationReasons").path(0).asText(),
        EarlyTerminationReason.DISTINCT_MAX_ROWS.name());
    assertFalse(responseJson.has("maxRowsInDistinctReached"));
    assertFalse(responseJson.has("maxRowsWithoutChangeInDistinctReached"));
    assertFalse(responseJson.has("maxExecutionTimeInDistinctReached"));
    assertTrue(responseJson.path("partialResult").asBoolean(false));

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
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertEquals(leafStats.getLong(LeafOperator.StatKey.NUM_REMOTE_ACCESSES), 7L);
    assertEquals(leafStats.getLong(LeafOperator.StatKey.REMOTE_ACCESS_BYTES), 700L);
    assertEquals(leafStats.getLong(LeafOperator.StatKey.NUM_DIRECT_REMOTE_ACCESSES), 2L);
    assertEquals(leafStats.getLong(LeafOperator.StatKey.DIRECT_REMOTE_ACCESS_BYTES), 20L);

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertEquals(brokerResponse.getNumRemoteAccesses(), 7L);
    assertEquals(brokerResponse.getRemoteAccessBytes(), 700L);
    assertEquals(brokerResponse.getNumDirectRemoteAccesses(), 2L);
    assertEquals(brokerResponse.getDirectRemoteAccessBytes(), 20L);
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertEquals(responseJson.path("numRemoteAccesses").asLong(), 7L);
    assertEquals(responseJson.path("remoteAccessBytes").asLong(), 700L);
    assertEquals(responseJson.path("numDirectRemoteAccesses").asLong(), 2L);
    assertEquals(responseJson.path("directRemoteAccessBytes").asLong(), 20L);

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

    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertTrue(leafStats.getBoolean(LeafOperator.StatKey.APPROXIMATED_RESULT));

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertTrue(brokerResponse.isApproximatedResult());
    assertTrue(JsonUtils.objectToJsonNode(brokerResponse).path("approximatedResult").asBoolean());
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
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertTrue(leafStats.getStringSet(LeafOperator.StatKey.EARLY_TERMINATION_REASONS).isEmpty());

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertTrue(brokerResponse.getEarlyTerminationReasons().isEmpty());
    assertFalse(brokerResponse.isPartialResult());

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
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{2L, 10.0});
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the aggregation block");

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
    assertTrue(rowBlock.isTableBacked());
    assertEquals(rowBlock.getNumRows(), 2);
    verify(table, never()).iterator();
    Iterator<Object[]> iterator = rowBlock.getRowIterator();
    assertSame(iterator.next(), records.get(0).getValues());
    assertSame(iterator.next(), records.get(1).getValues());
    assertFalse(iterator.hasNext());
    assertSame(rowBlock.getRowIterator().next(), records.get(0).getValues());
    List<Object[]> rows = rowBlock.getRows();
    assertFalse(rowBlock.isTableBacked());
    assertEquals(rows.size(), 2);
    assertEquals(rows.get(0), new Object[]{"a", 3L});
    assertEquals(rows.get(1), new Object[]{null, 5L});
    assertSame(rows.get(0), records.get(0).getValues());
    assertSame(rowBlock.getRows(), rows);
    assertSame(rowBlock.getRowIterator().next(), rows.get(0));
    verify(table, times(3)).iterator();
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the group-by block");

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
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0), new Object[]{new int[]{1}});
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the aggregation block");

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
    assertEquals(rows.size(), 1);
    assertEquals(rows.get(0)[0], aggFunctions[0].extractFinalResult(hyperLogLog).toString());
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the aggregation block");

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
      assertFalse(rowBlock.isTableBacked());
      List<Object[]> rows = rowBlock.asSerialized().asRowHeap().getRows();
      assertEquals(rows.get(0), new Object[]{"a", finalResult.toString()});
      assertEquals(rows.get(1), new Object[]{null, null});
      assertTrue(operator.nextBlock().isEos());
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
      assertFalse(rowBlock.isTableBacked());
      verify(table).iterator();
      List<Object[]> rows = rowBlock.getRows();
      assertEquals(rows.get(0), new Object[]{"a", 3L});
      assertEquals(rows.get(1), new Object[]{null, null});
      assertSame(rows.get(0), records.get(0).getValues());
      assertEquals(rowBlock.getDataSchema(), outputSchema);
      assertTrue(operator.nextBlock().isEos());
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
      assertSame(rowBlock.getAggFunctions(), aggFunctions);
      assertSame(rowBlock.getRowIterator().next()[1], bitmap);
      RowHeapDataBlock copy = rowBlock.copyObjectColumns();
      assertTrue(rowBlock.isTableBacked());
      Object[] copiedRow = copy.getRows().get(0);
      assertNotSame(copiedRow, records.get(0).getValues());
      assertNotSame(copiedRow[1], bitmap);
      assertEquals(copiedRow[1], bitmap);
      bitmap.add(3);
      assertEquals(copiedRow[1], RoaringBitmap.bitmapOf(1, 2));
      assertEquals(copy.getRows().get(1), new Object[]{null, null});
      DataBlock serialized = rowBlock.asSerialized().getDataBlock();
      assertFalse(rowBlock.isTableBacked());
      assertEquals(serialized.getNumberOfRows(), 2);
      assertEquals(aggFunctions[0].deserializeIntermediateResult(serialized.getCustomObject(0, 1)), bitmap);
      assertTrue(serialized.getNullRowIds(0).contains(1));
      assertNull(serialized.getCustomObject(1, 1));
      assertTrue(operator.nextBlock().isEos());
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
    assertEquals(rows.size(), 3);
    assertEquals(rows.get(0), new Object[]{1});
    assertEquals(rows.get(1), new Object[]{2});
    assertEquals(rows.get(2), new Object[]{3});
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the distinct block");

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
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertTrue(leafStats.getBoolean(LeafOperator.StatKey.LITE_MODE_LEAF_STAGE_LIMIT_REACHED));

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertTrue(brokerResponse.isMseLiteLeafStageLimitReached());
    assertTrue(brokerResponse.isPartialResult());
    JsonNode responseJson = JsonUtils.objectToJsonNode(brokerResponse);
    assertTrue(responseJson.path("mseLiteLeafStageLimitReached").asBoolean(false));
    assertTrue(responseJson.path("partialResult").asBoolean(false));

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
    assertTrue(operator.nextBlock().isEos(), "Expected EOS after reading the metadata block");

    // Then:
    StatMap<LeafOperator.StatKey> leafStats = operator.copyStatMaps();
    assertFalse(leafStats.getBoolean(LeafOperator.StatKey.LITE_MODE_LEAF_STAGE_LIMIT_REACHED));

    BrokerResponseNativeV2 brokerResponse = new BrokerResponseNativeV2();
    MultiStageOperator.Type.LEAF.mergeInto(brokerResponse, leafStats);
    assertFalse(brokerResponse.isMseLiteLeafStageLimitReached());
    assertFalse(brokerResponse.isPartialResult());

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
    assertTrue(message.contains("stops at 10 groups per segment"), message);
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
    assertTrue(aggMessage.contains("stops at 25 groups per segment"), aggMessage);
    aggOperator.close();

    MvAggregateNode mvBoundary = new MvAggregateNode(0, GROUP_BY_SCHEMA, nodeHint, List.of(), List.of(), List.of(),
        List.of(0), AggregateNode.AggType.LEAF, false, null, 0, List.of(0));
    LeafOperator mvOperator = groupByLeaf(
        Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true", QueryOptionKey.NUM_GROUPS_LIMIT, "10"), mvBoundary,
        mockQueryExecutor(List.of(), numGroupsLimitReachedMetadata()));

    MseBlock mvBlock = mvOperator.nextBlock();
    assertNumGroupsLimitError(mvBlock);
    String mvMessage = ((ErrorMseBlock) mvBlock).getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertTrue(mvMessage.contains("stops at 25 groups per segment"), mvMessage);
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
    assertEquals(errorReturned.getCount(), 1, "The SSE must still be running when the leaf fails");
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

    assertTrue(operator.nextBlock().isEos());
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
    assertTrue(block.isError(), "Expected an error block but got: " + block);
    assertEquals(((ErrorMseBlock) block).getMainErrorCode(), QueryErrorCode.SERVER_SEGMENT_MISSING);
    operator.close();
  }

  @Test
  public void shouldReportNumGroupsLimitWithoutErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(), null, List.of(), numGroupsLimitReachedMetadata());

    assertTrue(operator.nextBlock().isEos());
    assertTrue(operator.copyStatMaps().getBoolean(LeafOperator.StatKey.NUM_GROUPS_LIMIT_REACHED));
    operator.close();
  }

  @Test
  public void shouldNotFailBelowNumGroupsLimitWithErrorOnNumGroupsLimit() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), null, List.of(),
        new InstanceResponseBlock(new MetadataResultsBlock()));

    assertTrue(operator.nextBlock().isEos());
    operator.close();
  }

  /// The `error_on_num_groups_limit` hint of the leaf aggregate wins over the query option, as in
  /// [AggregateOperator].
  @Test
  public void shouldLetLeafAggregateHintDisableErrorOnNumGroupsLimitOption() {
    LeafOperator operator = groupByLeaf(Map.of(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT, "true"), "false",
        List.of(), numGroupsLimitReachedMetadata());

    assertTrue(operator.nextBlock().isEos());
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
    assertTrue(block.isError(), "Expected an error block but got: " + block);
    ErrorMseBlock errorBlock = (ErrorMseBlock) block;
    assertEquals(errorBlock.getMainErrorCode(), QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    String message = errorBlock.getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED);
    assertTrue(message.contains("NUM_GROUPS_LIMIT has been reached"), message);
    assertTrue(message.contains("numGroupsLimit query option or the num_groups_limit hint"), message);
  }
}
