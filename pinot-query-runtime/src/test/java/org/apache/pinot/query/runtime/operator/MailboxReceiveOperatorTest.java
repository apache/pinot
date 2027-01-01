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

import java.io.IOException;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.calcite.rel.RelDistribution;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.mailbox.ReceivingMailbox;
import org.apache.pinot.query.planner.physical.MailboxIdUtils;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.routing.MailboxInfo;
import org.apache.pinot.query.routing.MailboxInfos;
import org.apache.pinot.query.routing.SharedMailboxInfos;
import org.apache.pinot.query.routing.StageMetadata;
import org.apache.pinot.query.routing.WorkerMetadata;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.runtime.operator.MultiStageOperator.Type;
import org.apache.pinot.query.runtime.plan.MultiStageQueryStats;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.segment.spi.memory.DataBuffer;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.mockito.Mock;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.INT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class MailboxReceiveOperatorTest {
  private static final DataSchema DATA_SCHEMA =
      new DataSchema(new String[]{"col1", "col2"}, new DataSchema.ColumnDataType[]{INT, INT});
  private static final String MAILBOX_ID_1 = MailboxIdUtils.toMailboxId(0, 1, 0, 0, 0);
  private static final String MAILBOX_ID_2 = MailboxIdUtils.toMailboxId(0, 1, 1, 0, 0);

  private StageMetadata _stageMetadataBoth;
  private StageMetadata _stageMetadata1;

  private AutoCloseable _mocks;
  @Mock
  private MailboxService _mailboxService;
  @Mock
  private ReceivingMailbox _mailbox1;
  @Mock
  private ReceivingMailbox _mailbox2;

  @BeforeClass
  public void setUp() {
    MailboxInfos mailboxInfosBoth = new SharedMailboxInfos(new MailboxInfo("localhost", 1234, List.of(0, 1)));
    _stageMetadataBoth = new StageMetadata(0, Stream.of(0, 1)
        .map(workerId -> new WorkerMetadata(workerId, Map.of(1, mailboxInfosBoth), Map.of()))
        .collect(Collectors.toList()), Map.of());
    MailboxInfos mailboxInfos1 = new SharedMailboxInfos(new MailboxInfo("localhost", 1234, List.of(0)));
    _stageMetadata1 =
        new StageMetadata(0, List.of(new WorkerMetadata(0, Map.of(1, mailboxInfos1), Map.of())), Map.of());
  }

  @BeforeMethod
  public void setUpMethod() {
    _mocks = openMocks(this);
    when(_mailboxService.getHostname()).thenReturn("localhost");
    when(_mailboxService.getPort()).thenReturn(1234);
    when(_mailbox1.getStatMap()).thenReturn(new StatMap<>(ReceivingMailbox.StatKey.class));
    when(_mailbox2.getStatMap()).thenReturn(new StatMap<>(ReceivingMailbox.StatKey.class));
  }

  @AfterMethod
  public void tearDownMethod()
      throws Exception {
    _mocks.close();
  }

  @Test(expectedExceptions = IllegalStateException.class, expectedExceptionsMessageRegExp = ".*RANGE_DISTRIBUTED.*")
  public void shouldThrowRangeDistributionNotSupported() {
    getOperator(_stageMetadata1, RelDistribution.Type.RANGE_DISTRIBUTED);
  }

  @Test
  public void shouldTimeout() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON,
        System.currentTimeMillis() + 100L)) {
      MseBlock block = operator.nextBlock();
      assertTrue(block.isError());
      Map<QueryErrorCode, String> errorMessages = ((ErrorMseBlock) block).getErrorMessages();
      assertTrue(errorMessages.containsKey(QueryErrorCode.EXECUTION_TIMEOUT),
          "Error messages " + errorMessages + " should contain " + QueryErrorCode.EXECUTION_TIMEOUT);
    }
  }

  @Test
  public void shouldReceiveEosDirectlyFromSender() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON)) {
      assertTrue(operator.nextBlock().isSuccess());
    }
  }

  @Test
  public void shouldReceiveSingletonMailbox() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    Object[] row = new Object[]{1, 1};
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON)) {
      List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
      assertEquals(resultRows.size(), 1);
      assertEquals(resultRows.get(0), row);
      assertTrue(operator.nextBlock().isSuccess());
    }
  }

  /// A mailbox receive operator is idle on the workers where it received nothing, which is what tells a worker
  /// that was handed no data apart from one that was handed data and filtered it away downstream.
  @Test
  public void shouldNotReportIdleWorkerWhenRowsAreReceived() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, new Object[]{1, 1}),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON)) {
      drain(operator);
      assertEquals(operator.copyStatMaps().getInt(BaseMailboxReceiveOperator.StatKey.NON_ACTIVE_WORKERS), 0,
          "expected receiving a row to keep this worker out of the idle count");
    }
  }

  @Test
  public void shouldReportIdleWorkerWhenNoRowIsReceived() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON)) {
      drain(operator);
      // Collected more than once, as the runtime does, so a derivation moved onto the shared stat map would show up
      // here as a doubled count.
      operator.copyStatMaps();
      assertEquals(operator.copyStatMaps().getInt(BaseMailboxReceiveOperator.StatKey.NON_ACTIVE_WORKERS), 1,
          "expected a worker that received no row to be counted as idle");
    }
  }

  private static void drain(MailboxReceiveOperator operator) {
    MseBlock block = operator.nextBlock();
    while (block.isData()) {
      block = operator.nextBlock();
    }
  }

  @Test
  public void shouldReceiveSingletonErrorMailbox() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    String errorMessage = "TEST ERROR";
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.errorWithStats(new RuntimeException(errorMessage), List.of()));
    try (MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON)) {
      MseBlock block = operator.nextBlock();
      assertTrue(block.isError());
      assertTrue(((ErrorMseBlock) block).getErrorMessages().get(QueryErrorCode.UNKNOWN).contains(errorMessage));
    }
  }

  @Test
  public void shouldReceiveMailboxFromTwoServersOneNull() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(null, OperatorTestUtil.eosWithEmptyStats());
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(_mailbox2);
    Object[] row = new Object[]{1, 1};
    when(_mailbox2.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED)) {
      List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
      assertEquals(resultRows.size(), 1);
      assertEquals(resultRows.get(0), row);
      assertTrue(operator.nextBlock().isSuccess());
    }
  }

  @Test
  public void shouldReceiveMailboxFromTwoServers() {
    Object[] row1 = new Object[]{1, 1};
    Object[] row2 = new Object[]{2, 2};
    Object[] row3 = new Object[]{3, 3};
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row1),
        OperatorTestUtil.blockWithStats(DATA_SCHEMA, row3), OperatorTestUtil.eosWithEmptyStats());
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(_mailbox2);
    when(_mailbox2.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row2),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED)) {
      // Receive first block from server1
      assertEquals(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows().get(0), row1);
      // Receive second block from server2
      assertEquals(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows().get(0), row2);
      // Receive third block from server1
      assertEquals(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows().get(0), row3);
      assertTrue(operator.nextBlock().isSuccess());
    }
  }

  @Test
  public void shouldGetReceptionReceiveErrorMailbox() {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    String errorMessage = "TEST ERROR";
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.errorWithEmptyStats(new RuntimeException(errorMessage)));
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(_mailbox2);
    Object[] row = new Object[]{3, 3};
    when(_mailbox2.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED)) {
      MseBlock block = operator.nextBlock();
      assertTrue(block.isError());
      assertTrue(((ErrorMseBlock) block).getErrorMessages().get(QueryErrorCode.UNKNOWN).contains(errorMessage));
    }
  }

  /// A mailbox whose sender has not finished stays in the service's cache until it expires, and the reader callback
  /// it holds keeps the stream that adapts it reachable. That stream must not point back at the operator, or every
  /// failed query would pin its operator tree and execution context for as long as the mailbox lingers.
  @Test
  public void shouldNotStayReachableFromTheMailboxAfterAnError()
      throws InterruptedException {
    ReceivingMailbox mailbox = new ReceivingMailbox(MAILBOX_ID_1);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(mailbox);
    MailboxReceiveOperator operator = getOperator(_stageMetadata1, RelDistribution.Type.SINGLETON);
    mailbox.offer(ErrorMseBlock.fromException(new RuntimeException("TEST ERROR")), List.of(), 1000L);
    assertTrue(operator.nextBlock().isError());
    operator.cancel(new RuntimeException("TEST ERROR"));
    operator.close();

    ReferenceQueue<MailboxReceiveOperator> queue = new ReferenceQueue<>();
    WeakReference<MailboxReceiveOperator> operatorRef = new WeakReference<>(operator, queue);
    operator = null;
    assertTrue(awaitCleared(operatorRef, queue), "the mailbox must not keep the closed operator reachable");
    // The mailbox is the retention path under test, so it has to stay strongly reachable until this point.
    assertEquals(mailbox.getId(), MAILBOX_ID_1);
  }

  /// A mailbox whose sender has not finished stays in the service's cache after the operator is done with it, so that
  /// the sender finds it cancelled. Meanwhile it must not keep the [QueryThreadContext] of the operator: that context
  /// references the execution context that all the stages of the query on the instance share, and through it large
  /// objects such as the per-segment operators of the leaf stage.
  @Test
  public void shouldNotKeepTheQueryFromMailboxesOfRunningSendersWhenClosed() {
    ReceivingMailbox mailbox1 = new ReceivingMailbox(MAILBOX_ID_1);
    ReceivingMailbox mailbox2 = new ReceivingMailbox(MAILBOX_ID_2);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(mailbox1);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(mailbox2);
    MailboxReceiveOperator operator;
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED);
    }
    assertNotNull(mailbox1.getReceiveOperatorThreadContext());
    assertNotNull(mailbox2.getReceiveOperatorThreadContext());

    // Closed before the senders send anything, like a receive operator whose data another runtime reads
    operator.close();

    assertNull(mailbox1.getReceiveOperatorThreadContext());
    assertNull(mailbox2.getReceiveOperatorThreadContext());
    verify(_mailboxService, never()).releaseReceivingMailbox(any());
  }

  @Test
  public void shouldDetachRunningMailboxAfterCompletedMailboxAndDataRead() {
    ReceivingMailbox completed = new ReceivingMailbox(MAILBOX_ID_1);
    ReceivingMailbox running = new ReceivingMailbox(MAILBOX_ID_2);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(completed);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(running);
    MailboxReceiveOperator operator;
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED);
    }
    completed.offer(SuccessMseBlock.INSTANCE, List.of(), 1000L);
    running.offer(OperatorTestUtil.block(DATA_SCHEMA, new Object[]{1, 1}), List.of(), 1000L);
    assertTrue(operator.nextBlock().isData());
    // No second read clears the completed-stream list, and the other sender has not finished.
    operator.close();
    assertTrue(running.isReaderDetached(), "Cached running mailbox must not retain the consumer or completed stream");
    assertNull(running.getReceiveOperatorThreadContext());
    verify(_mailboxService).releaseReceivingMailbox(completed);
    verify(_mailboxService, never()).releaseReceivingMailbox(running);
  }

  @Test
  public void shouldReleaseMailboxesOfFinishedSendersAfterAnError() {
    ReceivingMailbox mailbox1 = new ReceivingMailbox(MAILBOX_ID_1);
    ReceivingMailbox mailbox2 = new ReceivingMailbox(MAILBOX_ID_2);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(mailbox1);
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(mailbox2);
    MailboxReceiveOperator operator;
    try (QueryThreadContext ignore = QueryThreadContext.openForMseTest()) {
      operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED);
    }
    // Sender 1 fails, and sender 2 sends its data and finishes before the operator reads it
    mailbox1.offer(ErrorMseBlock.fromException(new RuntimeException("TEST ERROR")), List.of(), 1000L);
    mailbox2.offer(OperatorTestUtil.block(DATA_SCHEMA, new Object[]{1, 1}), List.of(), 1000L);
    mailbox2.offer(SuccessMseBlock.INSTANCE, List.of(), 1000L);

    assertTrue(operator.nextBlock().isError());
    operator.cancel(new RuntimeException("TEST ERROR"));
    operator.close();

    assertNull(mailbox1.getReceiveOperatorThreadContext());
    assertNull(mailbox2.getReceiveOperatorThreadContext());
    verify(_mailboxService, atLeastOnce()).releaseReceivingMailbox(mailbox1);
    verify(_mailboxService, atLeastOnce()).releaseReceivingMailbox(mailbox2);
  }

  /// Waits for `ref` to be cleared, prompting collection as it goes. The reference queue does the waiting rather than a
  /// sleep loop over [WeakReference#get()], so the expected case costs one collection instead of a fixed delay, and the
  /// failing case still gives the collector several attempts before giving up.
  private static boolean awaitCleared(WeakReference<?> ref, ReferenceQueue<?> queue)
      throws InterruptedException {
    long deadlineMs = System.currentTimeMillis() + 5_000L;
    do {
      System.gc();
      if (queue.remove(200L) != null) {
        return true;
      }
    } while (System.currentTimeMillis() < deadlineMs);
    // The collector clears the reference before enqueueing it, so check directly rather than call a late enqueue a
    // failure.
    return ref.get() == null;
  }

  @Test
  public void shouldEarlyTerminateMailboxesWhenIndicated() {
    Object[] row1 = new Object[]{1, 1};
    Object[] row2 = new Object[]{2, 2};
    Object[] row3 = new Object[]{3, 3};
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    when(_mailbox1.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row1),
        OperatorTestUtil.blockWithStats(DATA_SCHEMA, row3), OperatorTestUtil.eosWithEmptyStats());
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(_mailbox2);
    when(_mailbox2.poll()).thenReturn(OperatorTestUtil.blockWithStats(DATA_SCHEMA, row2),
        OperatorTestUtil.eosWithEmptyStats());
    try (MailboxReceiveOperator operator = getOperator(_stageMetadataBoth, RelDistribution.Type.HASH_DISTRIBUTED)) {
      // Receive first block from server1
      assertEquals(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows().get(0), row1);
      // at this point operator received a signal to early terminate
      operator.earlyTerminate();
      // Receive next block should be EOS even if upstream keep sending normal block.
      assertTrue(operator.nextBlock().isSuccess());
      // Assure that early terminate signal goes into each mailbox
      verify(_mailbox1).earlyTerminate();
      verify(_mailbox2).earlyTerminate();
    }
  }

  @Test
  public void differentUpstreamStatsProduceEmptyStats()
      throws IOException {
    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_1))).thenReturn(_mailbox1);
    List<DataBuffer> stats1 = new MultiStageQueryStats.Builder(1).addLast(
        open -> open.addLastOperator(Type.MAILBOX_SEND, new StatMap<>(MailboxSendOperator.StatKey.class))
            .addLastOperator(Type.LEAF, new StatMap<>(LeafOperator.StatKey.class))
            .close()).build().serialize();
    ReceivingMailbox.MseBlockWithStats block1 = OperatorTestUtil.eosWithStats(stats1);
    when(_mailbox1.poll()).thenReturn(block1);

    when(_mailboxService.getReceivingMailbox(eq(MAILBOX_ID_2))).thenReturn(_mailbox2);
    List<DataBuffer> stats2 = new MultiStageQueryStats.Builder(1).addLast(
        open -> open.addLastOperator(Type.MAILBOX_SEND, new StatMap<>(MailboxSendOperator.StatKey.class))
            .addLastOperator(Type.FILTER, new StatMap<>(FilterOperator.StatKey.class))
            .addLastOperator(Type.LEAF, new StatMap<>(LeafOperator.StatKey.class))
            .close()).build().serialize();
    ReceivingMailbox.MseBlockWithStats block2 = OperatorTestUtil.eosWithStats(stats2);
    when(_mailbox2.poll()).thenReturn(block2);

    try (MailboxReceiveOperator operator = getOperator(_stageMetadataBoth, RelDistribution.Type.SINGLETON)) {
      while (!operator.nextBlock().isEos()) {
        // drain
      }

      MultiStageQueryStats stats = operator.calculateStats();
      MultiStageQueryStats.StageStats.Closed upstreamStats = stats.getUpstreamStageStats(1);
      assertNull(upstreamStats, "Upstream stats should be null in case of error merging stats");
    }
  }

  private MailboxReceiveOperator getOperator(StageMetadata stageMetadata, RelDistribution.Type distributionType,
      long deadlineMs) {
    OpChainExecutionContext context = OperatorTestUtil.getOpChainContext(_mailboxService, deadlineMs, stageMetadata);
    MailboxReceiveNode node = mock(MailboxReceiveNode.class);
    when(node.getDistributionType()).thenReturn(distributionType);
    when(node.getSenderStageId()).thenReturn(1);
    return new MailboxReceiveOperator(context, node);
  }

  private MailboxReceiveOperator getOperator(StageMetadata stageMetadata, RelDistribution.Type distributionType) {
    return getOperator(stageMetadata, distributionType, Long.MAX_VALUE);
  }
}
