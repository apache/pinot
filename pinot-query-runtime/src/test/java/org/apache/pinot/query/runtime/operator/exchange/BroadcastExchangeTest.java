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
package org.apache.pinot.query.runtime.operator.exchange;

import java.util.List;
import java.util.PriorityQueue;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.data.table.Table;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.funnel.FunnelStepEvent;
import org.apache.pinot.core.query.aggregation.function.funnel.window.FunnelMaxStepAggregationFunction;
import org.apache.pinot.query.mailbox.SendingMailbox;
import org.apache.pinot.query.runtime.blocks.BlockSplitter;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


public class BroadcastExchangeTest {
  private static final DataSchema OBJECT_SCHEMA = new DataSchema(new String[]{"key", "funnel"},
      new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.OBJECT});

  private AutoCloseable _mocks;

  @Mock
  private SendingMailbox _mailbox1;
  @Mock
  private SendingMailbox _mailbox2;

  @SuppressWarnings("rawtypes")
  private AggregationFunction _aggFunction;

  @BeforeMethod
  public void setUp() {
    _mocks = MockitoAnnotations.openMocks(this);
    // In-memory mailboxes take blocks whole and hand them to the receiver by reference
    Mockito.when(_mailbox1.isLocal()).thenReturn(true);
    Mockito.when(_mailbox2.isLocal()).thenReturn(true);
    Mockito.when(_mailbox1.deliversByReference()).thenReturn(true);
    Mockito.when(_mailbox2.deliversByReference()).thenReturn(true);
    _aggFunction = funnelAggFunction();
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void shouldBroadcast() {
    RowHeapDataBlock block = new RowHeapDataBlock(List.<Object[]>of(new Object[]{"something", 1, 2}),
        DataSchema.EXPLAIN_RESULT_SCHEMA);

    route(block, _mailbox1, _mailbox2);

    // Blocks without OBJECT columns are shared by reference with all the destinations
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
    assertThat(capturedBlock(_mailbox2)).isSameAs(block);
  }

  // getAggFunctions() is deprecated, but the copy must preserve it for downstream serialization, so assert on it
  @SuppressWarnings("deprecation")
  @Test
  public void shouldCopyBlocksWithObjectColumnsForAllByReferenceDestinationsButOne() {
    // Given:
    PriorityQueue<FunnelStepEvent> stepEvents = stepEvents(new FunnelStepEvent(1000L, 0),
        new FunnelStepEvent(2000L, 1));
    RowHeapDataBlock block = new RowHeapDataBlock(
        List.of(new Object[]{"user0", stepEvents}, new Object[]{"user1", null}), OBJECT_SCHEMA,
        new AggregationFunction[]{_aggFunction});

    // When:
    route(block, _mailbox1, _mailbox2);

    // Then: the first destination receives the original block, the second one receives a copy that shares no OBJECT
    // cells with the original
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
    MseBlock.Data copiedBlock = capturedBlock(_mailbox2);
    assertThat(copiedBlock).isNotSameAs(block);
    assertThat(copiedBlock.isRowHeap()).isTrue();
    RowHeapDataBlock copiedRowHeapBlock = (RowHeapDataBlock) copiedBlock;
    assertThat(copiedRowHeapBlock.getDataSchema()).isSameAs(OBJECT_SCHEMA);
    assertThat(copiedRowHeapBlock.getAggFunctions()).isEqualTo(new AggregationFunction[]{_aggFunction});
    Object[] copiedRow = copiedRowHeapBlock.getRows().get(0);
    assertThat(copiedRow[0]).isEqualTo("user0");
    assertThat(copiedRow[1]).isNotSameAs(stepEvents);
    @SuppressWarnings("unchecked")
    PriorityQueue<FunnelStepEvent> copiedStepEvents = (PriorityQueue<FunnelStepEvent>) copiedRow[1];
    assertThat(copiedStepEvents).hasSize(2);
    // Draining the copy (like extracting the final result does) must not affect the original
    assertThat(copiedStepEvents.poll()).isEqualTo(new FunnelStepEvent(1000L, 0));
    assertThat(copiedStepEvents.poll()).isEqualTo(new FunnelStepEvent(2000L, 1));
    assertThat(stepEvents).hasSize(2);
    // Null intermediate results stay null in the copy
    assertThat(copiedRowHeapBlock.getRows().get(1)).containsExactly("user1", null);
  }

  @Test
  public void shouldSendOriginalBlockToOtherDestinationsBeforeTheByReferenceOne() {
    // Given: a destination that reads the block within send, between two that deliver it by reference
    SendingMailbox remoteMailbox = remoteMailbox();
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));

    // When:
    route(block, remoteMailbox, _mailbox1, _mailbox2);

    // Then: the remote destination serializes the original, the first by-reference destination receives the original
    // after all other reads of it, and the extra by-reference destination receives a copy
    assertThat(capturedBlock(remoteMailbox)).isSameAs(block);
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
    assertThat(capturedBlock(_mailbox2)).isNotSameAs(block);
    InOrder inOrder = Mockito.inOrder(remoteMailbox, _mailbox2, _mailbox1);
    inOrder.verify(remoteMailbox).send(Mockito.any(MseBlock.Data.class));
    inOrder.verify(_mailbox2).send(Mockito.any(MseBlock.Data.class));
    inOrder.verify(_mailbox1).send(Mockito.any(MseBlock.Data.class));
  }

  @Test
  public void shouldNotCopyBlocksForSpoolStagesWithoutByReferenceWorkers() {
    // Given: two receiver stages of a multi-send (spool) node, each fanning out to workers on other servers
    SendingMailbox remoteMailbox1 = remoteMailbox();
    SendingMailbox remoteMailbox2 = remoteMailbox();
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));

    // When:
    route(block, spoolStageMailbox(remoteMailbox1), spoolStageMailbox(remoteMailbox2));

    // Then: no copies are made, because every worker of both stages serializes the block
    Mockito.verify(_aggFunction, Mockito.never()).serializeIntermediateResult(Mockito.any());
    assertThat(capturedBlock(remoteMailbox1)).isSameAs(block);
    assertThat(capturedBlock(remoteMailbox2)).isSameAs(block);
  }

  @Test
  public void shouldCopyBlocksForSpoolStagesWithAByReferenceWorker() {
    // Given: two receiver stages of a multi-send (spool) node. The second one has a worker on this server, next to
    // a worker on another server
    SendingMailbox remoteMailbox = remoteMailbox();
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));

    // When:
    route(block, spoolStageMailbox(_mailbox1), spoolStageMailbox(remoteMailbox, _mailbox2));

    // Then: one copy is made, because a single by-reference worker makes the whole stage share the block
    Mockito.verify(_aggFunction, Mockito.times(1)).serializeIntermediateResult(Mockito.any());
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
    MseBlock.Data copiedBlock = capturedBlock(_mailbox2);
    assertThat(copiedBlock).isNotSameAs(block);
    // Within that stage the copy is shared again: only one of its workers keeps a reference to it
    assertThat(capturedBlock(remoteMailbox)).isSameAs(copiedBlock);
    // The original block reaches its receiver last, after every other destination has read it
    InOrder inOrder = Mockito.inOrder(remoteMailbox, _mailbox2, _mailbox1);
    inOrder.verify(remoteMailbox).send(Mockito.any(MseBlock.Data.class));
    inOrder.verify(_mailbox2).send(Mockito.any(MseBlock.Data.class));
    inOrder.verify(_mailbox1).send(Mockito.any(MseBlock.Data.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void shouldShareBlocksWithObjectColumnsWithRemoteOnlyDestinations() {
    // Given: only remote destinations, which serialize the block instead of delivering it by reference
    SendingMailbox remoteMailbox1 = remoteMailbox();
    SendingMailbox remoteMailbox2 = remoteMailbox();
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));

    // When:
    route(block, remoteMailbox1, remoteMailbox2);

    // Then: no copies are made and both destinations receive the original block
    assertThat(capturedBlock(remoteMailbox1)).isSameAs(block);
    assertThat(capturedBlock(remoteMailbox2)).isSameAs(block);
    Mockito.verify(_aggFunction, Mockito.never()).serializeIntermediateResult(Mockito.any());
  }

  @Test
  public void shouldSendOriginalBlockToFirstActiveDestination() {
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));
    Mockito.when(_mailbox1.isEarlyTerminated()).thenReturn(true);

    route(block, _mailbox1, _mailbox2);

    // The early-terminated destination is skipped and the first active one receives the original without a copy
    Mockito.verify(_mailbox1, Mockito.never()).send(Mockito.any(MseBlock.Data.class));
    assertThat(capturedBlock(_mailbox2)).isSameAs(block);
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void shouldCopyEachObjectColumnWithItsOwnAggFunction() {
    // Given: a block with one key column and two OBJECT columns, each backed by its own aggregation function
    DataSchema schema = new DataSchema(new String[]{"key", "funnel1", "funnel2"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.OBJECT, ColumnDataType.OBJECT});
    AggregationFunction otherAggFunction = funnelAggFunction();
    PriorityQueue<FunnelStepEvent> stepEvents1 = stepEvents(new FunnelStepEvent(1000L, 0));
    PriorityQueue<FunnelStepEvent> stepEvents2 = stepEvents(new FunnelStepEvent(2000L, 1));
    RowHeapDataBlock block = new RowHeapDataBlock(List.<Object[]>of(new Object[]{"user0", stepEvents1, stepEvents2}),
        schema, new AggregationFunction[]{_aggFunction, otherAggFunction});

    // When:
    route(block, _mailbox1, _mailbox2);

    // Then: each OBJECT column is copied through the aggregation function at the matching position
    Mockito.verify(_aggFunction, Mockito.times(1)).serializeIntermediateResult(Mockito.same(stepEvents1));
    Mockito.verify(otherAggFunction, Mockito.times(1)).serializeIntermediateResult(Mockito.same(stepEvents2));
    Object[] copiedRow = ((RowHeapDataBlock) capturedBlock(_mailbox2)).getRows().get(0);
    assertThat(copiedRow[1]).isNotSameAs(stepEvents1);
    assertThat(copiedRow[2]).isNotSameAs(stepEvents2);
    assertThat(((PriorityQueue<FunnelStepEvent>) copiedRow[1]).peek()).isEqualTo(new FunnelStepEvent(1000L, 0));
    assertThat(((PriorityQueue<FunnelStepEvent>) copiedRow[2]).peek()).isEqualTo(new FunnelStepEvent(2000L, 1));
  }

  @Test
  public void shouldShareSerializedBlocks() {
    // Serialized blocks are read-only and every receiver deserializes its own copy of the data
    MseBlock.Data serializedBlock = Mockito.mock(MseBlock.Data.class);
    Mockito.when(serializedBlock.isRowHeap()).thenReturn(false);

    route(serializedBlock, _mailbox1, _mailbox2);

    assertThat(capturedBlock(_mailbox1)).isSameAs(serializedBlock);
    assertThat(capturedBlock(_mailbox2)).isSameAs(serializedBlock);
  }

  @Test
  public void shouldFailToCopyBlocksWithObjectColumnsWithoutAggFunctions() {
    RowHeapDataBlock block = new RowHeapDataBlock(
        List.<Object[]>of(new Object[]{"user0", stepEvents(new FunnelStepEvent(1000L, 0))}), OBJECT_SCHEMA);
    assertThatThrownBy(block::copyObjectColumns)
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void shouldShareBlocksWithObjectColumnsWithSingleDestination() {
    RowHeapDataBlock block = funnelBlock(stepEvents(new FunnelStepEvent(1000L, 0)));

    route(block, _mailbox1);

    // With a single destination there is no sharing across destinations, so no copy is needed
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
  }

  @Test
  @SuppressWarnings("rawtypes")
  public void shouldReleaseTableBeforeSendingObjectCopies() {
    PriorityQueue<FunnelStepEvent> events = stepEvents(new FunnelStepEvent(1000L, 0));
    List<Record> records = List.of(new Record(new Object[]{"user0", events}));
    Table table = mock(Table.class);
    when(table.size()).thenReturn(records.size());
    when(table.iterator()).thenAnswer(inv -> records.iterator());
    RowHeapDataBlock block = new RowHeapDataBlock(table, OBJECT_SCHEMA, new AggregationFunction[]{_aggFunction});
    SendingMailbox mailbox3 = mock(SendingMailbox.class);
    when(mailbox3.isLocal()).thenReturn(true);
    when(mailbox3.deliversByReference()).thenReturn(true);
    doAnswer(inv -> {
      // A full local mailbox can wait here, before the original reaches the first receiver.
      assertThat(block.isTableBacked()).isFalse();
      assertThat(inv.<MseBlock.Data>getArgument(0).asRowHeap().isTableBacked()).isFalse();
      return null;
    }).when(_mailbox2).send(any(MseBlock.Data.class));

    route(block, _mailbox1, _mailbox2, mailbox3);

    verify(table, times(1)).iterator();
    assertThat(capturedBlock(_mailbox1)).isSameAs(block);
    Object copiedEvents = capturedBlock(_mailbox2).asRowHeap().getRows().get(0)[1];
    Object otherCopiedEvents = capturedBlock(mailbox3).asRowHeap().getRows().get(0)[1];
    assertThat(copiedEvents).isNotSameAs(events);
    assertThat(otherCopiedEvents).isNotSameAs(events);
    assertThat(otherCopiedEvents).isNotSameAs(copiedEvents);
    assertThat(events).hasSize(1);
  }

  /// Returns a spy on an aggregation function whose intermediate result is a queue of funnel step events.
  @SuppressWarnings("rawtypes")
  private static AggregationFunction funnelAggFunction() {
    return Mockito.spy(new FunnelMaxStepAggregationFunction(List.of(ExpressionContext.forIdentifier("ts"),
        ExpressionContext.forLiteral(Literal.longValue(1000L)), ExpressionContext.forLiteral(Literal.intValue(2)),
        ExpressionContext.forIdentifier("step0"), ExpressionContext.forIdentifier("step1")), false));
  }

  private static PriorityQueue<FunnelStepEvent> stepEvents(FunnelStepEvent... events) {
    return new PriorityQueue<>(List.of(events));
  }

  @SuppressWarnings("rawtypes")
  private RowHeapDataBlock funnelBlock(PriorityQueue<FunnelStepEvent> stepEvents) {
    return new RowHeapDataBlock(List.<Object[]>of(new Object[]{"user0", stepEvents}), OBJECT_SCHEMA,
        new AggregationFunction[]{_aggFunction});
  }

  private static void route(MseBlock.Data block, SendingMailbox... destinations) {
    List<SendingMailbox> destinationList = List.of(destinations);
    new BroadcastExchange(destinationList, BlockSplitter.NO_OP).route(destinationList, block);
  }

  /// Wraps the mailboxes of one receiver stage the way a multi-send (spool) node does: an inner exchange per stage,
  /// exposed to the outer exchange as a single sending mailbox.
  private static SendingMailbox spoolStageMailbox(SendingMailbox... innerMailboxes) {
    return new BroadcastExchange(List.of(innerMailboxes), BlockSplitter.NO_OP).asSendingMailbox("1");
  }

  /// A mailbox to a worker on another server. It reads the block within send instead of giving it to the receiver.
  private static SendingMailbox remoteMailbox() {
    SendingMailbox mailbox = Mockito.mock(SendingMailbox.class);
    Mockito.when(mailbox.isLocal()).thenReturn(false);
    Mockito.when(mailbox.deliversByReference()).thenReturn(false);
    return mailbox;
  }

  private static MseBlock.Data capturedBlock(SendingMailbox mailbox) {
    ArgumentCaptor<MseBlock.Data> captor = ArgumentCaptor.forClass(MseBlock.Data.class);
    Mockito.verify(mailbox, Mockito.times(1)).send(captor.capture());
    return captor.getValue();
  }
}
