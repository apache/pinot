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
package org.apache.pinot.query.mailbox;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.pinot.common.datablock.DataBlockUtils;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.spi.accounting.ThreadResourceUsageProvider;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;


public class ReceivingMailboxTest {

  private static final DataSchema DATA_SCHEMA =
      new DataSchema(new String[]{"intCol"}, new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
  private static final MseBlock.Data DATA_BLOCK = new RowHeapDataBlock(List.of(), DATA_SCHEMA, null);
  private ReceivingMailbox.Reader _reader;

  @BeforeClass
  public void setUp() {
    ThreadResourceUsageProvider.setThreadCpuTimeMeasurementEnabled(true);
    ThreadResourceUsageProvider.setThreadMemoryMeasurementEnabled(true);
  }

  @BeforeMethod
  public void setUpMethod() {
    _reader = mock(ReceivingMailbox.Reader.class);
  }

  @Test
  public void tooManyDataBlocksTheWriter() {
    int size = 2;
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", size);
    receivingMailbox.registeredReader(_reader);

    // Offer up to capacity
    for (int i = 0; i < size; i++) {
      ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
      assertThat(status)
          .as("Should be able to offer up to capacity")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    }
    // Offer one more should cause timeout
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should timeout when offering over capacity")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);
    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read the timeout error block").isNotNull();
    MseBlock block = read.getBlock();
    assertThat(block.isError()).as("The block should be an error block").isTrue();
    ErrorMseBlock errorBlock = (ErrorMseBlock) block;
    assertThat(errorBlock.getErrorMessages())
        .as("The error block should contain timeout error")
        .containsKey(QueryErrorCode.EXECUTION_TIMEOUT);
  }

  @Test
  public void offerAfterEos() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);

    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should be able to offer before EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);

    status = receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    // Data offer after EOS should be rejected
    status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);

    // Success offer after EOS should be rejected
    status = receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);

    // Error offer after EOS should be rejected
    status = receivingMailbox.offer(ErrorMseBlock.fromError(QueryErrorCode.INTERNAL, "test"), List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);
  }

  /// The receive operator releases a mailbox that it stops reading only once the sender is done with it. Otherwise the
  /// sender could look the mailbox up again and create a new one that nobody reads.
  @Test
  public void senderFinished() {
    // The sender sends its EOS
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    assertThat(receivingMailbox.isSenderFinished()).isFalse();
    assertThat(receivingMailbox.offer(DATA_BLOCK, List.of(), 10))
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    assertThat(receivingMailbox.isSenderFinished()).isFalse();
    assertThat(receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10))
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);
    assertThat(receivingMailbox.isSenderFinished()).isTrue();

    // The sender fails
    receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.setErrorBlock(ErrorMseBlock.fromError(QueryErrorCode.INTERNAL, "test"), List.of());
    assertThat(receivingMailbox.isSenderFinished()).isTrue();

    // The receiver cancels the mailbox. The sender is finished only once it is told to stop.
    receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.cancel();
    assertThat(receivingMailbox.isSenderFinished()).isFalse();
    assertThat(receivingMailbox.offer(DATA_BLOCK, List.of(), 10))
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);
    assertThat(receivingMailbox.isSenderFinished()).isTrue();
  }

  @Test
  public void shouldReadDataInOrder() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);

    MseBlock[] offeredBlocks = new MseBlock[]{
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null)
    };
    for (MseBlock block : offeredBlocks) {
      ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(block, List.of(), 10);
      assertThat(status)
          .as("Should be able to offer before EOS")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    }

    for (MseBlock offered : offeredBlocks) {
      ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
      assertThat(read).as("Should be able to read offered blocks").isNotNull();
      assertThat(read.getBlock()).as("Should read blocks in the order they were offered").isEqualTo(offered);
    }

    assertThat(receivingMailbox.poll()).as("No more blocks to read, should return null").isNull();
  }

  @Test
  public void lateEosRead() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);

    MseBlock[] offeredBlocks = new MseBlock[]{
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null)
    };
    for (MseBlock block : offeredBlocks) {
      ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(block, List.of(), 10);
      assertThat(status)
          .as("Should be able to offer before EOS")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    }

    for (MseBlock offered : offeredBlocks) {
      ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
      assertThat(read).as("Should be able to read offered blocks").isNotNull();
      assertThat(read.getBlock()).as("Should read blocks in the order they were offered").isEqualTo(offered);
    }

    // Offer EOS after all data blocks are read
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read EOS").isNotNull();
    assertThat(read.getBlock()).as("Should read EOS block").isEqualTo(SuccessMseBlock.INSTANCE);

    // Offer after EOS should be rejected
    status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);

    // Poll again should return the EOS
    ReceivingMailbox.MseBlockWithStats latePoll = receivingMailbox.poll();
    assertThat(latePoll).as("Should be able to read EOS").isNotNull();
    assertThat(latePoll.getBlock()).as("Should read EOS block").isEqualTo(SuccessMseBlock.INSTANCE);
  }

  @Test
  public void bufferedDataIsKeptOnSuccess() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);

    MseBlock[] offeredBlocks = new MseBlock[]{
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null)
    };
    for (MseBlock block : offeredBlocks) {
      ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(block, List.of(), 10);
      assertThat(status)
          .as("Should be able to offer before EOS")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    }
    // Offer EOS
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    for (MseBlock offered : offeredBlocks) {
      ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
      assertThat(read).as("Should be able to read offered blocks").isNotNull();
      assertThat(read.getBlock()).as("Should read blocks in the order they were offered").isEqualTo(offered);
    }
    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read EOS").isNotNull();
    assertThat(read.getBlock()).as("Should read EOS block").isEqualTo(SuccessMseBlock.INSTANCE);
  }

  @Test
  public void bufferedDataIsDiscardedOnError() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);
    ErrorMseBlock errorBlock = ErrorMseBlock.fromException(new RuntimeException("Test error"));

    MseBlock[] offeredBlocks = new MseBlock[]{
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null),
        new RowHeapDataBlock(List.of(), DATA_SCHEMA, null)
    };
    for (MseBlock block : offeredBlocks) {
      ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(block, List.of(), 10);
      assertThat(status)
          .as("Should be able to offer before EOS")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    }
    // Offer EOS
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(errorBlock, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read EOS").isNotNull();
    assertThat(read.getBlock()).as("Should read EOS block").isEqualTo(errorBlock);
  }

  @Test
  public void dataAfterSuccess() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);

    // Offer EOS
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(SuccessMseBlock.INSTANCE, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read EOS").isNotNull();
    assertThat(read.getBlock()).as("Should read EOS block").isEqualTo(SuccessMseBlock.INSTANCE);

    // Offer after EOS should be rejected
    status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);

    // Poll again should return the EOS
    ReceivingMailbox.MseBlockWithStats latePoll = receivingMailbox.poll();
    assertThat(latePoll).as("Should be able to read EOS").isNotNull();
    assertThat(latePoll.getBlock()).as("Should read EOS block").isEqualTo(SuccessMseBlock.INSTANCE);
  }

  @Test
  public void dataAfterError() {
    ReceivingMailbox receivingMailbox = new ReceivingMailbox("id", 10);
    receivingMailbox.registeredReader(_reader);

    // Offer EOS
    ErrorMseBlock errorBlock = ErrorMseBlock.fromException(new RuntimeException("Test error"));
    ReceivingMailbox.ReceivingMailboxStatus status = receivingMailbox.offer(errorBlock, List.of(), 10);
    assertThat(status).as("Should be able to offer EOS").isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.LAST_BLOCK);

    ReceivingMailbox.MseBlockWithStats read = receivingMailbox.poll();
    assertThat(read).as("Should be able to read EOS").isNotNull();
    assertThat(read.getBlock()).as("Should read EOS block").isEqualTo(errorBlock);

    // Offer after EOS should be rejected
    status = receivingMailbox.offer(DATA_BLOCK, List.of(), 10);
    assertThat(status)
        .as("Should not be able to offer after EOS")
        .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.ALREADY_TERMINATED);

    // Poll again should return the EOS
    ReceivingMailbox.MseBlockWithStats latePoll = receivingMailbox.poll();
    assertThat(latePoll).as("Should be able to read EOS").isNotNull();
    assertThat(latePoll.getBlock()).as("Should read EOS block").isEqualTo(errorBlock);
  }

  @Test(timeOut = 10_000)
  public void earlyTerminateUnblocksOffers()
      throws ExecutionException, InterruptedException, TimeoutException {
    int maxPendingBlocks = 2;
    ReceivingMailbox mailbox = new ReceivingMailbox("id", maxPendingBlocks);

    ExecutorService offerEx = Executors.newCachedThreadPool();
    try {
      for (int i = 0; i < maxPendingBlocks; i++) {
        CompletableFuture<ReceivingMailbox.ReceivingMailboxStatus> future = offer(DATA_BLOCK, mailbox, offerEx);
        future.join();
      }
      CompletableFuture<ReceivingMailbox.ReceivingMailboxStatus> blocked = offer(DATA_BLOCK, mailbox, offerEx);
      Thread.sleep(100); // a little wait to facilitate the offer to be blocked
      mailbox.earlyTerminate();
      ReceivingMailbox.ReceivingMailboxStatus status = blocked.get(10_000, TimeUnit.MILLISECONDS);
      assertThat(status).isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.WAITING_EOS);
    } finally {
      offerEx.shutdownNow();
    }
  }

  @Test(timeOut = 10_000)
  public void readingUnblocksWriters()
      throws ExecutionException, InterruptedException {
    int maxPendingBlocks = 2;
    ReceivingMailbox mailbox = new ReceivingMailbox("id", maxPendingBlocks);
    mailbox.registeredReader(_reader);

    ExecutorService offerEx = Executors.newSingleThreadExecutor();
    try {
      for (int i = 0; i < maxPendingBlocks; i++) {
        offer(DATA_BLOCK, mailbox, offerEx);
      }
      CompletableFuture<ReceivingMailbox.ReceivingMailboxStatus> blocked = offer(DATA_BLOCK, mailbox, offerEx);

      int numRead = 0;
      do {
        ReceivingMailbox.MseBlockWithStats poll = mailbox.poll();
        if (poll == null) {
          // No more to read
          Thread.sleep(10);
        } else {
          numRead++;
          assertThat(poll.getBlock()).as("The read block should match the sent block").isEqualTo(DATA_BLOCK);
        }
      } while (numRead < maxPendingBlocks + 1);
      assertThat(mailbox.getNumPendingBlocks()).as("All blocks should have been read").isEqualTo(0);
      assertThat(blocked.get())
          .as("The unblocked offer should succeed")
          .isEqualTo(ReceivingMailbox.ReceivingMailboxStatus.SUCCESS);
    } finally {
      offerEx.shutdownNow();
    }
  }

  CompletableFuture<ReceivingMailbox.ReceivingMailboxStatus> offer(MseBlock block, ReceivingMailbox receivingMailbox,
      ExecutorService executor) {
    return CompletableFuture.supplyAsync(() -> receivingMailbox.offer(block, List.of(), 10_000), executor);
  }

  @Test
  public void testResourceTracking()
      throws Exception {
    QueryThreadContext threadContext = mock(QueryThreadContext.class);

    // Receive after setting thread context
    TestReceivingMailbox receivingMailbox = new TestReceivingMailbox("id", threadContext);
    receivingMailbox.registerReceiveOperatorThreadContext(threadContext);
    receivingMailbox.offerRaw(DataBlockUtils.serialize(DATA_BLOCK.asSerialized().getDataBlock()), 10_000);
    assertThat(receivingMailbox._resourceUsageUpdated).isTrue();

    // Receive before setting thread context
    receivingMailbox = new TestReceivingMailbox("id", threadContext);
    receivingMailbox.offerRaw(DataBlockUtils.serialize(DATA_BLOCK.asSerialized().getDataBlock()), 10_000);
    receivingMailbox.registerReceiveOperatorThreadContext(threadContext);
    assertThat(receivingMailbox._resourceUsageUpdated).isTrue();
  }

  private static class TestReceivingMailbox extends ReceivingMailbox {
    final QueryThreadContext _expectedThreadContext;
    boolean _resourceUsageUpdated;

    public TestReceivingMailbox(String id, QueryThreadContext expectedThreadContext) {
      super(id);
      _expectedThreadContext = expectedThreadContext;
    }

    @Override
    void updateResourceUsage(QueryThreadContext threadContext, long cpuTimeNs, long allocatedBytes) {
      assertThat(threadContext).isSameAs(_expectedThreadContext);
      assertThat(cpuTimeNs).isPositive();
      assertThat(allocatedBytes).isPositive();
      _resourceUsageUpdated = true;
    }
  }
}
