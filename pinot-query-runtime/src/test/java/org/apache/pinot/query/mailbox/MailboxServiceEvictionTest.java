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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.calcite.rel.RelDistribution;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.physical.MailboxIdUtils;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.routing.MailboxInfo;
import org.apache.pinot.query.routing.SharedMailboxInfos;
import org.apache.pinot.query.routing.StageMetadata;
import org.apache.pinot.query.routing.WorkerMetadata;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.SuccessMseBlock;
import org.apache.pinot.query.runtime.operator.MailboxReceiveOperator;
import org.apache.pinot.query.runtime.operator.MailboxSendOperator;
import org.apache.pinot.query.runtime.operator.OperatorTestUtil;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Accounting;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Tests which receiving mailboxes a [MailboxService] evicts, with real mailboxes, senders and receive operators. The
/// clock of the receiving service is moved instead of waiting for the mailboxes to expire.
public class MailboxServiceEvictionTest {
  private static final DataSchema DATA_SCHEMA =
      new DataSchema(new String[]{"testColumn"}, new ColumnDataType[]{ColumnDataType.STRING});
  private static final Duration JUST_EXPIRED = Duration.ofSeconds(301);
  private static final Duration QUERY_TIMEOUT = Duration.ofMinutes(20);
  private static final Duration EXTRA_PASSIVE_TIMEOUT = Duration.ofMinutes(1);
  /// Longer than the time between two checks for dangling mailboxes
  private static final Duration NEXT_CHECK = Duration.ofSeconds(11);
  private static final int SENDER_STAGE_ID = 1;
  private static final int RECEIVER_STAGE_ID = 0;

  private final MovableClock _clock = new MovableClock();
  private MailboxService _receiverService;
  private MailboxService _remoteSenderService;
  private ExecutorService _executor;
  private long _requestId;

  @BeforeClass
  public void setUp() {
    PinotConfiguration config = new PinotConfiguration();
    _receiverService =
        new MailboxService("localhost", QueryTestUtils.getAvailablePort(), InstanceType.SERVER, config, null, null,
            null, _clock);
    _receiverService.start();
    _remoteSenderService =
        new MailboxService("localhost", QueryTestUtils.getAvailablePort(), InstanceType.SERVER, config);
    _remoteSenderService.start();
    _executor = Executors.newCachedThreadPool();
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    _executor.shutdownNow();
    _remoteSenderService.shutdown();
    _receiverService.shutdown();
  }

  @DataProvider
  public Object[][] senders() {
    return new Object[][]{{true}, {false}};
  }

  /// Neither side looks the mailbox up again after its first block, however long the query runs.
  @Test(dataProvider = "senders")
  public void shouldNotEvictMailboxWhileItIsRead(boolean localSender)
      throws Exception {
    long requestId = _requestId++;
    try (Receiver receiver = new Receiver(requestId)) {
      SendingMailbox sender = getSendingMailbox(localSender, mailboxId(requestId));
      sender.send(block("before"));
      Future<List<String>> rows = receiver.readAll();
      TestUtils.waitForCondition(aVoid -> receiver.getNumRowsRead() == 1, 10_000L, "First block not read");

      _clock.advance(JUST_EXPIRED);
      triggerEviction();

      sender.send(block("after"));
      sender.send(SuccessMseBlock.INSTANCE, List.of());
      assertEquals(rows.get(10, TimeUnit.SECONDS), List.of("before", "after"));
    }
  }

  /// The operators below the sender can work for a long time before the sender has its first block. Until then, the
  /// receive operator waits and the sender has not looked the mailbox up.
  @Test(dataProvider = "senders")
  public void shouldNotEvictMailboxThatWaitsForItsFirstBlock(boolean localSender)
      throws Exception {
    long requestId = _requestId++;
    try (Receiver receiver = new Receiver(requestId)) {
      Future<List<String>> rows = receiver.readAll();

      _clock.advance(JUST_EXPIRED);
      triggerEviction();

      SendingMailbox sender = getSendingMailbox(localSender, mailboxId(requestId));
      sender.send(block("late"));
      sender.send(SuccessMseBlock.INSTANCE, List.of());
      assertEquals(rows.get(10, TimeUnit.SECONDS), List.of("late"));
    }
  }

  /// A receive operator can leave a mailbox unread for a long time, for example the probe side of a join while the
  /// build side is read. The sender then waits for space in the mailbox.
  @Test(dataProvider = "senders")
  public void shouldNotEvictMailboxThatIsNotReadYet(boolean localSender)
      throws Exception {
    long requestId = _requestId++;
    try (Receiver receiver = new Receiver(requestId)) {
      List<String> values = new ArrayList<>();
      for (int i = 0; i < ReceivingMailbox.DEFAULT_MAX_PENDING_BLOCKS * 2; i++) {
        values.add("row" + i);
      }
      Future<?> sent = _executor.submit(() -> {
        SendingMailbox sender = getSendingMailbox(localSender, mailboxId(requestId));
        values.forEach(value -> sender.send(block(value)));
        sender.send(SuccessMseBlock.INSTANCE, List.of());
        return null;
      });
      awaitFull(mailboxId(requestId));

      _clock.advance(JUST_EXPIRED);
      triggerEviction();

      assertEquals(receiver.readAll().get(10, TimeUnit.SECONDS), values);
      sent.get(10, TimeUnit.SECONDS);
    }
  }

  /// The op chain that reads the mailbox was never registered.
  @Test(dataProvider = "senders")
  public void shouldEvictMailboxWithoutReceiveOperator(boolean localSender)
      throws Exception {
    String mailboxId = mailboxId(_requestId++);
    SendingMailbox sender = getSendingMailbox(localSender, mailboxId);
    // The mailbox takes some of the blocks, and then the sender waits
    Future<?> sent = _executor.submit(() -> {
      while (!sender.isTerminated()) {
        sender.send(block("row"));
      }
    });
    awaitFull(mailboxId);
    ReceivingMailbox mailbox = _receiverService.getReceivingMailboxIfPresent(mailboxId);

    _clock.advance(JUST_EXPIRED);
    // The query that happens to evict the mailbox has nothing to do with it
    try (QueryThreadContext ignored = QueryThreadContext.openForMseTest()) {
      triggerEviction();
    }

    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
    sent.get(10, TimeUnit.SECONDS);
    assertEquals(mailbox.getNumPendingBlocks(), 0);
    mailbox.registeredReader(() -> {
    });
    assertEvictionError(mailbox);
  }

  /// The receive operator was created, but nothing closed it.
  @Test
  public void shouldEvictMailboxOfDeadReceiveOperatorAfterTheQueryDeadline()
      throws Exception {
    long requestId = _requestId++;
    String mailboxId = mailboxId(requestId);
    new Receiver(requestId);
    ReceivingMailbox mailbox = _receiverService.getReceivingMailboxIfPresent(mailboxId);
    assertNotNull(mailbox);

    // The query can still return its error between the active and the passive deadline
    _clock.advance(QUERY_TIMEOUT);
    _clock.advance(JUST_EXPIRED);
    triggerEviction();
    assertSame(_receiverService.getReceivingMailboxIfPresent(mailboxId), mailbox);

    _clock.advance(EXTRA_PASSIVE_TIMEOUT);
    triggerEviction();
    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
    assertEvictionError(mailbox);
  }

  /// Same as above, but the query failed or was cancelled, so there is no reason to wait for its deadline. If the
  /// receive operator still waits for a block after all, it gets the reason of the termination.
  @Test
  public void shouldEvictMailboxOfDeadReceiveOperatorAfterTheQueryIsTerminated()
      throws Exception {
    long requestId = _requestId++;
    String mailboxId = mailboxId(requestId);
    Receiver receiver = new Receiver(requestId);
    ReceivingMailbox mailbox = _receiverService.getReceivingMailboxIfPresent(mailboxId);

    _clock.advance(JUST_EXPIRED);
    triggerEviction();
    assertSame(_receiverService.getReceivingMailboxIfPresent(mailboxId), mailbox);

    receiver._executionContext.terminate(QueryErrorCode.QUERY_CANCELLATION, "Cancelled by the user");
    _clock.advance(NEXT_CHECK);
    triggerEviction();
    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
    assertEquals(pollError(mailbox).getErrorMessages(),
        Map.of(QueryErrorCode.QUERY_CANCELLATION, "Cancelled by the user"));
  }

  /// A receive operator can close before the sender has sent anything. The sender then has to find the cancelled
  /// mailbox, even if the query ran for a long time before. Otherwise it fills a new mailbox that nobody reads.
  @Test(dataProvider = "senders")
  public void shouldKeepCancelledMailboxForLateSender(boolean localSender)
      throws Exception {
    long requestId = _requestId++;
    String mailboxId = mailboxId(requestId);
    Receiver receiver = new Receiver(requestId);
    ReceivingMailbox mailbox = _receiverService.getReceivingMailboxIfPresent(mailboxId);
    _clock.advance(JUST_EXPIRED);
    receiver.close();
    triggerEviction();
    assertSame(_receiverService.getReceivingMailboxIfPresent(mailboxId), mailbox);

    SendingMailbox sender = getSendingMailbox(localSender, mailboxId);
    sender.send(block("late"));
    TestUtils.waitForCondition(aVoid -> sender.isTerminated(), 10_000L, "The sender was not told to stop");
    assertEquals(mailbox.getNumPendingBlocks(), 0);

    _clock.advance(JUST_EXPIRED);
    triggerEviction();
    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
  }

  @Test
  public void shouldKeepMailboxThatWasJustLookedUp() {
    String mailboxId = mailboxId(_requestId++);
    ReceivingMailbox mailbox = _receiverService.getReceivingMailbox(mailboxId);
    _clock.advance(Duration.ofSeconds(200));
    assertSame(_receiverService.getReceivingMailbox(mailboxId), mailbox);
    _clock.advance(Duration.ofSeconds(200));
    triggerEviction();
    assertSame(_receiverService.getReceivingMailboxIfPresent(mailboxId), mailbox);

    _clock.advance(Duration.ofSeconds(200));
    triggerEviction();
    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
  }

  /// A mailbox that was evicted must not take its successor with the same id out of the service.
  @Test
  public void shouldOnlyReleaseTheGivenMailbox() {
    String mailboxId = mailboxId(_requestId++);
    ReceivingMailbox evicted = _receiverService.getReceivingMailbox(mailboxId);
    _clock.advance(JUST_EXPIRED);
    triggerEviction();
    ReceivingMailbox successor = _receiverService.getReceivingMailbox(mailboxId);
    assertNotSame(successor, evicted);

    _receiverService.releaseReceivingMailbox(evicted);
    assertSame(_receiverService.getReceivingMailboxIfPresent(mailboxId), successor);
    _receiverService.releaseReceivingMailbox(successor);
    assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
  }

  @Test
  public void shouldEvictMailboxAfterTheClockIsSetBack() {
    Duration setBack = Duration.ofHours(1);
    _clock.advance(setBack.negated());
    try {
      String mailboxId = mailboxId(_requestId++);
      _receiverService.getReceivingMailbox(mailboxId);
      _clock.advance(JUST_EXPIRED);
      triggerEviction();
      assertNull(_receiverService.getReceivingMailboxIfPresent(mailboxId));
    } finally {
      _clock.advance(setBack);
    }
  }

  /// The lookup that evicts the mailboxes belongs to another query.
  @Test
  public void shouldEvictAllMailboxesWhenOneFailsToCancel() {
    List<ReceivingMailbox> mailboxes = new ArrayList<>();
    List<String> notified = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      ReceivingMailbox mailbox = _receiverService.getReceivingMailbox(mailboxId(_requestId++));
      mailbox.registeredReader(() -> {
        notified.add(mailbox.getId());
        throw new IllegalStateException("Reader failed");
      });
      mailboxes.add(mailbox);
    }

    _clock.advance(JUST_EXPIRED);
    triggerEviction();
    assertEquals(notified.size(), mailboxes.size());
    for (ReceivingMailbox mailbox : mailboxes) {
      assertTrue(notified.contains(mailbox.getId()));
      assertNull(_receiverService.getReceivingMailboxIfPresent(mailbox.getId()));
    }
  }

  /// Looks up a mailbox of another query, as other traffic on the server does.
  private void triggerEviction() {
    _receiverService.getReceivingMailbox(MailboxIdUtils.toMailboxId(1_000_000L, 1, 0, 0, 0));
  }

  private void awaitFull(String mailboxId) {
    TestUtils.waitForCondition(aVoid -> {
      ReceivingMailbox mailbox = _receiverService.getReceivingMailboxIfPresent(mailboxId);
      return mailbox != null && mailbox.getNumPendingBlocks() == ReceivingMailbox.DEFAULT_MAX_PENDING_BLOCKS;
    }, 10_000L, "The mailbox did not fill up");
  }

  private static void assertEvictionError(ReceivingMailbox mailbox) {
    Map<QueryErrorCode, String> errorMessages = pollError(mailbox).getErrorMessages();
    assertEquals(errorMessages.keySet(), Set.of(QueryErrorCode.INTERNAL));
    String message = errorMessages.get(QueryErrorCode.INTERNAL);
    assertTrue(message.contains(mailbox.getId()) && message.contains("evicted"), message);
  }

  /// Returns the error block of an evicted mailbox, which must not name a stage: the thread that evicts it can only add
  /// the stage of its own query.
  private static ErrorMseBlock pollError(ReceivingMailbox mailbox) {
    ReceivingMailbox.MseBlockWithStats block = mailbox.poll();
    assertNotNull(block);
    assertTrue(block.getBlock().isError());
    ErrorMseBlock errorBlock = (ErrorMseBlock) block.getBlock();
    assertEquals(errorBlock.getStageId(), -1);
    assertEquals(errorBlock.getWorkerId(), -1);
    return errorBlock;
  }

  private SendingMailbox getSendingMailbox(boolean local, String mailboxId) {
    MailboxService senderService = local ? _receiverService : _remoteSenderService;
    SendingMailbox sendingMailbox =
        senderService.getSendingMailbox("localhost", _receiverService.getPort(), mailboxId,
            System.currentTimeMillis() + QUERY_TIMEOUT.toMillis(), new StatMap<>(MailboxSendOperator.StatKey.class));
    assertEquals(sendingMailbox.isLocal(), local);
    return sendingMailbox;
  }

  private static String mailboxId(long requestId) {
    return MailboxIdUtils.toMailboxId(requestId, SENDER_STAGE_ID, 0, RECEIVER_STAGE_ID, 0);
  }

  private static MseBlock.Data block(String value) {
    return OperatorTestUtil.block(DATA_SCHEMA, new Object[]{value});
  }

  /// A [MailboxReceiveOperator] that reads the mailbox of one sender.
  private class Receiver implements AutoCloseable {
    private final QueryExecutionContext _executionContext;
    private final MailboxReceiveOperator _operator;
    private volatile int _numRowsRead;

    Receiver(long requestId) {
      long nowMs = _clock.millis();
      long activeDeadlineMs = nowMs + QUERY_TIMEOUT.toMillis();
      long passiveDeadlineMs = activeDeadlineMs + EXTRA_PASSIVE_TIMEOUT.toMillis();
      _executionContext =
          new QueryExecutionContext(QueryExecutionContext.QueryType.MSE, requestId, Long.toString(requestId),
              Accounting.DEFAULT_WORKLOAD_NAME, nowMs, activeDeadlineMs, passiveDeadlineMs, "brokerId", "instanceId",
              "");
      SharedMailboxInfos senders =
          new SharedMailboxInfos(new MailboxInfo("localhost", _receiverService.getPort(), List.of(0)));
      WorkerMetadata workerMetadata = new WorkerMetadata(0, Map.of(SENDER_STAGE_ID, senders), Map.of());
      StageMetadata stageMetadata = new StageMetadata(RECEIVER_STAGE_ID, List.of(workerMetadata), Map.of());
      MailboxReceiveNode node = mock(MailboxReceiveNode.class);
      when(node.getDistributionType()).thenReturn(RelDistribution.Type.SINGLETON);
      when(node.getSenderStageId()).thenReturn(SENDER_STAGE_ID);
      try (QueryThreadContext ignored = openThreadContext()) {
        _operator = new MailboxReceiveOperator(
            OpChainExecutionContext.fromQueryContext(_receiverService, Map.of(), stageMetadata, workerMetadata, null,
                true, true), node);
      }
    }

    private QueryThreadContext openThreadContext() {
      return QueryThreadContext.open(_executionContext, new QueryThreadContext.MseWorkerInfo(RECEIVER_STAGE_ID, 0),
          ThreadAccountantUtils.getNoOpAccountant());
    }

    int getNumRowsRead() {
      return _numRowsRead;
    }

    /// Reads all the rows in another thread, which fails if the operator returns an error.
    Future<List<String>> readAll() {
      return _executor.submit(() -> {
        try (QueryThreadContext ignored = openThreadContext()) {
          List<String> values = new ArrayList<>();
          MseBlock block = _operator.nextBlock();
          while (block.isData()) {
            for (Object[] row : ((MseBlock.Data) block).asRowHeap().getRows()) {
              values.add((String) row[0]);
            }
            _numRowsRead = values.size();
            block = _operator.nextBlock();
          }
          assertFalse(block.isError(), "Read " + values + " and then " + block);
          return values;
        }
      });
    }

    @Override
    public void close() {
      _operator.close();
    }
  }

  private static class MovableClock extends Clock {
    private volatile Duration _offset = Duration.ZERO;

    void advance(Duration duration) {
      _offset = _offset.plus(duration);
    }

    @Override
    public Instant instant() {
      return Instant.now().plus(_offset);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      throw new UnsupportedOperationException();
    }
  }
}
