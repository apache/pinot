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
package org.apache.pinot.query.service.dispatch.streaming;

import com.google.common.collect.ImmutableSetMultimap;
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.proto.Worker;
import org.apache.pinot.query.runtime.operator.AggregateOperator;
import org.apache.pinot.query.runtime.operator.MultiStageOperator;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


/// Unit tests for [StreamingQuerySession]. Covers the broker-side accumulator, early completion (returns true
/// as soon as all expected opchains have reported, without waiting for the timeout), timeout fall-through, and
/// fan-out cancel behaviour.
public class StreamingQuerySessionTest {

  @Test
  public void testVerifiedCoverageRequiresOwnStatsFromEachAssignedWorker()
      throws IOException {
    Worker.OpChainComplete first = buildOpChainComplete(1, 0, 2, 5);
    Worker.OpChainComplete second = buildOpChainComplete(1, 1, 2, 10);
    ImmutableSetMultimap<Integer, Integer> workers = ImmutableSetMultimap.of(1, 0, 1, 1);

    // One good tree for this stage must not hide an absent or misattributed tree from another worker.
    for (Worker.OpChainComplete incomplete : List.of(second.toBuilder().clearStats().build(),
        second.toBuilder().setStats(second.getStats().toBuilder().setCurrentStageId(2)).build())) {
      StreamingQuerySession session = new StreamingQuerySession(1L, 2, workers);
      session.recordOpChainComplete(first);
      session.recordOpChainComplete(incomplete);
      StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
      assertThat(coverage.getRespondedByStage()).containsEntry(1, 1);
      assertThat(coverage.getMergeFailedByStage()).containsEntry(1, 1);
    }
  }

  /// Early completion: when all expected opchains report before the wait window, awaitCompletion returns true
  /// immediately rather than burning the full timeout.
  @Test
  public void testEarlyCompletion()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 3);
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    session.recordOpChainComplete(buildOpChainComplete(0, 1, 1, 10));
    session.recordOpChainComplete(buildOpChainComplete(0, 2, 1, 15));

    long start = System.nanoTime();
    boolean done = session.awaitCompletion(10, TimeUnit.SECONDS);
    long elapsedMs = (System.nanoTime() - start) / 1_000_000;

    assertThat(done).as("expected early completion").isTrue();
    assertThat(elapsedMs).as("expected immediate return").isLessThan(1000);
    assertThat(session.getOutstandingCount()).isEqualTo(0L);
  }

  /// Timeout fall-through: awaitCompletion returns false when the timeout fires before all opchains have reported,
  /// and the per-stage coverage shows the missing opchains.
  @Test
  public void testTimeoutFallThrough()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 3);
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    // Only 1 of 3 reports.
    boolean done = session.awaitCompletion(50, TimeUnit.MILLISECONDS);
    assertThat(done).as("expected timeout, not early completion").isFalse();
    assertThat(session.getOutstandingCount()).isEqualTo(2L);

    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage().getOrDefault(0, 0)).isEqualTo(1);
    assertThat(coverage.getMergeFailedByStage().getOrDefault(0, 0)).isEqualTo(0);
  }

  /// Cross-worker stats sum: two opchains for the same stage merge into one accumulator entry by tree-shape match.
  @Test
  public void testStatsAccumulationAcrossWorkers()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    session.recordOpChainComplete(buildOpChainComplete(0, 1, 1, 7));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS)).isTrue();
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage()).containsEntry(0, 2);
    @SuppressWarnings("unchecked")
    StatMap<AggregateOperator.StatKey> merged =
        (StatMap<AggregateOperator.StatKey>) coverage.getStageAccumulator().get(0).getStatMap();
    assertThat(merged.getLong(AggregateOperator.StatKey.EMITTED_ROWS)).isEqualTo(12);
  }

  /// Regression for the snapshot data race: [StreamingQuerySession#snapshotCoverage()] must hand back a snapshot
  /// isolated from the live accumulator, and a late [StreamingQuerySession#recordOpChainComplete] arriving after
  /// the broker stopped waiting must NOT mutate it. Before the fix, snapshotCoverage shallow-copied the map, so the
  /// returned `StageStatsTreeNode`/`StatMap` were aliased to the live ones; a post-snapshot merge (which
  /// happens on the success-partial path, where open streams are not cancelled) mutated the very `StatMap` the
  /// broker was concurrently flattening/serializing — a real data race. This asserts the observable consequence
  /// deterministically: the snapshot value stays put and the late report is ignored.
  @Test
  @SuppressWarnings("unchecked")
  public void testSnapshotIsolatedFromLateReports()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);
    // Worker 0 reports stage 0 with 5 rows. The broker then stops waiting (e.g. drain window expired) and snapshots.
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    StreamingQuerySession.Coverage snapshot = session.snapshotCoverage();
    StatMap<AggregateOperator.StatKey> snapshotStat =
        (StatMap<AggregateOperator.StatKey>) snapshot.getStageAccumulator().get(0).getStatMap();
    assertThat(snapshotStat.getLong(AggregateOperator.StatKey.EMITTED_ROWS)).isEqualTo(5);

    // A late worker reports another 7 rows for the same stage AFTER the snapshot was taken. With the old shallow copy
    // + no finalize guard this merged into the snapshot's StatMap (5 -> 12).
    session.recordOpChainComplete(buildOpChainComplete(0, 1, 1, 7));

    // The already-handed-out snapshot must be untouched...
    assertThat(snapshotStat.getLong(AggregateOperator.StatKey.EMITTED_ROWS))
        .as("snapshot StatMap must not be mutated by a post-snapshot report")
        .isEqualTo(5);
    // ...and the late report must have been dropped entirely (session finalized), so a fresh snapshot also shows 5
    // and the responded counter did not advance.
    StreamingQuerySession.Coverage after = session.snapshotCoverage();
    StatMap<AggregateOperator.StatKey> afterStat =
        (StatMap<AggregateOperator.StatKey>) after.getStageAccumulator().get(0).getStatMap();
    assertThat(afterStat.getLong(AggregateOperator.StatKey.EMITTED_ROWS))
        .as("late report after finalize must be ignored")
        .isEqualTo(5);
    assertThat(after.getRespondedByStage().getOrDefault(0, 0))
        .as("responded count must not advance after finalize")
        .isEqualTo(1);
  }

  /// A failed opchain (success=false) records as merge-failed-or-responded depending on whether stats are present,
  /// and triggers fan-out cancel exactly once across remaining streams.
  @Test
  public void testFanOutCancelOnPeerError()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 3);
    AtomicInteger cancelCalls = new AtomicInteger();
    StreamingServerHandle a = req -> cancelCalls.incrementAndGet();
    StreamingServerHandle b = req -> cancelCalls.incrementAndGet();
    StreamingServerHandle c = req -> cancelCalls.incrementAndGet();
    session.registerStream(a);
    session.registerStream(b);
    session.registerStream(c);

    // Server B reports an error; should fan-out cancel to A and C (and B itself, since fan-out walks all open
    // streams — they're best-effort anyway).
    session.recordOpChainComplete(buildErrorOpChainComplete(0, 1, QueryErrorCode.QUERY_EXECUTION, "boom"));
    assertThat(cancelCalls).hasValue(3);

    // A second error does not re-fire fan-out (idempotent).
    session.recordOpChainComplete(buildErrorOpChainComplete(0, 2, QueryErrorCode.QUERY_EXECUTION, "boom2"));
    assertThat(cancelCalls).hasValue(3);
  }

  /// The session keeps the opchain failure that triggered the fan-out cancel. Later failures, usually the
  /// cancellations that the fan-out caused, do not replace it.
  @Test
  public void testFanOutCauseIsTheFailureThatTriggeredTheCancel()
      throws IOException {
    StreamingQuerySession session = new StreamingQuerySession(1L, 3);
    session.recordOpChainComplete(buildOpChainComplete(1, 0, 1, 5));
    assertThat(session.getFanOutCause()).as("a successful report must not set a cause").isNull();

    session.recordOpChainComplete(
        buildErrorOpChainComplete(2, 1, QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED, "too many groups"));
    session.recordOpChainComplete(
        buildErrorOpChainComplete(1, 2, QueryErrorCode.QUERY_CANCELLATION, "Cancelled on: Server_1"));

    assertThat(session.getFanOutCause())
        .isEqualTo(new StreamingQuerySession.OpChainFailure(
            QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED.getId(), "too many groups"));
  }

  /// A server older than `OpChainComplete.error_code` sends no error code, and the cause keeps 0 for it.
  @Test
  public void testFanOutCauseWithoutErrorCode() {
    StreamingQuerySession session = new StreamingQuerySession(1L, 1);
    session.recordOpChainComplete(Worker.OpChainComplete.newBuilder()
        .setStageId(2)
        .setWorkerId(0)
        .setSuccess(false)
        .setErrorMsg("boom")
        .build());

    assertThat(session.getFanOutCause()).isEqualTo(new StreamingQuerySession.OpChainFailure(0, "boom"));
  }

  /// When a stream error triggers the fan-out cancel, no opchain failure caused it.
  @Test
  public void testNoFanOutCauseWhenStreamErrorComesFirst() {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);
    StreamingServerHandle dead = req -> {
    };
    session.registerStream(dead);
    session.recordStreamError(dead, new RuntimeException("transport"), 1);
    session.recordOpChainComplete(buildErrorOpChainComplete(0, 1, QueryErrorCode.QUERY_EXECUTION, "boom"));

    assertThat(session.getFanOutCause()).isNull();
  }

  /// After the broker has started a cancel itself, a failure can be a side effect of that cancel, so it does not
  /// become the cause. The broker cancels through the session after a reducer error, and through the unary cancel RPC
  /// for a user cancel.
  @Test
  public void testNoFanOutCauseAfterBrokerCancel() {
    StreamingQuerySession fannedOut = new StreamingQuerySession(1L, 1);
    fannedOut.fanOutCancel();
    fannedOut.recordOpChainComplete(
        buildErrorOpChainComplete(0, 1, QueryErrorCode.QUERY_EXECUTION, "Mailbox closed"));
    assertThat(fannedOut.getFanOutCause()).isNull();

    StreamingQuerySession userCancelled = new StreamingQuerySession(2L, 1);
    userCancelled.markCancelStarted();
    userCancelled.recordOpChainComplete(
        buildErrorOpChainComplete(0, 1, QueryErrorCode.QUERY_EXECUTION, "Mailbox closed"));
    assertThat(userCancelled.getFanOutCause()).isNull();
  }

  /// Stream onError (transport failure) drains the latch and triggers fan-out cancel; the dispatcher's
  /// remainingExpected variant lets it account for opchains that the dead server still owed.
  @Test
  public void testStreamErrorDrainsLatchAndCancels()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 4);
    AtomicInteger cancelCalls = new AtomicInteger();
    StreamingServerHandle dead = req -> cancelCalls.incrementAndGet();
    StreamingServerHandle other = req -> cancelCalls.incrementAndGet();
    session.registerStream(dead);
    session.registerStream(other);

    // 'dead' owed 3 opchains.
    session.recordStreamError(dead, new RuntimeException("transport"), 3);
    // 'other' delivered its 1 opchain.
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 1));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS)).as("expected completion after dead drained").isTrue();
    assertThat(cancelCalls).as("fan-out cancel should hit only 'other' (dead removed first)").hasValue(1);
  }

  /// Concurrent opchain reports across many threads: latch drains correctly with no lost updates.
  @Test
  public void testConcurrentReports()
      throws Exception {
    int n = 50;
    StreamingQuerySession session = new StreamingQuerySession(1L, n);
    CountDownLatch start = new CountDownLatch(1);
    List<Thread> threads = new ArrayList<>(n);
    for (int i = 0; i < n; i++) {
      int workerId = i;
      Thread t = new Thread(() -> {
        try {
          start.await();
        } catch (InterruptedException ignored) {
        }
        try {
          session.recordOpChainComplete(buildOpChainComplete(0, workerId, 1, 1));
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      });
      t.start();
      threads.add(t);
    }
    start.countDown();
    assertThat(session.awaitCompletion(5, TimeUnit.SECONDS)).isTrue();
    for (Thread t : threads) {
      t.join();
    }
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage()).containsEntry(0, n);
    @SuppressWarnings("unchecked")
    StatMap<AggregateOperator.StatKey> merged =
        (StatMap<AggregateOperator.StatKey>) coverage.getStageAccumulator().get(0).getStatMap();
    assertThat(merged.getLong(AggregateOperator.StatKey.EMITTED_ROWS)).isEqualTo(n);
  }

  /// An opchain whose stats tree contains an operator type id absent from
  /// [org.apache.pinot.query.runtime.operator.OperatorTypeRegistry] (simulating a newer server carrying a plugin
  /// the broker has not installed) must not abort the query. The session marks the stage merge-failed and drains
  /// the completion latch so the query result is returned normally.
  @Test
  public void testDecodeFailedUnknownTypeIdDoesNotAbortQuery()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);

    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    // Type id 9999 is not in the registry — decode throws DecodeFailedException.
    session.recordOpChainComplete(buildOpChainCompleteWithTypeId(0, 1, 9999, ByteString.EMPTY));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS))
        .as("query should complete despite unknown operator type id")
        .isTrue();
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage().getOrDefault(0, 0))
        .as("only the successfully decoded opchain should be counted as responded")
        .isEqualTo(1);
    assertThat(coverage.getMergeFailedByStage().getOrDefault(0, 0))
        .as("the unknown-type opchain should be counted as merge-failed")
        .isEqualTo(1);
    assertThat(coverage.getStageAccumulator().get(0))
        .as("first worker's valid stats should remain in the accumulator")
        .isNotNull();
  }

  /// When two workers report the same stage with incompatible tree shapes (different operator types), the second
  /// merge throws [StageStatsTreeNode.ShapeMismatchException]. Because `StageStatsTreeNode.merge`
  /// mutates the existing node before recursing into children, the partially-merged node is discarded from the
  /// accumulator (it may be corrupt), the stage is poisoned, and the query still completes.
  ///
  /// A shape mismatch means the workers of the stage disagree on the tree shape (typically version skew), so no
  /// merged result for the stage can be trusted: the first worker's report — whose data was dropped along with the
  /// tree — is reclassified from `responded` to `mergeFailed`, and any later report for the stage also
  /// counts as `mergeFailed` instead of re-seeding the accumulator. `responded + mergeFailed` still
  /// reconciles with the expected opchain count, and `responded` never overstates what the response contains.
  @Test
  public void testShapeMismatchDoesNotAbortQuery()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);

    // Worker 0 reports AGGREGATE at stage 0; populates the accumulator.
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));

    // Worker 1 reports HASH_JOIN at stage 0 with an empty-but-valid stat map.
    // The type id mismatch triggers ShapeMismatchException inside merge().
    session.recordOpChainComplete(
        buildOpChainCompleteWithTypeId(0, 1, MultiStageOperator.Type.HASH_JOIN.getId(), emptyStatBytes()));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS))
        .as("query should complete despite shape mismatch")
        .isTrue();
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    // The mismatch drops the stage tree, so worker 0's cleanly-merged data is gone too: both workers count as
    // merge-failed and none as responded. responded + mergeFailed = 2 = expected (reconciles).
    assertThat(coverage.getRespondedByStage().getOrDefault(0, 0))
        .as("no worker counts as responded once the stage tree is dropped")
        .isEqualTo(0);
    assertThat(coverage.getMergeFailedByStage().getOrDefault(0, 0))
        .as("both the pre-mismatch and the mismatching worker should be counted as merge-failed")
        .isEqualTo(2);
    assertThat(coverage.getStageAccumulator().get(0))
        .as("the partially-merged stage entry should be discarded from the accumulator after the failed merge")
        .isNull();
  }

  /// After a shape mismatch poisons a stage, a later report that decodes cleanly must NOT re-seed the accumulator:
  /// its data alone would misrepresent the stage (the pre-mismatch merges were already dropped), so it is counted as
  /// merge-failed and the stage stays absent from the accumulator.
  @Test
  public void testPoisonedStageIgnoresLaterReports()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 3);

    // Worker 0 merges cleanly; worker 1 mismatches (HASH_JOIN vs AGGREGATE) and poisons the stage.
    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    session.recordOpChainComplete(
        buildOpChainCompleteWithTypeId(0, 1, MultiStageOperator.Type.HASH_JOIN.getId(), emptyStatBytes()));
    // Worker 2 decodes cleanly, but the stage is poisoned.
    session.recordOpChainComplete(buildOpChainComplete(0, 2, 1, 15));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS)).isTrue();
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage().getOrDefault(0, 0))
        .as("no worker counts as responded for a poisoned stage")
        .isEqualTo(0);
    assertThat(coverage.getMergeFailedByStage().getOrDefault(0, 0))
        .as("all reports for a poisoned stage count as merge-failed")
        .isEqualTo(3);
    assertThat(coverage.getStageAccumulator().get(0))
        .as("a poisoned stage must not be re-seeded by a later clean report")
        .isNull();
  }

  /// When a stat-map payload is unreadable (truncated bytes — not enough data for even the count header), the
  /// decoder wraps the resulting [java.io.EOFException] as a
  /// [org.apache.pinot.query.runtime.plan.MultiStageStatsTreeDecoder.DecodeFailedException]. The session
  /// absorbs the failure, marks the stage merge-failed, and drains the latch. The query result is unaffected.
  @Test
  public void testCorruptedStatBytesDoesNotAbortQuery()
      throws Exception {
    StreamingQuerySession session = new StreamingQuerySession(1L, 2);

    session.recordOpChainComplete(buildOpChainComplete(0, 0, 1, 5));
    // ByteString.EMPTY has 0 bytes; StatMap.deserialize() tries to readByte() for the count and throws
    // EOFException, which the decoder re-throws as DecodeFailedException.
    session.recordOpChainComplete(
        buildOpChainCompleteWithTypeId(0, 1, MultiStageOperator.Type.AGGREGATE.getId(), ByteString.EMPTY));

    assertThat(session.awaitCompletion(1, TimeUnit.SECONDS))
        .as("query should complete despite corrupted stat bytes")
        .isTrue();
    StreamingQuerySession.Coverage coverage = session.snapshotCoverage();
    assertThat(coverage.getRespondedByStage().getOrDefault(0, 0))
        .as("only the successfully decoded opchain should be counted as responded")
        .isEqualTo(1);
    assertThat(coverage.getMergeFailedByStage().getOrDefault(0, 0))
        .as("the opchain with corrupted stat bytes should be counted as merge-failed")
        .isEqualTo(1);
    assertThat(coverage.getStageAccumulator().get(0))
        .as("first worker's valid stats should remain in the accumulator")
        .isNotNull();
  }

  // ---- helpers ----

  private static Worker.OpChainComplete buildOpChainComplete(int stageId, int workerId, int planNodeId, long emitted)
      throws IOException {
    StatMap<AggregateOperator.StatKey> stat = new StatMap<>(AggregateOperator.StatKey.class)
        .merge(AggregateOperator.StatKey.EMITTED_ROWS, emitted);
    Worker.StageStatsNode rootNode = Worker.StageStatsNode.newBuilder()
        .setOperatorTypeId(MultiStageOperator.Type.AGGREGATE.getId())
        .addPlanNodeIds(planNodeId)
        .setStatMap(serialize(stat))
        .build();
    return Worker.OpChainComplete.newBuilder()
        .setStageId(stageId)
        .setWorkerId(workerId)
        .setSuccess(true)
        .setStats(Worker.MultiStageStatsTree.newBuilder()
            .setCurrentStageId(stageId)
            .setCurrentStage(rootNode)
            .build())
        .build();
  }

  private static Worker.OpChainComplete buildErrorOpChainComplete(int stageId, int workerId,
      QueryErrorCode errorCode, String errorMsg) {
    return Worker.OpChainComplete.newBuilder()
        .setStageId(stageId)
        .setWorkerId(workerId)
        .setSuccess(false)
        .setErrorMsg(errorMsg)
        .setErrorCode(errorCode.getId())
        .build();
  }

  private static Worker.OpChainComplete buildOpChainCompleteWithTypeId(
      int stageId, int workerId, int typeId, ByteString statBytes) {
    Worker.StageStatsNode rootNode = Worker.StageStatsNode.newBuilder()
        .setOperatorTypeId(typeId)
        .setStatMap(statBytes)
        .build();
    return Worker.OpChainComplete.newBuilder()
        .setStageId(stageId)
        .setWorkerId(workerId)
        .setSuccess(true)
        .setStats(Worker.MultiStageStatsTree.newBuilder()
            .setCurrentStageId(stageId)
            .setCurrentStage(rootNode)
            .build())
        .build();
  }

  /// Serialised empty [StatMap] — one zero byte representing zero entries.
  private static ByteString emptyStatBytes()
      throws IOException {
    return serialize(new StatMap<>(AggregateOperator.StatKey.class));
  }

  private static ByteString serialize(StatMap<?> statMap)
      throws IOException {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream output = new DataOutputStream(baos)) {
      statMap.serialize(output);
      output.flush();
      return ByteString.copyFrom(baos.toByteArray());
    }
  }
}
