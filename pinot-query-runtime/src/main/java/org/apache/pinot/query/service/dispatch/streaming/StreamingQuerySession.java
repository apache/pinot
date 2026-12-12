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

import com.google.common.collect.HashMultimap;
import com.google.common.collect.SetMultimap;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.proto.Worker;
import org.apache.pinot.query.runtime.plan.MultiStageStatsTreeDecoder;
import org.apache.pinot.query.runtime.plan.StageStatsTreeNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Broker-side per-query state for the `SubmitWithStream` dispatch path. Owns the per-stage tree accumulator,
/// the outstanding-opchain count, the per-stage coverage counters, and the set of open server streams.
///
/// Concurrency model — all mutating methods acquire the per-session lock, so the accumulator and counters need no
/// additional internal synchronization. gRPC client `onNext` callbacks land on I/O threads and call into this
/// session directly. Stat decoding (proto → [StageStatsTreeNode]) is done _outside_ the lock to minimise
/// lock hold time; only the map mutations that update the accumulator are performed under the lock.
///
/// Completion semantics — [#awaitCompletion(long, TimeUnit)] returns `true` as soon as every expected
/// opchain has reported (early completion), and `false` if the timeout fires first. The dispatcher should call
/// it **only after** the broker receiving mailbox has finished, so that a successful return means both
/// "data done" and "stats fully accounted for". When it returns `false` the per-stage coverage exposes which
/// stages are missing.
public class StreamingQuerySession {
  private static final Logger LOGGER = LoggerFactory.getLogger(StreamingQuerySession.class);

  private final long _requestId;
  private final int _expectedOpChains;
  private final CountDownLatch _completionLatch;
  /// Present when complete worker stats are required. Only the worker's own first report can cover its assignment.
  @Nullable
  private final SetMultimap<Integer, Integer> _unreportedWorkers;
  /// Guards [#_stageAccumulator], [#_respondedByStage], [#_mergeFailedByStage],
  /// [#_openStreams], and [#_peerErrorObserved]. Lock hold time is proportional to the merge work (a few
  /// map operations), not to proto decode; see [#recordOpChainComplete] for why decode is done outside.
  ///
  /// If lock contention becomes a bottleneck at high QPS, a virtual-thread actor (one VT per query draining from
  /// an `ArrayBlockingQueue`, with gRPC I/O threads simply enqueuing) would eliminate the lock entirely and
  /// avoid any contention between concurrent inbound callbacks.
  private final ReentrantLock _lock = new ReentrantLock();

  /// Per-stage merged accumulator. Mutated under [#_lock].
  private final Map<Integer, StageStatsTreeNode> _stageAccumulator = new HashMap<>();
  /// Per-stage count of opchains that have responded successfully and merged cleanly.
  private final Map<Integer, Integer> _respondedByStage = new HashMap<>();
  /// Per-stage count of opchains that responded but the broker couldn't merge their payload.
  private final Map<Integer, Integer> _mergeFailedByStage = new HashMap<>();
  /// Stages whose accumulator hit a shape mismatch. A mismatch means the workers of this stage disagree on the tree
  /// shape (typically version skew), so no merged result for the stage can be trusted: the partially-merged tree is
  /// dropped, and every subsequent report for the stage is counted as `mergeFailed` rather than being allowed
  /// to silently re-seed the accumulator with just its own numbers (which would make `responded` overstate
  /// what the final tree actually contains). Guarded by [#_lock].
  private final Set<Integer> _poisonedStages = new HashSet<>();

  /// Set of open server streams. Iteration order is insertion order so cancel fan-out is deterministic.
  private final Set<StreamingServerHandle> _openStreams = new LinkedHashSet<>();

  /// True after the first peer error (success=false OpChainComplete or stream onError). Used to trigger fan-out
  /// cancel idempotently.
  private boolean _peerErrorObserved = false;

  /// True once the broker has started to cancel the query: through [#fanOutCancel()], or through
  /// [#markCancelStarted()] for a cancel that goes another way (a user cancel uses the unary cancel RPC). Guarded by
  /// [#_lock].
  private boolean _cancelStarted = false;

  /// The opchain failure that triggered the fan-out cancel, or `null` when none did: no peer error yet, or a stream
  /// error or a cancel that the broker started came first. Guarded by [#_lock].
  @Nullable
  private OpChainFailure _fanOutCause;

  /// Set once [#snapshotCoverage()] has been taken (the broker has stopped waiting for stats). After this, late
  /// [#recordOpChainComplete] reports are ignored: the broker is about to flatten/serialize the snapshot on its
  /// own thread, and merging into the live accumulator would mutate [StatMap]s the broker may be reading. The
  /// snapshot itself is additionally a deep copy, so it stays isolated even from this guard. Guarded by [#_lock].
  private boolean _finalized = false;

  public StreamingQuerySession(long requestId, int expectedOpChains) {
    this(requestId, expectedOpChains, null);
  }

  public StreamingQuerySession(long requestId, int expectedOpChains,
      @Nullable SetMultimap<Integer, Integer> expectedWorkers) {
    _unreportedWorkers = expectedWorkers != null ? HashMultimap.create(expectedWorkers) : null;
    _requestId = requestId;
    _expectedOpChains = expectedOpChains;
    _completionLatch = new CountDownLatch(expectedOpChains);
  }

  public long getRequestId() {
    return _requestId;
  }

  public int getExpectedOpChains() {
    return _expectedOpChains;
  }

  /// Registers an open server stream so the session can iterate them later for fan-out cancel. Must be called by the
  /// dispatcher when the `SubmitWithStream` call is opened.
  public void registerStream(StreamingServerHandle stream) {
    _lock.lock();
    try {
      _openStreams.add(stream);
    } finally {
      _lock.unlock();
    }
  }

  /// Removes a stream from the open-streams set. Called when the server emits `ServerDone` (clean close) or the
  /// stream errors. Idempotent.
  public void unregisterStream(StreamingServerHandle stream) {
    _lock.lock();
    try {
      _openStreams.remove(stream);
    } finally {
      _lock.unlock();
    }
  }

  /// Records an [Worker.OpChainComplete] message decoded from a server stream. Decrements the outstanding count
  /// and merges the contained tree into the per-stage accumulator (or marks the stage `mergeFailed` on a shape
  /// mismatch / decode failure). Also records `success=false` reports as peer errors so fan-out cancel can fire.
  ///
  /// Decoding (proto → [StageStatsTreeNode]) is performed _before_ acquiring [#_lock] because
  /// the input proto is immutable and [MultiStageStatsTreeDecoder.Decoded] is a fresh allocation. Only the map
  /// mutations are done under the lock, which keeps lock hold time proportional to the (small) merge work rather than
  /// the full recursive decode.
  public void recordOpChainComplete(Worker.OpChainComplete message) {
    tryRecordOpChainComplete(message);
  }

  /// Returns whether the report consumed one expected assignment, for the stream's per-server count.
  boolean tryRecordOpChainComplete(Worker.OpChainComplete message) {
    int stageId = message.getStageId();
    boolean isSuccess = message.getSuccess();
    Worker.MultiStageStatsTree statsTree = message.getStats();

    // Decode outside the lock — proto is immutable, Decoded is a fresh allocation with no shared state.
    MultiStageStatsTreeDecoder.Decoded decoded = null;
    MultiStageStatsTreeDecoder.DecodeFailedException decodeError = null;
    if (statsTree.hasCurrentStage()) {
      try {
        decoded = MultiStageStatsTreeDecoder.decode(statsTree);
      } catch (MultiStageStatsTreeDecoder.DecodeFailedException e) {
        decodeError = e;
      }
    }

    boolean shouldFanOutCancel = false;
    boolean assignedWorker;
    _lock.lock();
    try {
      if (_finalized) {
        // The broker already snapshotted coverage and stopped waiting; ignore this late report so we don't mutate
        // accumulator StatMaps the broker may be flattening/serializing concurrently. The latch is also already past
        // awaitCompletion, so there is nothing left to count down.
        return false;
      }
      if (!isSuccess) {
        if (!_peerErrorObserved) {
          _peerErrorObserved = true;
          shouldFanOutCancel = true;
          // After the broker has started a cancel, a failure can be a side effect of that cancel (for example a
          // mailbox that the cancel closed), not the cause of the query error.
          if (!_cancelStarted) {
            _fanOutCause = new OpChainFailure(message.getErrorCode(), message.getErrorMsg());
          }
        }
      }
      assignedWorker = _unreportedWorkers == null || _unreportedWorkers.remove(stageId, message.getWorkerId());
      if (!assignedWorker) {
        LOGGER.warn("Unexpected or repeated stats report for stage={} worker={} on request {}", stageId,
            message.getWorkerId(), _requestId);
      } else if (decodeError != null) {
        LOGGER.warn("Decode failed for opchain stage={} worker={} on request {}: {}",
            stageId, message.getWorkerId(), _requestId, decodeError.getMessage());
        incrementLocked(_mergeFailedByStage, stageId);
      } else if (_unreportedWorkers != null
          && (!isSuccess || decoded == null || decoded.getCurrentStageId() != stageId)) {
        incrementLocked(_mergeFailedByStage, stageId);
      } else if (decoded != null) {
        boolean currentMerged =
            mergeIntoAccumulatorLocked(decoded.getCurrentStageId(), decoded.getCurrentStage(), true);
        // A refresh relies exclusively on each dispatched worker's own tree. A carried upstream tree must not
        // contribute stats twice or invalidate a stage already verified by that stage's own workers.
        if (_unreportedWorkers == null) {
          for (Map.Entry<Integer, StageStatsTreeNode> upstream : decoded.getUpstreamStages().entrySet()) {
            // Carried stats do not affect that stage's coverage counters, which count its own workers' reports.
            mergeIntoAccumulatorLocked(upstream.getKey(), upstream.getValue(), false);
          }
        }
        // Count this opchain as responded only when its current-stage merge succeeded. On a shape mismatch,
        // mergeIntoAccumulatorLocked already recorded mergeFailed for the stage; counting it as responded too would
        // make responded + mergeFailed exceed expected for that stage, so the coverage triple would not reconcile.
        if (currentMerged) {
          incrementLocked(_respondedByStage, stageId);
        }
      } else {
        // Successful opchain with no stats tree (e.g. empty plan). Still counts as responded.
        incrementLocked(_respondedByStage, stageId);
      }
    } finally {
      _lock.unlock();
    }
    if (assignedWorker) {
      _completionLatch.countDown();
    }
    if (shouldFanOutCancel) {
      fanOutCancel();
    }
    return assignedWorker;
  }

  /// Merges `incoming` into the accumulator for `stageId`. Returns `true` if it was stored or merged
  /// cleanly, `false` if the merge hit a [StageStatsTreeNode.ShapeMismatchException] or the stage is
  /// already poisoned.
  ///
  /// @param countInCoverage whether a failure should be recorded in the stage's coverage counters. `true` for
  ///                        the reporting opchain's own (current) stage; `false` for upstream trees, which
  ///                        belong to a different stage whose counters track that stage's own reports.
  private boolean mergeIntoAccumulatorLocked(int stageId, StageStatsTreeNode incoming, boolean countInCoverage) {
    if (_poisonedStages.contains(stageId)) {
      // A previous report for this stage hit a shape mismatch, so no merged result can be trusted (see
      // _poisonedStages). Count this report as merge-failed instead of letting it re-seed the accumulator.
      if (countInCoverage) {
        incrementLocked(_mergeFailedByStage, stageId);
      }
      return false;
    }
    StageStatsTreeNode existing = _stageAccumulator.get(stageId);
    if (existing == null) {
      _stageAccumulator.put(stageId, incoming);
      return true;
    }
    try {
      existing.merge(incoming);
      return true;
    } catch (StageStatsTreeNode.ShapeMismatchException e) {
      // StageStatsTreeNode.merge mutates _statMap before recursing into children, so a ShapeMismatchException
      // thrown during child recursion leaves the existing node in a partially-accumulated state. Remove it and
      // poison the stage so subsequent opchains neither merge into corrupt state nor re-seed the accumulator.
      // Reports that merged cleanly BEFORE the mismatch are reclassified as merge-failed too: their data is dropped
      // along with the tree, and leaving them in `responded` would overstate what the response actually contains.
      _stageAccumulator.remove(stageId);
      _poisonedStages.add(stageId);
      LOGGER.warn("Shape mismatch merging stage {} on request {}: {}", stageId, _requestId, e.getMessage());
      Integer previouslyResponded = _respondedByStage.remove(stageId);
      int delta = (previouslyResponded == null ? 0 : previouslyResponded) + (countInCoverage ? 1 : 0);
      if (delta > 0) {
        _mergeFailedByStage.merge(stageId, delta, Integer::sum);
      }
      return false;
    }
  }

  private static void incrementLocked(Map<Integer, Integer> counter, int stageId) {
    counter.merge(stageId, 1, Integer::sum);
  }

  /// Records a transport-level error on one of the server streams (gRPC `onError`). Drains exactly
  /// `remainingExpected` entries from the latch (the number of opchains that will not now report) and triggers
  /// fan-out cancel if not already triggered.
  ///
  /// The caller must pass the precise per-server remaining count rather than a fixed 1, because a single stream can
  /// carry multiple opchains (one per worker per stage). Passing an incorrect count either under-drains (causes
  /// [#awaitCompletion] to block until the query deadline) or over-drains (causes the latch to reach zero before
  /// all reports have arrived).
  public void recordStreamError(StreamingServerHandle stream, @Nullable Throwable error, int remainingExpected) {
    boolean shouldFanOutCancel = false;
    _lock.lock();
    try {
      _openStreams.remove(stream);
      if (!_peerErrorObserved) {
        _peerErrorObserved = true;
        shouldFanOutCancel = true;
      }
    } finally {
      _lock.unlock();
    }
    for (int i = 0; i < remainingExpected; i++) {
      _completionLatch.countDown();
    }
    LOGGER.warn("Stream error on request {} draining {} pending: {}",
        _requestId, remainingExpected, error == null ? "<null>" : error.getMessage());
    if (shouldFanOutCancel) {
      fanOutCancel();
    }
  }

  /// Sends `BrokerToServer.cancel` on every open server stream. Used on the first peer error observed and when
  /// the broker's data mailbox reports a processing exception. Failures are swallowed — cancel is best-effort.
  /// Idempotent w.r.t. concurrent calls.
  public void fanOutCancel() {
    Set<StreamingServerHandle> snapshot;
    _lock.lock();
    try {
      _cancelStarted = true;
      snapshot = new LinkedHashSet<>(_openStreams);
    } finally {
      _lock.unlock();
    }
    if (!snapshot.isEmpty()) {
      // Observable signal that a query broadcast cancel to its peers. fanOutCancel can fire more than once for a
      // single query (e.g. a peer error then a recovery-path cancel), so this counts non-empty broadcasts, not
      // affected queries — at high QPS during a partial degradation it can amplify, so it is worth watching in prod.
      BrokerMetrics.get().addMeteredGlobalValue(BrokerMeter.MSE_STREAM_STATS_CANCEL_FANOUTS, 1L);
    }
    for (StreamingServerHandle stream : snapshot) {
      try {
        stream.cancel(_requestId);
      } catch (Throwable t) {
        LOGGER.warn("Failed to fan out cancel on request {}", _requestId, t);
      }
    }
  }

  /// Records that the broker has started to cancel the query outside this session, for example a user cancel, which
  /// uses the unary cancel RPC. After this, no opchain failure becomes the fan-out cause (see [#getFanOutCause()]).
  public void markCancelStarted() {
    _lock.lock();
    try {
      _cancelStarted = true;
    } finally {
      _lock.unlock();
    }
  }

  /// Returns the opchain failure that triggered the fan-out cancel, or `null` when none did: no peer error yet, or a
  /// stream error or a cancel that the broker started came first.
  @Nullable
  public OpChainFailure getFanOutCause() {
    _lock.lock();
    try {
      return _fanOutCause;
    } finally {
      _lock.unlock();
    }
  }

  /// Blocks the calling thread until either every expected opchain has reported, or the timeout fires.
  ///
  /// Returns `true` when all opchains reported before the timeout (early completion is the common case in
  /// stream mode). Returns `false` when the timeout fired first; the per-stage coverage exposed via
  /// [#snapshotCoverage()] indicates which stages are missing or had merge failures.
  ///
  /// The dispatcher should only call this **after** the broker receiving mailbox has finished. That
  /// way a `true` return means both "data done" and "stats fully accounted for".
  public boolean awaitCompletion(long timeout, TimeUnit unit)
      throws InterruptedException {
    return _completionLatch.await(timeout, unit);
  }

  /// Returns a snapshot of the per-stage coverage. Stage ids that received any responses (successful or
  /// merge-failed) appear in the map; missing stages are computed by the caller against the expected total.
  public Coverage snapshotCoverage() {
    _lock.lock();
    try {
      // Mark finalized so any late report is ignored (see _finalized), and deep-copy the per-stage trees so the
      // returned snapshot is fully isolated from the live accumulator: the broker flattens/serializes these StatMaps
      // on its own thread, and StatMap is not safe for concurrent read while another thread merges into it.
      _finalized = true;
      Map<Integer, StageStatsTreeNode> accumulatorCopy = new HashMap<>(_stageAccumulator.size());
      for (Map.Entry<Integer, StageStatsTreeNode> entry : _stageAccumulator.entrySet()) {
        accumulatorCopy.put(entry.getKey(), entry.getValue().deepCopy());
      }
      // _respondedByStage / _mergeFailedByStage hold immutable Integer values, so a shallow copy is already isolated.
      return new Coverage(new HashMap<>(_respondedByStage), new HashMap<>(_mergeFailedByStage), accumulatorCopy);
    } finally {
      _lock.unlock();
    }
  }

  /// A failure that an opchain reported in [Worker.OpChainComplete].
  ///
  /// @param errorCode `QueryErrorCode` id of the failure, or 0 when the server did not send one (servers older than
  ///                  `OpChainComplete.error_code`)
  /// @param errorMessage the message of the failure, which names the server where it occurred
  public record OpChainFailure(int errorCode, String errorMessage) {
  }

  /// Snapshot of the accumulator and per-stage counters at a point in time.
  public static final class Coverage {
    private final Map<Integer, Integer> _respondedByStage;
    private final Map<Integer, Integer> _mergeFailedByStage;
    private final Map<Integer, StageStatsTreeNode> _stageAccumulator;

    public Coverage(Map<Integer, Integer> respondedByStage, Map<Integer, Integer> mergeFailedByStage,
        Map<Integer, StageStatsTreeNode> stageAccumulator) {
      _respondedByStage = Collections.unmodifiableMap(respondedByStage);
      _mergeFailedByStage = Collections.unmodifiableMap(mergeFailedByStage);
      _stageAccumulator = Collections.unmodifiableMap(stageAccumulator);
    }

    public Map<Integer, Integer> getRespondedByStage() {
      return _respondedByStage;
    }

    public Map<Integer, Integer> getMergeFailedByStage() {
      return _mergeFailedByStage;
    }

    public Map<Integer, StageStatsTreeNode> getStageAccumulator() {
      return _stageAccumulator;
    }
  }

  /// Returns the number of opchains still expected to report. Visible for tests.
  public long getOutstandingCount() {
    return _completionLatch.getCount();
  }
}
