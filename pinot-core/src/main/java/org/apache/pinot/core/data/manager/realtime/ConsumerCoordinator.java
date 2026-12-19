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
package org.apache.pinot.core.data.manager.realtime;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import org.apache.helix.model.IdealState;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Coordinates consumer admission and exclusive consumption for one table partition. History readiness replaces
/// predecessor registration for tables that require their assigned history. Other tables retain optional registration
/// ordering. Consumer and Helix threads share this coordinator; readiness callbacks run outside coordination locks.
public class ConsumerCoordinator {
  private static final Logger LOGGER = LoggerFactory.getLogger(ConsumerCoordinator.class);
  private static final long WAIT_INTERVAL_MS = TimeUnit.MINUTES.toMillis(3);

  private final boolean _requirePreviousSegmentRegistration;
  private final RealtimeTableDataManager _realtimeTableDataManager;
  private final boolean _useIdealStateToCalculatePreviousSegment;
  private final ServerMetrics _serverMetrics;

  // We use semaphore of 1 permit instead of lock because the semaphore is shared across multiple threads, and it can be
  // released by a different thread than the one that acquired it. There is no out-of-box Lock implementation that
  // allows releasing the lock from a different thread.
  private final Semaphore _semaphore = new Semaphore(1);
  private final Object _readinessMonitor = new Object();
  private volatile long _releaseVersion;
  // Guarded by _readinessMonitor, including publication of the corresponding partition gauge.
  private long _readinessWaiters;
  private final Lock _lock = new ReentrantLock();
  private final Condition _condition = _lock.newCondition();
  private final AtomicBoolean _firstTransitionProcessed = new AtomicBoolean(false);

  private volatile int _maxSequenceNumberRegistered = -1;

  // Set when a consuming segment releases the semaphore before it is sealed, so its rows are still in the partition
  // metadata when the next consumer starts. Cleared when that segment is offloaded.
  private final AtomicReference<UnsealedRelease> _unsealedRelease = new AtomicReference<>();

  public record UnsealedRelease(String segmentName, StreamPartitionMsgOffset stoppedAtOffset) {
  }

  public ConsumerCoordinator(boolean enforceConsumptionInOrder, RealtimeTableDataManager realtimeTableDataManager) {
    _requirePreviousSegmentRegistration =
        enforceConsumptionInOrder && !realtimeTableDataManager.requiresHistoryForConsumption();
    _realtimeTableDataManager = realtimeTableDataManager;
    StreamIngestionConfig streamIngestionConfig = realtimeTableDataManager.getStreamIngestionConfig();
    _useIdealStateToCalculatePreviousSegment =
        streamIngestionConfig != null && streamIngestionConfig.isUseIdealStateToCalculatePreviousSegment();
    _serverMetrics = ServerMetrics.get();
  }

  /// Waits for server/history readiness, then acquires the consumer permit. Readiness checks are deferred when the
  /// permit is observed held, and repeated after the release when another consumer holds the permit at acquisition.
  /// Required history readiness supersedes predecessor registration; other tables retain registration ordering when
  /// configured.
  /// @return true if the caller owns the permit and must release it, or false if stopped before admission
  public boolean acquire(LLCSegmentName llcSegmentName, BooleanSupplier isReadyToConsume, BooleanSupplier shouldStop)
      throws InterruptedException, ShouldNotConsumeException {
    try {
      if (!waitUntilReadyToConsume(llcSegmentName, isReadyToConsume, shouldStop)) {
        return false;
      }
      if (_requirePreviousSegmentRegistration) {
        long startTimeMs = System.currentTimeMillis();
        waitForPreviousSegment(llcSegmentName);
        _serverMetrics.addTimedTableValue(_realtimeTableDataManager.getTableName(),
            ServerTimer.PREV_SEGMENT_WAIT_TIME_MS, System.currentTimeMillis() - startTimeMs, TimeUnit.MILLISECONDS);
      }
      while (!_semaphore.tryAcquire()) {
        // Another consumer took the permit after the readiness check. Wait for its release, then check again.
        if (!waitUntilReadyToConsume(llcSegmentName, isReadyToConsume, shouldStop)) {
          return false;
        }
      }
      // Cancellation may race with release/acquisition. Do not transfer a permit to a stopped consumer.
      boolean admitted = false;
      try {
        admitted = !shouldStop.getAsBoolean();
        return admitted;
      } finally {
        if (!admitted) {
          release();
        }
      }
    } finally {
      _serverMetrics.setValueOfPartitionGauge(_realtimeTableDataManager.getTableName(),
          llcSegmentName.getPartitionGroupId(), ServerGauge.CONSUMER_LOCK_WAIT_TIME_MS, 0);
    }
  }

  /// Waits until the consumer may compete for the permit. When the permit is observed held, the readiness check
  /// is deferred: its result cannot be acted on before the release, which wakes this wait. Such a permit wait is
  /// reported through `CONSUMER_LOCK_WAIT_TIME_MS` every permit wait interval, and ends if the segment should no
  /// longer be consumed. A consumer counts as waiting for readiness only after a check fails following an observation
  /// that the permit was free.
  ///
  /// Helix assignment and state changes are picked up by the periodic check. Readiness can perform ZooKeeper reads,
  /// so it must run outside the monitor. The version prevents losing a release between observing the permit or
  /// checking readiness and the wait.
  /// @return whether readiness passed, or false if consumption was stopped
  private boolean waitUntilReadyToConsume(LLCSegmentName llcSegmentName, BooleanSupplier isReadyToConsume,
      BooleanSupplier shouldStop)
      throws InterruptedException, ShouldNotConsumeException {
    int partitionGroupId = llcSegmentName.getPartitionGroupId();
    long permitWaitIntervalNs = TimeUnit.MILLISECONDS.toNanos(getPermitWaitIntervalMs());
    boolean counted = false;
    boolean waitingForPermit = false;
    long permitWaitStartNs = 0;
    long lastPermitWaitReportNs = 0;
    boolean permitWaitReported = false;
    try {
      while (!shouldStop.getAsBoolean()) {
        long releaseVersion = _releaseVersion;
        long waitMs = RealtimeTableDataManager.READY_TO_CONSUME_DATA_CHECK_INTERVAL_MS;
        boolean permitHeld = _semaphore.availablePermits() == 0;
        if (permitHeld) {
          long nowNs = System.nanoTime();
          if (!waitingForPermit) {
            waitingForPermit = true;
            permitWaitStartNs = nowNs;
            lastPermitWaitReportNs = nowNs;
          } else if (nowNs - lastPermitWaitReportNs >= permitWaitIntervalNs) {
            reportPermitWait(llcSegmentName, TimeUnit.NANOSECONDS.toMillis(nowNs - permitWaitStartNs));
            permitWaitReported = true;
            lastPermitWaitReportNs = nowNs;
          }
          long remainingNs = permitWaitIntervalNs - (nowNs - lastPermitWaitReportNs);
          waitMs = Math.max(1, Math.min(waitMs, TimeUnit.NANOSECONDS.toMillis(remainingNs)));
        } else {
          waitingForPermit = false;
          if (permitWaitReported) {
            permitWaitReported = false;
            _serverMetrics.setValueOfPartitionGauge(_realtimeTableDataManager.getTableName(), partitionGroupId,
                ServerGauge.CONSUMER_LOCK_WAIT_TIME_MS, 0);
          }
          // A release wakes this loop; permit availability never substitutes for the required history check.
          if (isReadyToConsume.getAsBoolean()) {
            return !shouldStop.getAsBoolean();
          }
        }
        synchronized (_readinessMonitor) {
          if (!permitHeld && !counted) {
            counted = true;
            updateReadinessWaiters(partitionGroupId, 1);
          }
          if (releaseVersion == _releaseVersion && !shouldStop.getAsBoolean()) {
            _readinessMonitor.wait(waitMs);
          }
        }
      }
      return false;
    } finally {
      if (counted) {
        synchronized (_readinessMonitor) {
          updateReadinessWaiters(partitionGroupId, -1);
        }
      }
    }
  }

  /// Stops the wait if the segment should no longer be consumed; otherwise reports how long the consumer has waited
  /// for the permit.
  private void reportPermitWait(LLCSegmentName llcSegmentName, long waitTimeMs)
      throws ShouldNotConsumeException {
    String segmentName = llcSegmentName.getSegmentName();
    checkSegmentStatus(segmentName);
    LOGGER.warn("Failed to acquire consumer semaphore for segment: {} in: {}ms. Retrying.", segmentName, waitTimeMs);
    _serverMetrics.setValueOfPartitionGauge(_realtimeTableDataManager.getTableName(),
        llcSegmentName.getPartitionGroupId(), ServerGauge.CONSUMER_LOCK_WAIT_TIME_MS, waitTimeMs);
  }

  @VisibleForTesting
  long getPermitWaitIntervalMs() {
    return WAIT_INTERVAL_MS;
  }

  /// Called under _readinessMonitor so concurrent arrivals and exits cannot publish gauge values out of order.
  private void updateReadinessWaiters(int partitionGroupId, int delta) {
    _readinessWaiters += delta;
    long waiters = _readinessWaiters;
    if (waiters == 0) {
      // Remove the idle gauge before this partition or table is discarded. A later waiter recreates it.
      _serverMetrics.removePartitionGauge(_realtimeTableDataManager.getTableName(), partitionGroupId,
          ServerGauge.CONSUMERS_WAITING_FOR_READINESS);
    } else {
      _serverMetrics.setOrUpdatePartitionGauge(_realtimeTableDataManager.getTableName(), partitionGroupId,
          ServerGauge.CONSUMERS_WAITING_FOR_READINESS, () -> waiters);
    }
  }

  public void release() {
    _semaphore.release();
    synchronized (_readinessMonitor) {
      _releaseVersion++;
      _readinessMonitor.notifyAll();
    }
  }

  /// Releases the semaphore while the segment is still mutable, recording the offset it stopped at (exclusive).
  public void releaseUnsealed(String segmentName, StreamPartitionMsgOffset stoppedAtOffset) {
    _unsealedRelease.set(new UnsealedRelease(segmentName, stoppedAtOffset));
    release();
  }

  /// Clears the unsealed release recorded by the given segment, once that segment is offloaded.
  public void clearUnsealedRelease(String segmentName) {
    _unsealedRelease.updateAndGet(
        release -> release != null && release.segmentName().equals(segmentName) ? null : release);
  }

  /// Takes the permit back without waiting, for a segment that released it before it was sealed and has to consume
  /// again, e.g. to catch up after a failed commit. Once the permit is held, clears the segment's unsealed release:
  /// the segment no longer stops at the recorded offset, and its next release records a new one.
  /// @return true if the caller now owns the permit and must release it, or false if another consumer holds it
  public boolean tryReacquireUnsealed(String segmentName) {
    if (!_semaphore.tryAcquire()) {
      return false;
    }
    clearUnsealedRelease(segmentName);
    return true;
  }

  @Nullable
  public UnsealedRelease getUnsealedRelease() {
    return _unsealedRelease.get();
  }

  @VisibleForTesting
  Semaphore getSemaphore() {
    return _semaphore;
  }

  public void register(LLCSegmentName llcSegmentName) {
    if (!_requirePreviousSegmentRegistration) {
      return;
    }
    _lock.lock();
    try {
      int sequenceNumber = llcSegmentName.getSequenceNumber();

      LOGGER.info(
          "Registering segment: {} with sequence number: {}. maxSequenceNumberRegistered: {}, "
              + "firstTransitionProcessed: {}, Difference in sequence more than one: {}",
          llcSegmentName.getSegmentName(), sequenceNumber, _maxSequenceNumberRegistered,
          _firstTransitionProcessed.get(), ((sequenceNumber - _maxSequenceNumberRegistered) > 1));

      if (sequenceNumber > _maxSequenceNumberRegistered) {
        _maxSequenceNumberRegistered = sequenceNumber;
        // notify all helix threads waiting for their offline -> consuming segment's prev segment to be loaded
        _condition.signalAll();
      }
    } finally {
      _lock.unlock();
    }
  }

  /// Waits for the previous segment to be registered to the server. Used only when history readiness is not required.
  ///
  /// TODO: Legacy registration ordering can miss earlier segments in the following corner case:
  ///   - Seg 100 (OFFLINE -> CONSUMING pending)
  ///   - Seg 101 (OFFLINE -> CONSUMING returned because of status change)
  ///   - Seg 101 (CONSUMING -> ONLINE processed)
  ///   - Seg 102 (OFFLINE -> CONSUMING started consuming while 100 is not registered)
  ///   It should be extremely rare because there has to be multiple CONSUMING state transitions pending, which means
  ///   state transition for Seg 100 has been delayed for at least the consumption time of Seg 101. Since we are not
  ///   blocking the state transition of OFFLINE -> CONSUMING, the chance of this happening is very low.
  private void waitForPreviousSegment(LLCSegmentName currentSegment)
      throws InterruptedException, ShouldNotConsumeException {
    if (!_firstTransitionProcessed.get() || _useIdealStateToCalculatePreviousSegment) {
      // Perform a quick check before fetching ideal state to reduce overhead for happy path.
      if (_maxSequenceNumberRegistered < currentSegment.getSequenceNumber() - 1) {
        int previousSegmentSequenceNumber = getPreviousSegmentSequenceNumberFromIdealState(currentSegment);
        waitForPreviousSegment(currentSegment, previousSegmentSequenceNumber);
      }
      _firstTransitionProcessed.set(true);
    } else {
      waitForPreviousSegment(currentSegment, currentSegment.getSequenceNumber() - 1);
    }
  }

  /// Waits for the previous segment with the given sequence number to be registered to the server.
  @VisibleForTesting
  void waitForPreviousSegment(LLCSegmentName currentSegment, int previousSegmentSequenceNumber)
      throws InterruptedException, ShouldNotConsumeException {
    if (previousSegmentSequenceNumber <= _maxSequenceNumberRegistered) {
      return;
    }
    long startTimeMs = System.currentTimeMillis();
    _lock.lock();
    try {
      while (previousSegmentSequenceNumber > _maxSequenceNumberRegistered) {
        // it means the previous segment is not loaded in the server. Wait until it's loaded.
        if (!_condition.await(WAIT_INTERVAL_MS, TimeUnit.MILLISECONDS)) {
          String segmentName = currentSegment.getSegmentName();
          checkSegmentStatus(segmentName);
          LOGGER.warn("Waited on previous segment with sequence number: {} for: {}ms. "
                  + "Refreshing the previous segment sequence number for current segment: {}",
              previousSegmentSequenceNumber, System.currentTimeMillis() - startTimeMs, segmentName);
          previousSegmentSequenceNumber = getPreviousSegmentSequenceNumberFromIdealState(currentSegment);
        }
      }
    } finally {
      _lock.unlock();
    }
  }

  @VisibleForTesting
  int getPreviousSegmentSequenceNumberFromIdealState(LLCSegmentName currentSegment) {
    long startTimeMs = System.currentTimeMillis();
    // Track the highest sequence number of any segment created before the current segment. If there is none, return -1
    // so that it can always pass the check.
    int maxSequenceNumberBelowCurrentSegment = -1;
    String instanceId = _realtimeTableDataManager.getServerInstance();
    int partitionId = currentSegment.getPartitionGroupId();
    int currentSequenceNumber = currentSegment.getSequenceNumber();

    for (Map.Entry<String, Map<String, String>> entry : getSegmentAssignment().entrySet()) {
      String state = entry.getValue().get(instanceId);
      if (!SegmentStateModel.ONLINE.equals(state)) {
        // if server is looking for previous segment to current transition's segment, it means the previous segment
        // has to be online in the instance. If all previous segments are not online, we just allow the current helix
        // transition to go ahead.
        continue;
      }

      LLCSegmentName llcSegmentName = LLCSegmentName.of(entry.getKey());
      if (llcSegmentName == null) {
        // ignore uploaded segments
        continue;
      }

      if (llcSegmentName.getPartitionGroupId() != partitionId) {
        // ignore segments of different partitions.
        continue;
      }

      int sequenceNumber = llcSegmentName.getSequenceNumber();
      if (sequenceNumber > maxSequenceNumberBelowCurrentSegment && sequenceNumber < currentSequenceNumber) {
        maxSequenceNumberBelowCurrentSegment = sequenceNumber;
      }
    }

    long timeSpentMs = System.currentTimeMillis() - startTimeMs;
    LOGGER.info("Fetched previous segment sequence number: {} to current segment: {} in: {}ms.",
        maxSequenceNumberBelowCurrentSegment, currentSegment.getSegmentName(), timeSpentMs);
    _serverMetrics.addTimedTableValue(_realtimeTableDataManager.getTableName(),
        ServerTimer.PREV_SEGMENT_FETCH_IDEAL_STATE_TIME_MS, timeSpentMs, TimeUnit.MILLISECONDS);

    return maxSequenceNumberBelowCurrentSegment;
  }

  @VisibleForTesting
  Map<String, Map<String, String>> getSegmentAssignment() {
    String realtimeTableName = _realtimeTableDataManager.getTableName();
    IdealState idealState =
        HelixHelper.getTableIdealState(_realtimeTableDataManager.getHelixManager(), realtimeTableName);
    Preconditions.checkState(idealState != null, "Failed to find ideal state for table: %s", realtimeTableName);
    return idealState.getRecord().getMapFields();
  }

  @VisibleForTesting
  Lock getLock() {
    return _lock;
  }

  @VisibleForTesting
  AtomicBoolean getFirstTransitionProcessed() {
    return _firstTransitionProcessed;
  }

  @VisibleForTesting
  int getMaxSequenceNumberRegistered() {
    return _maxSequenceNumberRegistered;
  }

  @VisibleForTesting
  void checkSegmentStatus(String segmentName)
      throws ShouldNotConsumeException {
    SegmentZKMetadata segmentZKMetadata = _realtimeTableDataManager.fetchZKMetadataNullable(segmentName);
    if (segmentZKMetadata == null) {
      throw new ShouldNotConsumeException("Segment: " + segmentName + " is deleted");
    }
    if (segmentZKMetadata.getStatus().isCompleted()) {
      throw new ShouldNotConsumeException(
          "Segment: " + segmentName + " is already completed with status: " + segmentZKMetadata.getStatus());
    }
  }

  /// This exception is thrown when attempting to acquire the consumer semaphore for a segment that should not be
  /// consumed anymore:
  /// - Segment is in completed status (DONE/UPLOADED)
  /// - Segment is deleted
  ///
  /// We allow consumption when segment is COMMITTING (for pauseless consumption) because there is no guarantee that the
  /// segment will be committed soon. This way the slow server can still catch up.
  public static class ShouldNotConsumeException extends Exception {
    public ShouldNotConsumeException(String message) {
      super(message);
    }
  }
}
