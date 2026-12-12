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
package org.apache.pinot.core.accounting;

import com.google.common.annotations.VisibleForTesting;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Issues at most one outstanding GC hint after an accounting cancellation leaves the thread registry.
/// The watcher owns victim selection and timestamps. Only the independent GC worker clears the running flag.
final class PostKillReclaimer {
  private static final Logger LOGGER = LoggerFactory.getLogger(PostKillReclaimer.class);
  private final LongSupplier _clock;
  private final Consumer<Runnable> _submit;
  private final Runnable _collect;
  private volatile boolean _running;
  private boolean _requested;
  private long _lastRequestNs;
  @Nullable
  private String _victim;
  private long _victimBytes;

  PostKillReclaimer() {
    this(System::nanoTime, task -> Thread.ofPlatform().daemon(true).inheritInheritableThreadLocals(false)
        .name("PinotPostKillReclaimer").start(task), System::gc);
  }

  @VisibleForTesting
  PostKillReclaimer(LongSupplier clock, Consumer<Runnable> submit, Runnable collect) {
    _clock = clock;
    _submit = submit;
    _collect = collect;
  }

  void onKill(QueryMonitorConfig config, String cid, long bytes) {
    if (config.getPostKillReclaimIntervalMs() > 0 && bytes >= config.getPostKillReclaimMinAllocatedBytes()
        && bytes > _victimBytes) {
      _victim = cid;
      _victimBytes = bytes;
    }
  }

  void onSample(QueryMonitorConfig config, long used, Iterable<ThreadResourceTrackerImpl> trackers) {
    if (_victim == null) {
      return;
    }
    if (!config.isOomKillQueryEnabled() || config.getPostKillReclaimIntervalMs() <= 0
        || _victimBytes < config.getPostKillReclaimMinAllocatedBytes() || used <= config.getAlarmingLevel()) {
      clear();
      return;
    }
    for (var tracker : trackers) {
      QueryThreadContext thread = tracker.getThreadContext();
      if (thread != null && _victim.equals(thread.getExecutionContext().getCid())) {
        return;
      }
    }
    String retired = _victim;
    long bytes = _victimBytes;
    clear();
    long now = _clock.getAsLong();
    if (_running || (_requested
        && now - _lastRequestNs < TimeUnit.MILLISECONDS.toNanos(config.getPostKillReclaimIntervalMs()))) {
      return;
    }
    _requested = true;
    _lastRequestNs = now;
    _running = true;
    try {
      _submit.accept(() -> {
        try {
          LOGGER.info("Requesting heap reclamation after query {} cleared accounting; sampled allocation: {} bytes",
              retired, bytes);
          _collect.run();
        } finally {
          _running = false;
        }
      });
    } catch (RuntimeException | OutOfMemoryError unableToStart) {
      // Thread creation can fail under pressure. Keep the original watcher alive to execute its hard guard.
      _running = false;
      LOGGER.warn("Unable to start post-kill heap reclamation", unableToStart);
    }
  }

  private void clear() {
    _victim = null;
    _victimBytes = 0;
  }
}
