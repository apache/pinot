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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Accounting;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;


/// Exercises post-cancel collection scheduling independently from the JVM and checks the ordinary hard limits.
public class PostKillReclaimerTest {
  private static final long HEAP = 1000;

  private static QueryMonitorConfig configuration(boolean enabled) {
    var config = new PinotConfiguration();
    config.setProperty(Accounting.Keys.OOM_PROTECTION_KILLING_QUERY, true);
    config.setProperty(Accounting.Keys.ALARMING_LEVEL_HEAP_USAGE_RATIO, 0.5);
    config.setProperty(Accounting.Keys.CRITICAL_LEVEL_HEAP_USAGE_RATIO, 0.7);
    config.setProperty(Accounting.Keys.PANIC_LEVEL_HEAP_USAGE_RATIO, 0.9);
    config.setProperty(QueryMonitorConfig.POST_KILL_RECLAIM_INTERVAL_MS, enabled ? 100L : 0L);
    config.setProperty(QueryMonitorConfig.POST_KILL_RECLAIM_MIN_ALLOCATED_BYTES, 100L);
    return new QueryMonitorConfig(config, HEAP);
  }

  private static QueryExecutionContext context(String cid) {
    return new QueryExecutionContext(QueryExecutionContext.QueryType.SSE, 1L, cid, "default", 0, Long.MAX_VALUE,
        Long.MAX_VALUE, "broker", "server", "");
  }

  private static QueryResourceAggregator aggregator(LongSupplier heap, PostKillReclaimer reclaimer) {
    return new QueryResourceAggregator("server", InstanceType.SERVER, false, true,
        new AtomicReference<>(configuration(true)), heap, reclaimer);
  }

  private static void cycle(QueryResourceAggregator aggregator, List<ThreadResourceTrackerImpl> trackers) {
    aggregator.preAggregate(trackers);
    trackers.forEach(aggregator::aggregate);
    aggregator.postAggregate();
    aggregator.cleanUpPostAggregation();
  }

  @Test
  public void testRetirementBudgetRateLimitAndHotDisable() {
    var clock = new AtomicLong();
    var tasks = new ArrayList<Runnable>();
    var calls = new AtomicInteger();
    var reclaimer = new PostKillReclaimer(clock::get, tasks::add, calls::incrementAndGet);
    QueryMonitorConfig config = configuration(true);
    reclaimer.onKill(config, "large", 100);
    try (var thread = QueryThreadContext.open(context("large"), ThreadAccountantUtils.getNoOpAccountant())) {
      var a = new ThreadResourceTrackerImpl();
      var b = new ThreadResourceTrackerImpl();
      a.setThreadContext(thread);
      b.setThreadContext(thread);
      a.clear();
      reclaimer.onSample(config, 750, List.of(a, b));
      assertEquals(tasks.size(), 0);
      b.clear();
      reclaimer.onSample(config, 750, List.of(a, b));
      assertEquals(tasks.size(), 1);
      assertEquals(calls.get(), 0);
    }
    clock.set(200_000_000);
    reclaimer.onKill(config, "in-flight", 200);
    reclaimer.onSample(config, 750, List.of());
    assertEquals(tasks.size(), 1);
    tasks.getFirst().run();
    clock.set(250_000_000);
    reclaimer.onKill(config, "second", 200);
    reclaimer.onSample(config, 750, List.of());
    assertEquals(tasks.size(), 2);
    tasks.getLast().run();
    clock.set(251_000_000);
    reclaimer.onKill(config, "cooldown", 300);
    reclaimer.onSample(config, 750, List.of());
    assertEquals(tasks.size(), 2);
    clock.set(900_000_000);
    reclaimer.onKill(config, "small", 99);
    reclaimer.onSample(config, 750, List.of());
    reclaimer.onKill(config, "under-watermark", 200);
    reclaimer.onSample(config, 500, List.of());
    reclaimer.onSample(config, 750, List.of());
    reclaimer.onKill(config, "disabled", 200);
    var disabled = new QueryMonitorConfig(config, Set.of(QueryMonitorConfig.POST_KILL_RECLAIM_INTERVAL_MS), Map.of());
    assertEquals(disabled.getPostKillReclaimIntervalMs(), 0L);
    reclaimer.onSample(disabled, 750, List.of());
    reclaimer.onSample(config, 750, List.of());
    assertEquals(tasks.size(), 2);
    assertEquals(calls.get(), 2);
  }

  @Test
  public void testPendingVictimUsesCurrentAllocationMinimum() {
    var tasks = new ArrayList<Runnable>();
    var reclaimer = new PostKillReclaimer(System::nanoTime, tasks::add, () -> { });
    QueryMonitorConfig config = configuration(true);
    reclaimer.onKill(config, "before-update", 150);
    String key = QueryMonitorConfig.POST_KILL_RECLAIM_MIN_ALLOCATED_BYTES;
    var raised = new QueryMonitorConfig(config, Set.of(key), Map.of(key, "200"));
    reclaimer.onSample(raised, 750, List.of());
    assertEquals(tasks.size(), 0);
    reclaimer.onSample(config, 750, List.of());
    assertEquals(tasks.size(), 0);

    reclaimer.onKill(raised, "at-minimum", 200);
    reclaimer.onSample(raised, 750, List.of());
    assertEquals(tasks.size(), 1);
  }

  @Test
  public void testUnrecoveredPressureKillsNeighborsAndDispatchFailureCannotStopGuard() {
    var tasks = new AtomicInteger();
    var reclaimer = new PostKillReclaimer(System::nanoTime, task -> {
      tasks.incrementAndGet();
      throw new OutOfMemoryError("synthetic thread creation failure");
    }, () -> { });
    var agg = aggregator(() -> 950L, reclaimer);
    var tracker = new ThreadResourceTrackerImpl();
    for (String cid : List.of("large", "neighbor")) {
      var execution = context(cid);
      try (var thread = QueryThreadContext.open(execution, ThreadAccountantUtils.getNoOpAccountant())) {
        tracker.setThreadContext(thread);
        agg.updateUntrackedResourceUsage(cid, 0, 150);
        cycle(agg, List.of(tracker));
        assertNotNull(execution.getTerminateException());
        tracker.clear();
      }
    }
    assertEquals(tasks.get(), 1);
    assertFalse(agg.isPauseActive());
  }

  @Test
  public void testPostCriticalCancellationAndFreshSamples() {
    var used = new AtomicLong(800);
    var tasks = new ArrayList<Runnable>();
    var reclaimer = new PostKillReclaimer(System::nanoTime, tasks::add, () -> used.set(450));
    var agg = aggregator(used::get, reclaimer);
    var tracker = new ThreadResourceTrackerImpl();
    var victim = context("large");
    try (var thread = QueryThreadContext.open(victim, ThreadAccountantUtils.getNoOpAccountant())) {
      tracker.setThreadContext(thread);
      agg.updateUntrackedResourceUsage("large", 0, 200);
      cycle(agg, List.of(tracker));
      assertNotNull(victim.getTerminateException());
      cycle(agg, List.of(tracker));
      assertEquals(tasks.size(), 0);
      tracker.clear();
    }
    var neighbor = context("neighbor");
    try (var thread = QueryThreadContext.open(neighbor, ThreadAccountantUtils.getNoOpAccountant())) {
      tracker.setThreadContext(thread);
      agg.updateUntrackedResourceUsage("neighbor", 0, 100);
      agg.preAggregate(List.of(tracker));
      assertEquals(tasks.size(), 1);
      tasks.getFirst().run();
      agg.aggregate(tracker);
      agg.postAggregate();
      assertNull(neighbor.getTerminateException());
      used.set(800);
      cycle(agg, List.of(tracker));
      assertNotNull(neighbor.getTerminateException());
    }
  }

  @Test
  public void testPanicResampleStillEnforcesCriticalInSamePass() {
    AtomicInteger sample = new AtomicInteger();
    var agg = aggregator(() -> sample.getAndIncrement() == 0 ? 950L : 800L,
        new PostKillReclaimer(System::nanoTime, task -> { }, () -> { }));
    var victim = context("expensive");
    var tracker = new ThreadResourceTrackerImpl();
    try (var thread = QueryThreadContext.open(victim, ThreadAccountantUtils.getNoOpAccountant())) {
      tracker.setThreadContext(thread);
      agg.updateUntrackedResourceUsage("expensive", 0, 500);
      cycle(agg, List.of(tracker));
      assertNotNull(victim.getTerminateException());
      assertEquals(agg.getTriggeringLevel(), QueryResourceAggregator.TriggeringLevel.HeapMemoryCritical);
    }
  }
}
