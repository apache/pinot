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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.StreamMetadataProvider;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;


public class IngestionDelayTrackerTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
  private static final int METRICS_CLEANUP_TICK_INTERVAL_MS = 100;
  private static final int METRICS_TRACKING_TICK_INTERVAL_MS = 100;

  private final ServerMetrics _serverMetrics = mock(ServerMetrics.class);
  private static final RealtimeTableDataManager REALTIME_TABLE_DATA_MANAGER = mock(RealtimeTableDataManager.class);

  @BeforeMethod
  public void setUp() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
            .setTimeColumnName("ts")
            .setNullHandlingEnabled(true)
            .setStreamConfigs(getStreamConfigs())
            .build();
    when(REALTIME_TABLE_DATA_MANAGER.getCachedTableConfigAndSchema()).thenReturn(Pair.of(tableConfig, null));
  }

  private static Map<String, String> getStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "test");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");
    streamConfigs.put("stream.kafka.consumer.factory.class.name",
        "org.apache.pinot.core.realtime.impl.fakestream.FakeStreamConsumerFactory");
    return streamConfigs;
  }

  private static class MockIngestionDelayTracker extends IngestionDelayTracker {
    private volatile Map<Integer, Map<String, List<Long>>> _partitionToMetricToValues;
    private ScheduledExecutorService _scheduledExecutorService;

    public MockIngestionDelayTracker(ServerMetrics serverMetrics, String tableNameWithType,
        RealtimeTableDataManager realtimeTableDataManager, boolean periodicOffsetLagTrackingEnabled)
        throws RuntimeException {
      this(serverMetrics, tableNameWithType, realtimeTableDataManager, 5, 5, () -> true,
              periodicOffsetLagTrackingEnabled);
    }

    public MockIngestionDelayTracker(ServerMetrics serverMetrics, String tableNameWithType,
        RealtimeTableDataManager realtimeTableDataManager, int timerThreadTickIntervalMs, int metricTrackingIntervalMs,
        BooleanSupplier isServerReadyToServeQueries, boolean periodicOffsetLagTrackingEnabled) {
      super(serverMetrics, tableNameWithType, realtimeTableDataManager, timerThreadTickIntervalMs,
          metricTrackingIntervalMs, isServerReadyToServeQueries, periodicOffsetLagTrackingEnabled);
    }

    @Override
    public void createMetrics(int partitionId) {
      synchronized (this) {
        if (_partitionToMetricToValues == null) {
          _partitionToMetricToValues = new ConcurrentHashMap<>();
          _scheduledExecutorService = Executors.newScheduledThreadPool(2);
        }
      }
      Map<String, List<Long>> metricToValues = new HashMap<>();
      _partitionToMetricToValues.put(partitionId, metricToValues);
      if (_streamConfigIndexToStreamMetadataProvider.get(0).supportsOffsetLag()
              && _periodicOffsetLagTrackingEnabled) {
        metricToValues.put(ServerGauge.REALTIME_INGESTION_OFFSET_LAG.getGaugeName(), new ArrayList<>());
        metricToValues.put(ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET.getGaugeName(), new ArrayList<>());
        metricToValues.put(ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET.getGaugeName(), new ArrayList<>());
      }
      metricToValues.put(ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName(), new ArrayList<>());
      metricToValues.put(ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS.getGaugeName(), new ArrayList<>());

      _scheduledExecutorService.scheduleWithFixedDelay(() -> _partitionToMetricToValues.compute(partitionId, (k, v) -> {
        Map<String, List<Long>> metricToValuesForPartition = _partitionToMetricToValues.get(partitionId);
        if (_streamConfigIndexToStreamMetadataProvider.get(0).supportsOffsetLag()
                && _periodicOffsetLagTrackingEnabled) {
          metricToValuesForPartition.get(ServerGauge.REALTIME_INGESTION_OFFSET_LAG.getGaugeName())
              .add(getPartitionIngestionOffsetLag(partitionId));
          metricToValuesForPartition.get(ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET.getGaugeName())
              .add(getPartitionIngestionConsumingOffset(partitionId));
          metricToValuesForPartition.get(ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET.getGaugeName())
              .add(getLatestPartitionOffset(partitionId));
        }
        Long ingestionDelayMs = getPartitionIngestionDelayMs(partitionId);
        metricToValuesForPartition.get(ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName())
            .add(ingestionDelayMs != null ? ingestionDelayMs : 0L);
        metricToValuesForPartition.get(ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS.getGaugeName())
            .add(getPartitionIngestionReportingStatus(partitionId));
        return metricToValuesForPartition;
      }), 0, 10, TimeUnit.MILLISECONDS);
    }

    void updatePartitionIdToLatestOffset(Map<Integer, StreamPartitionMsgOffset> partitionIdToLatestOffset) {
      _partitionIdToLatestOffset = partitionIdToLatestOffset;
    }

    @Override
    public void shutdown() {
      if (_scheduledExecutorService != null) {
        _scheduledExecutorService.shutdown();
      }
      super.shutdown();
    }
  }

  private IngestionDelayTracker createTracker() {
    return new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER, true);
  }

  /// Shutdown must stop an in-flight upstream offset fetch before closing the provider it runs on: a stream consumer
  /// such as Kafka's throws ConcurrentModificationException when closed under a concurrent fetch.
  @Test
  public void testShutdownClosesProviderOnlyAfterInFlightFetchStops()
      throws Exception {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    IngestionDelayTracker tracker = new IngestionDelayTracker(serverMetrics, REALTIME_TABLE_NAME,
        REALTIME_TABLE_DATA_MANAGER, 60_000, 5, () -> true);
    AtomicBoolean inFetch = new AtomicBoolean();
    AtomicBoolean closedDuringFetch = new AtomicBoolean();
    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch neverReleased = new CountDownLatch(1);
    StreamMetadataProvider provider = mock(StreamMetadataProvider.class);
    when(provider.supportsOffsetLag()).thenReturn(true);
    when(provider.fetchLatestStreamOffset(anySet(), anyLong())).thenAnswer(invocation -> {
      inFetch.set(true);
      fetchStarted.countDown();
      try {
        // Blocks until the tracking task is interrupted, like a consumer waiting on the broker
        neverReleased.await();
      } finally {
        inFetch.set(false);
      }
      return Map.of();
    });
    doAnswer(invocation -> {
      closedDuringFetch.set(inFetch.get());
      return null;
    }).when(provider).close();
    tracker._streamConfigIndexToStreamMetadataProvider.put(0, provider);
    tracker._partitionsHostedByThisServer.put(0, true);

    assertTrue(fetchStarted.await(10, TimeUnit.SECONDS), "The tracking task should start a fetch");
    tracker.shutdown();
    verify(provider).close();
    assertFalse(closedDuringFetch.get(), "The provider was closed while a fetch was still running on it");
    // The fetch that shutdown interrupts is not counted as a fetch error, which would trip alerts on table deletes
    verify(serverMetrics, never()).addMeteredTableValue(any(),
        eq(ServerMeter.INGESTION_DELAY_LATEST_OFFSET_FETCH_ERRORS), anyLong());
  }

  /// Removing a partition's metrics asks its provider whether it registered the offset gauges, so the provider must
  /// still be known then: closing it first leaves the offset lag, upstream offset and consuming offset gauges behind.
  @Test
  public void testShutdownRemovesOffsetGaugesOfTrackedPartitions()
      throws Exception {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    IngestionDelayTracker tracker = new IngestionDelayTracker(serverMetrics, REALTIME_TABLE_NAME,
        REALTIME_TABLE_DATA_MANAGER, 60_000, 5, () -> true);
    StreamMetadataProvider provider = mock(StreamMetadataProvider.class);
    when(provider.supportsOffsetLag()).thenReturn(true);
    when(provider.fetchLatestStreamOffset(anySet(), anyLong())).thenReturn(Map.of());
    tracker._streamConfigIndexToStreamMetadataProvider.put(0, provider);
    tracker._partitionsHostedByThisServer.put(0, true);
    // A consuming segment reports its progress, which puts the partition in the tracker's ingestion info
    String segment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, 123).getSegmentName();
    tracker.updateMetrics(segment, 0, Long.MIN_VALUE, Long.MIN_VALUE, new LongMsgOffset(50));
    // The tracking task registers the gauges of a hosted partition on its first tick
    verify(serverMetrics, timeout(10_000)).setOrUpdatePartitionGauge(any(), eq(0),
        eq(ServerGauge.REALTIME_INGESTION_OFFSET_LAG), any());

    tracker.shutdown();

    verify(serverMetrics).removePartitionGauge(any(), eq(0), eq(ServerGauge.REALTIME_INGESTION_OFFSET_LAG));
    verify(serverMetrics).removePartitionGauge(any(), eq(0), eq(ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET));
    verify(serverMetrics).removePartitionGauge(any(), eq(0), eq(ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET));
    verify(serverMetrics).removePartitionGauge(any(), eq(0), eq(ServerGauge.REALTIME_INGESTION_DELAY_MS));
    verify(provider).close();
  }

  /// When the caller is interrupted, or the wait for the tracking task runs out, the task can still be inside a fetch.
  /// The provider is then closed once that fetch returns, not under it, and not left open for good.
  @Test
  public void testInterruptedShutdownClosesProviderAfterTheFetchReturns()
      throws Exception {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    IngestionDelayTracker tracker = new IngestionDelayTracker(serverMetrics, REALTIME_TABLE_NAME,
        REALTIME_TABLE_DATA_MANAGER, 60_000, 5, () -> true);
    AtomicBoolean inFetch = new AtomicBoolean();
    AtomicBoolean closedDuringFetch = new AtomicBoolean();
    CountDownLatch fetchStarted = new CountDownLatch(1);
    CountDownLatch releaseFetch = new CountDownLatch(1);
    StreamMetadataProvider provider = mock(StreamMetadataProvider.class);
    when(provider.supportsOffsetLag()).thenReturn(true);
    when(provider.fetchLatestStreamOffset(anySet(), anyLong())).thenAnswer(invocation -> {
      inFetch.set(true);
      fetchStarted.countDown();
      try {
        // A fetch stuck in a blocking call: it ignores the interrupt and returns only when released
        while (true) {
          try {
            releaseFetch.await();
            break;
          } catch (InterruptedException e) {
            // keep waiting
          }
        }
      } finally {
        inFetch.set(false);
      }
      return Map.of();
    });
    doAnswer(invocation -> {
      closedDuringFetch.set(inFetch.get());
      return null;
    }).when(provider).close();
    tracker._streamConfigIndexToStreamMetadataProvider.put(0, provider);
    tracker._partitionsHostedByThisServer.put(0, true);
    assertTrue(fetchStarted.await(10, TimeUnit.SECONDS), "The tracking task should start a fetch");

    // The caller is interrupted, so its bounded wait for the tracking task ends at once
    Thread.currentThread().interrupt();
    try {
      tracker.shutdown();
      assertTrue(Thread.currentThread().isInterrupted(), "Shutdown must keep the caller's interrupt");
      // A repeated call finds the cleanup already queued behind the fetch, and must not run it on this thread
      tracker.shutdown();
    } finally {
      Thread.interrupted();
    }
    verify(provider, never()).close();

    releaseFetch.countDown();
    verify(provider, timeout(10_000)).close();
    assertFalse(closedDuringFetch.get(), "The provider was closed while a fetch was still running on it");
  }

  /// The tracking task also registers gauges for a partition the server hosts whose consumer has not reported
  /// anything, for example one whose consuming segment is in ERROR. Shutdown removes those too: nothing else does once
  /// the table is gone, and the offset lag gauge would go on reporting the whole upstream offset as lag.
  @Test
  public void testShutdownRemovesGaugesOfPartitionsWithoutIngestionInfo()
      throws Exception {
    ServerMetrics serverMetrics = mock(ServerMetrics.class);
    IngestionDelayTracker tracker = new IngestionDelayTracker(serverMetrics, REALTIME_TABLE_NAME,
        REALTIME_TABLE_DATA_MANAGER, 60_000, 5, () -> true);
    StreamMetadataProvider provider = mock(StreamMetadataProvider.class);
    when(provider.supportsOffsetLag()).thenReturn(true);
    when(provider.fetchLatestStreamOffset(anySet(), anyLong())).thenReturn(Map.of());
    tracker._streamConfigIndexToStreamMetadataProvider.put(0, provider);
    tracker._partitionsHostedByThisServer.put(0, true);
    // The tracking task registers this gauge last
    verify(serverMetrics, timeout(10_000)).setOrUpdatePartitionGauge(any(), eq(0),
        eq(ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS), any());

    tracker.shutdown();

    for (ServerGauge gauge : List.of(ServerGauge.REALTIME_INGESTION_OFFSET_LAG,
        ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET, ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET,
        ServerGauge.REALTIME_INGESTION_DELAY_MS, ServerGauge.END_TO_END_REALTIME_INGESTION_DELAY_MS,
        ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS)) {
      verify(serverMetrics).removePartitionGauge(any(), eq(0), eq(gauge));
    }
    verify(provider).close();
  }

  /// A provider that fails to close with a runtime exception must not make shutdown throw, which would skip stopping
  /// the table's consumers in the caller, and must not keep the table's other providers from being closed.
  @Test
  public void testShutdownSurvivesProviderCloseFailure()
      throws Exception {
    IngestionDelayTracker tracker = createTracker();
    StreamMetadataProvider provider = mock(StreamMetadataProvider.class);
    StreamMetadataProvider otherProvider = mock(StreamMetadataProvider.class);
    doThrow(new IllegalStateException("KafkaConsumer is not safe for multi-threaded access")).when(provider).close();
    doThrow(new IllegalStateException("KafkaConsumer is not safe for multi-threaded access")).when(otherProvider)
        .close();
    tracker._streamConfigIndexToStreamMetadataProvider.put(0, provider);
    tracker._streamConfigIndexToStreamMetadataProvider.put(1, otherProvider);
    tracker.shutdown();
    // Whichever provider is closed first fails, and the other one is still closed
    verify(provider).close();
    verify(otherProvider).close();
  }

  @Test
  public void testTrackerConstructors() {
    // Test regular constructor
    IngestionDelayTracker ingestionDelayTracker =
        new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER, true);

    Clock clock = Clock.systemUTC();
    ingestionDelayTracker.setClock(clock);

    // Untracked partitions should return null (metric not emitted)
    assertNull(ingestionDelayTracker.getPartitionIngestionDelayMs(0));
    assertNull(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(0));
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(0), Long.MIN_VALUE);
    assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(0), 0);
    ingestionDelayTracker.shutdown();
    // Test constructor with timer arguments
    ingestionDelayTracker =
        new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER,
            METRICS_CLEANUP_TICK_INTERVAL_MS, METRICS_TRACKING_TICK_INTERVAL_MS, () -> true, true);
    // Untracked partitions should return null (metric not emitted)
    assertNull(ingestionDelayTracker.getPartitionIngestionDelayMs(0));
    assertNull(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(0));
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(0), Long.MIN_VALUE);
    assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(0), 0);
    // Test bad timer args to the constructor
    try {
      new IngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER, 0, 0, () -> true);
      fail("Must have asserted due to invalid arguments"); // Constructor must assert
    } catch (Exception e) {
      if ((e instanceof NullPointerException) || !(e instanceof RuntimeException)) {
        fail(String.format("Unexpected exception: %s:%s", e.getClass(), e.getMessage()));
      }
    }
  }

  @Test
  public void testRecordIngestionDelayWithNoAging() {
    final long maxTestDelay = 100;
    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final int partition1 = 1;
    final String segment1 = new LLCSegmentName(RAW_TABLE_NAME, partition1, 0, 234).getSegmentName();

    IngestionDelayTracker ingestionDelayTracker = createTracker();
    // Use fixed clock so samples dont age
    Instant now = Instant.now();
    ZoneId zoneId = ZoneId.systemDefault();
    Clock clock = Clock.fixed(now, zoneId);
    ingestionDelayTracker.setClock(clock);

    // Before any updates, hasData should be 0
    assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(partition0), 0);

    // Test we follow a single partition up and down
    for (long ingestionTimeMs = 0; ingestionTimeMs <= maxTestDelay; ingestionTimeMs++) {
      long firstStreamIngestionTimeMs = ingestionTimeMs + 1;
      ingestionDelayTracker.updateMetrics(segment0, partition0, ingestionTimeMs, firstStreamIngestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0),
          clock.millis() - ingestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition0),
          clock.millis() - firstStreamIngestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition0), ingestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(partition0), 1);
    }

    // Test tracking down a measure for a given partition
    for (long ingestionTimeMs = maxTestDelay; ingestionTimeMs >= 0; ingestionTimeMs--) {
      long firstStreamIngestionTimeMs = ingestionTimeMs + 1;
      ingestionDelayTracker.updateMetrics(segment0, partition0, ingestionTimeMs, firstStreamIngestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0),
          clock.millis() - ingestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition0),
          clock.millis() - (ingestionTimeMs + 1));
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition0), ingestionTimeMs);
    }

    // Make the current partition maximum
    ingestionDelayTracker.updateMetrics(segment0, partition0, maxTestDelay, maxTestDelay, null);

    // Bring up partition1 delay up and verify values
    for (long ingestionTimeMs = 0; ingestionTimeMs <= 2 * maxTestDelay; ingestionTimeMs++) {
      long firstStreamIngestionTimeMs = ingestionTimeMs + 1;
      ingestionDelayTracker.updateMetrics(segment1, partition1, ingestionTimeMs, firstStreamIngestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition1),
          clock.millis() - ingestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition1),
          clock.millis() - firstStreamIngestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition1), ingestionTimeMs);
    }

    // Bring down values of partition1 and verify values
    for (long ingestionTimeMs = 2 * maxTestDelay; ingestionTimeMs >= 0; ingestionTimeMs--) {
      long firstStreamIngestionTimeMs = ingestionTimeMs + 1;
      ingestionDelayTracker.updateMetrics(segment1, partition1, ingestionTimeMs, firstStreamIngestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition1),
          clock.millis() - ingestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition1),
          clock.millis() - firstStreamIngestionTimeMs);
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition1), ingestionTimeMs);
    }

    ingestionDelayTracker.shutdown();
    assertTrue(true);
  }

  @Test
  public void testRecordIngestionDelayWithAging() {
    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final long partition0Delay0 = 1000;
    final long partition0Delay1 = 10; // record lower delay to make sure max gets reduced
    final long partition0Offset0Ms = 300;
    final long partition0Offset1Ms = 1000;
    final int partition1 = 1;
    final String segment1 = new LLCSegmentName(RAW_TABLE_NAME, partition1, 0, 234).getSegmentName();
    final long partition1Delay0 = 11;
    final long partition1Offset0Ms = 150;

    IngestionDelayTracker ingestionDelayTracker = createTracker();

    // With samples for a single partition, test that sample is aged as expected
    Instant now = Instant.now();
    ZoneId zoneId = ZoneId.systemDefault();
    Clock clock = Clock.fixed(now, zoneId);
    ingestionDelayTracker.setClock(clock);
    long ingestionTimeMs = clock.millis() - partition0Delay0;
    ingestionDelayTracker.updateMetrics(segment0, partition0, ingestionTimeMs, ingestionTimeMs, null);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0), partition0Delay0);
    assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition0), partition0Delay0);
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition0), ingestionTimeMs);

    // Advance clock and test aging
    Clock offsetClock = Clock.offset(clock, Duration.ofMillis(partition0Offset0Ms));
    ingestionDelayTracker.setClock(offsetClock);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0),
        (partition0Delay0 + partition0Offset0Ms));
    assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition0),
        (partition0Delay0 + partition0Offset0Ms));
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition0), ingestionTimeMs);

    ingestionTimeMs = offsetClock.millis() - partition0Delay1;
    ingestionDelayTracker.updateMetrics(segment0, partition0, ingestionTimeMs, ingestionTimeMs, null);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0), partition0Delay1);
    assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition0), partition0Delay1);
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition0), ingestionTimeMs);

    // Add some offset to the last sample and make sure we age that measure properly
    offsetClock = Clock.offset(offsetClock, Duration.ofMillis(partition0Offset1Ms));
    ingestionDelayTracker.setClock(offsetClock);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition0),
        (partition0Delay1 + partition0Offset1Ms));

    ingestionTimeMs = offsetClock.millis() - partition1Delay0;
    ingestionDelayTracker.updateMetrics(segment1, partition1, ingestionTimeMs, ingestionTimeMs, null);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition1), partition1Delay0);
    assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partition1), partition1Delay0);
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partition1), ingestionTimeMs);

    // Add some offset to the last sample and make sure we age that measure properly
    offsetClock = Clock.offset(offsetClock, Duration.ofMillis(partition1Offset0Ms));
    ingestionDelayTracker.setClock(offsetClock);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partition1),
        (partition1Delay0 + partition1Offset0Ms));

    ingestionDelayTracker.shutdown();
  }

  @Test
  public void testStopTrackingIngestionDelay() {
    final long maxTestDelay = 100;
    final int maxPartition = 100;

    IngestionDelayTracker ingestionDelayTracker = createTracker();
    // Use fixed clock so samples don't age
    Instant now = Instant.now();
    ZoneId zoneId = ZoneId.systemDefault();
    Clock clock = Clock.fixed(now, zoneId);
    ingestionDelayTracker.setClock(clock);

    // Record a number of partitions with delay equal to partition id
    for (int partitionId = 0; partitionId <= maxTestDelay; partitionId++) {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionId, 0, 123).getSegmentName();
      long ingestionTimeMs = clock.millis() - partitionId;
      ingestionDelayTracker.updateMetrics(segmentName, partitionId, ingestionTimeMs, ingestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partitionId), partitionId);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partitionId), partitionId);
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partitionId), ingestionTimeMs);
    }
    for (int partitionId = maxPartition; partitionId >= 0; partitionId--) {
      ingestionDelayTracker.stopTrackingPartition(partitionId);
    }
    for (int partitionId = 0; partitionId <= maxTestDelay; partitionId++) {
      // Untracked partitions must return null (metric not emitted)
      assertNull(ingestionDelayTracker.getPartitionIngestionDelayMs(partitionId));
      assertNull(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partitionId));
      assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(partitionId), Long.MIN_VALUE);
      assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(partitionId), 0);
    }
  }

  @Test
  public void testStopTrackingIngestionDelayWithSegment() {
    IngestionDelayTracker ingestionDelayTracker = createTracker();
    // Use fixed clock so samples don't age
    Instant now = Instant.now();
    ZoneId zoneId = ZoneId.systemDefault();
    Clock clock = Clock.fixed(now, zoneId);
    ingestionDelayTracker.setClock(clock);

    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, 123).getSegmentName();
    long ingestionTimeMs = clock.millis() - 10;
    ingestionDelayTracker.updateMetrics(segmentName, 0, ingestionTimeMs, ingestionTimeMs, null);
    assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(0), 10);
    assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(0), 10);
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(0), ingestionTimeMs);

    ingestionDelayTracker.stopTrackingPartition(segmentName);
    assertNull(ingestionDelayTracker.getPartitionIngestionDelayMs(0));
    assertNull(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(0));
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(0), Long.MIN_VALUE);

    // Should not update metrics for removed segment
    ingestionDelayTracker.updateMetrics(segmentName, 0, ingestionTimeMs, ingestionTimeMs, null);
    assertNull(ingestionDelayTracker.getPartitionIngestionDelayMs(0));
    assertNull(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(0));
    assertEquals(ingestionDelayTracker.getPartitionIngestionTimeMs(0), Long.MIN_VALUE);
  }

  @Test
  public void testShutdown() {
    final long maxTestDelay = 100;

    IngestionDelayTracker ingestionDelayTracker = createTracker();
    // Use fixed clock so samples don't age
    Instant now = Instant.now();
    ZoneId zoneId = ZoneId.systemDefault();
    Clock clock = Clock.fixed(now, zoneId);
    ingestionDelayTracker.setClock(clock);

    // Test Shutdown with partitions active
    for (int partitionId = 0; partitionId <= maxTestDelay; partitionId++) {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionId, 0, 123).getSegmentName();
      long ingestionTimeMs = clock.millis() - partitionId;
      ingestionDelayTracker.updateMetrics(segmentName, partitionId, ingestionTimeMs, ingestionTimeMs, null);
      assertEquals(ingestionDelayTracker.getPartitionIngestionDelayMs(partitionId), partitionId);
      assertEquals(ingestionDelayTracker.getPartitionEndToEndIngestionDelayMs(partitionId), partitionId);
    }
    ingestionDelayTracker.shutdown();

    // Test shutdown with no partitions
    ingestionDelayTracker = createTracker();
    ingestionDelayTracker.shutdown();
  }

  @Test
  public void testRecordIngestionDelayOffset() {
    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final int partition1 = 1;
    final String segment1 = new LLCSegmentName(RAW_TABLE_NAME, partition1, 0, 234).getSegmentName();

    IngestionDelayTracker ingestionDelayTracker = createTracker();
    Map<Integer, StreamPartitionMsgOffset> partitionMsgOffsetMap = new HashMap<>();
    ((MockIngestionDelayTracker) ingestionDelayTracker).updatePartitionIdToLatestOffset(partitionMsgOffsetMap);

    // Test tracking offset lag for a single partition
    StreamPartitionMsgOffset msgOffset0 = new LongMsgOffset(50);
    StreamPartitionMsgOffset latestOffset0 = new LongMsgOffset(150);
    partitionMsgOffsetMap.put(partition0, latestOffset0);
    ingestionDelayTracker.updateMetrics(segment0, partition0, Long.MIN_VALUE, Long.MIN_VALUE, msgOffset0);
    assertEquals(ingestionDelayTracker.getPartitionIngestionOffsetLag(partition0), 100);
    assertEquals(ingestionDelayTracker.getLatestPartitionOffset(partition0), 150);
    assertEquals(ingestionDelayTracker.getPartitionIngestionConsumingOffset(partition0), 50);
    // Consumer reported status (ingestionInfo != null), so hasData should be 1 even with invalid timestamps
    assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(partition0), 1);

    // Test tracking offset lag for another partition
    StreamPartitionMsgOffset msgOffset1 = new LongMsgOffset(50);
    StreamPartitionMsgOffset latestOffset1 = new LongMsgOffset(150);
    partitionMsgOffsetMap.put(partition1, latestOffset1);
    ingestionDelayTracker.updateMetrics(segment1, partition1, Long.MIN_VALUE, Long.MIN_VALUE, msgOffset1);
    assertEquals(ingestionDelayTracker.getPartitionIngestionOffsetLag(partition1), 100);
    assertEquals(ingestionDelayTracker.getLatestPartitionOffset(partition1), 150);
    assertEquals(ingestionDelayTracker.getPartitionIngestionConsumingOffset(partition1), 50);
    assertEquals(ingestionDelayTracker.getPartitionIngestionReportingStatus(partition1), 1);

    // Update offset lag for partition0
    msgOffset0 = new LongMsgOffset(150);
    latestOffset0 = new LongMsgOffset(200);
    partitionMsgOffsetMap.put(partition0, latestOffset0);
    ingestionDelayTracker.updateMetrics(segment0, partition0, Long.MIN_VALUE, Long.MIN_VALUE, msgOffset0);
    assertEquals(ingestionDelayTracker.getPartitionIngestionOffsetLag(partition0), 50);
    assertEquals(ingestionDelayTracker.getLatestPartitionOffset(partition0), 200);
    assertEquals(ingestionDelayTracker.getPartitionIngestionConsumingOffset(partition0), 150);

    ingestionDelayTracker.shutdown();
  }

  @Test
  public void testUpdateLatestStreamOffset() {
    IngestionDelayTracker ingestionDelayTracker = createTracker();
    Set<Integer> partitionsHosted = new HashSet<>();
    partitionsHosted.add(0);
    partitionsHosted.add(1);

    try {
      ingestionDelayTracker.updateLatestStreamOffset(partitionsHosted);
      assertEquals(ingestionDelayTracker._partitionIdToLatestOffset.size(), 2);
      assertEquals(((LongMsgOffset) (ingestionDelayTracker._partitionIdToLatestOffset.get(0))).getOffset(),
          Integer.MAX_VALUE);
      assertEquals(((LongMsgOffset) (ingestionDelayTracker._partitionIdToLatestOffset.get(1))).getOffset(),
          Integer.MAX_VALUE);
    } finally {
      ingestionDelayTracker.shutdown();
    }

    IngestionConfig ingestionConfig = new IngestionConfig();
    List<Map<String, String>> streamConfigMaps = new ArrayList<>();
    streamConfigMaps.add(getStreamConfigs());
    streamConfigMaps.add(getStreamConfigs());
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(streamConfigMaps);
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setTimeColumnName("ts")
        .setNullHandlingEnabled(true)
        .setIngestionConfig(ingestionConfig)
        .setStreamConfigs(getStreamConfigs())
        .build();
    // Configure a separate mock before starting the tracker, so scheduled tasks never race with restubbing.
    RealtimeTableDataManager realtimeTableDataManager = mock(RealtimeTableDataManager.class);
    when(realtimeTableDataManager.getCachedTableConfigAndSchema()).thenReturn(Pair.of(tableConfig, null));
    ingestionDelayTracker =
        new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, realtimeTableDataManager, true);
    try {
      partitionsHosted.add(IngestionConfigUtils.getPinotPartitionIdFromStreamPartitionId(0, 1));
      ingestionDelayTracker.updateLatestStreamOffset(partitionsHosted);
      assertEquals(ingestionDelayTracker._partitionIdToLatestOffset.size(), 3);
      assertEquals(((LongMsgOffset) (ingestionDelayTracker._partitionIdToLatestOffset.get(0))).getOffset(),
          Integer.MAX_VALUE);
      assertEquals(((LongMsgOffset) (ingestionDelayTracker._partitionIdToLatestOffset.get(1))).getOffset(),
          Integer.MAX_VALUE);
      assertEquals(((LongMsgOffset) (ingestionDelayTracker._partitionIdToLatestOffset.get(
          IngestionConfigUtils.getPinotPartitionIdFromStreamPartitionId(0, 1)))).getOffset(), Integer.MAX_VALUE);
    } finally {
      ingestionDelayTracker.shutdown();
    }
  }

  @Test
  public void testIngestionDelay() {
    MockIngestionDelayTracker ingestionDelayTracker =
        new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER,
            METRICS_CLEANUP_TICK_INTERVAL_MS, METRICS_TRACKING_TICK_INTERVAL_MS, () -> true, true);

    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final int partition1 = 1;

    ingestionDelayTracker._partitionsHostedByThisServer.put(partition0, true);
    ingestionDelayTracker._partitionsHostedByThisServer.put(partition1, true);
    ingestionDelayTracker.updateMetrics(segment0, partition0, System.currentTimeMillis(), System.currentTimeMillis(),
        new LongMsgOffset(50));

    ScheduledExecutorService scheduledExecutorService = Executors.newSingleThreadScheduledExecutor();
    Map<Integer, StreamPartitionMsgOffset> partitionIdVsLatestOffset = new HashMap<>();
    partitionIdVsLatestOffset.put(partition0, new LongMsgOffset(200));
    partitionIdVsLatestOffset.put(partition1, new LongMsgOffset(200));
    ingestionDelayTracker.updatePartitionIdToLatestOffset(partitionIdVsLatestOffset);

    scheduledExecutorService.scheduleWithFixedDelay(() -> {
      partitionIdVsLatestOffset.put(partition0,
          new LongMsgOffset(((LongMsgOffset) (partitionIdVsLatestOffset.get(partition0))).getOffset() + 50));
      partitionIdVsLatestOffset.put(partition1,
          new LongMsgOffset(((LongMsgOffset) (partitionIdVsLatestOffset.get(partition1))).getOffset() + 50));
    }, 0, 10, TimeUnit.MILLISECONDS);

    TestUtils.waitForCondition((aVoid) -> {
      try {
        verifyMetrics(ingestionDelayTracker._partitionToMetricToValues);
      } catch (Throwable t) {
        return false;
      }
      return true;
    }, 10, 2000, "Failed to verify the ingestion delay metrics.");
    scheduledExecutorService.shutdown();
    ingestionDelayTracker.shutdown();
  }

  @Test
  public void testIngestionDelayWithOffsetLagTrackingDisabled() {
    MockIngestionDelayTracker ingestionDelayTracker =
        new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER,
            METRICS_CLEANUP_TICK_INTERVAL_MS, METRICS_TRACKING_TICK_INTERVAL_MS, () -> true, false);

    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final int partition1 = 1;

    ingestionDelayTracker._partitionsHostedByThisServer.put(partition0, true);
    ingestionDelayTracker._partitionsHostedByThisServer.put(partition1, true);
    ingestionDelayTracker.updateMetrics(segment0, partition0, System.currentTimeMillis(), System.currentTimeMillis(),
        new LongMsgOffset(50));

    TestUtils.waitForCondition((aVoid) -> {
      try {
        verifyMetricsWithOffsetLagDisabled(ingestionDelayTracker._partitionToMetricToValues);
      } catch (Throwable t) {
        return false;
      }
      return true;
    }, 10, 2000, "Failed to verify the ingestion delay metrics with offset lag tracking disabled.");

    ingestionDelayTracker.shutdown();
  }

  @Test
  public void testIngestionDelayWithOffsetLagTrackingEnabledWithUnsupportedStream() {
    MockIngestionDelayTracker ingestionDelayTracker =
            new MockIngestionDelayTracker(_serverMetrics, REALTIME_TABLE_NAME, REALTIME_TABLE_DATA_MANAGER,
                    METRICS_CLEANUP_TICK_INTERVAL_MS, METRICS_TRACKING_TICK_INTERVAL_MS, () -> true, true);
    StreamMetadataProvider mockStreamMetadataProvider = mock(StreamMetadataProvider.class);
    when(mockStreamMetadataProvider.supportsOffsetLag()).thenReturn(false);
    ingestionDelayTracker._streamConfigIndexToStreamMetadataProvider.put(0, mockStreamMetadataProvider);
    final int partition0 = 0;
    final String segment0 = new LLCSegmentName(RAW_TABLE_NAME, partition0, 0, 123).getSegmentName();
    final int partition1 = 1;

    ingestionDelayTracker._partitionsHostedByThisServer.put(partition0, true);
    ingestionDelayTracker._partitionsHostedByThisServer.put(partition1, true);
    ingestionDelayTracker.updateMetrics(segment0, partition0, System.currentTimeMillis(), System.currentTimeMillis(),
            new LongMsgOffset(50));

    TestUtils.waitForCondition((aVoid) -> {
      try {
        verifyMetricsWithOffsetLagDisabled(ingestionDelayTracker._partitionToMetricToValues);
      } catch (Throwable t) {
        return false;
      }
      return true;
    }, 10, 2000, "Failed to verify the ingestion delay metrics with offset lag tracking disabled.");

    ingestionDelayTracker.shutdown();
  }

  private void verifyMetricsWithOffsetLagDisabled(Map<Integer, Map<String, List<Long>>> partitionToMetricToValues) {
    assertEquals(partitionToMetricToValues.size(), 2);
    for (Map<String, List<Long>> metrics : partitionToMetricToValues.values()) {
      assertFalse(metrics.containsKey(ServerGauge.REALTIME_INGESTION_OFFSET_LAG.getGaugeName()),
          "Offset lag metric should not be tracked when offset lag tracking is disabled");
      assertFalse(metrics.containsKey(ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET.getGaugeName()),
          "Consuming offset metric should not be tracked when offset lag tracking is disabled");
      assertFalse(metrics.containsKey(ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET.getGaugeName()),
          "Upstream offset metric should not be tracked when offset lag tracking is disabled");
      assertTrue(metrics.containsKey(ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName()),
          "Delay ms metric should still be tracked when offset lag tracking is disabled");
      assertFalse(metrics.get(ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName()).isEmpty(),
          "Delay ms metric should have values");
    }
  }

  private void verifyMetrics(Map<Integer, Map<String, List<Long>>> partitionToMetricToValues) {
    assertEquals(partitionToMetricToValues.size(), 2);
    verifyPartition0(partitionToMetricToValues.get(0));
    verifyPartition1(partitionToMetricToValues.get(1));
  }

  private void verifyPartition0(Map<String, List<Long>> metrics) {
    assertMinMax(metrics, ServerGauge.REALTIME_INGESTION_OFFSET_LAG.getGaugeName(), 150L, 300L);
    assertMinMax(metrics, ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET.getGaugeName(), 200L, 350L);
    assertEqualsFirstAndLast(metrics, ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET.getGaugeName(), 50L);
    assertIncreasing(metrics, ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName());
    assertTrue(metrics.get(ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName()).get(0) > 0);
    assertEqualsFirstAndLast(metrics, ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS.getGaugeName(), 1L);
  }

  private void verifyPartition1(Map<String, List<Long>> metrics) {
    assertMinMax(metrics, ServerGauge.REALTIME_INGESTION_OFFSET_LAG.getGaugeName(), 200L, 350L);
    assertMinMax(metrics, ServerGauge.REALTIME_INGESTION_UPSTREAM_OFFSET.getGaugeName(), 200L, 350L);
    assertEqualsFirstAndLast(metrics, ServerGauge.REALTIME_INGESTION_CONSUMING_OFFSET.getGaugeName(), 0L);
    // partition1 has no updateMetrics called, so ingestion delay returns null (metric not emitted).
    // The mock converts null to 0L for recording purposes.
    assertEqualsFirstAndLast(metrics, ServerGauge.REALTIME_INGESTION_DELAY_MS.getGaugeName(), 0L);
    assertEqualsFirstAndLast(metrics, ServerGauge.REALTIME_INGESTION_DELAY_REPORTING_STATUS.getGaugeName(), 0L);
  }

  private void assertMinMax(Map<String, List<Long>> metrics, String key, long minFirst, long minLast) {
    List<Long> values = metrics.get(key);
    assertTrue(values.get(0) >= minFirst, key + " first value too small");
    assertTrue(values.get(values.size() - 1) >= minLast, key + " last value too small");
  }

  private void assertEqualsFirstAndLast(Map<String, List<Long>> metrics, String key, long expected) {
    List<Long> values = metrics.get(key);
    assertEquals(values.get(0), expected, key + " first value mismatch");
    assertEquals(values.get(values.size() - 1), expected, key + " last value mismatch");
  }

  private void assertIncreasing(Map<String, List<Long>> metrics, String key) {
    List<Long> values = metrics.get(key);
    assertTrue(values.get(values.size() - 1) > values.get(0), key + " not increasing");
  }
}
