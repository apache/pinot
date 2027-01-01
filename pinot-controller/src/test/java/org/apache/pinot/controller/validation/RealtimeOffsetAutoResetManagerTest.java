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
package org.apache.pinot.controller.validation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.LeadControllerManager;
import org.apache.pinot.controller.api.resources.Constants;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.periodictask.RealtimeOffsetAutoResetHandler;
import org.apache.pinot.controller.helix.core.periodictask.RealtimeOffsetAutoResetKafkaHandler;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.zookeeper.data.Stat;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class RealtimeOffsetAutoResetManagerTest {
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final String OFFLINE_TABLE_NAME = "testTable_OFFLINE";
  private static final String TOPIC_NAME = "testTopic";
  private static final String TEST_HANDLER_CLASS_NAME =
      "org.apache.pinot.controller.validation.RealtimeOffsetAutoResetManagerTest$TestRealtimeOffsetAutoResetHandler";
  private static final String LEGACY_HANDLER_CLASS_NAME =
      "org.apache.pinot.controller.validation.RealtimeOffsetAutoResetManagerTest$LegacyRealtimeOffsetAutoResetHandler";

  @Mock
  private PinotLLCRealtimeSegmentManager _llcRealtimeSegmentManager;

  @Mock
  private PinotHelixResourceManager _pinotHelixResourceManager;

  @Mock
  private LeadControllerManager _leadControllerManager;

  @Mock
  private ControllerMetrics _controllerMetrics;

  @Mock
  private RealtimeOffsetAutoResetHandler _mockHandler;

  private static boolean _unrelatedHandlerTypeInitialized;

  private AutoCloseable _mocks;
  private RealtimeOffsetAutoResetManager _realtimeOffsetAutoResetManager;
  private ControllerConf _controllerConf;
  Properties _properties;

  @BeforeMethod
  public void setup() {
    _mocks = MockitoAnnotations.openMocks(this);
    _controllerConf = new ControllerConf();
    _controllerConf.setRealtimeOffsetAutoResetBackfillFrequencyInSeconds(60);
    _properties = new Properties();
    _properties.setProperty(Constants.RESET_OFFSET_TOPIC_NAME, TOPIC_NAME);
    _properties.setProperty(Constants.RESET_OFFSET_TOPIC_PARTITION, "0");
    _properties.setProperty(Constants.RESET_OFFSET_FROM, "100");
    _properties.setProperty(Constants.RESET_OFFSET_TO, "200");

    _realtimeOffsetAutoResetManager = new RealtimeOffsetAutoResetManager(_controllerConf,
        _pinotHelixResourceManager, _leadControllerManager, _llcRealtimeSegmentManager, _controllerMetrics);
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void testPreprocessWithBackfillJobProperties() {

    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(_properties);

    Assert.assertNotNull(context);
    // The static fields should be set
    Assert.assertTrue(context.isShouldTriggerBackfillJobs());
    Assert.assertEquals(
        context.getBackfillJobProperties().get(Constants.RESET_OFFSET_TOPIC_NAME),
        TOPIC_NAME);
    Assert.assertEquals(
        context.getBackfillJobProperties().get(Constants.RESET_OFFSET_TOPIC_PARTITION), "0");
    Assert.assertEquals(context.getBackfillJobProperties().get(Constants.RESET_OFFSET_FROM),
        "100");
    Assert.assertEquals(context.getBackfillJobProperties().get(Constants.RESET_OFFSET_TO),
        "200");
  }

  @Test
  public void testPreprocessWithoutBackfillJobProperties() {
    Properties otherProperties = new Properties();
    otherProperties.setProperty("otherProperty", "value");

    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(otherProperties);

    Assert.assertNotNull(context);
    // The static fields should not be set
    Assert.assertFalse(context.isShouldTriggerBackfillJobs());
    Assert.assertTrue(context.getBackfillJobProperties().isEmpty());
  }

  @Test
  public void testProcessTableWithOfflineTable() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());

    _realtimeOffsetAutoResetManager.processTable(OFFLINE_TABLE_NAME, context);

    // Should return early for offline tables, no interactions with handlers
    verify(_pinotHelixResourceManager, never()).getTableConfig(anyString());
  }

  @Test
  public void testProcessTableWithRealtimeTableNoTableConfig() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(null);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    verify(_pinotHelixResourceManager).getTableConfig(REALTIME_TABLE_NAME);
    // Should return early when table config is null
  }

  @Test
  public void testProcessTableWithRealtimeTableNoHandlerClass() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    TableConfig tableConfig = createTableConfigWithoutHandlerClass();
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    verify(_pinotHelixResourceManager).getTableConfig(REALTIME_TABLE_NAME);
    // Should return early when handler class is not specified
  }

  @Test
  public void testProcessTableWithRealtimeTableInvalidHandlerClass() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    TableConfig tableConfig = createTableConfigWithInvalidHandlerClass();
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    verify(_pinotHelixResourceManager).getTableConfig(REALTIME_TABLE_NAME);
    RealtimeOffsetAutoResetHandler handler = _realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME);
    Assert.assertNull(handler);
  }

  @Test
  public void testRejectsAnUnrelatedHandlerTypeBeforeInitialization() {
    TableConfig tableConfig = createTableConfigWithoutHandlerClass();
    tableConfig.getIngestionConfig().getStreamIngestionConfig()
        .setRealtimeOffsetAutoResetHandlerClass(UnrelatedHandlerType.class.getName());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME,
        _realtimeOffsetAutoResetManager.preprocess(new Properties()));

    Assert.assertNull(_realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME));
    Assert.assertFalse(_unrelatedHandlerTypeInitialized);
  }

  @Test
  public void testProcessTableWithRealtimeTableValidHandler() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(_properties);

    _realtimeOffsetAutoResetManager.processTable(OFFLINE_TABLE_NAME, context);

    TableConfig tableConfig = createTableConfigWithValidHandlerClass();
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);
    RealtimeOffsetAutoResetHandler handler = _realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME);
    Assert.assertNotNull(handler);
    Assert.assertTrue(((TestRealtimeOffsetAutoResetHandler) handler)._triggedBackfillJob);
  }

  @Test
  public void testProcessTableWithRealtimeTableNoBackfillJobTrigger() {
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());

    TableConfig tableConfig = createTableConfigWithValidHandlerClass();
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    RealtimeOffsetAutoResetHandler handler = _realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME);
    Assert.assertNotNull(handler);
    Assert.assertFalse(((TestRealtimeOffsetAutoResetHandler) handler)._triggedBackfillJob);
  }

  @Test
  public void testNonLeaderCleanup() {
    // Populate a handler for the realtime table
    TableConfig tableConfig = createTableConfigWithValidHandlerClass();
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);
    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);
    Assert.assertNotNull(_realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME));

    // nonLeaderCleanup should remove the handler and all state for those tables
    List<String> tableNames = Arrays.asList(REALTIME_TABLE_NAME, OFFLINE_TABLE_NAME);
    _realtimeOffsetAutoResetManager.nonLeaderCleanup(tableNames);

    Assert.assertNull(_realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME));
  }

  @Test
  public void testEnsureCompletedBackfillJobsCleanedUp() {
    TableConfig tableConfig = createTableConfigWithValidHandlerClass();
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    // The test handler should be created and cleanupCompletedBackfillJobs should be called
    // We can verify this by checking that the process completes without exception
  }

  @Test
  public void testGetOrConstructHandlerWithExistingHandler() {
    TableConfig tableConfig = createTableConfigWithValidHandlerClass();
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    // First call to create handler
    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    // Second call should reuse existing handler
    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    // Handler should be created only once and reused
    // We can verify this by checking that the process completes without exception
  }

  private RealtimeOffsetAutoResetKafkaHandler backfillHandler(AtomicInteger starts) {
    RealtimeOffsetAutoResetKafkaHandler handler = new RealtimeOffsetAutoResetKafkaHandler() {
      @Override
      protected Map<String, String> triggerDataReplicationAndGetTopicInfo(String table, StreamConfig config,
          String topic, int partition, long from, long to) {
        starts.incrementAndGet();
        return Map.of("stream.kafka.topic.name", "backfill");
      }

      @Override
      public void ensureBackfillJobsRunning(String table, Collection<String> topics) {
      }

      @Override
      public void close() {
      }

      @Override
      public boolean isTopicBackfillJobComplete(String table, String topic) {
        return false;
      }
    };
    handler.init(_llcRealtimeSegmentManager, _pinotHelixResourceManager);
    return handler;
  }

  private static Stat tableStat(long creationId, int version) {
    Stat stat = new Stat();
    stat.setCzxid(creationId);
    stat.setVersion(version);
    return stat;
  }

  @Test
  public void testBackfillRetriesRegistrationAfterSiblingCreation()
      throws Exception {
    AtomicInteger starts = new AtomicInteger();
    TableConfig migrated = createTableConfigWithoutHandlerClass();
    String template = "${pinot.test.source.topic:source}";
    var streams = migrated.getIngestionConfig().getStreamIngestionConfig().getStreamConfigMaps();
    streams.getFirst().put("stream.kafka.topic.name", template);
    when(_pinotHelixResourceManager.getTableStat(REALTIME_TABLE_NAME))
        .thenReturn(tableStat(10, 3), tableStat(10, 3), tableStat(10, 4));
    when(_pinotHelixResourceManager.getConfigMigrationGeneration("testTable")).thenReturn(7, 8);
    when(_pinotHelixResourceManager.getTableConfigWithVersion(REALTIME_TABLE_NAME, false, false))
        .thenReturn(Pair.of(createTableConfigWithoutHandlerClass(), 3)).thenReturn(Pair.of(migrated, 4));
    doThrow(new ConcurrentModificationException()).when(_pinotHelixResourceManager)
        .updateTableConfigAtVersion(any(), eq(false), eq(3), eq(7));
    assertTrue(backfillHandler(starts).triggerBackfillJob(REALTIME_TABLE_NAME, null, TOPIC_NAME, 0, 100, 200));
    verify(_pinotHelixResourceManager).updateTableConfigAtVersion(migrated, false, 4, 8);
    assertEquals(starts.get(), 1);
    assertEquals(streams.size(), 2);
    assertEquals(streams.getFirst().get("stream.kafka.topic.name"), template);
    assertEquals(streams.get(1).get("stream.kafka.topic.name"), "backfill");
  }

  @Test
  public void testBackfillStopsAtRealtimeReplacement()
      throws Exception {
    AtomicInteger starts = new AtomicInteger();
    when(_pinotHelixResourceManager.getTableStat(REALTIME_TABLE_NAME)).thenReturn(tableStat(10, 0), tableStat(11, 0));
    when(_pinotHelixResourceManager.getTableConfigWithVersion(REALTIME_TABLE_NAME, false, false))
        .thenReturn(Pair.of(createTableConfigWithoutHandlerClass(), 0));
    assertFalse(backfillHandler(starts).triggerBackfillJob(REALTIME_TABLE_NAME, null, TOPIC_NAME, 0, 100, 200));
    verify(_pinotHelixResourceManager, never()).updateTableConfigAtVersion(any(), eq(false), anyInt(), anyInt());
    assertEquals(starts.get(), 1);
  }

  @Test
  public void testBackfillResumesResolvedTopicWithoutWriting()
      throws Exception {
    AtomicInteger starts = new AtomicInteger();
    TableConfig table = createTableConfigWithoutHandlerClass();
    var streams = table.getIngestionConfig().getStreamIngestionConfig().getStreamConfigMaps();
    streams.add(Map.of("stream.kafka.topic.name", "${pinot.test.backfill.topic:backfill}"));
    when(_pinotHelixResourceManager.getTableStat(REALTIME_TABLE_NAME)).thenReturn(tableStat(10, 3));
    when(_pinotHelixResourceManager.getTableConfigWithVersion(REALTIME_TABLE_NAME, false, false))
        .thenReturn(Pair.of(table, 3));
    when(_llcRealtimeSegmentManager.isTopicConsumptionPaused(REALTIME_TABLE_NAME, 1)).thenReturn(true);
    assertTrue(backfillHandler(starts).triggerBackfillJob(REALTIME_TABLE_NAME, null, TOPIC_NAME, 0, 100, 200));
    verify(_llcRealtimeSegmentManager).resumeTopicsConsumption(REALTIME_TABLE_NAME, List.of(1));
    verify(_pinotHelixResourceManager, never()).updateTableConfigAtVersion(any(), eq(false), anyInt(), anyInt());
    assertEquals(streams.size(), 2);
    assertEquals(starts.get(), 1);
  }

  @Test
  public void testBackfillRegistrationRetriesAreBounded()
      throws Exception {
    AtomicInteger starts = new AtomicInteger();
    when(_pinotHelixResourceManager.getTableStat(REALTIME_TABLE_NAME)).thenReturn(tableStat(10, 3));
    when(_pinotHelixResourceManager.getConfigMigrationGeneration("testTable")).thenReturn(7);
    when(_pinotHelixResourceManager.getTableConfigWithVersion(REALTIME_TABLE_NAME, false, false))
        .thenAnswer(call -> Pair.of(createTableConfigWithoutHandlerClass(), 3));
    doThrow(new ConcurrentModificationException()).when(_pinotHelixResourceManager)
        .updateTableConfigAtVersion(any(), eq(false), eq(3), eq(7));
    assertFalse(backfillHandler(starts).triggerBackfillJob(REALTIME_TABLE_NAME, null, TOPIC_NAME, 0, 300, 400));
    verify(_pinotHelixResourceManager, times(3)).updateTableConfigAtVersion(any(), eq(false), eq(3), eq(7));
    assertEquals(starts.get(), 1);
  }

  private TableConfig createTableConfigWithoutHandlerClass() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(REALTIME_TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put("streamType", "kafka");
    streamConfigMap.put("stream.kafka.topic.name", TOPIC_NAME);
    streamConfigMap.put("realtime.segment.offsetAutoReset.timeSecThreshold", "1800");
    streamConfigMap.put("stream.kafka.decoder.class.name", "testDecoder");
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(new ArrayList<>(List.of(streamConfigMap)));
    streamIngestionConfig.setRealtimeOffsetAutoResetHandlerClass(null);
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    tableConfig.setIngestionConfig(ingestionConfig);
    return tableConfig;
  }

  private TableConfig createTableConfigWithInvalidHandlerClass() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(REALTIME_TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();

    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put("streamType", "kafka");
    streamConfigMap.put("stream.kafka.topic.name", TOPIC_NAME);
    streamConfigMap.put("realtime.segment.offsetAutoReset.timeSecThreshold", "1800");
    streamConfigMap.put("stream.kafka.decoder.class.name", "testDecoder");
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(List.of(streamConfigMap));
    streamIngestionConfig.setRealtimeOffsetAutoResetHandlerClass("InvalidClass");
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    tableConfig.setIngestionConfig(ingestionConfig);
    return tableConfig;
  }

  private TableConfig createTableConfigWithValidHandlerClass() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(REALTIME_TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();

    // Add stream configs
    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put("streamType", "kafka");
    streamConfigMap.put("stream.kafka.topic.name", TOPIC_NAME);
    streamConfigMap.put("realtime.segment.offsetAutoReset.timeSecThreshold", "1800");
    streamConfigMap.put("stream.kafka.decoder.class.name", "testDecoder");

    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(List.of(streamConfigMap));
    streamIngestionConfig.setRealtimeOffsetAutoResetHandlerClass(TEST_HANDLER_CLASS_NAME);
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    tableConfig.setIngestionConfig(ingestionConfig);
    return tableConfig;
  }

  @Test
  public void testGetOrConstructHandlerWithLegacyConstructorFallback() {
    // Verify that handlers compiled against the old 2-arg constructor contract still load correctly
    TableConfig tableConfig = createTableConfigWithLegacyHandlerClass();
    RealtimeOffsetAutoResetManager.Context context = _realtimeOffsetAutoResetManager.preprocess(new Properties());
    when(_pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(tableConfig);

    _realtimeOffsetAutoResetManager.processTable(REALTIME_TABLE_NAME, context);

    RealtimeOffsetAutoResetHandler handler = _realtimeOffsetAutoResetManager.getTableHandler(REALTIME_TABLE_NAME);
    Assert.assertNotNull(handler, "Legacy handler should be instantiated via 2-arg constructor fallback");
    Assert.assertTrue(handler instanceof LegacyRealtimeOffsetAutoResetHandler);
    LegacyRealtimeOffsetAutoResetHandler legacyHandler = (LegacyRealtimeOffsetAutoResetHandler) handler;
    Assert.assertNotNull(legacyHandler._llcRealtimeSegmentManager, "init() should have been called via constructor");
    Assert.assertNotNull(legacyHandler._pinotHelixResourceManager, "init() should have been called via constructor");
  }

  private TableConfig createTableConfigWithLegacyHandlerClass() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(REALTIME_TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put("streamType", "kafka");
    streamConfigMap.put("stream.kafka.topic.name", TOPIC_NAME);
    streamConfigMap.put("realtime.segment.offsetAutoReset.timeSecThreshold", "1800");
    streamConfigMap.put("stream.kafka.decoder.class.name", "testDecoder");
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(List.of(streamConfigMap));
    streamIngestionConfig.setRealtimeOffsetAutoResetHandlerClass(LEGACY_HANDLER_CLASS_NAME);
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    tableConfig.setIngestionConfig(ingestionConfig);
    return tableConfig;
  }

  /// Records initialization without implementing the handler interface.
  private static class UnrelatedHandlerType {
    static {
      _unrelatedHandlerTypeInitialized = true;
    }
  }

  /// Test implementation of RealtimeOffsetAutoResetHandler for testing purposes
  public static class TestRealtimeOffsetAutoResetHandler implements RealtimeOffsetAutoResetHandler {

    public PinotLLCRealtimeSegmentManager _llcRealtimeSegmentManager;
    public PinotHelixResourceManager _pinotHelixResourceManager;
    public boolean _triggedBackfillJob = false;

    public TestRealtimeOffsetAutoResetHandler() {
    }

    @Override
    public void init(PinotLLCRealtimeSegmentManager llcRealtimeSegmentManager,
        PinotHelixResourceManager pinotHelixResourceManager) {
      _llcRealtimeSegmentManager = llcRealtimeSegmentManager;
      _pinotHelixResourceManager = pinotHelixResourceManager;
    }

    @Override
    public boolean triggerBackfillJob(String tableNameWithType, StreamConfig streamConfig, String topicName,
        int partitionId, long fromOffset, long toOffset) {
      _triggedBackfillJob = true;
      return true;
    }

    @Override
    public void ensureBackfillJobsRunning(String tableNameWithType, Collection<String> topicNames) {
      // Test implementation - do nothing
    }

    @Override
    public Collection<String> cleanupCompletedBackfillJobs(String tableNameWithType, Collection<String> topicNames) {
      // Test implementation - return empty collection
      return List.of();
    }

    @Override
    public void close() {
    }
  }

  /// Legacy handler that only has a 2-arg constructor (the old SPI contract).
  /// Used to verify backward-compatibility fallback in getOrConstructHandler().
  public static class LegacyRealtimeOffsetAutoResetHandler implements RealtimeOffsetAutoResetHandler {

    public PinotLLCRealtimeSegmentManager _llcRealtimeSegmentManager;
    public PinotHelixResourceManager _pinotHelixResourceManager;

    public LegacyRealtimeOffsetAutoResetHandler(PinotLLCRealtimeSegmentManager llcRealtimeSegmentManager,
        PinotHelixResourceManager pinotHelixResourceManager) {
      init(llcRealtimeSegmentManager, pinotHelixResourceManager);
    }

    @Override
    public void init(PinotLLCRealtimeSegmentManager llcRealtimeSegmentManager,
        PinotHelixResourceManager pinotHelixResourceManager) {
      _llcRealtimeSegmentManager = llcRealtimeSegmentManager;
      _pinotHelixResourceManager = pinotHelixResourceManager;
    }

    @Override
    public boolean triggerBackfillJob(String tableNameWithType, StreamConfig streamConfig, String topicName,
        int partitionId, long fromOffset, long toOffset) {
      return true;
    }

    @Override
    public void ensureBackfillJobsRunning(String tableNameWithType, Collection<String> topicNames) {
    }

    @Override
    public Collection<String> cleanupCompletedBackfillJobs(String tableNameWithType, Collection<String> topicNames) {
      return List.of();
    }

    @Override
    public void close() {
    }
  }
}
