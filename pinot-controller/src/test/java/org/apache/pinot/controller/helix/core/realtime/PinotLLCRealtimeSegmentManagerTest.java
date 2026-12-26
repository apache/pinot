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
package org.apache.pinot.controller.helix.core.realtime;

import com.google.common.base.Preconditions;
import com.google.common.collect.BiMap;
import com.google.common.collect.HashBiMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import javax.ws.rs.core.Response;
import org.apache.commons.io.FileUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.BaseDataAccessor;
import org.apache.helix.ClusterMessagingService;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.assignment.InstancePartitions;
import org.apache.pinot.common.exception.HttpErrorStatusException;
import org.apache.pinot.common.exception.InvalidConfigException;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentPartitionMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerGauge;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.restlet.resources.BatchConfig;
import org.apache.pinot.common.restlet.resources.PauseStatusDetails;
import org.apache.pinot.common.restlet.resources.TableLLCSegmentUploadResponse;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignment;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.core.data.manager.realtime.SegmentCompletionUtils;
import org.apache.pinot.core.realtime.impl.fakestream.FakeStreamConfigUtils;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.partition.metadata.ColumnPartitionMetadata;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.DisasterRecoveryMode;
import org.apache.pinot.spi.config.table.PauseState;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.ingestion.batch.spec.Constants;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.LongMsgOffsetFactory;
import org.apache.pinot.spi.stream.OffsetCriteria;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.PartitionGroupMetadata;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.apache.pinot.spi.stream.StreamConsumerFactoryProvider;
import org.apache.pinot.spi.stream.StreamMetadata;
import org.apache.pinot.spi.stream.StreamMetadataProvider;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Helix;
import org.apache.pinot.spi.utils.CommonConstants.Helix.Instance;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.apache.zookeeper.data.Stat;
import org.joda.time.Interval;
import org.mockito.MockedStatic;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.controller.ControllerConf.ControllerPeriodicTasksConf.ENABLE_TMP_SEGMENT_ASYNC_DELETION;
import static org.apache.pinot.controller.ControllerConf.ControllerPeriodicTasksConf.TMP_SEGMENT_RETENTION_IN_SECONDS;
import static org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager.COMMITTING_SEGMENTS;
import static org.apache.pinot.spi.utils.CommonConstants.Segment.METADATA_URI_FOR_PEER_DOWNLOAD;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;


public class PinotLLCRealtimeSegmentManagerTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "PinotLLCRealtimeSegmentManagerTest");
  private static final String SCHEME = "file:";
  private static final String CLUSTER_NAME = "testCluster";
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
  private static final String SEGMENT_LOCATION_PREFIX = "http://control_vip/segments/";
  private static final int SEGMENT_SIZE_IN_BYTES = 100000000;

  private static final long CURRENT_TIME_MS = System.currentTimeMillis();
  private static final Random RANDOM = new Random(CURRENT_TIME_MS);
  private static final LongMsgOffset PARTITION_OFFSET = new LongMsgOffset(RANDOM.nextInt(Integer.MAX_VALUE));
  private static final int NUM_DOCS = RANDOM.nextInt(Integer.MAX_VALUE) + 1;
  private static final String NEXT_OFFSET = new LongMsgOffset(PARTITION_OFFSET.getOffset() + NUM_DOCS).toString();
  private static final long LATEST_OFFSET = PARTITION_OFFSET.getOffset() * 2 + NUM_DOCS;
  private static final long START_TIME_MS = CURRENT_TIME_MS - TimeUnit.HOURS.toMillis(RANDOM.nextInt(24) + 24);
  private static final long END_TIME_MS = START_TIME_MS + TimeUnit.HOURS.toMillis(RANDOM.nextInt(24) + 1);
  private static final Interval INTERVAL = new Interval(START_TIME_MS, END_TIME_MS);
  // NOTE: CRC is always non-negative
  private static final long CRC = RANDOM.nextLong() & 0xFFFFFFFFL;
  private static final long DATA_CRC = RANDOM.nextLong() & 0xFFFFFFFFL;
  private static final SegmentVersion SEGMENT_VERSION = RANDOM.nextBoolean() ? SegmentVersion.v1 : SegmentVersion.v3;

  @AfterClass
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(TEMP_DIR);
  }

  private SegmentMetadataImpl mockSegmentMetadata() {
    SegmentMetadataImpl segmentMetadata = mock(SegmentMetadataImpl.class);
    when(segmentMetadata.getTimeInterval()).thenReturn(INTERVAL);
    when(segmentMetadata.getCrc()).thenReturn(CRC);
    when(segmentMetadata.getDataCrc()).thenReturn(DATA_CRC);
    when(segmentMetadata.getVersion()).thenReturn(SEGMENT_VERSION);
    when(segmentMetadata.getTotalDocs()).thenReturn(NUM_DOCS);
    return segmentMetadata;
  }

  private CommittingSegmentDescriptor createCommittingSegmentDescriptor(String segmentName, String nextOffset,
      String segmentLocation) {
    CommittingSegmentDescriptor committingSegmentDescriptor =
        new CommittingSegmentDescriptor(segmentName, nextOffset, SEGMENT_SIZE_IN_BYTES, segmentLocation);
    committingSegmentDescriptor.setSegmentMetadata(mockSegmentMetadata());
    return committingSegmentDescriptor;
  }

  private CommittingSegmentDescriptor createCommittingSegmentDescriptor(String segmentName, String nextOffset) {
    return createCommittingSegmentDescriptor(segmentName, nextOffset, SEGMENT_LOCATION_PREFIX + segmentName);
  }

  private CommittingSegmentDescriptor createCommittingSegmentDescriptor(String segmentName) {
    return createCommittingSegmentDescriptor(segmentName, NEXT_OFFSET);
  }

  /// Test cases for new table being created, and initial segments setup that follows.
  @Test
  public void testSetUpNewTable() {
    // Insufficient instances - 2 replicas, 1 instance, 4 partitions
    testSetUpNewTable(2, 1, 4, true);

    // Noop path - 2 replicas, 3 instances, 0 partition
    testSetUpNewTable(2, 3, 0, false);

    // Happy paths
    // 2 replicas, 3 instances, 4 partitions
    testSetUpNewTable(2, 3, 4, false);
    // 2 replicas, 3 instances, 8 partitions
    testSetUpNewTable(2, 3, 8, false);
    // 8 replicas, 10 instances, 4 partitions
    testSetUpNewTable(8, 10, 4, false);
  }

  private void testSetUpNewTable(int numReplicas, int numInstances, int numPartitions, boolean expectException) {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = numReplicas;
    segmentManager.makeTableConfig();
    segmentManager._numInstances = numInstances;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = numPartitions;

    try {
      segmentManager.setUpNewTable();
      assertFalse(expectException);
    } catch (IllegalStateException e) {
      assertTrue(expectException);
      return;
    }

    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(instanceStatesMap.size(), numPartitions);
    assertEquals(segmentManager.getAllSegments(REALTIME_TABLE_NAME).size(), numPartitions);

    for (int partitionGroupId = 0; partitionGroupId < numPartitions; partitionGroupId++) {
      LLCSegmentName llcSegmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionGroupId, 0, CURRENT_TIME_MS);
      String segmentName = llcSegmentName.getSegmentName();

      Map<String, String> instanceStateMap = instanceStatesMap.get(segmentName);
      assertNotNull(instanceStateMap);
      assertEquals(instanceStateMap.size(), numReplicas);
      for (String state : instanceStateMap.values()) {
        assertEquals(state, SegmentStateModel.CONSUMING);
      }

      SegmentZKMetadata segmentZKMetadata = segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentName, null);
      assertEquals(segmentZKMetadata.getStatus(), Status.IN_PROGRESS);
      assertEquals(new LongMsgOffset(segmentZKMetadata.getStartOffset()).compareTo(PARTITION_OFFSET), 0);
      assertEquals(segmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    }
  }

  @Test
  public void testSetUpNewTableWithExplicitSequenceNumbers() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 2;
    segmentManager.makeTableConfig();
    segmentManager._numInstances = 3;
    segmentManager.makeConsumingInstancePartitions();

    // Create StreamMetadata with explicit sequence numbers (simulating copy table)
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    List<StreamMetadata> streamMetadataList = List.of(
        new StreamMetadata(segmentManager._streamConfigs.get(0), 3,
            Arrays.asList(new PartitionGroupMetadata(0, PARTITION_OFFSET, 5),
                new PartitionGroupMetadata(1, PARTITION_OFFSET, 10),
                new PartitionGroupMetadata(2, PARTITION_OFFSET, 0))));
    segmentManager.setUpNewTable(segmentManager._tableConfig, idealState, streamMetadataList);

    Map<String, Map<String, String>> instanceStatesMap = idealState.getRecord().getMapFields();
    assertEquals(instanceStatesMap.size(), 3);

    // Verify segments are created with the explicit sequence numbers
    for (String segmentName : instanceStatesMap.keySet()) {
      LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
      int partitionGroupId = llcSegmentName.getPartitionGroupId();
      int sequence = llcSegmentName.getSequenceNumber();
      if (partitionGroupId == 0) {
        assertEquals(sequence, 5);
      } else if (partitionGroupId == 1) {
        assertEquals(sequence, 10);
      } else if (partitionGroupId == 2) {
        assertEquals(sequence, 0);
      } else {
        fail("Unexpected partition group id: " + partitionGroupId);
      }
    }
  }

  @Test
  public void testSetUpNewTableDefaultSequenceNumberResolvesToZero() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 2;
    segmentManager.makeTableConfig();
    segmentManager._numInstances = 3;
    segmentManager.makeConsumingInstancePartitions();

    // Create StreamMetadata with default sequence numbers (-1, from 2-arg constructor)
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    List<StreamMetadata> streamMetadataList = List.of(
        new StreamMetadata(segmentManager._streamConfigs.get(0), 2,
            Arrays.asList(new PartitionGroupMetadata(0, PARTITION_OFFSET),
                new PartitionGroupMetadata(1, PARTITION_OFFSET))));
    segmentManager.setUpNewTable(segmentManager._tableConfig, idealState, streamMetadataList);

    Map<String, Map<String, String>> instanceStatesMap = idealState.getRecord().getMapFields();
    assertEquals(instanceStatesMap.size(), 2);

    // Verify all segments are created with sequence 0 (default resolved from -1)
    for (String segmentName : instanceStatesMap.keySet()) {
      LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
      assertEquals(llcSegmentName.getSequenceNumber(), 0,
          "Default sequence number -1 should resolve to 0 for partition " + llcSegmentName.getPartitionGroupId());
    }
  }

  private void setUpNewTable(FakePinotLLCRealtimeSegmentManager segmentManager, int numReplicas, int numInstances,
      int numPartitions) {
    segmentManager._numReplicas = numReplicas;
    segmentManager.makeTableConfig();
    segmentManager._numInstances = numInstances;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = numPartitions;
    segmentManager.setUpNewTable();
  }

  @Test
  public void testCommitSegment() {
    // Set up a new table with 2 replicas, 5 instances, 4 partition
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Commit a segment for partition group 0
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    // Verify instance states for committed segment and new consuming segment
    Map<String, String> committedSegmentInstanceStateMap = instanceStatesMap.get(committingSegment);
    assertNotNull(committedSegmentInstanceStateMap);
    assertEquals(new HashSet<>(committedSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.ONLINE));

    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.CONSUMING));

    // Verify segment ZK metadata for committed segment and new consuming segment
    SegmentZKMetadata committedSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    assertEquals(committedSegmentZKMetadata.getStatus(), Status.DONE);
    assertEquals(committedSegmentZKMetadata.getStartOffset(), PARTITION_OFFSET.toString());
    assertEquals(committedSegmentZKMetadata.getEndOffset(), NEXT_OFFSET);
    assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    assertEquals(committedSegmentZKMetadata.getCrc(), CRC);
    assertEquals(committedSegmentZKMetadata.getDataCrc(), DATA_CRC);
    assertEquals(committedSegmentZKMetadata.getIndexVersion(), SEGMENT_VERSION.name());
    assertEquals(committedSegmentZKMetadata.getTotalDocs(), NUM_DOCS);
    assertEquals(committedSegmentZKMetadata.getSizeInBytes(), SEGMENT_SIZE_IN_BYTES);

    SegmentZKMetadata consumingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(consumingSegment);
    assertEquals(consumingSegmentZKMetadata.getStatus(), Status.IN_PROGRESS);
    assertEquals(consumingSegmentZKMetadata.getStartOffset(), NEXT_OFFSET);
    assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);

    // Turn one instance of the consuming segment OFFLINE and commit the segment
    consumingSegmentInstanceStateMap.entrySet().iterator().next().setValue(SegmentStateModel.OFFLINE);
    committingSegment = consumingSegment;
    committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment,
        new LongMsgOffset(PARTITION_OFFSET.getOffset() + NUM_DOCS + NUM_DOCS).toString());
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    // Verify instance states for committed segment and new consuming segment
    committedSegmentInstanceStateMap = instanceStatesMap.get(committingSegment);
    assertNotNull(committedSegmentInstanceStateMap);
    assertEquals(new HashSet<>(committedSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.ONLINE));

    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 2, CURRENT_TIME_MS).getSegmentName();
    consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.CONSUMING));

    // Illegal segment commit - commit the segment again
    try {
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }

    // committing segment's partitionGroupId no longer in the newStreamMetadataList
    List<StreamMetadata> streamMetadataListWithout0 =
        segmentManager.getNewStreamMetadataList(segmentManager._streamConfigs, List.of(),
            mock(IdealState.class));
    // Remove partition 0 from the first stream's metadata
    StreamMetadata originalSm = streamMetadataListWithout0.get(0);
    List<PartitionGroupMetadata> filteredList = new ArrayList<>(originalSm.getPartitionGroupMetadataList());
    filteredList.remove(0);
    segmentManager._streamMetadataList = List.of(
        new StreamMetadata(originalSm.getStreamConfig(), originalSm.getNumPartitions(), filteredList));

    // Commit a segment for partition 0 - No new entries created for partition which reached end of life
    committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 2, CURRENT_TIME_MS).getSegmentName();
    String committingSegmentStartOffset = segmentManager._segmentZKMetadataMap.get(committingSegment).getStartOffset();
    String committingSegmentEndOffset =
        new LongMsgOffset(Long.parseLong(committingSegmentStartOffset) + NUM_DOCS).toString();
    committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment, committingSegmentEndOffset);
    int instanceStateMapSize = instanceStatesMap.size();
    int metadataMapSize = segmentManager._segmentZKMetadataMap.size();
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    // No changes in the number of ideal state or zk entries
    assertEquals(instanceStatesMap.size(), instanceStateMapSize);
    assertEquals(segmentManager._segmentZKMetadataMap.size(), metadataMapSize);

    // Verify instance states for committed segment and new consuming segment
    committedSegmentInstanceStateMap = instanceStatesMap.get(committingSegment);
    assertNotNull(committedSegmentInstanceStateMap);
    assertEquals(new HashSet<>(committedSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.ONLINE));

    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 3, CURRENT_TIME_MS).getSegmentName();
    consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNull(consumingSegmentInstanceStateMap);

    // Verify segment ZK metadata for committed segment and new consuming segment
    committedSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    assertEquals(committedSegmentZKMetadata.getStatus(), Status.DONE);
    assertEquals(committedSegmentZKMetadata.getStartOffset(), committingSegmentStartOffset);
    assertEquals(committedSegmentZKMetadata.getEndOffset(), committingSegmentEndOffset);
    assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    assertEquals(committedSegmentZKMetadata.getCrc(), CRC);
    assertEquals(committedSegmentZKMetadata.getIndexVersion(), SEGMENT_VERSION.name());
    assertEquals(committedSegmentZKMetadata.getTotalDocs(), NUM_DOCS);
    assertEquals(committedSegmentZKMetadata.getSizeInBytes(), SEGMENT_SIZE_IN_BYTES);

    consumingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(consumingSegment);
    assertNull(consumingSegmentZKMetadata);
  }

  @Test
  public void testForceCommitWithNonConsumingSegmentsIsIgnored() {
    // Set up a new table with 1 replica, 2 instances, 1 partition
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 1;
    segmentManager.makeTableConfig();
    when(segmentManager._mockResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(
        segmentManager._tableConfig);
    segmentManager._numInstances = 2;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = 1;
    segmentManager.setUpNewTable();

    // Provide a segment that is not in CONSUMING state (non-existent); should be ignored without exception
    String nonConsumingSegment = "nonExistingSegment";
    Set<String> committed =
        segmentManager.forceCommit(REALTIME_TABLE_NAME, null, nonConsumingSegment, BatchConfig.of(1, 1, 5));
    assertTrue(committed.isEmpty(), "Expected no segments to be committed when only non-consuming segments provided");
  }

  @Test
  public void testForceCommitAllowsNormalTable() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 2;
    segmentManager.makeTableConfig(); // No upsert config
    when(segmentManager._mockResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(
        segmentManager._tableConfig);
    segmentManager._numInstances = 3;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = 1;
    segmentManager.setUpNewTable();

    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    segmentManager._idealState.setPartitionState(consumingSegment, "Server_0", SegmentStateModel.CONSUMING);

    try {
      Set<String> committed =
          segmentManager.forceCommit(REALTIME_TABLE_NAME, null, consumingSegment, BatchConfig.of(1, 1, 5));
      assertFalse(committed.isEmpty(), "Expected segments to be committed");
      // If we reach here without exception, test passes
    } catch (IllegalStateException e) {
      fail("Should not throw exception for normal table, but got: " + e.getMessage());
    }
  }

  @Test
  public void testForceCommitWithNullBatchConfigUsesSingleBatch() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 1;
    segmentManager.makeTableConfig();
    when(segmentManager._mockResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(
        segmentManager._tableConfig);
    segmentManager._numInstances = 2;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = 1;
    segmentManager.setUpNewTable();

    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    segmentManager._idealState.setPartitionState(consumingSegment, "Server_0", SegmentStateModel.CONSUMING);

    Set<String> committedSegments = segmentManager.forceCommit(REALTIME_TABLE_NAME, null, null, null);
    assertFalse(committedSegments.isEmpty(), "Expected consuming segments to be committed with null batch config");
    assertTrue(committedSegments.contains(consumingSegment),
        "Returned segments should include the consuming segment present in ideal state");
  }

  @Test
  public void testPauseConsumptionPassesBatchConfigToForceCommit() {
    FakePinotLLCRealtimeSegmentManager segmentManager = spy(new FakePinotLLCRealtimeSegmentManager());
    String tableNameWithType = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);

    segmentManager._numReplicas = 2;
    segmentManager.makeTableConfig();
    when(segmentManager._mockResourceManager.getTableConfig(tableNameWithType)).thenReturn(segmentManager._tableConfig);

    IdealState pausedIdealState = new IdealState(tableNameWithType);
    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    pausedIdealState.setPartitionState(consumingSegment, "Server_0", SegmentStateModel.CONSUMING);

    doReturn(pausedIdealState).when(segmentManager)
        .updatePauseStateInIdealState(eq(tableNameWithType), eq(true), eq(PauseState.ReasonCode.ADMINISTRATIVE), any());

    BatchConfig batchConfig = BatchConfig.of(2, 3, 10);
    final BatchConfig[] capturedConfig = new BatchConfig[1];
    doAnswer(invocation -> {
      capturedConfig[0] = invocation.getArgument(3);
      return Set.of(consumingSegment);
    }).when(segmentManager).forceCommit(eq(tableNameWithType), isNull(), isNull(), any());

    PauseStatusDetails pauseStatusDetails =
        segmentManager.pauseConsumption(tableNameWithType, PauseState.ReasonCode.ADMINISTRATIVE, "comment",
            batchConfig);

    assertEquals(capturedConfig[0], batchConfig, "pauseConsumption should forward the supplied batch config");
    assertEquals(pauseStatusDetails.getConsumingSegments(), Set.of(consumingSegment),
        "pauseConsumption should include consuming segments from the updated ideal state");
  }

  /// Pausing and resuming the only topic of a table acts on the table. With more topics, the topic pause and the
  /// table pause stay independent.
  @Test
  public void testPauseAndResumeTopics() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 1;
    segmentManager.makeTableConfig();
    segmentManager._idealState = new IdealState(REALTIME_TABLE_NAME);
    when(segmentManager._mockResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenAnswer(
        invocation -> segmentManager._tableConfig);
    try (MockedStatic<HelixHelper> helixHelper = mockStatic(HelixHelper.class)) {
      helixHelper.when(() -> HelixHelper.updateIdealState(any(), eq(REALTIME_TABLE_NAME), any(), any()))
          .thenAnswer(invocation -> {
            Function<IdealState, IdealState> updater = invocation.getArgument(2);
            segmentManager._idealState = updater.apply(segmentManager._idealState);
            return segmentManager._idealState;
          });

      PauseState pauseState = segmentManager.pauseTopicsConsumption(REALTIME_TABLE_NAME, List.of(0));
      assertTrue(pauseState.isPaused());
      assertEquals(pauseState.getIndexOfInactiveTopics(), List.of());
      assertTrue(segmentManager.getPauseStatusDetails(REALTIME_TABLE_NAME).getPauseFlag());

      // Also clear the topic pause set by a controller that did not pause the table
      setPauseState(segmentManager._idealState, true, List.of(0));
      pauseState = segmentManager.resumeTopicsConsumption(REALTIME_TABLE_NAME, List.of(0));
      assertFalse(pauseState.isPaused());
      assertEquals(pauseState.getIndexOfInactiveTopics(), List.of());
      assertEquals(
          segmentManager._idealState.getRecord().getSimpleField(PinotLLCRealtimeSegmentManager.IS_TABLE_PAUSED),
          "false");

      // Same as resumeConsumption, clear a table pause regardless of its reason
      segmentManager.updatePauseStateInIdealState(REALTIME_TABLE_NAME, true,
          PauseState.ReasonCode.STORAGE_QUOTA_EXCEEDED, null);
      assertFalse(segmentManager.resumeTopicsConsumption(REALTIME_TABLE_NAME, List.of(0)).isPaused());

      segmentManager.pauseTopicsConsumption(REALTIME_TABLE_NAME, List.of(0));
      Map<String, String> streamConfigMap = segmentManager._streamConfigs.get(0).getStreamConfigsMap();
      IngestionConfig ingestionConfig = new IngestionConfig();
      ingestionConfig.setStreamIngestionConfig(new StreamIngestionConfig(List.of(streamConfigMap, streamConfigMap)));
      segmentManager._tableConfig.setIngestionConfig(ingestionConfig);
      // The table was paused with its only topic, then a topic was added. Only resuming the table clears the pause.
      assertTrue(segmentManager.resumeTopicsConsumption(REALTIME_TABLE_NAME, List.of(0)).isPaused());
      segmentManager.updatePauseStateInIdealState(REALTIME_TABLE_NAME, false, PauseState.ReasonCode.ADMINISTRATIVE,
          null);

      pauseState = segmentManager.pauseTopicsConsumption(REALTIME_TABLE_NAME, List.of(0));
      assertFalse(pauseState.isPaused());
      assertEquals(pauseState.getIndexOfInactiveTopics(), List.of(0));

      setPauseState(segmentManager._idealState, true, List.of(0, 1));
      pauseState = segmentManager.resumeTopicsConsumption(REALTIME_TABLE_NAME, List.of(0));
      assertTrue(pauseState.isPaused());
      assertEquals(pauseState.getIndexOfInactiveTopics(), List.of(1));
    }
  }

  @Test
  public void testGetPauseStatusDetailsIncludesInactiveTopics()
      throws Exception {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    String tableNameWithType = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
    setUpNewTable(segmentManager, 2, 4, 2);

    List<Integer> inactiveTopicIndices = List.of(0, 1);
    PauseState pauseState =
        new PauseState(false, PauseState.ReasonCode.ADMINISTRATIVE, null, "12345", inactiveTopicIndices);
    segmentManager._idealState.getRecord().setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE,
        pauseState.toJsonString());

    PauseStatusDetails details = segmentManager.getPauseStatusDetails(tableNameWithType);

    assertEquals(details.getIndexOfInactiveTopics(), inactiveTopicIndices,
        "getPauseStatusDetails should propagate indexOfInactiveTopics from PauseState");
    assertFalse(details.getPauseFlag());
  }

  @Test
  public void testPauseStatusDetailsJsonRoundTrip()
      throws Exception {
    List<Integer> inactiveTopics = List.of(0, 2);
    PauseStatusDetails original = new PauseStatusDetails(false, Set.of(),
        PauseState.ReasonCode.ADMINISTRATIVE, "comment", "12345", inactiveTopics);

    String json = org.apache.pinot.spi.utils.JsonUtils.objectToString(original);
    PauseStatusDetails deserialized =
        org.apache.pinot.spi.utils.JsonUtils.stringToObject(json, PauseStatusDetails.class);

    assertEquals(deserialized.getIndexOfInactiveTopics(), inactiveTopics,
        "indexOfInactiveTopics should survive JSON round-trip");
    assertFalse(deserialized.getPauseFlag());
    assertEquals(deserialized.getComment(), "comment");
  }

  @Test
  public void testCommitSegmentWithOffsetAutoResetOnOffset()
      throws Exception {
    // Set up a new table with 2 replicas, 5 instances, 4 partition
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    Map<String, String> streamConfigMap = IngestionConfigUtils.getStreamConfigMaps(segmentManager._tableConfig).get(0);
    streamConfigMap.put(StreamConfigProperties.ENABLE_OFFSET_AUTO_RESET, String.valueOf(true));
    streamConfigMap.put(StreamConfigProperties.OFFSET_AUTO_RESET_OFFSET_THRESHOLD_KEY, "100");
    segmentManager.makeTableConfig(streamConfigMap);

    StreamConsumerFactory mockConsumerFactory = mock(StreamConsumerFactory.class);
    StreamMetadataProvider mockMetadataProvider = mock(StreamMetadataProvider.class);
    when(mockConsumerFactory.createPartitionMetadataProvider(anyString(), anyInt())).thenReturn(mockMetadataProvider);
    when(mockConsumerFactory.createStreamMsgOffsetFactory()).thenReturn(new LongMsgOffsetFactory());
    when(mockMetadataProvider.fetchStreamPartitionOffset(eq(OffsetCriteria.LARGEST_OFFSET_CRITERIA),
        anyLong())).thenReturn(new LongMsgOffset(LATEST_OFFSET));
    when(mockMetadataProvider.getOffsetAtTimestamp(eq(0), anyLong(), anyLong())).thenReturn(PARTITION_OFFSET);

    try (MockedStatic<StreamConsumerFactoryProvider> mockedStaticProvider = mockStatic(
        StreamConsumerFactoryProvider.class)) {

      mockedStaticProvider.when(() -> StreamConsumerFactoryProvider.create(segmentManager._streamConfigs.get(0)))
          .thenReturn(mockConsumerFactory);

      // Commit a segment for partition group 0
      String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

      // Verify instance states for committed segment and new consuming segment
      Map<String, String> committedSegmentInstanceStateMap = instanceStatesMap.get(committingSegment);
      assertNotNull(committedSegmentInstanceStateMap);
      assertEquals(new HashSet<>(committedSegmentInstanceStateMap.values()),
          Set.of(SegmentStateModel.ONLINE));

      String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
      Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
      assertNotNull(consumingSegmentInstanceStateMap);
      assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
          Set.of(SegmentStateModel.CONSUMING));

      // Verify segment ZK metadata for committed segment and new consuming segment
      SegmentZKMetadata committedSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
      assertEquals(committedSegmentZKMetadata.getStatus(), Status.DONE);
      assertEquals(committedSegmentZKMetadata.getStartOffset(), PARTITION_OFFSET.toString());
      assertEquals(committedSegmentZKMetadata.getEndOffset(), NEXT_OFFSET);
      assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
      assertEquals(committedSegmentZKMetadata.getCrc(), CRC);
      assertEquals(committedSegmentZKMetadata.getIndexVersion(), SEGMENT_VERSION.name());
      assertEquals(committedSegmentZKMetadata.getTotalDocs(), NUM_DOCS);
      assertEquals(committedSegmentZKMetadata.getSizeInBytes(), SEGMENT_SIZE_IN_BYTES);

      SegmentZKMetadata consumingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(consumingSegment);
      assertEquals(consumingSegmentZKMetadata.getStatus(), Status.IN_PROGRESS);
      assertEquals(consumingSegmentZKMetadata.getStartOffset(), String.valueOf(LATEST_OFFSET));
      assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    }
  }

  @Test
  public void testCommitSegmentWithOffsetAutoResetOnTime()
      throws Exception {
    // Set up a new table with 2 replicas, 5 instances, 4 partition
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    Map<String, String> streamConfigMap = IngestionConfigUtils.getStreamConfigMaps(segmentManager._tableConfig).get(0);
    streamConfigMap.put(StreamConfigProperties.ENABLE_OFFSET_AUTO_RESET, String.valueOf(true));
    streamConfigMap.put(StreamConfigProperties.OFFSET_AUTO_RESET_TIMESEC_THRESHOLD_KEY, "1800");
    segmentManager.makeTableConfig(streamConfigMap);

    StreamConsumerFactory mockConsumerFactory = mock(StreamConsumerFactory.class);
    StreamMetadataProvider mockMetadataProvider = mock(StreamMetadataProvider.class);
    when(mockConsumerFactory.createPartitionMetadataProvider(anyString(), anyInt())).thenReturn(mockMetadataProvider);
    when(mockConsumerFactory.createStreamMsgOffsetFactory()).thenReturn(new LongMsgOffsetFactory());
    when(mockMetadataProvider.fetchStreamPartitionOffset(eq(OffsetCriteria.LARGEST_OFFSET_CRITERIA),
        anyLong())).thenReturn(new LongMsgOffset(LATEST_OFFSET));
    when(mockMetadataProvider.getOffsetAtTimestamp(eq(0), anyLong(), anyLong())).thenReturn(
        new LongMsgOffset(PARTITION_OFFSET.getOffset() + NUM_DOCS + 1L));

    try (MockedStatic<StreamConsumerFactoryProvider> mockedStaticProvider = mockStatic(
        StreamConsumerFactoryProvider.class)) {

      mockedStaticProvider.when(() -> StreamConsumerFactoryProvider.create(segmentManager._streamConfigs.get(0)))
          .thenReturn(mockConsumerFactory);

      // Commit a segment for partition group 0
      String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

      // Verify instance states for committed segment and new consuming segment
      Map<String, String> committedSegmentInstanceStateMap = instanceStatesMap.get(committingSegment);
      assertNotNull(committedSegmentInstanceStateMap);
      assertEquals(new HashSet<>(committedSegmentInstanceStateMap.values()),
          Set.of(SegmentStateModel.ONLINE));

      String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
      Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
      assertNotNull(consumingSegmentInstanceStateMap);
      assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
          Set.of(SegmentStateModel.CONSUMING));

      // Verify segment ZK metadata for committed segment and new consuming segment
      SegmentZKMetadata committedSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
      assertEquals(committedSegmentZKMetadata.getStatus(), Status.DONE);
      assertEquals(committedSegmentZKMetadata.getStartOffset(), PARTITION_OFFSET.toString());
      assertEquals(committedSegmentZKMetadata.getEndOffset(), NEXT_OFFSET);
      assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
      assertEquals(committedSegmentZKMetadata.getCrc(), CRC);
      assertEquals(committedSegmentZKMetadata.getIndexVersion(), SEGMENT_VERSION.name());
      assertEquals(committedSegmentZKMetadata.getTotalDocs(), NUM_DOCS);
      assertEquals(committedSegmentZKMetadata.getSizeInBytes(), SEGMENT_SIZE_IN_BYTES);

      SegmentZKMetadata consumingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(consumingSegment);
      assertEquals(consumingSegmentZKMetadata.getStatus(), Status.IN_PROGRESS);
      assertEquals(consumingSegmentZKMetadata.getStartOffset(), String.valueOf(LATEST_OFFSET));
      assertEquals(committedSegmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    }
  }

  /// Test cases for the scenario where stream partitions increase, and the validation manager is attempting to create
  /// segments for new partitions. This test assumes that all other factors remain the same (no error conditions or
  /// inconsistencies in metadata and ideal state).
  @Test
  public void testSetUpNewPartitions() {
    // Set up a new table with 2 replicas, 5 instances, 0 partition
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 0);

    // No-op
    testSetUpNewPartitions(segmentManager, false);

    // Increase number of partitions from 0 to 2
    segmentManager._numPartitions = 2;
    testSetUpNewPartitions(segmentManager, false);

    // Increase number of partitions form 2 to 4
    segmentManager._numPartitions = 4;
    testSetUpNewPartitions(segmentManager, false);

    // 2 partitions commit segment
    for (int partitionGroupId = 0; partitionGroupId < 2; partitionGroupId++) {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionGroupId, 0, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(segmentName);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    }
    testSetUpNewPartitions(segmentManager, false);

    // Increase number of partitions form 4 to 6
    segmentManager._numPartitions = 6;
    testSetUpNewPartitions(segmentManager, false);

    // No-op
    testSetUpNewPartitions(segmentManager, false);

    // Reduce number of instances to 1 (illegal because it is less than number of replicas)
    segmentManager._numInstances = 1;
    segmentManager.makeConsumingInstancePartitions();

    // No-op
    testSetUpNewPartitions(segmentManager, false);

    // Increase number of partitions form 6 to 8 (should fail)
    segmentManager._numPartitions = 8;
    testSetUpNewPartitions(segmentManager, true);

    // Should fail again
    testSetUpNewPartitions(segmentManager, true);

    // Increase number of instances back to 5 and allow fixing segments
    segmentManager._numInstances = 5;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._exceededMaxSegmentCompletionTime = true;

    // Should succeed
    testSetUpNewPartitions(segmentManager, false);
  }

  private void testSetUpNewPartitions(FakePinotLLCRealtimeSegmentManager segmentManager, boolean expectException) {
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    Map<String, Map<String, String>> oldInstanceStatesMap = cloneInstanceStatesMap(instanceStatesMap);
    Map<String, SegmentZKMetadata> segmentZKMetadataMap = segmentManager._segmentZKMetadataMap;
    Map<String, SegmentZKMetadata> oldSegmentZKMetadataMap = cloneSegmentZKMetadataMap(segmentZKMetadataMap);

    try {
      segmentManager.ensureAllPartitionsConsuming();
    } catch (IllegalStateException e) {
      assertTrue(expectException);
      // Restore the old instance states map
      segmentManager._idealState.getRecord().setMapFields(oldInstanceStatesMap);
      return;
    }

    // Check that instance states and ZK metadata remain the same for existing segments
    int oldNumPartitions = 0;
    for (Map.Entry<String, Map<String, String>> entry : oldInstanceStatesMap.entrySet()) {
      String segmentName = entry.getKey();
      assertTrue(instanceStatesMap.containsKey(segmentName));
      assertEquals(instanceStatesMap.get(segmentName), entry.getValue());
      assertTrue(oldSegmentZKMetadataMap.containsKey(segmentName));
      assertTrue(segmentZKMetadataMap.containsKey(segmentName));
      assertEquals(segmentZKMetadataMap.get(segmentName), oldSegmentZKMetadataMap.get(segmentName));
      oldNumPartitions = Math.max(oldNumPartitions, new LLCSegmentName(segmentName).getPartitionGroupId() + 1);
    }

    // Check that for new partition groups, each partition group should have exactly 1 new segment in CONSUMING
    // state, and metadata
    // in IN_PROGRESS state
    Map<Integer, List<String>> partitionGroupIdToSegmentsMap = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> entry : instanceStatesMap.entrySet()) {
      String segmentName = entry.getKey();
      int partitionGroupId = new LLCSegmentName(segmentName).getPartitionGroupId();
      partitionGroupIdToSegmentsMap.computeIfAbsent(partitionGroupId, k -> new ArrayList<>()).add(segmentName);
    }
    for (int partitionGroupId = oldNumPartitions; partitionGroupId < segmentManager._numPartitions;
        partitionGroupId++) {
      List<String> segments = partitionGroupIdToSegmentsMap.get(partitionGroupId);
      assertEquals(segments.size(), 1);
      String segmentName = segments.get(0);
      assertFalse(oldInstanceStatesMap.containsKey(segmentName));
      Map<String, String> instanceStateMap = instanceStatesMap.get(segmentName);
      assertEquals(instanceStateMap.size(), segmentManager._numReplicas);
      for (String state : instanceStateMap.values()) {
        assertEquals(state, SegmentStateModel.CONSUMING);
      }
      // NOTE: Old segment ZK metadata might exist when previous round failed due to not enough instances
      assertTrue(segmentZKMetadataMap.containsKey(segmentName));
      SegmentZKMetadata segmentZKMetadata = segmentZKMetadataMap.get(segmentName);
      assertEquals(segmentZKMetadata.getStatus(), Status.IN_PROGRESS);
      assertEquals(segmentZKMetadata.getStartOffset(), PARTITION_OFFSET.toString());
      assertEquals(segmentZKMetadata.getCreationTime(), CURRENT_TIME_MS);
    }
  }

  private Map<String, Map<String, String>> cloneInstanceStatesMap(Map<String, Map<String, String>> instanceStatesMap) {
    Map<String, Map<String, String>> clone = new TreeMap<>();
    for (Map.Entry<String, Map<String, String>> entry : instanceStatesMap.entrySet()) {
      clone.put(entry.getKey(), new TreeMap<>(entry.getValue()));
    }
    return clone;
  }

  private Map<String, SegmentZKMetadata> cloneSegmentZKMetadataMap(
      Map<String, SegmentZKMetadata> segmentZKMetadataMap) {
    Map<String, SegmentZKMetadata> clone = new HashMap<>();
    for (Map.Entry<String, SegmentZKMetadata> entry : segmentZKMetadataMap.entrySet()) {
      clone.put(entry.getKey(), new SegmentZKMetadata(new ZNRecord(entry.getValue().toZNRecord())));
    }
    return clone;
  }

  /// Tests that we can repair all invalid scenarios during segment completion.
  ///
  /// Segment completion takes place in 3 steps:
  /// 1. Update committing segment ZK metadata to status DONE
  /// 2. Create new segment ZK metadata with status IN_PROGRESS
  /// 3. Update ideal state (change committing segment state to ONLINE and create new segment with state CONSUMING)
  ///
  /// If a failure happens before step 1 or after step 3, we do not need to fix it.
  /// If a failure happens after step 1 is done and before step 3 completes, we will be left in an incorrect state, and
  /// should be able to fix it.
  ///
  /// Scenarios:
  /// 1. Step 3 failed - we will find new segment ZK metadata IN_PROGRESS but no segment in ideal state
  /// Correction: create new CONSUMING segment in ideal state, update previous CONSUMING segment (if exists) in ideal
  /// state to ONLINE
  ///
  /// 2. Step 2 failed - we will find segment ZK metadata DONE but ideal state CONSUMING
  /// Correction: create new segment ZK metadata with state IN_PROGRESS, create new CONSUMING segment in ideal state,
  /// update previous CONSUMING segment (if exists) in ideal state to ONLINE
  ///
  /// 3. All replicas of the new segment are OFFLINE
  /// Correction: create new segment ZK metadata with state IN_PROGRESS and consume from the previous start offset,
  /// create new CONSUMING segment in ideal state.
  ///
  /// 4. MaxSegmentCompletionTime: Segment completion has 5 minutes to retry and complete between steps 1 and 3.
  /// Correction: Do not correct the segments before the allowed time for segment completion
  ///
  /// End-of-shard case:
  /// Additionally, shards of some streams may be detected as reached end-of-life when committing.
  /// In such cases, step 2 is skipped, and step 3 is done partially (change committing segment state to ONLINE
  /// but don't create new segment with state CONSUMING)
  ///
  /// Scenarios:
  /// 1. Step 3 failed - we will find segment ZK metadata DONE, but ideal state CONSUMING
  /// Correction: Since shard has ended, do not create new segment ZK metadata, or new entry in ideal state.
  /// Simply update CONSUMING segment in ideal state to ONLINE
  ///
  /// 2. Shard which has reached EOL detected - we will find segment ZK metadata DONE and ideal state ONLINE
  /// Correction: No repair needed. Acceptable case.
  @Test
  public void testRepairs() {
    // Set up a new table with 2 replicas, 5 instances, 4 partitions
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Remove the CONSUMING segment from the ideal state for partition group 0 (step 3 failed)
    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, null);
    testRepairs(segmentManager, List.of());

    // Remove the CONSUMING segment from the ideal state and segment ZK metadata map for partition group 0 (step 2
    // failed)
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, null);
    assertNotNull(segmentManager._segmentZKMetadataMap.remove(consumingSegment));
    testRepairs(segmentManager, List.of());

    // 2 partitions commit segment
    for (int partitionGroupId = 0; partitionGroupId < 2; partitionGroupId++) {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionGroupId, 0, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(segmentName);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    }

    // Remove the CONSUMING segment from the ideal state for partition group 0 (step 3 failed)
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String latestCommittedSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, latestCommittedSegment);
    testRepairs(segmentManager, List.of());

    // Remove the CONSUMING segment from the ideal state and segment ZK metadata map for partition group 0 (step 2
    // failed)
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, latestCommittedSegment);
    assertNotNull(segmentManager._segmentZKMetadataMap.remove(consumingSegment));
    testRepairs(segmentManager, List.of());

    /*
      Test all replicas of the new segment are OFFLINE
     */

    // Set up a new table with 2 replicas, 5 instances, 4 partitions
    segmentManager = new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Turn all the replicas for the CONSUMING segment to OFFLINE for partition group 0
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    turnNewConsumingSegmentOffline(instanceStatesMap, consumingSegment);
    testRepairs(segmentManager, List.of());

    // Turn all the replicas for the CONSUMING segment to OFFLINE for partition group 0 again
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    turnNewConsumingSegmentOffline(instanceStatesMap, consumingSegment);
    testRepairs(segmentManager, List.of());

    // 2 partitions commit segment
    for (int partitionGroupId = 0; partitionGroupId < 2; partitionGroupId++) {
      // Sequence number is 2 for partition group 0 because segment 0 and 1 are OFFLINE
      int sequenceNumber = partitionGroupId == 0 ? 2 : 0;
      String segmentName =
          new LLCSegmentName(RAW_TABLE_NAME, partitionGroupId, sequenceNumber, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(segmentName);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    }

    // Remove the CONSUMING segment from the ideal state for partition group 0 (step 3 failed)
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 3, CURRENT_TIME_MS).getSegmentName();
    latestCommittedSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 2, CURRENT_TIME_MS).getSegmentName();
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, latestCommittedSegment);
    testRepairs(segmentManager, List.of());

    // Remove the CONSUMING segment from the ideal state and segment ZK metadata map for partition group 0 (step 2
    // failed)
    removeNewConsumingSegment(instanceStatesMap, consumingSegment, latestCommittedSegment);
    assertNotNull(segmentManager._segmentZKMetadataMap.remove(consumingSegment));
    testRepairs(segmentManager, List.of());

    // Turn all the replicas for the CONSUMING segment to OFFLINE for partition group 0
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 3, CURRENT_TIME_MS).getSegmentName();
    turnNewConsumingSegmentOffline(instanceStatesMap, consumingSegment);
    testRepairs(segmentManager, List.of());

    // Turn all the replicas for the CONSUMING segment to OFFLINE for partition group 0 again
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 4, CURRENT_TIME_MS).getSegmentName();
    turnNewConsumingSegmentOffline(instanceStatesMap, consumingSegment);
    testRepairs(segmentManager, List.of());

    /*
     * End of shard cases
     */
    // 1 reached end of shard.
    List<StreamMetadata> streamMetadataListWithout1 =
        segmentManager.getNewStreamMetadataList(segmentManager._streamConfigs, List.of(),
            mock(IdealState.class));
    // Remove partition 1 from the first stream's metadata
    StreamMetadata origSm = streamMetadataListWithout1.get(0);
    List<PartitionGroupMetadata> filteredPgList = new ArrayList<>(origSm.getPartitionGroupMetadataList());
    filteredPgList.remove(1);
    segmentManager._streamMetadataList = List.of(
        new StreamMetadata(origSm.getStreamConfig(), origSm.getNumPartitions(), filteredPgList));
    // noop
    testRepairs(segmentManager, List.of());

    // 1 commits segment - should not create new metadata or CONSUMING segment
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 1, 1, CURRENT_TIME_MS).getSegmentName();
    String startOffset = segmentManager._segmentZKMetadataMap.get(segmentName).getStartOffset();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(segmentName,
        new LongMsgOffset(Long.parseLong(startOffset) + NUM_DOCS).toString());
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    // ONLINE in IS and metadata DONE, but end of shard (not present in partition group list), so don't repair
    testRepairs(segmentManager, Lists.newArrayList(1));

    // make the last ONLINE segment of the shard as CONSUMING (failed between step1 and 3)
    consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 1, 1, CURRENT_TIME_MS).getSegmentName();
    turnNewConsumingSegmentConsuming(instanceStatesMap, consumingSegment);

    // makes the IS to ONLINE, but creates no new entries, because end of shard.
    testRepairs(segmentManager, Lists.newArrayList(1));
  }

  @Test
  public void testPartialOfflineReplicaRepair() {
    // Set up a new table with 3 replicas, 5 instances, 2 partitions
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, true);
    setUpNewTable(segmentManager, 3, 5, 2);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Turn one replica OFFLINE for the CONSUMING segment in partition group 0 (simulating issue #11314)
    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    assertEquals(consumingSegmentInstanceStateMap.size(), 3);

    // Find the first instance and mark it OFFLINE
    String offlineInstance = consumingSegmentInstanceStateMap.keySet().iterator().next();
    assertEquals(consumingSegmentInstanceStateMap.get(offlineInstance), SegmentStateModel.CONSUMING);
    consumingSegmentInstanceStateMap.put(offlineInstance, SegmentStateModel.OFFLINE);

    // Verify we have mixed state: 2 CONSUMING, 1 OFFLINE
    long consumingCount =
        consumingSegmentInstanceStateMap.values().stream().filter(s -> s.equals(SegmentStateModel.CONSUMING)).count();
    long offlineCount =
        consumingSegmentInstanceStateMap.values().stream().filter(s -> s.equals(SegmentStateModel.OFFLINE)).count();
    assertEquals(consumingCount, 2);
    assertEquals(offlineCount, 1);

    // Run repair - should set the OFFLINE replica back to CONSUMING
    segmentManager._exceededMaxSegmentCompletionTime = true;
    segmentManager.ensureAllPartitionsConsuming();

    // Verify all replicas are now CONSUMING
    consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.CONSUMING));
    assertEquals(consumingSegmentInstanceStateMap.size(), 3);
    assertEquals(consumingSegmentInstanceStateMap.get(offlineInstance), SegmentStateModel.CONSUMING);
  }

  @Test
  public void testEnsureAllPartitionsConsumingRetryAddsSegmentsCreatedByEarlierAttempt() {
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager(controllerMetrics);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Partition 0: step 1 of the segment commit is done, but the segment is still CONSUMING in IdealState
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    SegmentZKMetadata committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    committingSegmentZKMetadata.setStatus(Status.DONE);
    committingSegmentZKMetadata.setEndOffset(NEXT_OFFSET);
    segmentManager._segmentsExceedingMaxSegmentCompletionTime.add(committingSegment);
    // Partition 1: all replicas of the consuming segment are OFFLINE
    String offlineSegment = new LLCSegmentName(RAW_TABLE_NAME, 1, 0, CURRENT_TIME_MS).getSegmentName();
    instanceStatesMap.get(offlineSegment).replaceAll((instance, state) -> SegmentStateModel.OFFLINE);
    // Partition 4: a new partition of the stream
    segmentManager._numPartitions = 5;

    // The first attempt creates the new segments, but its IdealState write fails
    Map<String, Boolean> newSegmentsCreated = new HashMap<>();
    runFailedEnsureAllPartitionsConsumingAttempt(segmentManager, newSegmentsCreated);
    String newSegment0 = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String newSegment1 = new LLCSegmentName(RAW_TABLE_NAME, 1, 1, CURRENT_TIME_MS).getSegmentName();
    String newSegment4 = new LLCSegmentName(RAW_TABLE_NAME, 4, 0, CURRENT_TIME_MS).getSegmentName();

    // The retry starts from the unchanged IdealState. It must add the new segments right away instead of waiting for
    // them to exceed the max segment completion time.
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs,
        segmentManager._idealState, getStreamMetadataList(segmentManager), null, newSegmentsCreated);
    assertEquals(segmentManager._segmentZKMetadataMap.keySet().stream()
            .filter(segment -> Set.of(0, 1, 4).contains(new LLCSegmentName(segment).getPartitionGroupId()))
            .collect(Collectors.toSet()),
        Set.of(committingSegment, newSegment0, offlineSegment, newSegment1, newSegment4));
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
    assertEquals(new HashSet<>(instanceStatesMap.get(newSegment0).values()), Set.of(SegmentStateModel.CONSUMING));
    assertEquals(new HashSet<>(instanceStatesMap.get(offlineSegment).values()), Set.of(SegmentStateModel.OFFLINE));
    assertEquals(new HashSet<>(instanceStatesMap.get(newSegment1).values()), Set.of(SegmentStateModel.CONSUMING));
    assertEquals(new HashSet<>(instanceStatesMap.get(newSegment4).values()), Set.of(SegmentStateModel.CONSUMING));
    verify(controllerMetrics, never()).addMeteredTableValue(REALTIME_TABLE_NAME, ControllerMeter.LLC_STREAM_DATA_LOSS,
        1L);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testEnsureAllPartitionsConsumingAddsSegmentsCreatedByAttemptWithFailedIdealStateWrite() {
    PinotHelixResourceManager resourceManager = FakePinotLLCRealtimeSegmentManager.createMockedResourceManager();
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager(resourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    SegmentZKMetadata committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    committingSegmentZKMetadata.setStatus(Status.DONE);
    committingSegmentZKMetadata.setEndOffset(NEXT_OFFSET);
    segmentManager._segmentsExceedingMaxSegmentCompletionTime.add(committingSegment);

    // The first IdealState write fails because another controller uploads a segment in the meantime
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(resourceManager.getHelixZkManager().getHelixDataAccessor()).thenReturn(dataAccessor);
    when(dataAccessor.keyBuilder()).thenReturn(new PropertyKey.Builder(CLUSTER_NAME));
    when(dataAccessor.getProperty(any(PropertyKey.class))).thenAnswer(
        invocation -> HelixHelper.cloneIdealState(segmentManager._idealState));
    BaseDataAccessor<ZNRecord> baseDataAccessor = mock(BaseDataAccessor.class);
    when(dataAccessor.getBaseDataAccessor()).thenReturn(baseDataAccessor);
    String uploadedSegment = "uploadedSegment";
    AtomicInteger numWrites = new AtomicInteger();
    when(baseDataAccessor.set(anyString(), any(ZNRecord.class), anyInt(), anyInt())).thenAnswer(invocation -> {
      if (numWrites.getAndIncrement() == 0) {
        segmentManager._idealState.getRecord().getMapFields()
            .put(uploadedSegment, Map.of(Helix.PREFIX_OF_SERVER_INSTANCE + 0, SegmentStateModel.ONLINE));
        return false;
      }
      segmentManager._idealState = new IdealState(invocation.<ZNRecord>getArgument(1));
      return true;
    });

    // The retry adds the new segment created by the first attempt right away, and keeps the uploaded segment
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs, null);
    assertEquals(numWrites.get(), 2);
    String newSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    assertEquals(segmentManager._segmentZKMetadataMap.keySet().stream()
        .filter(segment -> new LLCSegmentName(segment).getPartitionGroupId() == 0)
        .collect(Collectors.toSet()), Set.of(committingSegment, newSegment));
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
    assertEquals(new HashSet<>(instanceStatesMap.get(newSegment).values()), Set.of(SegmentStateModel.CONSUMING));
    assertTrue(instanceStatesMap.containsKey(uploadedSegment));
  }

  @DataProvider
  public Object[][] reverseLLCSegments() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "reverseLLCSegments")
  public void testEnsureAllPartitionsConsumingRetryKeepsSegmentAddedByAnotherController(boolean reverseLLCSegments) {
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager(controllerMetrics);
    setUpNewTable(segmentManager, 2, 5, 4);
    // Lists the segments in both orders across the test runs, as the segments with the same sequence number below
    // must be resolved the same way in either order
    segmentManager._reverseLLCSegments = reverseLLCSegments;
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    SegmentZKMetadata committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    committingSegmentZKMetadata.setStatus(Status.DONE);
    committingSegmentZKMetadata.setEndOffset(NEXT_OFFSET);
    segmentManager._segmentsExceedingMaxSegmentCompletionTime.add(committingSegment);

    // The first attempt creates a new segment, but its IdealState write fails
    Map<String, Boolean> newSegmentsCreated = new HashMap<>();
    runFailedEnsureAllPartitionsConsumingAttempt(segmentManager, newSegmentsCreated);
    String newSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();

    // Meanwhile, another controller, e.g. the previous lead controller, creates its own new segment with the same
    // sequence number and adds it to the IdealState first
    String otherNewSegment =
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS - TimeUnit.MINUTES.toMillis(1)).getSegmentName();
    segmentManager.persistSegmentZKMetadata(REALTIME_TABLE_NAME, new SegmentZKMetadata(
        new ZNRecord(segmentManager._segmentZKMetadataMap.get(newSegment).toZNRecord(), otherNewSegment)), -1);
    Map<String, String> otherNewSegmentInstanceStateMap = new TreeMap<>();
    for (String instance : instanceStatesMap.get(committingSegment).keySet()) {
      otherNewSegmentInstanceStateMap.put(instance, SegmentStateModel.CONSUMING);
    }
    instanceStatesMap.get(committingSegment).replaceAll((instance, state) -> SegmentStateModel.ONLINE);
    instanceStatesMap.put(otherNewSegment, otherNewSegmentInstanceStateMap);

    // The retry keeps the segment of the other controller instead of adding its own one
    Map<String, Map<String, String>> expectedInstanceStatesMap = cloneInstanceStatesMap(instanceStatesMap);
    Set<String> expectedSegments = new HashSet<>(segmentManager._segmentZKMetadataMap.keySet());
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs,
        segmentManager._idealState, getStreamMetadataList(segmentManager), null, newSegmentsCreated);
    assertEquals(instanceStatesMap, expectedInstanceStatesMap);
    assertEquals(segmentManager._segmentZKMetadataMap.keySet(), expectedSegments);
    verify(controllerMetrics, never()).addMeteredTableValue(REALTIME_TABLE_NAME, ControllerMeter.LLC_STREAM_DATA_LOSS,
        1L);
  }

  @Test
  public void testEnsureAllPartitionsConsumingRetryReportsDataLossWhenReplacedSegmentGoesOffline() {
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager(controllerMetrics);
    setUpNewTable(segmentManager, 2, 5, 4);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    SegmentZKMetadata committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    committingSegmentZKMetadata.setStatus(Status.DONE);
    committingSegmentZKMetadata.setEndOffset(NEXT_OFFSET);
    segmentManager._segmentsExceedingMaxSegmentCompletionTime.add(committingSegment);

    Map<String, Boolean> newSegmentsCreated = new HashMap<>();
    runFailedEnsureAllPartitionsConsumingAttempt(segmentManager, newSegmentsCreated);

    // All replicas of the segment being replaced go OFFLINE before the retry
    instanceStatesMap.get(committingSegment).replaceAll((instance, state) -> SegmentStateModel.OFFLINE);
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs,
        segmentManager._idealState, getStreamMetadataList(segmentManager), null, newSegmentsCreated);
    String newSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    assertEquals(new HashSet<>(instanceStatesMap.get(newSegment).values()), Set.of(SegmentStateModel.CONSUMING));
    verify(controllerMetrics).addMeteredTableValue(REALTIME_TABLE_NAME, ControllerMeter.LLC_STREAM_DATA_LOSS, 1L);
  }

  /// Runs ensureAllPartitionsConsuming on a copy of the IdealState, as an attempt whose IdealState write fails.
  private void runFailedEnsureAllPartitionsConsumingAttempt(FakePinotLLCRealtimeSegmentManager segmentManager,
      Map<String, Boolean> newSegmentsCreated) {
    IdealState failedAttemptIdealState = new IdealState(REALTIME_TABLE_NAME);
    failedAttemptIdealState.getRecord()
        .setMapFields(cloneInstanceStatesMap(segmentManager._idealState.getRecord().getMapFields()));
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs,
        failedAttemptIdealState, getStreamMetadataList(segmentManager), null, newSegmentsCreated);
  }

  private List<StreamMetadata> getStreamMetadataList(FakePinotLLCRealtimeSegmentManager segmentManager) {
    return segmentManager.getNewStreamMetadataList(segmentManager._streamConfigs, List.of(), mock(IdealState.class));
  }

  @Test
  public void testPartialOfflineReplicaRepairDisabled() {
    // Set up a new table with 3 replicas, 5 instances, 2 partitions
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    // Create segment manager with partial repair DISABLED
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, false);
    setUpNewTable(segmentManager, 3, 5, 2);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Turn one replica OFFLINE for the CONSUMING segment in partition group 0
    String consumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);

    String offlineInstance = consumingSegmentInstanceStateMap.keySet().iterator().next();
    consumingSegmentInstanceStateMap.put(offlineInstance, SegmentStateModel.OFFLINE);

    // Store old state
    Map<String, Map<String, String>> oldInstanceStatesMap = cloneInstanceStatesMap(instanceStatesMap);

    // Run repair - should NOT change anything since the feature is disabled
    segmentManager._exceededMaxSegmentCompletionTime = true;
    segmentManager.ensureAllPartitionsConsuming();

    // Verify the OFFLINE replica is still OFFLINE (no repair)
    consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertEquals(consumingSegmentInstanceStateMap.get(offlineInstance), SegmentStateModel.OFFLINE);
    assertEquals(oldInstanceStatesMap.get(consumingSegment), consumingSegmentInstanceStateMap);
  }

  /// Removes the new CONSUMING segment and sets the latest committed (ONLINE) segment to CONSUMING if exists in the
  /// ideal state.
  private void removeNewConsumingSegment(Map<String, Map<String, String>> instanceStatesMap, String consumingSegment,
      @Nullable String latestCommittedSegment) {
    // Consuming segment should have all instances in CONSUMING state
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.remove(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    assertEquals(new HashSet<>(consumingSegmentInstanceStateMap.values()),
        Set.of(SegmentStateModel.CONSUMING));

    if (latestCommittedSegment != null) {
      Map<String, String> latestCommittedSegmentInstanceStateMap = instanceStatesMap.get(latestCommittedSegment);
      assertNotNull(latestCommittedSegmentInstanceStateMap);
      for (Map.Entry<String, String> entry : latestCommittedSegmentInstanceStateMap.entrySet()) {
        // Latest committed segment should have all instances in ONLINE state
        assertEquals(entry.getValue(), SegmentStateModel.ONLINE);
        entry.setValue(SegmentStateModel.CONSUMING);
      }
    }
  }

  /// Turns all instances for the new CONSUMING segment to OFFLINE in the ideal state.
  private void turnNewConsumingSegmentOffline(Map<String, Map<String, String>> instanceStatesMap,
      String consumingSegment) {
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    for (Map.Entry<String, String> entry : consumingSegmentInstanceStateMap.entrySet()) {
      // Consuming segment should have all instances in CONSUMING state
      assertEquals(entry.getValue(), SegmentStateModel.CONSUMING);
      entry.setValue(SegmentStateModel.OFFLINE);
    }
  }

  /// Turns all instances for the segment to CONSUMING in the ideal state.
  private void turnNewConsumingSegmentConsuming(Map<String, Map<String, String>> instanceStatesMap,
      String consumingSegment) {
    Map<String, String> consumingSegmentInstanceStateMap = instanceStatesMap.get(consumingSegment);
    assertNotNull(consumingSegmentInstanceStateMap);
    for (Map.Entry<String, String> entry : consumingSegmentInstanceStateMap.entrySet()) {
      entry.setValue(SegmentStateModel.CONSUMING);
    }
  }

  private void testRepairs(FakePinotLLCRealtimeSegmentManager segmentManager, List<Integer> shardsEnded) {
    Map<String, Map<String, String>> oldInstanceStatesMap =
        cloneInstanceStatesMap(segmentManager._idealState.getRecord().getMapFields());
    segmentManager._exceededMaxSegmentCompletionTime = false;
    segmentManager.ensureAllPartitionsConsuming();
    verifyNoChangeToOldEntries(segmentManager, oldInstanceStatesMap);
    segmentManager._exceededMaxSegmentCompletionTime = true;
    segmentManager.ensureAllPartitionsConsuming();
    verifyRepairs(segmentManager, shardsEnded);
  }

  /// Verifies that all entries in old ideal state are unchanged in the new ideal state (repair during the segment
  /// completion). There could be new entries in the ideal state if all instances are OFFLINE for the latest segment.
  private void verifyNoChangeToOldEntries(FakePinotLLCRealtimeSegmentManager segmentManager,
      Map<String, Map<String, String>> oldInstanceStatesMap) {
    Map<String, Map<String, String>> newInstanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    for (Map.Entry<String, Map<String, String>> entry : oldInstanceStatesMap.entrySet()) {
      String segmentName = entry.getKey();
      assertTrue(newInstanceStatesMap.containsKey(segmentName));
      assertEquals(newInstanceStatesMap.get(segmentName), entry.getValue());
    }
  }

  private void verifyRepairs(FakePinotLLCRealtimeSegmentManager segmentManager, List<Integer> shardsEnded) {
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();

    // Segments are the same for ideal state and ZK metadata
    assertEquals(instanceStatesMap.keySet(), segmentManager._segmentZKMetadataMap.keySet());

    // Gather the ONLINE/CONSUMING segments for each partition group ordered by sequence number
    List<Map<Integer, String>> partitionGroupIdToSegmentsMap = new ArrayList<>(segmentManager._numPartitions);
    for (int partitionGroupId = 0; partitionGroupId < segmentManager._numPartitions; partitionGroupId++) {
      partitionGroupIdToSegmentsMap.add(new TreeMap<>());
    }
    for (Map.Entry<String, Map<String, String>> entry : instanceStatesMap.entrySet()) {
      String segmentName = entry.getKey();
      Map<String, String> instanceStateMap = entry.getValue();

      // Skip segments with all instances OFFLINE
      if (instanceStateMap.containsValue(SegmentStateModel.ONLINE) || instanceStateMap.containsValue(
          SegmentStateModel.CONSUMING)) {
        LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
        int partitionsId = llcSegmentName.getPartitionGroupId();
        Map<Integer, String> sequenceNumberToSegmentMap = partitionGroupIdToSegmentsMap.get(partitionsId);
        int sequenceNumber = llcSegmentName.getSequenceNumber();
        assertFalse(sequenceNumberToSegmentMap.containsKey(sequenceNumber));
        sequenceNumberToSegmentMap.put(sequenceNumber, segmentName);
      }
    }

    for (int partitionGroupId = 0; partitionGroupId < segmentManager._numPartitions; partitionGroupId++) {
      List<String> segments = new ArrayList<>(partitionGroupIdToSegmentsMap.get(partitionGroupId).values());
      assertFalse(segments.isEmpty());
      int numSegments = segments.size();

      String latestSegment = segments.get(numSegments - 1);

      Map<String, String> instanceStateMap = instanceStatesMap.get(latestSegment);
      if (!shardsEnded.contains(partitionGroupId)) {
        // Latest segment should have CONSUMING instance but no ONLINE instance in ideal state
        assertTrue(instanceStateMap.containsValue(SegmentStateModel.CONSUMING));
        assertFalse(instanceStateMap.containsValue(SegmentStateModel.ONLINE));

        // Latest segment ZK metadata should be IN_PROGRESS
        assertEquals(segmentManager._segmentZKMetadataMap.get(latestSegment).getStatus(), Status.IN_PROGRESS);
        numSegments--;
      }

      for (int i = 0; i < numSegments; i++) {

        String segmentName = segments.get(i);

        // Committed segment should have all instances in ONLINE state
        instanceStateMap = instanceStatesMap.get(segmentName);
        assertEquals(new HashSet<>(instanceStateMap.values()), Set.of(SegmentStateModel.ONLINE));

        // Committed segment ZK metadata should be DONE
        SegmentZKMetadata segmentZKMetadata = segmentManager._segmentZKMetadataMap.get(segmentName);
        assertEquals(segmentZKMetadata.getStatus(), Status.DONE);

        // Verify segment start/end offset
        assertEquals(segmentZKMetadata.getStartOffset(),
            new LongMsgOffset(PARTITION_OFFSET.getOffset() + i * (long) NUM_DOCS).toString());
        if (shardsEnded.contains(partitionGroupId) && ((i + 1) == numSegments)) {
          assertEquals(Long.parseLong(segmentZKMetadata.getEndOffset()),
              Long.parseLong(segmentZKMetadata.getStartOffset()) + NUM_DOCS);
        } else {
          assertEquals(segmentZKMetadata.getEndOffset(),
              segmentManager._segmentZKMetadataMap.get(segments.get(i + 1)).getStartOffset());
        }
      }
    }
  }

  @Test
  public void testCommitSegmentWhenControllerWentThroughGC() {
    // Set up a new table with 2 replicas, 5 instances, 4 partitions
    FakePinotLLCRealtimeSegmentManager segmentManager1 =
        new FakePinotLLCRealtimeSegmentManagerII(FakePinotLLCRealtimeSegmentManagerII.Scenario.ZK_VERSION_CHANGED);
    setUpNewTable(segmentManager1, 2, 5, 4);
    FakePinotLLCRealtimeSegmentManager segmentManager2 =
        new FakePinotLLCRealtimeSegmentManagerII(FakePinotLLCRealtimeSegmentManagerII.Scenario.METADATA_STATUS_CHANGED);
    setUpNewTable(segmentManager2, 2, 5, 4);

    // Commit a segment for partition group 0
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    try {
      segmentManager1.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager2.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
  }

  @Test
  public void testCommitSegmentFile()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String segmentFileName = SegmentCompletionUtils.generateTmpSegmentFileName(segmentName);
    File segmentFile = new File(tableDir, segmentFileName);
    FileUtils.write(segmentFile, "temporary file contents");

    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    String segmentLocation = SCHEME + tableDir + "/" + segmentFileName;
    CommittingSegmentDescriptor committingSegmentDescriptor =
        new CommittingSegmentDescriptor(segmentName, PARTITION_OFFSET.toString(), 0, segmentLocation);
    segmentManager.commitSegmentFile(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    Assert.assertEquals(committingSegmentDescriptor.getSegmentLocation(),
        URIUtils.getUri(tableDir.toString(), URIUtils.encode(segmentName)).toString());
    assertFalse(segmentFile.exists());
  }

  @Test
  public void testSegmentAlreadyThereAndExtraneousFilesDeleted()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String otherSegmentName = new LLCSegmentName(RAW_TABLE_NAME, 1, 0, CURRENT_TIME_MS).getSegmentName();
    String segmentFileName = SegmentCompletionUtils.generateTmpSegmentFileName(segmentName);
    String extraSegmentFileName = SegmentCompletionUtils.generateTmpSegmentFileName(segmentName);
    String otherSegmentFileName = SegmentCompletionUtils.generateTmpSegmentFileName(otherSegmentName);
    File segmentFile = new File(tableDir, segmentFileName);
    File extraSegmentFile = new File(tableDir, extraSegmentFileName);
    File otherSegmentFile = new File(tableDir, otherSegmentFileName);
    FileUtils.write(segmentFile, "temporary file contents");
    FileUtils.write(extraSegmentFile, "temporary file contents");
    FileUtils.write(otherSegmentFile, "temporary file contents");

    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    String segmentLocation = SCHEME + tableDir + "/" + segmentFileName;
    CommittingSegmentDescriptor committingSegmentDescriptor =
        new CommittingSegmentDescriptor(segmentName, PARTITION_OFFSET.toString(), 0, segmentLocation);
    segmentManager.commitSegmentFile(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    Assert.assertEquals(committingSegmentDescriptor.getSegmentLocation(),
        URIUtils.getUri(tableDir.toString(), URIUtils.encode(segmentName)).toString());
    assertFalse(segmentFile.exists());
    assertFalse(extraSegmentFile.exists());
    assertTrue(otherSegmentFile.exists());
  }

  private CommittingSegmentDescriptor commitSegmentWithMetadataTar(String segmentName, File segmentFile,
      File tableDir, String metadataTarLocation)
      throws Exception {
    FileUtils.write(segmentFile, "temporary file contents");
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    CommittingSegmentDescriptor descriptor = new CommittingSegmentDescriptor(segmentName,
        PARTITION_OFFSET.toString(), 0, SCHEME + tableDir + "/" + segmentFile.getName());
    descriptor.setMetadataTarLocation(metadataTarLocation);
    segmentManager.commitSegmentFile(REALTIME_TABLE_NAME, descriptor);
    return descriptor;
  }

  @Test
  public void testCommitSegmentFileMovesMetadataTar()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    File metadataTmp = new File(tableDir,
        SegmentCompletionUtils.generateTmpSegmentFileName(segmentName + Constants.METADATA_TAR_GZ_FILE_EXT));
    FileUtils.write(metadataTmp, "metadata tar contents");

    File finalSidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    try {
      commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, SCHEME + metadataTmp.getPath());

      assertFalse(metadataTmp.exists());
      assertTrue(finalSidecar.exists());
      Assert.assertEquals(FileUtils.readFileToString(finalSidecar, "UTF-8"), "metadata tar contents");
    } finally {
      // Tests share the table dir; do not leak files into other tests
      FileUtils.deleteQuietly(metadataTmp);
      FileUtils.deleteQuietly(finalSidecar);
    }
  }

  @Test
  public void testCommitSegmentFileDeletesStaleMetadataTarTmpFiles()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String otherSegmentName = new LLCSegmentName(RAW_TABLE_NAME, 1, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    File staleTmp = new File(tableDir,
        SegmentCompletionUtils.generateTmpSegmentFileName(segmentName + Constants.METADATA_TAR_GZ_FILE_EXT));
    File otherTmp = new File(tableDir,
        SegmentCompletionUtils.generateTmpSegmentFileName(otherSegmentName + Constants.METADATA_TAR_GZ_FILE_EXT));
    FileUtils.write(staleTmp, "stale contents");
    FileUtils.write(otherTmp, "other segment contents");

    try {
      commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, null);

      assertFalse(staleTmp.exists());
      assertTrue(otherTmp.exists());
    } finally {
      FileUtils.deleteQuietly(staleTmp);
      FileUtils.deleteQuietly(otherTmp);
    }
  }

  @Test
  public void testCommitSegmentFileSucceedsWhenMetadataTarIsMissing()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    String missingTmp = SCHEME + tableDir + "/"
        + SegmentCompletionUtils.generateTmpSegmentFileName(segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);

    CommittingSegmentDescriptor descriptor =
        commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, missingTmp);

    Assert.assertEquals(descriptor.getSegmentLocation(),
        URIUtils.getUri(tableDir.toString(), URIUtils.encode(segmentName)).toString());
    assertFalse(new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT).exists());
  }

  @Test
  public void testCommitSegmentFileDropsPreviousMetadataTarWhenNoneUploaded()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    // Left by an earlier attempt that published its files and then failed the ZK metadata commit.
    File previousSidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(previousSidecar, "previous build metadata");
    try {
      commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, null);

      assertFalse(previousSidecar.exists());
    } finally {
      FileUtils.deleteQuietly(previousSidecar);
    }
  }

  @Test
  public void testCommitSegmentFileDropsPreviousMetadataTarWhenMoveFails()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    File previousSidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(previousSidecar, "previous build metadata");
    String missingTmp = SCHEME + tableDir + "/"
        + SegmentCompletionUtils.generateTmpSegmentFileName(segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    try {
      commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, missingTmp);

      assertFalse(previousSidecar.exists());
    } finally {
      FileUtils.deleteQuietly(previousSidecar);
    }
  }

  @Test
  public void testCommitSegmentFileReplacesPreviousMetadataTar()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    File finalSidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(finalSidecar, "previous build metadata");
    File metadataTmp = new File(tableDir,
        SegmentCompletionUtils.generateTmpSegmentFileName(segmentName + Constants.METADATA_TAR_GZ_FILE_EXT));
    FileUtils.write(metadataTmp, "new build metadata");
    try {
      commitSegmentWithMetadataTar(segmentName, segmentFile, tableDir, SCHEME + metadataTmp.getPath());

      Assert.assertEquals(FileUtils.readFileToString(finalSidecar, "UTF-8"), "new build metadata");
    } finally {
      FileUtils.deleteQuietly(metadataTmp);
      FileUtils.deleteQuietly(finalSidecar);
    }
  }

  @Test
  public void testMoveSegmentFileDropsPreviousMetadataTar()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    File segmentFile = new File(tableDir, SegmentCompletionUtils.generateTmpSegmentFileName(segmentName));
    FileUtils.write(segmentFile, "segment contents");
    // The deep store repair path (uploadToDeepStoreIfMissing) replaces the segment file through moveSegmentFile without
    // going through commitSegmentFile, so the previous sidecar must be dropped there too.
    File previousSidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(previousSidecar, "previous build metadata");
    try {
      FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
      segmentManager.moveSegmentFile(RAW_TABLE_NAME, segmentName, SCHEME + segmentFile.getPath(),
          PinotFSFactory.create("file"));

      assertFalse(previousSidecar.exists());
      assertTrue(new File(tableDir, segmentName).exists());
    } finally {
      FileUtils.deleteQuietly(segmentFile);
      FileUtils.deleteQuietly(previousSidecar);
    }
  }

  @Test
  public void testMoveSegmentFileFailsWhenSidecarExistsCheckThrows()
      throws Exception {
    PinotFS pinotFS = mock(PinotFS.class);
    when(pinotFS.exists(any(URI.class))).thenThrow(new IOException("exists failed"));
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mock(PinotHelixResourceManager.class), controllerMetrics);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();

    IOException e = Assert.expectThrows(IOException.class,
        () -> segmentManager.moveSegmentFile(RAW_TABLE_NAME, segmentName, SCHEME + "/tmp/tmpSegment", pinotFS));

    // The segment file must not be replaced while the previous sidecar could not be ruled out.
    verify(pinotFS, never()).move(any(URI.class), any(URI.class), anyBoolean());
    assertTrue(e.getMessage().contains(segmentName));
    assertEquals(e.getCause().getMessage(), "exists failed");
    verify(controllerMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        ControllerMeter.REALTIME_METADATA_TAR_INVALIDATE_FAILURE, 1L);
  }

  @Test
  public void testMoveSegmentFileFailsWhenSidecarDeleteReturnsFalse()
      throws Exception {
    PinotFS pinotFS = mock(PinotFS.class);
    when(pinotFS.exists(any(URI.class))).thenReturn(true);
    when(pinotFS.delete(any(URI.class), anyBoolean())).thenReturn(false);
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mock(PinotHelixResourceManager.class), controllerMetrics);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();

    IOException e = Assert.expectThrows(IOException.class,
        () -> segmentManager.moveSegmentFile(RAW_TABLE_NAME, segmentName, SCHEME + "/tmp/tmpSegment", pinotFS));

    verify(pinotFS, never()).move(any(URI.class), any(URI.class), anyBoolean());
    verify(pinotFS).delete(any(URI.class), eq(true));
    assertTrue(e.getMessage().contains(segmentName));
    verify(controllerMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        ControllerMeter.REALTIME_METADATA_TAR_INVALIDATE_FAILURE, 1L);
  }

  @Test
  public void testMoveSegmentFileFailsWhenSidecarDeleteThrows()
      throws Exception {
    PinotFS pinotFS = mock(PinotFS.class);
    when(pinotFS.exists(any(URI.class))).thenReturn(true);
    when(pinotFS.delete(any(URI.class), anyBoolean())).thenThrow(new IOException("delete failed"));
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mock(PinotHelixResourceManager.class), controllerMetrics);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();

    IOException e = Assert.expectThrows(IOException.class,
        () -> segmentManager.moveSegmentFile(RAW_TABLE_NAME, segmentName, SCHEME + "/tmp/tmpSegment", pinotFS));

    verify(pinotFS, never()).move(any(URI.class), any(URI.class), anyBoolean());
    assertTrue(e.getMessage().contains(segmentName));
    assertEquals(e.getCause().getMessage(), "delete failed");
    verify(controllerMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        ControllerMeter.REALTIME_METADATA_TAR_INVALIDATE_FAILURE, 1L);
  }

  @Test
  public void testStopSegmentManager()
      throws Exception {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numReplicas = 2;
    segmentManager.makeTableConfig();
    segmentManager._numInstances = 5;
    segmentManager.makeConsumingInstancePartitions();
    segmentManager._numPartitions = 4;
    segmentManager.stop();

    // All operations should fail after stopping the segment manager
    try {
      segmentManager.setUpNewTable(segmentManager._tableConfig, new IdealState(REALTIME_TABLE_NAME));
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager.commitSegmentFile(REALTIME_TABLE_NAME, mock(CommittingSegmentDescriptor.class));
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, mock(CommittingSegmentDescriptor.class));
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager.segmentStoppedConsuming(new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS),
          Helix.PREFIX_OF_SERVER_INSTANCE + 0);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager.reduceSegmentSizeAndReset(new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS), 1000);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
    try {
      segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs, null);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }
  }

  @Test
  public void testCommitSegmentMetadata() {
    // Set up a new table with 2 replicas, 5 instances, 4 partition
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 4);

    // Test case 1: segment location with vip format.
    // Commit a segment for partition group 0
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    SegmentZKMetadata segmentZKMetadata =
        segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, committingSegment, null);
    Assert.assertEquals(segmentZKMetadata.getDownloadUrl(), SEGMENT_LOCATION_PREFIX + committingSegment);

    // Test case 2: segment location with peer format: peer://segment, verify that an empty string is stored in zk.
    committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String peerSegmentLocation = CommonConstants.Segment.PEER_SEGMENT_DOWNLOAD_SCHEME + "/" + committingSegment;
    committingSegmentDescriptor =
        createCommittingSegmentDescriptor(committingSegment, NEXT_OFFSET, peerSegmentLocation);
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    segmentZKMetadata = segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, committingSegment, null);
    Assert.assertEquals(segmentZKMetadata.getDownloadUrl(), "");
  }

  @DataProvider(name = "terminalCommitModes")
  public Object[][] terminalCommitModes() {
    return new Object[][]{{false}, {true}};
  }

  /// Returns a segment manager whose stream drops the partitions whose latest segment carries the end of partition
  /// group marker, i.e. a provider that cannot verify the end of a closed partition itself but honours the marker.
  private static FakePinotLLCRealtimeSegmentManager newSegmentManagerHonoringEndOfPartitionMarker() {
    return new FakePinotLLCRealtimeSegmentManager() {
      @Override
      List<StreamMetadata> getNewStreamMetadataList(List<StreamConfig> streamConfigs,
          List<PartitionGroupConsumptionStatus> statuses, IdealState idealState) {
        if (statuses.isEmpty()) {
          return super.getNewStreamMetadataList(streamConfigs, statuses, idealState);
        }
        List<PartitionGroupMetadata> partitions = statuses.stream().filter(status -> !status.isEndOfPartitionGroup())
            .map(status -> new PartitionGroupMetadata(status.getPartitionGroupId(), PARTITION_OFFSET)).toList();
        return List.of(new StreamMetadata(streamConfigs.get(0), partitions.size(), partitions));
      }
    };
  }

  private static void commitSegment(FakePinotLLCRealtimeSegmentManager segmentManager,
      CommittingSegmentDescriptor committingSegmentDescriptor, boolean pauseless) {
    if (pauseless) {
      segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
      segmentManager.commitSegmentMetadataToDone(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    } else {
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    }
  }

  private CommittingSegmentDescriptor createCommittingSegmentDescriptorFromReqParams(String segmentName,
      String nextOffset, @Nullable String stopReason, @Nullable Integer stopReasonCode) {
    SegmentCompletionProtocol.Request.Params reqParams = new SegmentCompletionProtocol.Request.Params()
        .withSegmentName(segmentName)
        .withStreamPartitionMsgOffset(nextOffset)
        .withSegmentSizeBytes(SEGMENT_SIZE_IN_BYTES)
        .withSegmentLocation(SEGMENT_LOCATION_PREFIX + segmentName)
        .withReason(stopReason)
        .withReasonCodeParam(stopReasonCode);
    return CommittingSegmentDescriptor.fromSegmentCompletionReqParamsAndMetadata(reqParams, mockSegmentMetadata());
  }

  @Test(dataProvider = "terminalCommitModes")
  public void testCommittedEndOfPartitionStopsEmptySuccessorCommits(boolean pauseless) {
    FakePinotLLCRealtimeSegmentManager segmentManager = newSegmentManagerHonoringEndOfPartitionMarker();
    setUpNewTable(segmentManager, 2, 5, 2);
    segmentManager._streamMetadataList = List.of();
    String terminalSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String otherSegment = new LLCSegmentName(RAW_TABLE_NAME, 1, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor terminalCommit = createCommittingSegmentDescriptorFromReqParams(terminalSegment,
        NEXT_OFFSET, SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
        SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP.getId());
    String terminalSuccessor = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    if (pauseless) {
      segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, terminalCommit);
      assertFalse(segmentManager._segmentZKMetadataMap.containsKey(terminalSuccessor));
      // The marker is recorded at commit start, so it does not depend on commit end repeating the reason code
      terminalCommit.setStopReason(null);
      terminalCommit.setExplicitStopReasonCode(null);
      segmentManager.commitSegmentMetadataToDone(REALTIME_TABLE_NAME, terminalCommit);
    } else {
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, terminalCommit);
    }
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, createCommittingSegmentDescriptor(otherSegment));

    String otherSuccessor = new LLCSegmentName(RAW_TABLE_NAME, 1, 1, CURRENT_TIME_MS).getSegmentName();
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(terminalSuccessor));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(otherSuccessor));
    SegmentZKMetadata persisted = segmentManager._segmentZKMetadataMap.get(terminalSegment);
    List<PartitionGroupConsumptionStatus> recovered = segmentManager.buildPartitionGroupConsumptionStatusFromZKMetadata(
        Map.of(0, new SegmentZKMetadata(persisted.toZNRecord())), segmentManager._streamConfigs);
    assertTrue(recovered.get(0).isEndOfPartitionGroup());
    assertEquals(recovered.get(0).getEndOffset().toString(), terminalCommit.getNextOffset());
  }

  /// Regression for mixed-version controller-first upgrades: a pre-1.4.0 server (before #15563) can send
  /// `reason=endOfPartitionGroup` without `reasonCode` even on a non-empty final batch while committing the previous
  /// offset. The controller must not mark `END_OF_PARTITION_GROUP_OFFSET` for a legacy reason-only commit so the
  /// stream provider still probes and keeps consuming unread records at that checkpoint; only an explicit wire
  /// `reasonCode=120` (1.7.0+ server, guaranteed to include #15563) records the marker.
  @Test(dataProvider = "terminalCommitModes")
  public void testLegacyEndOfPartitionGroupReasonWithoutReasonCodeDoesNotSkipUnreadRecords(boolean pauseless) {
    AtomicInteger partition0Probes = new AtomicInteger();
    // Simulate a closed partition 0 that still has unread records at NEXT_OFFSET until consumed through LATEST_OFFSET.
    // The provider honors isEndOfPartitionGroup() without probing, and otherwise probes from the committed end offset.
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager() {
      @Override
      List<StreamMetadata> getNewStreamMetadataList(List<StreamConfig> streamConfigs,
          List<PartitionGroupConsumptionStatus> statuses, IdealState idealState) {
        if (statuses.isEmpty()) {
          return super.getNewStreamMetadataList(streamConfigs, statuses, idealState);
        }
        List<PartitionGroupMetadata> partitions = new ArrayList<>();
        for (PartitionGroupConsumptionStatus status : statuses) {
          if (status.getPartitionGroupId() == 0 && status.getEndOffset() != null) {
            if (status.isEndOfPartitionGroup()) {
              continue;
            }
            partition0Probes.incrementAndGet();
            // Unread final-batch records still exist at NEXT_OFFSET, so keep partition 0 consuming from the checkpoint
            if (NEXT_OFFSET.equals(status.getEndOffset().toString())) {
              partitions.add(new PartitionGroupMetadata(0, status.getEndOffset()));
            }
          } else {
            partitions.add(new PartitionGroupMetadata(status.getPartitionGroupId(), PARTITION_OFFSET));
          }
        }
        return List.of(new StreamMetadata(streamConfigs.get(0), partitions.size(), partitions));
      }
    };
    setUpNewTable(segmentManager, 2, 5, 2);
    segmentManager._streamMetadataList = List.of();
    String legacySegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String successorAfterLegacy = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String secondSuccessor = new LLCSegmentName(RAW_TABLE_NAME, 0, 2, CURRENT_TIME_MS).getSegmentName();

    // Legacy server sends reason=endOfPartitionGroup with no reasonCode (null) while unread records remain
    CommittingSegmentDescriptor legacyCommit = createCommittingSegmentDescriptorFromReqParams(legacySegment,
        NEXT_OFFSET, SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP, null);
    assertEquals(legacyCommit.getStopReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertNull(legacyCommit.getExplicitStopReasonCode());
    commitSegment(segmentManager, legacyCommit, pauseless);

    SegmentZKMetadata legacyMetadata = segmentManager._segmentZKMetadataMap.get(legacySegment);
    assertEquals(legacyMetadata.getStatus(), Status.DONE);
    assertFalse(legacyMetadata.toZNRecord().getSimpleFields()
        .containsKey(CommonConstants.Segment.Realtime.END_OF_PARTITION_GROUP_OFFSET));
    assertFalse(legacyMetadata.isEndOffsetConfirmedEndOfPartitionGroup());
    List<PartitionGroupConsumptionStatus> recovered = segmentManager.buildPartitionGroupConsumptionStatusFromZKMetadata(
        Map.of(0, new SegmentZKMetadata(legacyMetadata.toZNRecord())), segmentManager._streamConfigs);
    assertFalse(recovered.get(0).isEndOfPartitionGroup());
    // Without the marker, the stream provider probed NEXT_OFFSET, saw unread records, and scheduled a successor there
    assertEquals(partition0Probes.get(), 1);
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(successorAfterLegacy));
    assertEquals(segmentManager._segmentZKMetadataMap.get(successorAfterLegacy).getStartOffset(), NEXT_OFFSET);

    // Once a 1.7.0+ server finishes the unread final batch and sends reasonCode=120, the marker is persisted and
    // retires the partition without probing again
    String finalOffset = new LongMsgOffset(LATEST_OFFSET).toString();
    CommittingSegmentDescriptor typedCommit = createCommittingSegmentDescriptorFromReqParams(successorAfterLegacy,
        finalOffset, SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
        SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP.getId());
    commitSegment(segmentManager, typedCommit, pauseless);
    assertEquals(partition0Probes.get(), 1);
    assertTrue(segmentManager._segmentZKMetadataMap.get(successorAfterLegacy)
        .isEndOffsetConfirmedEndOfPartitionGroup());
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(secondSuccessor));
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(secondSuccessor));
  }

  /// The server can stop the last segment of a closed partition for the time or row limit, which take precedence over
  /// endOfPartitionGroup, and then the commit carries no marker. One more segment is created; it reaches the end of
  /// the partition at once, and its commit carries the marker and ends the partition.
  @Test(dataProvider = "terminalCommitModes")
  public void testTerminalCommitWithoutEndOfPartitionReasonCreatesOneSuccessorThenStops(boolean pauseless) {
    FakePinotLLCRealtimeSegmentManager segmentManager = newSegmentManagerHonoringEndOfPartitionMarker();
    setUpNewTable(segmentManager, 2, 5, 2);
    segmentManager._streamMetadataList = List.of();
    String lastSegmentWithRecords = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String emptySuccessor = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String secondSuccessor = new LLCSegmentName(RAW_TABLE_NAME, 0, 2, CURRENT_TIME_MS).getSegmentName();

    CommittingSegmentDescriptor timeLimitCommit = createCommittingSegmentDescriptorFromReqParams(
        lastSegmentWithRecords, NEXT_OFFSET, SegmentCompletionProtocol.REASON_TIME_LIMIT,
        SegmentCompletionProtocol.ReasonCode.TIME_LIMIT.getId());
    commitSegment(segmentManager, timeLimitCommit, pauseless);
    assertFalse(segmentManager._segmentZKMetadataMap.get(lastSegmentWithRecords)
        .isEndOffsetConfirmedEndOfPartitionGroup());
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(emptySuccessor));

    // The successor starts at the end of the closed partition, so it commits with no records at the same offset
    CommittingSegmentDescriptor endOfPartitionCommit = createCommittingSegmentDescriptorFromReqParams(emptySuccessor,
        timeLimitCommit.getNextOffset(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
        SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP.getId());
    commitSegment(segmentManager, endOfPartitionCommit, pauseless);
    assertTrue(segmentManager._segmentZKMetadataMap.get(emptySuccessor).isEndOffsetConfirmedEndOfPartitionGroup());
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(secondSuccessor));
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(secondSuccessor));
  }

  @DataProvider(name = "nonTerminalStopReasons")
  public Object[][] nonTerminalStopReasons() {
    return new Object[][]{
        {SegmentCompletionProtocol.REASON_ROW_LIMIT, SegmentCompletionProtocol.ReasonCode.ROW_LIMIT.getId(), false},
        {SegmentCompletionProtocol.REASON_ROW_LIMIT, SegmentCompletionProtocol.ReasonCode.ROW_LIMIT.getId(), true},
        {SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP, 999, false},
        {SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP, 999, true},
        {SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
            SegmentCompletionProtocol.ReasonCode.TIME_LIMIT.getId(), false},
        {SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
            SegmentCompletionProtocol.ReasonCode.TIME_LIMIT.getId(), true},
        {null, null, false},
        {null, null, true}
    };
  }

  @Test(dataProvider = "nonTerminalStopReasons")
  public void testEndOfPartitionMarkerIgnoredForOtherStopReasons(@Nullable String stopReason,
      @Nullable Integer stopReasonCode, boolean pauseless) {
    FakePinotLLCRealtimeSegmentManager segmentManager = newSegmentManagerHonoringEndOfPartitionMarker();
    setUpNewTable(segmentManager, 2, 5, 2);
    segmentManager._streamMetadataList = List.of();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor =
        createCommittingSegmentDescriptorFromReqParams(committingSegment, NEXT_OFFSET, stopReason, stopReasonCode);
    commitSegment(segmentManager, committingSegmentDescriptor, pauseless);

    SegmentZKMetadata committedSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    assertEquals(committedSegmentZKMetadata.getStatus(), Status.DONE);
    assertFalse(committedSegmentZKMetadata.toZNRecord().getSimpleFields()
        .containsKey(CommonConstants.Segment.Realtime.END_OF_PARTITION_GROUP_OFFSET));
    assertFalse(committedSegmentZKMetadata.isEndOffsetConfirmedEndOfPartitionGroup());
    // Without the marker the partition keeps consuming
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName()));
  }

  @Test
  public void testCommitSegmentMetadataSkipsIdealStateFetchWhenPartitionIdsAvailable() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        spy(new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager));
    setUpNewTable(segmentManager, 2, 5, 4);

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    verify(segmentManager, atLeastOnce()).getIdealState(REALTIME_TABLE_NAME);
  }

  @Test
  public void testCommitSegmentMetadataFetchesIdealStateWhenPartitionIdsFallbackNeeded() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        spy(new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager));
    setUpNewTable(segmentManager, 2, 5, 4);
    segmentManager._streamMetadataList = List.of(
        new StreamMetadata(segmentManager._streamConfigs.get(0), 4, IntStream.range(0, 4)
            .mapToObj(partition -> new PartitionGroupMetadata(partition, PARTITION_OFFSET))
            .collect(Collectors.toList())));

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    verify(segmentManager, atLeastOnce()).getIdealState(REALTIME_TABLE_NAME);
  }

  @Test
  public void testCommitSegmentMetadataSkipsCreatingNewMetadataWhenTopicPausedIfPartitionIdsFallbackNeeded() {
    FakePinotLLCRealtimeSegmentManager segmentManager = spy(new FakePinotLLCRealtimeSegmentManager());
    setUpNewTable(segmentManager, 2, 5, 4);
    segmentManager._streamMetadataList = List.of(
        new StreamMetadata(segmentManager._streamConfigs.get(0), 4, IntStream.range(0, 4)
            .mapToObj(partition -> new PartitionGroupMetadata(partition, PARTITION_OFFSET))
            .collect(Collectors.toList())));

    PauseState pauseState = new PauseState(false, PauseState.ReasonCode.ADMINISTRATIVE, "pause-topic-for-test",
        Long.toString(CURRENT_TIME_MS), List.of(0));
    segmentManager._idealState.getRecord()
        .setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE, pauseState.toJsonString());

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    String expectedNewConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(expectedNewConsumingSegment));
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(expectedNewConsumingSegment));
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    verify(propertyStore, never()).remove(anyString(), eq(AccessOption.PERSISTENT));
  }

  @Test
  public void testCommitSegmentMetadataCleansUpMetadataWhenTablePaused() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    setUpNewTable(segmentManager, 2, 5, 4);
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.remove(anyString(), eq(AccessOption.PERSISTENT))).thenReturn(true);

    PauseState pauseState =
        new PauseState(true, PauseState.ReasonCode.ADMINISTRATIVE, "pause-for-test", Long.toString(CURRENT_TIME_MS),
            List.of());
    segmentManager._idealState.getRecord()
        .setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE, pauseState.toJsonString());
    segmentManager._idealState.getRecord()
        .setSimpleField(PinotLLCRealtimeSegmentManager.IS_TABLE_PAUSED, Boolean.TRUE.toString());

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(newConsumingSegment));
    verify(propertyStore, never()).remove(
        ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, newConsumingSegment),
        AccessOption.PERSISTENT);
  }

  @Test
  public void testCommitSegmentMetadataCleansUpMetadataWhenTopicPaused() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    setUpNewTable(segmentManager, 2, 5, 4);
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.remove(anyString(), eq(AccessOption.PERSISTENT))).thenReturn(true);

    PauseState pauseState = new PauseState(false, PauseState.ReasonCode.ADMINISTRATIVE, "pause-topic-for-test",
        Long.toString(CURRENT_TIME_MS), List.of(0));
    segmentManager._idealState.getRecord()
        .setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE, pauseState.toJsonString());

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);

    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(newConsumingSegment));
    verify(propertyStore, never()).remove(
        ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, newConsumingSegment),
        AccessOption.PERSISTENT);
  }

  @Test
  public void testCommitSegmentMetadataCleansUpMetadataWhenCommittingSegmentNotConsuming() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    setUpNewTable(segmentManager, 2, 5, 4);
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.remove(anyString(), eq(AccessOption.PERSISTENT))).thenReturn(true);

    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    segmentManager._idealState.getRecord()
        .getMapFields()
        .get(committingSegment)
        .replaceAll((instance, state) -> SegmentStateModel.ONLINE);

    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    try {
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
      fail("Expected commitSegmentMetadata to fail when committing segment has no CONSUMING instance");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("CONSUMING"));
    }

    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    verify(propertyStore).remove(
        ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, newConsumingSegment),
        AccessOption.PERSISTENT);
  }

  /// Sets up a table for pauseless commit start tests: the committing segments list can be created, and removing a
  /// segment ZK metadata removes it from the fake segment manager.
  private FakePinotLLCRealtimeSegmentManager setUpTableForCommitStart() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    setUpNewTable(segmentManager, 2, 5, 4);
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.create(anyString(), any(), eq(AccessOption.PERSISTENT))).thenReturn(true);
    when(propertyStore.remove(anyString(), eq(AccessOption.PERSISTENT))).thenAnswer(invocation -> {
      String path = invocation.getArgument(0);
      String segmentName = path.substring(path.lastIndexOf('/') + 1);
      segmentManager._segmentZKMetadataMap.remove(segmentName);
      segmentManager._segmentZKMetadataVersionMap.remove(segmentName);
      return true;
    });
    return segmentManager;
  }

  /// Simulates another controller completing the commit start of the segment: the new segment is created (with the
  /// given status), the committing segment becomes ONLINE and the new segment CONSUMING in the IdealState.
  private static void completeCommitStartElsewhere(FakePinotLLCRealtimeSegmentManager segmentManager,
      String committingSegment, String newSegment, Status newSegmentStatus) {
    SegmentZKMetadata newSegmentZKMetadata = new SegmentZKMetadata(newSegment);
    newSegmentZKMetadata.setStatus(newSegmentStatus);
    newSegmentZKMetadata.setStartOffset(NEXT_OFFSET);
    segmentManager.persistSegmentZKMetadata(REALTIME_TABLE_NAME, newSegmentZKMetadata, -1);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    instanceStatesMap.put(newSegment, new TreeMap<>(instanceStatesMap.get(committingSegment)));
    instanceStatesMap.get(committingSegment).replaceAll((instance, state) -> SegmentStateModel.ONLINE);
  }

  @Test
  public void testCommitStartResumesAfterIdealStateUpdateFailure() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    // The committing segment stays COMMITTING, and the new segment is kept for the next attempt
    SegmentZKMetadata committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    assertEquals(committingSegmentZKMetadata.getStatus(), Status.COMMITTING);
    assertEquals(committingSegmentZKMetadata.getEndOffset(), NEXT_OFFSET);
    assertEquals(segmentManager._segmentZKMetadataMap.get(newConsumingSegment).getStatus(), Status.IN_PROGRESS);
    int newSegmentZKMetadataVersion = segmentManager._segmentZKMetadataVersionMap.get(newConsumingSegment);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));

    // The retry resumes the commit start with the same new segment, although the current time moved on
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    committingSegmentZKMetadata = segmentManager._segmentZKMetadataMap.get(committingSegment);
    assertEquals(committingSegmentZKMetadata.getStatus(), Status.COMMITTING);
    assertEquals(committingSegmentZKMetadata.getEndOffset(), NEXT_OFFSET);
    assertEquals(segmentManager._segmentZKMetadataMap.keySet().stream()
        .filter(segment -> new LLCSegmentName(segment).getPartitionGroupId() == 0)
        .collect(Collectors.toSet()), Set.of(committingSegment, newConsumingSegment));
    assertEquals((int) segmentManager._segmentZKMetadataVersionMap.get(newConsumingSegment),
        newSegmentZKMetadataVersion);
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
    assertEquals(new HashSet<>(instanceStatesMap.get(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
  }

  @Test
  public void testCommitStartResumeCreatesNewSegmentWithCurrentTimeWhenEarlierAttemptCreatedNone() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);

    // The first attempt fails after step 1, before creating the new segment
    segmentManager._beforeNewSegmentZKMetadata = () -> {
      throw new RuntimeException("Injected failure before creating the new segment");
    };
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    segmentManager._beforeNewSegmentZKMetadata = () -> {
    };

    // The resumed attempt creates the new segment with its own creation time, but fails to update the IdealState
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(6);
    long newSegmentCreationTimeMs = segmentManager._currentTimeMs;
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, newSegmentCreationTimeMs).getSegmentName();
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertEquals(segmentManager._segmentZKMetadataMap.get(newConsumingSegment).getCreationTime(),
        newSegmentCreationTimeMs);

    // The next resumed attempt finds that new segment
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(1);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertEquals(segmentManager._segmentZKMetadataMap.keySet().stream()
        .filter(segment -> new LLCSegmentName(segment).getPartitionGroupId() == 0)
        .collect(Collectors.toSet()), Set.of(committingSegment, newConsumingSegment));
    assertEquals(new HashSet<>(segmentManager._idealState.getInstanceStateMap(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
  }

  @Test
  public void testCommitStartResumeFindsNewSegmentAtEdgeOfClockSkewAllowance() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    long minuteStartMs = CURRENT_TIME_MS / 60_000 * 60_000;

    // Step 1 at second 59 of a minute, then the first attempt fails before creating the new segment
    segmentManager._currentTimeMs = minuteStartMs + 59_000;
    segmentManager._beforeNewSegmentZKMetadata = () -> {
      throw new RuntimeException("Injected failure before creating the new segment");
    };
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    segmentManager._beforeNewSegmentZKMetadata = () -> {
    };

    // Another controller, with a clock less than a minute ahead, created the new segment in the next minute
    segmentManager._currentTimeMs = minuteStartMs + TimeUnit.MINUTES.toMillis(10) + 1_000;
    String newConsumingSegment =
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, minuteStartMs + TimeUnit.MINUTES.toMillis(11)).getSegmentName();
    SegmentZKMetadata newSegmentZKMetadata = new SegmentZKMetadata(newConsumingSegment);
    newSegmentZKMetadata.setStatus(Status.IN_PROGRESS);
    newSegmentZKMetadata.setStartOffset(NEXT_OFFSET);
    segmentManager.persistSegmentZKMetadata(REALTIME_TABLE_NAME, newSegmentZKMetadata, -1);

    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertEquals(segmentManager._segmentZKMetadataMap.keySet().stream()
        .filter(segment -> new LLCSegmentName(segment).getPartitionGroupId() == 0)
        .collect(Collectors.toSet()), Set.of(committingSegment, newConsumingSegment));
    assertEquals(new HashSet<>(segmentManager._idealState.getInstanceStateMap(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
  }

  @Test
  public void testCommitStartSucceedsWhenFailedIdealStateUpdateWasApplied() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();

    segmentManager._numAppliedButFailedIdealStateUpdates = 1;
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
        createCommittingSegmentDescriptor(committingSegment));

    assertEquals(segmentManager._segmentZKMetadataMap.get(committingSegment).getStatus(), Status.COMMITTING);
    assertEquals(segmentManager._segmentZKMetadataMap.get(newConsumingSegment).getStatus(), Status.IN_PROGRESS);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
    assertEquals(new HashSet<>(instanceStatesMap.get(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    verify(propertyStore, never()).remove(anyString(), eq(AccessOption.PERSISTENT));
  }

  @Test
  public void testCommitStartRetryAfterCompletedCommitStartDoesNotOverwriteNewSegment() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    int newSegmentZKMetadataVersion = segmentManager._segmentZKMetadataVersionMap.get(newConsumingSegment);
    Map<String, Map<String, String>> expectedInstanceStatesMap =
        cloneInstanceStatesMap(segmentManager._idealState.getRecord().getMapFields());

    // E.g. the server retries the commit after the commit end failed. The new segment might be consuming already.
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertEquals((int) segmentManager._segmentZKMetadataVersionMap.get(newConsumingSegment),
        newSegmentZKMetadataVersion);
    assertEquals(segmentManager._idealState.getRecord().getMapFields(), expectedInstanceStatesMap);
  }

  @Test
  public void testCommitStartDoesNotOverwriteNewSegmentCreatedByConcurrentAttempt() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();

    // After step 1, another controller (e.g. the new lead controller) resumes and completes the commit start, and the
    // new segment is committed already
    segmentManager._beforeNewSegmentZKMetadata =
        () -> completeCommitStartElsewhere(segmentManager, committingSegment, newConsumingSegment, Status.DONE);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
        createCommittingSegmentDescriptor(committingSegment));

    assertEquals(segmentManager._segmentZKMetadataMap.get(newConsumingSegment).getStatus(), Status.DONE);
    assertEquals(new HashSet<>(segmentManager._idealState.getInstanceStateMap(committingSegment).values()),
        Set.of(SegmentStateModel.ONLINE));
  }

  @Test
  public void testCommitStartFailureRemovesNewSegmentAfterPartitionRepairedWithAnotherSegment() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String repairSegment =
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS + TimeUnit.MINUTES.toMillis(2)).getSegmentName();

    // Before the IdealState update, RealtimeSegmentValidationManager repairs the partition with another new segment,
    // so the new segment of this attempt can no longer be added
    segmentManager._beforeCommitIdealStateUpdate =
        () -> completeCommitStartElsewhere(segmentManager, committingSegment, repairSegment, Status.IN_PROGRESS);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
            createCommittingSegmentDescriptor(committingSegment)));
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(instanceStatesMap.get(repairSegment).values()), Set.of(SegmentStateModel.CONSUMING));
    assertEquals(segmentManager._segmentZKMetadataMap.get(committingSegment).getStatus(), Status.COMMITTING);
  }

  @Test
  public void testValidationAfterCommitStartAndConcurrentRepairCreatedDifferentNewSegments() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String repairSegment =
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS + TimeUnit.MINUTES.toMillis(30)).getSegmentName();

    // The commit start keeps its new segment after its IdealState update fails, then a concurrent repair that did not
    // see that segment adds another new segment with the same sequence number
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
            createCommittingSegmentDescriptor(committingSegment)));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    completeCommitStartElsewhere(segmentManager, committingSegment, repairSegment, Status.IN_PROGRESS);
    Map<String, Map<String, String>> expectedInstanceStatesMap =
        cloneInstanceStatesMap(segmentManager._idealState.getRecord().getMapFields());

    // Validation keeps the segment in the IdealState as the latest segment, whichever order the segments are listed in
    segmentManager._exceededMaxSegmentCompletionTime = true;
    for (String lastSegment : List.of(newConsumingSegment, repairSegment)) {
      Map<String, SegmentZKMetadata> segmentZKMetadataMap = new LinkedHashMap<>(segmentManager._segmentZKMetadataMap);
      segmentZKMetadataMap.put(lastSegment, segmentZKMetadataMap.remove(lastSegment));
      segmentManager._segmentZKMetadataMap = segmentZKMetadataMap;
      segmentManager.ensureAllPartitionsConsuming();
      assertEquals(segmentManager._idealState.getRecord().getMapFields(), expectedInstanceStatesMap);
    }
  }

  @Test
  public void testCommitStartUsesNewSegmentCreatedConcurrentlyByAnotherAttempt() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    segmentManager._useProductionCreateIfAbsent = true;
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegmentPath =
        ZKMetadataProvider.constructPropertyStorePathForSegment(REALTIME_TABLE_NAME, newConsumingSegment);
    // Another attempt creates the new segment ZK metadata between the existence check and the creation
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.create(eq(newConsumingSegmentPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(false);
    when(propertyStore.exists(newConsumingSegmentPath, AccessOption.PERSISTENT)).thenReturn(true);

    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
        createCommittingSegmentDescriptor(committingSegment));
    verify(propertyStore).create(eq(newConsumingSegmentPath), any(), eq(AccessOption.PERSISTENT));
    verify(propertyStore, never()).set(eq(newConsumingSegmentPath), any(), anyInt(), anyInt());
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(segmentManager._idealState.getInstanceStateMap(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
  }

  @Test
  public void testCreateSegmentZKMetadataIfAbsentFailsWhenNotCreated() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    segmentManager._useProductionCreateIfAbsent = true;
    ZkHelixPropertyStore<ZNRecord> propertyStore = segmentManager._mockResourceManager.getPropertyStore();
    when(propertyStore.create(anyString(), any(), eq(AccessOption.PERSISTENT))).thenReturn(false);
    SegmentZKMetadata segmentZKMetadata =
        new SegmentZKMetadata(new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName());
    assertThrows(IllegalStateException.class,
        () -> segmentManager.createSegmentZKMetadataIfAbsent(REALTIME_TABLE_NAME, segmentZKMetadata));
  }

  @Test
  public void testCommitStartDoesNotResumeWithDifferentEndOffset() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
            createCommittingSegmentDescriptor(committingSegment)));

    String otherOffset = new LongMsgOffset(PARTITION_OFFSET.getOffset() + NUM_DOCS + 1L).toString();
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
            createCommittingSegmentDescriptor(committingSegment, otherOffset)));
    assertTrue(e.getMessage().contains("should be IN_PROGRESS, found: COMMITTING"));
  }

  @Test
  public void testCommitStartDoesNotResumeAfterMaxSegmentCompletionTime() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));

    // RealtimeSegmentValidationManager owns the repair once the max segment completion time is exceeded
    segmentManager._exceededMaxSegmentCompletionTime = true;
    assertThrows(IllegalStateException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertFalse(segmentManager._idealState.getRecord().getMapFields().containsKey(newConsumingSegment));
    assertEquals(segmentManager._segmentZKMetadataMap.get(committingSegment).getStatus(), Status.COMMITTING);
  }

  private static void setPauseState(IdealState idealState, boolean tablePaused, List<Integer> pausedTopics) {
    PauseState pauseState = new PauseState(tablePaused, PauseState.ReasonCode.ADMINISTRATIVE, null,
        Long.toString(CURRENT_TIME_MS), pausedTopics);
    idealState.getRecord().setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE, pauseState.toJsonString());
  }

  /// The table is paused after a failed IdealState update kept the new segment of the commit start. The retry
  /// completes the commit without a new segment and removes the kept one, so that resuming the table starts
  /// consumption from the offset selected by the offset criteria instead of adding the kept segment.
  @Test
  public void testCommitStartRetryWhileTablePausedRemovesNewSegmentOfEarlierAttempt() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));

    setPauseState(segmentManager._idealState, true, List.of());
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));

    setPauseState(segmentManager._idealState, false, List.of());
    segmentManager._exceededMaxSegmentCompletionTime = true;
    segmentManager.ensureAllPartitionsConsuming(segmentManager._tableConfig, segmentManager._streamConfigs,
        segmentManager._idealState,
        segmentManager.getNewStreamMetadataList(segmentManager._streamConfigs, List.of(), segmentManager._idealState),
        OffsetCriteria.LARGEST_OFFSET_CRITERIA);
    String resumedSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, segmentManager._currentTimeMs).getSegmentName();
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(instanceStatesMap.get(resumedSegment).values()), Set.of(SegmentStateModel.CONSUMING));
    assertEquals(segmentManager._segmentZKMetadataMap.get(resumedSegment).getStartOffset(),
        PARTITION_OFFSET.toString());
  }

  /// Like above, with 2 kept new segments, e.g. created by attempts of the commit start on 2 controllers around a lead
  /// change. The retry removes both.
  @Test
  public void testCommitStartRetryWhileTablePausedRemovesNewSegmentsOfEarlierAttempts() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    String otherNewConsumingSegment =
        new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS + TimeUnit.MINUTES.toMillis(1)).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    // Another attempt of the commit start creates its own new segment, and its IdealState update fails as well
    segmentManager._beforeCommitIdealStateUpdate = () -> {
      segmentManager.persistSegmentZKMetadata(REALTIME_TABLE_NAME, new SegmentZKMetadata(
          new ZNRecord(segmentManager._segmentZKMetadataMap.get(newConsumingSegment).toZNRecord(),
              otherNewConsumingSegment)), -1);
      segmentManager._beforeCommitIdealStateUpdate = () -> {
      };
    };
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(otherNewConsumingSegment));

    setPauseState(segmentManager._idealState, true, List.of());
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(otherNewConsumingSegment));
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
  }

  /// The retry of a commit start, which completes the commit without the new segment kept by a failed attempt, stalls
  /// before removing the kept segment. Meanwhile the table is resumed, and validation adds the kept segment to the
  /// IdealState. The retry must then keep its ZK metadata.
  @Test
  public void testCommitStartRetryKeepsNewSegmentOfEarlierAttemptAddedByValidation() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));

    setPauseState(segmentManager._idealState, true, List.of());
    segmentManager._beforeRemovingUnusedNewSegments = () -> {
      setPauseState(segmentManager._idealState, false, List.of());
      segmentManager._exceededMaxSegmentCompletionTime = true;
      segmentManager.ensureAllPartitionsConsuming();
    };
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertEquals(new HashSet<>(instanceStatesMap.get(newConsumingSegment).values()),
        Set.of(SegmentStateModel.CONSUMING));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
  }

  /// The topic is paused after a failed IdealState update kept the new segment of the commit start. The retry completes
  /// the commit without a new segment and removes the kept one.
  @Test
  public void testCommitStartRetryWhileTopicPausedRemovesNewSegmentOfEarlierAttempt() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));

    setPauseState(segmentManager._idealState, false, List.of(0));
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
  }

  /// The partition is removed from the stream after a failed IdealState update kept the new segment of the commit
  /// start. The retry completes the commit without adding the kept segment, and removes it.
  @Test
  public void testCommitStartRetryAfterPartitionRemovedFromStreamRemovesNewSegmentOfEarlierAttempt() {
    FakePinotLLCRealtimeSegmentManager segmentManager = setUpTableForCommitStart();
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(committingSegment);
    segmentManager._numFailedIdealStateUpdates = 1;
    assertThrows(RuntimeException.class,
        () -> segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor));
    assertTrue(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));

    segmentManager._streamMetadataList = List.of(new StreamMetadata(segmentManager._streamConfigs.get(0), 3,
        IntStream.range(1, 4)
            .mapToObj(partition -> new PartitionGroupMetadata(partition, PARTITION_OFFSET))
            .collect(Collectors.toList())));
    segmentManager._currentTimeMs += TimeUnit.MINUTES.toMillis(2);
    segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    assertFalse(segmentManager._segmentZKMetadataMap.containsKey(newConsumingSegment));
    Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
    assertFalse(instanceStatesMap.containsKey(newConsumingSegment));
    assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()), Set.of(SegmentStateModel.ONLINE));
  }

  /// Runs the production IdealState update with a write that is applied but reported as failed, for both the group
  /// commit and the single commit.
  @Test
  @SuppressWarnings("unchecked")
  public void testIdealStateUpdateOnSegmentCompletionSkipsAppliedUpdate() {
    for (boolean groupCommitEnabled : new boolean[]{true, false}) {
      ControllerConf controllerConf = new ControllerConf();
      controllerConf.setDataDir(TEMP_DIR.toString());
      controllerConf.setProperty(ControllerConf.CONTROLLER_SEGMENT_COMPLETION_GROUP_COMMIT_ENABLED,
          groupCommitEnabled);
      PinotHelixResourceManager resourceManager = FakePinotLLCRealtimeSegmentManager.createMockedResourceManager();
      when(resourceManager.getPropertyStore().create(anyString(), any(), eq(AccessOption.PERSISTENT))).thenReturn(
          true);
      FakePinotLLCRealtimeSegmentManager segmentManager =
          new FakePinotLLCRealtimeSegmentManager(resourceManager, controllerConf);
      setUpNewTable(segmentManager, 2, 5, 4);
      segmentManager._useProductionIdealStateUpdate = true;

      HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
      when(resourceManager.getHelixZkManager().getHelixDataAccessor()).thenReturn(dataAccessor);
      when(dataAccessor.keyBuilder()).thenReturn(new PropertyKey.Builder(CLUSTER_NAME));
      int[] version = {0};
      when(dataAccessor.getProperty(any(PropertyKey.class))).thenAnswer(invocation -> {
        IdealState idealState = new IdealState(segmentManager._idealState.getRecord());
        idealState.getRecord().setVersion(version[0]);
        return idealState;
      });
      BaseDataAccessor<ZNRecord> baseDataAccessor = mock(BaseDataAccessor.class);
      when(dataAccessor.getBaseDataAccessor()).thenReturn(baseDataAccessor);
      when(baseDataAccessor.set(anyString(), any(ZNRecord.class), anyInt(), eq(AccessOption.PERSISTENT))).thenAnswer(
          invocation -> {
            assertEquals((int) invocation.getArgument(2), version[0]);
            segmentManager._idealState = new IdealState((ZNRecord) invocation.getArgument(1));
            version[0]++;
            // The write is applied, but the response is lost
            return false;
          });

      String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
      String newConsumingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
      segmentManager.commitSegmentMetadataToCommitting(REALTIME_TABLE_NAME,
          createCommittingSegmentDescriptor(committingSegment));

      // The retry finds the update applied and does not write again
      verify(baseDataAccessor, times(1)).set(anyString(), any(ZNRecord.class), anyInt(), eq(AccessOption.PERSISTENT));
      verify(dataAccessor, times(2)).getProperty(any(PropertyKey.class));
      Map<String, Map<String, String>> instanceStatesMap = segmentManager._idealState.getRecord().getMapFields();
      assertEquals(new HashSet<>(instanceStatesMap.get(committingSegment).values()),
          Set.of(SegmentStateModel.ONLINE));
      assertEquals(new HashSet<>(instanceStatesMap.get(newConsumingSegment).values()),
          Set.of(SegmentStateModel.CONSUMING));
    }
  }

  @Test
  public void testIsSegmentCompletionApplied() {
    String committingSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String newSegment = new LLCSegmentName(RAW_TABLE_NAME, 0, 1, CURRENT_TIME_MS).getSegmentName();
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);

    // Committing segment missing
    assertFalse(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, newSegment));

    // Committing segment still CONSUMING on one replica
    idealState.setPartitionState(committingSegment, "Server_0", SegmentStateModel.ONLINE);
    idealState.setPartitionState(committingSegment, "Server_1", SegmentStateModel.CONSUMING);
    assertFalse(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, newSegment));

    // Committing segment ONLINE, new segment missing
    idealState.setPartitionState(committingSegment, "Server_1", SegmentStateModel.ONLINE);
    assertFalse(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, newSegment));
    assertTrue(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, null));

    // Committing segment ONLINE, new segment present
    idealState.setPartitionState(newSegment, "Server_0", SegmentStateModel.CONSUMING);
    assertTrue(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, newSegment));

    // Table paused, so no new segment is expected
    idealState.getRecord().getMapFields().remove(newSegment);
    idealState.getRecord().setSimpleField(PinotLLCRealtimeSegmentManager.PAUSE_STATE,
        new PauseState(true, PauseState.ReasonCode.ADMINISTRATIVE, "pause-for-test", Long.toString(CURRENT_TIME_MS),
            List.of()).toJsonString());
    assertTrue(PinotLLCRealtimeSegmentManager.isSegmentCompletionApplied(idealState, committingSegment, newSegment));
  }

  /// Test cases for fixing LLC segment by uploading to segment store if missing
  @Test
  public void testUploadToSegmentStore()
      throws HttpErrorStatusException, IOException, URISyntaxException {
    // mock the behavior for PinotHelixResourceManager
    PinotHelixResourceManager pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    AuthProvider serverAdminAuthProvider = mock(AuthProvider.class);
    when(pinotHelixResourceManager.getServerAdminAuthProvider()).thenReturn(serverAdminAuthProvider);
    HelixManager helixManager = mock(HelixManager.class);
    HelixAdmin helixAdmin = mock(HelixAdmin.class);
    ZkHelixPropertyStore<ZNRecord> zkHelixPropertyStore =
        (ZkHelixPropertyStore<ZNRecord>) mock(ZkHelixPropertyStore.class);
    when(pinotHelixResourceManager.getHelixZkManager()).thenReturn(helixManager);
    when(helixManager.getClusterManagmentTool()).thenReturn(helixAdmin);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(pinotHelixResourceManager.getPropertyStore()).thenReturn(zkHelixPropertyStore);

    // init fake PinotLLCRealtimeSegmentManager
    ControllerConf controllerConfig = new ControllerConf();
    controllerConfig.setProperty(ControllerConf.ControllerPeriodicTasksConf.ENABLE_DEEP_STORE_RETRY_UPLOAD_LLC_SEGMENT,
        true);
    controllerConfig.setDataDir(TEMP_DIR.toString());
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(pinotHelixResourceManager, controllerConfig);
    Assert.assertTrue(segmentManager.isDeepStoreLLCSegmentUploadRetryEnabled());

    // Set up a new table with 2 replicas, 5 instances, 5 partition.
    setUpNewTable(segmentManager, 2, 5, 5);
    SegmentsValidationAndRetentionConfig segmentsValidationAndRetentionConfig =
        new SegmentsValidationAndRetentionConfig();
    segmentsValidationAndRetentionConfig.setRetentionTimeUnit(TimeUnit.DAYS.toString());
    segmentsValidationAndRetentionConfig.setRetentionTimeValue("3");
    segmentManager._tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    List<SegmentZKMetadata> segmentsZKMetadata = new ArrayList<>(segmentManager._segmentZKMetadataMap.values());
    Assert.assertEquals(segmentsZKMetadata.size(), 5);

    // Set up external view for this table
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    when(helixAdmin.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);

    // Change 1st segment status to be DONE, but with default peer download url.
    // Verify later the download url is fixed after upload success.
    segmentsZKMetadata.get(0).setStatus(Status.DONE);
    segmentsZKMetadata.get(0).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 1st segment
    String instance0 = "instance0";
    int adminPort = 2077;
    externalView.setState(segmentsZKMetadata.get(0).getSegmentName(), instance0, "ONLINE");
    InstanceConfig instanceConfig0 = new InstanceConfig(instance0);
    instanceConfig0.setHostName(instance0);
    instanceConfig0.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance0)).thenReturn(instanceConfig0);
    // mock the request/response for 1st segment upload
    String serverUploadRequestUrl0 =
        String.format("http://%s:%d/segments/%s/%s/upload?uploadTimeoutMs=-1", instance0, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName());
    // tempSegmentFileLocation is the location where the segment uploader will upload the segment. This usually ends
    // with a random UUID
    File tempSegmentFileLocation = new File(TEMP_DIR, segmentsZKMetadata.get(0).getSegmentName() + UUID.randomUUID());
    FileUtils.write(tempSegmentFileLocation, "test");
    // After the deep-store retry task gets the segment location returned by Pinot server, it will move the segment to
    // its final location. This is the expected segment location.
    String expectedSegmentLocation =
        segmentManager.createSegmentPath(RAW_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName()).toString();
    when(segmentManager._mockedFileUploadDownloadClient.uploadToSegmentStore(serverUploadRequestUrl0,
        serverAdminAuthProvider)).thenReturn(tempSegmentFileLocation.getPath());

    // Change 2nd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed after upload failure.
    segmentsZKMetadata.get(1).setStatus(Status.DONE);
    segmentsZKMetadata.get(1).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 2nd segment
    String instance1 = "instance1";
    externalView.setState(segmentsZKMetadata.get(1).getSegmentName(), instance1, "ONLINE");
    InstanceConfig instanceConfig1 = new InstanceConfig(instance1);
    instanceConfig1.setHostName(instance1);
    instanceConfig1.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance1)).thenReturn(instanceConfig1);
    // mock the request/response for 2nd segment upload
    String serverUploadRequestUrl1 =
        String.format("http://%s:%d/segments/%s/%s/upload?uploadTimeoutMs=-1", instance1, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(1).getSegmentName());
    when(segmentManager._mockedFileUploadDownloadClient.uploadToSegmentStore(serverUploadRequestUrl1,
        serverAdminAuthProvider)).thenThrow(new HttpErrorStatusException("failed to upload segment",
        Response.Status.INTERNAL_SERVER_ERROR.getStatusCode()));

    // Change 3rd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed because no ONLINE replica found in any server.
    segmentsZKMetadata.get(2).setStatus(Status.DONE);
    segmentsZKMetadata.get(2).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 3rd segment
    String instance2 = "instance2";
    externalView.setState(segmentsZKMetadata.get(2).getSegmentName(), instance2, "OFFLINE");

    // Change 4th segment status to be DONE and with segment download url.
    // Verify later the download url is still the same.
    String defaultDownloadUrl = "canItBeDownloaded";
    segmentsZKMetadata.get(3).setStatus(Status.DONE);
    segmentsZKMetadata.get(3).setDownloadUrl(defaultDownloadUrl);

    // Keep 5th segment status as IN_PROGRESS.

    List<String> segmentNames =
        segmentsZKMetadata.stream().map(SegmentZKMetadata::getSegmentName).collect(Collectors.toList());
    when(pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(segmentManager._tableConfig);

    // Verify the result
    segmentManager.uploadToDeepStoreIfMissing(segmentManager._tableConfig, segmentsZKMetadata);

    // Block until all tasks have been able to complete
    TestUtils.waitForCondition(aVoid -> segmentManager.deepStoreUploadExecutorPendingSegmentsIsEmpty(), 30_000L,
        "Timed out waiting for upload retry tasks to finish");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(0), null).getDownloadUrl(),
        expectedSegmentLocation);
    assertFalse(tempSegmentFileLocation.exists(),
        "Deep-store retry task should move the file from temp location to permanent location");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(1), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(2), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(3), null).getDownloadUrl(),
        defaultDownloadUrl);
    assertNull(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(4), null).getDownloadUrl());
    verify(segmentManager._mockedFileUploadDownloadClient).uploadToSegmentStore(serverUploadRequestUrl0,
        serverAdminAuthProvider);
    verify(segmentManager._mockedFileUploadDownloadClient).uploadToSegmentStore(serverUploadRequestUrl1,
        serverAdminAuthProvider);
  }

  /// Test cases for fixing LLC segment by uploading to segment store if missing
  @Test
  public void testUploadToSegmentStoreV2()
      throws HttpErrorStatusException, IOException, URISyntaxException {
    // mock the behavior for PinotHelixResourceManager
    PinotHelixResourceManager pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    AuthProvider serverAdminAuthProvider = mock(AuthProvider.class);
    when(pinotHelixResourceManager.getServerAdminAuthProvider()).thenReturn(serverAdminAuthProvider);
    HelixManager helixManager = mock(HelixManager.class);
    HelixAdmin helixAdmin = mock(HelixAdmin.class);
    ZkHelixPropertyStore<ZNRecord> zkHelixPropertyStore =
        (ZkHelixPropertyStore<ZNRecord>) mock(ZkHelixPropertyStore.class);
    when(pinotHelixResourceManager.getHelixZkManager()).thenReturn(helixManager);
    when(helixManager.getClusterManagmentTool()).thenReturn(helixAdmin);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(pinotHelixResourceManager.getPropertyStore()).thenReturn(zkHelixPropertyStore);

    // init fake PinotLLCRealtimeSegmentManager
    ControllerConf controllerConfig = new ControllerConf();
    controllerConfig.setProperty(ControllerConf.ControllerPeriodicTasksConf.ENABLE_DEEP_STORE_RETRY_UPLOAD_LLC_SEGMENT,
        true);
    controllerConfig.setDataDir(TEMP_DIR.toString());
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(pinotHelixResourceManager, controllerConfig);
    Assert.assertTrue(segmentManager.isDeepStoreLLCSegmentUploadRetryEnabled());

    // Set up a new table with 2 replicas, 5 instances, 5 partition.
    setUpNewTable(segmentManager, 2, 5, 5);
    SegmentsValidationAndRetentionConfig segmentsValidationAndRetentionConfig =
        new SegmentsValidationAndRetentionConfig();
    segmentsValidationAndRetentionConfig.setRetentionTimeUnit(TimeUnit.DAYS.toString());
    segmentsValidationAndRetentionConfig.setRetentionTimeValue("3");
    segmentManager._tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    List<SegmentZKMetadata> segmentsZKMetadata = new ArrayList<>(segmentManager._segmentZKMetadataMap.values());
    Assert.assertEquals(segmentsZKMetadata.size(), 5);

    // Set up external view for this table
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    when(helixAdmin.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);

    // Change 1st segment status to be DONE, but with default peer download url.
    // Verify later the download url is fixed after upload success.
    segmentsZKMetadata.get(0).setStatus(Status.DONE);
    segmentsZKMetadata.get(0).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 1st segment
    String instance0 = "instance0";
    int adminPort = 2077;
    externalView.setState(segmentsZKMetadata.get(0).getSegmentName(), instance0, "ONLINE");
    InstanceConfig instanceConfig0 = new InstanceConfig(instance0);
    instanceConfig0.setHostName(instance0);
    instanceConfig0.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance0)).thenReturn(instanceConfig0);
    // mock the request/response for 1st segment upload
    String serverUploadRequestUrl0 =
        String.format("http://%s:%d/segments/%s/%s/uploadLLCSegment?uploadTimeoutMs=-1", instance0, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName());
    // tempSegmentFileLocation is the location where the segment uploader will upload the segment. This usually ends
    // with a random UUID
    File tempSegmentFileLocation = new File(TEMP_DIR, segmentsZKMetadata.get(0).getSegmentName() + UUID.randomUUID());
    FileUtils.write(tempSegmentFileLocation, "test");
    // After the deep-store retry task gets the segment location returned by Pinot server, it will move the segment to
    // its final location. This is the expected segment location.
    String expectedSegmentLocation =
        segmentManager.createSegmentPath(RAW_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName()).toString();
    SegmentZKMetadata segmentZKMetadataCopy =
        new SegmentZKMetadata(new ZNRecord(segmentsZKMetadata.get(0).toZNRecord()));

    when(segmentManager._mockedFileUploadDownloadClient.uploadLLCToSegmentStore(serverUploadRequestUrl0,
        serverAdminAuthProvider))
        .thenReturn(
          new TableLLCSegmentUploadResponse(segmentsZKMetadata.get(0).getSegmentName(), 12345678L, 43210L,
              tempSegmentFileLocation.getPath()));

    // Change 2nd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed after upload failure.
    segmentsZKMetadata.get(1).setStatus(Status.DONE);
    segmentsZKMetadata.get(1).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 2nd segment
    String instance1 = "instance1";
    externalView.setState(segmentsZKMetadata.get(1).getSegmentName(), instance1, "ONLINE");
    InstanceConfig instanceConfig1 = new InstanceConfig(instance1);
    instanceConfig1.setHostName(instance1);
    instanceConfig1.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance1)).thenReturn(instanceConfig1);
    // mock the request/response for 2nd segment upload
    String serverUploadRequestUrl1 =
        String.format("http://%s:%d/segments/%s/%s/uploadLLCSegment?uploadTimeoutMs=-1", instance1, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(1).getSegmentName());
    when(segmentManager._mockedFileUploadDownloadClient.uploadLLCToSegmentStore(serverUploadRequestUrl1,
        serverAdminAuthProvider))
        .thenThrow(
          new HttpErrorStatusException("failed to upload segment",
              Response.Status.INTERNAL_SERVER_ERROR.getStatusCode()));

    // Change 3rd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed because no ONLINE replica found in any server.
    segmentsZKMetadata.get(2).setStatus(Status.DONE);
    segmentsZKMetadata.get(2).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 3rd segment
    String instance2 = "instance2";
    externalView.setState(segmentsZKMetadata.get(2).getSegmentName(), instance2, "OFFLINE");

    // Change 4th segment status to be DONE and with segment download url.
    // Verify later the download url is still the same.
    String defaultDownloadUrl = "canItBeDownloaded";
    segmentsZKMetadata.get(3).setStatus(Status.DONE);
    segmentsZKMetadata.get(3).setDownloadUrl(defaultDownloadUrl);

    // Keep 5th segment status as IN_PROGRESS.

    List<String> segmentNames =
        segmentsZKMetadata.stream().map(SegmentZKMetadata::getSegmentName).collect(Collectors.toList());
    when(pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(segmentManager._tableConfig);

    // Verify the result
    segmentManager.uploadToDeepStoreIfMissing(segmentManager._tableConfig, segmentsZKMetadata);

    // Block until all tasks have been able to complete
    TestUtils.waitForCondition(aVoid -> segmentManager.deepStoreUploadExecutorPendingSegmentsIsEmpty(), 30_000L,
        "Timed out waiting for upload retry tasks to finish");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(0), null).getDownloadUrl(),
        expectedSegmentLocation);
    assertFalse(tempSegmentFileLocation.exists(),
        "Deep-store retry task should move the file from temp location to permanent location");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(1), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(2), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(3), null).getDownloadUrl(),
        defaultDownloadUrl);
    assertNull(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(4), null).getDownloadUrl());
    verify(segmentManager._mockedFileUploadDownloadClient).uploadLLCToSegmentStore(serverUploadRequestUrl0,
        serverAdminAuthProvider);
    verify(segmentManager._mockedFileUploadDownloadClient).uploadLLCToSegmentStore(serverUploadRequestUrl1,
        serverAdminAuthProvider);
  }

  @Test
  public void testUploadCommittedSegment()
      throws HttpErrorStatusException, IOException, URISyntaxException {
    // mock the behavior for PinotHelixResourceManager
    PinotHelixResourceManager pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    AuthProvider serverAdminAuthProvider = mock(AuthProvider.class);
    when(pinotHelixResourceManager.getServerAdminAuthProvider()).thenReturn(serverAdminAuthProvider);
    HelixManager helixManager = mock(HelixManager.class);
    HelixAdmin helixAdmin = mock(HelixAdmin.class);
    ZkHelixPropertyStore<ZNRecord> zkHelixPropertyStore =
        (ZkHelixPropertyStore<ZNRecord>) mock(ZkHelixPropertyStore.class);
    when(pinotHelixResourceManager.getHelixZkManager()).thenReturn(helixManager);
    when(helixManager.getClusterManagmentTool()).thenReturn(helixAdmin);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(pinotHelixResourceManager.getPropertyStore()).thenReturn(zkHelixPropertyStore);

    // init fake PinotLLCRealtimeSegmentManager
    ControllerConf controllerConfig = new ControllerConf();
    controllerConfig.setProperty(ControllerConf.ControllerPeriodicTasksConf.ENABLE_DEEP_STORE_RETRY_UPLOAD_LLC_SEGMENT,
        true);
    controllerConfig.setDataDir(TEMP_DIR.toString());
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(pinotHelixResourceManager, controllerConfig);
    Assert.assertTrue(segmentManager.isDeepStoreLLCSegmentUploadRetryEnabled());

    // Set up a new table with 2 replicas, 5 instances, 5 partition.
    setUpNewTable(segmentManager, 2, 5, 5);
    SegmentsValidationAndRetentionConfig segmentsValidationAndRetentionConfig =
        new SegmentsValidationAndRetentionConfig();
    segmentsValidationAndRetentionConfig.setRetentionTimeUnit(TimeUnit.DAYS.toString());
    segmentsValidationAndRetentionConfig.setRetentionTimeValue("3");
    segmentManager._tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    List<SegmentZKMetadata> segmentsZKMetadata = new ArrayList<>(segmentManager._segmentZKMetadataMap.values());
    Assert.assertEquals(segmentsZKMetadata.size(), 5);

    // Set up external view for this table
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    when(helixAdmin.getResourceExternalView(CLUSTER_NAME, REALTIME_TABLE_NAME)).thenReturn(externalView);

    // Change 1st segment status to be DONE, but with default peer download url.
    // Verify later the download url is fixed after upload success.
    segmentsZKMetadata.get(0).setStatus(Status.DONE);
    segmentsZKMetadata.get(0).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 1st segment
    String instance0 = "instance0";
    int adminPort = 2077;
    externalView.setState(segmentsZKMetadata.get(0).getSegmentName(), instance0, "ONLINE");
    InstanceConfig instanceConfig0 = new InstanceConfig(instance0);
    instanceConfig0.setHostName(instance0);
    instanceConfig0.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance0)).thenReturn(instanceConfig0);
    // mock the request/response for 1st segment upload
    String serverUploadRequestUrl0 =
        String.format("http://%s:%d/segments/%s/%s/uploadCommittedSegment?uploadTimeoutMs=-1", instance0, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName());
    // tempSegmentFileLocation is the location where the segment uploader will upload the segment. This usually ends
    // with a random UUID
    File tempSegmentFileLocation = new File(TEMP_DIR, segmentsZKMetadata.get(0).getSegmentName() + UUID.randomUUID());
    FileUtils.write(tempSegmentFileLocation, "test");
    // After the deep-store retry task gets the segment location returned by Pinot server, it will move the segment to
    // its final location. This is the expected segment location.
    String expectedSegmentLocation =
        segmentManager.createSegmentPath(RAW_TABLE_NAME, segmentsZKMetadata.get(0).getSegmentName()).toString();
    // Pre-populate the current ZK metadata with a controller-side customMap entry to verify that the controller's
    // additive merge preserves existing keys when the server response is propagated.
    Map<String, String> existingCustomMap = new HashMap<>();
    existingCustomMap.put("controllerKey", "controllerValue");
    segmentsZKMetadata.get(0).setCustomMap(existingCustomMap);

    SegmentZKMetadata segmentZKMetadataCopy =
        new SegmentZKMetadata(new ZNRecord(segmentsZKMetadata.get(0).toZNRecord()));

    segmentZKMetadataCopy.setDownloadUrl(tempSegmentFileLocation.getPath());
    // Simulate the server-side merge of segment-file customMap entries into the uploaded ZK metadata. The controller
    // must propagate these entries to the persisted ZK metadata.
    Map<String, String> uploadedCustomMap = new HashMap<>();
    uploadedCustomMap.put("segmentFileKey", "segmentFileValue");
    segmentZKMetadataCopy.setCustomMap(uploadedCustomMap);
    when(segmentManager._mockedFileUploadDownloadClient.uploadLLCToSegmentStoreWithZKMetadata(
        serverUploadRequestUrl0, serverAdminAuthProvider)).thenReturn(segmentZKMetadataCopy);

    // Change 2nd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed after upload failure.
    segmentsZKMetadata.get(1).setStatus(Status.DONE);
    segmentsZKMetadata.get(1).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 2nd segment
    String instance1 = "instance1";
    externalView.setState(segmentsZKMetadata.get(1).getSegmentName(), instance1, "ONLINE");
    InstanceConfig instanceConfig1 = new InstanceConfig(instance1);
    instanceConfig1.setHostName(instance1);
    instanceConfig1.getRecord().setIntField(Instance.ADMIN_PORT_KEY, adminPort);
    when(helixAdmin.getInstanceConfig(CLUSTER_NAME, instance1)).thenReturn(instanceConfig1);
    // mock the request/response for 2nd segment upload
    String serverUploadRequestUrl1 =
        String.format("http://%s:%d/segments/%s/%s/uploadCommittedSegment?uploadTimeoutMs=-1", instance1, adminPort,
            REALTIME_TABLE_NAME, segmentsZKMetadata.get(1).getSegmentName());
    when(segmentManager._mockedFileUploadDownloadClient.uploadLLCToSegmentStoreWithZKMetadata(
        serverUploadRequestUrl1, serverAdminAuthProvider))
        .thenThrow(
          new HttpErrorStatusException("failed to upload segment",
              Response.Status.INTERNAL_SERVER_ERROR.getStatusCode()));

    // Change 3rd segment status to be DONE, but with default peer download url.
    // Verify later the download url isn't fixed because no ONLINE replica found in any server.
    segmentsZKMetadata.get(2).setStatus(Status.DONE);
    segmentsZKMetadata.get(2).setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
    // set up the external view for 3rd segment
    String instance2 = "instance2";
    externalView.setState(segmentsZKMetadata.get(2).getSegmentName(), instance2, "OFFLINE");

    // Change 4th segment status to be DONE and with segment download url.
    // Verify later the download url is still the same.
    String defaultDownloadUrl = "canItBeDownloaded";
    segmentsZKMetadata.get(3).setStatus(Status.DONE);
    segmentsZKMetadata.get(3).setDownloadUrl(defaultDownloadUrl);

    // Keep 5th segment status as IN_PROGRESS.

    List<String> segmentNames =
        segmentsZKMetadata.stream().map(SegmentZKMetadata::getSegmentName).collect(Collectors.toList());
    when(pinotHelixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(segmentManager._tableConfig);

    // Verify the result
    segmentManager.uploadToDeepStoreIfMissing(segmentManager._tableConfig, segmentsZKMetadata);

    // Block until all tasks have been able to complete
    TestUtils.waitForCondition(aVoid -> segmentManager.deepStoreUploadExecutorPendingSegmentsIsEmpty(), 30_000L,
        "Timed out waiting for upload retry tasks to finish");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(0), null).getDownloadUrl(),
        expectedSegmentLocation);
    assertFalse(tempSegmentFileLocation.exists(),
        "Deep-store retry task should move the file from temp location to permanent location");
    Map<String, String> persistedCustomMap =
        segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(0), null).getCustomMap();
    assertNotNull(persistedCustomMap);
    assertEquals(persistedCustomMap.get("segmentFileKey"), "segmentFileValue");
    assertEquals(persistedCustomMap.get("controllerKey"), "controllerValue");

    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(1), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(2), null).getDownloadUrl(),
        METADATA_URI_FOR_PEER_DOWNLOAD);
    assertEquals(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(3), null).getDownloadUrl(),
        defaultDownloadUrl);
    assertNull(segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentNames.get(4), null).getDownloadUrl());
    verify(segmentManager._mockedFileUploadDownloadClient).uploadLLCToSegmentStoreWithZKMetadata(
        serverUploadRequestUrl0, serverAdminAuthProvider);
    verify(segmentManager._mockedFileUploadDownloadClient).uploadLLCToSegmentStoreWithZKMetadata(
        serverUploadRequestUrl1, serverAdminAuthProvider);
  }

  @Test
  public void testDeleteTmpSegmentFiles()
      throws Exception {
    // turn on knobs for async deletion of tmp files
    ControllerConf config = new ControllerConf();
    config.setDataDir(TEMP_DIR.toString());
    config.setProperty(TMP_SEGMENT_RETENTION_IN_SECONDS, Integer.MIN_VALUE);
    config.setProperty(ENABLE_TMP_SEGMENT_ASYNC_DELETION, true);

    // simulate there's an orphan tmp file in localFS
    PinotFSFactory.init(new PinotConfiguration());
    File tableDir = new File(TEMP_DIR, RAW_TABLE_NAME);
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, 0, 0, CURRENT_TIME_MS).getSegmentName();
    String segmentFileName = SegmentCompletionUtils.generateTmpSegmentFileName(segmentName);
    File segmentFile = new File(tableDir, segmentFileName);
    FileUtils.write(segmentFile, "temporary file contents", Charset.defaultCharset());

    SegmentZKMetadata segZKMeta = mock(SegmentZKMetadata.class);
    PinotHelixResourceManager helixResourceManager = mock(PinotHelixResourceManager.class);
    when(helixResourceManager.getTableConfig(REALTIME_TABLE_NAME)).thenReturn(
        new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
            .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap())
            .build());
    PinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(helixResourceManager, config);

    int numDeletedTmpSegments;
    // case 1: the segmentMetadata download uri is identical to the uri of the tmp segment. Should not delete
    when(segZKMeta.getStatus()).thenReturn(Status.DONE);
    when(segZKMeta.getDownloadUrl()).thenReturn(SCHEME + tableDir + "/" + segmentFileName);
    numDeletedTmpSegments = segmentManager.deleteTmpSegments(REALTIME_TABLE_NAME, List.of(segZKMeta));
    assertTrue(segmentFile.exists());
    assertEquals(numDeletedTmpSegments, 0);

    // case 2: download url is empty, indicating the tmp segment is absolutely orphan. Delete the file
    when(segZKMeta.getDownloadUrl()).thenReturn(METADATA_URI_FOR_PEER_DOWNLOAD);
    numDeletedTmpSegments = segmentManager.deleteTmpSegments(REALTIME_TABLE_NAME, List.of(segZKMeta));
    assertFalse(segmentFile.exists());
    assertEquals(numDeletedTmpSegments, 1);
  }

  @Test
  public void testGetPartitionIds()
      throws Exception {
    List<StreamConfig> streamConfigs = List.of(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs());
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    segmentManager._numPartitions = 2;

    // Test empty ideal state
    Set<Integer> partitionIds = segmentManager.getPartitionIds(streamConfigs, idealState);
    Assert.assertEquals(partitionIds.size(), 2);
    partitionIds.clear();

    // Simulate the case where getPartitionIds(StreamConfig) throws an exception (e.g. transient kafka connection issue)
    PinotLLCRealtimeSegmentManager segmentManagerSpy = spy(FakePinotLLCRealtimeSegmentManager.class);
    doThrow(new RuntimeException()).when(segmentManagerSpy).getPartitionIds(any(StreamConfig.class));
    List<PartitionGroupConsumptionStatus> partitionGroupConsumptionStatusList =
        List.of(new PartitionGroupConsumptionStatus(0, 12, new LongMsgOffset(123), new LongMsgOffset(234), "ONLINE"),
            new PartitionGroupConsumptionStatus(1, 12, new LongMsgOffset(123), new LongMsgOffset(345), "ONLINE"));
    doReturn(partitionGroupConsumptionStatusList).when(segmentManagerSpy)
        .getPartitionGroupConsumptionStatusList(idealState, streamConfigs);
    List<StreamMetadata> streamMetadataList = List.of(new StreamMetadata(streamConfigs.get(0), 2,
        List.of(new PartitionGroupMetadata(0, new LongMsgOffset(234)),
            new PartitionGroupMetadata(1, new LongMsgOffset(345)))));
    doReturn(streamMetadataList).when(segmentManagerSpy)
        .getNewStreamMetadataList(streamConfigs, partitionGroupConsumptionStatusList, idealState);
    partitionIds = segmentManagerSpy.getPartitionIds(streamConfigs, idealState);
    Assert.assertEquals(partitionIds.size(), 2);
  }

  @DataProvider
  public Object[][] smallestOffsetStreamCounts() {
    return new Object[][]{{1, false}, {2, false}, {2, true}, {3, true}};
  }

  @Test(dataProvider = "smallestOffsetStreamCounts")
  public void testFetchPartitionGroupIdToSmallestOffset(int numStreams, boolean mixedCriteria) {
    FakePinotLLCRealtimeSegmentManager segmentManager = spy(new FakePinotLLCRealtimeSegmentManager());
    List<StreamConfig> streamConfigs = new ArrayList<>();
    List<OffsetCriteria> originalCriteria = new ArrayList<>();
    for (int streamIndex = 0; streamIndex < numStreams; streamIndex++) {
      StreamConfig streamConfig = FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs();
      OffsetCriteria offsetCriteria = mixedCriteria && streamIndex % 2 == 1
          ? OffsetCriteria.SMALLEST_OFFSET_CRITERIA : OffsetCriteria.LARGEST_OFFSET_CRITERIA;
      streamConfig.setOffsetCriteria(offsetCriteria);
      streamConfigs.add(streamConfig);
      originalCriteria.add(offsetCriteria);
    }
    IdealState idealState = mock(IdealState.class);
    doAnswer(invocation -> {
      List<StreamMetadata> streamMetadataList = new ArrayList<>();
      for (int streamIndex = 0; streamIndex < streamConfigs.size(); streamIndex++) {
        StreamConfig streamConfig = streamConfigs.get(streamIndex);
        long offset = streamConfig.getOffsetCriteria().isSmallest() ? 10L : 100L;
        List<PartitionGroupMetadata> partitionGroupMetadataList = new ArrayList<>();
        for (int partitionId = 0; partitionId < 2; partitionId++) {
          partitionGroupMetadataList.add(new PartitionGroupMetadata(
              IngestionConfigUtils.getPinotPartitionIdFromStreamPartitionId(partitionId, streamIndex),
              new LongMsgOffset(offset + partitionId)));
        }
        streamMetadataList.add(new StreamMetadata(streamConfig, 2, partitionGroupMetadataList));
      }
      return streamMetadataList;
    }).when(segmentManager).getNewStreamMetadataList(eq(streamConfigs), any(), eq(idealState), eq(true));

    Map<Integer, StreamPartitionMsgOffset> smallestOffsets =
        segmentManager.fetchPartitionGroupIdToSmallestOffset(streamConfigs, idealState, Map.of());

    assertEquals(smallestOffsets.size(), numStreams * 2);
    for (int streamIndex = 0; streamIndex < numStreams; streamIndex++) {
      for (int partitionId = 0; partitionId < 2; partitionId++) {
        int pinotPartitionId =
            IngestionConfigUtils.getPinotPartitionIdFromStreamPartitionId(partitionId, streamIndex);
        assertEquals(smallestOffsets.get(pinotPartitionId).compareTo(new LongMsgOffset(10L + partitionId)), 0);
      }
      assertSame(streamConfigs.get(streamIndex).getOffsetCriteria(), originalCriteria.get(streamIndex));
    }
    verify(segmentManager).getNewStreamMetadataList(eq(streamConfigs), any(), eq(idealState), eq(true));
  }

  @Test
  public void testFetchSmallestOffsetRestoresCriteriaOnFailure() {
    FakePinotLLCRealtimeSegmentManager segmentManager = spy(new FakePinotLLCRealtimeSegmentManager());
    StreamConfig firstStreamConfig = FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs();
    firstStreamConfig.setOffsetCriteria(OffsetCriteria.LARGEST_OFFSET_CRITERIA);
    StreamConfig secondStreamConfig = FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs();
    secondStreamConfig.setOffsetCriteria(OffsetCriteria.SMALLEST_OFFSET_CRITERIA);
    List<StreamConfig> streamConfigs = List.of(firstStreamConfig, secondStreamConfig);
    IdealState idealState = mock(IdealState.class);
    RuntimeException failure = new RuntimeException("Failed to fetch stream metadata");
    doThrow(failure).when(segmentManager)
        .getNewStreamMetadataList(eq(streamConfigs), any(), eq(idealState), eq(true));

    assertSame(expectThrows(RuntimeException.class,
        () -> segmentManager.fetchPartitionGroupIdToSmallestOffset(streamConfigs, idealState, Map.of())), failure);

    assertSame(firstStreamConfig.getOffsetCriteria(), OffsetCriteria.LARGEST_OFFSET_CRITERIA);
    assertSame(secondStreamConfig.getOffsetCriteria(), OffsetCriteria.SMALLEST_OFFSET_CRITERIA);
  }

  /// Verifies that `buildPartitionGroupConsumptionStatusFromZKMetadata` produces the same results as
  /// `getPartitionGroupConsumptionStatusList` for the common case where IdealState and ZK metadata are in sync.
  /// This validates that the optimization in `fetchPartitionGroupIdToSmallestOffset` (reusing the pre-computed
  /// latestSegmentZKMetadataMap instead of rescanning the entire IdealState) does not change behavior.
  @Test
  public void testBuildPartitionGroupConsumptionStatusFromZKMetadataMatchesOriginal() {
    // Set up a table with 2 replicas, 5 instances, 4 partitions
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    setUpNewTable(segmentManager, 2, 5, 4);

    // Commit segments for partitions 0 and 1 to get a mix of ONLINE (DONE) and CONSUMING (IN_PROGRESS) segments
    for (int partitionGroupId = 0; partitionGroupId < 2; partitionGroupId++) {
      String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionGroupId, 0, CURRENT_TIME_MS).getSegmentName();
      CommittingSegmentDescriptor committingSegmentDescriptor = createCommittingSegmentDescriptor(segmentName);
      segmentManager.commitSegmentMetadata(REALTIME_TABLE_NAME, committingSegmentDescriptor);
    }

    // Build latestSegmentZKMetadataMap from the fake ZK metadata (same logic as getLatestSegmentZKMetadataMap)
    Map<Integer, SegmentZKMetadata> latestSegmentZKMetadataMap = new HashMap<>();
    for (Map.Entry<String, SegmentZKMetadata> entry : segmentManager._segmentZKMetadataMap.entrySet()) {
      LLCSegmentName llcSegmentName = new LLCSegmentName(entry.getKey());
      int partitionId = llcSegmentName.getPartitionGroupId();
      latestSegmentZKMetadataMap.merge(partitionId, entry.getValue(), (existing, candidate) -> {
        int existingSeq = new LLCSegmentName(existing.getSegmentName()).getSequenceNumber();
        int candidateSeq = new LLCSegmentName(candidate.getSegmentName()).getSequenceNumber();
        return candidateSeq > existingSeq ? candidate : existing;
      });
    }

    // Get results from both methods
    List<PartitionGroupConsumptionStatus> fromIdealState =
        segmentManager.getPartitionGroupConsumptionStatusList(segmentManager._idealState,
            segmentManager._streamConfigs);
    List<PartitionGroupConsumptionStatus> fromZKMetadata =
        segmentManager.buildPartitionGroupConsumptionStatusFromZKMetadata(latestSegmentZKMetadataMap,
            segmentManager._streamConfigs);

    // Sort both by partition group id for comparison
    fromIdealState.sort(Comparator.comparingInt(PartitionGroupConsumptionStatus::getPartitionGroupId));
    fromZKMetadata.sort(Comparator.comparingInt(PartitionGroupConsumptionStatus::getPartitionGroupId));

    // Verify same number of partitions
    assertEquals(fromIdealState.size(), fromZKMetadata.size(),
        "Both methods should return the same number of partitions");

    // Verify each partition has identical consumption status
    for (int i = 0; i < fromIdealState.size(); i++) {
      PartitionGroupConsumptionStatus isStatus = fromIdealState.get(i);
      PartitionGroupConsumptionStatus zkStatus = fromZKMetadata.get(i);

      assertEquals(zkStatus.getPartitionGroupId(), isStatus.getPartitionGroupId(),
          "Partition group id mismatch at index " + i);
      assertEquals(zkStatus.getSequenceNumber(), isStatus.getSequenceNumber(),
          "Sequence number mismatch for partition " + isStatus.getPartitionGroupId());
      assertEquals(zkStatus.getStartOffset().toString(), isStatus.getStartOffset().toString(),
          "Start offset mismatch for partition " + isStatus.getPartitionGroupId());
      String zkEnd = zkStatus.getEndOffset() != null ? zkStatus.getEndOffset().toString() : null;
      String isEnd = isStatus.getEndOffset() != null ? isStatus.getEndOffset().toString() : null;
      assertEquals(zkEnd, isEnd, "End offset mismatch for partition " + isStatus.getPartitionGroupId());
      assertEquals(zkStatus.getStatus(), isStatus.getStatus(),
          "Status mismatch for partition " + isStatus.getPartitionGroupId());
    }
  }

  @Test
  public void testReduceSegmentSizeAndReset() {
    // Set up a new table with 2 replicas, 5 instances, 4 partitions
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    setUpNewTable(segmentManager, 2, 5, 5);
    SegmentsValidationAndRetentionConfig segmentsValidationAndRetentionConfig =
        new SegmentsValidationAndRetentionConfig();
    segmentsValidationAndRetentionConfig.setRetentionTimeUnit(TimeUnit.DAYS.toString());
    segmentsValidationAndRetentionConfig.setRetentionTimeValue("3");
    segmentManager._tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    String segmentName = new ArrayList<>(segmentManager._segmentZKMetadataMap.keySet()).get(0);

    SegmentZKMetadata segmentZKMetadata = segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentName, null);
    int prevRowSize = segmentZKMetadata.getSizeThresholdToFlushSegment();
    segmentManager.reduceSegmentSizeAndReset(new LLCSegmentName(segmentName), 100);
    Assert.assertEquals(Math.min(100 / 2, prevRowSize / 2),
        segmentManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentName, null).getSizeThresholdToFlushSegment());
  }

  @Test
  public void testGetInstanceToConsumingSegments() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager realtimeSegmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    IdealState idealState = mock(IdealState.class);
    Map<String, Map<String, String>> map =
        Map.of("seg0", Map.of("i1", "CONSUMING", "i4", "ONLINE"), "seg1", Map.of("i2", "CONSUMING"), "seg2",
            Map.of("i3", "CONSUMING", "i2", "OFFLINE"), "seg3",
            Map.of("i4", "CONSUMING", "i2", "CONSUMING", "i3", "CONSUMING"), "seg4",
            Map.of("i5", "CONSUMING", "i1", "CONSUMING", "i3", "CONSUMING"));

    ZNRecord znRecord = mock(ZNRecord.class);
    when(znRecord.getMapFields()).thenReturn(map);
    when(idealState.getRecord()).thenReturn(znRecord);
    // Use TreeSet to ensure ordering
    Set<String> targetConsumingSegment = new TreeSet<>(map.keySet());

    Map<String, Queue<String>> instanceToConsumingSegments =
        realtimeSegmentManager.getInstanceToConsumingSegments(idealState, targetConsumingSegment);
    assertEquals(instanceToConsumingSegments,
        Map.of("i1", new LinkedList<>(List.of("seg0", "seg4")), "i2", new LinkedList<>(List.of("seg1", "seg3")), "i3",
            new LinkedList<>(List.of("seg2", "seg3", "seg4")), "i4", new LinkedList<>(List.of("seg3")), "i5",
            new LinkedList<>(List.of("seg4"))));
  }

  @Test
  public void getSegmentBatchList() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager realtimeSegmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);
    IdealState idealState = mock(IdealState.class);

    Map<String, Map<String, String>> map =
        Map.of("seg0", Map.of("i1", "CONSUMING", "i4", "ONLINE"), "seg1", Map.of("i2", "CONSUMING"), "seg2",
            Map.of("i3", "CONSUMING", "i2", "OFFLINE"), "seg3",
            Map.of("i4", "CONSUMING", "i2", "CONSUMING", "i3", "CONSUMING"), "seg4",
            Map.of("i5", "CONSUMING", "i1", "CONSUMING", "i3", "CONSUMING"), "seg5",
            Map.of("i6", "CONSUMING", "i1", "CONSUMING", "i3", "CONSUMING"), "seg6",
            Map.of("i7", "CONSUMING", "i1", "CONSUMING", "i3", "CONSUMING"));

    ZNRecord znRecord = mock(ZNRecord.class);
    when(znRecord.getMapFields()).thenReturn(map);
    when(idealState.getRecord()).thenReturn(znRecord);
    // Use TreeSet to ensure ordering
    Set<String> targetConsumingSegment = new TreeSet<>(map.keySet());

    List<Set<String>> segmentBatchList =
        realtimeSegmentManager.getSegmentBatchList(idealState, targetConsumingSegment, 2);
    assertEquals(segmentBatchList,
        List.of(Set.of("seg0", "seg1"), Set.of("seg2", "seg3"), Set.of("seg4", "seg5"), Set.of("seg6")));

    segmentBatchList = realtimeSegmentManager.getSegmentBatchList(idealState, targetConsumingSegment, 4);
    assertEquals(segmentBatchList, List.of(Set.of("seg0", "seg1", "seg2", "seg3"), Set.of("seg4", "seg5", "seg6")));
  }

  @Test
  public void getSegmentsYetToBeCommitted() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    FakePinotLLCRealtimeSegmentManager realtimeSegmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager);

    SegmentZKMetadata mockSegmentZKMetadataDone = mock(SegmentZKMetadata.class);
    when(mockSegmentZKMetadataDone.getStatus()).thenReturn(Status.DONE);

    SegmentZKMetadata mockSegmentZKMetadataUploaded = mock(SegmentZKMetadata.class);
    when(mockSegmentZKMetadataUploaded.getStatus()).thenReturn(Status.UPLOADED);

    SegmentZKMetadata mockSegmentZKMetadataInProgress = mock(SegmentZKMetadata.class);
    when(mockSegmentZKMetadataInProgress.getStatus()).thenReturn(Status.IN_PROGRESS);

    SegmentZKMetadata mockSegmentZKMetadataInCommitting = mock(SegmentZKMetadata.class);
    when(mockSegmentZKMetadataInCommitting.getStatus()).thenReturn(Status.COMMITTING);

    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s0")).thenReturn(mockSegmentZKMetadataDone);
    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s3")).thenReturn(mockSegmentZKMetadataDone);
    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s2")).thenReturn(mockSegmentZKMetadataUploaded);
    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s4")).thenReturn(mockSegmentZKMetadataInProgress);
    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s1")).thenReturn(null);
    when(mockHelixResourceManager.getSegmentZKMetadata("test", "s5")).thenReturn(mockSegmentZKMetadataInCommitting);

    Set<String> segmentsToCheck = ImmutableSet.of("s0", "s1", "s2", "s3", "s4", "s5");
    Set<String> segmentsYetToBeCommitted = realtimeSegmentManager.getSegmentsYetToBeCommitted("test", segmentsToCheck);
    assert ImmutableSet.of("s2", "s4", "s5").equals(segmentsYetToBeCommitted);
  }

  @Test
  public void testGetCommittingSegments() {
    // mock the behavior for PinotHelixResourceManager
    PinotHelixResourceManager pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    HelixManager helixManager = mock(HelixManager.class);
    HelixAdmin helixAdmin = mock(HelixAdmin.class);
    ZkHelixPropertyStore<ZNRecord> zkHelixPropertyStore =
        (ZkHelixPropertyStore<ZNRecord>) mock(ZkHelixPropertyStore.class);
    when(pinotHelixResourceManager.getHelixZkManager()).thenReturn(helixManager);
    when(helixManager.getClusterManagmentTool()).thenReturn(helixAdmin);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(pinotHelixResourceManager.getPropertyStore()).thenReturn(zkHelixPropertyStore);

    // init fake PinotLLCRealtimeSegmentManager
    ControllerConf controllerConfig = new ControllerConf();
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(pinotHelixResourceManager, controllerConfig);

    // Test table name
    String realtimeTableName = "githubEvents_2_REALTIME";

    // Create test segments
    List<String> testSegments = List.of("githubEvents_2__0__0__20250210T1142Z", "githubEvents_2__0__1__20250210T1142Z",
        "githubEvents_2__0__2__20250210T1142Z", "githubEvents_2__0__3__20250210T1142Z");

    // mock response of propertyStore
    String committingSegmentsListPath =
        ZKMetadataProvider.constructPropertyStorePathForPauselessDebugMetadata(realtimeTableName);

    ZNRecord znRecord = new ZNRecord(realtimeTableName);
    znRecord.setListField(COMMITTING_SEGMENTS, testSegments);

    when(zkHelixPropertyStore.get(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(
        znRecord);

    // mock response for fetching segmentZKMetadata with different scenarios
    // Segment 0: COMMITTING status
    SegmentZKMetadata segmentZKMetadata0 = mock(SegmentZKMetadata.class);
    when(segmentZKMetadata0.getStatus()).thenReturn(Status.COMMITTING);
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, testSegments.get(0))).thenReturn(
        segmentZKMetadata0);

    // Segment 1: null metadata (deleted)
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, testSegments.get(1))).thenReturn(null);

    // Segment 2: DONE status
    SegmentZKMetadata segmentZKMetadata2 = mock(SegmentZKMetadata.class);
    when(segmentZKMetadata2.getStatus()).thenReturn(Status.DONE);
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, testSegments.get(2))).thenReturn(
        segmentZKMetadata2);

    // Segment 3: COMMITTING status
    SegmentZKMetadata segmentZKMetadata3 = mock(SegmentZKMetadata.class);
    when(segmentZKMetadata3.getStatus()).thenReturn(Status.COMMITTING);
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, testSegments.get(3))).thenReturn(
        segmentZKMetadata3);

    // Execute test
    List<String> result = segmentManager.getCommittingSegments(realtimeTableName);

    // Verify results
    assertEquals(result, List.of(testSegments.get(0), testSegments.get(3)));

    // Test UPLOADED case
    when(segmentZKMetadata0.getStatus()).thenReturn(Status.UPLOADED);
    result = segmentManager.getCommittingSegments(realtimeTableName);
    assertEquals(result, List.of(testSegments.get(3)));

    // Test null case
    when(zkHelixPropertyStore.get(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(null);
    result = segmentManager.getCommittingSegments(realtimeTableName);
    assertTrue(result.isEmpty());

    // Test empty COMMITTING_SEGMENTS field
    ZNRecord emptyRecord = new ZNRecord("CommittingSegments");
    when(zkHelixPropertyStore.get(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(
        emptyRecord);
    result = segmentManager.getCommittingSegments(realtimeTableName);
    assertTrue(result.isEmpty());
  }

  @Test
  public void testSyncCommittingSegments()
      throws Exception {
    // Set up mocks for the resource management infrastructure
    PinotHelixResourceManager pinotHelixResourceManager = mock(PinotHelixResourceManager.class);
    HelixManager helixManager = mock(HelixManager.class);
    HelixAdmin helixAdmin = mock(HelixAdmin.class);
    ZkHelixPropertyStore<ZNRecord> zkHelixPropertyStore =
        (ZkHelixPropertyStore<ZNRecord>) mock(ZkHelixPropertyStore.class);

    // Configure basic mock behaviors
    when(pinotHelixResourceManager.getHelixZkManager()).thenReturn(helixManager);
    when(helixManager.getClusterManagmentTool()).thenReturn(helixAdmin);
    when(helixManager.getClusterName()).thenReturn(CLUSTER_NAME);
    when(pinotHelixResourceManager.getPropertyStore()).thenReturn(zkHelixPropertyStore);

    // Initialize the segment manager
    ControllerConf controllerConfig = new ControllerConf();
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(pinotHelixResourceManager, controllerConfig);

    String realtimeTableName = "testTable_REALTIME";
    String committingSegmentsListPath =
        ZKMetadataProvider.constructPropertyStorePathForPauselessDebugMetadata(realtimeTableName);

    // Create test segments with different states
    String committingSegment1 = "testTable__0__0__20250210T1142Z";
    String committingSegment2 = "testTable__0__1__20250210T1142Z";
    String doneSegment = "testTable__0__2__20250210T1142Z";

    // Set up segment metadata mocks
    SegmentZKMetadata committingMetadata1 = mock(SegmentZKMetadata.class);
    when(committingMetadata1.getStatus()).thenReturn(Status.COMMITTING);

    SegmentZKMetadata committingMetadata2 = mock(SegmentZKMetadata.class);
    when(committingMetadata2.getStatus()).thenReturn(Status.COMMITTING);

    SegmentZKMetadata doneMetadata = mock(SegmentZKMetadata.class);
    when(doneMetadata.getStatus()).thenReturn(Status.DONE);

    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, committingSegment1)).thenReturn(
        committingMetadata1);
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, committingSegment2)).thenReturn(
        committingMetadata2);
    when(pinotHelixResourceManager.getSegmentZKMetadata(realtimeTableName, doneSegment)).thenReturn(doneMetadata);

    // Test 1: Initial creation with mixed status segments
    List<String> newSegments = Arrays.asList(committingSegment1, committingSegment2);
    when(zkHelixPropertyStore.get(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(null);
    when(zkHelixPropertyStore.create(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(
        true);

    assertTrue(segmentManager.syncCommittingSegments(realtimeTableName, newSegments));

    // Test 2: Syncing with existing segments including DONE and missing metadata
    ZNRecord existingRecord = new ZNRecord(realtimeTableName);
    existingRecord.setListField(COMMITTING_SEGMENTS, Arrays.asList(committingSegment2, doneSegment));

    when(zkHelixPropertyStore.get(eq(committingSegmentsListPath), any(), eq(AccessOption.PERSISTENT))).thenReturn(
        existingRecord);
    when(zkHelixPropertyStore.set(eq(committingSegmentsListPath), any(), anyInt(),
        eq(AccessOption.PERSISTENT))).thenReturn(true);

    // There should not be any duplicates and the doneSegment should be removed from the list
    assertTrue(segmentManager.syncCommittingSegments(realtimeTableName,
        Arrays.asList(committingSegment1, committingSegment2)));
    assertEquals(new HashSet<>(existingRecord.getListField(COMMITTING_SEGMENTS)),
        new HashSet<>(List.of(committingSegment1, committingSegment2)));

    // Test 3: Error handling during ZooKeeper operations
    when(zkHelixPropertyStore.set(eq(committingSegmentsListPath), any(), anyInt(),
        eq(AccessOption.PERSISTENT))).thenThrow(new RuntimeException("ZooKeeper operation failed"));
    assertFalse(segmentManager.syncCommittingSegments(realtimeTableName, newSegments));
  }

  @Test
  public void testShouldRepairErrorSegmentsForPartialUpsertOrDedup() {
    PinotLLCRealtimeSegmentManager pinotLLCRealtimeSegmentManager = new FakePinotLLCRealtimeSegmentManager();
    Assert.assertFalse(
        pinotLLCRealtimeSegmentManager.shouldRepairErrorSegmentsForPartialUpsertOrDedup(DisasterRecoveryMode.DEFAULT));
    Assert.assertTrue(
        pinotLLCRealtimeSegmentManager.shouldRepairErrorSegmentsForPartialUpsertOrDedup(DisasterRecoveryMode.ALWAYS));
  }

  @Test
  public void testRepairSegmentsInErrorStateResetsCommittedSegmentsOnPauselessDedupTable()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    String committingPartialErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState,
        externalView, 0, 0, Status.COMMITTING, SegmentStateModel.ONLINE, SegmentStateModel.ERROR);
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 1, Status.COMMITTING,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    // The next segment of the partition whose COMMITTING segment stays in ERROR
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 2, Status.IN_PROGRESS,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    String donePartialErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 1,
        0, Status.DONE, SegmentStateModel.ONLINE, SegmentStateModel.ERROR);
    String doneAllErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 1, 1,
        Status.DONE, SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 1, 2, Status.IN_PROGRESS,
        SegmentStateModel.CONSUMING, SegmentStateModel.ERROR);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);

    segmentManager.repairSegmentsInErrorState(createPauselessTableConfig(new DedupConfig(), null), false);

    // Only the committed segments are reset: their ERROR replicas reload from a peer or the deep store. Resetting an
    // IN_PROGRESS segment would re-consume it, and the COMMITTING segment with every replica in ERROR needs
    // re-ingestion, both of which stay disallowed on a dedup table without the override.
    verify(mockHelixResourceManager).resetErrorReplicas(REALTIME_TABLE_NAME,
        Set.of(committingPartialErrorSegment, donePartialErrorSegment, doneAllErrorSegment));
    verify(mockHelixResourceManager, never()).resetSegment(any(), any(), any());
    verify(mockHelixResourceManager, never()).getDataInstanceAdminEndpoints(any());
    // The error count keeps counting segments with every replica in ERROR. The two left unrepaired are unrecoverable;
    // the IN_PROGRESS segment with a healthy replica is not, since its ERROR replica is reset once it commits.
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_ERROR_COUNT, 3L);
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 2L);
  }

  @Test
  public void testRepairSegmentsInErrorStateDoesNotReconsumeAfterErrorSegmentOnPauselessPartialUpsertTable()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    // Re-consuming the IN_PROGRESS segment would merge its rows against the previous values held by the COMMITTING
    // segment before it, which no replica has loaded
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 0, Status.COMMITTING,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 1, Status.IN_PROGRESS,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);

    segmentManager.repairSegmentsInErrorState(
        createPauselessTableConfig(null, new UpsertConfig(UpsertConfig.Mode.PARTIAL)), false);

    verify(mockHelixResourceManager, never()).resetErrorReplicas(any(), any());
    verify(mockHelixResourceManager, never()).resetSegment(any(), any(), any());
    verify(mockHelixResourceManager, never()).getDataInstanceAdminEndpoints(any());
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 2L);
  }

  @Test
  public void testRepairSegmentsInErrorStateReingestsAndReconsumesOnPauselessDedupTableWithOverride()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    String committingAllErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView,
        0, 0, Status.COMMITTING, SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    String inProgressAllErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView,
        0, 1, Status.IN_PROGRESS, SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);
    BiMap<String, String> serverEndpoints = HashBiMap.create(
        Map.of(Helix.PREFIX_OF_SERVER_INSTANCE + 0, "http://server0:8097", Helix.PREFIX_OF_SERVER_INSTANCE + 1,
            "http://server1:8097"));
    when(mockHelixResourceManager.getDataInstanceAdminEndpoints(serverEndpoints.keySet())).thenReturn(
        serverEndpoints);

    segmentManager.repairSegmentsInErrorState(createPauselessTableConfig(new DedupConfig(), null), true);

    // With the override, the COMMITTING segment is re-ingested on one of the servers hosting it, and the IN_PROGRESS
    // segment is reset so it re-consumes
    assertEquals(segmentManager._reingestionRequests.keySet(), Set.of(committingAllErrorSegment));
    assertTrue(serverEndpoints.containsValue(segmentManager._reingestionRequests.get(committingAllErrorSegment)));
    verify(mockHelixResourceManager).resetErrorReplicas(REALTIME_TABLE_NAME, Set.of(inProgressAllErrorSegment));
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 0L);
  }

  @Test
  public void testRepairSegmentsInErrorStateCountsFailedRepairsAsUnrecoverable()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 0, Status.COMMITTING,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    String donePartialErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 1,
        0, Status.DONE, SegmentStateModel.ONLINE, SegmentStateModel.ERROR);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);
    when(mockHelixResourceManager.getDataInstanceAdminEndpoints(any())).thenReturn(HashBiMap.create(
        Map.of(Helix.PREFIX_OF_SERVER_INSTANCE + 0, "http://server0:8097", Helix.PREFIX_OF_SERVER_INSTANCE + 1,
            "http://server1:8097")));
    segmentManager._failReingestion = true;
    when(mockHelixResourceManager.resetErrorReplicas(REALTIME_TABLE_NAME, Set.of(donePartialErrorSegment)))
        .thenReturn(Set.of(donePartialErrorSegment));

    // A failed reset fails the pass, as it did before resets were isolated per segment, after the gauge is set
    RuntimeException exception = expectThrows(RuntimeException.class,
        () -> segmentManager.repairSegmentsInErrorState(createPauselessTableConfig(null, null), false));
    assertTrue(exception.getMessage().contains(donePartialErrorSegment), exception.getMessage());
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 2L);
    // The failed re-ingestion trigger and the failed reset are each metered
    verify(mockControllerMetrics, times(2)).addMeteredTableValue(REALTIME_TABLE_NAME,
        ControllerMeter.LLC_ERROR_SEGMENT_REPAIR_FAILURES, 1L);
  }

  @Test
  public void testRepairSegmentsInErrorStateMetersFailedResetsOnNonPauselessTable() {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    String failedSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 0,
        Status.DONE, SegmentStateModel.ONLINE, SegmentStateModel.ERROR);
    String otherFailedSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 1, 0,
        Status.DONE, SegmentStateModel.ERROR, SegmentStateModel.ONLINE);
    String repairedSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 2, 0,
        Status.DONE, SegmentStateModel.ERROR, SegmentStateModel.ONLINE);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);
    Set<String> segmentsToReset = Set.of(failedSegment, otherFailedSegment, repairedSegment);
    Set<String> failedSegments = Set.of(failedSegment, otherFailedSegment);
    when(mockHelixResourceManager.resetErrorReplicas(REALTIME_TABLE_NAME, segmentsToReset)).thenReturn(
        failedSegments);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setNumReplicas(2)
        .setStreamConfigs(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap())
        .build();

    // The three segments are reset in one batch. The two failed ones are metered by their count, which a
    // non-pauseless table has no unrecoverable gauge for, and fail the pass as before.
    RuntimeException exception = expectThrows(RuntimeException.class,
        () -> segmentManager.repairSegmentsInErrorState(tableConfig, false));
    for (String segmentName : failedSegments) {
      assertTrue(exception.getMessage().contains(segmentName), exception.getMessage());
    }
    verify(mockHelixResourceManager).resetErrorReplicas(REALTIME_TABLE_NAME, segmentsToReset);
    verify(mockControllerMetrics).addMeteredTableValue(REALTIME_TABLE_NAME,
        ControllerMeter.LLC_ERROR_SEGMENT_REPAIR_FAILURES, 2L);
    verify(mockControllerMetrics, never()).setOrUpdateTableGauge(eq(REALTIME_TABLE_NAME),
        eq(ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT), anyLong());
  }

  @Test
  public void testRepairSegmentsInErrorStateCountsCommittingSegmentWithoutServerEndpointAsUnrecoverable()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 0, 0, Status.COMMITTING,
        SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);
    when(mockHelixResourceManager.getDataInstanceAdminEndpoints(any())).thenReturn(HashBiMap.create());

    segmentManager.repairSegmentsInErrorState(createPauselessTableConfig(null, null), false);

    assertTrue(segmentManager._reingestionRequests.isEmpty());
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 1L);
  }

  @Test
  public void testRepairSegmentsInErrorStateCountsSegmentsWithNoOtherSource()
      throws InvalidConfigException {
    PinotHelixResourceManager mockHelixResourceManager = mock(PinotHelixResourceManager.class);
    ControllerMetrics mockControllerMetrics = mock(ControllerMetrics.class);
    FakePinotLLCRealtimeSegmentManager segmentManager =
        new FakePinotLLCRealtimeSegmentManager(mockHelixResourceManager, mockControllerMetrics);
    IdealState idealState = new IdealState(REALTIME_TABLE_NAME);
    ExternalView externalView = new ExternalView(REALTIME_TABLE_NAME);
    // The commit has not updated the ideal state yet, so a reset would re-consume these segments. They wait for the
    // commit, which the second one has no replica left to finish.
    String committingStillConsumingSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState,
        externalView, 0, 0, Status.COMMITTING, SegmentStateModel.CONSUMING, SegmentStateModel.ERROR);
    String committingStillConsumingWithoutConsumerSegment = addSegmentForErrorRepair(mockHelixResourceManager,
        idealState, externalView, 0, 1, Status.COMMITTING, SegmentStateModel.OFFLINE, SegmentStateModel.ERROR);
    for (String segmentName : List.of(committingStillConsumingSegment,
        committingStillConsumingWithoutConsumerSegment)) {
      idealState.setPartitionState(segmentName, Helix.PREFIX_OF_SERVER_INSTANCE + 0, SegmentStateModel.CONSUMING);
      idealState.setPartitionState(segmentName, Helix.PREFIX_OF_SERVER_INSTANCE + 1, SegmentStateModel.CONSUMING);
    }
    // Not in the deep store yet: reset, since the ERROR replica may load a local copy or wait for the other replica.
    // With no ONLINE or CONSUMING replica, only a local copy is left.
    String committingWithConsumingReplicaSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState,
        externalView, 1, 0, Status.COMMITTING, SegmentStateModel.CONSUMING, SegmentStateModel.ERROR);
    String committingWithOfflineReplicaSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState,
        externalView, 2, 0, Status.COMMITTING, SegmentStateModel.OFFLINE, SegmentStateModel.ERROR);
    // Committed with a peer download URL
    String peerDownloadOnlineSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView, 3,
        0, Status.DONE, SegmentStateModel.ONLINE, SegmentStateModel.ERROR);
    String peerDownloadAllErrorSegment = addSegmentForErrorRepair(mockHelixResourceManager, idealState, externalView,
        3, 1, Status.DONE, SegmentStateModel.ERROR, SegmentStateModel.ERROR);
    for (String segmentName : List.of(peerDownloadOnlineSegment, peerDownloadAllErrorSegment)) {
      SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
      segmentZKMetadata.setStatus(Status.DONE);
      segmentZKMetadata.setDownloadUrl(METADATA_URI_FOR_PEER_DOWNLOAD);
      when(mockHelixResourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentName)).thenReturn(
          segmentZKMetadata);
    }
    segmentManager._idealState = idealState;
    when(mockHelixResourceManager.getTableExternalView(REALTIME_TABLE_NAME)).thenReturn(externalView);
    Set<String> segmentsToReset = Set.of(committingWithConsumingReplicaSegment, committingWithOfflineReplicaSegment,
        peerDownloadOnlineSegment, peerDownloadAllErrorSegment);
    // A segment whose reset also fails is counted once
    when(mockHelixResourceManager.resetErrorReplicas(REALTIME_TABLE_NAME, segmentsToReset)).thenReturn(
        Set.of(peerDownloadAllErrorSegment));

    expectThrows(RuntimeException.class,
        () -> segmentManager.repairSegmentsInErrorState(createPauselessTableConfig(null, null), false));

    verify(mockHelixResourceManager).resetErrorReplicas(REALTIME_TABLE_NAME, segmentsToReset);
    verify(mockControllerMetrics).setOrUpdateTableGauge(REALTIME_TABLE_NAME,
        ControllerGauge.PAUSELESS_SEGMENTS_IN_UNRECOVERABLE_ERROR_COUNT, 3L);
  }

  private static TableConfig createPauselessTableConfig(@Nullable DedupConfig dedupConfig,
      @Nullable UpsertConfig upsertConfig) {
    IngestionConfig ingestionConfig = new IngestionConfig();
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(
        List.of(FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap()));
    streamIngestionConfig.setPauselessConsumptionEnabled(true);
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    return new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setNumReplicas(2)
        .setIngestionConfig(ingestionConfig)
        .setDedupConfig(dedupConfig)
        .setUpsertConfig(upsertConfig)
        .build();
  }

  /// Adds a segment with one replica per given external view state, hosted on servers 0, 1, ..., and mocks its ZK
  /// metadata status. Returns the segment name.
  private static String addSegmentForErrorRepair(PinotHelixResourceManager mockHelixResourceManager,
      IdealState idealState, ExternalView externalView, int partitionId, int sequenceNumber, Status status,
      String... replicaStates) {
    String segmentName = new LLCSegmentName(RAW_TABLE_NAME, partitionId, sequenceNumber, CURRENT_TIME_MS)
        .getSegmentName();
    String idealStateState = status == Status.IN_PROGRESS ? SegmentStateModel.CONSUMING : SegmentStateModel.ONLINE;
    for (int i = 0; i < replicaStates.length; i++) {
      String server = Helix.PREFIX_OF_SERVER_INSTANCE + i;
      idealState.setPartitionState(segmentName, server, idealStateState);
      externalView.setState(segmentName, server, replicaStates[i]);
    }
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentName);
    segmentZKMetadata.setStatus(status);
    when(mockHelixResourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, segmentName)).thenReturn(
        segmentZKMetadata);
    return segmentName;
  }

  @Test
  public void testOnChangeUpdatesMaxSegmentCompletionTime() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();

    // Verify default value
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(),
        PinotLLCRealtimeSegmentManager.DEFAULT_MAX_SEGMENT_COMPLETION_TIME_MILLIS);

    // Update via cluster config
    String configKey = PinotLLCRealtimeSegmentManager.MAX_SEGMENT_COMPLETION_TIME_MILLIS_KEY;
    Map<String, String> clusterConfigs = new HashMap<>();
    clusterConfigs.put(configKey, "600000");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);

    // Update with a different value
    clusterConfigs.put(configKey, "900000");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 900_000L);

    // Remove config — should revert to default
    clusterConfigs.remove(configKey);
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(),
        PinotLLCRealtimeSegmentManager.DEFAULT_MAX_SEGMENT_COMPLETION_TIME_MILLIS);

    // Invalid value — should keep current value
    clusterConfigs.put(configKey, "600000");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);
    clusterConfigs.put(configKey, "not_a_number");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);

    // Non-positive value — should keep current value
    clusterConfigs.put(configKey, "0");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);
    clusterConfigs.put(configKey, "-100");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);

    // Unrelated config change — should not affect value
    clusterConfigs.put(configKey, "600000");
    segmentManager.onChange(Set.of(configKey), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);
    segmentManager.onChange(Set.of("some.other.config"), clusterConfigs);
    assertEquals(segmentManager.getMaxSegmentCompletionTimeMillis(), 600_000L);
  }

  @Test
  public void testGetPartitionMetadataFromTableConfig() {
    FakePinotLLCRealtimeSegmentManager segmentManager = new FakePinotLLCRealtimeSegmentManager();
    Map<String, String> singleStreamConfigMap =
        FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap();
    SegmentPartitionConfig partitionConfig = new SegmentPartitionConfig(
        Map.of("col", new ColumnPartitionConfig("Modulo", 4, null)));

    // No SegmentPartitionConfig → null
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setStreamConfigs(singleStreamConfigMap).build();
    assertNull(segmentManager.getPartitionMetadataFromTableConfig(tableConfig, 2, 4));

    // Single-stream: perStreamNumPartitions = numPartitionGroups
    tableConfig.getIndexingConfig().setSegmentPartitionConfig(partitionConfig);
    SegmentPartitionMetadata metadata = segmentManager.getPartitionMetadataFromTableConfig(tableConfig, 2, 4);
    assertNotNull(metadata);
    ColumnPartitionMetadata colMetadata = metadata.getColumnPartitionMap().get("col");
    assertEquals(colMetadata.getNumPartitions(), 4);
    assertEquals(colMetadata.getPartitions(), Set.of(2));

    // Multi-stream, even distribution: perStreamNumPartitions = numPartitionGroups / numStreams
    // 2 streams × 4 partitions each = 8 total partition groups
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setStreamIngestionConfig(
        new StreamIngestionConfig(Arrays.asList(singleStreamConfigMap, singleStreamConfigMap)));
    TableConfig multiStreamTableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).setIngestionConfig(ingestionConfig)
            .build();
    multiStreamTableConfig.getIndexingConfig().setSegmentPartitionConfig(partitionConfig);

    // Stream 0, partition 2: Pinot partition ID = 0 * 10000 + 2 = 2
    metadata = segmentManager.getPartitionMetadataFromTableConfig(multiStreamTableConfig, 2, 8);
    assertNotNull(metadata);
    colMetadata = metadata.getColumnPartitionMap().get("col");
    assertEquals(colMetadata.getNumPartitions(), 4,
        "Multi-stream partition count must be per-stream (numPartitionGroups / numStreams), not total");
    assertEquals(colMetadata.getPartitions(), Set.of(2));

    // Stream 1, partition 3: Pinot partition ID = 1 * 10000 + 3 = 10003
    int stream1Partition3 = IngestionConfigUtils.PARTITION_PADDING_OFFSET + 3;
    metadata = segmentManager.getPartitionMetadataFromTableConfig(multiStreamTableConfig, stream1Partition3, 8);
    assertNotNull(metadata);
    colMetadata = metadata.getColumnPartitionMap().get("col");
    assertEquals(colMetadata.getNumPartitions(), 4);
    assertEquals(colMetadata.getPartitions(), Set.of(3));

    // Multi-stream, uneven distribution: numPartitionGroups not divisible by numStreams → null
    assertNull(segmentManager.getPartitionMetadataFromTableConfig(multiStreamTableConfig, 0, 7),
        "Uneven partition distribution across streams must return null");
  }

  /// ///////////////////////////////////////////////////////////////////////////////
  // Fake classes

  /// //////////////////////////////////////////////////////////////////////////////

  private static class FakePinotLLCRealtimeSegmentManager extends PinotLLCRealtimeSegmentManager {
    static final ControllerConf CONTROLLER_CONF = new ControllerConf();

    static {
      CONTROLLER_CONF.setDataDir(TEMP_DIR.toString());
    }

    int _numReplicas;
    TableConfig _tableConfig;
    List<StreamConfig> _streamConfigs;
    int _numInstances;
    InstancePartitions _consumingInstancePartitions;
    Map<String, SegmentZKMetadata> _segmentZKMetadataMap = new HashMap<>();
    Map<String, Integer> _segmentZKMetadataVersionMap = new HashMap<>();
    Map<String, Long> _segmentZKMetadataModifiedTimeMap = new HashMap<>();
    long _currentTimeMs = CURRENT_TIME_MS;
    IdealState _idealState;
    int _numPartitions;
    List<StreamMetadata> _streamMetadataList = null;
    boolean _exceededMaxSegmentCompletionTime = false;
    // Segments that exceed the max segment completion time even when _exceededMaxSegmentCompletionTime is false
    Set<String> _segmentsExceedingMaxSegmentCompletionTime = new HashSet<>();
    // Whether to list the LLC segments in reverse order
    boolean _reverseLLCSegments = false;
    // Number of upcoming IdealState updates on segment completion that fail without being applied
    int _numFailedIdealStateUpdates = 0;
    // Number of upcoming IdealState updates on segment completion that are applied but reported as failed
    int _numAppliedButFailedIdealStateUpdates = 0;
    // Whether to update the IdealState on segment completion through the production code path
    boolean _useProductionIdealStateUpdate = false;
    // Whether to create segment ZK metadata if absent through the production code path
    boolean _useProductionCreateIfAbsent = false;
    // Runs before creating the new segment ZK metadata (step 2) of a segment commit
    Runnable _beforeNewSegmentZKMetadata = () -> {
    };
    // Runs before updating the IdealState (step 3) of a segment commit
    Runnable _beforeCommitIdealStateUpdate = () -> {
    };
    // Runs before removing the ZK metadata of the new segments that a segment commit did not add to the IdealState
    Runnable _beforeRemovingUnusedNewSegments = () -> {
    };
    FileUploadDownloadClient _mockedFileUploadDownloadClient;
    PinotHelixResourceManager _mockResourceManager;
    // Segment name to the server endpoint re-ingestion was triggered on
    Map<String, String> _reingestionRequests = new HashMap<>();
    boolean _failReingestion = false;

    FakePinotLLCRealtimeSegmentManager() {
      this(createMockedResourceManager());
    }

    FakePinotLLCRealtimeSegmentManager(PinotHelixResourceManager pinotHelixResourceManager, ControllerConf config) {
      super(pinotHelixResourceManager, config, mock(ControllerMetrics.class));
      _mockResourceManager = pinotHelixResourceManager;
    }

    FakePinotLLCRealtimeSegmentManager(PinotHelixResourceManager pinotHelixResourceManager) {
      this(pinotHelixResourceManager, mock(ControllerMetrics.class));
    }

    FakePinotLLCRealtimeSegmentManager(PinotHelixResourceManager pinotHelixResourceManager,
        ControllerMetrics controllerMetrics) {
      super(pinotHelixResourceManager, CONTROLLER_CONF, controllerMetrics);
      _mockResourceManager = pinotHelixResourceManager;
    }

    FakePinotLLCRealtimeSegmentManager(ControllerMetrics controllerMetrics) {
      super(createMockedResourceManager(), CONTROLLER_CONF, controllerMetrics);
    }

    FakePinotLLCRealtimeSegmentManager(PinotHelixResourceManager pinotHelixResourceManager,
        boolean enablePartialOfflineReplicaRepair) {
      super(pinotHelixResourceManager, createControllerConf(enablePartialOfflineReplicaRepair),
          mock(ControllerMetrics.class));
      _mockResourceManager = pinotHelixResourceManager;
    }

    private static ControllerConf createControllerConf(boolean enablePartialOfflineReplicaRepair) {
      ControllerConf config = new ControllerConf();
      config.setDataDir(TEMP_DIR.toString());
      config.setProperty(ControllerConf.ControllerPeriodicTasksConf.ENABLE_PARTIAL_OFFLINE_REPLICA_REPAIR,
          enablePartialOfflineReplicaRepair);
      return config;
    }

    private static PinotHelixResourceManager createMockedResourceManager() {
      PinotHelixResourceManager mockResourceManager = mock(PinotHelixResourceManager.class);
      HelixManager mockHelixManager = mock(HelixManager.class);
      HelixAdmin mockHelixAdmin = mock(HelixAdmin.class);
      ZkHelixPropertyStore mockPropertyStore = mock(ZkHelixPropertyStore.class);
      ClusterMessagingService mockMessagingService = mock(org.apache.helix.ClusterMessagingService.class);
      when(mockResourceManager.getHelixZkManager()).thenReturn(mockHelixManager);
      when(mockResourceManager.getHelixAdmin()).thenReturn(mockHelixAdmin);
      when(mockResourceManager.getPropertyStore()).thenReturn(mockPropertyStore);
      when(mockResourceManager.getHelixClusterName()).thenReturn(CLUSTER_NAME);
      when(mockHelixManager.getMessagingService()).thenReturn(mockMessagingService);
      when(mockMessagingService.send(any(), any())).thenReturn(1);
      return mockResourceManager;
    }

    void makeTableConfig() {
      Map<String, String> streamConfigs = FakeStreamConfigUtils.getDefaultLowLevelStreamConfigs().getStreamConfigsMap();
      _tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
          .setNumReplicas(_numReplicas)
          .setStreamConfigs(streamConfigs)
          .build();
      _streamConfigs = IngestionConfigUtils.getStreamConfigs(_tableConfig);
    }

    void makeTableConfig(Map<String, String> streamConfigMap) {
      _tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
          .setNumReplicas(_numReplicas)
          .setStreamConfigs(streamConfigMap)
          .build();
      _streamConfigs = IngestionConfigUtils.getStreamConfigs(_tableConfig);
    }

    void makeConsumingInstancePartitions() {
      List<String> instances = new ArrayList<>(_numInstances);
      for (int i = 0; i < _numInstances; i++) {
        instances.add(Helix.PREFIX_OF_SERVER_INSTANCE + i);
      }
      _consumingInstancePartitions =
          new InstancePartitions(InstancePartitionsType.CONSUMING.getInstancePartitionsName(RAW_TABLE_NAME));
      _consumingInstancePartitions.setInstances(0, 0, instances);
    }

    public void setUpNewTable() {
      setUpNewTable(_tableConfig, new IdealState(REALTIME_TABLE_NAME));
    }

    public void ensureAllPartitionsConsuming() {
      ensureAllPartitionsConsuming(_tableConfig, _streamConfigs, _idealState,
          getNewStreamMetadataList(_streamConfigs, List.of(), mock(IdealState.class)), null);
    }

    @Override
    FileUploadDownloadClient initFileUploadDownloadClient() {
      FileUploadDownloadClient fileUploadDownloadClient = mock(FileUploadDownloadClient.class);
      _mockedFileUploadDownloadClient = fileUploadDownloadClient;
      return fileUploadDownloadClient;
    }

    @Override
    public TableConfig getTableConfig(String realtimeTableName) {
      return _tableConfig;
    }

    @Override
    InstancePartitions getConsumingInstancePartitions(TableConfig tableConfig) {
      return _consumingInstancePartitions;
    }

    @Override
    List<String> getAllSegments(String realtimeTableName) {
      return new ArrayList<>(_segmentZKMetadataMap.keySet());
    }

    @Override
    List<String> getLLCSegments(String realtimeTableName) {
      List<String> llcSegments = new ArrayList<>(_segmentZKMetadataMap.keySet());
      if (_reverseLLCSegments) {
        Collections.reverse(llcSegments);
      }
      return llcSegments;
    }

    @Override
    protected SegmentZKMetadata getSegmentZKMetadata(String realtimeTableName, String segmentName,
        @Nullable Stat stat) {
      Preconditions.checkState(_segmentZKMetadataMap.containsKey(segmentName));
      if (stat != null) {
        stat.setVersion(_segmentZKMetadataVersionMap.get(segmentName));
        stat.setMtime(_segmentZKMetadataModifiedTimeMap.getOrDefault(segmentName, CURRENT_TIME_MS));
      }
      return new SegmentZKMetadata(new ZNRecord(_segmentZKMetadataMap.get(segmentName).toZNRecord()));
    }

    @Override
    void persistSegmentZKMetadata(String realtimeTableName, SegmentZKMetadata segmentZKMetadata, int expectedVersion) {
      String segmentName = segmentZKMetadata.getSegmentName();
      int version = _segmentZKMetadataVersionMap.getOrDefault(segmentName, -1);
      if (expectedVersion != -1) {
        Preconditions.checkState(expectedVersion == version);
      }
      _segmentZKMetadataMap.put(segmentName, segmentZKMetadata);
      _segmentZKMetadataVersionMap.put(segmentName, version + 1);
      _segmentZKMetadataModifiedTimeMap.put(segmentName, _currentTimeMs);
    }

    @Override
    boolean segmentZKMetadataExists(String realtimeTableName, String segmentName) {
      return _segmentZKMetadataMap.containsKey(segmentName);
    }

    @Override
    boolean createSegmentZKMetadataIfAbsent(String realtimeTableName, SegmentZKMetadata segmentZKMetadata) {
      if (_useProductionCreateIfAbsent) {
        return super.createSegmentZKMetadataIfAbsent(realtimeTableName, segmentZKMetadata);
      }
      if (_segmentZKMetadataMap.containsKey(segmentZKMetadata.getSegmentName())) {
        return false;
      }
      persistSegmentZKMetadata(realtimeTableName, segmentZKMetadata, -1);
      return true;
    }

    @Override
    protected void preProcessNewSegmentZKMetadata() {
      _beforeNewSegmentZKMetadata.run();
    }

    @Override
    protected void preProcessCommitIdealStateUpdate() {
      _beforeCommitIdealStateUpdate.run();
    }

    /// Like the production removal, which is fenced against concurrent updates, only removes the segments that are
    /// IN_PROGRESS and not in the IdealState when they are removed.
    @Override
    void removeUnusedNewSegmentsZKMetadata(String realtimeTableName, Set<String> segmentNames) {
      _beforeRemovingUnusedNewSegments.run();
      for (String segmentName : segmentNames) {
        SegmentZKMetadata segmentZKMetadata = _segmentZKMetadataMap.get(segmentName);
        if (segmentZKMetadata != null && segmentZKMetadata.getStatus() == Status.IN_PROGRESS
            && !_idealState.getRecord().getMapFields().containsKey(segmentName)) {
          _segmentZKMetadataMap.remove(segmentName);
          _segmentZKMetadataVersionMap.remove(segmentName);
        }
      }
    }

    @Override
    public IdealState getIdealState(String realtimeTableName) {
      return _idealState;
    }

    @Override
    protected void setIdealState(String realtimeTableName, IdealState idealState) {
      _idealState = idealState;
    }

    @Override
    IdealState updateIdealStateOnSegmentCompletion(String realtimeTableName, String committingSegmentName,
        String newSegmentName, SegmentAssignment segmentAssignment,
        Map<InstancePartitionsType, InstancePartitions> instancePartitionsMap) {
      if (_useProductionIdealStateUpdate) {
        return super.updateIdealStateOnSegmentCompletion(realtimeTableName, committingSegmentName, newSegmentName,
            segmentAssignment, instancePartitionsMap);
      }
      if (_numFailedIdealStateUpdates > 0) {
        _numFailedIdealStateUpdates--;
        throw new RuntimeException("Injected IdealState update failure");
      }
      Map<String, String> committingSegmentInstanceStateMap = _idealState.getInstanceStateMap(committingSegmentName);
      Preconditions.checkState(
          committingSegmentInstanceStateMap != null && committingSegmentInstanceStateMap.containsValue(
              SegmentStateModel.CONSUMING), "Failed to find instance in CONSUMING state in IdealState for segment: %s",
          committingSegmentName);
      updateInstanceStatesForNewConsumingSegment(_idealState, committingSegmentName,
          isTablePaused(_idealState) || isTopicPaused(_idealState, committingSegmentName) ? null : newSegmentName,
          segmentAssignment, instancePartitionsMap);
      if (_numAppliedButFailedIdealStateUpdates > 0) {
        _numAppliedButFailedIdealStateUpdates--;
        throw new RuntimeException("Injected IdealState update failure after applying the update");
      }
      return _idealState;
    }

    @Override
    Set<Integer> getPartitionIds(StreamConfig streamConfig) {
      if (_streamMetadataList != null) {
        throw new UnsupportedOperationException();
      }
      return IntStream.range(0, _numPartitions).boxed().collect(Collectors.toSet());
    }

    @Override
    List<StreamMetadata> getNewStreamMetadataList(List<StreamConfig> streamConfigs,
        List<PartitionGroupConsumptionStatus> currentPartitionGroupConsumptionStatusList, IdealState idealState) {
      if (_streamMetadataList != null) {
        return _streamMetadataList;
      } else {
        List<PartitionGroupMetadata> partitionGroupMetadataList = IntStream.range(0, _numPartitions)
            .mapToObj(i -> new PartitionGroupMetadata(i, PARTITION_OFFSET))
            .collect(Collectors.toList());
        return List.of(
            new StreamMetadata(streamConfigs.get(0), _numPartitions, partitionGroupMetadataList));
      }
    }

    @Override
    List<StreamMetadata> getNewStreamMetadataList(List<StreamConfig> streamConfigs,
        List<PartitionGroupConsumptionStatus> currentPartitionGroupConsumptionStatusList, IdealState idealState,
        boolean forceGetOffsetFromStream) {
      return getNewStreamMetadataList(streamConfigs, currentPartitionGroupConsumptionStatusList, idealState);
    }

    @Override
    protected boolean isExceededMaxSegmentCompletionTime(String realtimeTableName, String segmentName,
        long currentTimeMs) {
      return _exceededMaxSegmentCompletionTime || _segmentsExceedingMaxSegmentCompletionTime.contains(segmentName);
    }

    @Override
    long getCurrentTimeMs() {
      return _currentTimeMs;
    }

    @Override
    void triggerReingestion(String serverHostPort, String segmentName)
        throws IOException {
      if (_failReingestion) {
        throw new IOException("Injected re-ingestion failure for segment: " + segmentName);
      }
      _reingestionRequests.put(segmentName, serverHostPort);
    }
  }

  private static class FakePinotLLCRealtimeSegmentManagerII extends FakePinotLLCRealtimeSegmentManager {
    enum Scenario {
      ZK_VERSION_CHANGED, METADATA_STATUS_CHANGED
    }

    final Scenario _scenario;

    FakePinotLLCRealtimeSegmentManagerII(Scenario scenario) {
      super();
      _scenario = scenario;
    }

    @Override
    protected SegmentZKMetadata getSegmentZKMetadata(String realtimeTableName, String segmentName,
        @Nullable Stat stat) {
      SegmentZKMetadata segmentZKMetadata = super.getSegmentZKMetadata(realtimeTableName, segmentName, stat);
      switch (_scenario) {
        case ZK_VERSION_CHANGED:
          // Mock another controller updated the segment ZK metadata during the process
          if (stat != null) {
            persistSegmentZKMetadata(realtimeTableName, segmentZKMetadata, stat.getVersion());
          }
          break;
        case METADATA_STATUS_CHANGED:
          // Mock another controller has updated the status of the segment ZK metadata
          segmentZKMetadata.setStatus(Status.DONE);
          break;
        default:
          break;
      }
      return segmentZKMetadata;
    }
  }
}
