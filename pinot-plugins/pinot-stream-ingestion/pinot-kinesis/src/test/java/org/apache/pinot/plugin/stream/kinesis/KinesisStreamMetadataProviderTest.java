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
package org.apache.pinot.plugin.stream.kinesis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.pinot.spi.stream.BytesStreamMessage;
import org.apache.pinot.spi.stream.ConsumerPartitionState;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.PartitionGroupConsumer;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.PartitionGroupMetadata;
import org.apache.pinot.spi.stream.PartitionLagState;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.apache.pinot.spi.stream.StreamMessageMetadata;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.kinesis.model.SequenceNumberRange;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.ShardIteratorType;

import static org.apache.pinot.plugin.stream.kinesis.KinesisStreamMetadataProvider.SHARD_ID_PREFIX;
import static org.apache.pinot.spi.stream.OffsetCriteria.LARGEST_OFFSET_CRITERIA;
import static org.apache.pinot.spi.stream.OffsetCriteria.SMALLEST_OFFSET_CRITERIA;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


public class KinesisStreamMetadataProviderTest {
  private static final String STREAM_NAME = "kinesis-test";
  private static final String AWS_REGION = "us-west-2";
  private static final String SHARD_ID_0 = "0";
  private static final String SHARD_ID_1 = "1";
  private static final String SHARD_ID_2 = "2";
  private static final String CLIENT_ID = "dummy";
  private static final int TIMEOUT = 1000;

  private KinesisConnectionHandler _kinesisConnectionHandler;
  private KinesisStreamMetadataProvider _kinesisStreamMetadataProvider;
  private StreamConsumerFactory _streamConsumerFactory;
  private PartitionGroupConsumer _partitionGroupConsumer;

  private StreamConfig getStreamConfig() {
    Map<String, String> props = new HashMap<>();
    props.put(KinesisConfig.REGION, AWS_REGION);
    props.put(KinesisConfig.MAX_RECORDS_TO_FETCH, "10");
    props.put(KinesisConfig.SHARD_ITERATOR_TYPE, ShardIteratorType.AT_SEQUENCE_NUMBER.toString());
    props.put(StreamConfigProperties.STREAM_TYPE, "kinesis");
    props.put("stream.kinesis.topic.name", STREAM_NAME);
    props.put("stream.kinesis.decoder.class.name", "ABCD");
    props.put("stream.kinesis.consumer.factory.class.name",
        "org.apache.pinot.plugin.stream.kinesis.KinesisConsumerFactory");
    return new StreamConfig("", props);
  }

  private StreamConfig getStreamConfig(int fetchTimeoutMs) {
    Map<String, String> props = new HashMap<>(getStreamConfig().getStreamConfigsMap());
    props.put("stream.kinesis." + StreamConfigProperties.STREAM_FETCH_TIMEOUT_MILLIS, String.valueOf(fetchTimeoutMs));
    return new StreamConfig("", props);
  }

  /// Provider whose end-of-shard probe loop reads `clockMs` instead of the monotonic clock, so the time budget is
  /// driven entirely by what the mocked consumer does.
  private KinesisStreamMetadataProvider providerWithClock(StreamConfig streamConfig, AtomicLong clockMs) {
    return new KinesisStreamMetadataProvider(CLIENT_ID, streamConfig, _kinesisConnectionHandler,
        _streamConsumerFactory) {
      @Override
      long nowMs() {
        return clockMs.get();
      }
    };
  }

  @BeforeMethod
  public void setupTest() {
    KinesisStreamMetadataProvider.clearConfirmedEnds();
    _kinesisConnectionHandler = mock(KinesisConnectionHandler.class);
    _streamConsumerFactory = mock(StreamConsumerFactory.class);
    _partitionGroupConsumer = mock(PartitionGroupConsumer.class);
    _kinesisStreamMetadataProvider =
        new KinesisStreamMetadataProvider(CLIENT_ID, getStreamConfig(), _kinesisConnectionHandler,
            _streamConsumerFactory);
  }

  @Test
  public void getPartitionsGroupInfoListTest()
      throws Exception {
    Shard shard0 = Shard.builder().shardId(SHARD_ID_0)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    Shard shard1 = Shard.builder().shardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();

    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(shard0, shard1));

    List<PartitionGroupMetadata> result =
        _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(), new ArrayList<>(),
            TIMEOUT);

    Assert.assertEquals(result.size(), 2);
    Assert.assertEquals(result.get(0).getPartitionGroupId(), 0);
    Assert.assertEquals(result.get(1).getPartitionGroupId(), 1);
  }

  @Test
  public void fetchStreamPartitionOffsetTest() {
    Shard shard0 = Shard.builder().shardId(SHARD_ID_PREFIX + SHARD_ID_0)
        .sequenceNumberRange(
            SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber("100").build()).build();
    Shard shard1 = Shard.builder().shardId(SHARD_ID_PREFIX + SHARD_ID_1)
        .sequenceNumberRange(
            SequenceNumberRange.builder().startingSequenceNumber("2").endingSequenceNumber("200").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(shard0, shard1));

    KinesisStreamMetadataProvider kinesisStreamMetadataProviderShard0 =
        new KinesisStreamMetadataProvider(CLIENT_ID, getStreamConfig(), SHARD_ID_0, _kinesisConnectionHandler,
            _streamConsumerFactory);
    Assert.assertEquals(kinesisStreamMetadataProviderShard0.fetchPartitionCount(TIMEOUT), 2);

    KinesisPartitionGroupOffset kinesisPartitionGroupOffset =
        (KinesisPartitionGroupOffset) kinesisStreamMetadataProviderShard0.fetchStreamPartitionOffset(
            SMALLEST_OFFSET_CRITERIA, TIMEOUT);
    Assert.assertEquals(kinesisPartitionGroupOffset.getShardId(), SHARD_ID_PREFIX + SHARD_ID_0);
    Assert.assertEquals(kinesisPartitionGroupOffset.getSequenceNumber(), "1");

    kinesisPartitionGroupOffset =
        (KinesisPartitionGroupOffset) kinesisStreamMetadataProviderShard0.fetchStreamPartitionOffset(
            LARGEST_OFFSET_CRITERIA, TIMEOUT);
    Assert.assertEquals(kinesisPartitionGroupOffset.getShardId(), SHARD_ID_PREFIX + SHARD_ID_0);
    Assert.assertEquals(kinesisPartitionGroupOffset.getSequenceNumber(), "100");

    KinesisStreamMetadataProvider kinesisStreamMetadataProviderShard1 =
        new KinesisStreamMetadataProvider(CLIENT_ID, getStreamConfig(), SHARD_ID_1, _kinesisConnectionHandler,
            _streamConsumerFactory);
    Assert.assertEquals(kinesisStreamMetadataProviderShard1.fetchPartitionCount(TIMEOUT), 2);

    kinesisPartitionGroupOffset =
        (KinesisPartitionGroupOffset) kinesisStreamMetadataProviderShard1.fetchStreamPartitionOffset(
            SMALLEST_OFFSET_CRITERIA, TIMEOUT);
    Assert.assertEquals(kinesisPartitionGroupOffset.getShardId(), SHARD_ID_PREFIX + SHARD_ID_1);
    Assert.assertEquals(kinesisPartitionGroupOffset.getSequenceNumber(), "2");

    kinesisPartitionGroupOffset =
        (KinesisPartitionGroupOffset) kinesisStreamMetadataProviderShard1.fetchStreamPartitionOffset(
            LARGEST_OFFSET_CRITERIA, TIMEOUT);
    Assert.assertEquals(kinesisPartitionGroupOffset.getShardId(), SHARD_ID_PREFIX + SHARD_ID_1);
    Assert.assertEquals(kinesisPartitionGroupOffset.getSequenceNumber(), "200");
  }

  @Test
  public void getPartitionsGroupInfoEndOfShardTest()
      throws Exception {
    List<PartitionGroupConsumptionStatus> currentPartitionGroupMeta = new ArrayList<>();

    KinesisPartitionGroupOffset kinesisPartitionGroupOffset = new KinesisPartitionGroupOffset("0", "1");

    currentPartitionGroupMeta.add(
        new PartitionGroupConsumptionStatus(0, 1, kinesisPartitionGroupOffset, kinesisPartitionGroupOffset,
            "CONSUMING"));

    ArgumentCaptor<StreamPartitionMsgOffset> checkpointArgs = ArgumentCaptor.forClass(StreamPartitionMsgOffset.class);
    ArgumentCaptor<PartitionGroupConsumptionStatus> partitionGroupMetadataCapture =
        ArgumentCaptor.forClass(PartitionGroupConsumptionStatus.class);
    ArgumentCaptor<Integer> intArguments = ArgumentCaptor.forClass(Integer.class);
    ArgumentCaptor<String> stringCapture = ArgumentCaptor.forClass(String.class);

    Shard shard0 = Shard.builder().shardId(SHARD_ID_0).sequenceNumberRange(
        SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber("100").build()).build();
    Shard shard1 = Shard.builder().shardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(shard0, shard1));
    when(_streamConsumerFactory.createPartitionGroupConsumer(stringCapture.capture(),
        partitionGroupMetadataCapture.capture())).thenReturn(_partitionGroupConsumer);
    when(_partitionGroupConsumer.fetchMessages(checkpointArgs.capture(), intArguments.capture())).thenReturn(
        new KinesisMessageBatch(new ArrayList<>(), kinesisPartitionGroupOffset, true, 0));

    List<PartitionGroupMetadata> result =
        _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(),
            currentPartitionGroupMeta, TIMEOUT);

    Assert.assertEquals(result.size(), 1);
    Assert.assertEquals(result.get(0).getPartitionGroupId(), 1);
    Assert.assertEquals(partitionGroupMetadataCapture.getValue().getSequenceNumber(), 1);

    // Simulate the case where initial calls to fetchMessages returns empty messages but non-null next shard iterator
    // Every case is a different answer for the same checkpoint, so forget the end that the previous case confirmed
    KinesisStreamMetadataProvider.clearConfirmedEnds();
    when(_partitionGroupConsumer.fetchMessages(checkpointArgs.capture(), intArguments.capture()))
        .thenReturn(new KinesisMessageBatch(new ArrayList<>(), kinesisPartitionGroupOffset, false, 0))
        .thenReturn(new KinesisMessageBatch(new ArrayList<>(), kinesisPartitionGroupOffset, false, 0))
        .thenReturn(new KinesisMessageBatch(new ArrayList<>(), kinesisPartitionGroupOffset, true, 0));
    result =
        _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(),
            currentPartitionGroupMeta, TIMEOUT);
    Assert.assertEquals(result.size(), 1);
    Assert.assertEquals(result.get(0).getPartitionGroupId(), 1);
    Assert.assertEquals(partitionGroupMetadataCapture.getValue().getSequenceNumber(), 1);

    // An empty fetch with a live iterator may still have unread records ahead.
    KinesisStreamMetadataProvider.clearConfirmedEnds();
    when(_partitionGroupConsumer.fetchMessages(checkpointArgs.capture(), intArguments.capture())).thenReturn(
        new KinesisMessageBatch(List.of(), kinesisPartitionGroupOffset, false, 0));
    result = _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(),
        currentPartitionGroupMeta, TIMEOUT);
    assertEquals(result.stream().map(PartitionGroupMetadata::getPartitionGroupId).sorted().toList(), List.of(0, 1));
  }

  @Test
  public void getPartitionsGroupInfoChildShardsest()
      throws Exception {
    List<PartitionGroupConsumptionStatus> currentPartitionGroupMeta = new ArrayList<>();

    KinesisPartitionGroupOffset kinesisPartitionGroupOffset = new KinesisPartitionGroupOffset("1", "1");

    currentPartitionGroupMeta.add(
        new PartitionGroupConsumptionStatus(0, 1, kinesisPartitionGroupOffset, kinesisPartitionGroupOffset,
            "CONSUMING"));

    ArgumentCaptor<StreamPartitionMsgOffset> checkpointArgs = ArgumentCaptor.forClass(StreamPartitionMsgOffset.class);
    ArgumentCaptor<PartitionGroupConsumptionStatus> partitionGroupMetadataCapture =
        ArgumentCaptor.forClass(PartitionGroupConsumptionStatus.class);
    ArgumentCaptor<Integer> intArguments = ArgumentCaptor.forClass(Integer.class);
    ArgumentCaptor<String> stringCapture = ArgumentCaptor.forClass(String.class);

    Shard shard0 = Shard.builder().shardId(SHARD_ID_0).parentShardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    // Parent shard is closed.
    Shard shard1 = Shard.builder().shardId(SHARD_ID_1).sequenceNumberRange(
        SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber("100").build()).build();

    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(shard0, shard1));
    when(_streamConsumerFactory.createPartitionGroupConsumer(stringCapture.capture(),
        partitionGroupMetadataCapture.capture())).thenReturn(_partitionGroupConsumer);
    when(_partitionGroupConsumer.fetchMessages(checkpointArgs.capture(), intArguments.capture())).thenReturn(
        new KinesisMessageBatch(new ArrayList<>(), kinesisPartitionGroupOffset, true, 0));

    List<PartitionGroupMetadata> result =
        _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(),
            currentPartitionGroupMeta, TIMEOUT);

    Assert.assertEquals(result.size(), 1);
    Assert.assertEquals(result.get(0).getPartitionGroupId(), 0);
    Assert.assertEquals(partitionGroupMetadataCapture.getValue().getSequenceNumber(), 1);
  }

  @Test
  public void testCheckpointEqualToEndingSequenceNumberIsProbedNotShortCircuited()
      throws Exception {
    String endingSequence = "999999999999999999999999999999999999999";
    KinesisPartitionGroupOffset endOffset = new KinesisPartitionGroupOffset(SHARD_ID_0, endingSequence);
    PartitionGroupConsumptionStatus status = new PartitionGroupConsumptionStatus(0, 1, endOffset, endOffset, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(
        List.of(closedShard(SHARD_ID_0, endingSequence), childShard()));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);

    BytesStreamMessage remaining = new BytesStreamMessage(new byte[]{1},
        new StreamMessageMetadata.Builder().setOffset(endOffset, endOffset).setRecordIngestionTimeMs(1L).build());
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt()))
        .thenReturn(new KinesisMessageBatch(List.of(remaining), endOffset, true, 1))
        .thenReturn(new KinesisMessageBatch(List.of(), endOffset, true, 0));

    // Equality with endingSequenceNumber does not bypass probing: unread records still keep the parent active
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT),
        Map.of(0, endOffset.toString()));
    // Once a probe confirms iterator exhaustion, the parent retires and the child is admitted
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(1));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());

    // A confirmed endOfPartitionGroup marker still retires the parent without probing
    status.setEndOfPartitionGroup(true);
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(1));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());
  }

  @Test
  public void testEmptyFetchesRetainParentUntilCommittedTerminalSignal()
      throws Exception {
    KinesisPartitionGroupOffset endOffset = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    PartitionGroupConsumptionStatus status = new PartitionGroupConsumptionStatus(0, 1, endOffset, endOffset, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedShard(SHARD_ID_0, "100"), childShard()));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);
    KinesisMessageBatch empty = new KinesisMessageBatch(List.of(), endOffset, false, 0);
    BytesStreamMessage record = new BytesStreamMessage(new byte[]{1},
        new StreamMessageMetadata.Builder().setOffset(endOffset, endOffset).setRecordIngestionTimeMs(1L).build());
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt())).thenReturn(empty, empty, empty, empty, empty,
        new KinesisMessageBatch(List.of(record), endOffset, true, 1));

    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(0));
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(0));
    verify(_partitionGroupConsumer, times(6)).fetchMessages(any(), anyInt());

    // The next committed segment provides definitive evidence, even if a probe would be throttled again.
    status.setEndOfPartitionGroup(true);
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(1));
    verify(_partitionGroupConsumer, times(6)).fetchMessages(any(), anyInt());
  }

  @Test
  public void testClosedShardMessagesRemainingKeepsParent()
      throws Exception {
    KinesisPartitionGroupOffset startOffset = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    KinesisPartitionGroupOffset endOffset = new KinesisPartitionGroupOffset(SHARD_ID_0, "50");
    List<PartitionGroupConsumptionStatus> currentPartitionGroupMeta = List.of(
        new PartitionGroupConsumptionStatus(0, 1, startOffset, endOffset, "DONE"));

    Shard closedParent = Shard.builder().shardId(SHARD_ID_0).sequenceNumberRange(
        SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber("100").build()).build();
    Shard child = Shard.builder().shardId(SHARD_ID_1).parentShardId(SHARD_ID_0)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedParent, child));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any()))
        .thenReturn(_partitionGroupConsumer);

    BytesStreamMessage remaining = new BytesStreamMessage(new byte[]{1},
        new StreamMessageMetadata.Builder().setOffset(endOffset, endOffset).setRecordIngestionTimeMs(1L).build());
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt()))
        .thenReturn(new KinesisMessageBatch(List.of(remaining), endOffset, true, 1));

    // Parent still has unconsumed messages: it restarts at the checkpoint and the child is not admitted yet.
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), currentPartitionGroupMeta, TIMEOUT),
        Map.of(0, endOffset.toString()));
  }

  @Test
  public void testActiveIdleShardStaysLive()
      throws Exception {
    // endingSequenceNumber == null means the shard is still open; must not run EOL probe / drop partition.
    KinesisPartitionGroupOffset endOffset = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    List<PartitionGroupConsumptionStatus> currentPartitionGroupMeta = List.of(
        new PartitionGroupConsumptionStatus(0, 1, endOffset, endOffset, "DONE"));

    Shard activeIdle = Shard.builder().shardId(SHARD_ID_0)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(activeIdle));

    List<PartitionGroupMetadata> result =
        _kinesisStreamMetadataProvider.computePartitionGroupMetadata(CLIENT_ID, getStreamConfig(),
            currentPartitionGroupMeta, TIMEOUT);

    Assert.assertEquals(result.size(), 1);
    Assert.assertEquals(result.get(0).getPartitionGroupId(), 0);
    verify(_streamConsumerFactory, never()).createPartitionGroupConsumer(anyString(), any());
  }

  @Test
  public void testOneMillisecondBudgetRetainsParentAfterLiveEmptyAndThrottling()
      throws Exception {
    KinesisPartitionGroupOffset offset = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    PartitionGroupConsumptionStatus status = new PartitionGroupConsumptionStatus(0, 1, offset, offset, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedShard(SHARD_ID_0, "100"), childShard()));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);
    AtomicLong nowMs = new AtomicLong(100);
    KinesisMessageBatch empty = new KinesisMessageBatch(List.of(), offset, false, 0);
    when(_partitionGroupConsumer.fetchMessages(offset, 1)).thenReturn(empty).thenAnswer(invocation -> {
      nowMs.incrementAndGet();
      return empty;
    });

    StreamConfig streamConfig = getStreamConfig(1);
    KinesisStreamMetadataProvider provider = providerWithClock(streamConfig, nowMs);
    assertEquals(partitionIds(provider, streamConfig, List.of(status), 1), List.of(0));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(offset, 1);
  }

  @Test
  public void testMalformedAndWrongShardCheckpointsDoNotRetireParent()
      throws Exception {
    KinesisPartitionGroupOffset start = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    KinesisPartitionGroupOffset malformed = new KinesisPartitionGroupOffset(SHARD_ID_0, "<>");
    KinesisPartitionGroupOffset wrongShard = new KinesisPartitionGroupOffset(SHARD_ID_1, "999");
    PartitionGroupConsumptionStatus status = new PartitionGroupConsumptionStatus(0, 1, start, malformed, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedShard(SHARD_ID_0, "100"), childShard()));

    // A rejected checkpoint is neither a restart offset nor proof that the parent was consumed, even with the marker:
    // nothing is scheduled for partition 0 and the child is not admitted until the end offset is repaired.
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    status.setEndOfPartitionGroup(true);
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    // Resuming from a checkpoint of another shard would make partition 0 read child 1 while parent 0 may still have
    // records. It is rejected without failing the metadata fetch for the whole table.
    status.setEndOfPartitionGroup(false);
    status.setEndOffset(wrongShard);
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    status.setEndOfPartitionGroup(true);
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    verify(_streamConsumerFactory, never()).createPartitionGroupConsumer(anyString(), any());
  }

  @Test
  public void testNonKinesisEndOffsetKeepsParent()
      throws Exception {
    KinesisPartitionGroupOffset start = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    PartitionGroupConsumptionStatus status =
        new PartitionGroupConsumptionStatus(0, 1, start, new LongMsgOffset(1), "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedShard(SHARD_ID_0, "100"), childShard()));

    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    status.setEndOfPartitionGroup(true);
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), Map.of());
    verify(_streamConsumerFactory, never()).createPartitionGroupConsumer(anyString(), any());
  }

  @Test
  public void testCheckpointGreaterThanEndingSequenceNumberIsProbedNotRejected()
      throws Exception {
    // Emulators such as LocalStack set endingSequenceNumber to Long.MAX_VALUE while actual 56-digit Kinesis sequence
    // numbers are numerically larger. A numeric checkpoint greater than endingSequenceNumber must neither be rejected
    // as inconsistent nor silently short-circuit past unread records; it falls through to probing / marker checks.
    String localStackEndingSequence = String.valueOf(Long.MAX_VALUE);
    KinesisPartitionGroupOffset start = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    KinesisPartitionGroupOffset localStackCheckpoint = new KinesisPartitionGroupOffset(SHARD_ID_0,
        "49681185925329539723035933443066206920296297437430022146");
    PartitionGroupConsumptionStatus status =
        new PartitionGroupConsumptionStatus(0, 1, start, localStackCheckpoint, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(
        List.of(closedShard(SHARD_ID_0, localStackEndingSequence), childShard()));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);

    BytesStreamMessage remaining = new BytesStreamMessage(new byte[]{1},
        new StreamMessageMetadata.Builder().setOffset(localStackCheckpoint, localStackCheckpoint)
            .setRecordIngestionTimeMs(1L).build());
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt()))
        .thenReturn(new KinesisMessageBatch(List.of(remaining), localStackCheckpoint, true, 1))
        .thenReturn(new KinesisMessageBatch(List.of(), localStackCheckpoint, true, 0));

    // Unread records remain: parent resumes at the checkpoint and child waits
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT),
        Map.of(0, localStackCheckpoint.toString()));
    // Exhausted iterator on probe: parent retires and child is admitted
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(status), TIMEOUT), List.of(1));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());

    // Also verify a smaller synthetic greater-than pair ("999" > "100"): without a confirmed marker or exhausted
    // probe it must not silently retire the parent and admit the child; with a confirmed marker it retires without
    // probing.
    KinesisPartitionGroupOffset greaterCheckpoint = new KinesisPartitionGroupOffset(SHARD_ID_0, "999");
    PartitionGroupConsumptionStatus greaterStatus =
        new PartitionGroupConsumptionStatus(0, 1, start, greaterCheckpoint, "DONE");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(closedShard(SHARD_ID_0, "100"), childShard()));
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt()))
        .thenReturn(new KinesisMessageBatch(List.of(), greaterCheckpoint, false, 0));
    assertEquals(startOffsets(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(greaterStatus), TIMEOUT),
        Map.of(0, greaterCheckpoint.toString()));
    verify(_partitionGroupConsumer, times(7)).fetchMessages(any(), anyInt());

    greaterStatus.setEndOfPartitionGroup(true);
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), List.of(greaterStatus), TIMEOUT),
        List.of(1));
    verify(_partitionGroupConsumer, times(7)).fetchMessages(any(), anyInt());
  }

  @Test
  public void testProbeBudgetSharedAcrossClosedShards()
      throws Exception {
    KinesisPartitionGroupOffset first = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    KinesisPartitionGroupOffset second = new KinesisPartitionGroupOffset(SHARD_ID_1, "1");
    PartitionGroupConsumptionStatus firstStatus = new PartitionGroupConsumptionStatus(0, 1, first, first, "DONE");
    PartitionGroupConsumptionStatus secondStatus = new PartitionGroupConsumptionStatus(1, 1, second, second, "DONE");
    Shard childOfSecond = Shard.builder().shardId(SHARD_ID_2).parentShardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(
        List.of(closedShard(SHARD_ID_0, "100"), closedShard(SHARD_ID_1, "100"), childOfSecond));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);
    // Every fetch is throttled: it returns nothing with a live iterator and uses up the whole budget of the call.
    AtomicLong nowMs = new AtomicLong(100);
    KinesisMessageBatch empty = new KinesisMessageBatch(List.of(), first, false, 0);
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt())).thenAnswer(invocation -> {
      nowMs.addAndGet(TIMEOUT);
      return empty;
    });
    StreamConfig streamConfig = getStreamConfig();
    KinesisStreamMetadataProvider provider = providerWithClock(streamConfig, nowMs);
    List<PartitionGroupConsumptionStatus> statuses = List.of(firstStatus, secondStatus);

    // Shard 0 uses the budget of the call, so shard 1 is not probed, and both restart at their checkpoints.
    assertEquals(startOffsets(provider, streamConfig, statuses, TIMEOUT),
        Map.of(0, first.toString(), 1, second.toString()));
    verify(_streamConsumerFactory, times(1)).createPartitionGroupConsumer(anyString(), any());
    verify(_partitionGroupConsumer, times(1)).fetchMessages(any(), anyInt());

    // A confirmed marker needs no probe, so it still retires shard 1 and admits its child once the budget is gone.
    secondStatus.setEndOfPartitionGroup(true);
    assertEquals(partitionIds(provider, streamConfig, statuses, TIMEOUT), List.of(0, 2));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());
  }

  /// Without a marker, closed shards have to be probed. An end that a probe found is not probed again, so that later
  /// calls get to the shards that the budget did not cover before. Every metadata call creates its own provider.
  @Test
  public void testConfirmedEndLeavesBudgetToOtherClosedShards()
      throws Exception {
    KinesisPartitionGroupOffset first = new KinesisPartitionGroupOffset(SHARD_ID_0, "1");
    KinesisPartitionGroupOffset second = new KinesisPartitionGroupOffset(SHARD_ID_1, "1");
    PartitionGroupConsumptionStatus firstStatus = new PartitionGroupConsumptionStatus(0, 1, first, first, "DONE");
    PartitionGroupConsumptionStatus secondStatus = new PartitionGroupConsumptionStatus(1, 1, second, second, "DONE");
    List<PartitionGroupConsumptionStatus> statuses = List.of(firstStatus, secondStatus);
    Shard childOfSecond = Shard.builder().shardId(SHARD_ID_2).parentShardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    when(_kinesisConnectionHandler.getShards()).thenReturn(
        List.of(closedShard(SHARD_ID_0, "100"), closedShard(SHARD_ID_1, "100"), childOfSecond));
    when(_streamConsumerFactory.createPartitionGroupConsumer(anyString(), any())).thenReturn(_partitionGroupConsumer);
    // Every probe finds the end of its shard, and uses up the whole budget of the call.
    AtomicLong nowMs = new AtomicLong(100);
    when(_partitionGroupConsumer.fetchMessages(any(), anyInt())).thenAnswer(invocation -> {
      nowMs.addAndGet(TIMEOUT);
      return new KinesisMessageBatch(List.of(), invocation.getArgument(0), true, 0);
    });
    StreamConfig streamConfig = getStreamConfig();

    // The first call only gets to shard 0, so shard 1 restarts at its checkpoint and its child waits.
    assertEquals(startOffsets(providerWithClock(streamConfig, nowMs), streamConfig, statuses, TIMEOUT),
        Map.of(1, second.toString()));
    verify(_partitionGroupConsumer, times(1)).fetchMessages(any(), anyInt());

    // The second call does not probe shard 0 again, so it gets to shard 1. After that no shard needs a probe.
    assertEquals(partitionIds(providerWithClock(streamConfig, nowMs), streamConfig, statuses, TIMEOUT), List.of(2));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());
    assertEquals(partitionIds(providerWithClock(streamConfig, nowMs), streamConfig, statuses, TIMEOUT), List.of(2));
    verify(_partitionGroupConsumer, times(2)).fetchMessages(any(), anyInt());

    // The end was only confirmed for that checkpoint, so another one is probed.
    firstStatus.setEndOffset(new KinesisPartitionGroupOffset(SHARD_ID_0, "2"));
    assertEquals(partitionIds(providerWithClock(streamConfig, nowMs), streamConfig, statuses, TIMEOUT), List.of(2));
    verify(_partitionGroupConsumer, times(3)).fetchMessages(any(), anyInt());
  }

  @Test
  public void testMergeWaitsForBothParents()
      throws Exception {
    KinesisPartitionGroupOffset first = new KinesisPartitionGroupOffset(SHARD_ID_0, "100");
    KinesisPartitionGroupOffset second = new KinesisPartitionGroupOffset(SHARD_ID_1, "1");
    PartitionGroupConsumptionStatus firstStatus = new PartitionGroupConsumptionStatus(0, 1, first, first, "DONE");
    firstStatus.setEndOfPartitionGroup(true);
    PartitionGroupConsumptionStatus secondStatus = new PartitionGroupConsumptionStatus(1, 1, second, null, "CONSUMING");
    Shard merged = Shard.builder().shardId(SHARD_ID_2).parentShardId(SHARD_ID_0).adjacentParentShardId(SHARD_ID_1)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
    Shard primary = closedShard(SHARD_ID_0, "100");
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(primary, closedShard(SHARD_ID_1, "100"), merged));

    List<PartitionGroupConsumptionStatus> statuses = List.of(firstStatus, secondStatus);
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), statuses, TIMEOUT), List.of(1));
    secondStatus.setEndOffset(second);
    secondStatus.setEndOfPartitionGroup(true);
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), statuses, TIMEOUT), List.of(2));
    when(_kinesisConnectionHandler.getShards()).thenReturn(List.of(primary, merged));
    assertEquals(partitionIds(_kinesisStreamMetadataProvider, getStreamConfig(), statuses, TIMEOUT), List.of(2));
  }

  private static Shard closedShard(String id, String endingSequence) {
    return Shard.builder().shardId(id).sequenceNumberRange(
        SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber(endingSequence).build()).build();
  }

  private static Shard childShard() {
    return Shard.builder().shardId(SHARD_ID_1).parentShardId(SHARD_ID_0)
        .sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build()).build();
  }

  private static List<Integer> partitionIds(KinesisStreamMetadataProvider provider, StreamConfig streamConfig,
      List<PartitionGroupConsumptionStatus> statuses, int timeoutMs)
      throws Exception {
    return provider.computePartitionGroupMetadata(CLIENT_ID, streamConfig, statuses, timeoutMs)
        .stream().map(PartitionGroupMetadata::getPartitionGroupId).sorted().toList();
  }

  /// Maps each returned partition ID to its start offset, i.e. where the next segment of the partition resumes.
  private static Map<Integer, String> startOffsets(KinesisStreamMetadataProvider provider, StreamConfig streamConfig,
      List<PartitionGroupConsumptionStatus> statuses, int timeoutMs)
      throws Exception {
    return provider.computePartitionGroupMetadata(CLIENT_ID, streamConfig, statuses, timeoutMs).stream()
        .collect(Collectors.toMap(PartitionGroupMetadata::getPartitionGroupId,
            metadata -> metadata.getStartOffset().toString()));
  }

  @Test
  public void testGetCurrentPartitionLagStateHandlesInvalidIngestionTime() {
    long lastProcessedTimeMs = 1_700_000_100_000L;

    // Shard with a valid upstream ingestion time yields a numeric availability lag.
    StreamMessageMetadata validMetadata = new StreamMessageMetadata.Builder()
        .setOffset(new LongMsgOffset(5), new LongMsgOffset(6))
        .setRecordIngestionTimeMs(lastProcessedTimeMs - 1000L)
        .build();
    // Shards whose ingestion time is missing/invalid: unset (Builder default Long.MIN_VALUE), NO_TIMESTAMP (-1),
    // and epoch 0 (the exact boundary of the > 0 guard). These stand in for a stream that is unreachable/timing
    // out or produces records without a timestamp.
    StreamMessageMetadata unsetIngestionTime = new StreamMessageMetadata.Builder()
        .setOffset(new LongMsgOffset(5), new LongMsgOffset(6))
        .build();
    StreamMessageMetadata noTimestampIngestionTime = new StreamMessageMetadata.Builder()
        .setOffset(new LongMsgOffset(5), new LongMsgOffset(6))
        .setRecordIngestionTimeMs(-1L)
        .build();
    StreamMessageMetadata zeroIngestionTime = new StreamMessageMetadata.Builder()
        .setOffset(new LongMsgOffset(5), new LongMsgOffset(6))
        .setRecordIngestionTimeMs(0L)
        .build();

    Map<String, ConsumerPartitionState> stateMap = new HashMap<>();
    stateMap.put("0", new ConsumerPartitionState("0", new LongMsgOffset(5), lastProcessedTimeMs,
        new LongMsgOffset(10), validMetadata));
    stateMap.put("1", new ConsumerPartitionState("1", new LongMsgOffset(5), lastProcessedTimeMs,
        new LongMsgOffset(10), unsetIngestionTime));
    stateMap.put("2", new ConsumerPartitionState("2", new LongMsgOffset(5), lastProcessedTimeMs,
        new LongMsgOffset(10), noTimestampIngestionTime));
    stateMap.put("3", new ConsumerPartitionState("3", new LongMsgOffset(5), lastProcessedTimeMs,
        new LongMsgOffset(10), zeroIngestionTime));

    Map<String, PartitionLagState> lagState = _kinesisStreamMetadataProvider.getCurrentPartitionLagState(stateMap);

    Assert.assertEquals(lagState.get("0").getAvailabilityLagMs(), "1000");
    // Regression for issue #18836: an invalid ingestion time must report the NOT_CALCULATED sentinel instead of an
    // epoch-sized value (lastProcessedTimeMs - Long.MIN_VALUE, or lastProcessedTimeMs - (-1) ~= now).
    Assert.assertEquals(lagState.get("1").getAvailabilityLagMs(), PartitionLagState.NOT_CALCULATED);
    Assert.assertEquals(lagState.get("2").getAvailabilityLagMs(), PartitionLagState.NOT_CALCULATED);
    Assert.assertEquals(lagState.get("3").getAvailabilityLagMs(), PartitionLagState.NOT_CALCULATED);
  }
}
