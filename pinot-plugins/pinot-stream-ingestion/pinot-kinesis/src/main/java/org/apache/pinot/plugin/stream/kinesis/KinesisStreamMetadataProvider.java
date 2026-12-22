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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.spi.stream.ConsumerPartitionState;
import org.apache.pinot.spi.stream.MessageBatch;
import org.apache.pinot.spi.stream.OffsetCriteria;
import org.apache.pinot.spi.stream.PartitionGroupConsumer;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.PartitionGroupMetadata;
import org.apache.pinot.spi.stream.PartitionLagState;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.apache.pinot.spi.stream.StreamConsumerFactoryProvider;
import org.apache.pinot.spi.stream.StreamMessageMetadata;
import org.apache.pinot.spi.stream.StreamMetadataProvider;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.kinesis.model.SequenceNumberRange;
import software.amazon.awssdk.services.kinesis.model.Shard;

/// A [StreamMetadataProvider] implementation for the Kinesis stream
public class KinesisStreamMetadataProvider implements StreamMetadataProvider {
  public static final String SHARD_ID_PREFIX = "shardId-";
  private static final int MAX_END_OF_SHARD_PROBES = 5;
  /// Checkpoints at which a probe found the end of a closed shard. A closed shard never gets new records, so the answer
  /// does not change. Remembering it leaves the probe budget of each metadata call to the shards that are not settled
  /// yet: closed shards without a server-reported end could otherwise use up the budget in the same order every time,
  /// and the shards after them would never be probed. Losing an entry only costs another probe.
  private static final Cache<ConfirmedEnd, Boolean> CONFIRMED_ENDS =
      CacheBuilder.newBuilder().maximumSize(10_000).build();

  /// The starting sequence number tells the shard from one with the same id in a stream that was deleted and created
  /// again under the same name.
  private record ConfirmedEnd(String streamName, String shardId, String startingSequenceNumber, String checkpoint) {
  }

  private final KinesisConnectionHandler _kinesisConnectionHandler;
  private final StreamConsumerFactory _kinesisStreamConsumerFactory;
  private final String _clientId;
  private final int _fetchTimeoutMs;
  private final String _partitionId;
  private static final Logger LOGGER = LoggerFactory.getLogger(KinesisStreamMetadataProvider.class);

  public KinesisStreamMetadataProvider(String clientId, StreamConfig streamConfig) {
    this(clientId, streamConfig, String.valueOf(Integer.MIN_VALUE));
  }

  public KinesisStreamMetadataProvider(String clientId, StreamConfig streamConfig, String partitionId) {
    KinesisConfig kinesisConfig = new KinesisConfig(streamConfig);
    _kinesisConnectionHandler = new KinesisConnectionHandler(kinesisConfig);
    _kinesisStreamConsumerFactory = StreamConsumerFactoryProvider.create(streamConfig);
    _clientId = clientId;
    _partitionId = partitionId;
    _fetchTimeoutMs = streamConfig.getFetchTimeoutMillis();
  }

  public KinesisStreamMetadataProvider(String clientId, StreamConfig streamConfig,
      KinesisConnectionHandler kinesisConnectionHandler, StreamConsumerFactory streamConsumerFactory) {
    this(clientId, streamConfig, String.valueOf(Integer.MIN_VALUE), kinesisConnectionHandler, streamConsumerFactory);
  }

  public KinesisStreamMetadataProvider(String clientId, StreamConfig streamConfig, String partitionId,
      KinesisConnectionHandler kinesisConnectionHandler, StreamConsumerFactory streamConsumerFactory) {
    _kinesisConnectionHandler = kinesisConnectionHandler;
    _kinesisStreamConsumerFactory = streamConsumerFactory;
    _clientId = clientId;
    _partitionId = partitionId;
    _fetchTimeoutMs = streamConfig.getFetchTimeoutMillis();
  }

  @Override
  public int fetchPartitionCount(long timeoutMillis) {
    try {
      List<Shard> shards = _kinesisConnectionHandler.getShards();
      return shards.size();
    } catch (Exception e) {
      LOGGER.error("Failed to fetch partition count", e);
      throw new RuntimeException("Failed to fetch partition count", e);
    }
  }

  @Override
  public StreamPartitionMsgOffset fetchStreamPartitionOffset(OffsetCriteria offsetCriteria, long timeoutMillis) {
    // fetch offset for _partitionId
    Shard foundShard = _kinesisConnectionHandler.getShards().stream()
        .filter(shard -> {
          String shardId = shard.shardId();
          int partitionGroupId = getPartitionGroupIdFromShardId(shardId);
          return partitionGroupId == Integer.parseInt(_partitionId);
        })
        .findFirst().orElseThrow(() -> new RuntimeException("Failed to find shard for partitionId: " + _partitionId));
    SequenceNumberRange sequenceNumberRange = foundShard.sequenceNumberRange();
    if (offsetCriteria.isSmallest()) {
      return new KinesisPartitionGroupOffset(foundShard.shardId(), sequenceNumberRange.startingSequenceNumber());
    } else if (offsetCriteria.isLargest()) {
      return new KinesisPartitionGroupOffset(foundShard.shardId(), sequenceNumberRange.endingSequenceNumber());
    }
    throw new IllegalArgumentException("Unsupported offset criteria: " + offsetCriteria);
  }

  /// This call returns all active shards, taking into account the consumption status for those shards.
  /// [PartitionGroupMetadata] is returned for a shard if:
  /// 1. It is a branch new shard AND its parent has been consumed completely
  /// 2. It is still being actively consumed from i.e. the consuming partition has not reached the end of the shard
  ///
  /// A closed shard whose committed end offset can't be a position in it gets no metadata and is not treated as
  /// consumed, so neither its partition nor its children are scheduled until the end offset is repaired.
  /// `timeoutMillis` bounds the end-of-shard probes of all closed shards together, see [#checkClosedShard].
  @Override
  public List<PartitionGroupMetadata> computePartitionGroupMetadata(String clientId, StreamConfig streamConfig,
      List<PartitionGroupConsumptionStatus> partitionGroupConsumptionStatuses, int timeoutMillis)
      throws IOException, TimeoutException {
    // The caller's timeout covers the whole call, so all closed shards share one probe deadline
    long probeDeadlineMs = nowMs() + timeoutMillis;

    List<PartitionGroupMetadata> newPartitionGroupMetadataList = new ArrayList<>();

    Map<String, Shard> shardIdToShardMap = _kinesisConnectionHandler.getShards().stream()
        .collect(Collectors.toMap(Shard::shardId, s -> s, (s1, s2) -> s1));
    Set<String> shardsInCurrent = new HashSet<>();
    Set<String> shardsEnded = new HashSet<>();
    List<String> unprobedShardIds = new ArrayList<>();

    // TODO: Once we start supporting multiple shards in a PartitionGroup,
    //  we need to iterate over all shards to check if any of them have reached end

    // Process existing shards. Add them to new list if still consuming from them
    for (PartitionGroupConsumptionStatus currentPartitionGroupConsumptionStatus : partitionGroupConsumptionStatuses) {
      KinesisPartitionGroupOffset kinesisStartCheckpoint =
          (KinesisPartitionGroupOffset) currentPartitionGroupConsumptionStatus.getStartOffset();
      String shardId = kinesisStartCheckpoint.getShardId();
      shardsInCurrent.add(shardId);
      Shard shard = shardIdToShardMap.get(shardId);
      if (shard == null) { // Shard has expired
        shardsEnded.add(shardId);
        String lastConsumedSequenceID = kinesisStartCheckpoint.getSequenceNumber();
        LOGGER.warn(
            "Kinesis shard with id: {} has expired. Data has been consumed from the shard till sequence number: {}. "
                + "There can be potential data loss.", shardId, lastConsumedSequenceID);
        continue;
      }

      StreamPartitionMsgOffset newStartOffset;
      StreamPartitionMsgOffset currentEndOffset = currentPartitionGroupConsumptionStatus.getEndOffset();
      if (currentEndOffset != null) { // Segment DONE (committing/committed)
        if (shard.sequenceNumberRange().endingSequenceNumber() != null) {
          // Shard has ended, check if we're also done consuming it
          ClosedShardState closedShardState = checkClosedShard(streamConfig.getTopicName(), shard, currentEndOffset,
              currentPartitionGroupConsumptionStatus, probeDeadlineMs);
          if (closedShardState == ClosedShardState.CONSUMED) {
            shardsEnded.add(shardId);
            continue; // Shard ended and we're done consuming it. Skip
          }
          if (closedShardState == ClosedShardState.INCONSISTENT_CHECKPOINT) {
            // Don't resume from the rejected checkpoint, and keep the shard out of shardsEnded so its children wait
            continue;
          }
          if (closedShardState == ClosedShardState.NOT_PROBED) {
            unprobedShardIds.add(shardId);
          }
        }
        newStartOffset = currentEndOffset;
      } else { // Segment IN_PROGRESS
        newStartOffset = currentPartitionGroupConsumptionStatus.getStartOffset();
      }
      newPartitionGroupMetadataList.add(
          new PartitionGroupMetadata(currentPartitionGroupConsumptionStatus.getPartitionGroupId(), newStartOffset));
    }
    if (!unprobedShardIds.isEmpty()) {
      LOGGER.warn("The {} ms probe budget ran out before {} closed shard(s) could be probed: {}; keeping them until a "
              + "later check confirms their end or a server reports it with a reason code", timeoutMillis,
          unprobedShardIds.size(), unprobedShardIds);
    }

    // Add brand new shards
    for (Map.Entry<String, Shard> entry : shardIdToShardMap.entrySet()) {
      // If shard was already in current list, skip
      String newShardId = entry.getKey();
      if (shardsInCurrent.contains(newShardId)) {
        continue;
      }
      Shard newShard = entry.getValue();
      // Add the new shard once each parent is either absent (root shard), expired (not listed any more) or consumed to
      // its end. A shard created by a merge has two parents and waits for both.
      if (isParentFinished(newShard.parentShardId(), shardIdToShardMap, shardsEnded)
          && isParentFinished(newShard.adjacentParentShardId(), shardIdToShardMap, shardsEnded)) {
        // TODO: Revisit this. Kinesis starts consuming AFTER the start sequence number, and we might miss the first
        //       message.
        StreamPartitionMsgOffset newStartOffset =
            new KinesisPartitionGroupOffset(newShardId, newShard.sequenceNumberRange().startingSequenceNumber());
        int partitionGroupId = getPartitionGroupIdFromShardId(newShardId);
        newPartitionGroupMetadataList.add(new PartitionGroupMetadata(partitionGroupId, newStartOffset));
      }
    }
    return newPartitionGroupMetadataList;
  }

  /// Refer documentation for [#computePartitionGroupMetadata(String, StreamConfig, List, int)]
  /// @param forceGetOffsetFromStream - the flag is not required for Kinesis stream. Kinesis implementation
  ///                                 takes care of returning non-null offsets for all old and new partitions.
  ///                                 The flag is primarily required for Kafka stream which requires refactoring
  ///                                 to avoid this flag. More details in
  ///                                 [StreamMetadataProvider#computePartitionGroupMetadata( String,
  ///                                  StreamConfig, List, int, boolean)]
  @Override
  public List<PartitionGroupMetadata> computePartitionGroupMetadata(String clientId, StreamConfig streamConfig,
      List<PartitionGroupConsumptionStatus> partitionGroupConsumptionStatuses, int timeoutMillis,
      boolean forceGetOffsetFromStream)
      throws IOException, TimeoutException {
    return computePartitionGroupMetadata(clientId, streamConfig, partitionGroupConsumptionStatuses, timeoutMillis);
  }

  /// Converts a shardId string to a partitionGroupId integer by parsing the digits of the shardId
  /// e.g. "shardId-000000000001" becomes 1
  /// FIXME: Although practically the shard values follow this format, the Kinesis docs don't guarantee it.
  ///  Re-evaluate if this convention needs to be changed.
  private int getPartitionGroupIdFromShardId(String shardId) {
    String shardIdNum = StringUtils.stripStart(StringUtils.removeStart(shardId, SHARD_ID_PREFIX), "0");
    return shardIdNum.isEmpty() ? 0 : Integer.parseInt(shardIdNum);
  }

  private static boolean isParentFinished(@Nullable String parentId, Map<String, Shard> shards,
      Set<String> endedShards) {
    return parentId == null || !shards.containsKey(parentId) || endedShards.contains(parentId);
  }

  /// Outcome of [#checkClosedShard] for a closed shard whose latest segment has a committed end offset (checkpoint).
  private enum ClosedShardState {
    /// The shard was consumed to its end: retire it so that its children can be admitted.
    CONSUMED,
    /// Records may follow the checkpoint: resume the partition from the checkpoint.
    NOT_CONSUMED,
    /// The probe deadline of the metadata call passed before this shard was probed: resume from the checkpoint.
    NOT_PROBED,
    /// The checkpoint can't be a position in this shard: schedule nothing for the partition and don't retire the
    /// shard, so that its children wait until the end offset is repaired.
    INCONSISTENT_CHECKPOINT
  }

  /// Checks whether the closed shard was consumed to its end, i.e. whether it can be retired. In order:
  /// 1. A checkpoint is a sequence number of this shard (of the last consumed record, or the start offset if nothing
  ///    was consumed), so one that is not a numeric Kinesis sequence number of this shard is inconsistent with the
  ///    shard, even if the server reported `endOfPartitionGroup`.
  /// 2. The committing server reported `endOfPartitionGroup` at this checkpoint (recorded by the controller), or an
  ///    earlier probe found the end of the shard there: consumed.
  /// 3. If `probeDeadlineMs`, shared by all closed shards of the metadata call, has passed: not probed.
  /// 4. Otherwise probe from the checkpoint, at most [#MAX_END_OF_SHARD_PROBES] fetches until `probeDeadlineMs`.
  ///    Records mean the shard is not consumed; an empty fetch with an exhausted iterator means it is. An empty fetch
  ///    with a live iterator may still have records ahead of it, so the shard is kept when probing is exhausted.
  ///
  /// The shard's `endingSequenceNumber` is intentionally not compared against the checkpoint: AWS Kinesis treats it as
  /// an upper bound rather than an exact end-of-shard test (recommending `NextShardIterator == null`), and emulators
  /// such as LocalStack set `endingSequenceNumber` to `Long.MAX_VALUE` while record sequence numbers are 56-digit
  /// integers.
  private ClosedShardState checkClosedShard(String streamName, Shard shard, StreamPartitionMsgOffset checkpoint,
      PartitionGroupConsumptionStatus consumptionStatus, long probeDeadlineMs)
      throws IOException, TimeoutException {
    String shardId = shard.shardId();
    if (!(checkpoint instanceof KinesisPartitionGroupOffset kinesisOffset)
        || !shardId.equals(kinesisOffset.getShardId())) {
      return inconsistentCheckpoint(consumptionStatus, shardId, checkpoint, "not an offset of this shard");
    }
    String sequenceNumber = kinesisOffset.getSequenceNumber();
    if (!isSequenceNumber(sequenceNumber)) {
      return inconsistentCheckpoint(consumptionStatus, shardId, checkpoint, "non-numeric sequence number");
    }
    ConfirmedEnd confirmedEnd =
        new ConfirmedEnd(streamName, shardId, shard.sequenceNumberRange().startingSequenceNumber(), sequenceNumber);
    if (consumptionStatus.isEndOfPartitionGroup() || CONFIRMED_ENDS.getIfPresent(confirmedEnd) != null) {
      return ClosedShardState.CONSUMED;
    }
    if (nowMs() >= probeDeadlineMs) {
      return ClosedShardState.NOT_PROBED;
    }

    long startMs = nowMs();
    int numProbes = 0;
    try (PartitionGroupConsumer consumer =
        _kinesisStreamConsumerFactory.createPartitionGroupConsumer(_clientId, consumptionStatus)) {
      while (numProbes < MAX_END_OF_SHARD_PROBES) {
        long remainingMs = probeDeadlineMs - nowMs();
        if (remainingMs <= 0) {
          break;
        }
        int fetchTimeoutMs = (int) Math.min(Math.max(1, _fetchTimeoutMs), remainingMs);
        MessageBatch<?> batch = consumer.fetchMessages(checkpoint, fetchTimeoutMs);
        numProbes++;
        if (batch.getMessageCount() > 0) {
          return ClosedShardState.NOT_CONSUMED;
        }
        if (batch.isEndOfPartitionGroup()) {
          CONFIRMED_ENDS.put(confirmedEnd, Boolean.TRUE);
          return ClosedShardState.CONSUMED;
        }
      }
    }
    LOGGER.warn("Could not confirm end of closed shard {} from checkpoint {} after {} probes in {} ms; keeping it "
            + "until a later check confirms its end or a server reports it with a reason code", shardId, checkpoint,
        numProbes, nowMs() - startMs);
    return ClosedShardState.NOT_CONSUMED;
  }

  private static ClosedShardState inconsistentCheckpoint(PartitionGroupConsumptionStatus consumptionStatus,
      String shardId, StreamPartitionMsgOffset checkpoint, String reason) {
    LOGGER.error("End offset {} of partition {} is inconsistent with closed shard {} ({}); the partition is not "
            + "scheduled and the shard's children are not admitted until the end offset is repaired", checkpoint,
        consumptionStatus.getPartitionGroupId(), shardId, reason);
    return ClosedShardState.INCONSISTENT_CHECKPOINT;
  }

  private static boolean isSequenceNumber(@Nullable String sequenceNumber) {
    return StringUtils.isNotEmpty(sequenceNumber)
        && sequenceNumber.chars().allMatch(character -> character >= '0' && character <= '9');
  }

  @VisibleForTesting
  static void clearConfirmedEnds() {
    CONFIRMED_ENDS.invalidateAll();
  }

  /// Monotonic clock in milliseconds (not wall-clock time), used for the end-of-shard probe budget.
  @VisibleForTesting
  long nowMs() {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
  }

  @Override
  public Map<String, PartitionLagState> getCurrentPartitionLagState(
      Map<String, ConsumerPartitionState> currentPartitionStateMap) {
    Map<String, PartitionLagState> perPartitionLag = new HashMap<>();
    for (Map.Entry<String, ConsumerPartitionState> entry : currentPartitionStateMap.entrySet()) {
      ConsumerPartitionState partitionState = entry.getValue();
      // Compute record-availability. Only when both the last-processed wall-clock time and the record's upstream
      // ingestion time are valid; otherwise a missing/invalid ingestion time (e.g. records without a valid
      // timestamp) would turn the subtraction into an epoch-sized value that leaks to the metric and UI. Keep the
      // NOT_CALCULATED sentinel in that case so the lag is reported as not-calculated rather than a bogus number.
      String recordAvailabilityLag = PartitionLagState.NOT_CALCULATED;
      StreamMessageMetadata lastProcessedMessageMetadata = partitionState.getLastProcessedRowMetadata();
      if (lastProcessedMessageMetadata != null && partitionState.getLastProcessedTimeMs() > 0
          && lastProcessedMessageMetadata.getRecordIngestionTimeMs() > 0) {
        long availabilityLag =
            partitionState.getLastProcessedTimeMs() - lastProcessedMessageMetadata.getRecordIngestionTimeMs();
        recordAvailabilityLag = String.valueOf(availabilityLag);
      }
      perPartitionLag.put(entry.getKey(), new KinesisConsumerPartitionLag(recordAvailabilityLag));
    }
    return perPartitionLag;
  }

  @Override
  public void close() {
  }

  @Override
  public List<TopicMetadata> getTopics() {
    return _kinesisConnectionHandler.getStreamNames()
        .stream()
        .map(streamName -> new KinesisTopicMetadata().setName(streamName))
        .collect(Collectors.toList());
  }

  @Override
  public boolean supportsOffsetLag() {
    return false;
  }

  public static class KinesisTopicMetadata implements TopicMetadata {
    private String _name;

    public String getName() {
      return _name;
    }

    public KinesisTopicMetadata setName(String name) {
      _name = name;
      return this;
    }
  }
}
