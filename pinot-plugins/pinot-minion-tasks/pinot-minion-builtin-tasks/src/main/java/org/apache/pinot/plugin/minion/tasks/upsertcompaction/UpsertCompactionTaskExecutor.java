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
package org.apache.pinot.plugin.minion.tasks.upsertcompaction;

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadataCustomMapModifier;
import org.apache.pinot.common.metrics.MinionMeter;
import org.apache.pinot.core.common.MinionConstants;
import org.apache.pinot.core.common.MinionConstants.UpsertCompactionTask;
import org.apache.pinot.core.minion.PinotTaskConfig;
import org.apache.pinot.plugin.minion.tasks.BaseSingleSegmentConversionExecutor;
import org.apache.pinot.plugin.minion.tasks.MinionTaskUtils;
import org.apache.pinot.plugin.minion.tasks.SegmentConversionResult;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.CompactedPinotSegmentRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.Obfuscator;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class UpsertCompactionTaskExecutor extends BaseSingleSegmentConversionExecutor {
  private static final Logger LOGGER = LoggerFactory.getLogger(UpsertCompactionTaskExecutor.class);

  @Override
  protected SegmentConversionResult convert(PinotTaskConfig pinotTaskConfig, File indexDir, File workingDir)
      throws Exception {
    _eventObserver.notifyProgress(pinotTaskConfig, "Compacting segment: " + indexDir);
    Map<String, String> configs = pinotTaskConfig.getConfigs();
    String segmentName = configs.get(MinionConstants.SEGMENT_NAME_KEY);
    String taskType = pinotTaskConfig.getTaskType();
    if (LOGGER.isInfoEnabled()) {
      LOGGER.info("Starting task: {} with configs: {}", taskType, Obfuscator.DEFAULT.toJsonString(configs));
    }
    long startMillis = System.currentTimeMillis();

    String tableNameWithType = configs.get(MinionConstants.TABLE_NAME_KEY);
    TableConfig tableConfig = getTableConfig(tableNameWithType);
    Schema schema = getSchema(tableNameWithType);

    String validDocIdsTypeStr = MinionTaskUtils.getValidDocIdsType(tableConfig.getUpsertConfig(), configs,
        UpsertCompactionTask.VALID_DOC_IDS_TYPE).toString();
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(indexDir);
    long originalSegmentCrcFromTaskGenerator = Long.parseLong(configs.get(MinionConstants.ORIGINAL_SEGMENT_CRC_KEY));
    long crcFromDeepStorageSegment = segmentMetadata.getCrc();
    boolean ignoreCrcMismatch = Boolean.parseBoolean(configs.getOrDefault(UpsertCompactionTask.IGNORE_CRC_MISMATCH_KEY,
        String.valueOf(UpsertCompactionTask.DEFAULT_IGNORE_CRC_MISMATCH)));
    validateDownloadedSegmentCrc(tableNameWithType, segmentName, originalSegmentCrcFromTaskGenerator,
        crcFromDeepStorageSegment, segmentMetadata.getDataCrc(), ignoreCrcMismatch,
        !hasNullableColumn(tableConfig, schema));

    // Executor-only: read comparison mode string from task config (no auth resolution or URL hits).
    Map<String, String> taskConfigs =
        tableConfig.getTaskConfig() != null ? tableConfig.getTaskConfig().getConfigsForTaskType(taskType) : null;
    String consensusMode = taskConfigs != null
        ? taskConfigs.getOrDefault(MinionConstants.UpsertCompactionTask.VALID_DOC_IDS_CONSENSUS_MODE_KEY,
            MinionConstants.UpsertCompactionTask.DEFAULT_VALID_DOC_IDS_CONSENSUS_MODE)
        : MinionConstants.UpsertCompactionTask.DEFAULT_VALID_DOC_IDS_CONSENSUS_MODE;
    RoaringBitmap validDocIds;
    try {
      validDocIds = MinionTaskUtils.getValidDocIdFromServerMatchingCrc(tableNameWithType, segmentName,
          validDocIdsTypeStr, MINION_CONTEXT, originalSegmentCrcFromTaskGenerator, segmentMetadata.getDataCrc(),
          consensusMode);
    } catch (RuntimeException e) {
      // Rethrow unchanged; only make the failure visible in metrics and task progress. Besides the HTTP fetch, the
      // server lookup, the instance config read and the bitmap deserialization can all fail here.
      reportValidDocIdsFetchFailure(pinotTaskConfig, tableNameWithType, e.toString());
      throw e;
    }
    if (validDocIds == null) {
      // no valid crc match found or no validDocIds obtained from all servers
      // error out the task instead of silently failing so that we can track it via task-error metrics
      String message = "No validDocIds found from all servers. They either failed to download or did not match crc from"
          + " segment copy obtained from deepstore / servers. Expected crc: " + originalSegmentCrcFromTaskGenerator;
      LOGGER.error(message);
      reportValidDocIdsFetchFailure(pinotTaskConfig, tableNameWithType, message);
      throw new IllegalStateException(message);
    }
    if (validDocIds.isEmpty()) {
      // prevents empty segment generation
      String skipMessage = "Skipped: validDocIds is empty. Table: " + tableNameWithType + ", segment: " + segmentName;
      LOGGER.info(skipMessage);
      _minionMetrics.addMeteredTableValue(tableNameWithType, MinionMeter.UPSERT_COMPACTION_EMPTY_VALID_DOC_IDS_SKIPPED,
          1L);
      _eventObserver.notifyProgress(pinotTaskConfig, skipMessage);
      if (indexDir.exists() && !FileUtils.deleteQuietly(indexDir)) {
        LOGGER.warn("Failed to delete input segment: {}", indexDir.getAbsolutePath());
      }
      if (!FileUtils.deleteQuietly(workingDir)) {
        LOGGER.warn("Failed to delete working directory: {}", workingDir.getAbsolutePath());
      }
      return new SegmentConversionResult.Builder().setTableNameWithType(tableNameWithType).setSegmentName(segmentName)
          .build();
    }

    int totalDocsAfterCompaction;
    try (CompactedPinotSegmentRecordReader compactedRecordReader = new CompactedPinotSegmentRecordReader(validDocIds)) {
      compactedRecordReader.init(indexDir, null, null);
      SegmentGeneratorConfig config =
          getSegmentGeneratorConfig(workingDir, tableConfig, segmentMetadata, segmentName, schema);
      // Keep the stream start/end offsets, which are lost unless carried over to the compacted segment
      config.setSegmentZKPropsConfig(getStreamOffsets(tableNameWithType, segmentName, segmentMetadata));
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, compactedRecordReader);
      driver.build();
      _eventObserver.notifyProgress(pinotTaskConfig,
          "Segment processing stats - incomplete rows:" + driver.getIncompleteRowsFound() + ", dropped rows:"
              + driver.getSkippedRowsFound() + ", sanitized rows:" + driver.getSanitizedRowsFound());
      totalDocsAfterCompaction = driver.getSegmentStats().getTotalDocCount();
    }

    File compactedSegmentFile = new File(workingDir, segmentName);
    SegmentConversionResult result =
        new SegmentConversionResult.Builder().setFile(compactedSegmentFile).setTableNameWithType(tableNameWithType)
            .setSegmentName(segmentName).build();
    _minionMetrics.addMeteredTableValue(tableNameWithType, MinionMeter.COMPACTED_RECORDS_COUNT,
            segmentMetadata.getTotalDocs() - totalDocsAfterCompaction);

    long endMillis = System.currentTimeMillis();
    if (LOGGER.isInfoEnabled()) {
      LOGGER.info("Finished task: {} with configs: {}. Total time: {}ms. Total docs before compaction: {}. "
              + "Total docs after compaction: {}.", taskType, Obfuscator.DEFAULT.toJsonString(configs),
          (endMillis - startMillis), segmentMetadata.getTotalDocs(), totalDocsAfterCompaction);
    }

    return result;
  }

  /// Checks that the downloaded copy (from deep store, or from a peer when the deep store download fails) is the
  /// segment the task was generated for. The segment CRCs must be equal. When they differ, the data CRC in ZK can still
  /// vouch for the downloaded copy (see [MinionTaskUtils#crcMatches]), but only when `allowDataCrcFallback` is set: the
  /// data CRC covers only forward indexes and dictionaries, so it can't tell apart two copies that differ only in which
  /// values are null. Skipped when `ignoreCrcMismatch` is set.
  @VisibleForTesting
  void validateDownloadedSegmentCrc(String tableNameWithType, String segmentName, long expectedSegmentCrc,
      long downloadedSegmentCrc, long downloadedDataCrc, boolean ignoreCrcMismatch, boolean allowDataCrcFallback) {
    if (ignoreCrcMismatch || expectedSegmentCrc == downloadedSegmentCrc) {
      return;
    }
    String message = "Crc mismatched between ZK and downloaded copy of segment: " + segmentName
        + ". Expected crc from ZK: " + expectedSegmentCrc + ", crc of downloaded copy: " + downloadedSegmentCrc;
    if (allowDataCrcFallback) {
      // The ZK data CRC is only needed (and only read) when the segment CRCs differ.
      long zkDataCrc = getZkDataCrc(tableNameWithType, segmentName, expectedSegmentCrc);
      if (MinionTaskUtils.crcMatches(expectedSegmentCrc, zkDataCrc, downloadedSegmentCrc, downloadedDataCrc)) {
        LOGGER.info("Segment CRC differs between ZK: {} and downloaded copy: {} of segment: {}, but data CRC: {} "
            + "matches", expectedSegmentCrc, downloadedSegmentCrc, segmentName, zkDataCrc);
        return;
      }
      message += ", data crc from ZK: " + zkDataCrc + ", data crc of downloaded copy: " + downloadedDataCrc;
    } else {
      message += ". The data crc is not used because the table has nullable columns";
    }
    LOGGER.error(message);
    _minionMetrics.addMeteredTableValue(tableNameWithType,
        MinionMeter.UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH, 1L);
    throw new IllegalStateException(message);
  }

  /// Whether the compacted segment gets a null value vector for any column. Resolved the way `NullValueIndexType`
  /// resolves it: [FieldSpec#isNullable] when the schema enables column-based null handling, otherwise the table level
  /// `nullHandlingEnabled` flag. The current config is what matters, because the null value vectors of the compacted
  /// segment come only from it: without them the record reader passes the stored value through, which is the same in
  /// both copies when their data CRCs match.
  @VisibleForTesting
  static boolean hasNullableColumn(TableConfig tableConfig, Schema schema) {
    if (!schema.isEnableColumnBasedNullHandling()) {
      return tableConfig.getIndexingConfig().isNullHandlingEnabled();
    }
    for (FieldSpec fieldSpec : schema.getAllFieldSpecs()) {
      if (fieldSpec.isNullable()) {
        return true;
      }
    }
    return false;
  }

  private void reportValidDocIdsFetchFailure(PinotTaskConfig pinotTaskConfig, String tableNameWithType,
      String message) {
    _minionMetrics.addMeteredTableValue(tableNameWithType, MinionMeter.UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES,
        1L);
    _eventObserver.notifyProgress(pinotTaskConfig, "Failed to get validDocIds: " + message);
  }

  /// Returns the data CRC recorded in ZK for the segment, or -1 when it can't vouch for the version this task works
  /// on: the metadata or the data CRC is absent, `useDataCrc` is not set (it is set when a realtime segment is
  /// committed and cleared when a segment is uploaded or refreshed, the same flag the task generator and
  /// `BaseTableDataManager.hasSameCRC` honor), or the segment CRC in ZK is no longer `expectedSegmentCrc` (the segment
  /// was replaced after the task was generated).
  @VisibleForTesting
  long getZkDataCrc(String tableNameWithType, String segmentName, long expectedSegmentCrc) {
    SegmentZKMetadata segmentZKMetadata =
        ZKMetadataProvider.getSegmentZKMetadata(MINION_CONTEXT.getHelixPropertyStore(), tableNameWithType, segmentName);
    if (segmentZKMetadata == null || !segmentZKMetadata.isUseDataCrc()
        || segmentZKMetadata.getCrc() != expectedSegmentCrc) {
      return -1;
    }
    return segmentZKMetadata.getDataCrc();
  }

  private static SegmentGeneratorConfig getSegmentGeneratorConfig(File workingDir, TableConfig tableConfig,
      SegmentMetadataImpl segmentMetadata, String segmentName, Schema schema) {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setInstanceType(InstanceType.MINION);
    config.setOutDir(workingDir.getPath());
    config.setSegmentName(segmentName);

    // Keep index creation time the same as original segment because both segments use the same raw data.
    // This way, for REFRESH case, when new segment gets pushed to controller, we can use index creation time to
    // identify if the new pushed segment has newer data than the existing one.
    config.setCreationTime(String.valueOf(segmentMetadata.getIndexCreationTime()));

    // The time column type info is not stored in the segment metadata.
    // Keep segment start/end time to properly handle time column type other than EPOCH (e.g.SIMPLE_FORMAT).
    if (segmentMetadata.getTimeInterval() != null) {
      config.setTimeColumnName(tableConfig.getValidationConfig().getTimeColumnName());
      config.setStartTime(Long.toString(segmentMetadata.getStartTime()));
      config.setEndTime(Long.toString(segmentMetadata.getEndTime()));
      config.setSegmentTimeUnit(segmentMetadata.getTimeUnit());
    }
    return config;
  }

  @Override
  protected SegmentZKMetadataCustomMapModifier getSegmentZKMetadataCustomMapModifier(PinotTaskConfig pinotTaskConfig,
      SegmentConversionResult segmentConversionResult) {
    return new SegmentZKMetadataCustomMapModifier(SegmentZKMetadataCustomMapModifier.ModifyMode.UPDATE,
        Map.of(UpsertCompactionTask.TASK_TYPE + MinionConstants.TASK_TIME_SUFFIX,
            String.valueOf(System.currentTimeMillis())));
  }
}
