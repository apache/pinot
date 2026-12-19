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
package org.apache.pinot.segment.local.realtime.converter;

import com.google.common.annotations.VisibleForTesting;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl;
import org.apache.pinot.segment.local.realtime.converter.stats.MutableSegmentCreationDataSource;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class RealtimeSegmentConverter {
  private static final Logger LOGGER = LoggerFactory.getLogger(RealtimeSegmentConverter.class);

  private final MutableSegmentImpl _realtimeSegmentImpl;
  private final SegmentZKPropsConfig _segmentZKPropsConfig;
  private final String _outputPath;
  private final Schema _dataSchema;
  private final String _tableName;
  private final TableConfig _tableConfig;
  private boolean _durableOutput;
  private final String _segmentName;
  private final boolean _nullHandlingEnabled;
  private final ServerMetrics _serverMetrics;

  public RealtimeSegmentConverter(MutableSegmentImpl realtimeSegment, SegmentZKPropsConfig segmentZKPropsConfig,
      String outputPath, Schema schema, String tableName, TableConfig tableConfig, String segmentName,
      boolean nullHandlingEnabled) {
    _realtimeSegmentImpl = realtimeSegment;
    _segmentZKPropsConfig = segmentZKPropsConfig;
    _outputPath = outputPath;
    _dataSchema = getUpdatedSchema(schema);
    _tableName = tableName;
    _tableConfig = tableConfig;
    _segmentName = segmentName;
    _nullHandlingEnabled = nullHandlingEnabled;
    _serverMetrics = ServerMetrics.get();
  }

  /// Sets whether the built segment is synced to durable storage. Off by default.
  public void setDurableOutput(boolean durableOutput) {
    _durableOutput = durableOutput;
  }

  public void build(@Nullable SegmentVersion segmentVersion)
      throws Exception {
    SegmentGeneratorConfig genConfig = new SegmentGeneratorConfig(_tableConfig, _dataSchema);
    genConfig.setDurableOutput(_durableOutput);
    genConfig.setInstanceType(InstanceType.SERVER);
    genConfig.setRealtimeConversion(true);
    genConfig.setConsumerDir(_realtimeSegmentImpl.getConsumerDir());

    // The segment generation code in SegmentColumnarIndexCreator will throw
    // exception if start and end time in time column are not in acceptable
    // range. We don't want the realtime consumption to stop (if an exception
    // is thrown) and thus the time validity check is explicitly disabled for
    // realtime segment generation
    genConfig.setSegmentTimeValueCheck(false);

    if (segmentVersion != null) {
      genConfig.setSegmentVersion(segmentVersion);
    }
    genConfig.setTableName(_tableName);
    genConfig.setOutDir(_outputPath);
    genConfig.setSegmentName(_segmentName);
    SegmentPartitionConfig segmentPartitionConfig = _realtimeSegmentImpl.getSegmentPartitionConfig();
    genConfig.setSegmentPartitionConfig(segmentPartitionConfig);
    genConfig.setDefaultNullHandlingEnabled(_nullHandlingEnabled);
    genConfig.setSegmentZKPropsConfig(_segmentZKPropsConfig);

    // flush any artifacts to disk to improve mutable to immutable segment conversion
    _realtimeSegmentImpl.commit();

    String sortedColumn = null;
    List<String> columnSortOrder = genConfig.getColumnSortOrder();
    if (columnSortOrder != null && !columnSortOrder.isEmpty()) {
      sortedColumn = columnSortOrder.get(0);
    }
    int[] sortedDocIds =
        sortedColumn != null ? _realtimeSegmentImpl.getSortedDocIdIterationOrderWithSortedColumn(sortedColumn) : null;

    long compactionStartTime = System.currentTimeMillis();
    int preCommitRowCount = _realtimeSegmentImpl.getNumDocsIndexed();

    // Commit-time compaction for upsert tables keeps only the valid documents
    boolean commitTimeCompactionEnabled = TableConfigUtils.isCommitTimeCompactionEnabled(_tableConfig);
    RoaringBitmap validDocIds = null;
    if (commitTimeCompactionEnabled) {
      // Take a snapshot of validDocIds at the beginning of conversion to ensure consistency
      validDocIds = getValidDocIds();
      if (validDocIds == null) {
        throw new IllegalStateException(
            "Cannot compact the segment at commit time without valid document IDs. Segment may be corrupted.");
      }
      genConfig.setMutableSegmentCompacted(true);
    } else if (sortedDocIds != null && _realtimeSegmentImpl.hasColumnWithReuseMutableTextIndex()) {
      // Calculate a mapping from mutable docId to immutable docId when both sorting and reusing mutable text index
      // are enabled
      int numDocs = sortedDocIds.length;
      int[] mutableToImmutableDocIdMap = new int[numDocs];
      for (int i = 0; i < numDocs; i++) {
        mutableToImmutableDocIdMap[sortedDocIds[i]] = i;
      }
      genConfig.setMutableToImmutableDocIdMap(mutableToImmutableDocIdMap);
    }

    // Build the segment column by column from the values of the mutable segment
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(genConfig,
        new MutableSegmentCreationDataSource(_realtimeSegmentImpl, sortedDocIds, sortedColumn, validDocIds), null);
    driver.build();
    if (commitTimeCompactionEnabled) {
      publishCompactionMetrics(preCommitRowCount, driver, compactionStartTime);
    }

    if (segmentPartitionConfig != null) {
      Map<String, ColumnPartitionConfig> columnPartitionMap = segmentPartitionConfig.getColumnPartitionMap();
      for (String columnName : columnPartitionMap.keySet()) {
        int numPartitions = driver.getSegmentStats().getColumnProfileFor(columnName).getPartitions().size();
        _serverMetrics.addValueToTableGauge(_tableName, ServerGauge.REALTIME_SEGMENT_NUM_PARTITIONS, numPartitions);
      }
    }
  }

  @Nullable
  private RoaringBitmap getValidDocIds() {
    ThreadSafeMutableRoaringBitmap validDocIds = _realtimeSegmentImpl.getValidDocIds();
    return validDocIds != null ? validDocIds.getMutableRoaringBitmap().toRoaringBitmap() : null;
  }

  /// Publishes segment build metrics including common metrics (always published) and compaction-specific metrics
  /// (published only when compaction is enabled)
  private void publishCompactionMetrics(int preCommitRowCount, SegmentIndexCreationDriver driver, long buildStartTime) {
    try {
      int postCommitRowCount = driver.getSegmentStats().getTotalDocCount();
      long buildProcessingTime = System.currentTimeMillis() - buildStartTime;

      int rowsRemoved = preCommitRowCount - postCommitRowCount;

      // Only publish compaction-specific metrics when compaction is actually enabled
      _serverMetrics.addMeteredTableValue(_tableName, ServerMeter.COMMIT_TIME_COMPACTION_ENABLED_SEGMENTS, 1L);
      _serverMetrics.addMeteredTableValue(_tableName, ServerMeter.COMMIT_TIME_COMPACTION_ROWS_PRE_COMPACTION,
          preCommitRowCount);
      _serverMetrics.addMeteredTableValue(_tableName, ServerMeter.COMMIT_TIME_COMPACTION_ROWS_POST_COMPACTION,
          postCommitRowCount);
      _serverMetrics.addMeteredTableValue(_tableName, ServerMeter.COMMIT_TIME_COMPACTION_ROWS_REMOVED, rowsRemoved);
      _serverMetrics.addMeteredTableValue(_tableName, ServerMeter.COMMIT_TIME_COMPACTION_BUILD_TIME_MS,
          buildProcessingTime);

      // Calculate and publish compaction ratio percentage (only if we had rows to compact)
      if (preCommitRowCount > 0) {
        double compactionRatioPercent = (double) rowsRemoved / preCommitRowCount * 100.0;
        _serverMetrics.setOrUpdateTableGauge(_tableName, ServerGauge.COMMIT_TIME_COMPACTION_RATIO_PERCENT,
            (long) compactionRatioPercent);
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to publish segment build metrics for table: {}, segment: {}", _tableName, _segmentName, e);
    }
  }

  /// Returns a new schema containing only physical columns
  @VisibleForTesting
  public static Schema getUpdatedSchema(Schema original) {
    return original.withoutVirtualColumns();
  }
}
