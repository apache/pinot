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
package org.apache.pinot.segment.local.indexsegment.mutable;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.dedup.PartitionDedupMetadataManager;
import org.apache.pinot.segment.local.io.writer.impl.DirectMemoryManager;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentConfig;
import org.apache.pinot.segment.local.realtime.impl.RealtimeSegmentStatsHistory;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.spi.index.DictionaryIndexConfig;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.spi.config.table.IndexConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.ingestion.AggregationConfig;
import org.apache.pinot.spi.data.Schema;

import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


public class MutableSegmentImplTestUtils {
  private MutableSegmentImplTestUtils() {
  }

  private static final String TABLE_NAME_WITH_TYPE = "testTable_REALTIME";
  private static final String SEGMENT_NAME = "testSegment__0__0__155555";
  private static final String STREAM_NAME = "testStream";
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "MutableSegmentImplTestUtils");

  /// Fails the next physical forward write for the given column, then lets recovery write the default.
  public static void failNextForwardIndexWrite(MutableSegmentImpl segment, String column) {
    failNextIndexWrite(segment, column, StandardIndexes.forward());
  }

  /// Fails the next write of the given mutable index type for the given column. Later writes go through.
  public static void failNextIndexWrite(MutableSegmentImpl segment, String column, IndexType<?, ?, ?> failedType) {
    segment._indexWriteInterceptor = (writingColumn, indexType, value, docId) -> {
      if (column.equals(writingColumn) && indexType.equals(failedType)) {
        segment._indexWriteInterceptor = null;
        throw new IllegalStateException("Injected " + failedType.getId() + " failure for column " + column);
      }
    };
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema) {
    return createMutableSegmentImpl(schema, Set.of(), Set.of(), Set.of(), false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      @Nullable List<AggregationConfig> preAggregationConfigs) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        preAggregationConfigs, false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      @Nullable List<AggregationConfig> preAggregationConfigs, boolean continueOnError) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        Map.of(), Map.of(), false, preAggregationConfigs, false, null, null, null, null, continueOnError);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns, boolean aggregateMetrics) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        aggregateMetrics, false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns, boolean aggregateMetrics,
      boolean nullHandlingEnabled, boolean continueOnError) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        Map.of(), Map.of(), aggregateMetrics, null, nullHandlingEnabled, null, null, null, null, continueOnError);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns, boolean aggregateMetrics,
      boolean nullHandlingEnabled) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        aggregateMetrics, nullHandlingEnabled, null, null, null);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, boolean nullHandlingEnabled,
      @Nullable String timeColumnName, @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager) {
    return createMutableSegmentImpl(schema, Set.of(), Set.of(), Set.of(), false, nullHandlingEnabled, timeColumnName,
        partitionUpsertMetadataManager, partitionDedupMetadataManager);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns, boolean aggregateMetrics,
      boolean nullHandlingEnabled, @Nullable String timeColumnName,
      @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        Map.of(), aggregateMetrics, null, nullHandlingEnabled, timeColumnName, partitionUpsertMetadataManager,
        partitionDedupMetadataManager, null);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, JsonIndexConfig> jsonIndexConfigs, @Nullable ServerMetrics serverMetrics) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        jsonIndexConfigs, serverMetrics, false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, JsonIndexConfig> jsonIndexConfigs, @Nullable ServerMetrics serverMetrics, boolean continueOnError) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        jsonIndexConfigs, Map.of(), false, null, true, null, null, null, serverMetrics, continueOnError);
  }

  public static MutableSegmentImpl createMutableSegmentImplWithVectorIndexConfigs(Schema schema,
      Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, VectorIndexConfig> vectorIndexConfigs, @Nullable ServerMetrics serverMetrics) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        Map.of(), vectorIndexConfigs, false, null, true, null, null, null, serverMetrics);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, JsonIndexConfig> jsonIndexConfigs, boolean aggregateMetrics,
      @Nullable List<AggregationConfig> aggregationConfigs, boolean nullHandlingEnabled,
      @Nullable String timeColumnName, @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager, @Nullable ServerMetrics serverMetrics) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        jsonIndexConfigs, Map.of(), aggregateMetrics, aggregationConfigs, nullHandlingEnabled, timeColumnName,
        partitionUpsertMetadataManager, partitionDedupMetadataManager, serverMetrics, false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, JsonIndexConfig> jsonIndexConfigs, Map<String, VectorIndexConfig> vectorIndexConfigs,
      boolean aggregateMetrics, @Nullable List<AggregationConfig> aggregationConfigs, boolean nullHandlingEnabled,
      @Nullable String timeColumnName, @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager, @Nullable ServerMetrics serverMetrics) {
    return createMutableSegmentImpl(schema, noDictionaryColumns, varLengthDictionaryColumns, invertedIndexColumns,
        jsonIndexConfigs, vectorIndexConfigs, aggregateMetrics, aggregationConfigs, nullHandlingEnabled,
        timeColumnName, partitionUpsertMetadataManager, partitionDedupMetadataManager, serverMetrics, false);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, Set<String> noDictionaryColumns,
      Set<String> varLengthDictionaryColumns, Set<String> invertedIndexColumns,
      Map<String, JsonIndexConfig> jsonIndexConfigs, Map<String, VectorIndexConfig> vectorIndexConfigs,
      boolean aggregateMetrics, @Nullable List<AggregationConfig> aggregationConfigs, boolean nullHandlingEnabled,
      @Nullable String timeColumnName, @Nullable PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      @Nullable PartitionDedupMetadataManager partitionDedupMetadataManager, @Nullable ServerMetrics serverMetrics,
      boolean continueOnError) {

    RealtimeSegmentStatsHistory statsHistory = mock(RealtimeSegmentStatsHistory.class);
    when(statsHistory.getEstimatedCardinality(anyString())).thenReturn(200);
    when(statsHistory.getEstimatedAvgColSize(anyString())).thenReturn(32);

    DictionaryIndexConfig varLengthDictConf = new DictionaryIndexConfig(false, true);

    RealtimeSegmentConfig.Builder segmentConfBuilder = new RealtimeSegmentConfig.Builder()
        .setTableNameWithType(TABLE_NAME_WITH_TYPE)
        .setSegmentName(SEGMENT_NAME)
        .setStreamName(STREAM_NAME)
        .setSchema(schema)
        .setTimeColumnName(timeColumnName)
        .setCapacity(100000)
        .setAvgNumMultiValues(2)
        .setIndex(noDictionaryColumns, StandardIndexes.dictionary(), DictionaryIndexConfig.DISABLED)
        .setIndex(varLengthDictionaryColumns, StandardIndexes.dictionary(), varLengthDictConf)
        .setIndex(invertedIndexColumns, StandardIndexes.inverted(), IndexConfig.ENABLED)
        .setSegmentZKMetadata(new SegmentZKMetadata(SEGMENT_NAME))
        .setMemoryManager(new DirectMemoryManager(SEGMENT_NAME))
        .setStatsHistory(statsHistory)
        .setAggregateMetrics(aggregateMetrics)
        .setIngestionAggregationConfigs(aggregationConfigs)
        .setDefaultNullHandlingEnabled(nullHandlingEnabled)
        .setPartitionUpsertMetadataManager(partitionUpsertMetadataManager)
        .setPartitionDedupMetadataManager(partitionDedupMetadataManager)
        .setContinueOnError(continueOnError)
        .setConsumerDir(TEMP_DIR.getAbsolutePath() + "/" + UUID.randomUUID() + "/consumerDir");

    for (Map.Entry<String, JsonIndexConfig> entry : jsonIndexConfigs.entrySet()) {
      segmentConfBuilder.setIndex(entry.getKey(), StandardIndexes.json(), entry.getValue());
    }
    for (Map.Entry<String, VectorIndexConfig> entry : vectorIndexConfigs.entrySet()) {
      segmentConfBuilder.setIndex(entry.getKey(), StandardIndexes.vector(), entry.getValue());
    }

    RealtimeSegmentConfig realtimeSegmentConfig = segmentConfBuilder.build();
    return new MutableSegmentImpl(realtimeSegmentConfig, serverMetrics);
  }

  public static MutableSegmentImpl createMutableSegmentImplWithTextIndex(Schema schema,
      Set<String> noDictionaryColumns, Set<String> invertedIndexColumns,
      MultiColumnTextIndexConfig textIndexConfig, @Nullable ServerMetrics serverMetrics, boolean continueOnError) {
    RealtimeSegmentStatsHistory statsHistory = mock(RealtimeSegmentStatsHistory.class);
    when(statsHistory.getEstimatedCardinality(anyString())).thenReturn(200);
    when(statsHistory.getEstimatedAvgColSize(anyString())).thenReturn(32);

    RealtimeSegmentConfig realtimeSegmentConfig = new RealtimeSegmentConfig.Builder()
        .setTableNameWithType(TABLE_NAME_WITH_TYPE)
        .setSegmentName(SEGMENT_NAME)
        .setStreamName(STREAM_NAME)
        .setSchema(schema)
        .setCapacity(100000)
        .setAvgNumMultiValues(2)
        .setIndex(noDictionaryColumns, StandardIndexes.dictionary(), DictionaryIndexConfig.DISABLED)
        .setIndex(invertedIndexColumns, StandardIndexes.inverted(), IndexConfig.ENABLED)
        .setSegmentZKMetadata(new SegmentZKMetadata(SEGMENT_NAME))
        .setMemoryManager(new DirectMemoryManager(SEGMENT_NAME))
        .setStatsHistory(statsHistory)
        .setDefaultNullHandlingEnabled(true)
        .setTextIndexConfig(textIndexConfig)
        .setContinueOnError(continueOnError)
        .setConsumerDir(TEMP_DIR.getAbsolutePath() + "/" + UUID.randomUUID() + "/consumerDir")
        .build();
    return new MutableSegmentImpl(realtimeSegmentConfig, serverMetrics);
  }

  public static MutableSegmentImpl createMutableSegmentImpl(Schema schema, String partitionColumn,
      PartitionFunction partitionFunction, int partitionId, boolean dropRecordOnPartitionMismatch) {
    RealtimeSegmentStatsHistory statsHistory = mock(RealtimeSegmentStatsHistory.class);
    when(statsHistory.getEstimatedCardinality(anyString())).thenReturn(200);
    when(statsHistory.getEstimatedAvgColSize(anyString())).thenReturn(32);

    RealtimeSegmentConfig realtimeSegmentConfig = new RealtimeSegmentConfig.Builder()
        .setTableNameWithType(TABLE_NAME_WITH_TYPE)
        .setSegmentName(SEGMENT_NAME)
        .setStreamName(STREAM_NAME)
        .setSchema(schema)
        .setCapacity(100000)
        .setAvgNumMultiValues(2)
        .setSegmentZKMetadata(new SegmentZKMetadata(SEGMENT_NAME))
        .setMemoryManager(new DirectMemoryManager(SEGMENT_NAME))
        .setStatsHistory(statsHistory)
        .setPartitionColumn(partitionColumn)
        .setPartitionFunction(partitionFunction)
        .setPartitionId(partitionId)
        .setDropRecordOnPartitionMismatch(dropRecordOnPartitionMismatch)
        .setConsumerDir(TEMP_DIR.getAbsolutePath() + "/" + UUID.randomUUID() + "/consumerDir")
        .build();
    return new MutableSegmentImpl(realtimeSegmentConfig, null);
  }
}
