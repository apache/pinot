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
package org.apache.pinot.segment.local.segment.creator.impl;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.pinot.common.metrics.MinionMeter;
import org.apache.pinot.common.metrics.MinionMetrics;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.FileUtils;
import org.apache.pinot.segment.local.io.util.PinotDataBitSet;
import org.apache.pinot.segment.local.recordtransformer.TransformProvenanceUtils;
import org.apache.pinot.segment.local.segment.creator.impl.nullvalue.NullValueVectorCreator;
import org.apache.pinot.segment.local.segment.index.converter.SegmentFormatConverterFactory;
import org.apache.pinot.segment.local.segment.index.dictionary.DictionaryIndexPlugin;
import org.apache.pinot.segment.local.segment.index.dictionary.DictionaryIndexType;
import org.apache.pinot.segment.local.segment.index.forward.CompressionStatsMetadata;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.loader.invertedindex.MultiColumnTextIndexHandler;
import org.apache.pinot.segment.local.startree.v2.builder.MultipleTreesBuilder;
import org.apache.pinot.segment.local.utils.CrcUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.converter.SegmentFormatConverter;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.IndexCreationContext;
import org.apache.pinot.segment.spi.creator.SegmentCreator;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.DictionaryIndexConfig;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.ForwardIndexConfig;
import org.apache.pinot.segment.spi.index.IndexCreator;
import org.apache.pinot.segment.spi.index.IndexHandler;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.creator.ColumnarOpenStructIndexCreator;
import org.apache.pinot.segment.spi.index.creator.ForwardIndexCreator;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderContext;
import org.apache.pinot.segment.spi.loader.SegmentDirectoryLoaderRegistry;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.IndexConfig;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.FieldSpec.FieldType;
import org.apache.pinot.spi.data.FieldSpec.MaxLengthExceedStrategy;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.TimeUtils;
import org.joda.time.DateTimeZone;
import org.joda.time.Interval;
import org.joda.time.format.DateTimeFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Column.*;
import static org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Segment.*;


/// Abstract base class for segment creators containing common functionality and metadata handling.
public abstract class BaseSegmentCreator implements SegmentCreator {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseSegmentCreator.class);
  // Allow at most 512 characters for the metadata property
  private static final int METADATA_PROPERTY_LENGTH_LIMIT = 512;

  protected SegmentGeneratorConfig _config;
  protected Schema _schema;
  @Nullable
  private Map<String, String> _transformFunctionByColumn;
  @Nullable
  private Map<String, String> _transformFingerprintByColumn;
  private Set<String> _columnsWithOnlyTransformedValues = Set.of();
  private Set<String> _columnsWithDependencyClosedTransformValues = Set.of();
  @Nullable
  protected InstanceType _instanceType;
  protected int _totalDocs;
  protected TreeMap<String, ColumnStatistics> _columnStatisticsMap;
  protected File _indexDir;
  protected Map<String, ColumnIndexCreators> _colIndexes;
  protected String _segmentName;

  @Override
  public void init(SegmentGeneratorConfig config, int totalDocs, TreeMap<String, ColumnStatistics> columnStatisticsMap,
      File outDir)
      throws Exception {
    // Check that the output directory does not exist
    Preconditions.checkState(!outDir.exists(), "Segment output directory: %s already exists", outDir);
    Preconditions.checkState(outDir.mkdirs(), "Failed to create output directory: %s", outDir);

    _config = config;
    _schema = config.getSchema();
    _transformFunctionByColumn = null;
    _transformFingerprintByColumn = null;
    _columnsWithOnlyTransformedValues = Set.of();
    _columnsWithDependencyClosedTransformValues = Set.of();
    _instanceType = config.getInstanceType();
    _totalDocs = totalDocs;
    _columnStatisticsMap = columnStatisticsMap;
    _indexDir = outDir;
    _colIndexes = Maps.newHashMapWithExpectedSize(config.getIndexConfigsByColName().size());

    initColSegmentCreationInfo();
  }

  private void initColSegmentCreationInfo()
      throws Exception {
    Map<String, FieldIndexConfigs> indexConfigs = _config.getIndexConfigsByColName();
    for (String columnName : indexConfigs.keySet()) {
      if (_totalDocs > 0 && canColumnBeIndexed(columnName) && _columnStatisticsMap.containsKey(columnName)) {
        ColumnIndexCreators result = createColIndexCreators(columnName);
        _colIndexes.put(columnName, result);
      } else {
        FieldSpec fieldSpec = _schema.getFieldSpecFor(columnName);
        _colIndexes.put(columnName,
            new ColumnIndexCreators(columnName, fieldSpec,
                _config.getIndexConfigsByColName().get(columnName), null, List.of(), null));
      }
    }
  }

  /// Initializes a single column's dictionary and index creators.
  /// This encapsulates the common logic shared between different segment creator implementations.
  protected ColumnIndexCreators createColIndexCreators(String columnName)
      throws Exception {
    FieldSpec fieldSpec = _schema.getFieldSpecFor(columnName);

    FieldIndexConfigs originalConfig = _config.getIndexConfigsByColName().get(columnName);
    ColumnStatistics columnStatistics = _columnStatisticsMap.get(columnName);
    Preconditions.checkNotNull(columnStatistics, "Missing column statistics for column: %s", columnName);

    // Consuming segments have already used the effective limit, which can be set by a consuming tier override.
    if (!_config.isRealtimeConversion() && !fieldSpec.isSingleValueField()) {
      Integer maxNumMultiValues = originalConfig.getConfig(StandardIndexes.forward()).getMaxNumMultiValues();
      if (maxNumMultiValues != null && !originalConfig.getConfig(StandardIndexes.vector()).isEnabled()) {
        int numValues = columnStatistics.getMaxNumberOfMultiValues();
        Preconditions.checkState(numValues <= maxNumMultiValues,
            "Number of values: %s in MV column: %s exceeds the maximum allowed: %s", numValues, columnName,
            maxNumMultiValues);
      }
    }

    boolean dictEnabledColumn = createDictionaryForColumn(columnStatistics, _config, fieldSpec);
    if (originalConfig.getConfig(StandardIndexes.inverted()).isEnabled()) {
      Preconditions.checkState(dictEnabledColumn,
          "Cannot create inverted index for raw index column: %s", columnName);
    }
    FieldIndexConfigs config = adaptConfig(columnName, originalConfig, columnStatistics, _config, dictEnabledColumn);
    IndexCreationContext.Common context =
        getIndexCreationContext(fieldSpec, dictEnabledColumn, _config.isCompressionStatsEnabled());

    SegmentDictionaryCreator dictionaryCreator = null;
    if (dictEnabledColumn) {
      ForwardIndexConfig forwardIndexConfig = config.getConfig(StandardIndexes.forward());
      boolean trackDictionaryValues = _config.isCompressionStatsEnabled() && forwardIndexConfig.isEnabled()
          && forwardIndexConfig.getEncodingType() == FieldConfig.EncodingType.DICTIONARY;
      IndexCreationContext.Common dictionaryContext = trackDictionaryValues == _config.isCompressionStatsEnabled()
          ? context : getIndexCreationContext(fieldSpec, true, trackDictionaryValues);
      dictionaryCreator = getDictionaryCreator(columnName, originalConfig, dictionaryContext);
    }

    List<IndexCreator> indexCreators = getIndexCreatorsByColumn(fieldSpec, context, config, dictEnabledColumn);

    return new ColumnIndexCreators(columnName, fieldSpec, config, dictionaryCreator,
        indexCreators, getNullValueCreator(fieldSpec));
  }

  private IndexCreationContext.Common getIndexCreationContext(FieldSpec fieldSpec, boolean dictEnabledColumn,
      boolean compressionStatsEnabled) {
    ColumnStatistics columnStats = _columnStatisticsMap.get(fieldSpec.getName());
    return new IndexCreationContext.Builder(_indexDir, _config.getTableConfig(), columnStats, dictEnabledColumn)
        .withOnHeap(_config.isOnHeap())
        .withOptimizedDictionary(_config.isOptimizeDictionary()
            || _config.isOptimizeDictionaryForMetrics() && fieldSpec.getFieldType() == FieldSpec.FieldType.METRIC)
        .withTextCommitOnClose(true)
        .withRealtimeConversion(_config.isRealtimeConversion())
        .withConsumerDir(_config.getConsumerDir())
        .withMutableSegmentCompacted(_config.isMutableSegmentCompacted())
        .withMutableToImmutableDocIdMap(_config.getMutableToImmutableDocIdMap())
        .withContinueOnError(_config.isContinueOnError())
        .withCompressionStatsEnabled(compressionStatsEnabled)
        .build();
  }

  private SegmentDictionaryCreator getDictionaryCreator(String columnName, FieldIndexConfigs config,
      IndexCreationContext.Common context)
      throws IOException {
    ColumnStatistics columnStatistics = _columnStatisticsMap.get(columnName);

    // Create dictionary-encoded index
    // Initialize dictionary creator
    // TODO: Dictionary creator holds all unique values on heap. Consider keeping dictionary instead of creator
    //       which uses off-heap memory.
    DictionaryIndexConfig dictConfig = config.getConfig(StandardIndexes.dictionary());
    if (!dictConfig.isEnabled()) {
      LOGGER.info("Creating dictionary index in column {}.{} even when it is disabled in config",
          _config.getTableName(), columnName);
    }

    // override dictionary type if configured to do so
    if (!dictConfig.isUseVarLengthDictionary() && _config.isOptimizeDictionaryType()) {
      DataType storedType = _schema.getFieldSpecFor(columnName).getDataType().getStoredType();
      if (DictionaryIndexType.optimizeTypeShouldUseVarLengthDictionary(storedType, columnStatistics)) {
        LOGGER.info("Overriding dictionary type for column: {} using var-length dictionary", columnName);
        dictConfig = new DictionaryIndexConfig(dictConfig, true);
      }
    }

    SegmentDictionaryCreator dictionaryCreator =
        new DictionaryIndexPlugin().getIndexType().createIndexCreator(context, dictConfig);

    try {
      dictionaryCreator.build(columnStatistics.getUniqueValuesSet());
    } catch (Exception e) {
      LOGGER.error("Error building dictionary for field: {}, cardinality: {}, number of bytes per entry: {}",
          columnName, columnStatistics.getCardinality(), dictionaryCreator.getNumBytesPerEntry());
      throw e;
    }
    return dictionaryCreator;
  }

  private List<IndexCreator> getIndexCreatorsByColumn(FieldSpec fieldSpec, IndexCreationContext.Common context,
      FieldIndexConfigs config, boolean dictEnabledColumn)
      throws Exception {
    Map<IndexType<?, ?, ?>, IndexCreator> creatorsByIndex =
        Maps.newHashMapWithExpectedSize(IndexService.getInstance().getAllIndexes().size());
    for (IndexType<?, ?, ?> index : IndexService.getInstance().getAllIndexes()) {
      if (index.getIndexBuildLifecycle() != IndexType.BuildLifecycle.DURING_SEGMENT_CREATION) {
        continue;
      }
      tryCreateIndexCreator(creatorsByIndex, index, context, config);
    }

    // TODO: Remove this when values stored as ForwardIndex stop depending on TextIndex config
    IndexCreator oldFwdCreator = creatorsByIndex.get(StandardIndexes.forward());
    if (oldFwdCreator != null) {
      Object fakeForwardValue = calculateRawValueForTextIndex(dictEnabledColumn, config, fieldSpec);
      if (fakeForwardValue != null) {
        ForwardIndexCreator castedOldFwdCreator = (ForwardIndexCreator) oldFwdCreator;
        SameValueForwardIndexCreator fakeValueFwdCreator =
            new SameValueForwardIndexCreator(fakeForwardValue, castedOldFwdCreator);
        creatorsByIndex.put(StandardIndexes.forward(), fakeValueFwdCreator);
      }
    }
    return new ArrayList<>(creatorsByIndex.values());
  }

  private NullValueVectorCreator getNullValueCreator(FieldSpec fieldSpec) {
    // Although NullValueVector is implemented as an index, it needs to be treated in a different way than other indexes
    String columnName = fieldSpec.getName();
    if (isNullable(fieldSpec)) {
      // Initialize Null value vector map
      LOGGER.info("Column: {} is nullable", columnName);
      return new NullValueVectorCreator(_indexDir, columnName);
    } else {
      LOGGER.info("Column: {} is not nullable", columnName);
      return null;
    }
  }

  protected boolean canColumnBeIndexed(String columnName) {
    FieldSpec fieldSpec = _schema.getFieldSpecFor(columnName);
    Preconditions.checkState(fieldSpec != null, "Failed to find column: %s in the schema", columnName);
    if (fieldSpec.isVirtualColumn()) {
      LOGGER.warn("Ignoring index creation for virtual column {}", columnName);
      return false;
    }
    return true;
  }

  /// Checks if a field is nullable based on schema and config settings.
  private boolean isNullable(FieldSpec fieldSpec) {
    return _schema.isEnableColumnBasedNullHandling() ? fieldSpec.isNullable() : _config.isDefaultNullHandlingEnabled();
  }

  /// Adapts field index configs based on column properties.
  private FieldIndexConfigs adaptConfig(String columnName, FieldIndexConfigs config,
      ColumnStatistics columnStatistics, SegmentGeneratorConfig segmentCreationSpec, boolean dictEnabledColumn) {
    FieldIndexConfigs.Builder builder = new FieldIndexConfigs.Builder(config);
    // Sorted columns treat the 'forwardIndexDisabled' flag as a no-op
    ForwardIndexConfig fwdConfig = config.getConfig(StandardIndexes.forward());
    if (!fwdConfig.isEnabled() && columnStatistics.isSorted()) {
      builder.add(StandardIndexes.forward(),
          new ForwardIndexConfig.Builder(fwdConfig).withLegacyProperties(segmentCreationSpec.getColumnProperties(),
              columnName).build());
    } else if (fwdConfig.isEnabled() && !dictEnabledColumn
        && fwdConfig.getEncodingType() == FieldConfig.EncodingType.DICTIONARY) {
      // Segment-time dictionary optimizers (`optimizeDictionary` / `optimizeDictionaryForMetrics`) can flip
      // dictEnabledColumn=false for a column whose configured encoding is DICTIONARY. Without a dictionary the
      // forward index must be RAW, so reconcile here before the creator factory branches on encoding.
      builder.add(StandardIndexes.forward(),
          new ForwardIndexConfig.Builder(fwdConfig, FieldConfig.EncodingType.RAW).build());
    }
    // Initialize inverted index creator; skip creating inverted index if sorted
    if (columnStatistics.isSorted()) {
      builder.undeclare(StandardIndexes.inverted());
    }
    return builder.build();
  }

  /// Creates the [IndexCreator] in a type safe way.
  ///
  /// This code needs to be in a specific method instead of inlined in the main loop in order to be able to use the
  /// limited generic capabilities of Java.
  private <C extends IndexConfig> void tryCreateIndexCreator(Map<IndexType<?, ?, ?>, IndexCreator> creatorsByIndex,
      IndexType<C, ?, ?> index, IndexCreationContext.Common context, FieldIndexConfigs fieldIndexConfigs)
      throws Exception {
    C config = fieldIndexConfigs.getConfig(index);
    if (config.isEnabled() && index.shouldCreateIndex(context, config)) {
      //noinspection resource
      creatorsByIndex.put(index, index.createIndexCreator(context, config));
    }
  }

  /// Returns true if dictionary should be created for a column, false otherwise.
  /// Currently there are two sources for this config:
  ///
  /// - ColumnStatistics (this is currently hard-coded to always return dictionary).
  /// - SegmentGeneratorConfig
  ///
  /// This method gives preference to the SegmentGeneratorConfig first.
  ///
  /// @param stats Column statistics
  /// @param config Segment generation config
  /// @param spec Field spec for the column
  /// @return True if dictionary should be created for the column, false otherwise
  private boolean createDictionaryForColumn(ColumnStatistics stats, SegmentGeneratorConfig config,
      FieldSpec spec) {
    if (spec instanceof ComplexFieldSpec) {
      return false;
    }

    String column = spec.getName();
    FieldIndexConfigs fieldIndexConfigs = config.getIndexConfigsByColName().get(column);
    // If any enabled index requires a dictionary for this column, create one regardless of the user's
    // explicit dictionary setting or the optimizeDictionary heuristics — the alternative is segment
    // creation failure (e.g., inverted index can't be built without a dict) or silent index loss
    // (FST/IFST expect a dictionary).
    boolean dictionaryRequired = DictionaryIndexConfig.requiresDictionary(spec, fieldIndexConfigs);
    if (dictionaryRequired) {
      if (fieldIndexConfigs.getConfig(StandardIndexes.dictionary()).isDisabled()) {
        LOGGER.warn("Column: {} has dictionary disabled but required by indexes: {}; creating dictionary anyway",
            column, DictionaryIndexConfig.getIndexTypesWithDictionaryRequired(spec, fieldIndexConfigs));
      }
      return true;
    }

    if (fieldIndexConfigs.getConfig(StandardIndexes.dictionary()).isDisabled()) {
      return false;
    }

    return DictionaryIndexType.ignoreDictionaryOverride(config.isOptimizeDictionary(),
        config.isOptimizeDictionaryForMetrics(), config.getNoDictionarySizeRatioThreshold(),
        config.getNoDictionaryCardinalityRatioThreshold(), spec, fieldIndexConfigs, stats.getCardinality(),
        stats.getTotalNumberOfEntries());
  }

  /// Calculates the raw value to be used for text index when forward index is disabled.
  @Nullable
  private Object calculateRawValueForTextIndex(boolean dictEnabledColumn, FieldIndexConfigs configs,
      FieldSpec fieldSpec) {
    if (dictEnabledColumn) {
      return null;
    }
    TextIndexConfig textConfig = configs.getConfig(StandardIndexes.text());
    if (!textConfig.isEnabled()) {
      return null;
    }

    Object rawValue = textConfig.getRawValueForTextIndex();

    if (rawValue == null) {
      return null;
    } else if (!fieldSpec.isSingleValueField()) {
      if (fieldSpec.getDataType().getStoredType() == FieldSpec.DataType.STRING) {
        if (!(rawValue instanceof String[])) {
          rawValue = new String[]{String.valueOf(rawValue)};
        }
      } else if (fieldSpec.getDataType().getStoredType() == FieldSpec.DataType.BYTES) {
        if (!(rawValue instanceof String[])) {
          rawValue = new byte[][]{String.valueOf(rawValue).getBytes(StandardCharsets.UTF_8)};
        }
      } else {
        throw new RuntimeException("Text Index is only supported for STRING and BYTES stored type");
      }
    }
    return rawValue;
  }

  /// Writes segment metadata to disk.
  protected void writeMetadata()
      throws ConfigurationException {
    File metadataFile = new File(_indexDir, V1Constants.MetadataKeys.METADATA_FILE_NAME);
    PropertiesConfiguration properties = CommonsConfigurationUtils.fromFile(metadataFile);

    properties.setProperty(SEGMENT_CREATOR_VERSION, _config.getCreatorVersion());
    // TODO: Remove it after 1.6 release
    properties.setProperty(SEGMENT_PADDING_CHARACTER, String.valueOf(V1Constants.Str.DEFAULT_STRING_PAD_CHAR));
    properties.setProperty(SEGMENT_NAME, _segmentName);
    properties.setProperty(TABLE_NAME, _config.getTableName());
    properties.setProperty(DIMENSIONS, _config.getDimensions());
    properties.setProperty(METRICS, _config.getMetrics());
    properties.setProperty(DATETIME_COLUMNS, _config.getDateTimeColumnNames());
    properties.setProperty(COMPLEX_COLUMNS, _config.getComplexColumnNames());
    String timeColumnName = _config.getTimeColumnName();
    properties.setProperty(TIME_COLUMN_NAME, timeColumnName);
    properties.setProperty(SEGMENT_TOTAL_DOCS, String.valueOf(_totalDocs));

    // Write time related metadata (start time, end time, time unit)
    if (timeColumnName != null) {
      ColumnStatistics timeColumnStats = _columnStatisticsMap.get(timeColumnName);
      if (timeColumnStats != null) {
        try {
          long startTime;
          long endTime;
          TimeUnit timeUnit;

          // Use start/end time in config if defined
          if (_config.getStartTime() != null) {
            startTime = Long.parseLong(_config.getStartTime());
            endTime = Long.parseLong(_config.getEndTime());
            timeUnit = Preconditions.checkNotNull(_config.getSegmentTimeUnit());
          } else {
            if (_totalDocs > 0) {
              String startTimeStr = timeColumnStats.getMinValue().toString();
              String endTimeStr = timeColumnStats.getMaxValue().toString();

              if (_config.getTimeColumnType() == SegmentGeneratorConfig.TimeColumnType.SIMPLE_DATE) {
                // For TimeColumnType.SIMPLE_DATE_FORMAT, convert time value into millis since epoch
                // Use DateTimeFormatter from DateTimeFormatSpec to handle default time zone consistently.
                DateTimeFormatSpec formatSpec = _config.getDateTimeFormatSpec();
                Preconditions.checkNotNull(formatSpec, "DateTimeFormatSpec must exist for SimpleDate");
                DateTimeFormatter dateTimeFormatter = formatSpec.getDateTimeFormatter();
                startTime = dateTimeFormatter.parseMillis(startTimeStr);
                endTime = dateTimeFormatter.parseMillis(endTimeStr);
                timeUnit = TimeUnit.MILLISECONDS;
              } else {
                // by default, time column type is TimeColumnType.EPOCH
                // The metadata has no field for the format size, so a value in '5:MINUTES:EPOCH' is written in minutes
                DateTimeFormatSpec formatSpec = _config.getDateTimeFormatSpec();
                int size = formatSpec != null ? formatSpec.getColumnSize() : 1;
                startTime = Math.multiplyExact(Long.parseLong(startTimeStr), size);
                endTime = Math.multiplyExact(Long.parseLong(endTimeStr), size);
                timeUnit = Preconditions.checkNotNull(_config.getSegmentTimeUnit());
              }
            } else {
              // No records in segment. Use current time as start/end
              long now = System.currentTimeMillis();
              if (_config.getTimeColumnType() == SegmentGeneratorConfig.TimeColumnType.SIMPLE_DATE) {
                startTime = now;
                endTime = now;
                timeUnit = TimeUnit.MILLISECONDS;
              } else {
                timeUnit = Preconditions.checkNotNull(_config.getSegmentTimeUnit());
                startTime = timeUnit.convert(now, TimeUnit.MILLISECONDS);
                endTime = timeUnit.convert(now, TimeUnit.MILLISECONDS);
              }
            }
          }

          if (!_config.isSkipTimeValueCheck()) {
            Interval timeInterval =
                new Interval(timeUnit.toMillis(startTime), timeUnit.toMillis(endTime), DateTimeZone.UTC);
            Preconditions.checkState(TimeUtils.isValidTimeInterval(timeInterval),
                "Invalid segment start/end time: %s (in millis: %s/%s) for time column: %s, must be between: %s",
                timeInterval, timeInterval.getStartMillis(), timeInterval.getEndMillis(), timeColumnName,
                TimeUtils.VALID_TIME_INTERVAL);
          }

          properties.setProperty(SEGMENT_START_TIME, startTime);
          properties.setProperty(SEGMENT_END_TIME, endTime);
          properties.setProperty(TIME_UNIT, timeUnit);
        } catch (Exception e) {
          if (!_config.isContinueOnError()) {
            throw e;
          }
          TimeUnit timeUnit;
          long now = System.currentTimeMillis();
          long convertedStartTime;
          long convertedEndTime;
          if (_config.getTimeColumnType() == SegmentGeneratorConfig.TimeColumnType.SIMPLE_DATE) {
            convertedEndTime = now;
            convertedStartTime = TimeUtils.getValidMinTimeMillis();
            timeUnit = TimeUnit.MILLISECONDS;
          } else {
            timeUnit = _config.getSegmentTimeUnit();
            if (timeUnit != null) {
              convertedEndTime = timeUnit.convert(now, TimeUnit.MILLISECONDS);
              convertedStartTime = timeUnit.convert(TimeUtils.getValidMinTimeMillis(), TimeUnit.MILLISECONDS);
            } else {
              // Use millis as the time unit if not able to infer from config
              timeUnit = TimeUnit.MILLISECONDS;
              convertedEndTime = now;
              convertedStartTime = TimeUtils.getValidMinTimeMillis();
            }
          }
          LOGGER.warn(
              "Caught exception while writing time metadata for segment: {}, time column: {}, total docs: {}. "
                  + "Continuing using current time ({}) as the end time, and min valid time ({}) as the start time "
                  + "for the segment (time unit: {}).",
              _segmentName, timeColumnName, _totalDocs, convertedEndTime, convertedStartTime, timeUnit, e);
          properties.setProperty(SEGMENT_START_TIME, convertedStartTime);
          properties.setProperty(SEGMENT_END_TIME, convertedEndTime);
          properties.setProperty(TIME_UNIT, timeUnit);
        }
      }
    }

    for (Map.Entry<String, String> entry : _config.getCustomProperties().entrySet()) {
      properties.setProperty(entry.getKey(), entry.getValue());
    }

    for (Map.Entry<String, ColumnStatistics> entry : _columnStatisticsMap.entrySet()) {
      String column = entry.getKey();
      ColumnStatistics columnStatistics = entry.getValue();
      ColumnIndexCreators columnIndexCreators = _colIndexes.get(column);
      SegmentDictionaryCreator dictionaryCreator = columnIndexCreators.getDictionaryCreator();
      boolean hasDictionary = dictionaryCreator != null;
      int dictionaryElementSize = hasDictionary ? dictionaryCreator.getNumBytesPerEntry() : 0;
      // Use the adapted (post-`adaptConfig`) FieldIndexConfigs so the persisted encoding matches what was actually
      // built on disk (the dictionary optimizer may have flipped DICTIONARY to RAW at segment-creation time).
      ForwardIndexConfig fwdConfig =
          columnIndexCreators.getIndexConfigs().getConfig(StandardIndexes.forward());
      if (_columnsWithOnlyTransformedValues.contains(column)) {
        String transformFunction = getTransformFunctionForColumn(column);
        if (transformFunction != null) {
          addColumnMetadataInfo(properties, column, columnStatistics, _totalDocs, _schema.getFieldSpecFor(column),
              hasDictionary, dictionaryElementSize, fwdConfig.getEncodingType(), false, transformFunction,
              _columnsWithDependencyClosedTransformValues.contains(column)
                  ? getTransformFingerprintForColumn(column) : null);
        } else {
          // Field-spec-derived evaluators such as legacy time conversion and map __KEYS/__VALUES extraction have no
          // explicit expression that can be persisted and replayed. Keep their provenance unknown instead of writing
          // a version-2 known-no-transform marker for values that were in fact transformed.
          addColumnMetadataInfo(properties, column, columnStatistics, _totalDocs, _schema.getFieldSpecFor(column),
              hasDictionary, dictionaryElementSize, fwdConfig.getEncodingType(), false);
        }
      } else {
        // A configured expression does not prove it generated the stored values: normal ingestion preserves an
        // existing non-null output. Leave source/mixed columns untracked so a later config change cannot overwrite
        // authoritative input values.
        addColumnMetadataInfo(properties, column, columnStatistics, _totalDocs, _schema.getFieldSpecFor(column),
            hasDictionary, dictionaryElementSize, fwdConfig.getEncodingType(), false);
      }
      // When null handling is enabled for a column but it has no null values, NullValueVectorCreator.seal() writes no
      // bitmap file. Record a metadata flag for that case so such a column is distinguishable from one that never had
      // null handling (both lack a bitmap file), which is what the reload-time backfill relies on. Columns that do
      // have null values are identified by the bitmap file itself and need no flag.
      NullValueVectorCreator nullValueVectorCreator = columnIndexCreators.getNullValueVectorCreator();
      if (nullValueVectorCreator != null && nullValueVectorCreator.isNonNull()) {
        properties.setProperty(getKeyFor(column, IS_NON_NULL), String.valueOf(true));
      }
    }

    if (_config.isCompressionStatsEnabled()) {
      for (Map.Entry<String, ColumnIndexCreators> entry : _colIndexes.entrySet()) {
        String column = entry.getKey();
        ColumnIndexCreators colCreators = entry.getValue();
        ForwardIndexCreator fwdCreator = colCreators.getForwardIndexCreator();
        CompressionStatsMetadata compressionMetadata = CompressionStatsMetadata.unavailable();
        if (fwdCreator != null && !fwdCreator.isDictionaryEncoded()) {
          compressionMetadata = CompressionStatsMetadata.forRawForwardIndex(
              fwdCreator.getRawForwardIndexUncompressedValueSizeInBytes(),
              fwdCreator.getRawForwardIndexChunkCompressionType());
        } else if (fwdCreator != null) {
          SegmentDictionaryCreator dictCreator = colCreators.getDictionaryCreator();
          if (dictCreator != null) {
            FieldSpec fieldSpec = _schema.getFieldSpecFor(column);
            DataType storedType = fieldSpec != null ? fieldSpec.getDataType().getStoredType() : null;
            long uncompressedValueSizeInBytes;
            if (storedType != null && storedType.isFixedWidth()) {
              ColumnStatistics columnStatistics = _columnStatisticsMap.get(column);
              int totalValues = columnStatistics != null ? columnStatistics.getTotalNumberOfEntries() : _totalDocs;
              uncompressedValueSizeInBytes = (long) totalValues * storedType.size();
            } else {
              uncompressedValueSizeInBytes = dictCreator.getTotalVariableLengthUncompressedValueSizeInBytes();
            }
            compressionMetadata = CompressionStatsMetadata.forDictionary(uncompressedValueSizeInBytes);
          }
        }
        compressionMetadata.applyTo(properties, column);
      }
    }

    // OPEN_STRUCT splitters produce per-key materialized child columns (col$key, col$__sparse__) that
    // are not in _columnStatisticsMap. Merge their pre-built metadata into the segment properties so
    // each child appears as its own column at load time, and register them as dimensions so the V3
    // converter and SegmentMetadataImpl discover their index files.
    List<String> openStructChildColumns = new ArrayList<>();
    for (ColumnIndexCreators columnIndexCreators : _colIndexes.values()) {
      for (IndexCreator indexCreator : columnIndexCreators.getIndexCreators()) {
        if (indexCreator instanceof ColumnarOpenStructIndexCreator) {
          ColumnarOpenStructIndexCreator splitter = (ColumnarOpenStructIndexCreator) indexCreator;
          for (Map.Entry<String, PropertiesConfiguration> childEntry
              : splitter.getMaterializedColumnMetadata().entrySet()) {
            String childCol = childEntry.getKey();
            PropertiesConfiguration childProps = childEntry.getValue();
            childProps.getKeys().forEachRemaining(key -> properties.setProperty(key, childProps.getProperty(key)));
            openStructChildColumns.add(childCol);
          }
        }
      }
    }
    if (!openStructChildColumns.isEmpty()) {
      List<String> dimensions = new ArrayList<>(_config.getDimensions());
      dimensions.addAll(openStructChildColumns);
      properties.setProperty(DIMENSIONS, dimensions);
    }

    SegmentZKPropsConfig segmentZKPropsConfig = _config.getSegmentZKPropsConfig();
    if (segmentZKPropsConfig != null) {
      SegmentMetadataUtils.setStreamOffset(properties, Realtime.START_OFFSET, segmentZKPropsConfig.getStartOffset());
      SegmentMetadataUtils.setStreamOffset(properties, Realtime.END_OFFSET, segmentZKPropsConfig.getEndOffset());
    }
    CommonsConfigurationUtils.saveToFile(properties, metadataFile);
  }

  /// Adds column metadata information to the properties configuration.
  public static void addColumnMetadataInfo(PropertiesConfiguration properties, String column,
      ColumnStatistics columnStatistics, int totalDocs, FieldSpec fieldSpec, boolean hasDictionary,
      int dictionaryElementSize, FieldConfig.EncodingType forwardIndexEncoding, boolean autoGenerated) {
    addColumnMetadataInfo(properties, column, columnStatistics, totalDocs, fieldSpec, hasDictionary,
        dictionaryElementSize, forwardIndexEncoding, autoGenerated, null);
    // Preserve the legacy overload's semantics: callers that do not provide provenance must remain unknown rather
    // than being recorded as a known no-transform column.
    properties.clearProperty(getKeyFor(column, TRANSFORM_FUNCTION_BASE64));
    properties.clearProperty(getKeyFor(column, TRANSFORM_FUNCTION_PROVENANCE_VERSION));
    properties.clearProperty(getKeyFor(column, TRANSFORM_FUNCTION_FINGERPRINT));
  }

  /// Adds column metadata information to the properties configuration, including transform provenance.
  public static void addColumnMetadataInfo(PropertiesConfiguration properties, String column,
      ColumnStatistics columnStatistics, int totalDocs, FieldSpec fieldSpec, boolean hasDictionary,
      int dictionaryElementSize, FieldConfig.EncodingType forwardIndexEncoding, boolean autoGenerated,
      @Nullable String transformFunction) {
    addColumnMetadataInfo(properties, column, columnStatistics, totalDocs, fieldSpec, hasDictionary,
        dictionaryElementSize, forwardIndexEncoding, autoGenerated, transformFunction, null);
  }

  /// Adds column metadata information with dependency-aware transform provenance.
  public static void addColumnMetadataInfo(PropertiesConfiguration properties, String column,
      ColumnStatistics columnStatistics, int totalDocs, FieldSpec fieldSpec, boolean hasDictionary,
      int dictionaryElementSize, FieldConfig.EncodingType forwardIndexEncoding, boolean autoGenerated,
      @Nullable String transformFunction, @Nullable String transformFingerprint) {
    addFieldSpec(properties, column, fieldSpec);
    properties.setProperty(getKeyFor(column, TOTAL_DOCS), String.valueOf(totalDocs));
    int cardinality = columnStatistics.getCardinality();
    properties.setProperty(getKeyFor(column, CARDINALITY), String.valueOf(cardinality));
    properties.setProperty(getKeyFor(column, HAS_DICTIONARY), String.valueOf(hasDictionary));
    properties.setProperty(getKeyFor(column, FORWARD_INDEX_ENCODING), forwardIndexEncoding.name());
    properties.setProperty(getKeyFor(column, IS_SORTED), String.valueOf(columnStatistics.isSorted()));
    DataType storedType = fieldSpec.getDataType().getStoredType();
    if (!storedType.isFixedWidth()) {
      properties.setProperty(getKeyFor(column, LENGTH_OF_SHORTEST_ELEMENT),
          String.valueOf(columnStatistics.getLengthOfShortestElement()));
      int lengthOfLongestElement = columnStatistics.getLengthOfLongestElement();
      properties.setProperty(getKeyFor(column, LENGTH_OF_LONGEST_ELEMENT), String.valueOf(lengthOfLongestElement));
      if (hasDictionary) {
        // Ensure length of longest element matches dictionary element size
        Preconditions.checkState(lengthOfLongestElement == dictionaryElementSize,
            "Length of longest element: %s doesn't match dictionary element size: %s for column: %s",
            lengthOfLongestElement, dictionaryElementSize, column);
      }
      if (storedType == DataType.STRING) {
        properties.setProperty(getKeyFor(column, IS_ASCII), String.valueOf(columnStatistics.isAscii()));
      }
      if (!fieldSpec.isSingleValueField()) {
        properties.setProperty(getKeyFor(column, MAX_ROW_LENGTH_IN_BYTES),
            String.valueOf(columnStatistics.getMaxRowLengthInBytes()));
      }
    }
    properties.setProperty(getKeyFor(column, DICTIONARY_ELEMENT_SIZE), String.valueOf(dictionaryElementSize));
    // TODO: When the column is raw (no dictionary), we should set BITS_PER_ELEMENT to -1 (invalid). Currently we set
    //       it regardless of whether dictionary is created or not for backward compatibility because
    //       ForwardIndexHandler doesn't update this value when converting a raw column to dictionary encoded.
    //       Consider changing it after releasing 1.5.0.
    //       See https://github.com/apache/pinot/pull/16921 for details
    properties.setProperty(getKeyFor(column, BITS_PER_ELEMENT),
        String.valueOf(PinotDataBitSet.getNumBitsPerValue(cardinality - 1)));
    properties.setProperty(getKeyFor(column, MAX_MULTI_VALUE_ELEMENTS),
        String.valueOf(columnStatistics.getMaxNumberOfMultiValues()));
    properties.setProperty(getKeyFor(column, TOTAL_NUMBER_OF_ENTRIES),
        String.valueOf(columnStatistics.getTotalNumberOfEntries()));
    if (autoGenerated) {
      properties.setProperty(getKeyFor(column, IS_AUTO_GENERATED), "true");
    }
    addTransformFunction(properties, column, transformFunction, transformFingerprint);

    // Min/max value
    if (fieldSpec.getFieldType() != FieldType.COMPLEX) {
      // Regular (non-complex) field
      if (totalDocs > 0) {
        Object min = columnStatistics.getMinValue();
        Object max = columnStatistics.getMaxValue();
        // NOTE:
        // Min/max could be null for real-time aggregate metrics. We don't directly call addColumnMinMaxValueInfo() to
        // avoid setting MIN_MAX_VALUE_INVALID flag, which will prevent ColumnMinMaxValueGenerator from generating them
        // when loading the segment.
        if (min != null && max != null) {
          addColumnMinMaxValueInfo(properties, column, min, max, storedType);
        }
      }
    }

    // Partition function
    PartitionFunction partitionFunction = columnStatistics.getPartitionFunction();
    if (partitionFunction != null) {
      properties.setProperty(getKeyFor(column, PARTITION_FUNCTION), partitionFunction.getName());
      properties.setProperty(getKeyFor(column, NUM_PARTITIONS), partitionFunction.getNumPartitions());
      properties.setProperty(getKeyFor(column, PARTITION_VALUES), columnStatistics.getPartitions());
      Map<String, String> partitionFunctionConfig = partitionFunction.getFunctionConfig();
      if (partitionFunctionConfig != null) {
        for (Map.Entry<String, String> entry : partitionFunctionConfig.entrySet()) {
          properties.setProperty(getKeyFor(column, String.format("%s.%s", PARTITION_FUNCTION_CONFIG, entry.getKey())),
              entry.getValue());
        }
      }
    }
  }

  /// Records the transform function used to generate the given column in the segment metadata properties.
  public static void addTransformFunction(PropertiesConfiguration properties, String column,
      @Nullable String transformFunction) {
    addTransformFunction(properties, column, transformFunction, null);
  }

  /// Records the transform expression and its dependency-aware fingerprint.
  public static void addTransformFunction(PropertiesConfiguration properties, String column,
      @Nullable String transformFunction, @Nullable String transformFingerprint) {
    String encodedKey = getKeyFor(column, TRANSFORM_FUNCTION_BASE64);
    String provenanceKey = getKeyFor(column, TRANSFORM_FUNCTION_PROVENANCE_VERSION);
    String fingerprintKey = getKeyFor(column, TRANSFORM_FUNCTION_FINGERPRINT);
    properties.clearProperty(encodedKey);
    properties.clearProperty(fingerprintKey);
    if (transformFunction != null) {
      properties.setProperty(encodedKey,
          Base64.getEncoder().encodeToString(transformFunction.getBytes(StandardCharsets.UTF_8)));
      if (transformFingerprint != null) {
        properties.setProperty(fingerprintKey, transformFingerprint);
      }
    }
    // Keep the marker even when the expression is absent. This distinguishes a known no-transform state from a
    // legacy segment whose generating expression is unknown and lets A -> none -> A trigger both regenerations.
    properties.setProperty(provenanceKey, transformFunction == null || transformFingerprint != null
        ? TransformProvenanceUtils.CURRENT_VERSION
        : DIRECT_TRANSFORM_PROVENANCE_VERSION);
  }

  @Nullable
  private String getTransformFunctionForColumn(String column) {
    return getTransformFunctionByColumn().get(column);
  }

  @Nullable
  private String getTransformFingerprintForColumn(String column) {
    if (_transformFingerprintByColumn == null) {
      _transformFingerprintByColumn = TransformProvenanceUtils.getTransformFingerprints(_config.getTableConfig(),
          _schema);
    }
    return _transformFingerprintByColumn.get(column);
  }

  /// Sets the directly generated transform outputs and the subset with dependency-closed provenance.
  public void setTransformProvenanceColumns(Set<String> columnsWithOnlyTransformedValues,
      Set<String> columnsWithDependencyClosedTransformValues) {
    _columnsWithOnlyTransformedValues = Set.copyOf(columnsWithOnlyTransformedValues);
    _columnsWithDependencyClosedTransformValues = Set.copyOf(columnsWithDependencyClosedTransformValues);
  }

  private Map<String, String> getTransformFunctionByColumn() {
    if (_transformFunctionByColumn == null) {
      TableConfig tableConfig = _config != null ? _config.getTableConfig() : null;
      _transformFunctionByColumn = IngestionConfigUtils.getTransformFunctionByColumn(tableConfig, _schema);
    }
    return _transformFunctionByColumn;
  }

  /// In order to persist complex field metadata, we need to recursively add child field specs
  /// So, each complex field spec will have a property for its child field names and each child field will have its
  /// own properties of the detailed field spec.
  /// E.g. a COMPLEX type `intMap` of Map<String, Integer> has 2 child fields:
  ///   - key in STRING type and value in INT type.
  ///   Then we will have the following properties to define a COMPLEX field:
  ///     column.intMap.childFieldNames = \[key, value\]
  ///     column.intMap$$key.columnType = DIMENSION
  ///     column.intMap$$key.dataType = STRING
  ///     column.intMap$$key.isSingleValued = true
  ///     column.intMap$$value.columnType = DIMENSION
  ///     column.intMap$$value.dataType = INT
  ///     column.intMap$$value.isSingleValued = true
  public static void addFieldSpec(PropertiesConfiguration properties, String column, FieldSpec fieldSpec) {
    String fieldName = fieldSpec.getName();
    if (!column.equals(fieldName)) {
      properties.setProperty(getKeyFor(column, COLUMN_NAME), String.valueOf(fieldName));
    }
    FieldType fieldType = fieldSpec.getFieldType();
    properties.setProperty(getKeyFor(column, COLUMN_TYPE), String.valueOf(fieldType));
    DataType dataType = fieldSpec.getDataType();
    properties.setProperty(getKeyFor(column, DATA_TYPE), String.valueOf(dataType));
    properties.setProperty(getKeyFor(column, IS_SINGLE_VALUED), String.valueOf(fieldSpec.isSingleValueField()));
    DataType storedType = dataType.getStoredType();
    String defaultNullValueStr = fieldSpec.getDefaultNullValueString();
    if (storedType == DataType.STRING) {
      // NOTE: Do not limit length of default null value because we need exact value to determine whether the default
      //       null value changes
      defaultNullValueStr = CommonsConfigurationUtils.replaceSpecialCharacterInPropertyValue(defaultNullValueStr);
    }
    if (defaultNullValueStr != null) {
      properties.setProperty(getKeyFor(column, DEFAULT_NULL_VALUE), defaultNullValueStr);
    }
    if (storedType == DataType.STRING || storedType == DataType.BYTES) {
      Integer nonDefaultMaxLength = fieldSpec.getNonDefaultMaxLength();
      if (nonDefaultMaxLength != null) {
        properties.setProperty(getKeyFor(column, SCHEMA_MAX_LENGTH), nonDefaultMaxLength);
      }
      MaxLengthExceedStrategy nonDefaultMaxLengthExceedStrategy = fieldSpec.getNonDefaultMaxLengthExceedStrategy();
      if (nonDefaultMaxLengthExceedStrategy != null) {
        properties.setProperty(getKeyFor(column, SCHEMA_MAX_LENGTH_EXCEED_STRATEGY), nonDefaultMaxLengthExceedStrategy);
      }
    }
    if (fieldType == FieldType.DATE_TIME) {
      // DATE_TIME field
      DateTimeFieldSpec dateTimeFieldSpec = (DateTimeFieldSpec) fieldSpec;
      properties.setProperty(getKeyFor(column, DATETIME_FORMAT), dateTimeFieldSpec.getFormat());
      properties.setProperty(getKeyFor(column, DATETIME_GRANULARITY), dateTimeFieldSpec.getGranularity());
    } else if (fieldType == FieldType.COMPLEX) {
      // COMPLEX field
      ComplexFieldSpec complexFieldSpec = (ComplexFieldSpec) fieldSpec;
      Map<String, FieldSpec> childFieldSpecs = complexFieldSpec.getChildFieldSpecs();
      properties.setProperty(getKeyFor(column, COMPLEX_CHILD_FIELD_NAMES), new ArrayList<>(childFieldSpecs.keySet()));
      for (Map.Entry<String, FieldSpec> entry : childFieldSpecs.entrySet()) {
        addFieldSpec(properties, ComplexFieldSpec.getFullChildName(column, entry.getKey()), entry.getValue());
      }
    }
  }

  /// Adds column min/max value information to the properties configuration.
  public static void addColumnMinMaxValueInfo(PropertiesConfiguration properties, String column,
      @Nullable Object minValue, @Nullable Object maxValue, DataType storedType) {
    String validMinValue = minValue != null ? getValidPropertyValue(minValue.toString(), storedType) : null;
    if (validMinValue != null) {
      properties.setProperty(getKeyFor(column, MIN_VALUE), validMinValue);
    }
    String validMaxValue = maxValue != null ? getValidPropertyValue(maxValue.toString(), storedType) : null;
    if (validMaxValue != null) {
      properties.setProperty(getKeyFor(column, MAX_VALUE), validMaxValue);
    }
    if (validMinValue == null && validMaxValue == null) {
      properties.setProperty(getKeyFor(column, MIN_MAX_VALUE_INVALID), true);
    }
  }

  /// Helper method to get the valid value for setting min/max. Returns `null` if the value is too long (longer
  /// than 512 characters), or is not supported in [PropertiesConfiguration], e.g. contains character with
  /// surrogate.
  @Nullable
  private static String getValidPropertyValue(String value, DataType storedType) {
    if (value.length() > METADATA_PROPERTY_LENGTH_LIMIT) {
      return null;
    }
    return storedType == DataType.STRING ? CommonsConfigurationUtils.replaceSpecialCharacterInPropertyValue(value)
        : value;
  }

  /// Removes column metadata information from the properties configuration.
  public static void removeColumnMetadataInfo(PropertiesConfiguration properties, String column) {
    properties.subset(COLUMN_PROPS_KEY_PREFIX + column).clear();
  }

  @Override
  public String getSegmentName() {
    return _segmentName;
  }

  public int getTotalDocs() {
    return _totalDocs;
  }

  @Override
  public void seal()
      throws Exception {
    _segmentName = generateSegmentName();
    try {
      // Write the index files to disk
      flushColIndexes();
    } finally {
      closeColIndexes();
    }
    LOGGER.info("Finished segment seal for: {}", _segmentName);

    // Compute data crc before segment format conversion applies since v3 puts all index files into a single one
    // Compute data crc only if no column has fwd index disabled
    boolean hasForwardIndexDisabledCols = hasAnyColumnWithForwardIndexDisabled();
    long dataCrc = Long.MIN_VALUE;
    if (!hasForwardIndexDisabledCols) {
      dataCrc = CrcUtils.computeDataCrc(_indexDir);
    }
    // Format conversion
    convertFormatIfNecessary(_indexDir);

    // Build indexes if there are documents. Empty segments have no values to index; index handlers (mirroring
    // [SegmentPreProcessor#process]'s `totalDocs == 0` short-circuit) assume at least one doc.
    if (_totalDocs > 0) {
      buildStarTreeV2IfNecessary(_indexDir);
      buildMultiColumnTextIndex(_indexDir);
      updatePostSegmentCreationIndexes(_indexDir);
    }

    // Persist creation metadata
    persistCreationMeta(_indexDir, dataCrc);

    LOGGER.info("Successfully created segment: {} in {}", _segmentName, _indexDir);
  }

  /// Generate segment name based on configuration and statistics.
  /// @return Generated segment name
  private String generateSegmentName() {
    ColumnStatistics timeStats = null;
    String timeColumn = _config.getTimeColumnName();
    if (timeColumn != null) {
      timeStats = _columnStatisticsMap.get(timeColumn);
    }

    if (timeStats != null) {
      if (_totalDocs > 0) {
        return _config.getSegmentNameGenerator()
            .generateSegmentName(_config.getSequenceId(), timeStats.getMinValue(), timeStats.getMaxValue());
      } else {
        // When totalDoc is 0, check whether 'failOnEmptySegment' option is true
        Preconditions.checkArgument(!_config.isFailOnEmptySegment(),
            "Failing the empty segment creation as the option 'failOnEmptySegment' is set to: "
                + _config.isFailOnEmptySegment());
        // Generate a unique name for a segment with no rows
        long now = System.currentTimeMillis();
        return _config.getSegmentNameGenerator().generateSegmentName(_config.getSequenceId(), now, now);
      }
    } else {
      return _config.getSegmentNameGenerator().generateSegmentName(_config.getSequenceId(), null, null);
    }
  }

  /// Writes the individual column index files to disk.
  private void flushColIndexes() throws Exception {
    for (ColumnIndexCreators colIndexes : _colIndexes.values()) {
      colIndexes.seal();
    }
    writeMetadata();
  }

  private void closeColIndexes() throws IOException {
    List<Closeable> creators = new ArrayList<>(_colIndexes.values());
    FileUtils.close(creators);
  }

  // Explanation of why we are using format converter:
  // There are 3 options to correctly generate segments to v3 format
  // 1. Generate v3 directly: This is efficient but v3 index writer needs to know buffer size upfront.
  // Inverted, star and raw indexes don't have the index size upfront. This is also the least flexible approach
  // if we add more indexes in the future.
  // 2. Hold data in-memory: One way to work around predeclaring sizes in (1) is to allocate "large" buffer (2GB?)
  // and hold the data in memory and write the buffer at the end. The memory requirement in this case increases linearly
  // with the number of columns. Variation of that is to mmap data to separate files...which is what we are doing here
  // 3. Another option is to generate dictionary and fwd indexes in v3 and generate inverted, star and raw indexes in
  // separate files. Then add those files to v3 index file. This leads to lot of hodgepodge code to
  // handle multiple segment formats.
  // Using converter is similar to option (2), plus it's battle-tested code. We will roll out with
  // this change to keep changes limited. Once we've migrated we can implement approach (1) with option to
  // copy for indexes for which we don't know sizes upfront.
  private void convertFormatIfNecessary(File segmentDirectory)
      throws Exception {
    SegmentVersion versionToGenerate = _config.getSegmentVersion();
    if (versionToGenerate.equals(SegmentVersion.v1)) {
      // v1 by default
      return;
    }
    SegmentFormatConverter converter =
        SegmentFormatConverterFactory.getConverter(SegmentVersion.v1, SegmentVersion.v3);
    converter.convert(segmentDirectory);
  }

  /// Build star-tree V2 index if configured.
  private void buildStarTreeV2IfNecessary(File indexDir)
      throws Exception {
    List<StarTreeIndexConfig> starTreeIndexConfigs = _config.getStarTreeIndexConfigs();
    boolean enableDefaultStarTree = _config.isEnableDefaultStarTree();
    if (CollectionUtils.isNotEmpty(starTreeIndexConfigs) || enableDefaultStarTree) {
      // SegmentGeneratorConfig carries the star-tree configs, build mode, and the TableConfig +
      // Schema needed to construct an IndexLoadingConfig so downstream readers (e.g. external-table
      // forward-index readers backed by remote storage) can resolve table-level configs during the
      // in-place segment load.
      MultipleTreesBuilder builder = new MultipleTreesBuilder(indexDir, _config);
      // We don't create the builder using the try-with-resources pattern because builder.close() performs
      // some clean-up steps to roll back the star-tree index to the previous state if it exists. If this goes wrong
      // the star-tree index can be in an inconsistent state. To prevent that, when builder.close() throws an
      // exception we want to propagate that up instead of ignoring it. This can get clunky when using
      // try-with-resources as in this scenario the close() exception will be added to the suppressed exception list
      // rather than thrown as the main exception, even though the original exception thrown on build() is ignored.
      try {
        builder.build();
      } catch (Exception e) {
        String tableNameWithType = _config.getTableConfig().getTableName();
        LOGGER.error("Failed to build star-tree index for table: {}, skipping", tableNameWithType, e);
        // Track metrics only if instance type is provided
        if (_instanceType != null) {
          if (_instanceType == InstanceType.MINION) {
            MinionMetrics.get().addMeteredTableValue(tableNameWithType, MinionMeter.STAR_TREE_INDEX_BUILD_FAILURES, 1);
          } else {
            ServerMetrics.get().addMeteredTableValue(tableNameWithType, ServerMeter.STAR_TREE_INDEX_BUILD_FAILURES, 1);
          }
        }
      } finally {
        builder.close();
      }
    }
  }

  /// Build multi-column text index if configured.
  private void buildMultiColumnTextIndex(File segmentOutputDir)
      throws Exception {
    if (_config.getMultiColumnTextIndexConfig() != null) {
      TableConfig tableConfig = _config.getTableConfig();
      Schema schema = _config.getSchema();
      SegmentDirectoryLoaderContext segmentLoaderContext = new SegmentDirectoryLoaderContext.Builder()
          .setTableConfig(tableConfig)
          .setSchema(schema)
          .setSegmentName(_segmentName)
          .build();

      IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(null, tableConfig, schema);

      try (SegmentDirectory segmentDirectory = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader()
          .load(segmentOutputDir.toURI(), segmentLoaderContext);
          SegmentDirectory.Writer segmentWriter = segmentDirectory.createWriter()) {
        MultiColumnTextIndexHandler handler = new MultiColumnTextIndexHandler(segmentDirectory, indexLoadingConfig,
            _config.getMultiColumnTextIndexConfig());
        handler.updateIndices(segmentWriter);
        handler.postUpdateIndicesCleanup(segmentWriter);
      }
    }
  }

  /// Update indexes that are created post-segment creation.
  private void updatePostSegmentCreationIndexes(File indexDir)
      throws Exception {
    Set<IndexType> postSegCreationIndexes = IndexService.getInstance().getAllIndexes().stream()
        .filter(indexType -> indexType.getIndexBuildLifecycle() == IndexType.BuildLifecycle.POST_SEGMENT_CREATION)
        .collect(Collectors.toSet());

    if (!postSegCreationIndexes.isEmpty()) {
      // Build other indexes
      TableConfig tableConfig = _config.getTableConfig();
      Schema schema = _config.getSchema();
      SegmentDirectoryLoaderContext segmentLoaderContext = new SegmentDirectoryLoaderContext.Builder()
          .setTableConfig(tableConfig)
          .setSchema(schema)
          .setSegmentName(_segmentName)
          .build();

      IndexLoadingConfig indexLoadingConfig = new IndexLoadingConfig(null, tableConfig, schema);

      try (SegmentDirectory segmentDirectory = SegmentDirectoryLoaderRegistry.getDefaultSegmentDirectoryLoader()
          .load(indexDir.toURI(), segmentLoaderContext);
          SegmentDirectory.Writer segmentWriter = segmentDirectory.createWriter()) {
        for (IndexType indexType : postSegCreationIndexes) {
          IndexHandler handler =
              indexType.createIndexHandler(segmentDirectory, indexLoadingConfig.getFieldIndexConfigByColName(), schema,
                  tableConfig);
          handler.updateIndices(segmentWriter);
        }
      }
    }
  }

  private boolean hasAnyColumnWithForwardIndexDisabled() {
    Map<String, FieldIndexConfigs> indexConfigsMap = _config.getIndexConfigsByColName();
    for (Map.Entry<String, FieldIndexConfigs> entry : indexConfigsMap.entrySet()) {
      String columnName = entry.getKey();
      FieldIndexConfigs fieldIndexConfigs = entry.getValue();
      // Ignore virtual columns
      if (_schema.getFieldSpecFor(columnName).isVirtualColumn()) {
        continue;
      }

      boolean isFwdIndexEnabled = indexConfigsMap
          .get(columnName)
          .getConfig(StandardIndexes.forward())
          .isEnabled();

      if (!isFwdIndexEnabled) {
        return true;
      }
    }
    return false;
  }

  /// Compute CRC and creation time, and persist to segment metadata file.
  ///
  /// @param indexDir Segment index directory
  /// @throws IOException If writing metadata fails
  private void persistCreationMeta(File indexDir, long dataCrc)
      throws IOException {
    long crc = CrcUtils.computeCrc(indexDir);
    long creationTime;
    String creationTimeInConfig = _config.getCreationTime();
    if (creationTimeInConfig != null) {
      try {
        creationTime = Long.parseLong(creationTimeInConfig);
      } catch (Exception e) {
        LOGGER.error("Caught exception while parsing creation time in config, use current time as creation time");
        creationTime = System.currentTimeMillis();
      }
    } else {
      creationTime = System.currentTimeMillis();
    }
    File segmentDir = SegmentDirectoryPaths.findSegmentDirectory(indexDir);
    File creationMetaFile = new File(segmentDir, V1Constants.SEGMENT_CREATION_META);
    try (DataOutputStream output = new DataOutputStream(new FileOutputStream(creationMetaFile))) {
      output.writeLong(crc);
      output.writeLong(creationTime);
      // might be negative if the data CRC could not be computed for the segment. eg. in case a column has fwd index
      // disabled
      if (dataCrc >= 0) {
        output.writeLong(dataCrc);
      }
    }
  }

  @Override
  public void close()
      throws IOException {
    closeColIndexes();
  }
}
