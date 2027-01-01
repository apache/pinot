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
package org.apache.pinot.segment.local.utils;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Iterables;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.assignment.InstanceAssignmentConfigUtils;
import org.apache.pinot.common.assignment.InstancePartitionsUtils;
import org.apache.pinot.common.evaluator.FunctionEvaluatorFactory;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.tier.TierFactory;
import org.apache.pinot.common.utils.PauselessConsumptionUtils;
import org.apache.pinot.common.utils.config.TagNameUtils;
import org.apache.pinot.segment.local.aggregator.ValueAggregator;
import org.apache.pinot.segment.local.aggregator.ValueAggregatorFactory;
import org.apache.pinot.segment.local.recordtransformer.SchemaConformingTransformer;
import org.apache.pinot.segment.local.recordtransformer.enricher.function.CustomFunctionEnricherFactory;
import org.apache.pinot.segment.local.segment.index.forward.ForwardIndexType;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.startree.StarTreeBuilderUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.index.DictionaryIndexConfig;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.FieldIndexConfigsUtil;
import org.apache.pinot.segment.spi.index.ForwardIndexConfig;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.multicolumntext.MultiColumnTextMetadata;
import org.apache.pinot.segment.spi.index.startree.AggregationFunctionColumnPair;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.config.ConfigUtils;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.QuotaConfig;
import org.apache.pinot.spi.config.table.ReplicaGroupStrategyConfig;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.StarTreeAggregationConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TagOverrideConfig;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.config.table.TierConfig;
import org.apache.pinot.spi.config.table.TimestampConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceAssignmentConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.table.assignment.InstanceReplicaGroupPartitionConfig;
import org.apache.pinot.spi.config.table.assignment.SegmentAssignmentConfig;
import org.apache.pinot.spi.config.table.ingestion.AggregationConfig;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig;
import org.apache.pinot.spi.config.table.ingestion.EnrichmentConfig;
import org.apache.pinot.spi.config.table.ingestion.FilterConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.ParallelSegmentConsumptionPolicy;
import org.apache.pinot.spi.config.table.ingestion.SchemaConformingTransformerConfig;
import org.apache.pinot.spi.config.table.ingestion.SourceFieldConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.OpenStructNaming;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.function.FunctionEvaluator;
import org.apache.pinot.spi.ingestion.batch.BatchConfig;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricherRegistry;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricherValidationConfig;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask;
import org.apache.pinot.spi.utils.CommonConstants.Segment.AssignmentStrategy;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.DataSizeUtils;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.PinotMd5Mode;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.TimestampIndexUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.segment.spi.AggregationFunctionType.DISTINCTCOUNTHLL;
import static org.apache.pinot.segment.spi.AggregationFunctionType.DISTINCTCOUNTHLLPLUS;
import static org.apache.pinot.segment.spi.AggregationFunctionType.SUMPRECISION;


/// Utils related to table config operations
public final class TableConfigUtils {
  private TableConfigUtils() {
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(TableConfigUtils.class);

  // supported TableTaskTypes, must be identical to the one return in the impl of {@link PinotTaskGenerator}.
  private static final String UPSERT_COMPACTION_TASK_TYPE = "UpsertCompactionTask";
  private static final String UPSERT_COMPACT_MERGE_TASK_TYPE = "UpsertCompactMergeTask";

  // this is duplicate with KinesisConfig.STREAM_TYPE, while instead of use KinesisConfig.STREAM_TYPE directly, we
  // hardcode the value here to avoid pulling the entire pinot-kinesis module as dependency.
  private static final String KINESIS_STREAM_TYPE = "kinesis";
  private static final String CONSUMING_SEGMENT_TIER = "consuming";

  private static final Set<String> UPSERT_DEDUP_ALLOWED_ROUTING_STRATEGIES = Set.of(
      RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE,
      RoutingConfig.MULTI_STAGE_REPLICA_GROUP_SELECTOR_TYPE
  );

  private static volatile boolean _disableGroovy;

  private static boolean _enforcePoolBasedAssignment;

  public static void setDisableGroovy(boolean disableGroovy) {
    _disableGroovy = disableGroovy;
  }

  public static void setEnforcePoolBasedAssignment(boolean enforcePoolBasedAssignment) {
    _enforcePoolBasedAssignment = enforcePoolBasedAssignment;
  }

  /// @see TableConfigUtils#validate(TableConfig, Schema, EnumSet)
  public static void validate(TableConfig tableConfig, Schema schema) {
    validate(tableConfig, schema, null);
  }

  /// Performs table config validations. Includes validations for the following:
  /// 1. Validation config
  /// 2. IngestionConfig
  /// 3. TierConfigs
  /// 4. Indexing config
  /// 5. Field Config List
  /// 6. Instance pool and replica group, if enabled
  ///
  /// The validation types in `skipTypes` are skipped, or none when it is `null`, see [ValidationType]. While ingestion
  /// Groovy is disabled, a Groovy expression is rejected whatever is skipped. Templates are not resolved, see
  /// [#validateUnresolved].
  ///
  /// TODO: Add more validations for each section (e.g. validate conditions are met for aggregateMetrics)
  public static void validate(TableConfig tableConfig, Schema schema, @Nullable EnumSet<ValidationType> skipTypes) {
    validate(tableConfig, schema, skipTypes, null);
  }

  public static void validate(TableConfig tableConfig, Schema schema, @Nullable EnumSet<ValidationType> skipTypes,
      @Nullable TableConfig existingTableConfig) {
    validate(tableConfig, schema, skipTypes, existingTableConfig, List::of);
  }

  /// Same as [#validate], for a config that is about to be stored with its `${name:default}` templates. Also rejects a
  /// Groovy expression that is the value or the default of a template. Don't pass a config that was resolved when it
  /// was read, because an escaped `$${name}` then reads as `${name}`.
  public static void validateUnresolved(TableConfig tableConfig, Schema schema,
      @Nullable EnumSet<ValidationType> skipTypes, @Nullable TableConfig existingTableConfig) {
    validateUnresolved(tableConfig, schema, skipTypes, existingTableConfig, false);
  }

  /// Validates an unresolved config and optionally migrates legacy field settings. Enable migration only after
  /// every reader supports the canonical index configs.
  public static void validateUnresolved(TableConfig tableConfig, Schema schema,
      @Nullable EnumSet<ValidationType> skipTypes, @Nullable TableConfig existingTableConfig,
      boolean migrateLegacyFields) {
    Function<String, List<String>> templateResolver = ConfigUtils.newTemplateResolver();
    validate(tableConfig, schema, skipTypes, existingTableConfig, templateResolver);
    if (!migrateLegacyFields || ValidationType.ALL.isSkipped(skipTypes)) {
      return;
    }
    TableConfig migrated = new TableConfig(tableConfig);
    if (migrateLegacyFieldConfigs(migrated, schema)) {
      // Publish the new field list only after the converted config passes the same validations.
      validate(migrated, schema, skipTypes, existingTableConfig, templateResolver);
      tableConfig.setFieldConfigList(migrated.getFieldConfigList());
    }
  }

  private static void validate(TableConfig tableConfig, Schema schema, @Nullable EnumSet<ValidationType> skipTypes,
      @Nullable TableConfig existingTableConfig, Function<String, List<String>> templateResolver) {
    Preconditions.checkArgument(schema != null, "Schema should not be null for table: %s", tableConfig.getTableName());
    validateEffectiveTableConfig(tableConfig, schema, skipTypes, existingTableConfig, templateResolver);
    if (ValidationType.ALL.isSkipped(skipTypes) || !hasConsumingSegmentTierOverwriteForRealtimeTable(tableConfig)) {
      return;
    }
    try {
      TableConfig consumingTableConfig = overwriteTableConfigForConsumingSegmentTier(tableConfig);
      validateEffectiveTableConfig(consumingTableConfig, schema, skipTypes, existingTableConfig, templateResolver);
    } catch (RuntimeException e) {
      throw new IllegalStateException(
          "tierOverwrites.consuming produces an invalid table config: " + e.getMessage(), e);
    }
  }

  private static void rejectDisabledGroovy(TableConfig tableConfig,
      Function<String, List<String>> templateResolver) {
    if (!_disableGroovy) {
      return;
    }
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig != null) {
      FilterConfig filterConfig = ingestionConfig.getFilterConfig();
      if (filterConfig != null && isGroovy(filterConfig.getFilterFunction(), templateResolver)) {
        throw new IllegalStateException(
            "Groovy filter functions are disabled for table config. Found '" + filterConfig.getFilterFunction() + "'");
      }
      rejectGroovyTransforms(ingestionConfig.getTransformConfigs(), "transformConfigs", templateResolver,
          "Groovy transform functions are disabled for table config. Found '%s' for column '%s'");
      List<EnrichmentConfig> enrichmentConfigs = ingestionConfig.getEnrichmentConfigs();
      if (enrichmentConfigs != null) {
        for (EnrichmentConfig enrichmentConfig : enrichmentConfigs) {
          Preconditions.checkArgument(enrichmentConfig != null, "enrichmentConfigs must not contain a null entry");
          String enricherType = enrichmentConfig.getEnricherType();
          if (enricherType != null
              && templateResolver.apply(enricherType).contains(CustomFunctionEnricherFactory.TYPE)) {
            CustomFunctionEnricherFactory.rejectGroovy(enrichmentConfig.getProperties(), templateResolver);
          }
        }
      }
    }
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    if (upsertConfig != null) {
      rejectGroovyTransforms(upsertConfig.getPostPartialUpsertTransformConfigs(), "postPartialUpsertTransformConfigs",
          templateResolver,
          "Groovy transform functions are disabled. Found '%s' for column '%s' in postPartialUpsertTransformConfigs");
    }
  }

  private static void rejectGroovyTransforms(@Nullable List<TransformConfig> transformConfigs, String listName,
      Function<String, List<String>> templateResolver, String errorFormat) {
    if (transformConfigs == null) {
      return;
    }
    for (TransformConfig transformConfig : transformConfigs) {
      Preconditions.checkArgument(transformConfig != null, "%s must not contain a null entry", listName);
      Preconditions.checkState(!isGroovy(transformConfig.getTransformFunction(), templateResolver), errorFormat,
          transformConfig.getTransformFunction(), transformConfig.getColumnName());
    }
  }

  private static boolean isGroovy(@Nullable String expression, Function<String, List<String>> templateResolver) {
    return expression != null && templateResolver.apply(expression).stream()
        .anyMatch(FunctionEvaluatorFactory::isGroovyExpression);
  }

  // Legacy access is intentional while converting persisted configs to their canonical representation.
  @SuppressWarnings("removal")
  private static boolean migrateLegacyFieldConfigs(TableConfig tableConfig, Schema schema) {
    List<FieldConfig> fields = tableConfig.getFieldConfigList();
    if (CollectionUtils.isEmpty(fields)) {
      return false;
    }
    JsonNode indexingTiers = tableConfig.getIndexingConfig().getTierOverwrites();
    boolean hasTierOverwrites = indexingTiers != null && !indexingTiers.isEmpty();
    for (FieldConfig field : fields) {
      hasTierOverwrites |= !field.getTierOverwrites().isEmpty();
    }
    if (hasTierOverwrites) {
      // Rewriting the base can shadow inherited scalar overrides. Keep those configs editable and unchanged.
      LOGGER.warn("Retaining legacy field settings for table: {} because it has tier overrides",
          tableConfig.getTableName());
      return false;
    }
    Map<FieldConfig.IndexType, IndexType<?, ?, ?>> propertyIndexes = Map.of(
        FieldConfig.IndexType.TEXT, StandardIndexes.text(), FieldConfig.IndexType.H3, StandardIndexes.h3(),
        FieldConfig.IndexType.VECTOR, StandardIndexes.vector());
    Map<String, FieldIndexConfigs> configs = FieldIndexConfigsUtil.createIndexConfigsByColName(tableConfig, schema);
    List<FieldConfig> migrated = new ArrayList<>(fields.size());
    for (FieldConfig field : fields) {
      FieldIndexConfigs columnConfigs = configs.get(field.getName());
      Map<String, String> properties = field.getProperties() == null
          ? new HashMap<>() : new HashMap<>(field.getProperties());
      boolean legacyForward = field.hasFieldLevelEncodingType() || field.hasFieldLevelCompressionCodec()
          || properties.containsKey(FieldConfig.FORWARD_INDEX_DISABLED)
          || properties.containsKey(FieldConfig.RAW_INDEX_WRITER_VERSION)
          || properties.containsKey(FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY);
      boolean legacyPropertyIndex = false;
      for (FieldConfig.IndexType index : field.getIndexTypes()) {
        legacyPropertyIndex |= propertyIndexes.containsKey(index);
      }
      // Keep templates in their original representation so ConfigUtils can resolve them when the config is read.
      // The legacy disabled path also ignores other forward settings, including invalid latent values.
      if (Boolean.parseBoolean(properties.get(FieldConfig.FORWARD_INDEX_DISABLED))
          || properties.values().stream().anyMatch(TableConfigUtils::isTemplateLike)
          || hasTemplateLikeLegacyTextValue(field, columnConfigs)
          || (!legacyForward && !legacyPropertyIndex)) {
        migrated.add(field);
        continue;
      }
      ObjectNode indexes = field.getIndexes().isObject()
          ? (ObjectNode) field.getIndexes().deepCopy() : JsonUtils.newObjectNode();
      if (legacyForward) {
        JsonNode originalForward = indexes.get("forward");
        ObjectNode forward = originalForward != null && originalForward.isObject()
            ? (ObjectNode) originalForward : JsonUtils.newObjectNode();
        // Keep unknown JSON and copy explicit settings only, without pinning service-specific defaults.
        boolean explicitEncoding = forward.hasNonNull(ForwardIndexType.ENCODING_TYPE_CONFIG_KEY);
        FieldConfig.EncodingType encoding = ForwardIndexType.getForwardEncodingType(field);
        IndexingConfig indexing = tableConfig.getIndexingConfig();
        if (!explicitEncoding && ((indexing.getNoDictionaryColumns() != null
            && indexing.getNoDictionaryColumns().contains(field.getName()))
            || (indexing.getNoDictionaryConfig() != null
            && indexing.getNoDictionaryConfig().containsKey(field.getName())))) {
          encoding = FieldConfig.EncodingType.RAW;
        }
        forward.put(ForwardIndexType.ENCODING_TYPE_CONFIG_KEY, encoding.name());
        if (field.hasFieldLevelCompressionCodec()) {
          forward.put("compressionCodec", field.getCompressionCodec().name());
        }
        String disabled = properties.remove(FieldConfig.FORWARD_INDEX_DISABLED);
        if (disabled != null && originalForward == null) {
          forward.put("disabled", false);
        }
        // These properties were ignored by the deserializer when a modern forward block was already present.
        // Retain them in that case because sorted-column segment creation can still consume them.
        if (originalForward == null) {
          String writer = properties.remove(FieldConfig.RAW_INDEX_WRITER_VERSION);
          if (writer != null) {
            forward.put("rawIndexWriterVersion", Integer.parseInt(writer));
          }
          String derive = properties.remove(FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY);
          if (derive != null) {
            forward.put("deriveNumDocsPerChunk", Boolean.parseBoolean(derive));
          }
        }
        indexes.set("forward", forward);
      }
      List<FieldConfig.IndexType> indexTypes = new ArrayList<>(field.getIndexTypes());
      for (Map.Entry<FieldConfig.IndexType, IndexType<?, ?, ?>> entry : propertyIndexes.entrySet()) {
        if (indexTypes.contains(entry.getKey())) {
          IndexType<?, ?, ?> index = entry.getValue();
          indexes.set(index.getPrettyName(), columnConfigs.getConfig(index).toJsonNode());
        }
      }
      indexTypes.removeAll(propertyIndexes.keySet());
      // Unknown/plugin and non-index properties have no general replacement and must remain available.
      migrated.add(new FieldConfig.Builder(field).withIndexes(indexes).withIndexTypes(indexTypes)
          .withEncodingType(null).withCompressionCodec(null)
          .withProperties(properties.isEmpty() ? null : properties).build());
    }
    if (migrated.equals(fields)) {
      return false;
    }
    tableConfig.setFieldConfigList(migrated);
    return true;
  }

  private static boolean isTemplateLike(@Nullable String value) {
    return value != null && value.endsWith("}") && (value.startsWith("${") || value.startsWith("$${"));
  }

  private static boolean hasTemplateLikeLegacyTextValue(FieldConfig field, FieldIndexConfigs columnConfigs) {
    if (!field.getIndexTypes().contains(FieldConfig.IndexType.TEXT)) {
      return false;
    }
    // Splitting legacy text options can expose literals that would be resolved as templates in JSON arrays.
    TextIndexConfig text = columnConfigs.getConfig(StandardIndexes.text());
    return Stream.of(text.getStopWordsInclude(), text.getStopWordsExclude(), text.getLuceneAnalyzerClassArgs(),
        text.getLuceneAnalyzerClassArgTypes()).flatMap(List::stream).anyMatch(TableConfigUtils::isTemplateLike);
  }

  private static void validateEffectiveTableConfig(TableConfig tableConfig, Schema schema,
      @Nullable EnumSet<ValidationType> skipTypes, @Nullable TableConfig existingTableConfig,
      Function<String, List<String>> templateResolver) {
    // Sanitize the table config before validation
    sanitize(tableConfig);

    rejectDisabledGroovy(tableConfig, templateResolver);

    if (ValidationType.ALL.isSkipped(skipTypes)) {
      return;
    }

    // Schema-level transforms are active only when the table config does not override the same destination. A
    // non-immutable transform is grandfathered only when it was already active for this table; removing an existing
    // override must not silently activate it.
    Set<String> overriddenColumns = getTransformColumns(tableConfig);
    Set<String> existingOverriddenColumns = getTransformColumns(existingTableConfig);
    Schema existingSchema = existingTableConfig != null ? schema : null;
    SchemaUtils.validateIngestionTransformVolatility(schema, existingSchema, overriddenColumns,
        existingOverriddenColumns);

    validateValidationConfig(tableConfig, schema);
    validateSegmentAssignmentConfigs(tableConfig);
    validatePartitionColumnConsistency(tableConfig);
    validateIngestionConfig(tableConfig, schema, existingTableConfig);
    if (tableConfig.getTableType() == TableType.REALTIME) {
      validateStreamConfigMaps(tableConfig);
    }
    validateTierConfigList(tableConfig.getTierConfigsList());
    validateIndexingConfigAndFieldConfigList(tableConfig, schema);
    validateInstancePartitionsTypeMapConfig(tableConfig);
    validatePartitionedReplicaGroupInstance(tableConfig);
    validateInstanceAssignmentConfigs(tableConfig);
    validateStrictReplicaGroupRouting(tableConfig);

    boolean upsertEnabled = tableConfig.isUpsertEnabled();
    boolean dedupEnabled = tableConfig.isDedupEnabled();
    Preconditions.checkState(!(upsertEnabled && dedupEnabled),
        "A table can have either Upsert or Dedup enabled, but not both");
    if (upsertEnabled && !ValidationType.UPSERT.isSkipped(skipTypes)) {
      validateUpsertConfig(tableConfig, schema, existingTableConfig);
    }
    if (dedupEnabled && !ValidationType.DEDUP.isSkipped(skipTypes)) {
      validateDedupConfig(tableConfig, schema);
    }

    validateTaskConfig(tableConfig);
    validateMaterializedViewInvariants(tableConfig);

    if (_enforcePoolBasedAssignment) {
      validateInstancePoolsAndReplicaGroups(tableConfig);
    }
  }

  /// Validates the table config is using instance pool and replica group configuration.
  /// @param tableConfig Table config to validate
  /// @return true if the table config is using instance pool and replica group configuration, false otherwise
  static boolean isTableUsingInstancePoolAndReplicaGroup(TableConfig tableConfig) {
    boolean status = true;
    Map<String, InstanceAssignmentConfig> instanceAssignmentConfigMap = tableConfig.getInstanceAssignmentConfigMap();
    if (instanceAssignmentConfigMap != null) {
      for (InstanceAssignmentConfig instanceAssignmentConfig : instanceAssignmentConfigMap.values()) {
        if (instanceAssignmentConfig != null) {
          status &= (instanceAssignmentConfig.getTagPoolConfig().isPoolBased()
              && instanceAssignmentConfig.getReplicaGroupPartitionConfig().isReplicaGroupBased());
        } else {
          status = false;
        }
      }
    } else {
      status = false;
    }

    return status;
  }

  public static void validateInstancePoolsAndReplicaGroups(TableConfig tableConfig) {
    // Instance pools / replica groups aren't relevant for dimension tables
    if (tableConfig.isDimTable()) {
      return;
    }
    // If the table is set up to point to a pre-existing instance partitions (like that of a reference table to support
    // colocated joins), we don't need to validate instance pools and replica groups since that check should be done on
    // the reference source.
    if (tableConfig.getInstancePartitionsMap() != null) {
      return;
    }
    Preconditions.checkState(isTableUsingInstancePoolAndReplicaGroup(tableConfig),
        "Instance pool and replica group configurations must be enabled");
  }

  /// Parses the comma separated validation types to skip, ignoring case and surrounding whitespace. Returns `null` when
  /// there is nothing to skip, that is when the input is `null` or blank.
  @Nullable
  public static EnumSet<ValidationType> parseTypesToSkipString(@Nullable String typesToSkipStr) {
    if (StringUtils.isBlank(typesToSkipStr)) {
      return null;
    }
    EnumSet<ValidationType> typesToSkip = EnumSet.noneOf(ValidationType.class);
    for (String type : StringUtils.split(typesToSkipStr, ',')) {
      typesToSkip.add(ValidationType.valueOf(type.trim().toUpperCase(Locale.ROOT)));
    }
    return typesToSkip;
  }

  /// Validates the table name with the following rules:
  ///
  /// - Table name can have at most one dot in it.
  /// - Table name does not have whitespace.
  public static void validateTableName(TableConfig tableConfig) {
    String tableName = tableConfig.getTableName();
    int dotCount = StringUtils.countMatches(tableName, '.');
    if (dotCount > 1) {
      throw new IllegalStateException("Table name: '" + tableName + "' containing more than one '.' is not allowed");
    }
    if (StringUtils.containsWhitespace(tableName)) {
      throw new IllegalStateException("Table name: '" + tableName + "' containing space is not allowed");
    }
  }

  /// Validates retention config. Checks for following things:
  /// - Valid segmentPushType
  /// - Valid retentionTimeUnit
  /// - Positive retentionSize in bytes, when configured
  private static void validateRetentionConfig(TableConfig tableConfig) {
    SegmentsValidationAndRetentionConfig segmentsConfig = tableConfig.getValidationConfig();
    String tableName = tableConfig.getTableName();

    if (segmentsConfig == null) {
      throw new IllegalStateException(
          String.format("Table: %s, \"segmentsConfig\" field is missing in table config", tableName));
    }

    String segmentPushType = IngestionConfigUtils.getBatchSegmentIngestionType(tableConfig);
    // segmentPushType is not needed for Realtime table
    if (tableConfig.getTableType() == TableType.OFFLINE && segmentPushType != null && !segmentPushType.isEmpty()) {
      if (!segmentPushType.equalsIgnoreCase("REFRESH") && !segmentPushType.equalsIgnoreCase("APPEND")) {
        throw new IllegalStateException(String.format("Table: %s, invalid push type: %s", tableName, segmentPushType));
      }
    }

    // Retention may not be specified. Ignore validation in that case.
    String retentionTimeUnitString = segmentsConfig.getRetentionTimeUnit();
    if (retentionTimeUnitString != null && !retentionTimeUnitString.isEmpty()) {
      try {
        TimeUnit.valueOf(retentionTimeUnitString.toUpperCase());
      } catch (Exception e) {
        throw new IllegalStateException(
            String.format("Table: %s, invalid retention time unit: %s", tableName, retentionTimeUnitString));
      }
    }

    String retentionSize = segmentsConfig.getRetentionSize();
    if (retentionSize != null) {
      try {
        Preconditions.checkArgument(DataSizeUtils.toBytes(retentionSize) > 0, "Retention size must be positive");
      } catch (IllegalArgumentException e) {
        throw new IllegalStateException(
            String.format("Table: %s, invalid retention size: %s; must be a positive size in bytes", tableName,
                retentionSize), e);
      }
    }

    // Untracked segments retention may not be specified. Ignore validation in that case.
    String untrackedSegmentsRetentionTimeUnitString = segmentsConfig.getUntrackedSegmentsRetentionTimeUnit();
    String untrackedSegmentsRetentionTimeValueString = segmentsConfig.getUntrackedSegmentsRetentionTimeValue();

    boolean hasUntrackedTimeUnit =
        untrackedSegmentsRetentionTimeUnitString != null && !untrackedSegmentsRetentionTimeUnitString.isEmpty();
    boolean hasUntrackedTimeValue =
        untrackedSegmentsRetentionTimeValueString != null && !untrackedSegmentsRetentionTimeValueString.isEmpty();

    if (hasUntrackedTimeUnit && !hasUntrackedTimeValue) {
      throw new IllegalStateException(String.format(
          "Table: %s, untracked retention time value must be specified when untracked retention time unit is provided",
          tableName));
    }
    if (hasUntrackedTimeValue && !hasUntrackedTimeUnit) {
      throw new IllegalStateException(String.format(
          "Table: %s, untracked retention time unit must be specified when untracked retention time value is provided",
          tableName));
    }

    if (hasUntrackedTimeUnit) {
      try {
        TimeUnit.valueOf(untrackedSegmentsRetentionTimeUnitString.toUpperCase());
      } catch (Exception e) {
        throw new IllegalStateException(String.format("Table: %s, invalid untracked retention time unit: %s", tableName,
            untrackedSegmentsRetentionTimeUnitString));
      }

      try {
        long timeValue = Long.parseLong(untrackedSegmentsRetentionTimeValueString);
        if (timeValue <= 0) {
          throw new IllegalStateException(
              String.format("Table: %s, untracked retention time value must be positive: %s", tableName,
                  untrackedSegmentsRetentionTimeValueString));
        }
      } catch (Exception e) {
        throw new IllegalStateException(
            String.format("Table: %s, invalid untracked retention time value: %s", tableName,
                untrackedSegmentsRetentionTimeValueString));
      }
    }
  }

  /// Validates the following in the validationConfig of the table
  /// 1. For REALTIME table
  /// - checks for non-null timeColumnName
  /// - checks for valid field spec for timeColumnName in schema
  /// - Validates retention config
  ///
  /// 2. For OFFLINE table
  /// - checks for valid field spec for timeColumnName in schema, if timeColumnName and schema are non-null
  /// - for Dimension tables checks the primary key requirement and incompatible segment assignment strategies
  ///
  /// 3. Checks peerDownloadSchema
  /// 4. Checks time column existence if null handling for time column is enabled
  private static void validateValidationConfig(TableConfig tableConfig, Schema schema) {
    SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
    String timeColumnName = validationConfig.getTimeColumnName();
    if (tableConfig.getTableType() == TableType.REALTIME) {
      // For REALTIME table, must have a non-null timeColumnName
      Preconditions.checkState(timeColumnName != null, "'timeColumnName' cannot be null in REALTIME table config");
    }
    // timeColumnName can be null in OFFLINE table
    if (timeColumnName != null) {
      Preconditions.checkState(schema.getSpecForTimeColumn(timeColumnName) != null,
          "Cannot find valid fieldSpec for timeColumn: %s from the table config: %s, in the schema: %s", timeColumnName,
          tableConfig.getTableName(), schema.getSchemaName());
    }
    if (tableConfig.isDimTable()) {
      Preconditions.checkState(tableConfig.getTableType() == TableType.OFFLINE,
          "Dimension table must be of OFFLINE table type.");
      Preconditions.checkState(CollectionUtils.isNotEmpty(schema.getPrimaryKeyColumns()),
          "Dimension table must have primary key[s]");
    }

    String peerSegmentDownloadScheme = validationConfig.getPeerSegmentDownloadScheme();
    if (peerSegmentDownloadScheme != null) {
      if (!isValidPeerDownloadScheme(peerSegmentDownloadScheme)) {
        throw new IllegalStateException("Invalid value '" + peerSegmentDownloadScheme
            + "' for peerSegmentDownloadScheme. Must be one of http or https");
      }

      if (tableConfig.getReplication() < 2) {
        throw new IllegalStateException("peerSegmentDownloadScheme can't be used when replication is < 2");
      }
    }

    validateRetentionConfig(tableConfig);
  }

  /// Validates the segment assignment configs: the strategy must be a known one (`allservers` for a dimension table),
  /// and the partition column, which only applies to partition based strategies, must be a column of the segment
  /// partition config.
  @VisibleForTesting
  static void validateSegmentAssignmentConfigs(TableConfig tableConfig) {
    Map<String, SegmentAssignmentConfig> segmentAssignmentConfigMap = tableConfig.getSegmentAssignmentConfigMap();
    if (MapUtils.isEmpty(segmentAssignmentConfigMap)) {
      return;
    }
    String tableName = tableConfig.getTableName();
    boolean isDimTable = tableConfig.isDimTable();
    for (Map.Entry<String, SegmentAssignmentConfig> entry : segmentAssignmentConfigMap.entrySet()) {
      String key = entry.getKey();
      SegmentAssignmentConfig segmentAssignmentConfig = entry.getValue();
      String assignmentStrategy = segmentAssignmentConfig.getAssignmentStrategy();
      boolean partitionBased = !isDimTable;
      if (assignmentStrategy != null) {
        assignmentStrategy = assignmentStrategy.toLowerCase(Locale.ROOT);
        if (isDimTable) {
          Preconditions.checkState(assignmentStrategy.equals(AssignmentStrategy.DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY),
              "Dimension table: %s can only use '%s' segment assignment strategy, found: %s", tableName,
              AssignmentStrategy.DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY, assignmentStrategy);
        } else {
          Preconditions.checkState(AssignmentStrategy.CONFIGURABLE_STRATEGIES.contains(assignmentStrategy),
              "Invalid segment assignment strategy: %s for: %s of table: %s", assignmentStrategy, key, tableName);
        }
        partitionBased = AssignmentStrategy.PARTITION_BASED_STRATEGIES.contains(assignmentStrategy);
      }
      String partitionColumn = segmentAssignmentConfig.getPartitionColumn();
      if (StringUtils.isNotEmpty(partitionColumn)) {
        Preconditions.checkState(partitionBased,
            "Partition column: %s does not apply to the segment assignment strategy for: %s of table: %s",
            partitionColumn, key, tableName);
        validatePartitionColumnInSegmentPartitionConfig(tableConfig, partitionColumn);
      }
    }
  }

  /// Validates that every place that configures the partition column for segment assignment names the same column:
  /// the segment assignment configs, and the deprecated instance assignment configs and `replicaGroupStrategyConfig`
  /// that existing tables may still carry. The column is resolved table-wide, so a disagreement would be settled by
  /// precedence and map iteration order.
  @VisibleForTesting
  static void validatePartitionColumnConsistency(TableConfig tableConfig) {
    Set<String> partitionColumns = new TreeSet<>();
    Map<String, SegmentAssignmentConfig> segmentAssignmentConfigMap = tableConfig.getSegmentAssignmentConfigMap();
    if (segmentAssignmentConfigMap != null) {
      for (SegmentAssignmentConfig segmentAssignmentConfig : segmentAssignmentConfigMap.values()) {
        addIfNotEmpty(partitionColumns, segmentAssignmentConfig.getPartitionColumn());
      }
    }
    Map<String, InstanceAssignmentConfig> instanceAssignmentConfigMap = tableConfig.getInstanceAssignmentConfigMap();
    if (instanceAssignmentConfigMap != null) {
      for (InstanceAssignmentConfig instanceAssignmentConfig : instanceAssignmentConfigMap.values()) {
        addIfNotEmpty(partitionColumns, instanceAssignmentConfig.getReplicaGroupPartitionConfig().getPartitionColumn());
      }
    }
    ReplicaGroupStrategyConfig replicaGroupStrategyConfig =
        tableConfig.getValidationConfig().getReplicaGroupStrategyConfig();
    if (replicaGroupStrategyConfig != null) {
      addIfNotEmpty(partitionColumns, replicaGroupStrategyConfig.getPartitionColumn());
    }
    Preconditions.checkState(partitionColumns.size() <= 1,
        "Table: %s must configure the same partition column in segmentAssignmentConfigMap, instanceAssignmentConfigMap "
            + "and replicaGroupStrategyConfig, found: %s", tableConfig.getTableName(), partitionColumns);
  }

  private static void addIfNotEmpty(Set<String> values, @Nullable String value) {
    if (StringUtils.isNotEmpty(value)) {
      values.add(value);
    }
  }

  private static boolean isValidPeerDownloadScheme(String peerSegmentDownloadScheme) {
    return CommonConstants.HTTP_PROTOCOL.equalsIgnoreCase(peerSegmentDownloadScheme)
        || CommonConstants.HTTPS_PROTOCOL.equalsIgnoreCase(peerSegmentDownloadScheme);
  }

  /// Validates the table's [IngestionConfig] together with the closely related metrics-aggregation config, covering:
  /// - Metrics aggregation (both the `aggregateMetrics` flag and ingestion `aggregationConfigs`), delegated to
  ///   [#validateMetricsAggregation].
  /// - Batch ingestion: each batch config map is well-formed, and a dimension table has batch ingestion configured
  ///   with `REFRESH` segment ingestion type.
  /// - Stream ingestion: streams are declared in only one place, at least one stream is present, and pauseless
  ///   consumption has a valid `peerSegmentDownloadScheme`.
  /// - Filter config: the filter function is valid and not a disabled Groovy expression.
  /// - Source field configs: no source field is duplicated within the same complex-type phase.
  /// - Enrichment configs: each config is valid.
  /// - Transform configs: non-null column and function, no duplicate destination, and each destination is a schema
  ///   column, an intermediate consumed by another transform, or an aggregation source column; the function is valid
  ///   and does not reference its own destination. REALTIME tables require immutable functions, while OFFLINE tables
  ///   allow all volatility categories.
  /// - Complex-type config: no schema field collides with a `prefixesToRename` prefix.
  /// - Schema-conforming transformer config.
  @VisibleForTesting
  public static void validateIngestionConfig(TableConfig tableConfig, Schema schema) {
    validateIngestionConfig(tableConfig, schema, null);
  }

  @VisibleForTesting
  static void validateIngestionConfig(TableConfig tableConfig, Schema schema,
      @Nullable TableConfig existingTableConfig) {
    // All metrics-aggregation validation lives here; it returns the columns referenced as aggregation sources, which
    // a transform config is allowed to target as its destination (see the transform validation below).
    Set<String> aggregationSourceColumns = validateMetricsAggregation(tableConfig, schema);

    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig == null) {
      return;
    }

    String tableNameWithType = tableConfig.getTableName();

    // Batch
    if (ingestionConfig.getBatchIngestionConfig() != null) {
      BatchIngestionConfig cfg = ingestionConfig.getBatchIngestionConfig();
      List<Map<String, String>> batchConfigMaps = cfg.getBatchConfigMaps();
      try {
        if (CollectionUtils.isNotEmpty(batchConfigMaps)) {
          // Validate that BatchConfig can be created
          batchConfigMaps.forEach(b -> new BatchConfig(tableNameWithType, b));
        }
      } catch (Exception e) {
        throw new IllegalStateException("Could not create BatchConfig using the batchConfig map", e);
      }
      if (tableConfig.isDimTable()) {
        Preconditions.checkState(cfg.getSegmentIngestionType().equalsIgnoreCase("REFRESH"),
            "Dimension tables must have segment ingestion type REFRESH");
      }
    }
    if (tableConfig.isDimTable()) {
      Preconditions.checkState(ingestionConfig.getBatchIngestionConfig() != null,
          "Dimension tables must have batch ingestion configuration");
    }

    // Stream
    // stream config map can either be in ingestion config or indexing config. cannot be in both places
    if (ingestionConfig.getStreamIngestionConfig() != null) {
      IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
      Preconditions.checkState(indexingConfig == null || MapUtils.isEmpty(indexingConfig.getStreamConfigs()),
          "Should not use indexingConfig#getStreamConfigs if ingestionConfig#StreamIngestionConfig is provided");
      StreamIngestionConfig streamIngestionConfig = ingestionConfig.getStreamIngestionConfig();
      List<Map<String, String>> streamConfigMaps = streamIngestionConfig.getStreamConfigMaps();
      Preconditions.checkState(!streamConfigMaps.isEmpty(), "Must have at least 1 stream in REALTIME table");
      // TODO: for multiple stream configs, validate them

      boolean isPauselessEnabled = streamIngestionConfig.isPauselessConsumptionEnabled();
      if (isPauselessEnabled) {
        int replication = tableConfig.getReplication();
        // We are checking for this only when replication is greater than 1 because in test environments
        // users still prefer to create pauseless tables with replication 1
        if (replication > 1) {
          String peerSegmentDownloadScheme = tableConfig.getValidationConfig().getPeerSegmentDownloadScheme();
          Preconditions.checkState(
              StringUtils.isNotEmpty(peerSegmentDownloadScheme) && isValidPeerDownloadScheme(peerSegmentDownloadScheme),
              "Must have a valid peerSegmentDownloadScheme set in validation config for pauseless consumption");
        } else {
          LOGGER.warn("It's not recommended to create pauseless tables with replication 1 for stability reasons.");
        }
      }
    }

    // Filter config
    FilterConfig filterConfig = ingestionConfig.getFilterConfig();
    if (filterConfig != null) {
      String filterFunction = filterConfig.getFilterFunction();
      if (filterFunction != null) {
        if (_disableGroovy && FunctionEvaluatorFactory.isGroovyExpression(filterFunction)) {
          throw new IllegalStateException(
              "Groovy filter functions are disabled for table config. Found '" + filterFunction + "'");
        }
        try {
          FunctionEvaluatorFactory.getExpressionEvaluator(filterFunction);
        } catch (Exception e) {
          throw new IllegalStateException(
              "Invalid filter function '" + filterFunction + "', exception: " + e.getMessage(), e);
        }
      }
    }

    // Source field configs
    List<SourceFieldConfig> sourceFieldConfigs = ingestionConfig.getSourceFieldConfigs();
    if (sourceFieldConfigs != null) {
      // A source field can be configured once per phase (pre- and post-complex-type), but not twice within the same
      // phase, because that would yield two DataTypeTransformers targeting it in the same phase, which is ambiguous.
      Set<String> preComplexTypeFieldNames = new HashSet<>();
      Set<String> postComplexTypeFieldNames = new HashSet<>();
      for (SourceFieldConfig sourceFieldConfig : sourceFieldConfigs) {
        String name = sourceFieldConfig.getName();
        boolean preComplexTypeTransform = sourceFieldConfig.isPreComplexTypeTransform();
        Set<String> fieldNames = preComplexTypeTransform ? preComplexTypeFieldNames : postComplexTypeFieldNames;
        Preconditions.checkState(fieldNames.add(name),
            "Duplicate SourceFieldConfig found for source field: %s (preComplexTypeTransform: %s)", name,
            preComplexTypeTransform);
      }
    }

    // Enrichment configs
    List<EnrichmentConfig> enrichmentConfigs = ingestionConfig.getEnrichmentConfigs();
    if (enrichmentConfigs != null) {
      for (EnrichmentConfig enrichmentConfig : enrichmentConfigs) {
        RecordEnricherRegistry.validateEnrichmentConfig(enrichmentConfig,
            new RecordEnricherValidationConfig(_disableGroovy));
      }
    }

    // Transform configs
    List<TransformConfig> transformConfigs = ingestionConfig.getTransformConfigs();
    if (transformConfigs != null) {
      List<TransformConfig> existingTransformConfigs = getTransformConfigs(existingTableConfig);
      // Pre-pass: collect every column referenced as a transform-function argument. A transform whose destination
      // is not in the schema is still valid when another transform consumes it as an input - i.e. it is an
      // intermediate ("derived") column. This enables chained / parse-once transforms, e.g.
      //   message_obj = jsonExtractObject(message)              // intermediate, not in the schema
      //   level       = JSONPATHSTRING(message_obj, '$.level')  // consumes the intermediate
      // The intermediate is materialized in the record during transformation and dropped before indexing (only
      // schema columns are indexed). Unreferenced non-schema destinations still fail below (typo protection).
      Set<String> transformInputColumns = new HashSet<>();
      for (TransformConfig transformConfig : transformConfigs) {
        String transformFunction = transformConfig.getTransformFunction();
        // Skip Groovy expressions when Groovy is disabled: do not compile them just to collect arguments (the main
        // loop below rejects Groovy without compiling). Such a config is rejected anyway, so these columns are not
        // needed as valid intermediate targets.
        if (transformFunction != null && !(_disableGroovy && FunctionEvaluatorFactory.isGroovyExpression(
            transformFunction))) {
          try {
            transformInputColumns.addAll(
                FunctionEvaluatorFactory.getExpressionEvaluator(transformFunction).getArguments());
          } catch (Exception ignore) {
            // Invalid functions are reported with a descriptive error in the main loop below.
          }
        }
      }
      Set<String> transformColumns = new HashSet<>();
      for (TransformConfig transformConfig : transformConfigs) {
        String columnName = transformConfig.getColumnName();
        String transformFunction = transformConfig.getTransformFunction();
        if (columnName == null || transformFunction == null) {
          throw new IllegalStateException(
              "columnName/transformFunction cannot be null in TransformConfig " + transformConfig);
        }
        if (!transformColumns.add(columnName)) {
          throw new IllegalStateException("Duplicate transform config found for column '" + columnName + "'");
        }
        Preconditions.checkState(schema.hasColumn(columnName) || aggregationSourceColumns.contains(columnName)
            || transformInputColumns.contains(columnName), "The destination column '" + columnName
            + "' of the transform function must be present in the schema, be consumed as the input of another "
            + "transform function, or be a source column for aggregations");
        FunctionEvaluator expressionEvaluator;
        if (_disableGroovy && FunctionEvaluatorFactory.isGroovyExpression(transformFunction)) {
          throw new IllegalStateException(
              "Groovy transform functions are disabled for table config. Found '" + transformFunction + "' for column '"
                  + columnName + "'");
        }
        try {
          if (tableConfig.getTableType() == TableType.REALTIME) {
            validateIngestionTransformFunctionVolatility(transformConfig, existingTransformConfigs);
          }
          expressionEvaluator = FunctionEvaluatorFactory.getExpressionEvaluator(transformFunction);
        } catch (Exception e) {
          throw new IllegalStateException(
              "Invalid transform function '" + transformFunction + "' for column '" + columnName + "', exception: "
                  + e.getMessage(), e);
        }
        List<String> arguments = expressionEvaluator.getArguments();
        if (arguments.contains(columnName)) {
          throw new IllegalStateException(
              "Arguments of a transform function '" + arguments + "' cannot contain the destination column '"
                  + columnName + "'");
        }
      }
    }

    // Complex configs
    ComplexTypeConfig complexTypeConfig = ingestionConfig.getComplexTypeConfig();
    if (complexTypeConfig != null) {
      Map<String, String> prefixesToRename = complexTypeConfig.getPrefixesToRename();
      if (MapUtils.isNotEmpty(prefixesToRename)) {
        Set<String> fieldNames = schema.getColumnNames();
        for (String prefix : prefixesToRename.keySet()) {
          for (String field : fieldNames) {
            Preconditions.checkState(!field.startsWith(prefix),
                "Fields in the schema may not begin with any prefix specified in the prefixesToRename"
                    + " config. Name conflict with field: " + field + " and prefix: " + prefix);
          }
        }
      }
    }

    SchemaConformingTransformerConfig schemaConformingTransformerConfig =
        ingestionConfig.getSchemaConformingTransformerConfig();
    if (schemaConformingTransformerConfig != null) {
      SchemaConformingTransformer.validateSchema(schema, schemaConformingTransformerConfig);
    }
  }

  @Nullable
  private static List<TransformConfig> getTransformConfigs(@Nullable TableConfig tableConfig) {
    IngestionConfig ingestionConfig = tableConfig != null ? tableConfig.getIngestionConfig() : null;
    return ingestionConfig != null ? ingestionConfig.getTransformConfigs() : null;
  }

  private static Set<String> getTransformColumns(@Nullable TableConfig tableConfig) {
    List<TransformConfig> transformConfigs = getTransformConfigs(tableConfig);
    return transformConfigs != null
        ? transformConfigs.stream().map(TransformConfig::getColumnName).filter(Objects::nonNull)
            .collect(Collectors.toSet())
        : Set.of();
  }

  @Nullable
  private static List<TransformConfig> getPostPartialUpsertTransformConfigs(@Nullable TableConfig tableConfig) {
    UpsertConfig upsertConfig = tableConfig != null ? tableConfig.getUpsertConfig() : null;
    return upsertConfig != null ? upsertConfig.getPostPartialUpsertTransformConfigs() : null;
  }

  private static void validateIngestionTransformFunctionVolatility(TransformConfig transformConfig,
      @Nullable List<TransformConfig> existingTransformConfigs) {
    if (hasSameTransformConfig(existingTransformConfigs, transformConfig)) {
      return;
    }
    validateIngestionTransformFunctionVolatility(transformConfig.getTransformFunction());
  }

  static void validateIngestionTransformFunctionVolatility(String transformFunction) {
    if (FunctionEvaluatorFactory.isGroovyExpression(transformFunction)) {
      return;
    }
    validateIngestionTransformVolatility(RequestContextUtils.getExpression(transformFunction),
        transformFunction);
  }

  private static boolean hasSameTransformConfig(@Nullable List<TransformConfig> existingTransformConfigs,
      TransformConfig transformConfig) {
    if (existingTransformConfigs == null) {
      return false;
    }
    for (TransformConfig existingTransformConfig : existingTransformConfigs) {
      if (Objects.equals(existingTransformConfig.getColumnName(), transformConfig.getColumnName())
          && Objects.equals(existingTransformConfig.getTransformFunction(), transformConfig.getTransformFunction())) {
        return true;
      }
    }
    return false;
  }

  private static void validateIngestionTransformVolatility(ExpressionContext expression,
      String transformFunction) {
    if (expression.getType() != ExpressionContext.Type.FUNCTION) {
      return;
    }
    FunctionContext function = expression.getFunction();
    List<ExpressionContext> arguments = function.getArguments();
    for (ExpressionContext argument : arguments) {
      validateIngestionTransformVolatility(argument, transformFunction);
    }
    String functionName = function.getFunctionName();
    String canonicalName = FunctionRegistry.canonicalize(functionName);
    FunctionInfo functionInfo = FunctionRegistry.lookupFunctionInfo(canonicalName, arguments.size());
    if (functionInfo != null && functionInfo.getVolatility() != FunctionVolatility.IMMUTABLE) {
      throw new IllegalStateException(
          String.format("Function '%s' has %s volatility and is not allowed in ingestion transform function: %s; "
                  + "only IMMUTABLE functions are allowed", functionName, functionInfo.getVolatility(),
              transformFunction));
    }
  }

  /// Validates all metrics-aggregation configuration for both mechanisms (the `aggregateMetrics` flag and ingestion
  /// `aggregationConfigs`) in one place, and returns the set of source columns referenced by the aggregation functions
  /// (empty when aggregation is disabled). Consuming-segment rollup keys each row on the dictionary ids of the
  /// dimension and time columns and mutates the aggregated value in place in the metric's raw forward index, so:
  /// - The two mechanisms are mutually exclusive, and aggregation is incompatible with upsert / dedup.
  /// - The schema must not contain a COMPLEX column (neither a valid key nor an aggregatable metric).
  /// - Every dimension column must be single-valued; the rollup key holds a single dictionary id per dimension, so it
  ///   cannot represent a row with multiple values for that column (issue #3867). No-dictionary dimensions are allowed
  ///   — the consuming segment force-creates a dictionary for them.
  /// - Every metric column must be single-valued and no-dictionary (aggregated values are mutated in place; a
  ///   dictionary-encoded metric would silently disable aggregation once the table is created).
  /// - For `aggregationConfigs`, every metric must be covered by a valid aggregation function whose aggregated value
  ///   is fixed size.
  private static Set<String> validateMetricsAggregation(TableConfig tableConfig, Schema schema) {
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    boolean aggregateMetrics = tableConfig.getIndexingConfig().isAggregateMetrics();
    List<AggregationConfig> aggregationConfigs =
        ingestionConfig != null ? ingestionConfig.getAggregationConfigs() : null;
    boolean hasAggregationConfigs = CollectionUtils.isNotEmpty(aggregationConfigs);

    Preconditions.checkState(!(aggregateMetrics && hasAggregationConfigs),
        "Metrics aggregation cannot be enabled in the Indexing Config and Ingestion Config at the same time");

    if (!aggregateMetrics && !hasAggregationConfigs) {
      return Set.of();
    }

    Preconditions.checkState(!tableConfig.isUpsertEnabled(),
        "Metrics aggregation and upsert cannot be enabled together");
    Preconditions.checkState(!tableConfig.isDedupEnabled(), "Metrics aggregation and dedup cannot be enabled together");

    Preconditions.checkState(CollectionUtils.isEmpty(schema.getComplexFieldSpecs()),
        "Metrics aggregation cannot be enabled when the schema contains COMPLEX columns");

    for (String dimension : schema.getDimensionNames()) {
      Preconditions.checkState(schema.getFieldSpecFor(dimension).isSingleValueField(),
          "Metrics aggregation cannot be enabled with multi-value dimension column: %s", dimension);
    }

    Map<String, DictionaryIndexConfig> dictConfigByCol = StandardIndexes.dictionary().getConfig(tableConfig, schema);
    for (String metric : schema.getMetricNames()) {
      Preconditions.checkState(schema.getFieldSpecFor(metric).isSingleValueField(),
          "Metrics aggregation cannot be enabled with multi-value metric column: %s", metric);
      DictionaryIndexConfig dictConfig = dictConfigByCol.get(metric);
      Preconditions.checkState(dictConfig != null && dictConfig.isDisabled(),
          "Metric column: %s must be a no-dictionary column when metrics aggregation is enabled", metric);
    }

    // The aggregateMetrics flag implicitly SUMs every metric; there are no per-config functions to validate.
    if (!hasAggregationConfigs) {
      return Set.of();
    }

    Set<String> aggregationSourceColumns = new HashSet<>();
    Set<String> aggregationColumns = new HashSet<>();
    for (AggregationConfig aggregationConfig : aggregationConfigs) {
      String columnName = aggregationConfig.getColumnName();
      String aggregationFunction = aggregationConfig.getAggregationFunction();
      if (columnName == null || aggregationFunction == null) {
        throw new IllegalStateException(
            "columnName/aggregationFunction cannot be null in AggregationConfig " + aggregationConfig);
      }

      FieldSpec fieldSpec = schema.getFieldSpecFor(columnName);
      Preconditions.checkState(fieldSpec != null,
          "The destination column '" + columnName + "' of the aggregation function must be present in the schema");
      Preconditions.checkState(fieldSpec.getFieldType() == FieldSpec.FieldType.METRIC,
          "The destination column '" + columnName + "' of the aggregation function must be a metric column");
      DataType dataType = fieldSpec.getDataType();

      if (!aggregationColumns.add(columnName)) {
        throw new IllegalStateException("Duplicate aggregation config found for column '" + columnName + "'");
      }
      ExpressionContext expressionContext;
      try {
        expressionContext = RequestContextUtils.getExpression(aggregationConfig.getAggregationFunction());
      } catch (Exception e) {
        throw new IllegalStateException(
            "Invalid aggregation function '" + aggregationFunction + "' for column '" + columnName + "'", e);
      }
      Preconditions.checkState(expressionContext.getType() == ExpressionContext.Type.FUNCTION,
          "aggregation function must be a function for: %s", aggregationConfig);

      FunctionContext functionContext = expressionContext.getFunction();
      AggregationFunctionType functionType =
          AggregationFunctionType.getAggregationFunctionType(functionContext.getFunctionName());
      List<ExpressionContext> arguments = functionContext.getArguments();
      int numArguments = arguments.size();
      if (functionType == DISTINCTCOUNTHLL) {
        Preconditions.checkState(numArguments >= 1 && numArguments <= 2,
            "DISTINCT_COUNT_HLL can have at most two arguments: %s", aggregationConfig);
        if (numArguments == 2) {
          ExpressionContext secondArgument = arguments.get(1);
          Preconditions.checkState(secondArgument.getType() == ExpressionContext.Type.LITERAL,
              "Second argument of DISTINCT_COUNT_HLL must be literal: %s", aggregationConfig);
          String literal = secondArgument.getLiteral().getStringValue();
          Preconditions.checkState(StringUtils.isNumeric(literal),
              "Second argument of DISTINCT_COUNT_HLL must be a number: %s", aggregationConfig);
        }
        Preconditions.checkState(dataType == DataType.BYTES, "Result type for DISTINCT_COUNT_HLL must be BYTES: %s",
            aggregationConfig);
      } else if (functionType == DISTINCTCOUNTHLLPLUS) {
        Preconditions.checkState(numArguments >= 1 && numArguments <= 3,
            "DISTINCT_COUNT_HLL_PLUS can have at most three arguments: %s", aggregationConfig);
        if (numArguments == 2) {
          ExpressionContext secondArgument = arguments.get(1);
          Preconditions.checkState(secondArgument.getType() == ExpressionContext.Type.LITERAL,
              "Second argument of DISTINCT_COUNT_HLL_PLUS must be literal: %s", aggregationConfig);
          String literal = secondArgument.getLiteral().getStringValue();
          Preconditions.checkState(StringUtils.isNumeric(literal),
              "Second argument of DISTINCT_COUNT_HLL_PLUS must be a number: %s", aggregationConfig);
        }
        if (numArguments == 3) {
          ExpressionContext thirdArgument = arguments.get(2);
          Preconditions.checkState(thirdArgument.getType() == ExpressionContext.Type.LITERAL,
              "Third argument of DISTINCT_COUNT_HLL_PLUS must be literal: %s", aggregationConfig);
          String literal = thirdArgument.getLiteral().getStringValue();
          Preconditions.checkState(StringUtils.isNumeric(literal),
              "Third argument of DISTINCT_COUNT_HLL_PLUS must be a number: %s", aggregationConfig);
        }
        Preconditions.checkState(dataType == DataType.BYTES,
            "Result type for DISTINCT_COUNT_HLL_PLUS must be BYTES: %s", aggregationConfig);
      } else if (functionType == SUMPRECISION) {
        Preconditions.checkState(numArguments >= 2 && numArguments <= 3,
            "SUM_PRECISION must specify precision (required), scale (optional): %s", aggregationConfig);
        ExpressionContext secondArgument = arguments.get(1);
        Preconditions.checkState(secondArgument.getType() == ExpressionContext.Type.LITERAL,
            "Second argument of SUM_PRECISION must be literal: %s", aggregationConfig);
        String literal = secondArgument.getLiteral().getStringValue();
        Preconditions.checkState(StringUtils.isNumeric(literal),
            "Second argument of SUM_PRECISION must be a number: %s", aggregationConfig);
        Preconditions.checkState(dataType == DataType.BIG_DECIMAL || dataType == DataType.BYTES,
            "Result type for SUM_PRECISION must be BIG_DECIMAL or BYTES: %s", aggregationConfig);
      } else {
        Preconditions.checkState(numArguments == 1, "%s can only have one argument: %s", functionType,
            aggregationConfig);
      }
      ExpressionContext firstArgument = arguments.get(0);
      Preconditions.checkState(firstArgument.getType() == ExpressionContext.Type.IDENTIFIER,
          "First argument of aggregation function: %s must be identifier, got: %s", functionType,
          firstArgument.getType());
      // Create a ValueAggregator for the aggregation function and check if it is supported for ingestion (fixed
      // size aggregated value).
      ValueAggregator<?, ?> valueAggregator;
      try {
        valueAggregator = ValueAggregatorFactory.getValueAggregator(functionType, arguments.subList(1, numArguments));
      } catch (Exception e) {
        throw new IllegalStateException(
            "Caught exception while creating ValueAggregator for aggregation function: " + aggregationFunction, e);
      }
      Preconditions.checkState(valueAggregator.isAggregatedValueFixedSize(),
          "Aggregation function: %s must have fixed size aggregated value", aggregationFunction);

      aggregationSourceColumns.add(firstArgument.getIdentifier());
    }
    Preconditions.checkState(new HashSet<>(schema.getMetricNames()).equals(aggregationColumns),
        "all metric columns must be aggregated");
    return aggregationSourceColumns;
  }

  private static void validateStreamConfigMaps(TableConfig tableConfig) {
    List<Map<String, String>> streamConfigMaps = IngestionConfigUtils.getStreamConfigMaps(tableConfig);
    int numStreamConfigs = streamConfigMaps.size();
    List<StreamConfig> streamConfigs = new ArrayList<>(numStreamConfigs);
    for (Map<String, String> streamConfigMap : streamConfigMaps) {
      StreamConfig streamConfig;
      try {
        // Validate that StreamConfig can be created
        streamConfig = new StreamConfig(tableConfig.getTableName(), streamConfigMap);
      } catch (Exception e) {
        throw new IllegalStateException("Could not create StreamConfig using the streamConfig map", e);
      }
      validateStreamConfig(streamConfig);
      streamConfigs.add(streamConfig);
    }
    if (numStreamConfigs > 1) {
      IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
      if (ingestionConfig != null && ingestionConfig.getStreamIngestionConfig() != null) {
        Preconditions.checkState(
            !tableConfig.getIngestionConfig().getStreamIngestionConfig().isPauselessConsumptionEnabled(),
            "Multiple stream configs are not supported with pauseless consumption enabled");
      }
      Preconditions.checkState(!tableConfig.isUpsertEnabled(),
          "Multiple stream configs are not supported for upsert table");

      // Apply the following checks if there are multiple streamConfigs:
      // 1. Check if all streamConfigs have the same stream type.
      // 2. Ensure segment flush parameters consistent across all streamConfigs. We need this because Pinot is
      // predefining the values before fetching stream partition info from stream. At the construction time, we don't
      // know the value extracted from a streamConfig would be applied to which segment.
      // 3. There should not be duplicate topic names across streamConfigs.
      // TODO: Remove these limitations
      StreamConfig firstStreamConfig = streamConfigs.get(0);
      Set<String> topicNames = new HashSet<>();
      String streamType = firstStreamConfig.getType();
      int flushThresholdRows = firstStreamConfig.getFlushThresholdRows();
      long flushThresholdTimeMillis = firstStreamConfig.getFlushThresholdTimeMillis();
      double flushThresholdVarianceFraction = firstStreamConfig.getFlushThresholdVarianceFraction();
      long flushThresholdSegmentSizeBytes = firstStreamConfig.getFlushThresholdSegmentSizeBytes();
      int flushThresholdSegmentRows = firstStreamConfig.getFlushThresholdSegmentRows();
      topicNames.add(firstStreamConfig.getTopicName());
      for (int i = 1; i < numStreamConfigs; i++) {
        StreamConfig streamConfig = streamConfigs.get(i);
        Preconditions.checkState(streamConfig.getType().equals(streamType),
            "All streamConfigs must have the same stream type");
        Preconditions.checkState(streamConfig.getFlushThresholdRows() == flushThresholdRows
                && streamConfig.getFlushThresholdTimeMillis() == flushThresholdTimeMillis
                && streamConfig.getFlushThresholdVarianceFraction() == flushThresholdVarianceFraction
                && streamConfig.getFlushThresholdSegmentSizeBytes() == flushThresholdSegmentSizeBytes
                && streamConfig.getFlushThresholdSegmentRows() == flushThresholdSegmentRows,
            "Segment flush parameters must be consistent across all streamConfigs");
        Preconditions.checkState(topicNames.add(streamConfig.getTopicName()),
            "Duplicate topic names found in streamConfigs: %s", streamConfig.getTopicName());
      }
    }
  }

  @VisibleForTesting
  static void validateStreamConfig(StreamConfig streamConfig) {
    // Validate flush threshold
    Preconditions.checkState(streamConfig.getFlushThresholdTimeMillis() > 0, "Invalid flush threshold time: %s",
        streamConfig.getFlushThresholdTimeMillis());
    int flushThresholdRows = streamConfig.getFlushThresholdRows();
    int flushThresholdSegmentRows = streamConfig.getFlushThresholdSegmentRows();
    long flushThresholdSegmentSizeBytes = streamConfig.getFlushThresholdSegmentSizeBytes();
    int numFlushThresholdSet = 0;
    if (flushThresholdRows > 0) {
      numFlushThresholdSet++;
    }
    if (flushThresholdSegmentRows > 0) {
      numFlushThresholdSet++;
    }
    if (flushThresholdSegmentSizeBytes > 0) {
      numFlushThresholdSet++;
    }
    Preconditions.checkState(numFlushThresholdSet <= 1,
        "Only 1 of flush threshold (rows: %s, segment rows: %s, segment size: %s) can be set", flushThresholdRows,
        flushThresholdSegmentRows, flushThresholdSegmentSizeBytes);

    // Validate decoder
    if (streamConfig.getDecoderClass().equals("org.apache.pinot.plugin.inputformat.protobuf.ProtoBufMessageDecoder")) {
      String descriptorFilePath = "descriptorFile";
      String protoClassName = "protoClassName";
      // check the existence of the needed decoder props
      if (!streamConfig.getDecoderProperties().containsKey(descriptorFilePath)) {
        throw new IllegalStateException("Missing property of descriptorFile for ProtoBufMessageDecoder");
      }
      if (!streamConfig.getDecoderProperties().containsKey(protoClassName)) {
        throw new IllegalStateException("Missing property of protoClassName for ProtoBufMessageDecoder");
      }
    }
  }

  /// Validates the requirements shared by upsert and dedup tables: the primary key columns exist in the schema and are
  /// single-valued, the routing uses strict replica-group, and a REALTIME table has no tenant tag override.
  ///
  /// The segment assignment requirements shared with strict replica-group routing (one instance per partition, no
  /// COMPLETED segment relocation) are validated by [#validateStrictReplicaGroupRouting].
  private static void validateUpsertAndDedupCommonConfig(TableConfig tableConfig, Schema schema) {
    // primary key exists
    Preconditions.checkState(CollectionUtils.isNotEmpty(schema.getPrimaryKeyColumns()),
        "Upsert/Dedup table must have primary key columns in the schema");
    // primary key columns are not of multi-value type
    for (String primaryKeyColumn : schema.getPrimaryKeyColumns()) {
      FieldSpec fieldSpec = schema.getFieldSpecFor(primaryKeyColumn);
      if (fieldSpec != null) {
        Preconditions.checkState(fieldSpec.isSingleValueField(),
            String.format("Upsert/Dedup primary key column: %s cannot be of multi-value type", primaryKeyColumn));
      }
    }
    // replica group is configured for routing
    Preconditions.checkState(
        tableConfig.getRoutingConfig() != null && isRoutingStrategyAllowedForUpsert(tableConfig.getRoutingConfig()),
        "Upsert/Dedup table must use strict replica-group (i.e. strictReplicaGroup) based routing");
    if (tableConfig.getTableType() == TableType.REALTIME) {
      Preconditions.checkState(tableConfig.getTenantConfig().getTagOverrideConfig() == null || (
              tableConfig.getTenantConfig().getTagOverrideConfig().getRealtimeConsuming() == null
                  && tableConfig.getTenantConfig().getTagOverrideConfig().getRealtimeCompleted() == null),
          "Invalid tenant tag override used for Upsert/Dedup table");
    }
  }

  /// Validates the upsert config of a table with upsert enabled: checks the requirements shared with dedup (see
  /// [#validateUpsertAndDedupCommonConfig]), the OFFLINE restrictions (no partial upsert, segment partition config,
  /// comparison or time column), no multi-tier / star-tree, comparison / delete-record / out-of-order columns are
  /// valid, deleted-keys compaction consistency, post-partial-upsert transforms, consistency-mode constraints, and
  /// delegates to [#validateTTLForUpsertConfig], [#validatePartialUpsertStrategies] and
  /// [#validatePauselessUpsertModes]; rejects MD5 when disabled.
  @VisibleForTesting
  static void validateUpsertConfig(TableConfig tableConfig, Schema schema) {
    validateUpsertConfig(tableConfig, schema, null);
  }

  static void validateUpsertConfig(TableConfig tableConfig, Schema schema, @Nullable TableConfig existingTableConfig) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    assert upsertConfig != null;
    validateUpsertAndDedupCommonConfig(tableConfig, schema);

    if (tableConfig.getTableType() == TableType.OFFLINE) {
      Preconditions.checkState(upsertConfig.getMode() != UpsertConfig.Mode.PARTIAL,
          "Partial upsert is not supported for OFFLINE table");
      // Offline upsert tables require segment partition config so that segments are assigned to servers
      // based on partition, ensuring all segments of a partition land on the same server for correct dedup.
      IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
      SegmentPartitionConfig segmentPartitionConfig =
          indexingConfig != null ? indexingConfig.getSegmentPartitionConfig() : null;
      Preconditions.checkState(
          segmentPartitionConfig != null && MapUtils.isNotEmpty(segmentPartitionConfig.getColumnPartitionMap()),
          "Offline upsert table must have segment partition config to ensure correct partition-based "
              + "segment assignment. Configure segmentPartitionConfig in the indexingConfig.");
      // A comparison column is required, same as realtime upsert. It resolves to the configured comparison columns, or
      // the table's time column when comparison columns are not set. Unlike realtime, offline tables do not require a
      // time column, so reject the case where neither is configured (no implicit segment creation time fallback).
      Preconditions.checkState(CollectionUtils.isNotEmpty(upsertConfig.getComparisonColumns())
              || tableConfig.getValidationConfig().getTimeColumnName() != null,
          "Offline upsert table must have a comparison column or a time column configured");
    }

    // Currently, only one tier is allowed for upsert table, as the committed segments can't be moved to other tiers.
    Preconditions.checkState(tableConfig.getTierConfigsList() == null, "The upsert table cannot have multi-tiers");
    // no startree index
    Preconditions.checkState(CollectionUtils.isEmpty(tableConfig.getIndexingConfig().getStarTreeIndexConfigs())
        && !tableConfig.getIndexingConfig().isEnableDefaultStarTree(), "The upsert table cannot have star-tree index.");

    // comparison column exists
    List<String> comparisonColumns = upsertConfig.getComparisonColumns();
    if (comparisonColumns != null) {
      for (String column : comparisonColumns) {
        Preconditions.checkState(schema.hasColumn(column), "The comparison column does not exist on schema");
      }
    }

    // Delete record column exist and is a BOOLEAN field
    String deleteRecordColumn = upsertConfig.getDeleteRecordColumn();
    if (deleteRecordColumn != null) {
      FieldSpec fieldSpec = schema.getFieldSpecFor(deleteRecordColumn);
      Preconditions.checkState(fieldSpec != null,
          String.format("Column %s specified in deleteRecordColumn does not exist", deleteRecordColumn));
      Preconditions.checkState(fieldSpec.isSingleValueField(),
          String.format("The deleteRecordColumn - %s must be a single-valued column", deleteRecordColumn));
      DataType dataType = fieldSpec.getDataType();
      Preconditions.checkState(dataType == DataType.BOOLEAN || dataType == DataType.STRING || dataType.isNumeric(),
          String.format("The deleteRecordColumn - %s must be of type: String / Boolean / Numeric", deleteRecordColumn));
    }

    String outOfOrderRecordColumn = upsertConfig.getOutOfOrderRecordColumn();
    if (outOfOrderRecordColumn != null) {
      Preconditions.checkState(!upsertConfig.isDropOutOfOrderRecord(),
          "outOfOrderRecordColumn and dropOutOfOrderRecord shouldn't exist together for upsert table");
      FieldSpec fieldSpec = schema.getFieldSpecFor(outOfOrderRecordColumn);
      Preconditions.checkState(
          fieldSpec != null && fieldSpec.isSingleValueField() && fieldSpec.getDataType() == DataType.BOOLEAN,
          "The outOfOrderRecordColumn must be a single-valued BOOLEAN column");
    }

    if (upsertConfig.isEnableDeletedKeysCompactionConsistency()) {
      // enableDeletedKeysCompactionConsistency shouldn't exist with metadataTTL
      Preconditions.checkState(upsertConfig.getMetadataTTL() == 0,
          "enableDeletedKeysCompactionConsistency and metadataTTL shouldn't exist together for upsert table");

      // enableDeletedKeysCompactionConsistency shouldn't exist with preload enabled
      Preconditions.checkState(upsertConfig.getPreload() != Enablement.ENABLE,
          "enableDeletedKeysCompactionConsistency and preload shouldn't exist together for upsert table");

      // enableDeletedKeysCompactionConsistency should exist with deletedKeysTTL
      Preconditions.checkState(upsertConfig.getDeletedKeysTTL() > 0,
          "enableDeletedKeysCompactionConsistency should exist with deletedKeysTTL for upsert table");

      // enableDeletedKeysCompactionConsistency should exist with snapshot enabled
      // NOTE: Allow snapshot to be DEFAULT because it might be enabled at server level.
      Preconditions.checkState(upsertConfig.getSnapshot() != Enablement.DISABLE,
          "enableDeletedKeysCompactionConsistency should exist with snapshot for upsert table");

      // enableDeletedKeysCompactionConsistency should exist with UpsertCompactionTask / UpsertCompactMergeTask
      TableTaskConfig taskConfig = tableConfig.getTaskConfig();
      Preconditions.checkState(
          taskConfig != null && (taskConfig.getTaskTypeConfigsMap().containsKey(UPSERT_COMPACTION_TASK_TYPE)
              || taskConfig.getTaskTypeConfigsMap().containsKey(UPSERT_COMPACT_MERGE_TASK_TYPE)),
          "enableDeletedKeysCompactionConsistency should exist with UpsertCompactionTask"
              + " / UpsertCompactMergeTask for upsert table");
    }

    // Validate post-partial-upsert transform configs
    List<TransformConfig> postPartialUpsertTransformConfigs = upsertConfig.getPostPartialUpsertTransformConfigs();
    if (postPartialUpsertTransformConfigs != null) {
      List<TransformConfig> existingPostPartialUpsertTransformConfigs =
          getPostPartialUpsertTransformConfigs(existingTableConfig);
      Preconditions.checkState(upsertConfig.getMode() == UpsertConfig.Mode.PARTIAL,
          "postPartialUpsertTransformConfigs can only be configured for PARTIAL upsert tables");
      Set<String> primaryKeyColumns = new HashSet<>(schema.getPrimaryKeyColumns());
      Set<String> transformColumns = new HashSet<>();
      for (TransformConfig transformConfig : postPartialUpsertTransformConfigs) {
        String columnName = transformConfig.getColumnName();
        String transformFunction = transformConfig.getTransformFunction();
        if (columnName == null || transformFunction == null) {
          throw new IllegalStateException(
              "columnName/transformFunction cannot be null in postPartialUpsertTransformConfigs " + transformConfig);
        }
        Preconditions.checkState(!primaryKeyColumns.contains(columnName),
            "Post-partial-upsert transform cannot target primary key column '%s'", columnName);
        Preconditions.checkState(comparisonColumns == null || !comparisonColumns.contains(columnName),
            "Post-partial-upsert transform cannot target comparison column '%s'", columnName);
        Preconditions.checkState(!columnName.equals(deleteRecordColumn),
            "Post-partial-upsert transform cannot target delete record column '%s'", columnName);
        Preconditions.checkState(!columnName.equals(outOfOrderRecordColumn),
            "Post-partial-upsert transform cannot target out-of-order record column '%s'", columnName);
        if (!transformColumns.add(columnName)) {
          throw new IllegalStateException(
              "Duplicate post-partial-upsert transform config found for column '" + columnName + "'");
        }
        Preconditions.checkState(schema.hasColumn(columnName),
            "The destination column '%s' of the post-partial-upsert transform function must be present in the "
                + "schema", columnName);
        if (_disableGroovy && FunctionEvaluatorFactory.isGroovyExpression(transformFunction)) {
          throw new IllegalStateException(
              "Groovy transform functions are disabled. Found '" + transformFunction + "' for column '" + columnName
                  + "' in postPartialUpsertTransformConfigs");
        }
        try {
          validateIngestionTransformFunctionVolatility(transformConfig, existingPostPartialUpsertTransformConfigs);
          FunctionEvaluator expressionEvaluator = FunctionEvaluatorFactory.getExpressionEvaluator(transformFunction);
          List<String> arguments = expressionEvaluator.getArguments();
          if (arguments.contains(columnName)) {
            throw new IllegalStateException("Arguments of a post-partial-upsert transform function '" + arguments
                + "' cannot contain the destination column '" + columnName + "'");
          }
        } catch (IllegalStateException e) {
          throw e;
        } catch (Exception e) {
          throw new IllegalStateException(
              "Invalid post-partial-upsert transform function '" + transformFunction + "' for column '" + columnName
                  + "'", e);
        }
      }
    }

    if (upsertConfig.getConsistencyMode() != UpsertConfig.ConsistencyMode.NONE) {
      Preconditions.checkState(upsertConfig.getNewSegmentTrackingTimeMs() > 0,
          "Positive newSegmentTrackingTimeMs is required to enable consistency mode: "
              + upsertConfig.getConsistencyMode());
      // dropOutOfOrderRecord and outOfOrderRecordColumn are not supported with SYNC/SNAPSHOT consistency mode
      // because records must be indexed before metadata is updated. By the time we know if a record is
      // out-of-order, it's already indexed - As of today, we can't skip indexing or update the
      // out-of-order column value.
      Preconditions.checkState(!upsertConfig.isDropOutOfOrderRecord(),
          "dropOutOfOrderRecord cannot be enabled when consistencyMode is %s. "
              + "Out-of-order records can only be dropped in NONE consistency mode.",
          upsertConfig.getConsistencyMode());
      Preconditions.checkState(upsertConfig.getOutOfOrderRecordColumn() == null,
          "outOfOrderRecordColumn cannot be configured when consistencyMode is %s. "
              + "Out-of-order record marking is only supported in NONE consistency mode.",
          upsertConfig.getConsistencyMode());
    }

    validateTTLForUpsertConfig(tableConfig, schema);
    validatePartialUpsertStrategies(tableConfig, schema);
    validateConsumptionDuringUpsertRevert(tableConfig);
    validatePauselessUpsertModes(tableConfig, existingTableConfig);
    Preconditions.checkState(!(PinotMd5Mode.isPinotMd5Disabled() && upsertConfig.getHashFunction() == HashFunction.MD5),
        "Upsert hash function MD5 is disabled via '%s=true'", CommonConstants.CONFIG_OF_PINOT_MD5_DISABLED);
  }

  /// Validates the dedup config of a table with dedup enabled: checks the requirements shared with upsert (see
  /// [#validateUpsertAndDedupCommonConfig]), rejects OFFLINE tables, delegates to [#validateTTLForDedupConfig], and
  /// rejects MD5 when disabled.
  @VisibleForTesting
  static void validateDedupConfig(TableConfig tableConfig, Schema schema) {
    DedupConfig dedupConfig = tableConfig.getDedupConfig();
    assert dedupConfig != null;
    validateUpsertAndDedupCommonConfig(tableConfig, schema);
    Preconditions.checkState(tableConfig.getTableType() == TableType.REALTIME,
        "Dedup is not supported for OFFLINE table. Only upsert is supported for OFFLINE table");

    validateTTLForDedupConfig(tableConfig, schema);
    Preconditions.checkState(!(PinotMd5Mode.isPinotMd5Disabled() && dedupConfig.getHashFunction() == HashFunction.MD5),
        "Dedup hash function MD5 is disabled via '%s=true'", CommonConstants.CONFIG_OF_PINOT_MD5_DISABLED);
  }

  /// Rejects consuming the next segment during a download on tables that revert upsert metadata in PROTECTED mode,
  /// because the next segment's snapshot would run before the revert and miss the rows it restores.
  @VisibleForTesting
  static void validateConsumptionDuringUpsertRevert(TableConfig tableConfig) {
    if (tableConfig.getTableType() != TableType.REALTIME || !isTableTypeInconsistentDuringConsumption(tableConfig)
        || ConsumingSegmentConsistencyModeListener.getInstance().getConsistencyMode()
        != ConsumingSegmentConsistencyModeListener.Mode.PROTECTED) {
      return;
    }
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    StreamIngestionConfig streamIngestionConfig =
        ingestionConfig != null ? ingestionConfig.getStreamIngestionConfig() : null;
    ParallelSegmentConsumptionPolicy policy =
        streamIngestionConfig != null ? streamIngestionConfig.getParallelSegmentConsumptionPolicy() : null;
    boolean pauseless = streamIngestionConfig != null && streamIngestionConfig.isPauselessConsumptionEnabled();
    // ALLOW_ALWAYS and ALLOW_DURING_DOWNLOAD_ONLY both allow it, and so does the deprecated flag when no policy is set.
    // ALLOW_DURING_BUILD_ONLY allows it too, because a local build that fails or mismatches the committed CRC falls
    // back to a download after the semaphore is released. Pauseless tables consume during build by design and skip
    // the CRC check, so they keep it.
    boolean consumesDuringDownload = policy != null
        ? policy.isAllowedDuringDownload() || (policy.isAllowedDuringBuild() && !pauseless)
        : tableConfig.getUpsertConfig().isAllowPartialUpsertConsumptionDuringCommit();
    Preconditions.checkState(!consumesDuringDownload,
        "%s lets the next segment consume during a segment download, but tables with partial upsert, "
            + "dropOutOfOrderRecord or outOfOrderRecordColumn revert upsert metadata in PROTECTED consistency mode. "
            + "Set parallelSegmentConsumptionPolicy to DISALLOW_ALWAYS",
        policy != null ? "parallelSegmentConsumptionPolicy " + policy : "allowPartialUpsertConsumptionDuringCommit");
  }

  /// Rejects partial upsert and out-of-order record handling (`dropOutOfOrderRecord` or `outOfOrderRecordColumn`) on a
  /// new pauseless table. A pauseless segment is committed before it is built, so a failed build is repaired by
  /// consuming its offsets again, and for these modes that second pass can produce different rows: a partial upsert
  /// merge, and whether a record is dropped or marked out of order, depend on the upsert metadata at the time each
  /// record arrives.
  ///
  /// An update is not checked here. One that turns the combination on is a backward compatibility violation (see
  /// [#validateBackwardCompatibility]), so `force=true` can apply it, and one that keeps it is allowed.
  @VisibleForTesting
  static void validatePauselessUpsertModes(TableConfig tableConfig, @Nullable TableConfig existingTableConfig) {
    if (existingTableConfig != null || !PauselessConsumptionUtils.isPauselessEnabled(tableConfig)) {
      return;
    }
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    Preconditions.checkState(upsertConfig.getMode() != UpsertConfig.Mode.PARTIAL,
        "Partial upsert cannot be used with pauseless consumption. If a segment is recovered after a failure, "
            + "merged values can change. Set upsertConfig.mode to FULL or "
            + "ingestionConfig.streamIngestionConfig.pauselessConsumptionEnabled to false");
    Preconditions.checkState(!upsertConfig.isDropOutOfOrderRecord() && upsertConfig.getOutOfOrderRecordColumn() == null,
        "dropOutOfOrderRecord and outOfOrderRecordColumn cannot be used with pauseless consumption. If a segment is "
            + "recovered after a failure, different records can be dropped or marked out of order. Set "
            + "upsertConfig.dropOutOfOrderRecord to false or remove upsertConfig.outOfOrderRecordColumn, or set "
            + "ingestionConfig.streamIngestionConfig.pauselessConsumptionEnabled to false");
  }

  /// Returns whether the table is pauseless and uses partial upsert, `dropOutOfOrderRecord` or
  /// `outOfOrderRecordColumn`, see [#validatePauselessUpsertModes].
  private static boolean hasPauselessUnsafeUpsertMode(TableConfig tableConfig) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    return upsertConfig != null && PauselessConsumptionUtils.isPauselessEnabled(tableConfig) && (
        upsertConfig.getMode() == UpsertConfig.Mode.PARTIAL || upsertConfig.isDropOutOfOrderRecord()
            || upsertConfig.getOutOfOrderRecordColumn() != null);
  }

  /// Checks if a data type is valid for time-based comparison operations (upsert/dedup).
  /// Valid types include numeric types and types with stored data as a numeric type:
  ///   e.g. TIMESTAMP which is stored as LONG internally.
  ///
  /// @param dataType the data type to check
  /// @return true if the data type can be used for time-based comparison, false otherwise
  private static boolean isValidTimeComparisonType(DataType dataType) {
    return dataType.isNumeric() || dataType.getStoredType().isNumeric();
  }

  /// Validates the upsert config related to TTL.
  @VisibleForTesting
  static void validateTTLForUpsertConfig(TableConfig tableConfig, Schema schema) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    assert upsertConfig != null;
    if (upsertConfig.getMetadataTTL() <= 0 && upsertConfig.getDeletedKeysTTL() <= 0) {
      return;
    }

    List<String> comparisonColumns = upsertConfig.getComparisonColumns();
    if (CollectionUtils.isNotEmpty(comparisonColumns)) {
      Preconditions.checkState(comparisonColumns.size() == 1,
          "MetadataTTL / DeletedKeysTTL does not work with multiple comparison columns");
      String comparisonColumn = comparisonColumns.get(0);
      DataType comparisonColumnDataType = schema.getFieldSpecFor(comparisonColumn).getDataType();
      Preconditions.checkState(isValidTimeComparisonType(comparisonColumnDataType),
          "MetadataTTL / DeletedKeysTTL must have comparison column: %s in numeric type, found: %s",
          comparisonColumn, comparisonColumnDataType);
    } else {
      String comparisonColumn = tableConfig.getValidationConfig().getTimeColumnName();
      Preconditions.checkState(comparisonColumn != null,
          "MetadataTTL / DeletedKeysTTL requires either a comparison column or a time column to be configured");
      DataType comparisonColumnDataType = schema.getFieldSpecFor(comparisonColumn).getDataType();
      Preconditions.checkState(isValidTimeComparisonType(comparisonColumnDataType),
          "MetadataTTL / DeletedKeysTTL must have time column: %s in numeric type, found: %s",
          comparisonColumn, comparisonColumnDataType);
    }

    if (upsertConfig.getMetadataTTL() > 0) {
      // NOTE: Allow snapshot to be DEFAULT because it might be enabled at server level.
      Preconditions.checkState(upsertConfig.getSnapshot() != Enablement.DISABLE,
          "Upsert TTL must have snapshot enabled");
    }

    if (upsertConfig.getDeletedKeysTTL() > 0) {
      Preconditions.checkState(upsertConfig.getDeleteRecordColumn() != null,
          "Deleted Keys TTL can only be enabled with deleteRecordColumn set.");
    }
  }

  /// Validates the dedup config related to TTL.
  @VisibleForTesting
  static void validateTTLForDedupConfig(TableConfig tableConfig, Schema schema) {
    DedupConfig dedupConfig = tableConfig.getDedupConfig();
    assert dedupConfig != null;
    if (dedupConfig.getMetadataTTL() <= 0) {
      return;
    }

    String dedupTimeColumn = dedupConfig.getDedupTimeColumn();
    if (dedupTimeColumn != null && !dedupTimeColumn.isEmpty()) {
      DataType comparisonColumnDataType = schema.getFieldSpecFor(dedupTimeColumn).getDataType();
      Preconditions.checkState(isValidTimeComparisonType(comparisonColumnDataType),
          "MetadataTTL must have dedupTimeColumn: %s in numeric type, found: %s", dedupTimeColumn,
          comparisonColumnDataType);
    } else {
      String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
      DataType timeColumnDataType = schema.getFieldSpecFor(timeColumn).getDataType();
      Preconditions.checkState(isValidTimeComparisonType(timeColumnDataType),
          "MetadataTTL must have time column: %s in numeric type, found: %s", timeColumn,
          timeColumnDataType);
    }
    if (tableConfig.getTierConfigsList() != null) {
      validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
    }
  }

  @VisibleForTesting
  static void validateTTLAndTierConfigsForDedupTable(TableConfig tableConfig, Schema schema) {
    DedupConfig dedupConfig = tableConfig.getDedupConfig();
    // Tiers are required to use segmentAge selector, and the min of them should be >= TTL, so that only segments
    // out of TTL are moved to other tiers. Also, TTL must be defined on timeColumn to compare with segmentAges.
    String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
    String dedupTimeColumn = dedupConfig.getDedupTimeColumn();
    if (dedupTimeColumn != null && !dedupTimeColumn.isEmpty()) {
      Preconditions.checkState(timeColumn.equalsIgnoreCase(dedupTimeColumn),
          "DedupTimeColumn: %s is different from table's timeColumn: %s", dedupTimeColumn, timeColumn);
    }
    long minSegmentAgeInMs = Long.MAX_VALUE;
    for (TierConfig tierConfig : tableConfig.getTierConfigsList()) {
      String tierName = tierConfig.getName();
      String segmentSelectorType = tierConfig.getSegmentSelectorType();
      Preconditions.checkState(segmentSelectorType.equalsIgnoreCase(TierFactory.TIME_SEGMENT_SELECTOR_TYPE),
          "Time based segment selector is required but tier: %s uses selector: %s", tierName, segmentSelectorType);
      String segmentAge = tierConfig.getSegmentAge();
      minSegmentAgeInMs = Math.min(minSegmentAgeInMs, TimeUtils.convertPeriodToMillis(segmentAge));
    }
    // Convert TTL value to millisecond based on timeColumn fieldSpec in order to compare with segment ages.
    DateTimeFieldSpec dateTimeSpec = schema.getSpecForTimeColumn(timeColumn);
    long ttl = (long) dedupConfig.getMetadataTTL();
    long ttlInMs = dateTimeSpec.getFormatSpec().fromFormatToMillis(ttl);
    LOGGER.debug(
        "Converting MetadataTTL: {} to {}ms with DateTimeFieldSpec: {} and to compare with minSegmentAge: {}ms", ttl,
        ttlInMs, dateTimeSpec, minSegmentAgeInMs);
    Preconditions.checkState(ttlInMs < minSegmentAgeInMs,
        "MetadataTTL: %s(ms) must be smaller than the minimum segmentAge: %s(ms)", ttlInMs, minSegmentAgeInMs);
  }

  /// Detects whether both InstanceAssignmentConfig and InstancePartitionsMap are set for a given
  /// instance partitions type. Validation fails because the table would ignore InstanceAssignmentConfig
  /// when the partitions are already set.
  @VisibleForTesting
  static void validateInstancePartitionsTypeMapConfig(TableConfig tableConfig) {
    if (MapUtils.isEmpty(tableConfig.getInstancePartitionsMap()) || MapUtils.isEmpty(
        tableConfig.getInstanceAssignmentConfigMap())) {
      return;
    }

    for (InstancePartitionsType instancePartitionsType : InstancePartitionsType.values()) {
      if (tableConfig.getInstanceAssignmentConfigMap().containsKey(instancePartitionsType.toString())) {
        InstanceAssignmentConfig instanceAssignmentConfig =
            tableConfig.getInstanceAssignmentConfigMap().get(instancePartitionsType.toString());
        if (instanceAssignmentConfig.getPartitionSelector()
            == InstanceAssignmentConfig.PartitionSelector.MIRROR_SERVER_SET_PARTITION_SELECTOR) {
          Preconditions.checkState(tableConfig.getInstancePartitionsMap().containsKey(instancePartitionsType),
              String.format("Both InstanceAssignmentConfigMap and InstancePartitionsMap needed for %s, as "
                  + "MIRROR_SERVER_SET_PARTITION_SELECTOR is used", instancePartitionsType));
        } else {
          Preconditions.checkState(!tableConfig.getInstancePartitionsMap().containsKey(instancePartitionsType),
              String.format("Both InstanceAssignmentConfigMap and InstancePartitionsMap set for %s",
                  instancePartitionsType));
        }
      }
    }
  }

  /// Detects whether both replicaGroupStrategyConfig and replicaGroupPartitionConfig are set for a given
  /// table. Validation fails because the table would ignore replicaGroupStrategyConfig
  /// when the replicaGroupPartitionConfig is already set.
  @VisibleForTesting
  static void validatePartitionedReplicaGroupInstance(TableConfig tableConfig) {
    if (tableConfig.getValidationConfig().getReplicaGroupStrategyConfig() == null || MapUtils.isEmpty(
        tableConfig.getInstanceAssignmentConfigMap())) {
      return;
    }
    for (Map.Entry<String, InstanceAssignmentConfig> entry : tableConfig.getInstanceAssignmentConfigMap().entrySet()) {
      boolean isNullReplicaGroupPartitionConfig = entry.getValue().getReplicaGroupPartitionConfig() == null;
      Preconditions.checkState(isNullReplicaGroupPartitionConfig,
          "Both replicaGroupStrategyConfig and replicaGroupPartitionConfig is provided");
    }
  }

  @VisibleForTesting
  static void validateInstanceAssignmentConfigs(TableConfig tableConfig) {
    if (tableConfig.getInstanceAssignmentConfigMap() == null) {
      return;
    }
    // Keys of the instance assignment configs that place OFFLINE segments: the OFFLINE instance partitions and the
    // tiers of an OFFLINE table
    Set<String> offlineSegmentKeys = new HashSet<>();
    if (tableConfig.getTableType() == TableType.OFFLINE) {
      offlineSegmentKeys.add(InstancePartitionsType.OFFLINE.name());
      List<TierConfig> tierConfigs = tableConfig.getTierConfigsList();
      if (tierConfigs != null) {
        for (TierConfig tierConfig : tierConfigs) {
          offlineSegmentKeys.add(tierConfig.getName());
        }
      }
    }
    for (Map.Entry<String, InstanceAssignmentConfig> instanceAssignmentConfigMapEntry
        : tableConfig.getInstanceAssignmentConfigMap()
        .entrySet()) {
      String instancePartitionsType = instanceAssignmentConfigMapEntry.getKey();
      InstanceAssignmentConfig instanceAssignmentConfig = instanceAssignmentConfigMapEntry.getValue();
      if (instanceAssignmentConfig.getPartitionSelector()
          == InstanceAssignmentConfig.PartitionSelector.IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR) {
        Preconditions.checkState(tableConfig.getTableType() == TableType.REALTIME,
            "IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used for REALTIME tables");
        Preconditions.checkState(InstancePartitionsType.CONSUMING.name().equalsIgnoreCase(instancePartitionsType),
            "IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used for CONSUMING instance partitions type");
        Preconditions.checkState(instanceAssignmentConfig.getReplicaGroupPartitionConfig().isReplicaGroupBased(),
            "IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used with replica group based instance assignment");
        Preconditions.checkState(instanceAssignmentConfig.getReplicaGroupPartitionConfig().getNumPartitions() == 0,
            "numPartitions should not be explicitly set when using IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR");
        // Allow 0 because that's the default (unset) value.
        Preconditions.checkState(
            instanceAssignmentConfig.getReplicaGroupPartitionConfig().getNumInstancesPerPartition() == 0
                || instanceAssignmentConfig.getReplicaGroupPartitionConfig().getNumInstancesPerPartition() == 1,
            "numInstancesPerPartition must be 1 when using IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR");
      }
      // TODO: Add more validations for other partition selectors here

      InstanceReplicaGroupPartitionConfig replicaGroupPartitionConfig =
          instanceAssignmentConfig.getReplicaGroupPartitionConfig();
      // Explicitly partitioned instance partitions require the OFFLINE segments to be placed by partition
      if (offlineSegmentKeys.contains(instancePartitionsType) && replicaGroupPartitionConfig.isReplicaGroupBased()
          && replicaGroupPartitionConfig.getNumPartitions() > 1) {
        validatePartitionedSegmentAssignment(tableConfig, instancePartitionsType);
      }
    }
  }

  /// Validates that OFFLINE segments are placed by partition for the given instance partitions type or tier, which
  /// is required when its instance partitions have multiple partitions. The segment assignment strategy configured
  /// for it, if any, must be partition based, and the partition column must be resolvable: the column configured
  /// for segment assignment must be a column of the segment partition config, and without a configured column the
  /// segment partition config must have exactly one column, which is how the partition id of a segment is read from
  /// its metadata. The OFFLINE instance partitions may also be pre-configured, in which case the controller runs
  /// this validation on the fetched ones. Dimension tables are exempt, since their segments are assigned to all
  /// servers regardless of the instance partitions.
  public static void validatePartitionedSegmentAssignment(TableConfig tableConfig, String key) {
    if (tableConfig.isDimTable()) {
      return;
    }
    Map<String, SegmentAssignmentConfig> segmentAssignmentConfigMap = tableConfig.getSegmentAssignmentConfigMap();
    SegmentAssignmentConfig segmentAssignmentConfig =
        segmentAssignmentConfigMap != null ? segmentAssignmentConfigMap.get(key) : null;
    String assignmentStrategy =
        segmentAssignmentConfig != null ? segmentAssignmentConfig.getAssignmentStrategy() : null;
    if (assignmentStrategy != null) {
      Preconditions.checkState(
          AssignmentStrategy.PARTITION_BASED_STRATEGIES.contains(assignmentStrategy.toLowerCase(Locale.ROOT)),
          "Segment assignment strategy: %s for: %s of table: %s must be partition based because the instance "
              + "partitions are partitioned", assignmentStrategy, key, tableConfig.getTableName());
    }
    Map<String, ColumnPartitionConfig> columnPartitionMap = getColumnPartitionMap(tableConfig);
    Preconditions.checkState(!columnPartitionMap.isEmpty(),
        "Offline table with partitioned instance partitions must have segment partition config "
            + "(segmentPartitionConfig in the indexingConfig) to resolve the partition of a segment");
    String partitionColumn = getPartitionColumn(tableConfig);
    if (partitionColumn != null) {
      validatePartitionColumnInSegmentPartitionConfig(tableConfig, partitionColumn);
    } else {
      Preconditions.checkState(columnPartitionMap.size() == 1,
          "Offline table with partitioned instance partitions must configure the partition column (partitionColumn in "
              + "the segment assignment config) when segment partition config has multiple columns");
    }
  }

  private static void validatePartitionColumnInSegmentPartitionConfig(TableConfig tableConfig,
      String partitionColumn) {
    Preconditions.checkState(getColumnPartitionMap(tableConfig).containsKey(partitionColumn),
        "Partition column: %s configured for segment assignment is not found in segment partition config",
        partitionColumn);
  }

  /// Validates that a table using strict replica-group routing has a segment assignment that places all segments of
  /// a partition on exactly one instance per replica-group. Strict replica-group routing routes all segments with the
  /// same instances in the ideal state to the same instance, which only provides partition level consistency when the
  /// segment assignment keeps each partition on one instance per replica-group. Upsert and dedup tables rely on the
  /// same property and are validated regardless of the configured instance selector.
  ///
  /// - OFFLINE: the OFFLINE instance assignment must be replica-group based with one instance per partition, and the
  ///   OFFLINE segment assignment strategy, if configured, must be partition based (`replicagroup` or
  ///   `roundrobinreplicagroup`), since the other strategies ignore the partition. The partition column of a
  ///   partitioned instance assignment is validated by [#validatePartitionedSegmentAssignment]. The instance
  ///   assignment can also come from the deprecated `replicaGroupStrategyConfig`, which takes effect only together with
  ///   the `replicagroup` strategy.
  /// - REALTIME: CONSUMING segments are placed by their stream partition, which keeps each partition on one instance
  ///   per replica-group when the CONSUMING instance partitions have a single partition or one instance per
  ///   partition. COMPLETED segments must not be relocated, which would split each partition between its CONSUMING
  ///   and COMPLETED instances.
  ///
  /// The layout of pre-configured instance partitions lives in ZK and is not visible here, so the controller validates
  /// it on the fetched instance partitions instead. Dimension tables are exempt because every server hosts every
  /// segment.
  @VisibleForTesting
  static void validateStrictReplicaGroupRouting(TableConfig tableConfig) {
    if (!requiresStrictReplicaGroupAssignment(tableConfig)) {
      return;
    }
    if (tableConfig.getTableType() == TableType.OFFLINE) {
      validateStrictReplicaGroupOfflineInstanceAssignment(tableConfig);
    } else {
      validateStrictReplicaGroupRealtimeInstanceAssignment(tableConfig);
    }
  }

  /// Returns `true` if the segment assignment of the table must place all segments of a partition on exactly one
  /// instance per replica-group: the table uses strict replica-group routing, or is an upsert/dedup table, whose
  /// allowed instance selectors all rely on this property. Dimension tables are excluded because every server hosts
  /// every segment.
  public static boolean requiresStrictReplicaGroupAssignment(TableConfig tableConfig) {
    if (tableConfig.isDimTable()) {
      return false;
    }
    if (tableConfig.isUpsertEnabled() || tableConfig.isDedupEnabled()) {
      return true;
    }
    RoutingConfig routingConfig = tableConfig.getRoutingConfig();
    String instanceSelectorType = routingConfig != null ? routingConfig.getInstanceSelectorType() : null;
    return RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE.equalsIgnoreCase(instanceSelectorType);
  }

  /// Validates the OFFLINE instance assignment config for strict replica-group routing.
  private static void validateStrictReplicaGroupOfflineInstanceAssignment(TableConfig tableConfig) {
    SegmentAssignmentConfig segmentAssignmentConfig =
        MapUtils.emptyIfNull(tableConfig.getSegmentAssignmentConfigMap()).get(InstancePartitionsType.OFFLINE.name());
    String assignmentStrategy =
        segmentAssignmentConfig != null ? segmentAssignmentConfig.getAssignmentStrategy() : null;
    Preconditions.checkState(assignmentStrategy == null
            || AssignmentStrategy.PARTITION_BASED_STRATEGIES.contains(assignmentStrategy.toLowerCase(Locale.ROOT)),
        "Table using strict replica-group routing can only use '%s' or '%s' OFFLINE segment assignment strategy, "
            + "found: %s", AssignmentStrategy.REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
        AssignmentStrategy.ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY, assignmentStrategy);
    if (InstancePartitionsUtils.hasPreConfiguredInstancePartitions(tableConfig, InstancePartitionsType.OFFLINE)) {
      return;
    }
    // The instance assignment config comes from instanceAssignmentConfigMap, or from the deprecated
    // replicaGroupStrategyConfig when the replica-group segment assignment strategy is configured
    Preconditions.checkState(
        InstanceAssignmentConfigUtils.allowInstanceAssignment(tableConfig, InstancePartitionsType.OFFLINE),
        "Table using strict replica-group routing must have OFFLINE instance assignment config "
            + "(instanceAssignmentConfigMap) to ensure all segments of a partition are assigned to the same server");
    InstanceReplicaGroupPartitionConfig replicaGroupPartitionConfig =
        InstanceAssignmentConfigUtils.getInstanceAssignmentConfig(tableConfig, InstancePartitionsType.OFFLINE)
            .getReplicaGroupPartitionConfig();
    Preconditions.checkState(replicaGroupPartitionConfig.isReplicaGroupBased(),
        "Table using strict replica-group routing must use replica-group based OFFLINE instance assignment to ensure "
            + "all segments of a partition are assigned to the same server");
    Preconditions.checkState(getNumInstancesPerPartition(replicaGroupPartitionConfig) <= 1,
        "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
            + "numInstancesPerReplicaGroup when it is not set) in OFFLINE instance assignment config to ensure all "
            + "segments of a partition are assigned to the same server");
  }

  /// Validates the REALTIME instance assignment config for strict replica-group routing.
  private static void validateStrictReplicaGroupRealtimeInstanceAssignment(TableConfig tableConfig) {
    Preconditions.checkState(!InstanceAssignmentConfigUtils.shouldRelocateCompletedSegments(tableConfig),
        "Table using strict replica-group routing must not relocate COMPLETED segments (tagOverrideConfig with a "
            + "different realtimeCompleted tag, instanceAssignmentConfigMap.COMPLETED or "
            + "instancePartitionsMap.COMPLETED) to ensure all segments of a partition are assigned to the same server");
    InstanceAssignmentConfig consumingInstanceAssignmentConfig =
        MapUtils.emptyIfNull(tableConfig.getInstanceAssignmentConfigMap()).get(InstancePartitionsType.CONSUMING.name());
    if (consumingInstanceAssignmentConfig != null) {
      InstanceReplicaGroupPartitionConfig replicaGroupPartitionConfig =
          consumingInstanceAssignmentConfig.getReplicaGroupPartitionConfig();
      Preconditions.checkState(!replicaGroupPartitionConfig.isReplicaGroupBased()
              || replicaGroupPartitionConfig.getNumPartitions() <= 1
              || getNumInstancesPerPartition(replicaGroupPartitionConfig) <= 1,
          "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
              + "numInstancesPerReplicaGroup when it is not set) in CONSUMING instance assignment config with multiple "
              + "partitions to ensure all segments of a partition are assigned to the same server");
    }
  }

  /// Returns the number of instances per partition the instance assignment config resolves to: the configured
  /// `numInstancesPerPartition`, or `numInstancesPerReplicaGroup` when it is not set, since each partition then gets
  /// every instance of its replica-group. Returns 0 when neither is set, in which case the count depends on the
  /// instances in the pool and is validated on the computed instance partitions by the controller.
  private static int getNumInstancesPerPartition(InstanceReplicaGroupPartitionConfig replicaGroupPartitionConfig) {
    int numInstancesPerPartition = replicaGroupPartitionConfig.getNumInstancesPerPartition();
    return numInstancesPerPartition > 0 ? numInstancesPerPartition
        : replicaGroupPartitionConfig.getNumInstancesPerReplicaGroup();
  }

  /// Validates the partial upsert-related configurations:
  ///  - Null handling must be enabled
  ///  - Merger cannot be applied to private key columns
  ///  - Merger cannot be applied to non-existing columns
  ///  - INCREMENT merger must be applied to numeric columns
  ///  - APPEND/UNION merger cannot be applied to single-value columns
  ///  - INCREMENT merger cannot be applied to date time column
  @VisibleForTesting
  static void validatePartialUpsertStrategies(TableConfig tableConfig, Schema schema) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    assert upsertConfig != null;
    if (upsertConfig.getMode() != UpsertConfig.Mode.PARTIAL) {
      return;
    }

    Preconditions.checkState(
        schema.isEnableColumnBasedNullHandling() || tableConfig.getIndexingConfig().isNullHandlingEnabled(),
        "Null handling must be enabled for partial upsert tables");

    Map<String, UpsertConfig.Strategy> partialUpsertStrategies = upsertConfig.getPartialUpsertStrategies();
    String partialUpsertMergerClass = upsertConfig.getPartialUpsertMergerClass();

    // check if partialUpsertMergerClass is provided then partialUpsertStrategies should be empty
    if (StringUtils.isNotBlank(partialUpsertMergerClass)) {
      Preconditions.checkState(MapUtils.isEmpty(partialUpsertStrategies),
          "If partialUpsertMergerClass is provided then partialUpsertStrategies should be empty");
    } else if (MapUtils.isNotEmpty(partialUpsertStrategies)) {
      List<String> primaryKeyColumns = schema.getPrimaryKeyColumns();
      // validate partial upsert column mergers
      for (Map.Entry<String, UpsertConfig.Strategy> entry : partialUpsertStrategies.entrySet()) {
        String column = entry.getKey();
        UpsertConfig.Strategy columnStrategy = entry.getValue();
        Preconditions.checkState(!primaryKeyColumns.contains(column),
            "Merger cannot be applied to primary key columns");

        if (upsertConfig.getComparisonColumns() != null) {
          Preconditions.checkState(!upsertConfig.getComparisonColumns().contains(column),
              "Merger cannot be applied to comparison column");
        } else {
          Preconditions.checkState(!tableConfig.getValidationConfig().getTimeColumnName().equals(column),
              "Merger cannot be applied to time column");
        }

        FieldSpec fieldSpec = schema.getFieldSpecFor(column);
        Preconditions.checkState(fieldSpec != null, "Merger cannot be applied to non-existing column: %s", column);

        if (columnStrategy == UpsertConfig.Strategy.INCREMENT) {
          Preconditions.checkState(fieldSpec.getDataType().getStoredType().isNumeric(),
              "INCREMENT merger cannot be applied to non-numeric column: %s", column);
          Preconditions.checkState(!schema.getDateTimeNames().contains(column),
              "INCREMENT merger cannot be applied to date time column: %s", column);
          Preconditions.checkState(!schema.getComplexNames().contains(column),
              "INCREMENT merger cannot be applied to complex column: %s", column);
        } else if (columnStrategy == UpsertConfig.Strategy.APPEND || columnStrategy == UpsertConfig.Strategy.UNION) {
          Preconditions.checkState(!fieldSpec.isSingleValueField(),
              "%s merger cannot be applied to single-value column: %s", columnStrategy.toString(), column);
        }
      }
    }
  }

  /// Validates backward compatibility for table config updates.
  /// Checks critical upsert and dedup configuration fields that should not be changed.
  ///
  /// @param newConfig the new table config being applied
  /// @param existingConfig the existing table config
  /// @return list of violations (empty if no violations)
  public static List<String> validateBackwardCompatibility(TableConfig newConfig, TableConfig existingConfig) {
    List<String> violations = new ArrayList<>();
    validateUpsertConfigUpdate(newConfig, existingConfig, violations);
    validateDedupConfigUpdate(newConfig, existingConfig, violations);
    validatePartitionConfigUpdate(newConfig, existingConfig, violations);
    validateMaterializedViewConfigUpdate(newConfig, existingConfig, violations);

    return violations;
  }

  /// Validates that critical upsert configuration fields are not changed during table config update.
  /// Checks: mode, hashFunction, comparisonColumns, timeColumn (when no comparison columns),
  /// deleteRecordColumn, dropOutOfOrderRecord, outOfOrderRecordColumn, and that the update does not turn on partial
  /// upsert, dropOutOfOrderRecord or outOfOrderRecordColumn on a pauseless table, by any of those settings or by adding
  /// the upsert config.
  ///
  /// Partial-upsert strategy maps and the default partial-upsert strategy are intentionally
  /// not validated here — they may be added, removed, or changed on existing tables.
  ///
  /// @param newConfig the new table config being applied
  /// @param existingConfig the existing table config
  /// @param violations list to collect violation messages
  private static void validateUpsertConfigUpdate(TableConfig newConfig, TableConfig existingConfig,
      List<String> violations) {
    // When one of these upsert settings changes, this adds to that field's violation and says why it is unsafe
    if (hasPauselessUnsafeUpsertMode(newConfig) && !hasPauselessUnsafeUpsertMode(existingConfig)) {
      violations.add("pauseless consumption with partial upsert, dropOutOfOrderRecord or outOfOrderRecordColumn "
          + "(merged values, or which records are dropped or marked out of order, can change when a segment is "
          + "recovered after a failure)");
    }
    boolean existingUpsertEnabled = existingConfig.isUpsertEnabled();
    boolean newUpsertEnabled = newConfig.isUpsertEnabled();

    // Check if upsert is being added or removed
    if (existingUpsertEnabled != newUpsertEnabled) {
      if (existingUpsertEnabled) {
        LOGGER.info("upsertConfig is removed from existing upsert table: {}", newConfig.getTableName());
      } else {
        LOGGER.info("upsertConfig is added to existing non-upsert table: {}", newConfig.getTableName());
      }
    } else if (existingUpsertEnabled) {
      UpsertConfig existingUpsertConfig = existingConfig.getUpsertConfig();
      UpsertConfig newUpsertConfig = newConfig.getUpsertConfig();
      assert existingUpsertConfig != null && newUpsertConfig != null;

      if (existingUpsertConfig.getMode() != newUpsertConfig.getMode()) {
        violations.add(
            String.format("upsertConfig.mode (%s -> %s)", existingUpsertConfig.getMode(), newUpsertConfig.getMode()));
      }
      if (existingUpsertConfig.getHashFunction() != newUpsertConfig.getHashFunction()) {
        violations.add(String.format("upsertConfig.hashFunction (%s -> %s)", existingUpsertConfig.getHashFunction(),
            newUpsertConfig.getHashFunction()));
      }
      if (!Objects.equals(existingUpsertConfig.getComparisonColumns(), newUpsertConfig.getComparisonColumns())) {
        violations.add(
            String.format("upsertConfig.comparisonColumns (%s -> %s)", existingUpsertConfig.getComparisonColumns(),
                newUpsertConfig.getComparisonColumns()));
      }
      List<String> existingComparisonColumns = existingUpsertConfig.getComparisonColumns();
      if (existingComparisonColumns == null || existingComparisonColumns.isEmpty()) {
        String existingTimeColumn =
            existingConfig.getValidationConfig() != null ? existingConfig.getValidationConfig().getTimeColumnName()
                : null;
        String newTimeColumn =
            newConfig.getValidationConfig() != null ? newConfig.getValidationConfig().getTimeColumnName() : null;
        if (!Objects.equals(existingTimeColumn, newTimeColumn)) {
          violations.add(
              String.format("timeColumnName (%s -> %s) - used as default comparison column", existingTimeColumn,
                  newTimeColumn));
        }
      }
      if (existingUpsertConfig.isDropOutOfOrderRecord() != newUpsertConfig.isDropOutOfOrderRecord()) {
        violations.add(
            String.format("upsertConfig.dropOutOfOrderRecord (%s -> %s)", existingUpsertConfig.isDropOutOfOrderRecord(),
                newUpsertConfig.isDropOutOfOrderRecord()));
      }
      if (!Objects.equals(existingUpsertConfig.getOutOfOrderRecordColumn(),
          newUpsertConfig.getOutOfOrderRecordColumn())) {
        violations.add(String.format("upsertConfig.outOfOrderRecordColumn (%s -> %s)",
            existingUpsertConfig.getOutOfOrderRecordColumn(), newUpsertConfig.getOutOfOrderRecordColumn()));
      }
      if (!Objects.equals(existingUpsertConfig.getDeleteRecordColumn(), newUpsertConfig.getDeleteRecordColumn())) {
        violations.add(String.format("upsertConfig.deleteRecordColumn (%s -> %s)",
            existingUpsertConfig.getDeleteRecordColumn(), newUpsertConfig.getDeleteRecordColumn()));
      }
    }
  }

  /// Validates that critical dedup configuration fields are not changed during table config update.
  /// Checks: dedupEnabled, hashFunction, dedupTimeColumn, timeColumnName (when dedupTimeColumn not specified).
  ///
  /// @param newConfig the new table config being applied
  /// @param existingConfig the existing table config
  /// @param violations list to collect violation messages
  private static void validateDedupConfigUpdate(TableConfig newConfig, TableConfig existingConfig,
      List<String> violations) {
    boolean existingDedupEnabled = existingConfig.isDedupEnabled();
    boolean newDedupEnabled = newConfig.isDedupEnabled();
    if (existingDedupEnabled != newDedupEnabled) {
      if (existingDedupEnabled) {
        LOGGER.info("dedupConfig is removed from existing dedup table: {}", newConfig.getTableName());
      } else {
        LOGGER.info("dedupConfig is added into the existing non-dedup table: {}", newConfig.getTableName());
      }
    } else if (existingDedupEnabled) {
      DedupConfig existingDedupConfig = existingConfig.getDedupConfig();
      DedupConfig newDedupConfig = newConfig.getDedupConfig();

      if (existingDedupConfig.getHashFunction() != newDedupConfig.getHashFunction()) {
        violations.add(String.format("dedupConfig.hashFunction (%s -> %s)", existingDedupConfig.getHashFunction(),
            newDedupConfig.getHashFunction()));
      }

      if (!Objects.equals(existingDedupConfig.getDedupTimeColumn(), newDedupConfig.getDedupTimeColumn())) {
        violations.add(String.format("dedupConfig.dedupTimeColumn (%s -> %s)", existingDedupConfig.getDedupTimeColumn(),
            newDedupConfig.getDedupTimeColumn()));
      }
      String existingDedupTimeColumn = existingDedupConfig.getDedupTimeColumn();
      if (existingDedupTimeColumn == null || existingDedupTimeColumn.isEmpty()) {
        String existingTimeColumn =
            existingConfig.getValidationConfig() != null ? existingConfig.getValidationConfig().getTimeColumnName()
                : null;
        String newTimeColumn =
            newConfig.getValidationConfig() != null ? newConfig.getValidationConfig().getTimeColumnName() : null;
        if (!Objects.equals(existingTimeColumn, newTimeColumn)) {
          violations.add(
              String.format("timeColumnName (%s -> %s) - used as default dedup time column", existingTimeColumn,
                  newTimeColumn));
        }
      }
    }
  }

  /// Validates materialized-view table identity and task-config consistency.
  /// Identity is declared only via [TableConfig#isMaterializedView()]; task configs alone do not
  /// make a table an MV.
  @VisibleForTesting
  static void validateMaterializedViewInvariants(TableConfig tableConfig) {
    boolean isMaterializedView = tableConfig.isMaterializedView();
    boolean hasMvTaskWithDefinedSql = tableConfig.hasMaterializedViewTaskWithDefinedSql();
    boolean hasMvTask = tableConfig.getMaterializedViewTaskConfigs() != null;

    if (isMaterializedView) {
      Preconditions.checkState(tableConfig.getTableType() == TableType.OFFLINE,
          "Materialized view tables must be OFFLINE, got: %s for table: %s", tableConfig.getTableType(),
          tableConfig.getTableName());
      Preconditions.checkState(hasMvTaskWithDefinedSql,
          "isMaterializedView is true but MaterializedViewTask with non-empty definedSQL is required for table: %s",
          tableConfig.getTableName());
      Preconditions.checkState(!tableConfig.isDimTable(),
          "A table cannot be both isDimTable and isMaterializedView: %s", tableConfig.getTableName());
    }

    if (hasMvTaskWithDefinedSql && !isMaterializedView) {
      throw new IllegalStateException(String.format(
          "MaterializedViewTask is configured but isMaterializedView is not true for table: %s. "
              + "Set \"isMaterializedView\": true or remove MaterializedViewTask.",
          tableConfig.getTableName()));
    }

    if (hasMvTask && !hasMvTaskWithDefinedSql) {
      throw new IllegalStateException(String.format(
          "MaterializedViewTask is configured but definedSQL is missing or empty for table: %s",
          tableConfig.getTableName()));
    }
  }

  /// On upsert/dedup tables, rejects `numPartitions` changes on already-partitioned columns — the one
  /// segmentPartitionConfig change that silently breaks broker query pruning against existing segments.
  /// Adding, removing, and `functionName` / `functionConfig` changes are all allowed. Bypassable with force update.
  private static void validatePartitionConfigUpdate(TableConfig newConfig, TableConfig existingConfig,
      List<String> violations) {
    if (!(existingConfig.isUpsertEnabled() || existingConfig.isDedupEnabled())
        || !(newConfig.isUpsertEnabled() || newConfig.isDedupEnabled())) {
      return;
    }
    Map<String, ColumnPartitionConfig> existingMap = getColumnPartitionMap(existingConfig);
    Map<String, ColumnPartitionConfig> newMap = getColumnPartitionMap(newConfig);
    for (Map.Entry<String, ColumnPartitionConfig> entry : existingMap.entrySet()) {
      ColumnPartitionConfig newCol = newMap.get(entry.getKey());
      if (newCol != null && entry.getValue().getNumPartitions() != newCol.getNumPartitions()) {
        violations.add(String.format(
            "segmentPartitionConfig numPartitions cannot change for upsert/dedup column '%s' (%d -> %d)",
            entry.getKey(), entry.getValue().getNumPartitions(), newCol.getNumPartitions()));
      }
    }
  }

  private static Map<String, ColumnPartitionConfig> getColumnPartitionMap(TableConfig tableConfig) {
    if (tableConfig.getIndexingConfig() == null) {
      return Map.of();
    }
    SegmentPartitionConfig partitionConfig = tableConfig.getIndexingConfig().getSegmentPartitionConfig();
    if (partitionConfig == null || partitionConfig.getColumnPartitionMap() == null) {
      return Map.of();
    }
    return partitionConfig.getColumnPartitionMap();
  }

  private static void validateMaterializedViewConfigUpdate(TableConfig newConfig, TableConfig existingConfig,
      List<String> violations) {
    if (existingConfig.isMaterializedView() != newConfig.isMaterializedView()) {
      violations.add(String.format("isMaterializedView (%s -> %s) cannot be changed; drop and recreate the table",
          existingConfig.isMaterializedView(), newConfig.isMaterializedView()));
    }

    if (!existingConfig.isMaterializedView() && !newConfig.isMaterializedView()) {
      return;
    }

    if (changesCustomMaterializedViewDefinition(newConfig, existingConfig)) {
      violations.add("The materialized view task type and its definedSQL are immutable after creation");
      return;
    }

    String existingDefinedSql = getDefinedSqlFromMaterializedViewTask(existingConfig);
    String newDefinedSql = getDefinedSqlFromMaterializedViewTask(newConfig);
    if (existingDefinedSql != null && newDefinedSql != null && !existingDefinedSql.equals(newDefinedSql)) {
      violations.add("MaterializedViewTask.definedSQL is immutable after MV creation");
    }

    if (existingConfig.isMaterializedView() && !newConfig.hasMaterializedViewTaskWithDefinedSql()) {
      violations.add("MaterializedViewTask with definedSQL cannot be removed from a materialized view table");
    }
  }

  /// A custom refresh task owns the lineage for the results it has already published. A config write cannot
  /// change that task or its defining SQL while keeping those results, including a forced config update.
  private static boolean changesCustomMaterializedViewDefinition(TableConfig newConfig, TableConfig existingConfig) {
    Map<String, String> existing = getRefreshDefinitions(existingConfig);
    Map<String, String> updated = getRefreshDefinitions(newConfig);
    Set<String> builtIn = Set.of(MaterializedViewTask.TASK_TYPE);
    if (builtIn.containsAll(existing.keySet()) && builtIn.containsAll(updated.keySet())) {
      return false;
    }
    return existingConfig.isMaterializedView() != newConfig.isMaterializedView() || !existing.equals(updated);
  }

  private static Map<String, String> getRefreshDefinitions(TableConfig tableConfig) {
    TableTaskConfig tasks = tableConfig.getTaskConfig();
    if (tasks == null || tasks.getTaskTypeConfigsMap() == null) {
      return Map.of();
    }
    Map<String, String> definitions = new HashMap<>();
    tasks.getTaskTypeConfigsMap().forEach((taskType, config) -> {
      String definedSql = config != null ? config.get(MaterializedViewTask.DEFINED_SQL_KEY) : null;
      if (StringUtils.isNotBlank(definedSql)) {
        definitions.put(taskType, definedSql);
      }
    });
    return definitions;
  }

  @Nullable
  private static String getDefinedSqlFromMaterializedViewTask(TableConfig tableConfig) {
    Map<String, String> configs = tableConfig.getMaterializedViewTaskConfigs();
    if (configs == null) {
      return null;
    }
    return configs.get(MaterializedViewTask.DEFINED_SQL_KEY);
  }

  /// Validates task configuration to ensure no conflicting task types are configured.
  @VisibleForTesting
  static void validateTaskConfig(TableConfig tableConfig) {
    TableTaskConfig taskConfig = tableConfig.getTaskConfig();
    if (taskConfig == null || taskConfig.getTaskTypeConfigsMap() == null) {
      return;
    }

    Map<String, Map<String, String>> taskTypeConfigsMap = taskConfig.getTaskTypeConfigsMap();

    String minNumSegmentsPerTaskKey = "minNumSegmentsPerTask";
    if (taskTypeConfigsMap.containsKey(UPSERT_COMPACT_MERGE_TASK_TYPE)
        && taskTypeConfigsMap.containsKey(UPSERT_COMPACTION_TASK_TYPE)) {

      Map<String, String> upsertCompactMergeConfig = taskTypeConfigsMap.get(UPSERT_COMPACT_MERGE_TASK_TYPE);

      if (upsertCompactMergeConfig != null) {
        long minNumSegments = Long.parseLong(
            upsertCompactMergeConfig.getOrDefault(minNumSegmentsPerTaskKey, String.valueOf(2)));

        Preconditions.checkState(minNumSegments > 1, String.format(
            "When %s.%s is set to 1, %s should not be configured to avoid indeterministic behavior. "
                + "Please remove %s configuration or set %s to a value greater than 1.",
            UPSERT_COMPACT_MERGE_TASK_TYPE, minNumSegmentsPerTaskKey, UPSERT_COMPACTION_TASK_TYPE,
            UPSERT_COMPACTION_TASK_TYPE, minNumSegmentsPerTaskKey));
      }
    }
  }

  /// Validates the tier configs
  /// Checks for the right segmentSelectorType and its required properties
  /// Checks for the right storageType and its required properties
  private static void validateTierConfigList(@Nullable List<TierConfig> tierConfigList) {
    if (tierConfigList == null) {
      return;
    }

    Set<String> tierNames = new HashSet<>();
    for (TierConfig tierConfig : tierConfigList) {
      String tierName = tierConfig.getName();
      Preconditions.checkState(!tierName.isEmpty(), "Tier name cannot be blank");
      Preconditions.checkState(tierNames.add(tierName), "Tier name: %s already exists in tier configs", tierName);

      String segmentSelectorType = tierConfig.getSegmentSelectorType();
      if (segmentSelectorType.equalsIgnoreCase(TierFactory.TIME_SEGMENT_SELECTOR_TYPE)) {
        String segmentAge = tierConfig.getSegmentAge();
        Preconditions.checkState(segmentAge != null,
            "Must provide 'segmentAge' for segmentSelectorType: %s in tier: %s", segmentSelectorType, tierName);
        Preconditions.checkState(TimeUtils.isPeriodValid(segmentAge),
            "segmentAge: %s must be a valid period string (eg. 30d, 24h) in tier: %s", segmentAge, tierName);
      } else if (!segmentSelectorType.equalsIgnoreCase(TierFactory.FIXED_SEGMENT_SELECTOR_TYPE)) {
        throw new IllegalStateException(
            "Unsupported segmentSelectorType: " + segmentSelectorType + " in tier: " + tierName);
      }

      String storageType = tierConfig.getStorageType();
      String serverTag = tierConfig.getServerTag();
      if (storageType.equalsIgnoreCase(TierFactory.PINOT_SERVER_STORAGE_TYPE)) {
        Preconditions.checkState(serverTag != null, "Must provide 'serverTag' for storageType: %s in tier: %s",
            storageType, tierName);
        Preconditions.checkState(TagNameUtils.isServerTag(serverTag),
            "serverTag: %s must have a valid server tag format (<tenantName>_OFFLINE or <tenantName>_REALTIME) in "
                + "tier: %s", serverTag, tierName);
      } else {
        throw new IllegalStateException("Unsupported storageType: " + storageType + " in tier: " + tierName);
      }
    }
  }

  /// Validates [IndexingConfig] and [FieldConfig]s, ensures that:
  /// - No conflicting index configs
  /// - All referenced columns exist in the schema
  /// - Proper dependency between index types (e.g. inverted index columns must have dictionary)
  private static void validateIndexingConfigAndFieldConfigList(TableConfig tableConfig, Schema schema) {
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
    List<FieldConfig> fieldConfigs = tableConfig.getFieldConfigList();
    if (CollectionUtils.isNotEmpty(fieldConfigs)) {
      Set<String> seenColumns = new HashSet<>();
      for (FieldConfig fieldConfig : fieldConfigs) {
        String column = fieldConfig.getName();
        Preconditions.checkState(seenColumns.add(column), "Duplicate FieldConfig for column: %s", column);
        Preconditions.checkState(schema.hasColumn(column), "Failed to find column: %s in schema", column);
      }
    }

    Map<String, FieldIndexConfigs> indexConfigsMap;
    try {
      indexConfigsMap = FieldIndexConfigsUtil.createIndexConfigsByColName(tableConfig, schema);
    } catch (Exception e) {
      throw new IllegalStateException("Failed to create FieldIndexConfigs", e);
    }
    List<IndexType<?, ?, ?>> allIndexes = IndexService.getInstance().getAllIndexes();
    for (Map.Entry<String, FieldIndexConfigs> entry : indexConfigsMap.entrySet()) {
      String column = entry.getKey();
      FieldSpec fieldSpec = schema.getFieldSpecFor(column);
      Preconditions.checkState(fieldSpec != null, "Failed to find column: %s in schema", column);
      FieldIndexConfigs indexConfigs = entry.getValue();
      validateGorillaCompressionCodecIfPresent(indexConfigs.getConfig(StandardIndexes.forward()), fieldSpec, column);
      for (IndexType<?, ?, ?> indexType : allIndexes) {
        indexType.validate(indexConfigs, fieldSpec, tableConfig);
      }
    }

    // Null value vector backfill on the time column needs the whole table config (for the time column name), so it
    // cannot be validated by NullValueIndexType.validate which only sees one field at a time.
    validateNullValueVectorBackfillForTimeColumn(tableConfig, schema, indexConfigsMap);

    validateMultiColumnTextIndex(indexingConfig.getMultiColumnTextIndexConfig());

    // OPEN_STRUCT materialized child columns use a reserved separator '$' in their name. When any
    // schema field is OPEN_STRUCT, reject ALL columns (including OPEN_STRUCT parents themselves)
    // whose names contain '$'. This prevents naming collisions: a parent named 'a$b' would produce
    // children 'a$b$key', which parseParentColumn() would misparse as parent 'a' and key 'b$key'.
    // This validation runs here (with full schema access) rather than per-field because each
    // OpenStructIndexType.validate() call only sees one field at a time.
    boolean anyOpenStruct = schema.getAllFieldSpecs().stream()
        .anyMatch(fs -> fs.getDataType() == DataType.OPEN_STRUCT);
    if (anyOpenStruct) {
      for (FieldSpec fieldSpec : schema.getAllFieldSpecs()) {
        Preconditions.checkState(
            !OpenStructNaming.isMaterializedOpenStructColumn(fieldSpec.getName()),
            "Schema column '%s' contains reserved OPEN_STRUCT separator '%s'",
            fieldSpec.getName(), OpenStructNaming.SEPARATOR);
      }
    }

    // Star-tree index config is not managed by FieldIndexConfigs, and we need to validate it separately.
    List<StarTreeIndexConfig> starTreeIndexConfigs = indexingConfig.getStarTreeIndexConfigs();
    if (CollectionUtils.isNotEmpty(starTreeIndexConfigs)) {
      validateStarTreeIndexConfigs(starTreeIndexConfigs, indexConfigsMap, schema,
          TimestampIndexUtils.extractColumnsWithGranularity(tableConfig));
    }

    // TIMESTAMP index is not managed by FieldIndexConfigs, and we need to validate it separately.
    if (CollectionUtils.isNotEmpty(fieldConfigs)) {
      for (FieldConfig fieldConfig : fieldConfigs) {
        TimestampConfig timestampConfig = fieldConfig.getTimestampConfig();
        if (timestampConfig != null) {
          String column = fieldConfig.getName();
          FieldSpec fieldSpec = schema.getFieldSpecFor(column);
          Preconditions.checkState(fieldSpec != null, "Failed to find column: %s in schema", column);
          Preconditions.checkState(fieldSpec.getDataType().getStoredType() == DataType.LONG,
              "Cannot create TIMESTAMP index on column: %s of stored type other than LONG", column);
          Preconditions.checkState(fieldSpec.isSingleValueField(),
              "Cannot create TIMESTAMP index on multi-value column: %s", column);
        }
      }
    }

    // Sorted column is not managed by FieldIndexConfigs, and we need to validate it separately.
    List<String> sortedColumns = indexingConfig.getSortedColumn();
    if (CollectionUtils.isNotEmpty(sortedColumns)) {
      for (String column : sortedColumns) {
        FieldSpec fieldSpec = schema.getFieldSpecFor(column);
        Preconditions.checkState(fieldSpec != null, "Failed to find sorted column: %s in schema", column);
        Preconditions.checkState(fieldSpec.isSingleValueField(), "Cannot sort on multi-value column: %s", column);
      }
    }

    // Partition column is not managed by FieldIndexConfigs, and we need to validate it separately.
    SegmentPartitionConfig segmentPartitionConfig = indexingConfig.getSegmentPartitionConfig();
    if (segmentPartitionConfig != null) {
      Map<String, ColumnPartitionConfig> columnPartitionMap = segmentPartitionConfig.getColumnPartitionMap();
      if (MapUtils.isNotEmpty(columnPartitionMap)) {
        for (String column : columnPartitionMap.keySet()) {
          FieldSpec fieldSpec = schema.getFieldSpecFor(column);
          Preconditions.checkState(fieldSpec != null, "Failed to find partition column: %s in schema", column);
          Preconditions.checkState(fieldSpec.isSingleValueField(), "Cannot partition on multi-value column: %s",
              column);
        }
      }
    }
  }

  /// Rejects a null value vector backfill opt-in on the time column when its default null value is outside the valid
  /// time range.
  ///
  /// In that case ingestion substitutes the ingestion-time current time for null rows (see
  /// [NullValueTransformerUtils#isDefaultTimeValueInValidRange]) while the segment metadata records the field spec's
  /// default null value. A backfill scan compares against the recorded default, so it would never match: the column
  /// would silently keep its nulls unmarked and be recorded as containing no nulls. A time column with an explicit
  /// in-range default null value is stored as-is and is therefore allowed.
  private static void validateNullValueVectorBackfillForTimeColumn(TableConfig tableConfig, Schema schema,
      Map<String, FieldIndexConfigs> indexConfigsMap) {
    String timeColumnName = tableConfig.getValidationConfig().getTimeColumnName();
    if (StringUtils.isEmpty(timeColumnName)) {
      return;
    }
    FieldIndexConfigs indexConfigs = indexConfigsMap.get(timeColumnName);
    if (indexConfigs == null || !indexConfigs.getConfig(StandardIndexes.nullValueVector()).isBackfill()) {
      return;
    }
    DateTimeFieldSpec timeColumnSpec = schema.getSpecForTimeColumn(timeColumnName);
    Preconditions.checkState(timeColumnSpec != null, "Failed to find time column: %s in schema", timeColumnName);
    Preconditions.checkState(NullValueTransformerUtils.isDefaultTimeValueInValidRange(timeColumnSpec),
        "Null value vector backfill is not supported for time column: %s with default null value: %s outside the valid "
            + "time range, because ingestion stores the current time for null values instead of the default null value",
        timeColumnName, timeColumnSpec.getDefaultNullValueString());
  }

  private static void validateMultiColumnTextIndex(MultiColumnTextIndexConfig multiColTextIndex) {
    if (multiColTextIndex == null) {
      return;
    }

    Preconditions.checkState(multiColTextIndex.getColumns() != null && !multiColTextIndex.getColumns().isEmpty(),
        "Multi-column text index's list of columns can't be empty");

    checkForDuplicates(multiColTextIndex.getColumns());

    if (multiColTextIndex.getProperties() != null) {
      for (String key : multiColTextIndex.getProperties().keySet()) {
        Preconditions.checkState(MultiColumnTextMetadata.isValidSharedProperty(key),
            "Multi-column text index doesn't allow: %s as shared property", key);
      }
    }

    if (multiColTextIndex.getPerColumnProperties() != null) {
      for (String column : multiColTextIndex.getPerColumnProperties().keySet()) {
        Preconditions.checkState(multiColTextIndex.getColumns().contains(column),
            "Multi-column text index per-column property refers to unknown column: %s", column);

        for (String key : multiColTextIndex.getPerColumnProperties().get(column).keySet()) {
          Preconditions.checkState(MultiColumnTextMetadata.isValidPerColumnProperty(key),
              "Multi-column text index doesn't allow: %s as property for column: %s", key, column);
        }
      }
    }
  }

  /// Validates [StarTreeIndexConfig]s, ensures that:
  /// - Dimensions must be dictionary encoded
  /// - 'dimensionsSplitOrder' contains all dimensions in 'skipStarNodeCreationForDimensions'
  /// - Either functionColumnPairs or aggregationConfigs must be specified, but not both
  /// - All referenced columns exist in the schema and are single-valued
  ///
  /// `timestampIndexColumns` holds the TIMESTAMP-index derived columns (e.g. `$ts$DAY`) declared via
  /// [TimestampConfig#getGranularities()]. These are materialized as dictionary-encoded single-value TIMESTAMP
  /// columns at segment generation time (see [TimestampIndexUtils#applyTimestampIndex(TableConfig, Schema)]), so
  /// they are absent from the schema at config-validation time and are accepted here without a schema lookup.
  private static void validateStarTreeIndexConfigs(List<StarTreeIndexConfig> starTreeIndexConfigs,
      Map<String, FieldIndexConfigs> indexConfigsMap, Schema schema, Set<String> timestampIndexColumns) {
    Set<String> dimensionColumns = new HashSet<>();
    for (StarTreeIndexConfig starTreeIndexConfig : starTreeIndexConfigs) {
      // Validate dimension columns are dictionary encoded
      List<String> dimensionsSplitOrder = starTreeIndexConfig.getDimensionsSplitOrder();
      assert CollectionUtils.isNotEmpty(dimensionsSplitOrder);
      for (String dimension : dimensionsSplitOrder) {
        if (timestampIndexColumns.contains(dimension)) {
          dimensionColumns.add(dimension);
          continue;
        }
        FieldIndexConfigs indexConfigs = indexConfigsMap.get(dimension);
        Preconditions.checkState(indexConfigs != null,
            "Failed to find dimension column: %s specified in star-tree index config in schema", dimension);
        Preconditions.checkState(indexConfigs.getConfig(StandardIndexes.dictionary()).isEnabled(),
            "Cannot create star-tree index on dimension column: %s without dictionary", dimension);
        dimensionColumns.add(dimension);
      }

      // Validate 'dimensionsSplitOrder' contains all dimensions in 'skipStarNodeCreationForDimensions'
      List<String> skipStarNodeCreationForDimensions = starTreeIndexConfig.getSkipStarNodeCreationForDimensions();
      if (CollectionUtils.isNotEmpty(skipStarNodeCreationForDimensions)) {
        //noinspection SlowListContainsAll
        Preconditions.checkState(dimensionsSplitOrder.containsAll(skipStarNodeCreationForDimensions),
            "Can not skip star-node creation for dimensions not in the split order, dimensionsSplitOrder: %s, "
                + "skipStarNodeCreationForDimensions: %s", dimensionsSplitOrder, skipStarNodeCreationForDimensions);
      }

      List<String> functionColumnPairs = starTreeIndexConfig.getFunctionColumnPairs();
      List<StarTreeAggregationConfig> aggregationConfigs = starTreeIndexConfig.getAggregationConfigs();
      Preconditions.checkState(
          (functionColumnPairs != null && aggregationConfigs == null) || (functionColumnPairs == null
              && aggregationConfigs != null),
          "Either 'functionColumnPairs' or 'aggregationConfigs' must be specified, but not both");
      Set<AggregationFunctionColumnPair> functionColumnPairsSet = new HashSet<>();
      Set<AggregationFunctionColumnPair> storedTypes = new HashSet<>();
      Set<String> aggregatedColumns = new HashSet<>();
      // A null-aware star-tree stores COUNT per column rather than collapsing every COUNT to COUNT(*), so the column
      // of a COUNT pair has to be kept and validated against the schema
      boolean nullHandlingEnabled = starTreeIndexConfig.isNullHandlingEnabled();
      if (functionColumnPairs != null) {
        for (String functionColumnPair : functionColumnPairs) {
          AggregationFunctionColumnPair columnPair;
          try {
            columnPair = AggregationFunctionColumnPair.fromColumnName(functionColumnPair, nullHandlingEnabled);
          } catch (Exception e) {
            throw new IllegalStateException("Invalid StarTreeIndex config: " + functionColumnPair + ". Must be"
                + "in the form <Aggregation function>__<Column name>");
          }

          if (!functionColumnPairsSet.add(columnPair)) {
            throw new IllegalStateException("Duplicate function column pair: " + functionColumnPair);
          }

          AggregationFunctionColumnPair storedType = AggregationFunctionColumnPair.resolveToStoredType(columnPair);
          if (!storedTypes.add(storedType)) {
            LOGGER.warn("StarTreeIndex config duplication: {} already matches existing function column pair: {}. ",
                columnPair, storedType);
          }
          String column = columnPair.getColumn();
          if (!column.equals(AggregationFunctionColumnPair.STAR)) {
            aggregatedColumns.add(column);
          } else if (columnPair.getFunctionType() != AggregationFunctionType.COUNT) {
            throw new IllegalStateException("Non-COUNT function set the column as '*' in the functionColumnPair: "
                + functionColumnPair + ". Please configure an actual column for the function");
          }
        }
      }
      if (aggregationConfigs != null) {
        for (StarTreeAggregationConfig aggregationConfig : aggregationConfigs) {
          AggregationFunctionColumnPair columnPair;
          try {
            columnPair = AggregationFunctionColumnPair.fromAggregationConfig(aggregationConfig, nullHandlingEnabled);
          } catch (Exception e) {
            throw new IllegalStateException("Invalid StarTreeIndex config: " + aggregationConfig);
          }

          if (!functionColumnPairsSet.add(columnPair)) {
            throw new IllegalStateException("Duplicate function column pair: " + columnPair + ". If you want multiple"
                + " pre-aggregations on the same column with the same aggregation function but with different"
                + " configuration parameters, specify them in separate star-tree index configurations");
          }

          AggregationFunctionColumnPair storedType = AggregationFunctionColumnPair.resolveToStoredType(columnPair);
          if (!storedTypes.add(storedType)) {
            LOGGER.warn("StarTreeIndex config duplication: {} already matches existing function column pair: {}. ",
                columnPair, storedType);
          }
          // Create the value aggregator the same way the star-tree builder does, so that invalid function parameters
          // fail the config validation instead of the segment creation
          AggregationFunctionType storedFunctionType = storedType.getFunctionType();
          Map<String, Object> functionParameters = aggregationConfig.getFunctionParameters();
          try {
            ValueAggregatorFactory.getValueAggregator(storedFunctionType,
                StarTreeBuilderUtils.expressionContextFromFunctionParameters(storedFunctionType,
                    functionParameters != null ? functionParameters : Map.of()));
          } catch (Exception e) {
            throw new IllegalStateException("Invalid function parameters in StarTreeIndex config: " + aggregationConfig,
                e);
          }
          String column = columnPair.getColumn();
          if (!column.equals(AggregationFunctionColumnPair.STAR)) {
            aggregatedColumns.add(column);
          } else if (columnPair.getFunctionType() != AggregationFunctionType.COUNT) {
            throw new IllegalStateException("Non-COUNT function set the column as '*' in the aggregationConfig for "
                + "function: " + aggregationConfig.getAggregationFunction()
                + ". Please configure an actual column for the function");
          }
        }
      }

      for (String column : Iterables.concat(dimensionColumns, aggregatedColumns)) {
        if (timestampIndexColumns.contains(column)) {
          continue;
        }
        FieldSpec fieldSpec = schema.getFieldSpecFor(column);
        Preconditions.checkState(fieldSpec != null,
            "Failed to find column: %s specified in star-tree index config in schema", column);
        Preconditions.checkState(fieldSpec.getDataType() != DataType.MAP,
            "Star-tree index cannot be created on MAP column: %s", column);
      }

      for (String column : dimensionColumns) {
        if (timestampIndexColumns.contains(column)) {
          continue;
        }
        FieldSpec fieldSpec = schema.getFieldSpecFor(column);
        Preconditions.checkState(fieldSpec.isSingleValueField(),
            "Star-tree dimension columns must be single-value, but found multi-value column: %s", column);
      }
    }
  }

  private static void sanitize(TableConfig tableConfig) {
    tableConfig.setIndexingConfig(sanitizeIndexingConfig(tableConfig.getIndexingConfig()));
  }

  private static IndexingConfig sanitizeIndexingConfig(IndexingConfig indexingConfig) {
    indexingConfig.setInvertedIndexColumns(sanitizeListBasedIndexingColumns(indexingConfig.getInvertedIndexColumns()));
    indexingConfig.setNoDictionaryColumns(sanitizeListBasedIndexingColumns(indexingConfig.getNoDictionaryColumns()));
    indexingConfig.setSortedColumn(sanitizeListBasedIndexingColumns(indexingConfig.getSortedColumn()));
    indexingConfig.setBloomFilterColumns(sanitizeListBasedIndexingColumns(indexingConfig.getBloomFilterColumns()));
    indexingConfig.setOnHeapDictionaryColumns(
        sanitizeListBasedIndexingColumns(indexingConfig.getOnHeapDictionaryColumns()));
    indexingConfig.setRangeIndexColumns(sanitizeListBasedIndexingColumns(indexingConfig.getRangeIndexColumns()));
    indexingConfig.setVarLengthDictionaryColumns(
        sanitizeListBasedIndexingColumns(indexingConfig.getVarLengthDictionaryColumns()));
    return indexingConfig;
  }

  private static List<String> sanitizeListBasedIndexingColumns(List<String> indexingColumns) {
    if (indexingColumns != null) {
      // Disregard the empty string value for indexing columns
      return indexingColumns.stream().filter(v -> !v.isEmpty()).collect(Collectors.toList());
    }
    return null;
  }

  /// Ensure that the table config has the minimum number of replicas set as per cluster configs.
  public static void ensureMinReplicas(TableConfig tableConfig, int defaultTableMinReplicas) {
    SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
    int replication = tableConfig.getReplication();
    if (replication < defaultTableMinReplicas) {
      LOGGER.info("Creating table with minimum replication factor of: {} instead of requested replication: {}",
          defaultTableMinReplicas, replication);
      validationConfig.setReplication(String.valueOf(defaultTableMinReplicas));
    }
  }

  /// Ensure the table config has storage quota set as per cluster configs.
  /// If it doesn't, set the quota config into the table config
  public static void ensureStorageQuotaConstraints(TableConfig tableConfig, String maxAllowedSize) {
    // Dim tables must adhere to cluster level storage size limits
    if (tableConfig.isDimTable()) {
      QuotaConfig quotaConfig = tableConfig.getQuotaConfig();
      long maxAllowedSizeInBytes = DataSizeUtils.toBytes(maxAllowedSize);

      if (quotaConfig == null) {
        // set a default storage quota
        tableConfig.setQuotaConfig(new QuotaConfig(maxAllowedSize, null));
        LOGGER.info("Assigning default storage quota ({}) for dimension table: {}", maxAllowedSize,
            tableConfig.getTableName());
      } else {
        if (quotaConfig.getStorage() == null) {
          // set a default storage quota and keep the RPS value and the enforcement modes
          tableConfig.setQuotaConfig(new QuotaConfig(maxAllowedSize, quotaConfig.getMaxQueriesPerSecond(),
              quotaConfig.getStorageQuotaEnforcementMode(), quotaConfig.getQueryQuotaEnforcementMode()));
          LOGGER.info("Assigning default storage quota ({}) for dimension table: {}", maxAllowedSize,
              tableConfig.getTableName());
        } else {
          if (quotaConfig.getStorageInBytes() > maxAllowedSizeInBytes) {
            throw new IllegalStateException(
                String.format("Exceeded storage size for dimension table. Requested size: %d, Max allowed size: %d",
                    quotaConfig.getStorageInBytes(), maxAllowedSizeInBytes));
          }
        }
      }
    }
  }

  /// Consistency checks across the offline and realtime counterparts of a hybrid table
  public static void verifyHybridTableConfigs(String rawTableName, TableConfig offlineTableConfig,
      TableConfig realtimeTableConfig) {
    Preconditions.checkNotNull(offlineTableConfig,
        "Found null offline table config in hybrid table check for table: %s", rawTableName);
    Preconditions.checkNotNull(realtimeTableConfig,
        "Found null realtime table config in hybrid table check for table: %s", rawTableName);
    LOGGER.info("Validating realtime and offline configs for the hybrid table: {}", rawTableName);
    SegmentsValidationAndRetentionConfig offlineSegmentConfig = offlineTableConfig.getValidationConfig();
    SegmentsValidationAndRetentionConfig realtimeSegmentConfig = realtimeTableConfig.getValidationConfig();
    String offlineTimeColumnName = offlineSegmentConfig.getTimeColumnName();
    String realtimeTimeColumnName = realtimeSegmentConfig.getTimeColumnName();
    if (offlineTimeColumnName == null || realtimeTimeColumnName == null) {
      throw new IllegalStateException(String.format(
          "'timeColumnName' cannot be null for table: %s! Offline time column name: %s. Realtime time column name: %s",
          rawTableName, offlineTimeColumnName, realtimeTimeColumnName));
    }
    if (!offlineTimeColumnName.equals(realtimeTimeColumnName)) {
      throw new IllegalStateException(String.format(
          "Time column names are different for table: %s! Offline time column name: %s. Realtime time column name: %s",
          rawTableName, offlineTimeColumnName, realtimeTimeColumnName));
    }
    TenantConfig offlineTenantConfig = offlineTableConfig.getTenantConfig();
    TenantConfig realtimeTenantConfig = realtimeTableConfig.getTenantConfig();
    String offlineBroker =
        offlineTenantConfig.getBroker() == null ? TagNameUtils.DEFAULT_TENANT_NAME : offlineTenantConfig.getBroker();
    String realtimeBroker =
        realtimeTenantConfig.getBroker() == null ? TagNameUtils.DEFAULT_TENANT_NAME : realtimeTenantConfig.getBroker();
    if (!offlineBroker.equals(realtimeBroker)) {
      throw new IllegalArgumentException(String.format(
          "Broker Tenants are different for table: %s! Offline broker tenant name: %s, Realtime broker tenant name: %s",
          rawTableName, offlineBroker, realtimeBroker));
    }
  }

  public static void checkForDuplicates(List<String> columns) {
    Set<String> seen = new HashSet<>(columns.size());
    Set<String> duplicates = new HashSet<>(columns.size());

    for (String item : columns) {
      if (!seen.add(item)) {
        duplicates.add(item);
      }
    }

    if (!duplicates.isEmpty()) {
      throw new IllegalStateException("Cannot create TEXT index on duplicate columns: " + duplicates);
    }
  }

  /// Checks if the table config has inconsistent state configurations that could cause
  /// data inconsistency during force commit/reload operations.
  ///
  /// @param tableConfig the table config to check, may be null
  /// @return true if the table has inconsistent state configs, false if tableConfig is null or no issues found
  public static boolean isTableTypeInconsistentDuringConsumption(@Nullable TableConfig tableConfig) {
    if (tableConfig == null) {
      return false;
    }
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    if (upsertConfig == null) {
      return false;
    }
    return (upsertConfig.getMode() == UpsertConfig.Mode.PARTIAL || upsertConfig.isDropOutOfOrderRecord()
        || upsertConfig.getOutOfOrderRecordColumn() != null);
  }

  /// Validation types that can be skipped through the `validationTypesToSkip` parameter. A type is skipped when the
  /// types to skip contain it or `ALL`, see [#isSkipped].
  public enum ValidationType {
    /// Every type below, and the table config validation in [TableConfigUtils#validate] except its Groovy policy check
    ALL,
    /// Validation of the task configs
    TASK,
    /// Validation of the upsert config of an upsert table
    UPSERT,
    /// Validation of the dedup config of a dedup table
    DEDUP,
    /// Validation of the instance assignment on table creation and update: the controller computes the instance
    /// partitions the table would get from the current instances, and validates them
    INSTANCE_ASSIGNMENT,
    /// Validation of the tenants on the validate and tune endpoints; creating or updating a table always validates
    /// them
    TENANT,
    /// Validation of the minion instances for the task configs on the validate and tune endpoints; creating or
    /// updating a table always validates them
    MINION_INSTANCES;

    /// Returns whether this validation type is skipped, that is whether the given types to skip contain it or `ALL`.
    /// `null` skips nothing.
    public boolean isSkipped(@Nullable EnumSet<ValidationType> skipTypes) {
      return skipTypes != null && (skipTypes.contains(this) || skipTypes.contains(ALL));
    }
  }

  /// needsEmptySegmentPruner checks if EmptySegmentPruner is needed for a TableConfig.
  /// @param tableConfig Input table config.
  public static boolean needsEmptySegmentPruner(TableConfig tableConfig) {
    if (isKinesisConfigured(tableConfig)) {
      return true;
    }
    RoutingConfig routingConfig = tableConfig.getRoutingConfig();
    if (routingConfig == null) {
      return false;
    }
    List<String> segmentPrunerTypes = routingConfig.getSegmentPrunerTypes();
    if (segmentPrunerTypes == null || segmentPrunerTypes.isEmpty()) {
      return false;
    }
    for (String segmentPrunerType : segmentPrunerTypes) {
      if (RoutingConfig.EMPTY_SEGMENT_PRUNER_TYPE.equalsIgnoreCase(segmentPrunerType)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isKinesisConfigured(TableConfig tableConfig) {
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
    if (indexingConfig != null) {
      Map<String, String> streamConfig = indexingConfig.getStreamConfigs();
      if (streamConfig != null && KINESIS_STREAM_TYPE.equals(streamConfig.get(StreamConfigProperties.STREAM_TYPE))) {
        return true;
      }
    }
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig == null) {
      return false;
    }
    StreamIngestionConfig streamIngestionConfig = ingestionConfig.getStreamIngestionConfig();
    if (streamIngestionConfig == null) {
      return false;
    }
    for (Map<String, String> config : streamIngestionConfig.getStreamConfigMaps()) {
      if (config != null && KINESIS_STREAM_TYPE.equals(config.get(StreamConfigProperties.STREAM_TYPE))) {
        return true;
      }
    }
    return false;
  }

  private static boolean isRoutingStrategyAllowedForUpsert(RoutingConfig routingConfig) {
    String instanceSelectorType = routingConfig.getInstanceSelectorType();
    return UPSERT_DEDUP_ALLOWED_ROUTING_STRATEGIES.stream().anyMatch(x -> x.equalsIgnoreCase(instanceSelectorType));
  }

  /// Helper method to extract [TableConfig] in updated syntax from current [TableConfig].
  ///
  /// - Moves all index configs to `FieldConfig.indexes`
  /// - Cleans up index related configs from [IndexingConfig] and deprecated field-level [FieldConfig] fields
  public static TableConfig createTableConfigFromOldFormat(TableConfig tableConfig, Schema schema) {
    TableConfig clone = new TableConfig(tableConfig);
    for (IndexType<?, ?, ?> indexType : IndexService.getInstance().getAllIndexes()) {
      // get all the index data in new format
      indexType.convertToNewFormat(clone, schema);
    }
    // Clean up deprecated field-level config from all FieldConfig items.
    if (clone.getFieldConfigList() != null) {
      List<FieldConfig> cleanFieldConfigList = new ArrayList<>();
      for (FieldConfig fieldConfig : clone.getFieldConfigList()) {
        cleanFieldConfigList.add(clearDeprecatedFieldConfigOptions(fieldConfig));
      }
      clone.setFieldConfigList(cleanFieldConfigList);
    }
    return clone;
  }

  // Legacy setters are required to clear converted fields.
  @SuppressWarnings({"deprecation", "removal"})
  private static FieldConfig clearDeprecatedFieldConfigOptions(FieldConfig fieldConfig) {
    return new FieldConfig.Builder(fieldConfig)
        .withEncodingType(null)
        .withIndexTypes(null)
        .withCompressionCodec(null)
        .withProperties(null)
        .build();
  }

  public static boolean isCommitTimeCompactionEnabled(TableConfig tableConfig) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    return upsertConfig != null && upsertConfig.isEnableCommitTimeCompaction();
  }

  /// Helper method to convert from legacy/deprecated configs into current version of TableConfig.
  ///
  /// - Moves deprecated ingestion related configs into Ingestion Config.
  /// - The conversion happens in-place, the specified tableConfig is mutated in-place.
  ///
  /// @param tableConfig Input table config.
  @SuppressWarnings("deprecation")
  public static void convertFromLegacyTableConfig(TableConfig tableConfig) {
    // It is possible that indexing as well as ingestion configs exist, in which case we always honor ingestion config.
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    BatchIngestionConfig batchIngestionConfig =
        (ingestionConfig != null) ? ingestionConfig.getBatchIngestionConfig() : null;

    SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
    String segmentPushType = validationConfig.getSegmentPushType();
    String segmentPushFrequency = validationConfig.getSegmentPushFrequency();

    if (batchIngestionConfig == null) {
      // Only create the config if any of the deprecated config is not null.
      if (segmentPushType != null || segmentPushFrequency != null) {
        batchIngestionConfig = new BatchIngestionConfig(null, segmentPushType, segmentPushFrequency);
      }
    } else {
      // This should not happen typically, but since we are in repair mode, might as well cover this corner case.
      if (batchIngestionConfig.getSegmentIngestionType() == null) {
        batchIngestionConfig.setSegmentIngestionType(segmentPushType);
      }
      if (batchIngestionConfig.getSegmentIngestionFrequency() == null) {
        batchIngestionConfig.setSegmentIngestionFrequency(segmentPushFrequency);
      }
    }

    StreamIngestionConfig streamIngestionConfig =
        (ingestionConfig != null) ? ingestionConfig.getStreamIngestionConfig() : null;
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();

    if (streamIngestionConfig == null) {
      // Only set the new config if the deprecated one is set.
      Map<String, String> streamConfigs = indexingConfig.getStreamConfigs();
      if (MapUtils.isNotEmpty(streamConfigs)) {
        streamIngestionConfig = new StreamIngestionConfig(List.of(streamConfigs));
      }
    }

    if (ingestionConfig == null) {
      if (batchIngestionConfig != null || streamIngestionConfig != null) {
        ingestionConfig = new IngestionConfig();
        ingestionConfig.setBatchIngestionConfig(batchIngestionConfig);
        ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
      }
    } else {
      ingestionConfig.setBatchIngestionConfig(batchIngestionConfig);
      ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    }

    // Set the new config fields.
    tableConfig.setIngestionConfig(ingestionConfig);

    // Clear the deprecated ones.
    indexingConfig.setStreamConfigs(null);
    validationConfig.setSegmentPushFrequency(null);
    validationConfig.setSegmentPushType(null);
  }

  /// Helper method to create a new TableConfig by overwriting the original TableConfig with tier specific configs, so
  /// that the consumers of TableConfig don't have to handle tier overwrites themselves. To begin with, we only
  /// consider to overwrite the index configs in `tableIndexConfig` and `fieldConfigList`, e.g.
  ///
  /// {
  ///   "tableIndexConfig": {
  ///     ... // configs allowed in IndexingConfig, for default tier
  ///     "tierOverwrites": {
  ///       "hotTier": {...}, // configs allowed in IndexingConfig, for hot tier
  ///       "coldTier": {...} // configs allowed in IndexingConfig, for cold tier
  ///     }
  ///   }
  ///   "fieldConfigList": \[
  ///     {
  ///       ... // configs allowed in FieldConfig, for default tier
  ///       "tierOverwrites": {
  ///         "hotTier": {...}, // configs allowed in FieldConfig, for hot tier
  ///         "coldTier": {...} // configs allowed in FieldConfig, for cold tier
  ///       }
  ///     },
  ///     ...
  ///   \]
  /// }
  ///
  /// Overwriting is to extract tier specific configs from those `tierOverwrites` sections and replace the
  /// corresponding configs set for default tier.
  ///
  /// TODO: Other tier specific configs like segment assignment policy may be handled in this helper method too, to
  ///       keep tier overwrites transparent to consumers of TableConfig.
  ///
  /// @param tableConfig the input table config which is kept intact
  /// @param tier        the target tier to overwrite the table config
  /// @return a new table config overwritten for the tier, or the original table if overwriting doesn't happen.
  public static TableConfig overwriteTableConfigForTier(TableConfig tableConfig, @Nullable String tier) {
    if (tier == null) {
      return tableConfig;
    }
    try {
      IndexingConfig effectiveIndexing = applyIndexingConfigTierOverride(tableConfig.getIndexingConfig(), tier);
      List<FieldConfig> effectiveFields = applyFieldConfigListTierOverrides(tableConfig.getFieldConfigList(), tier);
      if (effectiveIndexing == tableConfig.getIndexingConfig()
          && effectiveFields == tableConfig.getFieldConfigList()) {
        return tableConfig;
      }
      TableConfig overwritten = new TableConfig(tableConfig);
      overwritten.setIndexingConfig(effectiveIndexing);
      overwritten.setFieldConfigList(effectiveFields);
      return overwritten;
    } catch (IOException e) {
      LOGGER.warn("Failed to overwrite table config for tier: {} for table: {}", tier, tableConfig.getTableName(), e);
      return tableConfig;
    }
  }

  private static TableConfig overwriteTableConfigForConsumingSegmentTier(TableConfig tableConfig) {
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
    if (indexingConfig != null) {
      JsonNode tierOverwrite = getTierOverwrite(indexingConfig.getTierOverwrites(), CONSUMING_SEGMENT_TIER);
      if (tierOverwrite != null) {
        Preconditions.checkState(tierOverwrite.isObject(),
            "tableIndexConfig.tierOverwrites.%s must be a JSON object", CONSUMING_SEGMENT_TIER);
      }
    }
    List<FieldConfig> fieldConfigList = tableConfig.getFieldConfigList();
    if (fieldConfigList != null) {
      for (FieldConfig fieldConfig : fieldConfigList) {
        JsonNode tierOverwrite = getTierOverwrite(fieldConfig.getTierOverwrites(), CONSUMING_SEGMENT_TIER);
        if (tierOverwrite != null) {
          Preconditions.checkState(tierOverwrite.isObject(),
              "fieldConfigList[%s].tierOverwrites.%s must be a JSON object", fieldConfig.getName(),
              CONSUMING_SEGMENT_TIER);
        }
      }
    }
    TableConfig overwrittenTableConfig = overwriteTableConfigForTier(tableConfig, CONSUMING_SEGMENT_TIER);
    Preconditions.checkState(overwrittenTableConfig != tableConfig,
        "Failed to apply tierOverwrites.consuming for table: %s", tableConfig.getTableName());
    return overwrittenTableConfig;
  }

  private static IndexingConfig applyIndexingConfigTierOverride(IndexingConfig original, String tier)
      throws IOException {
    JsonNode tierOverwrites = original.getTierOverwrites();
    if (tierOverwrites == null || !tierOverwrites.has(tier)) {
      return original;
    }
    JsonNode override = tierOverwrites.get(tier);
    if (!override.isObject()) {
      return original;
    }
    ObjectNode merged = (ObjectNode) JsonUtils.objectToJsonNode(original);
    for (Map.Entry<String, JsonNode> entry : override.properties()) {
      merged.set(entry.getKey(), entry.getValue());
    }
    return JsonUtils.jsonNodeToObject(merged, IndexingConfig.class);
  }

  @Nullable
  private static List<FieldConfig> applyFieldConfigListTierOverrides(@Nullable List<FieldConfig> original, String tier)
      throws IOException {
    if (CollectionUtils.isEmpty(original)) {
      return original;
    }
    List<FieldConfig> result = null;
    for (int i = 0; i < original.size(); i++) {
      FieldConfig config = original.get(i);
      FieldConfig effective = applyFieldConfigTierOverride(config, tier);
      if (effective != config) {
        if (result == null) {
          result = new ArrayList<>(original);
        }
        result.set(i, effective);
      }
    }
    return result != null ? result : original;
  }

  private static FieldConfig applyFieldConfigTierOverride(FieldConfig original, String tier)
      throws IOException {
    JsonNode tierOverwrites = original.getTierOverwrites();
    if (tierOverwrites == null || !tierOverwrites.has(tier)) {
      return original;
    }
    JsonNode override = tierOverwrites.get(tier);
    if (!override.isObject()) {
      return original;
    }
    ObjectNode merged = (ObjectNode) JsonUtils.objectToJsonNode(original);
    for (Map.Entry<String, JsonNode> entry : override.properties()) {
      merged.set(entry.getKey(), entry.getValue());
    }
    return JsonUtils.jsonNodeToObject(merged, FieldConfig.class);
  }

  private static boolean hasConsumingSegmentTierOverwriteForRealtimeTable(TableConfig tableConfig) {
    if (tableConfig.getTableType() != TableType.REALTIME || (
        CollectionUtils.isNotEmpty(tableConfig.getTierConfigsList()) && tableConfig.getTierConfigsList()
            .stream()
            .anyMatch(tierConfig -> CONSUMING_SEGMENT_TIER.equals(tierConfig.getName())))) {
      return false;
    }
    IndexingConfig indexingConfig = tableConfig.getIndexingConfig();
    JsonNode tierOverwrite =
        indexingConfig != null ? getTierOverwrite(indexingConfig.getTierOverwrites(), CONSUMING_SEGMENT_TIER) : null;
    if (tierOverwrite != null && !tierOverwrite.isNull()) {
      return true;
    }
    List<FieldConfig> fieldConfigList = tableConfig.getFieldConfigList();
    if (fieldConfigList == null) {
      return false;
    }
    for (FieldConfig fieldConfig : fieldConfigList) {
      tierOverwrite = getTierOverwrite(fieldConfig.getTierOverwrites(), CONSUMING_SEGMENT_TIER);
      if (tierOverwrite != null && !tierOverwrite.isNull()) {
        return true;
      }
    }
    return false;
  }

  /// Builds the [IndexLoadingConfig] for a mutable consuming segment. If the realtime table config contains
  /// `tierOverwrites.consuming` under `tableIndexConfig` or a `fieldConfigList` entry, the index loading config is
  /// created from the existing tier-overwrite view for that mutable consuming segment.
  /// Tier-overwrite validation applies the override first and validates the resulting effective table config with the
  /// normal validation path. Persisted segment commit and immutable segment load continue to use the base table config.
  /// Real storage-tier overrides are keyed by configured tier names.
  /// The original [IndexLoadingConfig] is left untouched so the commit path and immutable segment load path continue to
  /// use the persisted table config and real segment tier.
  public static IndexLoadingConfig buildConsumingSegmentIndexLoadingConfig(TableConfig tableConfig, Schema schema,
      IndexLoadingConfig indexLoadingConfig) {
    if (!hasConsumingSegmentTierOverwriteForRealtimeTable(tableConfig)) {
      return indexLoadingConfig;
    }
    TableConfig consumingTableConfig = overwriteTableConfigForConsumingSegmentTier(tableConfig);
    return new IndexLoadingConfig(indexLoadingConfig.getInstanceDataManagerConfig(), consumingTableConfig, schema);
  }

  @Nullable
  private static JsonNode getTierOverwrite(@Nullable JsonNode tierOverwrites, String tier) {
    return tierOverwrites != null && tierOverwrites.isObject() ? tierOverwrites.get(tier) : null;
  }

  /// Returns the partition column configured for segment assignment, or `null` if none is configured. The column is
  /// read from the segment assignment configs, falling back to the deprecated partition column of the instance
  /// assignment configs and then to the deprecated `replicaGroupStrategyConfig`.
  @Nullable
  public static String getPartitionColumn(TableConfig tableConfig) {
    // TODO: Revisit to resolve the partition column per key (instance partitions type or tier) instead of returning
    //   the first configured one across all entries.
    Map<String, SegmentAssignmentConfig> segmentAssignmentConfigMap = tableConfig.getSegmentAssignmentConfigMap();
    if (segmentAssignmentConfigMap != null) {
      for (SegmentAssignmentConfig segmentAssignmentConfig : segmentAssignmentConfigMap.values()) {
        String partitionColumn = segmentAssignmentConfig.getPartitionColumn();
        if (StringUtils.isNotEmpty(partitionColumn)) {
          return partitionColumn;
        }
      }
    }
    Map<String, InstanceAssignmentConfig> instanceAssignmentConfigMap = tableConfig.getInstanceAssignmentConfigMap();
    if (instanceAssignmentConfigMap != null) {
      for (InstanceAssignmentConfig instanceAssignmentConfig : instanceAssignmentConfigMap.values()) {
        String partitionColumn = instanceAssignmentConfig.getReplicaGroupPartitionConfig().getPartitionColumn();
        if (StringUtils.isNotEmpty(partitionColumn)) {
          return partitionColumn;
        }
      }
    }
    ReplicaGroupStrategyConfig replicaGroupStrategyConfig =
        tableConfig.getValidationConfig().getReplicaGroupStrategyConfig();
    String partitionColumn =
        replicaGroupStrategyConfig != null ? replicaGroupStrategyConfig.getPartitionColumn() : null;
    return StringUtils.isNotEmpty(partitionColumn) ? partitionColumn : null;
  }

  public static Set<String> getRelevantTags(TableConfig tableConfig) {
    Set<String> relevantTags = new HashSet<>();
    String serverTenantName = tableConfig.getTenantConfig().getServer();
    if (serverTenantName != null) {
      String serverTenantTag = TagNameUtils.getServerTagForTenant(serverTenantName, tableConfig.getTableType());
      relevantTags.add(serverTenantTag);
    }
    TagOverrideConfig tagOverrideConfig = tableConfig.getTenantConfig().getTagOverrideConfig();
    if (tagOverrideConfig != null) {
      String completedTag = tagOverrideConfig.getRealtimeCompleted();
      String consumingTag = tagOverrideConfig.getRealtimeConsuming();
      if (completedTag != null) {
        relevantTags.add(completedTag);
      }
      if (consumingTag != null) {
        relevantTags.add(consumingTag);
      }
    }
    if (tableConfig.getInstanceAssignmentConfigMap() != null) {
      // for simplicity, including all segment types present in instanceAssignmentConfigMap
      tableConfig.getInstanceAssignmentConfigMap().values().forEach(instanceAssignmentConfig -> {
        String tag = instanceAssignmentConfig.getTagPoolConfig().getTag();
        relevantTags.add(tag);
      });
    }
    if (tableConfig.getTierConfigsList() != null) {
      tableConfig.getTierConfigsList().forEach(tierConfig -> {
        String tierTag = tierConfig.getServerTag();
        relevantTags.add(tierTag);
      });
    }
    return relevantTags;
  }

  public static boolean isRelevantToTenant(TableConfig tableConfig, String tenantName) {
    Set<String> relevantTenants =
        getRelevantTags(tableConfig).stream().map(TagNameUtils::getTenantFromTag).collect(Collectors.toSet());
    return relevantTenants.contains(tenantName);
  }

  private static void validateGorillaCompressionCodecIfPresent(@Nullable ForwardIndexConfig forwardIndexConfig,
      FieldSpec fieldSpec, String column) {
    if (forwardIndexConfig == null || forwardIndexConfig.isDisabled()) {
      return;
    }
    FieldConfig.CompressionCodec compressionCodec = forwardIndexConfig.getCompressionCodec();
    if (compressionCodec == null) {
      return;
    }
    switch (compressionCodec) {
      case DELTA:
      case DELTADELTA:
        Preconditions.checkState(fieldSpec.isSingleValueField(),
            "Compression codec %s can only be used on single-value columns, found multi-value column: %s",
            compressionCodec, column);
        DataType storedType = fieldSpec.getDataType().getStoredType();
        Preconditions.checkState(storedType == DataType.INT || storedType == DataType.LONG,
            "Compression codec %s can only be used on INT/LONG data types, found %s for column: %s",
            compressionCodec, storedType, column);
        break;
      default:
        // no-op for other codecs
    }
  }
}
