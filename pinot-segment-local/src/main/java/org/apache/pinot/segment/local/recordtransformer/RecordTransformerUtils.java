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
package org.apache.pinot.segment.local.recordtransformer;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pinot.segment.local.utils.DataTypeTransformerUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.EnrichmentConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.SourceFieldConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.recordtransformer.RecordTransformer;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricher;
import org.apache.pinot.spi.recordtransformer.enricher.RecordEnricherRegistry;
import org.apache.pinot.spi.utils.PinotDataType;


public class RecordTransformerUtils {
  private RecordTransformerUtils() {
  }

  /// Returns a list of [RecordTransformer]s based on the given [TableConfig] and [Schema].
  /// DO NOT CHANGE THE ORDER OF THE RECORD TRANSFORMERS.
  /// The transformers returned are:
  /// - (Optional) [DataTypeTransformer] to fix the data types of the source fields configured with
  /// `preComplexTypeTransform = true` in `IngestionConfig#getSourceFieldConfigs()`. It precedes the pre-complex-type
  /// [RecordEnricher]s and [ComplexTypeTransformer] so that they consume the source fields with the corrected types.
  /// - (Optional) [RecordEnricher]s to enrich the records before complex type transformation.
  /// - (Optional) [ComplexTypeTransformer] to flatten map/unnest list.
  /// - (Optional) Custom [RecordTransformer]s
  /// - (Optional) [DataTypeTransformer] to fix the data types of the source fields configured with
  /// `preComplexTypeTransform = false` in `IngestionConfig#getSourceFieldConfigs()`. It precedes the post-complex-type
  /// [RecordEnricher]s and [ExpressionTransformer] so that they consume the source fields with the corrected types.
  /// - (Optional) [RecordEnricher]s to enrich the records before other transformations.
  /// - (Optional) [ExpressionTransformer] to evaluate expressions and fill the values.
  /// - (Optional) [FilterTransformer] to filter records based on custom predicates.
  /// - (Optional) [SchemaConformingTransformer] to conform the records to the schema, keep or drop fields, and gain
  /// enhanced text search capabilities.
  /// - [DataTypeTransformer] to convert values to comply with the schema.
  /// - (Optional) [TimeValidationTransformer] to validate time values. It follows [DataTypeTransformer] so that time
  /// values are converted to the correct type.
  /// - (Optional) [SpecialValueTransformer] to handle special values. It follows [DataTypeTransformer] so that all
  /// values are converted to the correct type.
  /// - [NullValueTransformer] to handle null values. It follows [DataTypeTransformer] and [TimeValidationTransformer]
  /// because empty Collection/Map/Object[] and invalid values can be replaced with null.
  /// - (Optional) [SanitizationTransformer] to sanitize values. It follows [NullValueTransformer] so that before
  /// sanitization, all values are non-null and follow the data types defined in the schema.
  public static List<RecordTransformer> getTransformers(TableConfig tableConfig, @Nullable Schema schema,
      boolean skipPreComplexTypeTransformers, boolean skipComplexTypeTransformer,
      boolean skipPostComplexTypeTransformers, boolean skipFilterTransformer) {
    return getTransformers(tableConfig, schema, skipPreComplexTypeTransformers, skipComplexTypeTransformer,
        skipPostComplexTypeTransformers, skipFilterTransformer, Set.of(), Set.of());
  }

  private static List<RecordTransformer> getTransformers(TableConfig tableConfig, @Nullable Schema schema,
      boolean skipPreComplexTypeTransformers, boolean skipComplexTypeTransformer,
      boolean skipPostComplexTypeTransformers, boolean skipFilterTransformer, Set<String> columnsToPreserve,
      Set<String> trustedTransformOutputs) {
    List<RecordTransformer> transformers = new ArrayList<>();
    ComplexTypeTransformer complexTypeTransformer = !skipComplexTypeTransformer
        ? ComplexTypeTransformer.create(tableConfig)
        : null;
    if (!skipPreComplexTypeTransformers) {
      addSourceFieldDataTypeTransformer(tableConfig, schema, complexTypeTransformer, transformers, true);
      addRecordEnricherTransformers(tableConfig, transformers, true);
    }
    addIfNotNoOp(transformers, complexTypeTransformer);
    if (skipPostComplexTypeTransformers) {
      return transformers;
    }
    Preconditions.checkState(schema != null,
        "Schema must be provided when post complex type transformers are requested");
    addPostComplexTypeRecordTransformers(tableConfig, schema, transformers, skipFilterTransformer, columnsToPreserve,
        trustedTransformOutputs);
    addIfNotNoOp(transformers, new DataTypeTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new TimeValidationTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new SpecialValueTransformer(schema));
    addIfNotNoOp(transformers, new NullValueTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new SanitizationTransformer(schema));
    return transformers;
  }

  public static List<RecordTransformer> getDefaultTransformers(TableConfig tableConfig, Schema schema) {
    return getTransformers(tableConfig, schema, false, false, false, false);
  }

  /// Returns the default replay transformer chain and identifies preserved outputs whose dependency provenance is
  /// trusted under the active transform graph.
  public static List<RecordTransformer> getDefaultTransformers(TableConfig tableConfig, Schema schema,
      Set<String> columnsToPreserve, Set<String> trustedTransformOutputs) {
    return getTransformers(tableConfig, schema, false, false, false, false, columnsToPreserve,
        trustedTransformOutputs);
  }

  /// Returns the transformers of [#getDefaultTransformers] that read or change whole records: all of them except the
  /// per-value transformers at the end ([DataTypeTransformer] of the schema columns, [TimeValidationTransformer],
  /// [SpecialValueTransformer], [NullValueTransformer] and [SanitizationTransformer]), which each transform the value
  /// of one column on its own.
  public static List<RecordTransformer> getRecordLevelTransformers(TableConfig tableConfig, Schema schema) {
    List<RecordTransformer> transformers = getTransformers(tableConfig, schema, false, false, true, false);
    addPostComplexTypeRecordTransformers(tableConfig, schema, transformers, false, Set.of(), Set.of());
    return transformers;
  }

  /// Adds the record-level transformers that follow the complex-type transformation.
  private static void addPostComplexTypeRecordTransformers(TableConfig tableConfig, Schema schema,
      List<RecordTransformer> transformers, boolean skipFilterTransformer, Set<String> columnsToPreserve,
      Set<String> trustedTransformOutputs) {
    addSourceFieldDataTypeTransformer(tableConfig, schema, null, transformers, false);
    addRecordEnricherTransformers(tableConfig, transformers, false);
    addIfNotNoOp(transformers,
        new ExpressionTransformer(tableConfig, schema, columnsToPreserve, trustedTransformOutputs));
    if (!skipFilterTransformer) {
      addIfNotNoOp(transformers, new FilterTransformer(tableConfig));
    }
    addIfNotNoOp(transformers, SchemaConformingTransformer.create(tableConfig, schema));
  }

  /// Returns transformers to apply after a partial upsert merge. Only post-merge transform configs are honored to avoid
  /// re-running ingestion-time transforms. Derived columns must exist in the schema to be queryable.
  ///
  /// @param tableConfig The table configuration containing post-partial-upsert transform configs
  /// @param schema The table schema used for validation and type conversion
  /// @return List of transformers to apply after merge, or `null` if none configured
  @Nullable
  public static List<RecordTransformer> getPostPartialUpsertTransformers(TableConfig tableConfig, Schema schema) {
    UpsertConfig upsertConfig = tableConfig.getUpsertConfig();
    if (upsertConfig == null) {
      return null;
    }
    List<TransformConfig> postPartialUpsertTransformConfigs = upsertConfig.getPostPartialUpsertTransformConfigs();
    if (CollectionUtils.isEmpty(postPartialUpsertTransformConfigs)) {
      return null;
    }
    List<RecordTransformer> transformers = new ArrayList<>();
    // TODO: Only re-apply transforms to columns touched by the partial upsert merge to avoid recomputing unrelated
    //       derived fields.
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    boolean continueOnError = ingestionConfig != null && ingestionConfig.isContinueOnError();
    addIfNotNoOp(transformers,
        new ExpressionTransformer(postPartialUpsertTransformConfigs, true /* overwriteExistingValues */,
            continueOnError));
    addIfNotNoOp(transformers, new DataTypeTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new TimeValidationTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new SpecialValueTransformer(schema));
    addIfNotNoOp(transformers, new NullValueTransformer(tableConfig, schema));
    addIfNotNoOp(transformers, new SanitizationTransformer(schema));
    return transformers;
  }

  private static void addIfNotNoOp(List<RecordTransformer> transformers, @Nullable RecordTransformer transformer) {
    if (transformer != null && !transformer.isNoOp()) {
      transformers.add(transformer);
    }
  }

  /// Adds a [DataTypeTransformer] that fixes the data types of the source fields of the given phase, if any.
  /// `complexTypeTransformer` is the transformer that follows the fix and renames the source fields, or `null` when
  /// none does.
  ///
  /// The transformer checks the UUID primary keys in the source fields whose conversion turns strings into bytes (see
  /// [DataTypeTransformerUtils#convertsStringToBytes]). Other source fields keep the strings for the conversion of the
  /// schema column to check, after the filter and per unnested row.
  private static void addSourceFieldDataTypeTransformer(TableConfig tableConfig, @Nullable Schema schema,
      @Nullable ComplexTypeTransformer complexTypeTransformer, List<RecordTransformer> transformers,
      boolean preComplexTypeTransform) {
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig == null) {
      return;
    }
    List<SourceFieldConfig> sourceFieldConfigs = ingestionConfig.getSourceFieldConfigs();
    if (CollectionUtils.isEmpty(sourceFieldConfigs)) {
      return;
    }
    Map<String, PinotDataType> dataTypes = new HashMap<>();
    for (SourceFieldConfig sourceFieldConfig : sourceFieldConfigs) {
      // If pre-ComplexType transformers are requested, add only pre-ComplexType source fields. Similarly, if
      // non pre-ComplexType transformers are requested, add only non pre-ComplexType source fields.
      if (sourceFieldConfig.isPreComplexTypeTransform() == preComplexTypeTransform) {
        dataTypes.put(sourceFieldConfig.getName(), sourceFieldConfig.getDataType());
      }
    }
    if (dataTypes.isEmpty()) {
      return;
    }
    Set<String> uuidPrimaryKeyColumns =
        schema != null ? DataTypeTransformerUtils.getUuidPrimaryKeyColumns(tableConfig, schema) : Set.of();
    Set<String> uuidPrimaryKeyFields = new HashSet<>();
    if (!uuidPrimaryKeyColumns.isEmpty()) {
      for (Map.Entry<String, PinotDataType> entry : dataTypes.entrySet()) {
        if (!DataTypeTransformerUtils.convertsStringToBytes(entry.getValue())) {
          continue;
        }
        String field = entry.getKey();
        String renamedField = complexTypeTransformer != null ? complexTypeTransformer.renamePrefix(field) : null;
        if (uuidPrimaryKeyColumns.contains(renamedField != null ? renamedField : field)) {
          uuidPrimaryKeyFields.add(field);
        }
      }
    }
    transformers.add(new DataTypeTransformer(tableConfig, dataTypes, uuidPrimaryKeyFields));
  }

  private static void addRecordEnricherTransformers(TableConfig tableConfig, List<RecordTransformer> transformers,
      boolean preComplexTypeTransformers) {
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    if (ingestionConfig != null) {
      List<EnrichmentConfig> enrichmentConfigs = ingestionConfig.getEnrichmentConfigs();
      if (enrichmentConfigs != null) {
        for (EnrichmentConfig enrichmentConfig : enrichmentConfigs) {
          // if pre-ComplexType transformers are requested, add only pre-ComplexType transformers. Similarly, if
          // non pre-ComplexType transformers are requested, add only non pre-ComplexType transformers.
          if (preComplexTypeTransformers != enrichmentConfig.isPreComplexTypeTransform()) {
            continue;
          }
          RecordEnricher recordEnricher;
          try {
            recordEnricher = RecordEnricherRegistry.createRecordEnricher(enrichmentConfig);
          } catch (IOException e) {
            throw new RuntimeException("Failed to instantiate record enricher " + enrichmentConfig.getEnricherType(),
                e);
          }
          addIfNotNoOp(transformers, recordEnricher);
        }
      }
    }
  }
}
