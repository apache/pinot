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
package org.apache.pinot.segment.local.segment.index.loader.defaultcolumn;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.IntFunction;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.evaluator.FunctionEvaluatorFactory;
import org.apache.pinot.common.function.FunctionUtils;
import org.apache.pinot.segment.local.recordtransformer.TransformProvenanceUtils;
import org.apache.pinot.segment.local.segment.creator.impl.BaseSegmentCreator;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentDictionaryCreator;
import org.apache.pinot.segment.local.segment.creator.impl.fwd.MultiValueUnsortedForwardIndexCreator;
import org.apache.pinot.segment.local.segment.creator.impl.fwd.SingleValueSortedForwardIndexCreator;
import org.apache.pinot.segment.local.segment.creator.impl.inv.OffHeapBitmapInvertedIndexCreator;
import org.apache.pinot.segment.local.segment.creator.impl.nullvalue.NullValueVectorCreator;
import org.apache.pinot.segment.local.segment.creator.impl.stats.AbstractColumnStatisticsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.BigDecimalColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.BytesColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.DoubleColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.FloatColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.IntColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.LongColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.MapColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.NoDictColumnStatisticsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.StringColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.index.dictionary.DictionaryIndexType;
import org.apache.pinot.segment.local.segment.index.forward.CompressionStatsMetadata;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.loader.InvertedIndexAndDictionaryBasedForwardIndexCreator;
import org.apache.pinot.segment.local.segment.index.loader.LoaderUtils;
import org.apache.pinot.segment.local.segment.index.readers.NullValueVectorReaderImpl;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReader;
import org.apache.pinot.segment.local.utils.ClusterConfigForTable;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.IndexCreationContext;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.segment.spi.index.DictionaryIndexConfig;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.ForwardIndexConfig;
import org.apache.pinot.segment.spi.index.IndexReaderConstraintException;
import org.apache.pinot.segment.spi.index.IndexReaderFactory;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.creator.DictionaryBasedInvertedIndexCreator;
import org.apache.pinot.segment.spi.index.creator.ForwardIndexCreator;
import org.apache.pinot.segment.spi.index.metadata.ColumnMetadataImpl;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.function.FunctionEvaluator;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.PinotDataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.data.FieldSpec.FieldType.COMPLEX;
import static org.apache.pinot.spi.data.FieldSpec.FieldType.DATE_TIME;
import static org.apache.pinot.spi.data.FieldSpec.FieldType.DIMENSION;
import static org.apache.pinot.spi.data.FieldSpec.FieldType.METRIC;


public abstract class BaseDefaultColumnHandler implements DefaultColumnHandler {
  private static final Logger LOGGER = LoggerFactory.getLogger(BaseDefaultColumnHandler.class);

  protected enum DefaultColumnAction {
    // Present in schema but not in segment.
    ADD_DIMENSION,
    ADD_METRIC,
    ADD_DATE_TIME,
    ADD_COMPLEX,
    // Present in segment but not in schema
    REMOVE_DIMENSION,
    REMOVE_METRIC,
    REMOVE_DATE_TIME,
    REMOVE_COMPLEX,
    // Present in both segment and schema but one of the following updates is needed
    UPDATE_DIMENSION_DATA_TYPE,
    UPDATE_DIMENSION_DEFAULT_VALUE,
    UPDATE_DIMENSION_NUMBER_OF_VALUES,
    UPDATE_DIMENSION_TRANSFORM_FUNCTION,
    UPDATE_METRIC_DATA_TYPE,
    UPDATE_METRIC_DEFAULT_VALUE,
    UPDATE_METRIC_NUMBER_OF_VALUES,
    UPDATE_METRIC_TRANSFORM_FUNCTION,
    UPDATE_DATE_TIME_DATA_TYPE,
    UPDATE_DATE_TIME_DEFAULT_VALUE,
    UPDATE_DATE_TIME_TRANSFORM_FUNCTION,
    UPDATE_COMPLEX_DATA_TYPE,
    UPDATE_COMPLEX_DEFAULT_VALUE,
    UPDATE_COMPLEX_TRANSFORM_FUNCTION;

    boolean isAddAction() {
      return this == ADD_DIMENSION || this == ADD_METRIC || this == ADD_DATE_TIME || this == ADD_COMPLEX;
    }

    boolean isUpdateAction() {
      return !(isAddAction() || isRemoveAction());
    }

    boolean isRemoveAction() {
      return this == REMOVE_DIMENSION || this == REMOVE_METRIC || this == REMOVE_DATE_TIME || this == REMOVE_COMPLEX;
    }
  }

  protected final File _indexDir;
  protected final SegmentMetadata _segmentMetadata;
  protected final IndexLoadingConfig _indexLoadingConfig;
  protected final TableConfig _tableConfig;
  protected final Schema _schema;
  protected final SegmentDirectory.Writer _segmentWriter;
  /// Needed only to regenerate the forward index of a forward-index-disabled source column of a derived column.
  /// Null when the handler runs without one (the metadata-only `needUpdateDefaultColumns` path), in which case such
  /// a source cannot be read and the derived column falls back to its default value.
  @Nullable
  protected final SegmentDirectory _segmentDirectory;

  // NOTE: _segmentProperties shouldn't be used when checking whether default column need to be created because at that
  //       time _segmentMetadata might not be loaded from a local file
  private PropertiesConfiguration _segmentProperties;

  // When replacing a transform, build every payload outside the live indexes before publishing any of them.
  private File _columnOutputDir;
  private Set<String> _removedColumns = Set.of();

  /// Metadata of the columns created during this run. `_segmentMetadata` was loaded before the run and never sees
  /// them, so without this a derived column could not read a column added in the same reload -- including another
  /// derived column (chained derived columns).
  private final Map<String, ColumnMetadata> _createdColumnMetadata = new HashMap<>();

  /// Values a derived column produced in this run, as the transform function returned them -- before they were
  /// converted to the column's stored type. Another column in the same chain reads these rather than the index that
  /// was just written, because ingestion evaluates the whole chain on the raw expression results and converts only
  /// at the end: with `a = 1`, `INT b = divide(a, 2)` stores 0, yet `DOUBLE c = plus(b, 1)` must still see 0.5 and
  /// store 1.5. Only kept for the columns a transform function actually reads, and dropped at the end of the run.
  private final Map<String, IntFunction<Object>> _createdColumnValues = new HashMap<>();

  /// Columns that sit in a transform-function dependency cycle. No order can satisfy them, so each one is created
  /// from its default value instead of its transform function -- every member of the cycle, not only the first one
  /// the traversal happens to reach.
  private final Set<String> _cyclicColumns = new HashSet<>();

  /// Source columns whose forward index was regenerated purely so a derived column could read them. Dropped once
  /// every default column has been created, restoring the forward-index-disabled shape the config asks for.
  private final Set<String> _tmpForwardIndexColumns = new LinkedHashSet<>();

  /// Transform function per derived column, and the columns their expressions read. Built once: the config list would
  /// otherwise be scanned once per column being created, and the expressions parsed twice - once to order the
  /// columns, once to derive them. Null until the first lookup; empty when the table declares no transform.
  private Map<String, String> _transformFunctionsByColumn;
  private Set<String> _derivedColumnArgumentNames;
  private final Map<String, FunctionEvaluator> _functionEvaluators = new HashMap<>();

  protected BaseDefaultColumnHandler(File indexDir, SegmentMetadata segmentMetadata,
      IndexLoadingConfig indexLoadingConfig, SegmentDirectory.Writer segmentWriter) {
    this(indexDir, segmentMetadata, indexLoadingConfig, segmentWriter, null);
  }

  protected BaseDefaultColumnHandler(File indexDir, SegmentMetadata segmentMetadata,
      IndexLoadingConfig indexLoadingConfig, SegmentDirectory.Writer segmentWriter,
      @Nullable SegmentDirectory segmentDirectory) {
    _indexDir = indexDir;
    _columnOutputDir = indexDir;
    _segmentMetadata = segmentMetadata;
    _indexLoadingConfig = indexLoadingConfig;
    _tableConfig = _indexLoadingConfig.getTableConfig();
    Preconditions.checkArgument(_tableConfig != null, "Table config must be provided");
    _schema = _indexLoadingConfig.getSchema();
    Preconditions.checkArgument(_schema != null, "Schema must be provided");
    _segmentWriter = segmentWriter;
    _segmentDirectory = segmentDirectory;
  }

  @Override
  public boolean needUpdateDefaultColumns() {
    Map<String, DefaultColumnAction> defaultColumnActionMap = computeDefaultColumnActionMap();
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("Need to update default columns with actionMap: {}", defaultColumnActionMap);
    }
    return !defaultColumnActionMap.isEmpty();
  }

  @Override
  public Set<String> getColumnsWithPendingTransformValueChanges() {
    return computeDefaultColumnActions().transformValueChanges();
  }

  @Override
  public void updateDefaultColumns()
      throws Exception {
    updateDefaultColumns(columns -> { });
  }

  @Override
  public void updateDefaultColumns(BeforePublish beforePublish)
      throws Exception {
    DefaultColumnActions defaultColumnActions = computeDefaultColumnActions();
    Map<String, DefaultColumnAction> defaultColumnActionMap = defaultColumnActions.actionMap();
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug("Update default columns with actionMap: {}", defaultColumnActionMap);
    }
    if (defaultColumnActionMap.isEmpty()) {
      return;
    }

    // Copied because the staged publish adds the structurally replaced columns before invalidating shared indexes.
    Set<String> changingColumns = new HashSet<>(defaultColumnActions.transformValueChanges());
    defaultColumnActionMap = orderByDependencies(defaultColumnActionMap);
    try {
      if (changingColumns.isEmpty()) {
        _segmentProperties = SegmentMetadataUtils.getPropertiesConfiguration(_segmentMetadata);
        Iterator<Map.Entry<String, DefaultColumnAction>> entryIterator = defaultColumnActionMap.entrySet().iterator();
        while (entryIterator.hasNext()) {
          Map.Entry<String, DefaultColumnAction> entry = entryIterator.next();
          if (!updateDefaultColumn(entry.getKey(), entry.getValue())) {
            entryIterator.remove();
          }
        }
      } else if (!stageAndPublishDefaultColumns(defaultColumnActionMap, changingColumns, beforePublish)) {
        // The previous values and metadata are still authoritative, including downstream columns.
        return;
      }
    } finally {
      removeTemporaryForwardIndexes();
      _createdColumnValues.clear();
      _createdColumnMetadata.clear();
    }

    // Update the segment metadata.
    List<String> dimensionColumns =
        LoaderUtils.getStringListFromSegmentProperties(V1Constants.MetadataKeys.Segment.DIMENSIONS, _segmentProperties);
    List<String> metricColumns =
        LoaderUtils.getStringListFromSegmentProperties(V1Constants.MetadataKeys.Segment.METRICS, _segmentProperties);
    List<String> dateTimeColumns =
        LoaderUtils.getStringListFromSegmentProperties(V1Constants.MetadataKeys.Segment.DATETIME_COLUMNS,
            _segmentProperties);
    List<String> complexColumns =
        LoaderUtils.getStringListFromSegmentProperties(V1Constants.MetadataKeys.Segment.COMPLEX_COLUMNS,
            _segmentProperties);
    for (Map.Entry<String, DefaultColumnAction> entry : defaultColumnActionMap.entrySet()) {
      String column = entry.getKey();
      DefaultColumnAction action = entry.getValue();
      switch (action) {
        case ADD_DIMENSION:
          dimensionColumns.add(column);
          break;
        case ADD_METRIC:
          metricColumns.add(column);
          break;
        case ADD_DATE_TIME:
          dateTimeColumns.add(column);
          break;
        case ADD_COMPLEX:
          complexColumns.add(column);
          break;
        case REMOVE_DIMENSION:
          dimensionColumns.remove(column);
          break;
        case REMOVE_METRIC:
          metricColumns.remove(column);
          break;
        case REMOVE_DATE_TIME:
          dateTimeColumns.remove(column);
          break;
        case REMOVE_COMPLEX:
          complexColumns.remove(column);
          break;
        default:
          break;
      }
    }
    _segmentProperties.setProperty(V1Constants.MetadataKeys.Segment.DIMENSIONS, dimensionColumns);
    _segmentProperties.setProperty(V1Constants.MetadataKeys.Segment.METRICS, metricColumns);
    _segmentProperties.setProperty(V1Constants.MetadataKeys.Segment.DATETIME_COLUMNS, dateTimeColumns);
    _segmentProperties.setProperty(V1Constants.MetadataKeys.Segment.COMPLEX_COLUMNS, complexColumns);

    // Save the new metadata
    SegmentMetadataUtils.savePropertiesConfiguration(_segmentProperties, _segmentMetadata.getIndexDir());
  }

  /// Prepares the complete batch before invalidating shared indexes or replacing persisted columns. This keeps an
  /// existing dependency chain on its previous generation if a conversion failure is tolerated.
  private boolean stageAndPublishDefaultColumns(Map<String, DefaultColumnAction> actionMap, Set<String> changingColumns,
      BeforePublish beforePublish)
      throws Exception {
    File stagingDir = Files.createTempDirectory(_indexDir.toPath(), "default-column-").toFile();
    try {
      PropertiesConfiguration stagedProperties = new PropertiesConfiguration();
      _segmentProperties = stagedProperties;
      Set<String> removedColumns = new HashSet<>();
      actionMap.forEach((column, action) -> {
        if (action.isRemoveAction()) {
          removedColumns.add(column);
        }
      });
      _removedColumns = removedColumns;
      Map<String, File> stagedColumns = new LinkedHashMap<>();
      for (Map.Entry<String, DefaultColumnAction> entry : actionMap.entrySet()) {
        String column = entry.getKey();
        if (!entry.getValue().isRemoveAction()) {
          _columnOutputDir = Files.createTempDirectory(stagingDir.toPath(), "column-").toFile();
          if (!createColumnV1Indices(column)) {
            return false;
          }
          stagedColumns.put(column, _columnOutputDir);
        }
      }

      // Include structural replacements in the batch so every changed aggregate or text index is invalidated.
      actionMap.forEach((column, action) -> {
        if (!action.isAddAction()) {
          changingColumns.add(column);
        }
      });
      // From here on the directory is changed in place, and the new metadata is only saved once every column is
      // published. Mark the directory first: until the caller clears the marker, a crash or failure leaves a directory
      // that the next load rejects, so the server downloads a fresh copy instead of serving a mix of old and new
      // columns. On reload, BaseTableDataManager restores the backup it took before preprocessing instead.
      DefaultColumnPublishMarker.write(_indexDir, changingColumns);
      beforePublish.invalidate(changingColumns);
      // Re-read metadata so this save retains the shared-index invalidation already recorded on disk.
      _segmentProperties = SegmentMetadataUtils.getPropertiesConfiguration(_segmentMetadata);
      for (Map.Entry<String, DefaultColumnAction> entry : actionMap.entrySet()) {
        String column = entry.getKey();
        if (!entry.getValue().isAddAction()) {
          removeColumnIndices(column);
        }
        File stagedColumn = stagedColumns.get(column);
        if (stagedColumn != null) {
          publishColumnIndices(column, stagedColumn);
        }
      }
      stagedProperties.getKeys().forEachRemaining(
          key -> _segmentProperties.setProperty(key, stagedProperties.getProperty(key)));
      return true;
    } finally {
      _columnOutputDir = _indexDir;
      _removedColumns = Set.of();
      FileUtils.deleteQuietly(stagingDir);
    }
  }

  /// Existing transform outputs are regenerated in dependency order, even when only an input's expression changed.
  /// Source materialized columns and legacy outputs with unknown provenance are authoritative boundaries.
  private Set<String> collectTransformValueChanges(Map<String, DefaultColumnAction> actionMap) {
    Set<String> changedColumns = new HashSet<>();
    for (Map.Entry<String, DefaultColumnAction> entry : actionMap.entrySet()) {
      String column = entry.getKey();
      if (entry.getValue().isUpdateAction()
          && isTransformFunctionChanged(column, _segmentMetadata.getColumnMetadataFor(column))) {
        changedColumns.add(column);
      }
    }
    if (changedColumns.isEmpty()) {
      return changedColumns;
    }
    if (_transformFunctionsByColumn == null) {
      buildTransformConfigIndex();
    }

    Map<String, List<String>> dependents = new HashMap<>();
    for (String column : _transformFunctionsByColumn.keySet()) {
      ColumnMetadata metadata = _segmentMetadata.getColumnMetadataFor(column);
      // An unpersisted intermediate can connect two stored outputs. A physical source remains authoritative.
      DefaultColumnAction action = actionMap.get(column);
      if (metadata == null || (action != null && action.isRemoveAction())
          || (_schema.hasColumn(column) && metadata.isAutoGenerated()
              && TransformProvenanceUtils.hasKnownProvenance(metadata))) {
        List<String> arguments = derivedColumnArguments(column);
        if (arguments != null) {
          for (String argument : arguments) {
            dependents.computeIfAbsent(argument, ignored -> new ArrayList<>()).add(column);
          }
        }
      }
    }
    Deque<String> pending = new ArrayDeque<>(changedColumns);
    Set<String> visited = new HashSet<>(changedColumns);
    while (!pending.isEmpty()) {
      for (String dependent : dependents.getOrDefault(pending.removeFirst(), List.of())) {
        if (visited.add(dependent)) {
          if (_schema.hasColumn(dependent) && _segmentMetadata.getColumnMetadataFor(dependent) != null) {
            changedColumns.add(dependent);
          }
          pending.addLast(dependent);
        }
      }
    }
    return changedColumns;
  }

  /// Compute the action needed for each column.
  /// This method compares the column metadata across schema and segment.
  ///
  /// @return Action Map for each column.
  @VisibleForTesting
  Map<String, DefaultColumnAction> computeDefaultColumnActionMap() {
    return computeDefaultColumnActions().actionMap();
  }

  /// Computes the action needed for each column, together with the existing columns whose values a transform change
  /// regenerates (see [#collectTransformValueChanges]), so that one run walks the dependency graph only once.
  private DefaultColumnActions computeDefaultColumnActions() {
    Map<String, DefaultColumnAction> defaultColumnActionMap = new HashMap<>();

    // Compute ADD and UPDATE actions.
    for (FieldSpec fieldSpecInSchema : _schema.getAllFieldSpecs()) {
      if (fieldSpecInSchema.isVirtualColumn()) {
        continue;
      }
      String column = fieldSpecInSchema.getName();
      FieldSpec.FieldType fieldTypeInSchema = fieldSpecInSchema.getFieldType();
      ColumnMetadata columnMetadata = _segmentMetadata.getColumnMetadataFor(column);

      if (columnMetadata != null) {
        // Column exists in the segment, check if we need to update the value.

        // Only check for auto-generated column.
        if (!columnMetadata.isAutoGenerated()) {
          continue;
        }

        // Check the field type matches.
        FieldSpec fieldSpecInMetadata = columnMetadata.getFieldSpec();
        FieldSpec.FieldType fieldTypeInMetadata = fieldSpecInMetadata.getFieldType();
        if (fieldTypeInMetadata != fieldTypeInSchema) {
          String failureMessage = "Field type: " + fieldTypeInMetadata + " for auto-generated column: " + column
              + " does not match field type: " + fieldTypeInSchema
              + " in schema, throw exception to drop and re-download the segment.";
          throw new RuntimeException(failureMessage);
        }

        // Check the data type and default value matches.
        DataType dataTypeInMetadata = fieldSpecInMetadata.getDataType();
        DataType dataTypeInSchema = fieldSpecInSchema.getDataType();
        boolean isSingleValueInMetadata = fieldSpecInMetadata.isSingleValueField();
        boolean isSingleValueInSchema = fieldSpecInSchema.isSingleValueField();
        String defaultValueInMetadata = fieldSpecInMetadata.getDefaultNullValueString();
        String defaultValueInSchema = fieldSpecInSchema.getDefaultNullValueString();

        if (fieldTypeInMetadata == DIMENSION) {
          if (dataTypeInMetadata != dataTypeInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DIMENSION_DATA_TYPE);
          } else if (!defaultValueInSchema.equals(defaultValueInMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DIMENSION_DEFAULT_VALUE);
          } else if (isSingleValueInMetadata != isSingleValueInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DIMENSION_NUMBER_OF_VALUES);
          } else if (isTransformFunctionChanged(column, columnMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION);
          }
        } else if (fieldTypeInMetadata == METRIC) {
          if (dataTypeInMetadata != dataTypeInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_METRIC_DATA_TYPE);
          } else if (!defaultValueInSchema.equals(defaultValueInMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_METRIC_DEFAULT_VALUE);
          } else if (isSingleValueInMetadata != isSingleValueInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_METRIC_NUMBER_OF_VALUES);
          } else if (isTransformFunctionChanged(column, columnMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_METRIC_TRANSFORM_FUNCTION);
          }
        } else if (fieldTypeInMetadata == DATE_TIME) {
          if (dataTypeInMetadata != dataTypeInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DATE_TIME_DATA_TYPE);
          } else if (!defaultValueInSchema.equals(defaultValueInMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DATE_TIME_DEFAULT_VALUE);
          } else if (isTransformFunctionChanged(column, columnMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_DATE_TIME_TRANSFORM_FUNCTION);
          }
        } else if (fieldTypeInMetadata == COMPLEX) {
          if (dataTypeInMetadata != dataTypeInSchema) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_COMPLEX_DATA_TYPE);
          } else if (!defaultValueInSchema.equals(defaultValueInMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_COMPLEX_DEFAULT_VALUE);
          } else if (isTransformFunctionChanged(column, columnMetadata)) {
            defaultColumnActionMap.put(column, DefaultColumnAction.UPDATE_COMPLEX_TRANSFORM_FUNCTION);
          }
        }
      } else {
        // Column does not exist in the segment, add default value for it.

        switch (fieldTypeInSchema) {
          case DIMENSION:
            defaultColumnActionMap.put(column, DefaultColumnAction.ADD_DIMENSION);
            break;
          case METRIC:
            defaultColumnActionMap.put(column, DefaultColumnAction.ADD_METRIC);
            break;
          case DATE_TIME:
            defaultColumnActionMap.put(column, DefaultColumnAction.ADD_DATE_TIME);
            break;
          case COMPLEX:
            defaultColumnActionMap.put(column, DefaultColumnAction.ADD_COMPLEX);
            break;
          default:
            LOGGER.warn("Skip adding default column for column: {} with field type: {}", column, fieldTypeInSchema);
            break;
        }
      }
    }

    // Compute REMOVE actions.
    for (ColumnMetadata columnMetadata : _segmentMetadata.getColumnMetadataMap().values()) {
      String column = columnMetadata.getColumnName();
      // Only remove auto-generated columns
      if (!_schema.hasColumn(column) && columnMetadata.isAutoGenerated()) {
        FieldSpec.FieldType fieldTypeInMetadata = columnMetadata.getFieldSpec().getFieldType();
        if (fieldTypeInMetadata == DIMENSION) {
          defaultColumnActionMap.put(column, DefaultColumnAction.REMOVE_DIMENSION);
        } else if (fieldTypeInMetadata == METRIC) {
          defaultColumnActionMap.put(column, DefaultColumnAction.REMOVE_METRIC);
        } else if (fieldTypeInMetadata == DATE_TIME) {
          defaultColumnActionMap.put(column, DefaultColumnAction.REMOVE_DATE_TIME);
        } else if (fieldTypeInMetadata == COMPLEX) {
          defaultColumnActionMap.put(column, DefaultColumnAction.REMOVE_COMPLEX);
        }
      }
    }

    Set<String> transformValueChanges = collectTransformValueChanges(defaultColumnActionMap);
    for (String column : transformValueChanges) {
      DefaultColumnAction action = switch (_schema.getFieldSpecFor(column).getFieldType()) {
        case DIMENSION -> DefaultColumnAction.UPDATE_DIMENSION_TRANSFORM_FUNCTION;
        case METRIC -> DefaultColumnAction.UPDATE_METRIC_TRANSFORM_FUNCTION;
        case DATE_TIME -> DefaultColumnAction.UPDATE_DATE_TIME_TRANSFORM_FUNCTION;
        case COMPLEX -> DefaultColumnAction.UPDATE_COMPLEX_TRANSFORM_FUNCTION;
        default -> throw new IllegalStateException("Unsupported derived column: " + column);
      };
      defaultColumnActionMap.putIfAbsent(column, action);
    }
    return new DefaultColumnActions(defaultColumnActionMap, transformValueChanges);
  }

  /// The actions of one run, and the existing columns among them whose values a transform change regenerates. Adding
  /// the dependents' actions to the map does not change that set, so it is not recomputed from the final map.
  private record DefaultColumnActions(Map<String, DefaultColumnAction> actionMap, Set<String> transformValueChanges) {
  }

  /// Legacy or unsupported provenance cannot establish that the persisted values had a different generating function.
  private boolean isTransformFunctionChanged(String column, ColumnMetadata columnMetadata) {
    return TransformProvenanceUtils.hasKnownProvenance(columnMetadata)
        && !Objects.equals(columnMetadata.getTransformFunction(), getTransformFunction(column));
  }

  /// Helper method to update default column indices, returns `true` if the update succeeds, `false`
  /// otherwise.
  protected abstract boolean updateDefaultColumn(String column, DefaultColumnAction action)
      throws Exception;

  /// Helper method to remove the indices (dictionary and forward index) for a default column.
  ///
  /// @param column column name.
  protected void removeColumnIndices(String column) {
    String segmentName = _segmentMetadata.getName();
    LOGGER.info("Removing default column: {} from segment: {}", column, segmentName);
    removeColumnIndexes(column);
    BaseSegmentCreator.removeColumnMetadataInfo(_segmentProperties, column);
    LOGGER.info("Removed default column: {} from segment: {}", column, segmentName);
  }

  private void removeColumnIndexes(String column) {
    for (IndexType<?, ?, ?> indexType : IndexService.getInstance().getAllIndexes()) {
      _segmentWriter.removeIndex(column, indexType);
    }
  }

  /// V1 stores indexes as files named by the column and index type.
  protected void publishColumnIndices(String column, File columnIndexDir)
      throws IOException {
    File[] indexFiles = columnIndexDir.listFiles();
    if (indexFiles == null) {
      throw new IOException("Cannot list staged indexes for column: " + column + " in " + columnIndexDir);
    }
    for (File indexFile : indexFiles) {
      FileUtils.moveFileToDirectory(indexFile, _indexDir, false);
    }
  }

  /// Helper method to create the V1 indices (dictionary and forward index) for a column, returns `true` if the
  /// creation succeeds, `false` otherwise.
  ///
  /// A derived column whose argument is itself created in this same run is supported: [#updateDefaultColumns] visits
  /// the columns in dependency order and [#getColumnMetadata] sees the metadata written a moment ago. A source
  /// column with its forward index disabled is supported too, by regenerating that index for the duration of the
  /// run. An argument that is genuinely absent from the segment still falls back to the default value.
  protected boolean createColumnV1Indices(String column)
      throws Exception {
    boolean errorOnFailure = _indexLoadingConfig.isErrorOnColumnBuildFailure();
    String transformFunction = getTransformFunction(column);
    if (transformFunction != null && _cyclicColumns.contains(column)) {
      // No order satisfies a cycle, so every column in it takes the default value rather than deriving from a
      // sibling that was itself defaulted.
      LOGGER.warn("Assigning default value to derived column: {} because it is part of a transform function "
          + "dependency cycle", column);
      createDefaultValueColumnV1Indices(column, transformFunction);
      recordCreatedColumnMetadata(column);
      return true;
    }
    if (transformFunction != null) {
      FunctionEvaluator functionEvaluator = getFunctionEvaluator(column, transformFunction);

      // Check if all arguments can be read from the segment
      List<String> arguments = functionEvaluator.getArguments();
      List<DerivedColumnArgument> argumentSources = new ArrayList<>(arguments.size());
      for (String argument : arguments) {
        if (_cyclicColumns.contains(argument)) {
          // A cycle member is created after everything that reads it and takes its own default value. Reading it
          // here would see either nothing or, when it already exists and is only being updated, its pre-update
          // values, baked into this column for good. Fall back explicitly rather than rely on absent metadata.
          LOGGER.warn("Assigning default value to derived column: {} because argument: {} is part of a transform "
              + "function dependency cycle", column, argument);
          createDefaultValueColumnV1Indices(column, transformFunction);
          recordCreatedColumnMetadata(column);
          return true;
        }
        IntFunction<Object> createdValues = _createdColumnValues.get(argument);
        if (createdValues != null) {
          // Derived earlier in this same run: use the expression results it produced, not the converted values its
          // index now holds, so the chain matches what ingestion would have computed.
          argumentSources.add(DerivedColumnArgument.ofValues(createdValues));
          continue;
        }
        ColumnMetadata columnMetadata = getColumnMetadata(argument);
        if (columnMetadata == null) {
          if (!_indexDir.equals(_columnOutputDir) && _segmentMetadata.getColumnMetadataFor(column) != null
              && !_schema.hasColumn(argument) && getTransformFunction(argument) != null) {
            // Reload cannot evaluate an unmaterialized expression. Preserve the old dependency chain for minion replay
            // instead of replacing a stored output with its default as if it were a newly added column.
            String message = "Cannot replace derived column: " + column + " from unmaterialized transform: " + argument;
            if (errorOnFailure) {
              throw new UnsupportedOperationException(message);
            }
            LOGGER.warn(message);
            return false;
          }
          LOGGER.warn("Assigning default value to derived column: {} because argument: {} does not exist in the "
              + "segment", column, argument);
          createDefaultValueColumnV1Indices(column, transformFunction);
          recordCreatedColumnMetadata(column);
          return true;
        }
        // The values are read through the argument's forward index. When the argument has it disabled, regenerate
        // it from the dictionary and inverted index for the duration of this run. Regeneration can change the
        // metadata the reader needs, so take the refreshed copy it returns.
        columnMetadata = materializeSourceForwardIndex(argument, columnMetadata);
        if (columnMetadata == null) {
          // Regeneration needs the argument's dictionary and inverted index; without them the only way to get the
          // values back is a refresh or back-fill. This used to be an unconditional failure, so keep failing when
          // the table asks for it, and otherwise degrade the way a missing argument already does.
          if (errorOnFailure) {
            throw new UnsupportedOperationException(String.format("Operation not supported! Cannot create a derived "
                    + "column %s because argument: %s does not have a forward index and it could not be regenerated "
                    + "from its dictionary and inverted index. Enable forward index and refresh/backfill the segments "
                    + "to create a derived column from source column", column, argument));
          }
          LOGGER.warn("Assigning default value to derived column: {} because argument: {} has no forward index and "
              + "it could not be regenerated", column, argument);
          createDefaultValueColumnV1Indices(column, transformFunction);
          recordCreatedColumnMetadata(column);
          return true;
        }
        argumentSources.add(DerivedColumnArgument.ofColumn(columnMetadata));
      }

      try {
        // A forward-index-disabled derived column is built with its forward index like any other; ForwardIndexHandler
        // queues DISABLE_FORWARD_INDEX for it right after this handler and drops the index in its post-update
        // cleanup, once every handler that needs it (the inverted index, above all) has read it.
        createDerivedColumnV1Indices(column, transformFunction, functionEvaluator, argumentSources, errorOnFailure);
        recordCreatedColumnMetadata(column);
        return true;
      } catch (Exception e) {
        LOGGER.error("Caught exception while creating derived column: {} with transform function: {}", column,
            transformFunction, e);
        if (errorOnFailure) {
          throw e;
        }
        return false;
      }
    }

    createDefaultValueColumnV1Indices(column, null);
    recordCreatedColumnMetadata(column);
    return true;
  }

  /// Check and return whether the forward index is disabled for a given column
  protected boolean isForwardIndexDisabled(String column) {
    FieldIndexConfigs fieldIndexConfig = _indexLoadingConfig.getFieldIndexConfig(column);
    return fieldIndexConfig != null && fieldIndexConfig.getConfig(StandardIndexes.forward()).isDisabled();
  }

  /// Helper method to create the V1 indices (dictionary and forward index) for a column with default values.
  private void createDefaultValueColumnV1Indices(String column, @Nullable String transformFunction)
      throws Exception {
    FieldSpec fieldSpec = _schema.getFieldSpecFor(column);

    // Generate column index creation information.
    int totalDocs = _segmentMetadata.getTotalDocs();
    DefaultColumnStatistics columnStatistics = new DefaultColumnStatistics(fieldSpec, totalDocs);
    Object sortedArray = columnStatistics.getUniqueValuesSet();

    // We always create a dictionary for default value columns.
    // We will have only one value in the dictionary.
    int dictionaryElementSize;
    try (SegmentDictionaryCreator creator = new SegmentDictionaryCreator(fieldSpec, _columnOutputDir, false,
        SegmentDictionaryCreator.UncompressedValueSizeTracking.fromEnabled(isCompressionStatsEnabled()))) {
      creator.build(sortedArray);
      dictionaryElementSize = creator.getNumBytesPerEntry();
    }

    // Create forward index.
    if (fieldSpec.isSingleValueField()) {
      // Single-value column.

      try (SingleValueSortedForwardIndexCreator svFwdIndexCreator =
          new SingleValueSortedForwardIndexCreator(_columnOutputDir, fieldSpec.getName(), 1/*cardinality*/)) {
        for (int docId = 0; docId < totalDocs; docId++) {
          svFwdIndexCreator.putDictId(0);
        }
      }
    } else {
      // Multi-value column.

      boolean forwardIndexDisabled = isForwardIndexDisabled(column);
      if (forwardIndexDisabled) {
        // Generate an inverted index instead of forward index for multi-value columns when forward index is disabled
        try (DictionaryBasedInvertedIndexCreator creator =
            new OffHeapBitmapInvertedIndexCreator(_columnOutputDir, fieldSpec, 1, totalDocs, totalDocs)) {
          int[] dictIds = new int[]{0};
          for (int docId = 0; docId < totalDocs; docId++) {
            creator.add(dictIds, 1);
          }
          creator.seal();
        }
      } else {
        try (MultiValueUnsortedForwardIndexCreator mvFwdIndexCreator = new MultiValueUnsortedForwardIndexCreator(
            _columnOutputDir, fieldSpec.getName(), 1/*cardinality*/, totalDocs/*numDocs*/,
            totalDocs/*totalNumberOfValues*/)) {
          int[] dictIds = {0};
          for (int docId = 0; docId < totalDocs; docId++) {
            mvFwdIndexCreator.putDictIdMV(dictIds);
          }
        }
      }
    }

    boolean staged = !_indexDir.equals(_columnOutputDir);
    if (isNullable(fieldSpec)) {
      if (staged || !_segmentWriter.hasIndexFor(column, StandardIndexes.nullValueVector())) {
        try (NullValueVectorCreator nullValueVectorCreator =
            new NullValueVectorCreator(_columnOutputDir, fieldSpec.getName())) {
          for (int docId = 0; docId < totalDocs; docId++) {
            nullValueVectorCreator.setNull(docId);
          }

          nullValueVectorCreator.seal();
        }
      }
    }

    // Add the column metadata information to the metadata properties.
    BaseSegmentCreator.addColumnMetadataInfo(_segmentProperties, column, columnStatistics, totalDocs, fieldSpec, true,
        dictionaryElementSize, FieldConfig.EncodingType.DICTIONARY, true, transformFunction);
    DataType storedType = fieldSpec.getDataType().getStoredType();
    long uncompressedValueSizeInBytes = (long) columnStatistics.getTotalNumberOfEntries()
        * (storedType.isFixedWidth() ? storedType.size() : dictionaryElementSize);
    putDictionaryCompressionStats(column, uncompressedValueSizeInBytes);
    if (staged && _derivedColumnArgumentNames.contains(column)) {
      Object defaultValue = isNullable(fieldSpec) ? null : fieldSpec.getDefaultNullValue();
      _createdColumnValues.put(column, docId -> {
        Object value = defaultValue instanceof byte[] bytes ? bytes.clone() : defaultValue;
        if (value == null || fieldSpec.isSingleValueField()) {
          return value;
        }
        Object values = Array.newInstance(value.getClass(), 1);
        Array.set(values, 0, value);
        return values;
      });
    }
  }

  private boolean isNullable(FieldSpec fieldSpec) {
    if (_schema.isEnableColumnBasedNullHandling()) {
      return fieldSpec.isNullable();
    } else {
      return _tableConfig.getIndexingConfig().isNullHandlingEnabled();
    }
  }

  /// Helper method to create the V1 indices (dictionary and forward index) for a column with derived values.
  private void createDerivedColumnV1Indices(String column, String transformFunction,
      FunctionEvaluator functionEvaluator, List<DerivedColumnArgument> argumentSources, boolean errorOnFailure)
      throws Exception {
    // Initialize value readers for the arguments that are read from the segment. An argument derived earlier in this
    // same run is served from the values it produced instead (see _createdColumnValues).
    int numArguments = argumentSources.size();
    List<ValueReader> valueReaders = new ArrayList<>(numArguments);
    List<IntFunction<Object>> argumentValues = new ArrayList<>(numArguments);
    try {
      for (DerivedColumnArgument argumentSource : argumentSources) {
        IntFunction<Object> values = argumentSource.getValues();
        if (values != null) {
          argumentValues.add(values);
        } else {
          ValueReader valueReader = new ValueReader(argumentSource.getColumnMetadata());
          valueReaders.add(valueReader);
          argumentValues.add(valueReader::getValue);
        }
      }
    } catch (IOException | IndexReaderConstraintException | RuntimeException e) {
      // The finally below only runs once the readers are built, so close the ones opened before the failure here
      for (ValueReader valueReader : valueReaders) {
        valueReader.close();
      }
      throw e;
    }

    FieldSpec fieldSpec = _schema.getFieldSpecFor(column);
    NullValueVectorCreator nullValueVectorCreator = null;
    if (isNullable(fieldSpec)) {
      nullValueVectorCreator = new NullValueVectorCreator(_columnOutputDir, fieldSpec.getName());
    }

    // Just log the first function evaluation error
    int functionEvaluateErrorCount = 0;
    Exception functionEvalError = null;
    Object[] inputValuesWithError = null;

    try {
      // Calculate the values for the derived column
      Object[] inputValues = new Object[numArguments];
      int numDocs = _segmentMetadata.getTotalDocs();
      Object[] outputValues = new Object[numDocs];
      // The expression results as the rest of the chain has to see them: nulls still null, values not yet converted
      // to the stored type. Ingestion evaluates every expression before either of those happens, so a column reading
      // this one has to be handed this array rather than what the index ends up holding. Null when nothing reads it.
      Object[] expressionValues = newChainValues(column, numDocs);
      PinotDataType outputValueType = null;
      for (int i = 0; i < numDocs; i++) {
        for (int j = 0; j < numArguments; j++) {
          inputValues[j] = argumentValues.get(j).apply(i);
        }

        Object outputValue = null;
        try {
          outputValue = functionEvaluator.evaluate(inputValues);
        } catch (Exception e) {
          if (!errorOnFailure) {
            LOGGER.debug("Encountered an exception while evaluating function {} for derived column {} with "
                + "arguments: {}", functionEvaluator, column, Arrays.toString(inputValues), e);
            functionEvaluateErrorCount++;
            if (functionEvalError == null) {
              functionEvalError = e;
              inputValuesWithError = Arrays.copyOf(inputValues, inputValues.length);
            }
          } else {
            throw e;
          }
        }

        if (expressionValues != null) {
          expressionValues[i] = outputValue;
        }

        if (outputValue == null) {
          outputValue = fieldSpec.getDefaultNullValue();
          if (nullValueVectorCreator != null) {
            // Add doc to null vector index if the column / table has null handling enabled
            nullValueVectorCreator.setNull(i);
          }
        } else if (outputValueType == null) {
          outputValueType = FunctionUtils.getArgumentType(outputValue);
        }

        outputValues[i] = outputValue;
      }

      if (functionEvaluateErrorCount > 0) {
        LOGGER.warn("Caught {} exceptions while evaluating derived column: {} with function: {}. The first input value "
                + "tuple that led to an error is: {}", functionEvaluateErrorCount, column, functionEvaluator,
            Arrays.toString(inputValuesWithError), functionEvalError);
      }

      if (nullValueVectorCreator != null) {
        nullValueVectorCreator.seal();
      }

      FieldIndexConfigs fieldIndexConfigs = _indexLoadingConfig.getFieldIndexConfig(column);
      DictionaryIndexConfig dictionaryIndexConfig =
          fieldIndexConfigs != null ? fieldIndexConfigs.getConfig(StandardIndexes.dictionary())
              : DictionaryIndexConfig.DEFAULT;
      // A forward-index-disabled column is served by its dictionary plus inverted index, so it must be dictionary
      // encoded whatever the dictionary config says -- the same requirement Pinot enforces for non-derived columns.
      boolean forwardIndexDisabled = isForwardIndexDisabled(column);
      boolean createDictionary = dictionaryIndexConfig.isEnabled() || forwardIndexDisabled;
      boolean useNoDictColumnStatsCollector = false;
      if (!createDictionary) {
        useNoDictColumnStatsCollector = ClusterConfigForTable.useOptimizedNoDictCollector(_tableConfig);
      }
      StatsCollectorConfig statsCollectorConfig = new StatsCollectorConfig(_tableConfig, _schema, null);
      AbstractColumnStatisticsCollector statsCollector;
      boolean useVarLengthDictionary = false;
      boolean isSingleValue = fieldSpec.isSingleValueField();
      switch (fieldSpec.getDataType().getStoredType()) {
        case INT: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getIntOutputValue(outputValues[i], isSingleValue, outputValueType,
                (Integer) fieldSpec.getDefaultNullValue(), createDictionary);
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new IntColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          break;
        }
        case LONG: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getLongOutputValue(outputValues[i], isSingleValue, outputValueType,
                (Long) fieldSpec.getDefaultNullValue(), createDictionary);
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new LongColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          break;
        }
        case FLOAT: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getFloatOutputValue(outputValues[i], isSingleValue, outputValueType,
                (Float) fieldSpec.getDefaultNullValue(), createDictionary);
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new FloatColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          break;
        }
        case DOUBLE: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getDoubleOutputValue(outputValues[i], isSingleValue, outputValueType,
                (Double) fieldSpec.getDefaultNullValue(), createDictionary);
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new DoubleColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          break;
        }
        case BIG_DECIMAL: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getBigDecimalOutputValue(outputValues[i], isSingleValue, outputValueType,
                (BigDecimal) fieldSpec.getDefaultNullValue());
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new BigDecimalColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          if (!statsCollector.isFixedLength()) {
            useVarLengthDictionary = true;
          } else {
            useVarLengthDictionary = dictionaryIndexConfig.isUseVarLengthDictionary();
          }
          break;
        }
        case STRING: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getStringOutputValue(outputValues[i], isSingleValue, outputValueType,
                (String) fieldSpec.getDefaultNullValue());
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new StringColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          useVarLengthDictionary = dictionaryIndexConfig.isUseVarLengthDictionary();
          break;
        }
        case BYTES: {
          for (int i = 0; i < numDocs; i++) {
            outputValues[i] = getBytesOutputValue(outputValues[i], isSingleValue, outputValueType,
                (byte[]) fieldSpec.getDefaultNullValue());
          }
          statsCollector = !useNoDictColumnStatsCollector
              ? new BytesColumnPreIndexStatsCollector(column, statsCollectorConfig)
              : new NoDictColumnStatisticsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();
          if (!statsCollector.isFixedLength()) {
            useVarLengthDictionary = true;
          } else {
            useVarLengthDictionary = dictionaryIndexConfig.isUseVarLengthDictionary();
          }
          break;
        }
        case MAP: {
          // Ensure each value is non-null; default for MAP is an empty map
          for (int i = 0; i < numDocs; i++) {
            if (outputValues[i] == null) {
              outputValues[i] = fieldSpec.getDefaultNullValue();
            }
          }

          // Use MapColumnPreIndexStatsCollector for collecting MAP stats
          statsCollector =
              new MapColumnPreIndexStatsCollector(column, statsCollectorConfig);
          for (Object value : outputValues) {
            statsCollector.collect(value);
          }
          statsCollector.seal();

          // MAP does not use dictionary encoding
          createDictionary = false;
          break;
        }

        default:
          throw new IllegalStateException();
      }

      if (createDictionary) {
        createDerivedColumnForwardIndexWithDictionary(column, transformFunction, fieldSpec, outputValues,
            statsCollector, useVarLengthDictionary);
      } else {
        createDerivedColumnForwardIndexWithoutDictionary(column, transformFunction, fieldSpec, outputValues,
            statsCollector);
      }
      // Only once the column exists: a column that failed to be created must not feed the rest of the chain.
      if (expressionValues != null) {
        _createdColumnValues.put(column, docId -> expressionValues[docId]);
      }
    } finally {
      for (ValueReader valueReader : valueReaders) {
        valueReader.close();
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#INT] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @param dictionary true if the column has a dictionary. For an MV field, this results in a primitive array being
  ///                   returned rather than an array of the primitive wrapper class
  /// @return the converted output value (either an Integer, an Integer\[\] or an int\[\])
  private Object getIntOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      Integer defaultNullValue, boolean dictionary) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof Integer) {
        return outputValue;
      } else {
        return outputValueType.toInt(outputValue);
      }
    } else {
      if (dictionary) {
        // Use array of primitive wrapper class for dictionary
        if (outputValue instanceof Integer) {
          return new Integer[]{(Integer) outputValue};
        } else {
          Integer[] values = outputValueType.toIntegerArray(outputValue);
          if (values.length == 0) {
            values = new Integer[]{defaultNullValue};
          }
          return values;
        }
      } else {
        // Use primitive array for raw encoded
        if (outputValue instanceof Integer) {
          return new int[]{(Integer) outputValue};
        } else {
          int[] values = outputValueType.toPrimitiveIntArray(outputValue);
          if (values.length == 0) {
            values = new int[]{defaultNullValue};
          }
          return values;
        }
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#LONG] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @param dictionary true if the column has a dictionary. For an MV field, this results in a primitive array being
  ///                   returned rather than an array of the primitive wrapper class
  /// @return the converted output value (either a Long, a Long\[\] or a long\[\])
  private Object getLongOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      Long defaultNullValue, boolean dictionary) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof Long) {
        return outputValue;
      } else {
        return outputValueType.toLong(outputValue);
      }
    } else {
      if (dictionary) {
        // Use array of primitive wrapper class for dictionary
        if (outputValue instanceof Long) {
          return new Long[]{(Long) outputValue};
        } else {
          Long[] values = outputValueType.toLongArray(outputValue);
          if (values.length == 0) {
            values = new Long[]{defaultNullValue};
          }
          return values;
        }
      } else {
        // Use primitive array for raw encoded
        if (outputValue instanceof Long) {
          return new long[]{(Long) outputValue};
        } else {
          long[] values = outputValueType.toPrimitiveLongArray(outputValue);
          if (values.length == 0) {
            values = new long[]{defaultNullValue};
          }
          return values;
        }
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#FLOAT] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @param dictionary true if the column has a dictionary. For an MV field, this results in a primitive array being
  ///                   returned rather than an array of the primitive wrapper class
  /// @return the converted output value (either a Float, a Float\[\] or a float\[\])
  private Object getFloatOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      Float defaultNullValue, boolean dictionary) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof Float) {
        return outputValue;
      } else {
        return outputValueType.toFloat(outputValue);
      }
    } else {
      if (dictionary) {
        // Use array of primitive wrapper class for dictionary
        if (outputValue instanceof Float) {
          return new Float[]{(Float) outputValue};
        } else {
          Float[] values = outputValueType.toFloatArray(outputValue);
          if (values.length == 0) {
            values = new Float[]{defaultNullValue};
          }
          return values;
        }
      } else {
        // Use primitive array for raw encoded
        if (outputValue instanceof Float) {
          return new float[]{(Float) outputValue};
        } else {
          float[] values = outputValueType.toPrimitiveFloatArray(outputValue);
          if (values.length == 0) {
            values = new float[]{defaultNullValue};
          }
          return values;
        }
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#DOUBLE] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @param dictionary true if the column has a dictionary. For an MV field, this results in a primitive array being
  ///                   returned rather than an array of the primitive wrapper class
  /// @return the converted output value (either a Double, a Double\[\] or a double\[\])
  private Object getDoubleOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      Double defaultNullValue, boolean dictionary) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof Double) {
        return outputValue;
      } else {
        return outputValueType.toDouble(outputValue);
      }
    } else {
      if (dictionary) {
        // Use array of primitive wrapper class for dictionary
        if (outputValue instanceof Double) {
          return new Double[]{(Double) outputValue};
        } else {
          Double[] values = outputValueType.toDoubleArray(outputValue);
          if (values.length == 0) {
            values = new Double[]{defaultNullValue};
          }
          return values;
        }
      } else {
        // Use primitive array for raw encoded
        if (outputValue instanceof Double) {
          return new double[]{(double) outputValue};
        } else {
          double[] values = outputValueType.toPrimitiveDoubleArray(outputValue);
          if (values.length == 0) {
            values = new double[]{defaultNullValue};
          }
          return values;
        }
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#STRING] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @return the converted output value (either a String or a String\[\])
  private Object getStringOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      String defaultNullValue) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof String) {
        return outputValue;
      } else {
        return outputValueType.toString(outputValue);
      }
    } else {
      if (outputValue instanceof String) {
        return new String[]{(String) outputValue};
      } else {
        String[] values = outputValueType.toStringArray(outputValue);
        if (values.length == 0) {
          values = new String[]{defaultNullValue};
        }
        return values;
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#BIG_DECIMAL] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @return the converted output value (either a BigDecimal or a BigDecimal\[\])
  private Object getBigDecimalOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      BigDecimal defaultNullValue) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof BigDecimal) {
        return outputValue;
      } else {
        return outputValueType.toBigDecimal(outputValue);
      }
    } else {
      if (outputValue instanceof BigDecimal) {
        return new BigDecimal[]{(BigDecimal) outputValue};
      } else {
        BigDecimal[] values = outputValueType.toBigDecimalArray(outputValue);
        if (values.length == 0) {
          values = new BigDecimal[]{defaultNullValue};
        }
        return values;
      }
    }
  }

  /// Helper method to convert the output of a transform function to the appropriate type for an SV or MV
  /// [FieldSpec.DataType#BYTES] field
  ///
  /// @param outputValue the output of the transform function
  /// @param isSingleValue true if the field (column) is single-valued
  /// @param outputValueType the output value type for the transform function; can be null (in which case,
  ///                        the `outputValue` should be the field's default null value)
  /// @param defaultNullValue the default null value for the field
  /// @return the converted output value (either a byte\[\] or a byte\[\]\[\])
  private Object getBytesOutputValue(Object outputValue, boolean isSingleValue, PinotDataType outputValueType,
      byte[] defaultNullValue) {
    if (isSingleValue) {
      // Skip type conversion if output value is already the required type. The outputValueType is guaranteed to be
      // non-null if outputValue is not the default null value
      if (outputValue instanceof byte[]) {
        return outputValue;
      } else {
        return outputValueType.toBytes(outputValue);
      }
    } else {
      if (outputValue instanceof byte[]) {
        return new byte[][]{(byte[]) outputValue};
      } else {
        byte[][] values = outputValueType.toBytesArray(outputValue);
        if (values.length == 0) {
          values = new byte[][]{defaultNullValue};
        }
        return values;
      }
    }
  }

  /// Helper method to create the dictionary and forward indices for a column with derived values.
  private void createDerivedColumnForwardIndexWithDictionary(String column, String transformFunction,
      FieldSpec fieldSpec, Object[] outputValues,
      ColumnStatistics columnStatistics, boolean useVarLengthDictionary)
      throws Exception {

    // Create dictionary
    try (SegmentDictionaryCreator dictionaryCreator = new SegmentDictionaryCreator(fieldSpec, _columnOutputDir,
        useVarLengthDictionary,
        SegmentDictionaryCreator.UncompressedValueSizeTracking.fromEnabled(isCompressionStatsEnabled()))) {
      dictionaryCreator.build(columnStatistics.getUniqueValuesSet());

      int numDocs = outputValues.length;

      // Create forward index
      boolean isSingleValue = fieldSpec.isSingleValueField();

      try (
          ForwardIndexCreator forwardIndexCreator = getForwardIndexCreator(columnStatistics, column,
              true)) {
        if (isSingleValue) {
          for (Object outputValue : outputValues) {
            forwardIndexCreator.putDictId(dictionaryCreator.indexOfSV(outputValue));
          }
        } else {
          for (Object outputValue : outputValues) {
            forwardIndexCreator.putDictIdMV(dictionaryCreator.indexOfMV(outputValue));
          }
        }
        // Add the column metadata
        BaseSegmentCreator.addColumnMetadataInfo(_segmentProperties, column, columnStatistics, numDocs, fieldSpec, true,
            dictionaryCreator.getNumBytesPerEntry(), FieldConfig.EncodingType.DICTIONARY, true, transformFunction);
        DataType storedType = fieldSpec.getDataType().getStoredType();
        long uncompressedValueSizeInBytes = storedType.isFixedWidth()
            ? (long) columnStatistics.getTotalNumberOfEntries() * storedType.size()
            : dictionaryCreator.getTotalVariableLengthUncompressedValueSizeInBytes();
        putDictionaryCompressionStats(column, uncompressedValueSizeInBytes);
      }
    }
  }

  /// Helper method to create a forward index for a raw encoded column with derived values.
  private void createDerivedColumnForwardIndexWithoutDictionary(String column, String transformFunction,
      FieldSpec fieldSpec,
      Object[] outputValues, ColumnStatistics columnStatistics)
      throws Exception {

    // Create forward index
    int numDocs = outputValues.length;
    boolean isSingleValue = fieldSpec.isSingleValueField();

    CompressionStatsMetadata compressionMetadata;
    try (ForwardIndexCreator forwardIndexCreator
        = getForwardIndexCreator(columnStatistics, column, false)) {
      if (isSingleValue) {
        for (Object outputValue : outputValues) {
          switch (fieldSpec.getDataType().getStoredType()) {
            // Casts are safe here because we've already done the conversion in createDerivedColumnV1Indices
            case INT:
              forwardIndexCreator.putInt((int) outputValue);
              break;
            case LONG:
              forwardIndexCreator.putLong((long) outputValue);
              break;
            case FLOAT:
              forwardIndexCreator.putFloat((float) outputValue);
              break;
            case DOUBLE:
              forwardIndexCreator.putDouble((double) outputValue);
              break;
            case BIG_DECIMAL:
              forwardIndexCreator.putBigDecimal((BigDecimal) outputValue);
              break;
            case STRING:
              forwardIndexCreator.putString((String) outputValue);
              break;
            case BYTES:
              forwardIndexCreator.putBytes((byte[]) outputValue);
              break;
            case MAP:
              forwardIndexCreator.add(outputValue, -1);
              break;
            default:
              throw new IllegalStateException("Unsupported data type: " + fieldSpec.getDataType());
          }
        }
      } else {
        for (Object outputValue : outputValues) {
          switch (fieldSpec.getDataType().getStoredType()) {
            // Casts are safe here because we've already done the conversion in createDerivedColumnV1Indices
            case INT:
              forwardIndexCreator.putIntMV((int[]) outputValue);
              break;
            case LONG:
              forwardIndexCreator.putLongMV((long[]) outputValue);
              break;
            case FLOAT:
              forwardIndexCreator.putFloatMV((float[]) outputValue);
              break;
            case DOUBLE:
              forwardIndexCreator.putDoubleMV((double[]) outputValue);
              break;
            case BIG_DECIMAL:
              forwardIndexCreator.putBigDecimalMV((BigDecimal[]) outputValue);
              break;
            case STRING:
              forwardIndexCreator.putStringMV((String[]) outputValue);
              break;
            case BYTES:
              forwardIndexCreator.putBytesMV((byte[][]) outputValue);
              break;
            default:
              throw new IllegalStateException("Unsupported data type: " + fieldSpec.getDataType());
          }
        }
      }
      forwardIndexCreator.seal();
      compressionMetadata = CompressionStatsMetadata.forRawForwardIndex(
          forwardIndexCreator.getRawForwardIndexUncompressedValueSizeInBytes(),
          forwardIndexCreator.getRawForwardIndexChunkCompressionType());
    }

    // Add the column metadata
    BaseSegmentCreator.addColumnMetadataInfo(_segmentProperties, column, columnStatistics, numDocs, fieldSpec, false,
        0, FieldConfig.EncodingType.RAW, true, transformFunction);
    compressionMetadata.applyTo(_segmentProperties, column);
  }

  private ForwardIndexCreator getForwardIndexCreator(ColumnStatistics columnStatistics,
      String column, boolean hasDictionary)
      throws Exception {
    IndexCreationContext indexCreationContext =
        new IndexCreationContext.Builder(_columnOutputDir, _tableConfig, columnStatistics, hasDictionary)
            .withCompressionStatsEnabled(isCompressionStatsEnabled())
            .build();

    ForwardIndexConfig forwardIndexConfig = getForwardIndexConfig(column, hasDictionary);
    return StandardIndexes.forward().createIndexCreator(indexCreationContext, forwardIndexConfig);
  }

  private ForwardIndexConfig getForwardIndexConfig(String column, boolean hasDictionary) {
    ForwardIndexConfig forwardIndexConfig = null;
    FieldIndexConfigs fieldIndexConfig = _indexLoadingConfig.getFieldIndexConfig(column);
    if (fieldIndexConfig != null) {
      forwardIndexConfig = fieldIndexConfig.getConfig(StandardIndexes.forward());
    }
    if (forwardIndexConfig == null) {
      forwardIndexConfig = ForwardIndexConfig.getDefault(
          hasDictionary ? FieldConfig.EncodingType.DICTIONARY : FieldConfig.EncodingType.RAW);
    }
    return forwardIndexConfig;
  }

  private boolean isCompressionStatsEnabled() {
    return _tableConfig.getIndexingConfig() != null
        && _tableConfig.getIndexingConfig().isCompressionStatsEnabled();
  }

  private void putDictionaryCompressionStats(String column, long uncompressedValueSizeInBytes) {
    CompressionStatsMetadata compressionMetadata = isCompressionStatsEnabled()
        ? CompressionStatsMetadata.forDictionary(uncompressedValueSizeInBytes)
        : CompressionStatsMetadata.unavailable();
    compressionMetadata.applyTo(_segmentProperties, column);
  }

  /// Reorders the actions so that a column is created after every column it reads that is also being created in
  /// this run -- the dependency that makes chained derived columns work, and that also lets a derived column read a
  /// plain default column added in the same reload. Non-derived columns keep their original relative order.
  ///
  /// A dependency cycle cannot be satisfied in any order, so the columns in it are emitted last, unordered: each
  /// still gets created, falling back to its default value because its argument is not in the segment yet. The
  /// cycle is logged rather than failing the segment load.
  private Map<String, DefaultColumnAction> orderByDependencies(Map<String, DefaultColumnAction> actionMap) {
    Map<String, List<String>> dependencies = new HashMap<>();
    for (Map.Entry<String, DefaultColumnAction> entry : actionMap.entrySet()) {
      if (!entry.getValue().isRemoveAction()) {
        List<String> arguments = derivedColumnArguments(entry.getKey());
        if (arguments != null) {
          List<String> pending = new ArrayList<>(arguments.size());
          for (String argument : arguments) {
            // Only columns written in this run constrain the order; anything already in its final shape is readable.
            // An updated argument counts as much as an added one: its values are only correct once its own action has
            // run, so reading it earlier would bake the pre-update values into the derived column for good.
            DefaultColumnAction argumentAction = actionMap.get(argument);
            if (argumentAction != null && !argumentAction.isRemoveAction() && !argument.equals(entry.getKey())) {
              pending.add(argument);
            }
          }
          if (!pending.isEmpty()) {
            dependencies.put(entry.getKey(), pending);
          }
        }
      }
    }
    if (dependencies.isEmpty()) {
      return actionMap;
    }

    markCyclicColumns(dependencies);

    Map<String, DefaultColumnAction> ordered = new LinkedHashMap<>(actionMap.size());
    for (String column : actionMap.keySet()) {
      visitForOrdering(column, actionMap, dependencies, ordered);
    }
    // Columns dropped by a cycle still have to be created; they land last and take the default-value path.
    for (Map.Entry<String, DefaultColumnAction> entry : actionMap.entrySet()) {
      ordered.putIfAbsent(entry.getKey(), entry.getValue());
    }
    return ordered;
  }

  private void visitForOrdering(String column, Map<String, DefaultColumnAction> actionMap,
      Map<String, List<String>> dependencies, Map<String, DefaultColumnAction> ordered) {
    // A column on a cycle is left out here and appended at the end, so that anything reading it is created first and
    // takes the fallback for a cyclic argument (see [#createColumnV1Indices]) instead of deriving a value from a
    // sibling's default. Skipping those columns is also what bounds this traversal: every edge that closes a cycle
    // leads into one of them.
    if (ordered.containsKey(column) || _cyclicColumns.contains(column) || !actionMap.containsKey(column)) {
      return;
    }
    for (String dependency : dependencies.getOrDefault(column, List.of())) {
      visitForOrdering(dependency, actionMap, dependencies, ordered);
    }
    // A dependency stuck in a cycle is absent from `ordered`; emitting this column anyway is safe because the cyclic
    // argument makes it take the default-value path.
    ordered.put(column, actionMap.get(column));
  }

  /// Records every column that sits on a dependency cycle, so that each of them takes its own default value instead
  /// of deriving from a sibling that was itself defaulted.
  ///
  /// Cycle membership is a strongly connected component of the dependency graph, not just the path on which a
  /// depth-first search happens to find a back edge. With `a = plus(b, c)`, `b = plus(a, 1)` and `c = plus(b, 1)`
  /// the first back edge only closes over `a` and `b`, yet `c` reaches itself through `b` and `a` just the same, so
  /// all three are cyclic. Tarjan's algorithm names the whole component in one pass.
  private void markCyclicColumns(Map<String, List<String>> dependencies) {
    SccState state = new SccState();
    for (String column : dependencies.keySet()) {
      if (!state._index.containsKey(column)) {
        strongConnect(column, dependencies, state);
      }
    }
  }

  private void strongConnect(String column, Map<String, List<String>> dependencies, SccState state) {
    int index = state._nextIndex++;
    state._index.put(column, index);
    state._lowLink.put(column, index);
    state._stack.push(column);
    state._onStack.add(column);

    for (String dependency : dependencies.getOrDefault(column, List.of())) {
      Integer dependencyIndex = state._index.get(dependency);
      if (dependencyIndex == null) {
        strongConnect(dependency, dependencies, state);
        state._lowLink.put(column, Math.min(state._lowLink.get(column), state._lowLink.get(dependency)));
      } else if (state._onStack.contains(dependency)) {
        state._lowLink.put(column, Math.min(state._lowLink.get(column), dependencyIndex));
      }
    }

    if (state._lowLink.get(column) == index) {
      List<String> component = new ArrayList<>();
      String member;
      do {
        member = state._stack.pop();
        state._onStack.remove(member);
        component.add(member);
      } while (!member.equals(column));
      // A component of one is a plain column: a self-reference never gets an edge in the first place, since a
      // transform reading the column it produces is reading the pre-reload values and is left alone.
      if (component.size() > 1) {
        LOGGER.warn("Derived columns form a dependency cycle: {}. They will be assigned default values instead of "
            + "being derived; break the cycle in the transform configs.", component);
        _cyclicColumns.addAll(component);
      }
    }
  }

  /// The bookkeeping of one run of Tarjan's algorithm over the dependency graph (see [#markCyclicColumns]).
  private static class SccState {
    final Map<String, Integer> _index = new HashMap<>();
    final Map<String, Integer> _lowLink = new HashMap<>();
    final Deque<String> _stack = new ArrayDeque<>();
    final Set<String> _onStack = new HashSet<>();
    int _nextIndex;
  }

  /// The arguments of the transform function that derives this column, or null when the column is not derived.
  @Nullable
  private List<String> derivedColumnArguments(String column) {
    String transformFunction = getTransformFunction(column);
    if (transformFunction == null) {
      return null;
    }
    try {
      return getFunctionEvaluator(column, transformFunction).getArguments();
    } catch (Exception e) {
      // An unparseable transform function fails later in createColumnV1Indices with the full context; ordering just
      // treats the column as dependency-free.
      return null;
    }
  }

  @Nullable
  private String getTransformFunction(String column) {
    if (_transformFunctionsByColumn == null) {
      buildTransformConfigIndex();
    }
    return _transformFunctionsByColumn.get(column);
  }

  /// Indexes the transform functions by the column they produce, and collects every column their expressions read.
  /// Uses the same lookup the segment creator records transform provenance with -- ingestion transform configs first,
  /// then the schema's transform function -- so a column is derived from the expression its provenance names.
  /// An unparseable expression is left out of the argument set; it fails later in [#createColumnV1Indices] with the
  /// transform function in the message.
  private void buildTransformConfigIndex() {
    _transformFunctionsByColumn = IngestionConfigUtils.getTransformFunctionByColumn(_tableConfig, _schema);
    _derivedColumnArgumentNames = new HashSet<>();
    for (Map.Entry<String, String> entry : _transformFunctionsByColumn.entrySet()) {
      try {
        _derivedColumnArgumentNames.addAll(getFunctionEvaluator(entry.getKey(), entry.getValue()).getArguments());
      } catch (Exception e) {
        LOGGER.debug("Could not parse the transform function of column: {} while indexing the transform configs",
            entry.getKey(), e);
      }
    }
  }

  /// The parsed expression for a derived column. Cached because ordering the columns and deriving them both need it.
  /// A parse failure propagates and is not cached, so the caller still sees it.
  private FunctionEvaluator getFunctionEvaluator(String column, String transformFunction) {
    return _functionEvaluators.computeIfAbsent(column,
        k -> FunctionEvaluatorFactory.getExpressionEvaluator(transformFunction));
  }

  /// Metadata for a column, including one created earlier in this same run (see [#_createdColumnMetadata]).
  @Nullable
  private ColumnMetadata getColumnMetadata(String column) {
    if (_removedColumns.contains(column)) {
      return null;
    }
    ColumnMetadata created = _createdColumnMetadata.get(column);
    return created != null ? created : _segmentMetadata.getColumnMetadataFor(column);
  }

  /// Records the metadata just written for a created column so later columns in this run can read it. Only columns
  /// that a transform function actually reads are read back: a schema evolution adding hundreds of plain default
  /// columns would otherwise re-parse the metadata of every one of them for nothing.
  private void recordCreatedColumnMetadata(String column) {
    if (_transformFunctionsByColumn == null) {
      buildTransformConfigIndex();
    }
    if (!_derivedColumnArgumentNames.contains(column)) {
      return;
    }
    try {
      _createdColumnMetadata.put(column,
          ColumnMetadataImpl.fromPropertiesConfiguration(_segmentProperties, _segmentMetadata.getTotalDocs(), column));
    } catch (Exception e) {
      // Only chained reads need this; a failure here must not fail the column that was created successfully.
      LOGGER.warn("Could not read back the metadata of newly created column: {}; a derived column reading it in this "
          + "same reload will fall back to its default value", column, e);
    }
  }

  /// An array to collect the raw expression results of a derived column in, to hand to a column later in the chain
  /// (see [#_createdColumnValues]), or null when no transform function reads this column and nothing would ever look
  /// at them.
  @Nullable
  private Object[] newChainValues(String column, int numDocs) {
    if (_transformFunctionsByColumn == null) {
      buildTransformConfigIndex();
    }
    return _derivedColumnArgumentNames.contains(column) ? new Object[numDocs] : null;
  }

  /// Makes a forward index available for a source column that has it disabled, by regenerating it from the
  /// dictionary and inverted index. The regenerated index is temporary: [#removeTemporaryForwardIndexes] drops it
  /// once every default column is created, so the column keeps the shape its config asks for.
  ///
  /// Returns the metadata to read the column with -- `columnMetadata` when the forward index was already there, and
  /// a refreshed copy when it was rebuilt, since the rebuild can change the encoding and the entry count the reader
  /// derives its offsets from.
  ///
  /// Returns null when regeneration is not possible -- no segment directory (the metadata-only path), or the
  /// dictionary / inverted index the rebuild needs is missing. The caller then falls back to the default value
  /// rather than failing the load.
  @Nullable
  private ColumnMetadata materializeSourceForwardIndex(String column, ColumnMetadata columnMetadata) {
    if (_segmentWriter.hasIndexFor(column, StandardIndexes.forward())) {
      return columnMetadata;
    }
    if (_segmentDirectory == null) {
      return null;
    }
    if (!_segmentWriter.hasIndexFor(column, StandardIndexes.dictionary())
        || !_segmentWriter.hasIndexFor(column, StandardIndexes.inverted())) {
      LOGGER.warn("Cannot regenerate the forward index of column: {} to derive from it: it needs both a dictionary "
          + "({}) and an inverted index ({})", column,
          _segmentWriter.hasIndexFor(column, StandardIndexes.dictionary()) ? "present" : "missing",
          _segmentWriter.hasIndexFor(column, StandardIndexes.inverted()) ? "present" : "missing");
      return null;
    }
    FieldIndexConfigs fieldIndexConfigs = _indexLoadingConfig.getFieldIndexConfig(column);
    if (fieldIndexConfigs == null) {
      return null;
    }
    PropertiesConfiguration refreshed = _segmentProperties;
    try {
      LOGGER.info("Temporarily regenerating the forward index of forward-index-disabled column: {} so a derived "
          + "column can read it", column);
      boolean staged = !_indexDir.equals(_columnOutputDir);
      // The creator updates the on-disk metadata. Flush earlier live writes, but keep staged properties private.
      if (!staged && _segmentProperties != null) {
        SegmentMetadataUtils.savePropertiesConfiguration(_segmentProperties, _segmentMetadata.getIndexDir());
      }
      new InvertedIndexAndDictionaryBasedForwardIndexCreator(_segmentDirectory, _segmentWriter, _tableConfig, column,
          fieldIndexConfigs, true, columnMetadata).regenerateForwardIndex();
      if (_segmentProperties != null) {
        refreshed = SegmentMetadataUtils.getPropertiesConfiguration(_segmentMetadata);
        if (!staged) {
          _segmentProperties = refreshed;
        }
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to regenerate the forward index of column: {}", column, e);
      return null;
    }
    if (!_segmentWriter.hasIndexFor(column, StandardIndexes.forward())) {
      return null;
    }
    _tmpForwardIndexColumns.add(column);
    return refreshColumnMetadata(column, columnMetadata, refreshed);
  }

  /// Re-reads a column's metadata after its forward index was regenerated. The rebuild rewrites the properties the
  /// readers work from -- the encoding flips when a raw index is restored, and `TOTAL_NUMBER_OF_ENTRIES` shrinks
  /// when a disabled multi-value source held duplicates within a row -- so the copy taken beforehand would compute
  /// the wrong offsets. Falls back to that copy when the re-read fails, which leaves the previous behaviour.
  private ColumnMetadata refreshColumnMetadata(String column, ColumnMetadata previous,
      @Nullable PropertiesConfiguration properties) {
    if (properties == null) {
      return previous;
    }
    try {
      ColumnMetadata refreshed =
          ColumnMetadataImpl.fromPropertiesConfiguration(properties, _segmentMetadata.getTotalDocs(), column);
      // Every later read of this column has to get the refreshed copy, not just the caller holding it now: a
      // transform as plain as `plus(source, source)` reads the column twice, and the second read finds the
      // regenerated forward index already in place and so never comes back through here.
      _createdColumnMetadata.put(column, refreshed);
      return refreshed;
    } catch (Exception e) {
      LOGGER.warn("Could not re-read the metadata of column: {} after regenerating its forward index", column, e);
      return previous;
    }
  }

  /// Drops the forward indexes regenerated by [#materializeSourceForwardIndex]. Mirrors
  /// `BaseIndexHandler#postUpdateIndicesCleanup`, which does the same for the index handlers.
  private void removeTemporaryForwardIndexes() {
    for (String column : _tmpForwardIndexColumns) {
      try {
        _segmentWriter.removeIndex(column, StandardIndexes.forward());
      } catch (Exception e) {
        LOGGER.warn("Could not remove the temporary forward index of column: {}", column, e);
      }
    }
    _tmpForwardIndexColumns.clear();
  }

  /// Where one argument of a transform function gets its values from: a column in the segment, read through its
  /// forward index, or the results a derived column produced earlier in this same run.
  private static class DerivedColumnArgument {
    private final ColumnMetadata _columnMetadata;
    private final IntFunction<Object> _values;

    private DerivedColumnArgument(@Nullable ColumnMetadata columnMetadata, @Nullable IntFunction<Object> values) {
      _columnMetadata = columnMetadata;
      _values = values;
    }

    static DerivedColumnArgument ofColumn(ColumnMetadata columnMetadata) {
      return new DerivedColumnArgument(columnMetadata, null);
    }

    static DerivedColumnArgument ofValues(IntFunction<Object> values) {
      return new DerivedColumnArgument(null, values);
    }

    ColumnMetadata getColumnMetadata() {
      return _columnMetadata;
    }

    @Nullable
    IntFunction<Object> getValues() {
      return _values;
    }
  }

  @SuppressWarnings("rawtypes")
  private class ValueReader implements Closeable {
    final ForwardIndexReader _forwardIndexReader;
    final Dictionary _dictionary;
    final PinotSegmentColumnReader _columnReader;

    ValueReader(ColumnMetadata columnMetadata)
        throws IOException, IndexReaderConstraintException {

      IndexReaderFactory<ForwardIndexReader> readerFactory = StandardIndexes.forward().getReaderFactory();
      FieldIndexConfigs fieldIndexConfigs = new FieldIndexConfigs.Builder()
          .add(StandardIndexes.forward(), ForwardIndexConfig.getDefault(columnMetadata.getForwardIndexEncoding()))
          .build();
      _forwardIndexReader = readerFactory.createIndexReader(_segmentWriter, fieldIndexConfigs, columnMetadata);
      Dictionary dictionary = null;
      try {
        if (columnMetadata.hasDictionary()) {
          dictionary = DictionaryIndexType.read(_segmentWriter, columnMetadata);
        }
        // A null source value is stored as the column's default value. Read the null vector too, so the function sees
        // null for those docs, as it does at ingestion, instead of deriving a non-null value from the placeholder.
        String column = columnMetadata.getColumnName();
        NullValueVectorReaderImpl nullValueVectorReader = null;
        if (_segmentWriter.hasIndexFor(column, StandardIndexes.nullValueVector())) {
          nullValueVectorReader =
              new NullValueVectorReaderImpl(_segmentWriter.getIndexFor(column, StandardIndexes.nullValueVector()));
        }
        _columnReader = new PinotSegmentColumnReader(column, _forwardIndexReader, dictionary, nullValueVectorReader,
            columnMetadata.getMaxNumberOfMultiValues());
      } catch (IOException | RuntimeException e) {
        // The caller never gets this reader to close, so release what was opened before the failure
        if (dictionary != null) {
          dictionary.close();
        }
        _forwardIndexReader.close();
        throw e;
      }
      _dictionary = dictionary;
    }

    @Nullable
    Object getValue(int docId) {
      return _columnReader.isNull(docId) ? null : _columnReader.getValue(docId);
    }

    @Override
    public void close()
        throws IOException {
      _columnReader.close();
      if (_dictionary != null) {
        _dictionary.close();
      }
      _forwardIndexReader.close();
    }
  }
}
