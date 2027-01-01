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
package org.apache.pinot.spi.data;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Preconditions;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.FieldSpec.FieldType;
import org.apache.pinot.spi.utils.EqualityUtils;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.SqlUtils;
import org.apache.pinot.spi.utils.StringUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `Schema` class is defined for each table to describe the details of the table's fields (columns).
///
/// Four field types are supported: DIMENSION, METRIC, TIME, DATE_TIME.
/// ([DimensionFieldSpec], [MetricFieldSpec],
/// [TimeFieldSpec], [DateTimeFieldSpec])
///
/// For each field, a [FieldSpec] is defined to provide the details of the field.
///
/// There could be multiple DIMENSION or METRIC or DATE_TIME fields, but at most 1 TIME field.
///
/// In pinot, we store data using 5 `DataType`s: INT, LONG, FLOAT, DOUBLE, STRING. All other
/// `DataType`s will be converted to one of them.
@SuppressWarnings("unused")
@JsonIgnoreProperties(ignoreUnknown = true)
public final class Schema implements Serializable {
  private static final Logger LOGGER = LoggerFactory.getLogger(Schema.class);

  private String _schemaName;
  @Nullable
  private String _description;
  @Nullable
  private List<String> _tags;
  private boolean _enableColumnBasedNullHandling;
  // Column name mode as written in the schema JSON: a known mode's canonical name, an unrecognized value kept verbatim
  // so it survives a read-modify-write by this version, or null for the default mode.
  @Nullable
  private String _columnNameMode;
  // Highest config-migration version applied to this schema by the controller's startup migration
  // chain (see org.apache.pinot.spi.config.migration). 0 means "written before the migration
  // framework existed". This is migration bookkeeping, not part of the schema's logical identity, so
  // it is intentionally excluded from equals()/hashCode(). Older controllers ignore the JSON field
  // via @JsonIgnoreProperties(ignoreUnknown = true), keeping rollback safe.
  private int _configMigrationVersion;
  private final List<DimensionFieldSpec> _dimensionFieldSpecs = new ArrayList<>();
  private final List<MetricFieldSpec> _metricFieldSpecs = new ArrayList<>();
  @SuppressWarnings("deprecation")
  private TimeFieldSpec _timeFieldSpec;
  private final List<DateTimeFieldSpec> _dateTimeFieldSpecs = new ArrayList<>();
  private final List<ComplexFieldSpec> _complexFieldSpecs = new ArrayList<>();
  // names of the columns that used as primary keys
  // TODO(yupeng): add validation checks like duplicate columns and use of time column
  @Nullable
  private List<String> _primaryKeyColumns;

  // Json ignored fields
  // NOTE: Use TreeMap so that the columns are ordered alphabetically
  private final TreeMap<String, FieldSpec> _fieldSpecMap = new TreeMap<>();
  private final List<String> _dimensionNames = new ArrayList<>();
  private final List<String> _metricNames = new ArrayList<>();
  private final List<String> _dateTimeNames = new ArrayList<>();
  private final List<String> _complexNames = new ArrayList<>();
  // Set to true if this schema has a JSON column (used to quickly decide whether to run JsonStatementOptimizer on
  // queries or not).
  private boolean _hasJSONColumn;

  public static Schema fromFile(File schemaFile)
      throws IOException {
    return JsonUtils.fileToObject(schemaFile, Schema.class);
  }

  public static Schema fromString(String schemaString)
      throws IOException {
    return JsonUtils.stringToObject(schemaString, Schema.class);
  }

  public static Pair<Schema, Map<String, Object>> parseSchemaAndUnrecognizedPropsfromInputStream(
      InputStream schemaInputStream)
      throws IOException {
    return JsonUtils.inputStreamToObjectAndUnrecognizedProperties(schemaInputStream, Schema.class);
  }

  public static Schema fromInputStream(InputStream schemaInputStream)
      throws IOException {
    return JsonUtils.inputStreamToObject(schemaInputStream, Schema.class);
  }

  public static void validate(FieldType fieldType, DataType dataType) {
    switch (fieldType) {
      case DIMENSION:
      case TIME:
      case DATE_TIME:
        switch (dataType) {
          case INT:
          case LONG:
          case FLOAT:
          case DOUBLE:
          case BIG_DECIMAL:
          case BOOLEAN:
          case TIMESTAMP:
          case STRING:
          case JSON:
          case BYTES:
          case UUID:
            break;
          default:
            throw new IllegalStateException(
                "Unsupported data type: " + dataType + " in DIMENSION/TIME field");
        }
        break;
      case METRIC:
        switch (dataType) {
          case INT:
          case LONG:
          case FLOAT:
          case DOUBLE:
          case BIG_DECIMAL:
          case BYTES:
            break;
          default:
            throw new IllegalStateException("Unsupported data type: " + dataType + " in METRIC field");
        }
        break;
      case COMPLEX:
        switch (dataType) {
          case STRUCT:
          case MAP:
          case LIST:
            break;
          case OPEN_STRUCT:
            break;
          default:
            throw new IllegalStateException("Unsupported data type: " + dataType + " in COMPLEX field");
        }
        break;
      default:
        throw new IllegalStateException("Unsupported data type: " + dataType + " for field");
    }
  }

  /// NOTE: schema name could be null in tests
  public String getSchemaName() {
    return _schemaName;
  }

  public void setSchemaName(String schemaName) {
    _schemaName = schemaName;
  }

  @Nullable
  public String getDescription() {
    return _description;
  }

  public void setDescription(@Nullable String description) {
    _description = description;
  }

  @Nullable
  public List<String> getTags() {
    return _tags;
  }

  public void setTags(@Nullable List<String> tags) {
    _tags = tags;
  }

  public boolean isEnableColumnBasedNullHandling() {
    return _enableColumnBasedNullHandling;
  }

  public void setEnableColumnBasedNullHandling(boolean enableColumnBasedNullHandling) {
    _enableColumnBasedNullHandling = enableColumnBasedNullHandling;
  }

  /// Returns the [ColumnNameMode] of this schema. Returns [ColumnNameMode#DEFAULT] when the schema does not set a mode,
  /// or sets a value this version does not recognize.
  @JsonIgnore
  public ColumnNameMode getColumnNameMode() {
    ColumnNameMode mode = ColumnNameMode.fromString(_columnNameMode);
    return mode != null ? mode : ColumnNameMode.DEFAULT;
  }

  /// Returns the `columnNameMode` value as written if this version does not recognize it, or `null` if the schema sets
  /// no mode or a recognized one. Such a schema behaves as [ColumnNameMode#DEFAULT]; this lets new schemas submitted
  /// to the controller be rejected instead of silently taking that default.
  @JsonIgnore
  @Nullable
  public String getUnrecognizedColumnNameMode() {
    return _columnNameMode != null && ColumnNameMode.fromString(_columnNameMode) == null ? _columnNameMode : null;
  }

  /// Sets the [ColumnNameMode] of this schema. Setting [ColumnNameMode#DEFAULT] clears the mode, so the schema JSON
  /// stays the same as for a schema that never set it.
  @JsonIgnore
  public void setColumnNameMode(ColumnNameMode columnNameMode) {
    _columnNameMode = columnNameMode == ColumnNameMode.DEFAULT ? null : columnNameMode.name();
  }

  /// JSON setter for `columnNameMode`. A recognized value is stored by its canonical name; an unrecognized one is kept
  /// verbatim, so this version reads it as [ColumnNameMode#DEFAULT] but writes it back unchanged.
  @JsonProperty("columnNameMode")
  private void setColumnNameModeFromJson(@Nullable String columnNameMode) {
    if (StringUtils.isBlank(columnNameMode)) {
      _columnNameMode = null;
      return;
    }
    ColumnNameMode mode = ColumnNameMode.fromString(columnNameMode);
    if (mode == null) {
      _columnNameMode = columnNameMode;
    } else {
      setColumnNameMode(mode);
    }
  }

  /// The highest config-migration version applied to this schema. See
  /// [org.apache.pinot.spi.config.migration.ConfigMigrationUtils] for how this marker is used.
  public int getConfigMigrationVersion() {
    return _configMigrationVersion;
  }

  public void setConfigMigrationVersion(int configMigrationVersion) {
    _configMigrationVersion = configMigrationVersion;
  }

  @Nullable
  public List<String> getPrimaryKeyColumns() {
    return _primaryKeyColumns;
  }

  public void setPrimaryKeyColumns(List<String> primaryKeyColumns) {
    _primaryKeyColumns = primaryKeyColumns;
  }

  public List<DimensionFieldSpec> getDimensionFieldSpecs() {
    return _dimensionFieldSpecs;
  }

  /// Required by JSON deserializer. DO NOT USE. DO NOT REMOVE.
  /// Adding @Deprecated to prevent usage
  @Deprecated
  public void setDimensionFieldSpecs(List<DimensionFieldSpec> dimensionFieldSpecs) {
    Preconditions.checkState(_dimensionFieldSpecs.isEmpty());

    for (DimensionFieldSpec dimensionFieldSpec : dimensionFieldSpecs) {
      addField(dimensionFieldSpec);
    }
  }

  public List<MetricFieldSpec> getMetricFieldSpecs() {
    return _metricFieldSpecs;
  }

  /// Required by JSON deserializer. DO NOT USE. DO NOT REMOVE.
  /// Adding @Deprecated to prevent usage
  @Deprecated
  public void setMetricFieldSpecs(List<MetricFieldSpec> metricFieldSpecs) {
    Preconditions.checkState(_metricFieldSpecs.isEmpty());

    for (MetricFieldSpec metricFieldSpec : metricFieldSpecs) {
      addField(metricFieldSpec);
    }
  }

  public List<DateTimeFieldSpec> getDateTimeFieldSpecs() {
    return _dateTimeFieldSpecs;
  }

  /// Required by JSON deserializer. DO NOT USE. DO NOT REMOVE.
  /// Adding @Deprecated to prevent usage
  @Deprecated
  public void setDateTimeFieldSpecs(List<DateTimeFieldSpec> dateTimeFieldSpecs) {
    Preconditions.checkState(_dateTimeFieldSpecs.isEmpty());

    for (DateTimeFieldSpec dateTimeFieldSpec : dateTimeFieldSpecs) {
      addField(dateTimeFieldSpec);
    }
  }

  /// @deprecated [TimeFieldSpec] is deprecated. Use [#getSpecForTimeColumn(String)] or
  /// [#getDateTimeSpec(String)] instead.
  @Deprecated
  public TimeFieldSpec getTimeFieldSpec() {
    return _timeFieldSpec;
  }

  /// Required by JSON deserializer. DO NOT USE. DO NOT REMOVE.
  /// Adding @Deprecated to prevent usage
  @Deprecated
  public void setTimeFieldSpec(TimeFieldSpec timeFieldSpec) {
    if (timeFieldSpec != null) {
      addField(timeFieldSpec);
    }
  }

  public List<ComplexFieldSpec> getComplexFieldSpecs() {
    return _complexFieldSpecs;
  }

  /// Required by JSON deserializer. DO NOT USE. DO NOT REMOVE.
  /// Adding @Deprecated to prevent usage
  @Deprecated
  public void setComplexFieldSpecs(List<ComplexFieldSpec> complexFieldSpecs) {
    Preconditions.checkState(_complexFieldSpecs.isEmpty());

    for (ComplexFieldSpec complexFieldSpec : complexFieldSpecs) {
      addField(complexFieldSpec);
    }
  }

  @SuppressWarnings("deprecation")
  public void addField(FieldSpec fieldSpec) {
    Preconditions.checkNotNull(fieldSpec);
    String columnName = fieldSpec.getName();
    Preconditions.checkNotNull(columnName);
    Preconditions.checkState(!_fieldSpecMap.containsKey(columnName),
        "Field spec already exists for column: " + columnName);

    FieldType fieldType = fieldSpec.getFieldType();
    switch (fieldType) {
      case DIMENSION:
        _dimensionNames.add(columnName);
        _dimensionFieldSpecs.add((DimensionFieldSpec) fieldSpec);
        break;
      case METRIC:
        _metricNames.add(columnName);
        _metricFieldSpecs.add((MetricFieldSpec) fieldSpec);
        break;
      case TIME:
        _timeFieldSpec = (TimeFieldSpec) fieldSpec;
        break;
      case DATE_TIME:
        _dateTimeNames.add(columnName);
        _dateTimeFieldSpecs.add((DateTimeFieldSpec) fieldSpec);
        break;
      case COMPLEX:
        _complexNames.add(columnName);
        _complexFieldSpecs.add((ComplexFieldSpec) fieldSpec);
        break;
      default:
        throw new UnsupportedOperationException("Unsupported field type: " + fieldType);
    }

    _hasJSONColumn |= fieldSpec.getDataType().equals(DataType.JSON);
    _fieldSpecMap.put(columnName, fieldSpec);
  }

  public boolean removeField(String columnName) {
    FieldSpec existingFieldSpec = _fieldSpecMap.remove(columnName);
    if (existingFieldSpec != null) {
      FieldType fieldType = existingFieldSpec.getFieldType();
      switch (fieldType) {
        case DIMENSION:
          int index = _dimensionNames.indexOf(columnName);
          _dimensionNames.remove(index);
          _dimensionFieldSpecs.remove(index);
          break;
        case METRIC:
          index = _metricNames.indexOf(columnName);
          _metricNames.remove(index);
          _metricFieldSpecs.remove(index);
          break;
        case TIME:
          _timeFieldSpec = null;
          break;
        case DATE_TIME:
          index = _dateTimeNames.indexOf(columnName);
          _dateTimeNames.remove(index);
          _dateTimeFieldSpecs.remove(index);
          break;
        case COMPLEX:
          index = _complexNames.indexOf(columnName);
          _complexNames.remove(index);
          _complexFieldSpecs.remove(index);
          break;
        default:
          throw new UnsupportedOperationException("Unsupported field type: " + fieldType);
      }
      return true;
    } else {
      return false;
    }
  }

  public boolean hasColumn(String columnName) {
    return _fieldSpecMap.containsKey(columnName);
  }

  @JsonIgnore
  public boolean hasJSONColumn() {
    return _hasJSONColumn;
  }

  @JsonIgnore
  public TreeMap<String, FieldSpec> getFieldSpecMap() {
    return _fieldSpecMap;
  }

  @JsonIgnore
  public NavigableSet<String> getColumnNames() {
    return _fieldSpecMap.navigableKeySet();
  }

  @JsonIgnore
  public TreeSet<String> getPhysicalColumnNames() {
    TreeSet<String> physicalColumnNames = new TreeSet<>();
    for (FieldSpec fieldSpec : _fieldSpecMap.values()) {
      if (!fieldSpec.isVirtualColumn()) {
        physicalColumnNames.add(fieldSpec.getName());
      }
    }
    return physicalColumnNames;
  }

  /// Returns a new schema containing only physical columns.
  ///
  /// All properties but the fields are the same.
  /// All field attributes are a shallow copy without the virtual column.
  public Schema withoutVirtualColumns() {
    Schema newSchema = new Schema();
    newSchema.setSchemaName(getSchemaName());
    newSchema.setDescription(_description);
    newSchema.setTags(_tags);
    newSchema.setEnableColumnBasedNullHandling(isEnableColumnBasedNullHandling());
    newSchema._columnNameMode = _columnNameMode;
    newSchema.setConfigMigrationVersion(_configMigrationVersion);
    List<String> primaryKeyColumns = getPrimaryKeyColumns();
    if (primaryKeyColumns != null) {
      newSchema.setPrimaryKeyColumns(primaryKeyColumns.stream()
          .filter(primaryKey -> {
            FieldSpec fieldSpec = _fieldSpecMap.get(primaryKey);
            return fieldSpec != null && !fieldSpec.isVirtualColumn();
          })
          .collect(Collectors.toList())
      );
    }
    for (FieldSpec fieldSpec : getAllFieldSpecs()) {
      if (!fieldSpec.isVirtualColumn()) {
        newSchema.addField(fieldSpec);
      }
    }
    return newSchema;
  }

  /// NOTE: The returned FieldSpecs are sorted with the column name alphabetically.
  @JsonIgnore
  public Collection<FieldSpec> getAllFieldSpecs() {
    return _fieldSpecMap.values();
  }

  public int size() {
    return _fieldSpecMap.size();
  }

  @JsonIgnore
  public FieldSpec getFieldSpecFor(String columnName) {
    return _fieldSpecMap.get(columnName);
  }

  @JsonIgnore
  public MetricFieldSpec getMetricSpec(String metricName) {
    FieldSpec fieldSpec = _fieldSpecMap.get(metricName);
    if (fieldSpec != null && fieldSpec.getFieldType() == FieldType.METRIC) {
      return (MetricFieldSpec) fieldSpec;
    }
    return null;
  }

  @JsonIgnore
  public DimensionFieldSpec getDimensionSpec(String dimensionName) {
    FieldSpec fieldSpec = _fieldSpecMap.get(dimensionName);
    if (fieldSpec != null && fieldSpec.getFieldType() == FieldType.DIMENSION) {
      return (DimensionFieldSpec) fieldSpec;
    }
    return null;
  }

  @JsonIgnore
  public DateTimeFieldSpec getDateTimeSpec(String dateTimeName) {
    FieldSpec fieldSpec = _fieldSpecMap.get(dateTimeName);
    if (fieldSpec != null && fieldSpec.getFieldType() == FieldType.DATE_TIME) {
      return (DateTimeFieldSpec) fieldSpec;
    }
    return null;
  }

  @JsonIgnore
  public ComplexFieldSpec getComplexSpec(String complexName) {
    FieldSpec fieldSpec = _fieldSpecMap.get(complexName);
    if (fieldSpec != null && fieldSpec.getFieldType() == FieldType.COMPLEX) {
      return (ComplexFieldSpec) fieldSpec;
    }
    return null;
  }

  /// Fetches the DateTimeFieldSpec for the given time column name.
  /// If the columnName is a DATE_TIME column, returns the DateTimeFieldSpec
  /// If the columnName is a TIME column, converts to DateTimeFieldSpec before returning
  @JsonIgnore
  @Nullable
  @SuppressWarnings("deprecation")
  public DateTimeFieldSpec getSpecForTimeColumn(String timeColumnName) {
    FieldSpec fieldSpec = _fieldSpecMap.get(timeColumnName);
    if (fieldSpec != null) {
      if (fieldSpec.getFieldType() == FieldType.DATE_TIME) {
        return (DateTimeFieldSpec) fieldSpec;
      }
      if (fieldSpec.getFieldType() == FieldType.TIME) {
        return convertToDateTimeFieldSpec((TimeFieldSpec) fieldSpec);
      }
    }
    return null;
  }

  @JsonIgnore
  public List<String> getDimensionNames() {
    return _dimensionNames;
  }

  @JsonIgnore
  public List<String> getMetricNames() {
    return _metricNames;
  }

  @JsonIgnore
  public List<String> getDateTimeNames() {
    return _dateTimeNames;
  }

  @JsonIgnore
  public List<String> getComplexNames() {
    return _complexNames;
  }

  /// Returns a json representation of the schema.
  @JsonValue
  public ObjectNode toJsonObject() {
    ObjectNode jsonObject = JsonUtils.newObjectNode();
    jsonObject.put("schemaName", _schemaName);
    if (StringUtils.isNotBlank(_description)) {
      jsonObject.put("description", _description);
    }
    if (_tags != null && !_tags.isEmpty()) {
      ArrayNode tagsArray = JsonUtils.newArrayNode();
      for (String tag : _tags) {
        tagsArray.add(tag);
      }
      jsonObject.set("tags", tagsArray);
    }
    jsonObject.set("enableColumnBasedNullHandling", JsonUtils.objectToJsonNode(_enableColumnBasedNullHandling));
    if (_columnNameMode != null) {
      jsonObject.put("columnNameMode", _columnNameMode);
    }
    // Only emit the migration marker once it has advanced past the initial version, so schemas that
    // predate the migration framework keep serializing to identical JSON.
    if (_configMigrationVersion != 0) {
      jsonObject.put("configMigrationVersion", _configMigrationVersion);
    }
    if (!_dimensionFieldSpecs.isEmpty()) {
      ArrayNode jsonArray = JsonUtils.newArrayNode();
      for (DimensionFieldSpec dimensionFieldSpec : _dimensionFieldSpecs) {
        jsonArray.add(dimensionFieldSpec.toJsonObject());
      }
      jsonObject.set("dimensionFieldSpecs", jsonArray);
    }
    if (!_metricFieldSpecs.isEmpty()) {
      ArrayNode jsonArray = JsonUtils.newArrayNode();
      for (MetricFieldSpec metricFieldSpec : _metricFieldSpecs) {
        jsonArray.add(metricFieldSpec.toJsonObject());
      }
      jsonObject.set("metricFieldSpecs", jsonArray);
    }
    if (_timeFieldSpec != null) {
      jsonObject.set("timeFieldSpec", _timeFieldSpec.toJsonObject());
    }
    if (!_dateTimeFieldSpecs.isEmpty()) {
      ArrayNode jsonArray = JsonUtils.newArrayNode();
      for (DateTimeFieldSpec dateTimeFieldSpec : _dateTimeFieldSpecs) {
        jsonArray.add(dateTimeFieldSpec.toJsonObject());
      }
      jsonObject.set("dateTimeFieldSpecs", jsonArray);
    }
    if (!_complexFieldSpecs.isEmpty()) {
      ArrayNode jsonArray = JsonUtils.newArrayNode();
      for (ComplexFieldSpec complexFieldSpec : _complexFieldSpecs) {
        jsonArray.add(complexFieldSpec.toJsonObject());
      }
      jsonObject.set("complexFieldSpecs", jsonArray);
    }
    if (_primaryKeyColumns != null && !_primaryKeyColumns.isEmpty()) {
      ArrayNode jsonArray = JsonUtils.newArrayNode();
      for (String column : _primaryKeyColumns) {
        jsonArray.add(column);
      }
      jsonObject.set("primaryKeyColumns", jsonArray);
    }
    return jsonObject;
  }

  /// Returns a pretty json string representation of the schema.
  public String toPrettyJsonString() {
    try {
      return JsonUtils.objectToPrettyString(toJsonObject());
    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    }
  }

  /// Returns a single-line json string representation of the schema.
  public String toSingleLineJsonString() {
    return toJsonObject().toString();
  }

  /// Validates a pinot schema.
  ///
  /// The following validations are performed:
  ///
  /// - For dimension, time, date time fields, support [DataType]: INT, LONG, FLOAT, DOUBLE, BIG_DECIMAL,
  ///   BOOLEAN, TIMESTAMP, STRING, JSON, UUID, BYTES
  /// - For metric fields, support [DataType]: INT, LONG, FLOAT, DOUBLE, BIG_DECIMAL, BYTES
  ///
  /// Note: multi-value compatibility checks (e.g. rejecting MV JSON columns) live in
  /// `SchemaUtils.validateMultiValueCompatibility` so that schema construction via
  /// [SchemaBuilder#build()] stays a pure DTO operation; controller-side ingest validation continues
  /// to call `SchemaUtils.validate(Schema)` which enforces those constraints.
  ///
  /// The names queries can use in a [ColumnNameMode] that resolves aliases are not validated here, see
  /// [#validateQueryNames(boolean)].
  public void validate() {
    for (FieldSpec fieldSpec : _fieldSpecMap.values()) {
      FieldType fieldType = fieldSpec.getFieldType();
      DataType dataType = fieldSpec.getDataType();
      String fieldName = fieldSpec.getName();
      try {
        validate(fieldType, dataType);
      } catch (IllegalStateException e) {
        throw new IllegalStateException(e.getMessage() + ": " + fieldName);
      }
    }
  }

  /// Validates the names a query can use when the [ColumnNameMode] resolves aliases. Does nothing in
  /// [ColumnNameMode#NAME].
  ///
  /// - Every alias is non-blank and does not equal, ignoring case, a virtual column name such as `$docId`.
  /// - Every name a query can use refers to exactly one column. In [ColumnNameMode#NAME_AND_ALIASES] those are every
  ///   `name` and every alias, so a `name` equal to another column's alias is rejected. In
  ///   [ColumnNameMode#ALIASES_OVERRIDE] those are every alias, the `name` of each column without aliases, and the
  ///   `name` of each virtual column, so renaming a column to the `name` of a column without aliases is rejected, while
  ///   a swap is allowed. With `ignoreCase` names are compared ignoring case; otherwise only names spelled the same
  ///   collide, so `Amount` and `amount` can be query names of different columns.
  ///
  /// A name that repeats within one column (for example an alias equal to the column's own `name`) is allowed, since
  /// it still refers to a single column.
  ///
  /// Only paths that accept a new or updated schema call this, not [#validate()]: servers call [#validate()] whenever
  /// they start consuming a segment and never read aliases, so a stored schema never stops ingestion over its aliases.
  ///
  /// @param ignoreCase whether queries match column names ignoring case, as the cluster config
  ///                   `enable.case.insensitive` sets
  public void validateQueryNames(boolean ignoreCase) {
    ColumnNameMode columnNameMode = getColumnNameMode();
    if (!columnNameMode.usesAliases()) {
      return;
    }
    Set<String> lowerCaseVirtualColumnNames = new HashSet<>();
    for (String virtualColumnName : BuiltInVirtualColumnDefinitions.NAMES) {
      lowerCaseVirtualColumnNames.add(virtualColumnName.toLowerCase(Locale.ROOT));
    }
    for (FieldSpec fieldSpec : _fieldSpecMap.values()) {
      if (fieldSpec.isVirtualColumn()) {
        lowerCaseVirtualColumnNames.add(fieldSpec.getName().toLowerCase(Locale.ROOT));
      }
    }

    // Query name, lower-cased when ignoring case -> name of the column it refers to
    Map<String, String> columnByQueryNameKey = new HashMap<>();
    for (FieldSpec fieldSpec : _fieldSpecMap.values()) {
      String columnName = fieldSpec.getName();
      List<String> aliases = fieldSpec.getAliases();
      List<String> queryNames = new ArrayList<>();
      if (columnNameMode == ColumnNameMode.NAME_AND_ALIASES || CollectionUtils.isEmpty(aliases)
          || lowerCaseVirtualColumnNames.contains(columnName.toLowerCase(Locale.ROOT))) {
        queryNames.add(columnName);
      }
      if (aliases != null) {
        for (String alias : aliases) {
          Preconditions.checkState(StringUtils.isNotBlank(alias), "Column: %s has a blank alias", columnName);
          Preconditions.checkState(!lowerCaseVirtualColumnNames.contains(alias.toLowerCase(Locale.ROOT)),
              "Alias: %s of column: %s collides with a virtual column", alias, columnName);
          queryNames.add(alias);
        }
      }
      for (String queryName : queryNames) {
        String existingColumnName = columnByQueryNameKey.putIfAbsent(
            ignoreCase ? queryName.toLowerCase(Locale.ROOT) : queryName, columnName);
        Preconditions.checkState(existingColumnName == null || existingColumnName.equals(columnName),
            "Query name: %s of column: %s collides with a query name of column: %s (query names must be unique%s "
                + "with column name mode: %s)", queryName, columnName, existingColumnName,
            ignoreCase ? ", ignoring case," : "", columnNameMode);
      }
    }
  }

  public static class SchemaBuilder {
    private final Schema _schema;

    public SchemaBuilder() {
      _schema = new Schema();
    }

    public SchemaBuilder setSchemaName(String schemaName) {
      _schema.setSchemaName(schemaName);
      return this;
    }

    public SchemaBuilder setDescription(@Nullable String description) {
      _schema.setDescription(description);
      return this;
    }

    public SchemaBuilder setTags(@Nullable List<String> tags) {
      _schema.setTags(tags);
      return this;
    }

    public SchemaBuilder setEnableColumnBasedNullHandling(boolean enableColumnBasedNullHandling) {
      _schema.setEnableColumnBasedNullHandling(enableColumnBasedNullHandling);
      return this;
    }

    public SchemaBuilder setColumnNameMode(ColumnNameMode columnNameMode) {
      _schema.setColumnNameMode(columnNameMode);
      return this;
    }

    public SchemaBuilder addField(FieldSpec fieldSpec) {
      _schema.addField(fieldSpec);
      return this;
    }

    public SchemaBuilder addMetricField(String name, DataType dataType) {
      return addMetricField(name, dataType, ignore -> {
      });
    }

    public SchemaBuilder addMetricField(String name, DataType dataType, Consumer<MetricFieldSpec> customizer) {
      MetricFieldSpec fieldSpec = new MetricFieldSpec();
      return addField(fieldSpec, name, dataType, customizer);
    }

    public SchemaBuilder addDimensionField(String name, DataType dataType) {
      return addDimensionField(name, dataType, ignore -> {
      });
    }

    public SchemaBuilder addDimensionField(String name, DataType dataType, Consumer<DimensionFieldSpec> customizer) {
      DimensionFieldSpec fieldSpec = new DimensionFieldSpec();
      return addField(fieldSpec, name, dataType, customizer);
    }

    public SchemaBuilder addDateTimeField(String name, DataType dataType, String format, String granularity) {
      return addDateTimeField(name, dataType, format, granularity, ignore -> {
      });
    }

    public SchemaBuilder addDateTimeField(String name, DataType dataType, String format, String granularity,
        Consumer<DateTimeFieldSpec> customizer) {
      DateTimeFieldSpec fieldSpec = new DateTimeFieldSpec();
      fieldSpec.setFormat(format);
      fieldSpec.setGranularity(granularity);
      return addField(fieldSpec, name, dataType, customizer);
    }

    private <E extends FieldSpec> SchemaBuilder addField(E fieldSpec, String name, DataType dataType,
        Consumer<E> customizer) {
      fieldSpec.setName(name);
      fieldSpec.setDataType(dataType);
      customizer.accept(fieldSpec);
      _schema.addField(fieldSpec);
      return this;
    }

    /// Add single value dimensionFieldSpec
    public SchemaBuilder addSingleValueDimension(String dimensionName, DataType dataType) {
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, true));
      return this;
    }

    /// Add single value dimensionFieldSpec with a defaultNullValue
    public SchemaBuilder addSingleValueDimension(String dimensionName, DataType dataType, Object defaultNullValue) {
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, true, defaultNullValue));
      return this;
    }

    /// Add single value dimensionFieldSpec with maxLength and a defaultNullValue
    public SchemaBuilder addSingleValueDimension(String dimensionName, DataType dataType, int maxLength,
        Object defaultNullValue) {
      Preconditions.checkArgument(dataType == DataType.STRING,
          "The maxLength field only applies to STRING field right now");
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, true, maxLength, defaultNullValue));
      return this;
    }

    /// Add multi value dimensionFieldSpec
    public SchemaBuilder addMultiValueDimension(String dimensionName, DataType dataType) {
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, false));
      return this;
    }

    /// Add multi value dimensionFieldSpec with defaultNullValue
    public SchemaBuilder addMultiValueDimension(String dimensionName, DataType dataType, Object defaultNullValue) {
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, false, defaultNullValue));
      return this;
    }

    /// Add multi value dimensionFieldSpec with maxLength and a defaultNullValue
    public SchemaBuilder addMultiValueDimension(String dimensionName, DataType dataType, int maxLength,
        Object defaultNullValue) {
      Preconditions.checkArgument(dataType == DataType.STRING,
          "The maxLength field only applies to STRING field right now");
      _schema.addField(new DimensionFieldSpec(dimensionName, dataType, false, maxLength, defaultNullValue));
      return this;
    }

    /// Add metricFieldSpec
    public SchemaBuilder addMetric(String metricName, DataType dataType) {
      _schema.addField(new MetricFieldSpec(metricName, dataType));
      return this;
    }

    /// Add metricFieldSpec with defaultNullValue
    public SchemaBuilder addMetric(String metricName, DataType dataType, Object defaultNullValue) {
      _schema.addField(new MetricFieldSpec(metricName, dataType, defaultNullValue));
      return this;
    }

    /// @deprecated in favor of [SchemaBuilder#addDateTime(String, DataType, String, String)]
    /// Adds timeFieldSpec with incoming and outgoing granularity spec
    /// This will continue to exist for a while in several tests, as it helps to test backward compatibility of
    /// schemas containing
    /// TimeFieldSpec
    @Deprecated
    public SchemaBuilder addTime(TimeGranularitySpec incomingTimeGranularitySpec,
        @Nullable TimeGranularitySpec outgoingTimeGranularitySpec) {
      if (outgoingTimeGranularitySpec != null) {
        _schema.addField(new TimeFieldSpec(incomingTimeGranularitySpec, outgoingTimeGranularitySpec));
      } else {
        _schema.addField(new TimeFieldSpec(incomingTimeGranularitySpec));
      }
      return this;
    }

    /// Add dateTimeFieldSpec with basic fields
    public SchemaBuilder addDateTime(String name, DataType dataType, String format, String granularity) {
      _schema.addField(new DateTimeFieldSpec(name, dataType, format, granularity));
      return this;
    }

    /// Add dateTimeFieldSpec with basic fields plus defaultNullValue and transformFunction
    public SchemaBuilder addDateTime(String name, DataType dataType, String format, String granularity,
        @Nullable Object defaultNullValue, @Nullable String transformFunction) {
      DateTimeFieldSpec dateTimeFieldSpec =
          new DateTimeFieldSpec(name, dataType, format, granularity, defaultNullValue, transformFunction);
      _schema.addField(dateTimeFieldSpec);
      return this;
    }

    /// Add complex field spec
    /// @param name name of complex (nested) field
    /// @param dataType root data type of complex field
    /// @param childFieldSpecs map of child field specs
    public SchemaBuilder addComplex(String name, DataType dataType, Map<String, FieldSpec> childFieldSpecs) {
      _schema.addField(new ComplexFieldSpec(name, dataType, /* single value field */ true, childFieldSpecs));
      return this;
    }

    /// Adds an OPEN_STRUCT field to the schema.
    ///
    /// @param name field name
    /// @param childFieldSpecs per-key declared types; pass `Map.of()` for none
    public SchemaBuilder addOpenStruct(String name, Map<String, FieldSpec> childFieldSpecs) {
      _schema.addField(new ComplexFieldSpec(name, FieldSpec.DataType.OPEN_STRUCT, true, childFieldSpecs));
      return this;
    }

    public SchemaBuilder setPrimaryKeyColumns(List<String> primaryKeyColumns) {
      _schema.setPrimaryKeyColumns(primaryKeyColumns);
      return this;
    }

    public Schema build() {
      try {
        _schema.validate();
      } catch (Exception e) {
        throw new RuntimeException("Invalid schema", e);
      }
      return _schema;
    }
  }

  @Override
  public String toString() {
    return toPrettyJsonString();
  }

  @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
  @Override
  public boolean equals(Object o) {
    if (EqualityUtils.isSameReference(this, o)) {
      return true;
    }
    if (EqualityUtils.isNullOrNotSameClass(this, o)) {
      return false;
    }
    Schema that = (Schema) o;
    //@formatter:off
    return EqualityUtils.isEqual(_schemaName, that._schemaName)
        && EqualityUtils.isEqual(_description, that._description)
        && EqualityUtils.isEqual(_tags, that._tags)
        && EqualityUtils.isEqualIgnoreOrder(_dimensionFieldSpecs, that._dimensionFieldSpecs)
        && EqualityUtils.isEqualIgnoreOrder(_metricFieldSpecs, that._metricFieldSpecs)
        && EqualityUtils.isEqual(_timeFieldSpec, that._timeFieldSpec)
        && EqualityUtils.isEqualIgnoreOrder(_dateTimeFieldSpecs, that._dateTimeFieldSpecs)
        && EqualityUtils.isEqualIgnoreOrder(_complexFieldSpecs, that._complexFieldSpecs)
        && EqualityUtils.isEqual(_primaryKeyColumns, that._primaryKeyColumns)
        && EqualityUtils.isEqual(_enableColumnBasedNullHandling, that._enableColumnBasedNullHandling)
        && EqualityUtils.isEqual(_columnNameMode, that._columnNameMode);
    //@formatter:on
  }

  /// Updates fields with BOOLEAN data type to STRING if the data type in the old schema is STRING.
  ///
  /// BOOLEAN data type was stored as STRING within the schema before release 0.8.0. In release 0.8.0, we introduced
  /// native BOOLEAN support and BOOLEAN data type is no longer replaced with STRING.
  /// To keep the existing schema backward compatible, when the new field spec has BOOLEAN data type and the old field
  /// spec has STRING data type, set the new field spec's data type to STRING.
  public void updateBooleanFieldsIfNeeded(Schema oldSchema) {
    for (Map.Entry<String, FieldSpec> entry : _fieldSpecMap.entrySet()) {
      FieldSpec fieldSpec = entry.getValue();
      if (fieldSpec.getDataType() == DataType.BOOLEAN) {
        FieldSpec oldFieldSpec = oldSchema.getFieldSpecFor(entry.getKey());
        if (oldFieldSpec != null && oldFieldSpec.getDataType() == DataType.STRING) {
          fieldSpec.setDataType(DataType.STRING);
        }
      }
    }
  }

  /// Check whether the current schema is backward compatible with oldSchema.
  ///
  /// Backward compatibility requires
  /// (1) all columns in oldSchema should be retained.
  /// (2) all column fieldSpecs should be backward compatible with the old ones.
  /// (3) primary key columns should not be changed if present(used in dimension tables, upsert, and dedup).
  ///
  /// @param oldSchema old schema
  public boolean isBackwardCompatibleWith(Schema oldSchema) {
    List<String> oldPrimaryKeys = oldSchema.getPrimaryKeyColumns();
    List<String> newPrimaryKeys = getPrimaryKeyColumns();
    // Allow adding primary keys if not present. Helps add upsert and dedup configs to existing tables.
    if (CollectionUtils.isNotEmpty(oldPrimaryKeys)) {
      if (!Objects.equals(oldPrimaryKeys, newPrimaryKeys)) {
        return false;
      }
    }

    Set<String> columnNames = getColumnNames();
    for (Map.Entry<String, FieldSpec> entry : oldSchema.getFieldSpecMap().entrySet()) {
      String oldSchemaColumnName = entry.getKey();
      if (!columnNames.contains(oldSchemaColumnName)) {
        return false;
      }
      FieldSpec oldSchemaFieldSpec = entry.getValue();
      FieldSpec fieldSpec = getFieldSpecFor(oldSchemaColumnName);

      if (!fieldSpec.isBackwardCompatibleWith(oldSchemaFieldSpec)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public int hashCode() {
    int result = EqualityUtils.hashCodeOf(_schemaName);
    result = EqualityUtils.hashCodeOf(result, _description);
    result = EqualityUtils.hashCodeOf(result, _tags);
    result = EqualityUtils.hashCodeOf(result, _dimensionFieldSpecs);
    result = EqualityUtils.hashCodeOf(result, _metricFieldSpecs);
    result = EqualityUtils.hashCodeOf(result, _timeFieldSpec);
    result = EqualityUtils.hashCodeOf(result, _dateTimeFieldSpecs);
    result = EqualityUtils.hashCodeOf(result, _complexFieldSpecs);
    result = EqualityUtils.hashCodeOf(result, _primaryKeyColumns);
    result = EqualityUtils.hashCodeOf(result, _enableColumnBasedNullHandling);
    result = EqualityUtils.hashCodeOf(result, _columnNameMode);
    return result;
  }

  public static Schema cloneSchemaWithName(Schema source, String newName) {
    try {
      String json = JsonUtils.objectToString(source);
      Schema cloned = JsonUtils.stringToObject(json, Schema.class);
      cloned.setSchemaName(newName);
      return cloned;
    } catch (Exception e) {
      throw new RuntimeException("Failed to clone schema", e);
    }
  }

  /// Helper method that converts a [TimeFieldSpec] to [DateTimeFieldSpec]
  /// 1) If timeFieldSpec contains only incoming granularity spec, directly convert it to a dateTimeFieldSpec
  /// 2) If timeFieldSpec contains incoming aas well as outgoing granularity spec, use the outgoing spec to construct
  /// the dateTimeFieldSpec,
  ///    and configure a transform function for the conversion from incoming
  @SuppressWarnings("deprecation")
  public static DateTimeFieldSpec convertToDateTimeFieldSpec(TimeFieldSpec timeFieldSpec) {
    DateTimeFieldSpec dateTimeFieldSpec = new DateTimeFieldSpec();
    TimeGranularitySpec incomingGranularitySpec = timeFieldSpec.getIncomingGranularitySpec();
    TimeGranularitySpec outgoingGranularitySpec = timeFieldSpec.getOutgoingGranularitySpec();

    dateTimeFieldSpec.setName(outgoingGranularitySpec.getName());
    dateTimeFieldSpec.setDataType(outgoingGranularitySpec.getDataType());

    int outgoingTimeSize = outgoingGranularitySpec.getTimeUnitSize();
    TimeUnit outgoingTimeUnit = outgoingGranularitySpec.getTimeType();
    String outgoingTimeFormat = outgoingGranularitySpec.getTimeFormat();
    String[] split = StringUtil.split(outgoingTimeFormat, ':', 2);
    String timeFormat;
    if (split[0].equals(DateTimeFieldSpec.TimeFormat.EPOCH.name())) {
      timeFormat = outgoingTimeSize + ":" + outgoingTimeUnit.name() + ":EPOCH";
    } else {
      timeFormat = outgoingTimeSize + ":" + outgoingTimeUnit.name() + ":SIMPLE_DATE_FORMAT:" + split[1];
    }
    // TODO: Switch to new format after releasing 0.11.0
//    if (split[0].equals(DateTimeFieldSpec.TimeFormat.EPOCH.name())) {
//      timeFormat = "EPOCH|" + outgoingTimeUnit.name();
//      if (outgoingTimeSize != 1) {
//        timeFormat += "|" + outgoingTimeSize;
//      }
//      timeFormat = outgoingTimeSize + ":" + outgoingTimeUnit.name() + ":EPOCH";
//    } else {
//      timeFormat = "SIMPLE_DATE_FORMAT|" + split[1];
//    }
    dateTimeFieldSpec.setFormat(timeFormat);
    DateTimeGranularitySpec granularitySpec = new DateTimeGranularitySpec(outgoingTimeSize, outgoingTimeUnit);
    dateTimeFieldSpec.setGranularity(outgoingTimeSize + ":" + outgoingTimeUnit.name());

    if (timeFieldSpec.getTransformFunction() != null) {
      dateTimeFieldSpec.setTransformFunction(timeFieldSpec.getTransformFunction());
    } else if (!incomingGranularitySpec.equals(outgoingGranularitySpec)) {
      String incomingName = SqlUtils.quoteIdentifier(incomingGranularitySpec.getName());
      int incomingTimeSize = incomingGranularitySpec.getTimeUnitSize();
      TimeUnit incomingTimeUnit = incomingGranularitySpec.getTimeType();
      String incomingTimeFormat = incomingGranularitySpec.getTimeFormat();
      Preconditions.checkState(
          (incomingTimeFormat.equals(DateTimeFieldSpec.TimeFormat.EPOCH.toString()) || incomingTimeFormat.equals(
              DateTimeFieldSpec.TimeFormat.TIMESTAMP.toString())) && outgoingTimeFormat.equals(incomingTimeFormat),
          "Conversion from incoming to outgoing is not supported for SIMPLE_DATE_FORMAT");
      String transformFunction =
          constructTransformFunctionString(incomingName, incomingTimeSize, incomingTimeUnit, outgoingTimeSize,
              outgoingTimeUnit);
      dateTimeFieldSpec.setTransformFunction(transformFunction);
    }

    dateTimeFieldSpec.setMaxLength(timeFieldSpec.getMaxLength());
    dateTimeFieldSpec.setDefaultNullValue(timeFieldSpec.getDefaultNullValue());

    return dateTimeFieldSpec;
  }

  /// Constructs a transformFunction string for the time column, based on incoming and outgoing timeGranularitySpec
  private static String constructTransformFunctionString(String incomingName, int incomingTimeSize,
      TimeUnit incomingTimeUnit, int outgoingTimeSize, TimeUnit outgoingTimeUnit) {

    String innerFunction = incomingName;
    switch (incomingTimeUnit) {
      case MILLISECONDS:
        // do nothing
        break;
      case SECONDS:
        if (incomingTimeSize > 1) {
          innerFunction = "fromEpochSecondsBucket(" + incomingName + ", " + incomingTimeSize + ")";
        } else {
          innerFunction = "fromEpochSeconds(" + incomingName + ")";
        }
        break;
      case MINUTES:
        if (incomingTimeSize > 1) {
          innerFunction = "fromEpochMinutesBucket(" + incomingName + ", " + incomingTimeSize + ")";
        } else {
          innerFunction = "fromEpochMinutes(" + incomingName + ")";
        }
        break;
      case HOURS:
        if (incomingTimeSize > 1) {
          innerFunction = "fromEpochHoursBucket(" + incomingName + ", " + incomingTimeSize + ")";
        } else {
          innerFunction = "fromEpochHours(" + incomingName + ")";
        }
        break;
      case DAYS:
        if (incomingTimeSize > 1) {
          innerFunction = "fromEpochDaysBucket(" + incomingName + ", " + incomingTimeSize + ")";
        } else {
          innerFunction = "fromEpochDays(" + incomingName + ")";
        }
        break;
      default:
        throw new IllegalStateException("Unsupported incomingTimeUnit - " + incomingTimeUnit);
    }

    String outerFunction = innerFunction;
    switch (outgoingTimeUnit) {
      case MILLISECONDS:
        break;
      case SECONDS:
        if (outgoingTimeSize > 1) {
          outerFunction = "toEpochSecondsBucket(" + innerFunction + ", " + outgoingTimeSize + ")";
        } else {
          outerFunction = "toEpochSeconds(" + innerFunction + ")";
        }
        break;
      case MINUTES:
        if (outgoingTimeSize > 1) {
          outerFunction = "toEpochMinutesBucket(" + innerFunction + ", " + outgoingTimeSize + ")";
        } else {
          outerFunction = "toEpochMinutes(" + innerFunction + ")";
        }
        break;
      case HOURS:
        if (outgoingTimeSize > 1) {
          outerFunction = "toEpochHoursBucket(" + innerFunction + ", " + outgoingTimeSize + ")";
        } else {
          outerFunction = "toEpochHours(" + innerFunction + ")";
        }
        break;
      case DAYS:
        if (outgoingTimeSize > 1) {
          outerFunction = "toEpochDaysBucket(" + innerFunction + ", " + outgoingTimeSize + ")";
        } else {
          outerFunction = "toEpochDays(" + innerFunction + ")";
        }
        break;
      default:
        throw new IllegalStateException("Unsupported outgoingTimeUnit - " + outgoingTimeUnit);
    }
    return outerFunction;
  }
}
