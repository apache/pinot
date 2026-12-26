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
package org.apache.pinot.common.config.provider;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pinot.spi.data.BuiltInVirtualColumnDefinitions;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;


/// Resolves the column names used in a query to the physical column names of a table's [Schema], and physical column
/// names back to the names results show, following the schema's [ColumnNameMode].
///
/// - [ColumnNameMode#NAME]: resolution is exactly the column name map brokers have always used: an exact lookup, or
///   a lookup of the lower-cased name when the cache ignores case. Display names equal the physical names.
/// - [ColumnNameMode#NAME_AND_ALIASES]: a column resolves from its `name` and from each of its aliases. Display names
///   equal the physical names.
/// - [ColumnNameMode#ALIASES_OVERRIDE]: a column with aliases resolves only from its aliases, and displays as its first
///   alias. A column without aliases, and a virtual column such as `$docId`, resolves from and displays as its `name`.
///
/// In both alias modes a query name is first matched exactly. Only when that fails, and the cache ignores case, it is
/// matched ignoring case. A name that matches more than one column is rejected with a [BadQueryRequestException]
/// instead of picking one. Validation of submitted schemas rejects such names under the cluster's case setting, so
/// this guards schemas stored without it, and names that differ only in case once a case-sensitive cluster is made
/// case-insensitive.
///
/// Instances are immutable and thread-safe. The table cache builds a new one on every schema change, so a rename made
/// through the aliases takes effect without reloading segments.
public final class ColumnNameResolver {
  private final Schema _schema;
  private final ColumnNameMode _columnNameMode;
  @Nullable
  private final String _unrecognizedColumnNameMode;
  private final boolean _ignoreCase;
  // Column name map as brokers have always used it: actual column name keyed by column name, lower-cased when ignoring
  // case. Kept for the existing callers and for resolution in NAME mode.
  private final Map<String, String> _columnNameMap;
  // Alias modes only: physical column name keyed by the exact query name
  private final Map<String, String> _queryNameMap;
  // Alias modes only: physical column name keyed by the lower-cased query name, when ignoring case
  private final Map<String, String> _lowerCaseQueryNameMap;
  // Alias modes only: the columns an ambiguous query name matches, keyed the same way as the maps above
  private final Map<String, Set<String>> _ambiguousQueryNames;
  private final Map<String, Set<String>> _ambiguousLowerCaseQueryNames;
  // Display name keyed by physical column name, only for columns whose display name differs from the physical name
  private final Map<String, String> _displayNameMap;
  // Alias modes only, when ignoring case: the query name as written in the schema keyed by the lower-cased query name
  private final Map<String, String> _lowerCaseQueryNameSpellings;

  private ColumnNameResolver(Schema schema, boolean ignoreCase) {
    _schema = schema;
    _columnNameMode = schema.getColumnNameMode();
    _unrecognizedColumnNameMode = schema.getUnrecognizedColumnNameMode();
    _ignoreCase = ignoreCase;
    _columnNameMap = buildColumnNameMap(schema, ignoreCase);

    if (!_columnNameMode.usesAliases()) {
      _queryNameMap = Map.of();
      _lowerCaseQueryNameMap = Map.of();
      _ambiguousQueryNames = Map.of();
      _ambiguousLowerCaseQueryNames = Map.of();
      _displayNameMap = Map.of();
      _lowerCaseQueryNameSpellings = Map.of();
      return;
    }

    Map<String, String> queryNameMap = new HashMap<>();
    Map<String, String> lowerCaseQueryNameMap = new HashMap<>();
    Map<String, Set<String>> ambiguousQueryNames = new HashMap<>();
    Map<String, Set<String>> ambiguousLowerCaseQueryNames = new HashMap<>();
    Map<String, String> displayNameMap = new HashMap<>();
    Map<String, String> lowerCaseQueryNameSpellings = new HashMap<>();
    for (FieldSpec fieldSpec : schema.getAllFieldSpecs()) {
      String columnName = fieldSpec.getName();
      List<String> aliases = fieldSpec.getAliases();
      boolean hasAliases = CollectionUtils.isNotEmpty(aliases);
      if (_columnNameMode == ColumnNameMode.NAME_AND_ALIASES || !hasAliases || isVirtualColumn(fieldSpec)) {
        addQueryName(columnName, columnName, queryNameMap, ambiguousQueryNames, lowerCaseQueryNameMap,
            ambiguousLowerCaseQueryNames, ignoreCase);
        lowerCaseQueryNameSpellings.putIfAbsent(columnName.toLowerCase(Locale.ROOT), columnName);
      }
      if (hasAliases) {
        for (String alias : aliases) {
          addQueryName(alias, columnName, queryNameMap, ambiguousQueryNames, lowerCaseQueryNameMap,
              ambiguousLowerCaseQueryNames, ignoreCase);
          lowerCaseQueryNameSpellings.putIfAbsent(alias.toLowerCase(Locale.ROOT), alias);
        }
        if (_columnNameMode == ColumnNameMode.ALIASES_OVERRIDE) {
          displayNameMap.put(columnName, aliases.get(0));
        }
      }
    }
    _queryNameMap = Collections.unmodifiableMap(queryNameMap);
    _lowerCaseQueryNameMap = Collections.unmodifiableMap(lowerCaseQueryNameMap);
    _ambiguousQueryNames = Collections.unmodifiableMap(ambiguousQueryNames);
    _ambiguousLowerCaseQueryNames = Collections.unmodifiableMap(ambiguousLowerCaseQueryNames);
    _displayNameMap = Collections.unmodifiableMap(displayNameMap);
    _lowerCaseQueryNameSpellings = ignoreCase ? Collections.unmodifiableMap(lowerCaseQueryNameSpellings) : Map.of();
  }

  /// Built-in virtual columns are added to the cached schema without a virtual column provider, so they are also
  /// recognized by name.
  private static boolean isVirtualColumn(FieldSpec fieldSpec) {
    return fieldSpec.isVirtualColumn() || BuiltInVirtualColumnDefinitions.NAMES.contains(fieldSpec.getName());
  }

  /// Creates a resolver for the given schema. The schema should already contain the virtual columns queries can
  /// reference, and must not be modified afterwards.
  public static ColumnNameResolver create(Schema schema, boolean ignoreCase) {
    return new ColumnNameResolver(schema, ignoreCase);
  }

  private static Map<String, String> buildColumnNameMap(Schema schema, boolean ignoreCase) {
    Map<String, String> columnNameMap = new HashMap<>();
    if (ignoreCase) {
      for (String columnName : schema.getColumnNames()) {
        columnNameMap.put(columnName.toLowerCase(), columnName);
      }
    } else {
      for (String columnName : schema.getColumnNames()) {
        columnNameMap.put(columnName, columnName);
      }
    }
    return columnNameMap;
  }

  private static void addQueryName(String queryName, String columnName, Map<String, String> queryNameMap,
      Map<String, Set<String>> ambiguousQueryNames, Map<String, String> lowerCaseQueryNameMap,
      Map<String, Set<String>> ambiguousLowerCaseQueryNames, boolean ignoreCase) {
    putOrMarkAmbiguous(queryName, columnName, queryNameMap, ambiguousQueryNames);
    if (ignoreCase) {
      putOrMarkAmbiguous(queryName.toLowerCase(Locale.ROOT), columnName, lowerCaseQueryNameMap,
          ambiguousLowerCaseQueryNames);
    }
  }

  private static void putOrMarkAmbiguous(String key, String columnName, Map<String, String> map,
      Map<String, Set<String>> ambiguousNames) {
    Set<String> ambiguousColumns = ambiguousNames.get(key);
    if (ambiguousColumns != null) {
      ambiguousColumns.add(columnName);
      return;
    }
    String existingColumnName = map.putIfAbsent(key, columnName);
    if (existingColumnName != null && !existingColumnName.equals(columnName)) {
      map.remove(key);
      Set<String> columns = new TreeSet<>();
      columns.add(existingColumnName);
      columns.add(columnName);
      ambiguousNames.put(key, columns);
    }
  }

  /// Returns the schema this resolver was created from, so that a caller can use both from one table cache read.
  public Schema getSchema() {
    return _schema;
  }

  public ColumnNameMode getColumnNameMode() {
    return _columnNameMode;
  }

  /// Returns the schema's `columnNameMode` when this version does not recognize it, such as one written by a newer
  /// version, or `null`. Such a schema resolves as in [ColumnNameMode#NAME], which can be the wrong column, so query
  /// engines reject queries on it.
  @Nullable
  public String getUnrecognizedColumnNameMode() {
    return _unrecognizedColumnNameMode;
  }

  /// Returns the query names that resolve to a column with the old schema but no longer resolve to that same column
  /// with the new one, sorted: queries using them would fail or read another column. Names of columns the new schema
  /// no longer has are left out, as dropping a column is reported on its own.
  public static List<String> getChangedQueryNames(Schema oldSchema, Schema newSchema, boolean ignoreCase) {
    ColumnNameResolver oldResolver = create(oldSchema, ignoreCase);
    ColumnNameResolver newResolver = create(newSchema, ignoreCase);
    Map<String, String> oldQueryNameMap =
        oldResolver._columnNameMode.usesAliases() ? oldResolver._queryNameMap : oldResolver._columnNameMap;
    Set<String> changedQueryNames = new TreeSet<>();
    for (Map.Entry<String, String> entry : oldQueryNameMap.entrySet()) {
      String queryName = entry.getKey();
      String oldColumnName = entry.getValue();
      if (!newSchema.hasColumn(oldColumnName)) {
        continue;
      }
      String newColumnName;
      try {
        newColumnName = newResolver.resolve(queryName);
      } catch (BadQueryRequestException e) {
        newColumnName = null;
      }
      if (!oldColumnName.equals(newColumnName)) {
        changedQueryNames.add(queryName);
      }
    }
    return List.copyOf(changedQueryNames);
  }

  public boolean isIgnoreCase() {
    return _ignoreCase;
  }

  /// Returns the column name map brokers have always used: the actual column name keyed by column name, with
  /// lower-cased keys when ignoring case. It does not contain aliases in any mode.
  public Map<String, String> getColumnNameMap() {
    return _columnNameMap;
  }

  /// Returns the physical column name for the given query name, or `null` if no column has that query name. The name
  /// must already be stripped of any table name prefix.
  ///
  /// @throws BadQueryRequestException if the name matches more than one column
  @Nullable
  public String resolve(String queryName) {
    if (!_columnNameMode.usesAliases()) {
      return _columnNameMap.get(_ignoreCase ? queryName.toLowerCase() : queryName);
    }
    Set<String> ambiguousColumns = _ambiguousQueryNames.get(queryName);
    if (ambiguousColumns != null) {
      throw ambiguousColumnNameException(queryName, ambiguousColumns);
    }
    String columnName = _queryNameMap.get(queryName);
    if (columnName != null || !_ignoreCase) {
      return columnName;
    }
    String lowerCaseQueryName = queryName.toLowerCase(Locale.ROOT);
    ambiguousColumns = _ambiguousLowerCaseQueryNames.get(lowerCaseQueryName);
    if (ambiguousColumns != null) {
      throw ambiguousColumnNameException(queryName, ambiguousColumns);
    }
    return _lowerCaseQueryNameMap.get(lowerCaseQueryName);
  }

  /// Returns the query name the given name matches, spelled as in the schema, or `null` if no column has that query
  /// name. A name matched exactly is returned as is; a name matched ignoring case is returned in the schema's case. In
  /// [ColumnNameMode#NAME] this is the physical column name.
  ///
  /// @throws BadQueryRequestException if the name matches more than one column
  @Nullable
  public String getQueryNameSpelling(String queryName) {
    String physicalColumnName = resolve(queryName);
    if (physicalColumnName == null || !_columnNameMode.usesAliases()) {
      return physicalColumnName;
    }
    if (_queryNameMap.containsKey(queryName)) {
      return queryName;
    }
    return _lowerCaseQueryNameSpellings.get(queryName.toLowerCase(Locale.ROOT));
  }

  private BadQueryRequestException ambiguousColumnNameException(String queryName, Set<String> columnNames) {
    return new BadQueryRequestException(
        "Column name '" + queryName + "' is ambiguous: it matches columns " + columnNames + " (column name mode: "
            + _columnNameMode + ")");
  }

  /// Returns the name results show for the given physical column name. This is the physical name itself unless the
  /// schema is in [ColumnNameMode#ALIASES_OVERRIDE] and the column has aliases.
  public String getDisplayName(String physicalColumnName) {
    return _displayNameMap.getOrDefault(physicalColumnName, physicalColumnName);
  }

  /// Returns the physical column name keyed by exact query name. Empty in [ColumnNameMode#NAME], where
  /// [#getColumnNameMap()] applies. Names that match more than one column are left out; [#resolve(String)] rejects
  /// them.
  public Map<String, String> getQueryNameMap() {
    return _queryNameMap;
  }

  /// Returns the display name keyed by physical column name, for the columns whose display name differs from their
  /// physical name.
  public Map<String, String> getDisplayNameMap() {
    return _displayNameMap;
  }
}
