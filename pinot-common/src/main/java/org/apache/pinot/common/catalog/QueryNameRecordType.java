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
package org.apache.pinot.common.catalog;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rel.type.StructKind;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.spi.data.ColumnNameMode;


/// Row type of a table whose schema resolves aliases (see [org.apache.pinot.spi.data.ColumnNameMode]).
///
/// It has one field per column, named after the column's display name, so `SELECT *` and result headers use display
/// names, and a `name` that aliases replace does not exist for the planner. [PinotNameMatcher] looks up a name in
/// this row type with [#getFieldByQueryName], so every query name of a column, not only its display name, resolves to
/// the column's field, following the same rules as the single-stage engine.
///
/// The type string includes the table name and every query name with its column, so Calcite's type cache, which treats
/// types with equal type strings as the same type, never substitutes a plain row type with the same fields for this
/// one, this one for a plain row type, or one built from an older schema of the table for this one.
///
/// Immutable and thread-safe.
public class QueryNameRecordType extends RelRecordType implements QueryNameRowType {
  private final String _tableName;
  private final ColumnNameResolver _resolver;
  // Field keyed by physical column name
  private final Map<String, RelDataTypeField> _fieldByPhysicalColumnName;
  // Every query name with its physical column, sorted by query name, for the type string
  private final String _queryNames;
  // Query names other than the field name, keyed by physical column name, for the columns that have some
  private final Map<String, List<String>> _otherQueryNamesByPhysicalColumnName;

  /// @param fields the fields of the columns, named after their display names
  public QueryNameRecordType(String tableName, ColumnNameResolver resolver, List<RelDataTypeField> fields) {
    super(StructKind.FULLY_QUALIFIED, fields, false);
    _tableName = tableName;
    _resolver = resolver;
    StringBuilder queryNames = new StringBuilder();
    for (Map.Entry<String, String> entry : new TreeMap<>(resolver.getQueryNameMap()).entrySet()) {
      if (queryNames.length() > 0) {
        queryNames.append(", ");
      }
      queryNames.append(entry.getKey()).append("->").append(entry.getValue());
    }
    _queryNames = queryNames.toString();
    _fieldByPhysicalColumnName = new HashMap<>();
    for (RelDataTypeField field : fields) {
      String physicalColumnName = resolver.resolve(field.getName());
      if (physicalColumnName != null) {
        _fieldByPhysicalColumnName.put(physicalColumnName, field);
      }
    }
    // Sorted by query name, so that the names a copy of this row type carries do not depend on the hash order
    _otherQueryNamesByPhysicalColumnName = new HashMap<>();
    for (Map.Entry<String, String> entry : new TreeMap<>(resolver.getQueryNameMap()).entrySet()) {
      RelDataTypeField field = _fieldByPhysicalColumnName.get(entry.getValue());
      if (field != null && !(resolver.isIgnoreCase() ? field.getName().equalsIgnoreCase(entry.getKey())
          : field.getName().equals(entry.getKey()))) {
        _otherQueryNamesByPhysicalColumnName.computeIfAbsent(entry.getValue(), k -> new ArrayList<>())
            .add(entry.getKey());
      }
    }
    _otherQueryNamesByPhysicalColumnName.replaceAll((physicalColumnName, names) -> List.copyOf(names));
    // The constructor of the parent class computed the digest before the fields above were set
    computeDigest();
  }

  public String getTableName() {
    return _tableName;
  }

  public ColumnNameMode getColumnNameMode() {
    return _resolver.getColumnNameMode();
  }

  /// Returns whether a column has a query name other than its field name, its display name. A query that copies the
  /// fields of this row type with `*` names the copy after the field names, so it carries these names with a
  /// [DerivedQueryNameRecordType].
  @Override
  public boolean hasQueryNamesOtherThanFieldNames() {
    return !_otherQueryNamesByPhysicalColumnName.isEmpty();
  }

  /// Returns the query names of the column of the given field other than its display name, sorted. A name that matches
  /// more than one column, which [ColumnNameResolver#resolve] rejects, is not one of them.
  @Override
  public List<String> getQueryNamesOtherThanFieldName(RelDataTypeField field) {
    return _otherQueryNamesByPhysicalColumnName.getOrDefault(getPhysicalColumnName(field.getName()), List.of());
  }

  @Override
  public boolean isIgnoreCase() {
    return _resolver.isIgnoreCase();
  }

  /// Returns the field of the column the given query name refers to, or `null` if no column of this row type has that
  /// name.
  ///
  /// @throws org.apache.pinot.spi.exception.BadQueryRequestException if the name matches more than one column
  @Nullable
  @Override
  public RelDataTypeField getFieldByQueryName(String queryName) {
    String physicalColumnName = _resolver.resolve(queryName);
    return physicalColumnName != null ? _fieldByPhysicalColumnName.get(physicalColumnName) : null;
  }

  /// Returns the field of the given physical column, or `null` if this row type has no field for it.
  @Nullable
  public RelDataTypeField getFieldByPhysicalColumnName(String physicalColumnName) {
    return _fieldByPhysicalColumnName.get(physicalColumnName);
  }

  /// Returns the physical column name of the given field name, or the field name itself if it is not a query name of
  /// this table.
  public String getPhysicalColumnName(String fieldName) {
    String physicalColumnName = _resolver.resolve(fieldName);
    return physicalColumnName != null ? physicalColumnName : fieldName;
  }

  @Override
  protected void generateTypeString(StringBuilder sb, boolean withDetail) {
    super.generateTypeString(sb, withDetail);
    // Null while the constructor of the parent class computes the first digest
    if (_resolver != null) {
      sb.append(" QUERY_NAMES(").append(_tableName).append(':').append(_resolver.getColumnNameMode()).append(':')
          .append(_queryNames).append(')');
    }
  }
}
