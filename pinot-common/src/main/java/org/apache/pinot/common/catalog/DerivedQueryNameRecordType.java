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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.pinot.spi.exception.BadQueryRequestException;


/// Row type of a query that copies columns of a [QueryNameRowType] with `*`, such as `SELECT * FROM t`, `TABLE t` or
/// a set operation of such queries, where `t` is a table whose schema resolves aliases or another such query.
///
/// Calcite names each column of the copy after its field name only, the display name of the column. This row type also
/// carries the other query names of the column, so a query reading the copy can use them. Without them, a query reading
/// the copy with such a name fails, or, when an outer query reads a table that has the name, silently reads the column
/// of that table as a correlated reference.
///
/// [PinotNameMatcher] looks up a name with [#getFieldByQueryName], which returns, in this order:
/// 1. the field with exactly that name. Calcite qualifies a column with the name of its field and looks the qualified
///    name up again, so a field name always refers to its own field.
/// 2. the field with exactly that query name.
/// 3. when names ignore case, the field whose name or query name matches ignoring case. A name that matches more than
///    one field is rejected, as [org.apache.pinot.common.config.provider.ColumnNameResolver] rejects a name that
///    matches more than one column.
///
/// A query name is carried only by the first field that has it, and not at all when it is the name of a field. Calcite
/// does the same with field names: when `*` copies the column `col1` of two tables, the second is named `col10`, and
/// `col1` refers to the first.
///
/// The type string includes the query names, so Calcite's type cache never substitutes a plain row type with the same
/// fields for this one, or this one for a plain row type.
///
/// Immutable and thread-safe.
public class DerivedQueryNameRecordType extends RelRecordType implements QueryNameRowType {
  private final boolean _ignoreCase;
  // Query names other than the field name, by field index
  private final List<List<String>> _queryNames;
  private final Map<String, Integer> _fieldIndexByName;
  private final Map<String, Integer> _fieldIndexByQueryName;
  // When ignoring case, the indexes of the fields whose name or a query name matches, keyed by the lower-cased name
  private final Map<String, Set<Integer>> _fieldIndexesByLowerCaseName;

  private DerivedQueryNameRecordType(RelDataType rowType, List<List<String>> queryNames, boolean ignoreCase) {
    super(rowType.getStructKind(), rowType.getFieldList(), rowType.isNullable());
    _ignoreCase = ignoreCase;
    List<RelDataTypeField> fields = getFieldList();
    _fieldIndexByName = new HashMap<>();
    for (RelDataTypeField field : fields) {
      _fieldIndexByName.putIfAbsent(field.getName(), field.getIndex());
    }
    _fieldIndexByQueryName = new HashMap<>();
    List<List<String>> carriedQueryNames = new ArrayList<>(fields.size());
    for (int i = 0; i < fields.size(); i++) {
      List<String> carried = new ArrayList<>();
      for (String queryName : queryNames.get(i)) {
        if (!_fieldIndexByName.containsKey(queryName) && _fieldIndexByQueryName.putIfAbsent(queryName, i) == null) {
          carried.add(queryName);
        }
      }
      carriedQueryNames.add(List.copyOf(carried));
    }
    _queryNames = List.copyOf(carriedQueryNames);
    _fieldIndexesByLowerCaseName = new HashMap<>();
    if (ignoreCase) {
      for (int i = 0; i < fields.size(); i++) {
        addLowerCaseName(fields.get(i).getName(), i);
        for (String queryName : _queryNames.get(i)) {
          addLowerCaseName(queryName, i);
        }
      }
    }
    // The constructor of the parent class computed the digest before the fields above were set
    computeDigest();
  }

  private void addLowerCaseName(String name, int fieldIndex) {
    _fieldIndexesByLowerCaseName.computeIfAbsent(name.toLowerCase(Locale.ROOT), k -> new TreeSet<>()).add(fieldIndex);
  }

  /// Returns `rowType` with its fields carrying the given query names, or `rowType` itself when none of them is
  /// carried: each name is a field name, or a query name of an earlier field.
  ///
  /// @param queryNames for each field of `rowType`, the query names other than its field name
  /// @param ignoreCase whether query names match ignoring case when no name matches exactly
  public static RelDataType create(RelDataType rowType, List<List<String>> queryNames, boolean ignoreCase) {
    DerivedQueryNameRecordType derivedRowType = new DerivedQueryNameRecordType(rowType, queryNames, ignoreCase);
    return derivedRowType.hasQueryNamesOtherThanFieldNames() ? derivedRowType : rowType;
  }

  @Nullable
  @Override
  public RelDataTypeField getFieldByQueryName(String queryName) {
    Integer fieldIndex = _fieldIndexByName.get(queryName);
    if (fieldIndex == null) {
      fieldIndex = _fieldIndexByQueryName.get(queryName);
    }
    if (fieldIndex == null && _ignoreCase) {
      Set<Integer> fieldIndexes = _fieldIndexesByLowerCaseName.get(queryName.toLowerCase(Locale.ROOT));
      if (fieldIndexes != null) {
        if (fieldIndexes.size() > 1) {
          List<String> fieldNames = new ArrayList<>(fieldIndexes.size());
          for (int index : fieldIndexes) {
            fieldNames.add(getFieldList().get(index).getName());
          }
          throw new BadQueryRequestException(
              "Column name '" + queryName + "' is ambiguous: it matches columns " + fieldNames);
        }
        fieldIndex = fieldIndexes.iterator().next();
      }
    }
    return fieldIndex != null ? getFieldList().get(fieldIndex) : null;
  }

  @Override
  public List<String> getQueryNamesOtherThanFieldName(RelDataTypeField field) {
    return _queryNames.get(field.getIndex());
  }

  @Override
  public boolean hasQueryNamesOtherThanFieldNames() {
    for (List<String> queryNames : _queryNames) {
      if (!queryNames.isEmpty()) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean isIgnoreCase() {
    return _ignoreCase;
  }

  @Override
  protected void generateTypeString(StringBuilder sb, boolean withDetail) {
    super.generateTypeString(sb, withDetail);
    // Null while the constructor of the parent class computes the first digest
    if (_queryNames != null) {
      sb.append(" QUERY_NAMES(").append(_ignoreCase ? "IGNORE_CASE" : "MATCH_CASE");
      for (int i = 0; i < _queryNames.size(); i++) {
        if (!_queryNames.get(i).isEmpty()) {
          sb.append(", ").append(getFieldList().get(i).getName()).append("<-").append(_queryNames.get(i));
        }
      }
      sb.append(')');
    }
  }
}
