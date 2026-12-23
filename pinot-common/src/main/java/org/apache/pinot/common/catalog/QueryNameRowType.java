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

import java.util.List;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataTypeField;


/// A row type whose fields a query can name by names other than the field names: the row type of a table whose schema
/// resolves aliases ([QueryNameRecordType]), and the row type of a query that copies columns of such a table with `*`
/// ([DerivedQueryNameRecordType]). [PinotNameMatcher] looks up a name in it with [#getFieldByQueryName].
public interface QueryNameRowType {

  /// Returns the field the given query name refers to, or `null` if no field has that name.
  ///
  /// @throws org.apache.pinot.spi.exception.BadQueryRequestException if the name matches more than one field
  @Nullable
  RelDataTypeField getFieldByQueryName(String queryName);

  /// Returns the names, other than its field name, that a query can refer to the given field of this row type by.
  List<String> getQueryNamesOtherThanFieldName(RelDataTypeField field);

  /// Returns whether a field has a query name other than its field name.
  boolean hasQueryNamesOtherThanFieldNames();

  /// Returns whether query names match ignoring case when no name matches exactly.
  boolean isIgnoreCase();
}
