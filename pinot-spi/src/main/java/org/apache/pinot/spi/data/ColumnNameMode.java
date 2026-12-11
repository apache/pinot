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

import javax.annotation.Nullable;


/// Controls which names a query can use to reference a column of a [Schema], and which name results show for it.
///
/// A column always has a `name` ([FieldSpec#getName()]), which is the name stored in segments and referenced by table,
/// index and partition config. A column can also carry [FieldSpec#getAliases()]. The mode decides what role those
/// aliases play at query time:
///
/// | Mode | Names a query can use | Name shown in results and `SELECT *` |
/// |---|---|---|
/// | [#NAME] (default) | `name` | `name` |
/// | [#NAME_AND_ALIASES] | `name` and every alias | `name` |
/// | [#ALIASES_ONLY] | every alias; a column without aliases is hidden | the first alias |
///
/// With [#ALIASES_ONLY], `name` becomes a storage-only identifier, so a column can be renamed by editing its aliases,
/// without rewriting segments or config, and hidden by removing them. Virtual columns such as `$docId` have no aliases
/// and stay queryable by `name` in every mode.
public enum ColumnNameMode {
  /// Aliases are ignored at query time. This is the default and the behavior before the mode existed.
  NAME,
  /// A column can be queried by its `name` or any of its aliases. Results show `name`.
  NAME_AND_ALIASES,
  /// A column can be queried only by its aliases, and results show its first alias. A column without aliases is
  /// hidden: queries cannot reference it and `SELECT *` leaves it out. Virtual columns are the exception and keep
  /// their `name`.
  ALIASES_ONLY;

  /// The mode used when a schema does not set one, or sets one this version does not recognize.
  public static final ColumnNameMode DEFAULT = NAME;

  /// Returns the mode whose name matches `value`, ignoring case, or `null` if `value` is `null` or not a known mode.
  /// Unknown values are tolerated so that a node can read a schema written by a newer version.
  @Nullable
  public static ColumnNameMode fromString(@Nullable String value) {
    if (value == null) {
      return null;
    }
    for (ColumnNameMode mode : values()) {
      if (mode.name().equalsIgnoreCase(value.trim())) {
        return mode;
      }
    }
    return null;
  }

  /// Returns whether queries resolve aliases in this mode.
  public boolean usesAliases() {
    return this != NAME;
  }
}
