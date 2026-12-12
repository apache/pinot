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
package org.apache.pinot.segment.local.segment.store;

import java.io.File;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import javax.annotation.Nullable;


/// Finds per-column files (index sidecars, build markers) named `<column><suffix>` in a segment directory.
///
/// Reload checks ask this for every column of every segment, and nearly always no column has such a file. So the
/// directory is listed once and its few entries are matched against the suffixes, instead of building a path for
/// every column and suffix and probing it. Finding `<column><suffix>` in the listing is equivalent to that path
/// existing, so the answer is the same. Stateless and thread-safe.
public final class SidecarFileUtils {
  private SidecarFileUtils() {
  }

  /// Returns which of `columns` have an entry named `<column><suffix>` directly inside `dir`, for any of `suffixes`.
  /// Files and directories both count. Returns an empty set when `dir` is null or cannot be listed.
  public static Set<String> getColumnsWithEntrySuffix(@Nullable File dir, Collection<String> columns,
      String... suffixes) {
    if (dir == null) {
      return new HashSet<>();
    }
    String[] names = dir.list();
    Set<String> result = new HashSet<>();
    if (names == null) {
      return result;
    }
    for (String name : names) {
      for (String suffix : suffixes) {
        // A name can end with more than one suffix when one suffix ends with another, so check each candidate
        if (name.length() > suffix.length() && name.endsWith(suffix)) {
          String column = name.substring(0, name.length() - suffix.length());
          if (columns.contains(column)) {
            result.add(column);
          }
        }
      }
    }
    return result;
  }
}
