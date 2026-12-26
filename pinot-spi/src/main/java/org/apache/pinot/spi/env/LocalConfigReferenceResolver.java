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
package org.apache.pinot.spi.env;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;


/// Resolves whole-value references to keys in the supplied config map. External interpolation namespaces (such as
/// `sys:` and `env:`) deliberately remain opaque so dynamic config callbacks do not materialize secrets.
public final class LocalConfigReferenceResolver {
  private LocalConfigReferenceResolver() {
  }

  public static String resolve(String value, Map<String, String> configs) {
    Set<String> visited = new HashSet<>();
    while (true) {
      String key = getLocalReferenceKey(value);
      if (key == null || !configs.containsKey(key) || !visited.add(key)) {
        break;
      }
      value = configs.get(key);
    }
    return value;
  }

  /// Returns the referenced config key for a whole-value local reference, or null for other values and external
  /// lookups.
  public static String getLocalReferenceKey(String value) {
    if (value == null || !value.startsWith("${") || !value.endsWith("}")) {
      return null;
    }
    String key = value.substring(2, value.length() - 1);
    return key.isEmpty() || key.contains(":") ? null : key;
  }
}
