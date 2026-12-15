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
package org.apache.pinot.query.runtime.operator.join;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;


public abstract class LookupTable {
  // TODO: Make it configurable
  protected static final int INITIAL_CAPACITY = 10000;
  /// Value stored by [#addKeyIfAbsent] for a key without its rows.
  protected static final Object[] KEY_ONLY_ROW = new Object[0];

  protected boolean _keysUnique = true;

  /// Adds a row to the lookup table.
  public abstract void addRow(@Nullable Object key, Object[] row);

  /// Adds the key with an empty row unless it is already present, for joins that only check whether a key exists.
  /// Keys stay unique, so the table keeps one entry per distinct key however often the key repeats. [#lookup] then
  /// returns the empty row for the key, so a table filled this way must not be used to join rows.
  public void addKeyIfAbsent(@Nullable Object key) {
    if (!containsKey(key)) {
      addRow(key, KEY_ONLY_ROW);
    }
  }

  @SuppressWarnings("unchecked")
  protected Object computeNewValue(Object[] row, @Nullable Object currentValue) {
    if (currentValue == null) {
      return row;
    } else {
      _keysUnique = false;
      if (currentValue instanceof List) {
        ((List<Object[]>) currentValue).add(row);
        return currentValue;
      } else {
        List<Object[]> rows = new ArrayList<>();
        rows.add((Object[]) currentValue);
        rows.add(row);
        return rows;
      }
    }
  }

  /// Finishes adding rows to the lookup table. This method should be called after all rows are added to the lookup
  /// table, and before looking up rows.
  public abstract void finish();

  protected static void convertValueToList(Map.Entry<?, Object> entry) {
    Object value = entry.getValue();
    if (value instanceof Object[]) {
      entry.setValue(List.of(value));
    }
  }

  protected static Object convertValueToList(Object value) {
    if (value instanceof Object[]) {
      return List.of(value);
    }
    return value;
  }

  /// Returns `true` when all the keys added to the lookup table are unique.
  /// When all keys are unique, the value of the lookup table is a single row (`Object[]`). When keys are not
  /// unique, the value of the lookup table is a list of rows (`List<Object[]>`).
  public boolean isKeysUnique() {
    return _keysUnique;
  }

  /// Returns `true` if the lookup table contains the given key.
  public abstract boolean containsKey(@Nullable Object key);

  /// Returns the row/rows for the given key. When [#isKeysUnique] returns `true`, this method returns a
  /// single row (`Object[]`). When [#isKeysUnique] returns `false`, this method returns a list of
  /// rows (`List<Object[]>`). Returns `null` if the key does not exist in the lookup table.
  @Nullable
  public abstract Object lookup(@Nullable Object key);

  /// Returns all the entries in the lookup table. When [#isKeysUnique] returns `true`, the value of the
  /// entries is a single row (`Object[]`). When [#isKeysUnique] returns `false`, the value of the
  /// entries is a list of rows (`List<Object[]>`).
  @SuppressWarnings("rawtypes")
  public abstract Set<Map.Entry<Object, Object>> entrySet();

  /// Returns the number of entries in the lookup table.
  public abstract int size();
}
