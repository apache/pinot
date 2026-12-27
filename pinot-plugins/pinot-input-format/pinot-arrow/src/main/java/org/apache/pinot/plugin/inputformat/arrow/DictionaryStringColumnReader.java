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
package org.apache.pinot.plugin.inputformat.arrow;

import javax.annotation.Nullable;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;


/// Batch-scoped view of an Int32-keyed UTF-8 column. The file owns the dictionary and its string cache;
/// the reader exposes logical values, never Arrow dictionary keys. Not thread-safe.
final class DictionaryStringColumnReader extends ArrowColumnReader {
  private final IntVector _keys;
  private final VarCharVector _values;
  private final String[] _strings;

  DictionaryStringColumnReader(String column, IntVector keys, VarCharVector values, String[] strings) {
    // The superclass derives the logical type from values, but docIds index keys. Read values via keyForRow().
    super(column, values, false, keys.getValueCount());
    _keys = keys;
    _values = values;
    _strings = strings;
  }

  @Override
  public boolean isNull(int docId) {
    int key = keyForRow(docId);
    return key < 0 || _values.isNull(key);
  }

  @Override
  @Nullable
  public String getValue(int docId) {
    return getString(docId);
  }

  @Override
  @Nullable
  public String getString(int docId) {
    int key = keyForRow(docId);
    if (key < 0) {
      return null;
    }
    String value = _strings[key];
    if (value == null) {
      value = readUtf8(_values, key);
      _strings[key] = value;
    }
    return value;
  }

  private int keyForRow(int docId) {
    checkBounds(docId);
    if (_keys.isNull(docId)) {
      return -1;
    }
    int key = _keys.get(docId);
    if (key < 0 || key >= _strings.length) {
      throw new IllegalArgumentException("Invalid Arrow dictionary key " + key + " for column " + getColumnName()
          + " with " + _strings.length + " entries");
    }
    return key;
  }
}
