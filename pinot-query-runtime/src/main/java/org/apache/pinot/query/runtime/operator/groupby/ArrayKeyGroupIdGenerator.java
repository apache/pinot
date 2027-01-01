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
package org.apache.pinot.query.runtime.operator.groupby;

import com.google.common.collect.Iterators;
import java.util.Arrays;
import java.util.Iterator;


/// Groups keys containing arrays by content across serialization. Confined to a single aggregation executor.
final class ArrayKeyGroupIdGenerator extends OneObjectKeyGroupIdGenerator {
  private final int _numKeyColumns;
  private ArrayKey _currentKey;

  ArrayKeyGroupIdGenerator(int numKeyColumns, int numGroupsLimit, int initialCapacity) {
    super(numGroupsLimit, initialCapacity);
    _numKeyColumns = numKeyColumns;
    _currentKey = new ArrayKey(new Object[numKeyColumns]);
  }

  @Override
  public int getGroupId(Object key) {
    if (_numKeyColumns == 1) {
      _currentKey.values[0] = key;
    } else {
      System.arraycopy(key, 0, _currentKey.values, 0, _numKeyColumns);
    }
    int size = getNumGroups();
    int groupId = super.getGroupId(_currentKey);
    if (groupId == size) {
      // The map now owns this key. Reuse the lookup buffer until the next insertion.
      _currentKey = new ArrayKey(new Object[_numKeyColumns]);
    }
    return groupId;
  }

  @Override
  public Iterator<GroupKey> getGroupKeyIterator(int numColumns) {
    return Iterators.transform(super.getGroupKeyIterator(numColumns), group -> {
      ArrayKey key = (ArrayKey) group._row[0];
      System.arraycopy(key.values, 0, group._row, 0, _numKeyColumns);
      return group;
    });
  }

  private record ArrayKey(Object[] values) {
    @Override
    public boolean equals(Object other) {
      return other instanceof ArrayKey key && Arrays.deepEquals(values, key.values);
    }

    @Override
    public int hashCode() {
      return Arrays.deepHashCode(values);
    }
  }
}
