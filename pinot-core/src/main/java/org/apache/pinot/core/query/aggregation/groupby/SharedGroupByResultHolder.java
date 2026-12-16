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
package org.apache.pinot.core.query.aggregation.groupby;

import org.apache.pinot.core.query.aggregation.function.AggregationFunction;


/// Read-only view of another function's group-by results, for an aggregation function that builds exactly the same
/// intermediate result (see [AggregationFunction#canShareIntermediateResult]). Each read returns an independent copy,
/// so the two result columns can be merged separately downstream.
///
/// The group-by executor never aggregates into this holder. Like the holder it wraps, it is confined to one segment
/// execution and is not thread-safe.
@SuppressWarnings({"rawtypes", "unchecked"})
public class SharedGroupByResultHolder implements GroupByResultHolder {
  private final GroupByResultHolder _source;
  private final AggregationFunction _function;

  public SharedGroupByResultHolder(GroupByResultHolder source, AggregationFunction function) {
    _source = source;
    _function = function;
  }

  @Override
  public void setValueForKey(int groupKey, double value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void setValueForKey(int groupKey, int value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void setValueForKey(int groupKey, long value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public void setValueForKey(int groupKey, Object value) {
    throw new UnsupportedOperationException();
  }

  @Override
  public double getDoubleResult(int groupKey) {
    return _source.getDoubleResult(groupKey);
  }

  @Override
  public int getIntResult(int groupKey) {
    return _source.getIntResult(groupKey);
  }

  @Override
  public long getLongResult(int groupKey) {
    return _source.getLongResult(groupKey);
  }

  @Override
  public <T> T getResult(int groupKey) {
    Object result = _source.getResult(groupKey);
    return result != null ? (T) _function.copySharedIntermediateResult(result) : null;
  }

  @Override
  public void ensureCapacity(int capacity) {
    // The source holder grows with the groups it stores
  }
}
