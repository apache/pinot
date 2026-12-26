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
package org.apache.pinot.segment.local.segment.index.readers.constant;

import com.google.common.collect.Maps;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.MapUtils;


/// Raw forward index reader for a single-value MAP column whose every document holds the same map, such as the
/// default value of a MAP column that a segment does not hold yet.
///
/// Like a stored raw MAP forward index, it serves the map as is, as its serialized frame
/// ([MapUtils#serializeMap(Map)]), which is what selecting the column reads, and as JSON. Each form is built once.
///
/// Thread-safe and immutable, so that one reader can serve every segment that lacks the column. It returns the same map
/// and JSON for every document, and a copy of the frame, as a stored raw reader does. The map shares nothing with the
/// given one, which for a default column is the schema's own default value, and neither it nor a map or list nested in
/// it can be modified.
public final class ConstantMapForwardIndexReader implements ForwardIndexReader<ForwardIndexReaderContext> {
  private final Map<String, Object> _value;
  private final byte[] _serializedValue;
  private final String _jsonValue;

  public ConstantMapForwardIndexReader(Map<String, Object> value) {
    _serializedValue = MapUtils.serializeMap(value);
    //noinspection unchecked
    _value = (Map<String, Object>) unmodifiable(MapUtils.deserializeMap(_serializedValue));
    _jsonValue = MapUtils.frameToJsonString(_serializedValue);
  }

  /// Returns the value with every map and list in it, at any depth, made unmodifiable.
  private static Object unmodifiable(Object value) {
    if (value instanceof Map) {
      Map<?, ?> map = (Map<?, ?>) value;
      Map<Object, Object> copy = Maps.newLinkedHashMapWithExpectedSize(map.size());
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        copy.put(entry.getKey(), unmodifiable(entry.getValue()));
      }
      return Collections.unmodifiableMap(copy);
    }
    if (value instanceof List) {
      List<?> list = (List<?>) value;
      List<Object> copy = new ArrayList<>(list.size());
      for (Object element : list) {
        copy.add(unmodifiable(element));
      }
      return Collections.unmodifiableList(copy);
    }
    return value;
  }

  @Override
  public boolean isDictionaryEncoded() {
    return false;
  }

  @Override
  public boolean isSingleValue() {
    return true;
  }

  @Override
  public DataType getStoredType() {
    return DataType.MAP;
  }

  @Override
  public Map<String, Object> getMap(int docId, ForwardIndexReaderContext context) {
    return _value;
  }

  @Override
  public byte[] getBytes(int docId, ForwardIndexReaderContext context) {
    return _serializedValue.clone();
  }

  @Override
  public String getMapAsJsonString(int docId, ForwardIndexReaderContext context) {
    return _jsonValue;
  }

  @Override
  public void close() {
  }
}
