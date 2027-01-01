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

import com.fasterxml.jackson.core.type.TypeReference;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.MapUtils;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class ConstantMapForwardIndexReaderTest {

  /// Every read of every document returns the constant map, in each form a stored raw MAP forward index serves it:
  /// the map, its serialized frame (what selecting the column reads), its JSON, and a single key's value.
  @Test
  public void testReadsTheMapInEveryForm()
      throws Exception {
    Map<String, Object> value = Map.of("b", "2", "a", "1");
    ConstantMapForwardIndexReader reader = new ConstantMapForwardIndexReader(value);
    assertFalse(reader.isDictionaryEncoded());
    assertTrue(reader.isSingleValue());
    assertEquals(reader.getStoredType(), DataType.MAP);

    byte[] expectedFrame = MapUtils.serializeMap(value);
    // The JSON is built once, not per document.
    assertSame(reader.getMapAsJsonString(1, null), reader.getMapAsJsonString(0, null));
    for (int docId : new int[]{0, 1, 1000}) {
      assertEquals(reader.getMap(docId, null), value);
      assertEquals(reader.getBytes(docId, null), expectedFrame);
      assertEquals(MapUtils.deserializeMap(reader.getBytes(docId, null)), value);
      assertEquals(JsonUtils.stringToObject(reader.getMapAsJsonString(docId, null),
          new TypeReference<Map<String, Object>>() {
          }), value);
      assertEquals(reader.getMapEntryValue(docId, null, "a"), "1");
      assertEquals(reader.getMapEntryValueAsString(docId, null, "b"), "2");
      assertNull(reader.getMapEntryValue(docId, null, "absent"));
    }
  }

  /// The reader hands the same map to every document, and to every segment and query that shares it, and is given the
  /// schema's own default value. A caller must not be able to change what the next document reads, through the map, a
  /// map or list nested in it, or the frame, and neither side may see a change made on the other.
  @Test
  public void testMapIsAnUnmodifiableCopy() {
    Map<String, Object> value = new HashMap<>(Map.of("a", "1", "nested", new HashMap<>(Map.of("b", List.of(2)))));
    Map<String, Object> expected = Map.of("a", "1", "nested", Map.of("b", List.of(2)));
    ConstantMapForwardIndexReader reader = new ConstantMapForwardIndexReader(value);

    Map<String, Object> map = reader.getMap(0, null);
    assertThrows(UnsupportedOperationException.class, () -> map.put("c", "3"));
    assertThrows(UnsupportedOperationException.class, () -> map.remove("a"));
    assertThrows(UnsupportedOperationException.class, map::clear);
    //noinspection unchecked
    Map<String, Object> nested = (Map<String, Object>) map.get("nested");
    assertThrows(UnsupportedOperationException.class, () -> nested.put("c", "3"));
    //noinspection unchecked
    assertThrows(UnsupportedOperationException.class, () -> ((List<Object>) nested.get("b")).add(3));
    byte[] frame = reader.getBytes(0, null);
    byte[] original = frame.clone();
    Arrays.fill(frame, (byte) 0);
    assertEquals(reader.getBytes(1, null), original);
    assertEquals(reader.getMap(1, null), expected);
    assertEquals(value, expected);

    //noinspection unchecked
    ((Map<String, Object>) value.get("nested")).put("b", "changed");
    value.put("a", "changed");
    assertEquals(reader.getMap(1, null), expected);
    assertEquals(MapUtils.deserializeMap(reader.getBytes(1, null)), expected);
  }
}
