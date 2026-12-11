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
import java.util.Map;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.MapUtils;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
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
}
