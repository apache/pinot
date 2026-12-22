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
package org.apache.pinot.segment.local.segment.virtualcolumn;

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.indexsegment.IndexSegmentUtils;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.datasource.MapDataSource;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.MapUtils;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Tests the data source a MAP column gets when the schema has it and the segment does not, through
/// [IndexSegmentUtils#createVirtualDataSource], which both immutable and consuming segments use.
public class DefaultNullValueMapVirtualColumnProviderTest {
  private static final int NUM_DOCS = 3;

  /// Default value of the column, with `null` for a column that sets none; the map each row reads; and its JSON.
  @DataProvider(name = "defaults")
  public Object[][] defaults() {
    return new Object[][]{
        {null, Map.of(), "{}"},
        {Map.of("k1", "a,b", "k2", "c"), Map.of("k1", "a,b", "k2", "c"), "{\"k1\":\"a,b\",\"k2\":\"c\"}"}
    };
  }

  @Test(dataProvider = "defaults")
  public void testEveryRowReadsTheDefault(@Nullable Map<String, Object> defaultValue, Map<String, Object> expected,
      String expectedJson) {
    DataSource dataSource = createDataSource(createMapFieldSpec(defaultValue));
    assertTrue(dataSource instanceof MapDataSource, dataSource.getClass().getName());
    assertNull(dataSource.getDictionary());
    assertNull(dataSource.getInvertedIndex());
    DataSourceMetadata metadata = dataSource.getDataSourceMetadata();
    assertEquals(metadata.getDataType(), DataType.MAP);
    assertEquals(metadata.getNumDocs(), NUM_DOCS);
    assertEquals(metadata.getNumValues(), NUM_DOCS);
    assertEquals(metadata.getCardinality(), expected.size());
    assertNull(metadata.getMinValue());
    assertNull(metadata.getMaxValue());
    assertFalse(metadata.isSorted());

    ForwardIndexReader<?> forwardIndex = dataSource.getForwardIndex();
    assertFalse(forwardIndex.isDictionaryEncoded());
    assertTrue(forwardIndex.isSingleValue());
    assertEquals(forwardIndex.getStoredType(), DataType.MAP);
    for (int docId = 0; docId < NUM_DOCS; docId++) {
      assertEquals(forwardIndex.getMap(docId, null), expected);
      // Selecting the column reads the serialized frame, as from a stored raw MAP forward index
      assertEquals(MapUtils.deserializeMap(forwardIndex.getBytes(docId, null)), expected);
      assertEquals(forwardIndex.getMapAsJsonString(docId, null), expectedJson);
    }

    for (Map.Entry<String, Object> entry : expected.entrySet()) {
      assertKeyReads(dataSource, entry.getKey(), (String) entry.getValue());
    }
    // A key absent from every row reads as an absent key of a stored MAP column does: the value's default
    assertKeyReads(dataSource, "absent", "null");
  }

  /// Every segment of a table reads the default from the same schema object, so a caller that changes the map it read
  /// must reach neither the next row nor the schema.
  @Test
  public void testChangingTheReadMapDoesNotChangeTheDefault() {
    ComplexFieldSpec fieldSpec = createMapFieldSpec(Map.of("k", "v"));
    ForwardIndexReader<?> forwardIndex = createDataSource(fieldSpec).getForwardIndex();
    Map<String, Object> map = forwardIndex.getMap(0, null);
    assertThrows(UnsupportedOperationException.class, () -> map.put("k", "changed"));
    assertEquals(forwardIndex.getMap(1, null), Map.of("k", "v"));
    assertEquals(fieldSpec.getDefaultNullValue(), Map.of("k", "v"));
    assertEquals(createDataSource(fieldSpec).getForwardIndex().getMap(0, null), Map.of("k", "v"));
  }

  /// A query builds the data source of a missing column for every segment, and for every reference to the column. The
  /// reader of a default is built once and shared, while a schema with another default map, even an equal one, gets
  /// its own.
  @Test
  public void testReaderIsBuiltOncePerDefault() {
    ComplexFieldSpec fieldSpec = createMapFieldSpec(Map.of("k", "v"));
    ForwardIndexReader<?> forwardIndex = createDataSource(fieldSpec).getForwardIndex();
    assertSame(createDataSource(fieldSpec).getForwardIndex(), forwardIndex);
    assertSame(IndexSegmentUtils.createVirtualDataSource(new VirtualColumnContext(fieldSpec, 2 * NUM_DOCS))
        .getForwardIndex(), forwardIndex);
    assertNotSame(createDataSource(createMapFieldSpec(Map.of("k", "v"))).getForwardIndex(), forwardIndex);
  }

  private static void assertKeyReads(DataSource dataSource, String key, String expected) {
    DataSource keyDataSource = ((MapDataSource) dataSource).getDataSource(key);
    assertEquals(keyDataSource.getDataSourceMetadata().getDataType(), DataType.STRING);
    for (int docId = 0; docId < NUM_DOCS; docId++) {
      assertEquals(keyDataSource.getForwardIndex().getString(docId, null), expected, key);
    }
  }

  private static DataSource createDataSource(ComplexFieldSpec fieldSpec) {
    return IndexSegmentUtils.createVirtualDataSource(new VirtualColumnContext(fieldSpec, NUM_DOCS));
  }

  /// The default is set from JSON, as a schema read from ZooKeeper sets it: the column then holds a map that can be
  /// modified.
  private static ComplexFieldSpec createMapFieldSpec(@Nullable Map<String, Object> defaultValue) {
    ComplexFieldSpec fieldSpec = new ComplexFieldSpec("attrs", DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD,
            new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, DataType.STRING, true)));
    if (defaultValue != null) {
      fieldSpec.setDefaultNullValue(MapUtils.toString(defaultValue));
    }
    return fieldSpec;
  }
}
