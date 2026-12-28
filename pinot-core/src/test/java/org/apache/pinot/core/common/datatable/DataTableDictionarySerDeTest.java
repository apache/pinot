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

package org.apache.pinot.core.common.datatable;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.datatable.DataTable.MetadataKey;
import org.apache.pinot.common.datatable.DataTableFactory;
import org.apache.pinot.common.datatable.DataTableImplV4;
import org.apache.pinot.common.datatable.DataTableSizeLimitException;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.segment.spi.memory.DataBuffer;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Exercises complete V4 messages with shared scalar/MV dictionaries across transport buffer types.
public class DataTableDictionarySerDeTest {
  @DataProvider
  public Object[][] bufferKinds() {
    return new Object[][]{
        {false, false, false}, {false, false, true}, {false, true, false}, {false, true, true},
        {true, false, false}, {true, false, true}, {true, true, false}, {true, true, true}
    };
  }

  @Test(dataProvider = "bufferKinds")
  public void testCompleteMessage(boolean direct, boolean readOnly, boolean sliced)
      throws IOException {
    String[] values = {"", "first", "東京", "😀", "long-" + "x".repeat(2049), "tiny"};
    DataSchema schema = new DataSchema(new String[]{"id", "value", "values"},
        new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.STRING, ColumnDataType.STRING_ARRAY});
    DataTableBuilder builder = new DataTableBuilderV4(schema);
    for (int row = 0; row < values.length; row++) {
      builder.startRow();
      builder.setColumn(0, row);
      if (row == 0) {
        builder.setNull(1);
      } else {
        builder.setColumn(1, values[row]);
      }
      builder.setColumn(2, new String[]{values[(row + 1) % values.length], values[row]});
      builder.finishRow();
    }
    DataTable original = builder.build();
    original.getMetadata().put(MetadataKey.NUM_DOCS_SCANNED.getName(), Integer.toString(values.length));
    original.addException(QueryErrorCode.QUERY_EXECUTION, "test-消息");
    byte[] wire = original.toBytes();
    int prefix = sliced ? 13 : 0;
    ByteBuffer storage = direct
        ? ByteBuffer.allocateDirect(prefix + wire.length)
        : ByteBuffer.allocate(prefix + wire.length);
    storage.position(prefix);
    storage.put(wire).flip();
    storage.position(prefix);
    ByteBuffer input = sliced ? storage.slice() : storage;
    if (readOnly) {
      input = input.asReadOnlyBuffer();
    }

    DataTable decoded = DataTableFactory.getDataTable(input);
    assertEquals(input.position(), wire.length);
    assertEquals(decoded.getVersion(), DataTableFactory.VERSION_4);
    assertEquals(decoded.getDataSchema(), schema);
    assertEquals(decoded.getNumberOfRows(), values.length);
    assertEquals(decoded.getMetadata().get(MetadataKey.NUM_DOCS_SCANNED.getName()), Integer.toString(values.length));
    assertEquals(decoded.getExceptions(), original.getExceptions());
    assertTrue(decoded.getNullRowIds(1).contains(0));
    for (int row = 0; row < values.length; row++) {
      assertEquals(decoded.getInt(row, 0), row);
      assertEquals(decoded.getString(row, 1), row == 0 ? ColumnDataType.STRING.getNullPlaceholder() : values[row]);
      assertEquals(decoded.getStringArray(row, 2), new String[]{values[(row + 1) % values.length], values[row]});
    }
  }

  @Test
  public void testFullWireBudgetAndUtf8()
      throws IOException {
    String[] values = {"", "abc", "é", "東京", "😀", "a\uD800b", "\uDC00", "長".repeat(1024)};
    DataSchema schema = new DataSchema(new String[]{"値"}, new ColumnDataType[]{ColumnDataType.STRING_ARRAY});
    DataSchema observedSchema = spy(schema);
    DataTableBuilder builder = new DataTableBuilderV4(observedSchema);
    builder.startRow();
    builder.setColumn(0, values);
    builder.finishRow();
    DataTable table = builder.build();
    table.addException(QueryErrorCode.QUERY_EXECUTION, "test-消息");
    table.getMetadata().put(MetadataKey.SORTED.getName(), "true");
    table.getMetadata().put(MetadataKey.NUM_SEGMENTS_QUERIED.getName(), "10");
    table.getMetadata().put(MetadataKey.REQUEST_ID.getName(), "12345");
    table.getMetadata().put(MetadataKey.TRACE_INFO.getName(), "📍");

    // Only the dictionary makes this response too large. Fail before encoding even the schema.
    DataTableSizeLimitException rejected =
        expectThrows(DataTableSizeLimitException.class, () -> table.toDataBuffer(512));
    verify(observedSchema, never()).toBytes();
    assertTrue(rejected.getMessage().contains("stage=stringDictionary"));
    long size = rejected.getSizeBytes();
    assertEquals(table.toDataBuffer(size).size(), size);
    assertEquals(table.toBytes().length, size);
    assertEquals(expectThrows(DataTableSizeLimitException.class, () -> table.toDataBuffer(size - 1)).getSizeBytes(),
        size);

    DataBuffer response = table.toDataBuffer(size);
    byte[] bytes = new byte[(int) size];
    response.copyTo(0, bytes);
    DataTable decoded = DataTableFactory.getDataTable(bytes);
    assertEquals(decoded.getDataSchema(), schema);
    assertEquals(decoded.getExceptions(), table.getExceptions());
    assertEquals(decoded.getMetadata(), table.getMetadata());
    String[] actual = decoded.getStringArray(0, 0);
    assertEquals(actual.length, values.length);
    for (int i = 0; i < values.length; i++) {
      assertEquals(actual[i], new String(values[i].getBytes(UTF_8), UTF_8));
    }
  }

  @Test
  public void testNonDictionarySectionsAndIntOffsetLimit()
      throws IOException {
    DataTable table = new DataTableImplV4();
    table.getMetadata().put(MetadataKey.TRACE_INFO.getName(), "x".repeat(1024));
    long size = table.toDataBuffer().size();
    assertEquals(table.toDataBuffer(size).size(), size);
    DataTableSizeLimitException rejected =
        expectThrows(DataTableSizeLimitException.class, () -> table.toDataBuffer(size - 1));
    assertTrue(rejected.getMessage().contains("stage=dataTable"));
    assertEquals(rejected.getSizeBytes(), size);

    DataBuffer pages = mock(DataBuffer.class);
    when(pages.size()).thenReturn((long) Integer.MAX_VALUE);
    DataTable oversized = new DataTableImplV4(0, null, new String[]{"a"}, null, pages);
    assertTrue(expectThrows(DataTableSizeLimitException.class, () -> oversized.toDataBuffer(Long.MAX_VALUE))
        .getSizeBytes() > Integer.MAX_VALUE);
  }

  @Test
  public void testUnknownMetadataKey()
      throws IOException {
    DataTable table = DataTableBuilderFactory.getEmptyDataTable();
    String requestId = MetadataKey.REQUEST_ID.getName();
    table.getMetadata().put(requestId, "101");
    byte[] expected = table.toBytes();
    table.getMetadata().put("unrecognized.field", "discard");
    byte[] actual = table.toBytes();
    DataTable decoded = DataTableFactory.getDataTable(actual);
    assertEquals(decoded.getMetadata().get(requestId), "101");
    assertFalse(decoded.getMetadata().containsKey("unrecognized.field"));
    assertEquals(actual.length, expected.length);
    assertEquals(table.toDataBuffer(expected.length).size(), expected.length);
    expectThrows(DataTableSizeLimitException.class, () -> table.toDataBuffer(expected.length - 1));
    assertEquals(table.getMetadata().get("unrecognized.field"), "discard");

    table.getMetadata().remove(requestId);
    assertFalse(DataTableFactory.getDataTable(table.toBytes()).getMetadata().containsKey("unrecognized.field"));
  }
}
