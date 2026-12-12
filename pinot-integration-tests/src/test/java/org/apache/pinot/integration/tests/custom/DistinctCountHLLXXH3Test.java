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
package org.apache.pinot.integration.tests.custom;

import com.clearspring.analytics.stream.cardinality.HyperLogLog;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Verify both engines merge overlapping raw and dictionary values in the same XXH3 hash domain.
@Test(suiteName = "CustomClusterIntegrationTest")
public class DistinctCountHLLXXH3Test extends CustomDataQueryClusterIntegrationTest {
  private static final List<String> COLUMNS = List.of("txt", "payload", "nativeSketch");
  private static final int LOG2M = 8;
  private static final int SEGMENT_ROWS = 128;

  @Override
  public String getTableName() {
    return "DistinctCountHLLXXH3Test";
  }

  @Override
  protected long getCountStarResult() {
    return 2 * SEGMENT_ROWS + 1;
  }

  @Override
  public List<File> createAvroFiles() {
    return List.of();
  }

  @Override
  public Schema createSchema()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(getTableName()).setEnableColumnBasedNullHandling(true)
        .addSingleValueDimension("bucketId", DataType.INT).addSingleValueDimension("txt", DataType.STRING, 1024, null)
        .addSingleValueDimension("payload", DataType.BYTES).addSingleValueDimension("nativeSketch", DataType.BYTES)
        .build();
    schema.getFieldSpecFor("nativeSketch").setMaxLength(new HyperLogLog(LOG2M).getBytes().length);
    return schema;
  }

  private TableConfig tableConfig(boolean raw) {
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName(getTableName())
        .setNoDictionaryColumns(raw ? COLUMNS : List.of()).build();
    // Preserve the two different forward-index encodings when the server loads the segments.
    config.getIndexingConfig().setSkipSegmentPreprocess(true);
    return config;
  }

  @Override
  protected void setUpTable()
      throws Exception {
    Schema schema = createSchema();
    addSchema(schema);
    addTableConfig(tableConfig(false));
    byte[] sketch = nativeSketch().getBytes();
    for (boolean raw : List.of(false, true)) {
      List<GenericRow> rows = new ArrayList<>();
      int start = raw ? SEGMENT_ROWS / 2 : 0;
      for (int id = start; id < start + SEGMENT_ROWS; id++) {
        GenericRow row = new GenericRow();
        row.putValue("bucketId", id % 2);
        row.putValue("txt", text(id));
        row.putValue("payload", payload(id));
        row.putValue("nativeSketch", sketch);
        rows.add(row);
      }
      if (raw) {
        GenericRow allNull = new GenericRow();
        allNull.putValue("bucketId", 2);
        rows.add(allNull);
      }
      String name = raw ? "raw" : "dictionary";
      SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig(raw), schema);
      config.setOutDir(_segmentDir.getAbsolutePath());
      config.setSegmentName(name);
      new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows)).build();
      File dir = new File(_segmentDir, name);
      try (SegmentMetadataImpl metadata = new SegmentMetadataImpl(dir)) {
        for (String column : COLUMNS) {
          ColumnMetadata cm = metadata.getColumnMetadataFor(column);
          assertEquals(cm.getForwardIndexEncoding(), raw ? EncodingType.RAW : EncodingType.DICTIONARY);
          assertEquals(cm.hasDictionary(), !raw);
        }
      }
      TarCompressionUtils.createCompressedTarFile(dir, new File(_tarDir, name + ".tar.gz"));
    }
    uploadSegments(getTableName(), _tarDir);
  }

  private static String text(int id) {
    return id == 0 ? "" : "雪".repeat(200) + id;
  }

  private static byte[] payload(int id) {
    return id == 0 ? new byte[0] : new byte[]{0, (byte) 0xff, (byte) id};
  }

  private static HyperLogLog nativeSketch() {
    HyperLogLog sketch = new HyperLogLog(LOG2M);
    for (int i = 0; i < 64; i++) {
      sketch.offer(i);
    }
    return sketch;
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testRejectsNumericInput(boolean mse)
      throws Exception {
    setUseMultiStageQueryEngine(mse);
    JsonNode response = postQuery("SELECT DISTINCTCOUNTHLLXXH3_128(bucketId) FROM " + getTableName());
    assertFalse(response.path("exceptions").isEmpty(), response.toString());
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testPartialDictionaryScan(boolean mse)
      throws Exception {
    setUseMultiStageQueryEngine(mse);
    String sql = "SELECT DISTINCTCOUNTHLLXXH3_128(payload, 8), SUM(bucketId) FROM " + getTableName();
    JsonNode result = postQueryWithOptions(sql, "enableNullHandling=true");
    assertTrue(result.path("exceptions").isEmpty(), result.toString());
    assertFalse(result.path("partialResult").asBoolean(), result.toString());
    HyperLogLog expected = new HyperLogLog(LOG2M);
    for (int id = 0; id < SEGMENT_ROWS + SEGMENT_ROWS / 2; id++) {
      expected.offerHashed(ByteBuffer.wrap(HashUtils.hashXXH128(payload(id))).getLong(Long.BYTES));
    }
    JsonNode row = result.at("/resultTable/rows/0");
    assertEquals(row.get(0).asLong(), expected.cardinality());
    assertEquals(row.get(1).asLong(), SEGMENT_ROWS + 2L);
    if (!mse) {
      // SUM reads every row. Only the raw segment also projects payload, including its extra NULL row.
      assertEquals(result.path("numEntriesScannedPostFilter").asLong(), getCountStarResult() + SEGMENT_ROWS + 1);
    }
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testMixedEncoding(boolean mse)
      throws Exception {
    setUseMultiStageQueryEngine(mse);
    for (boolean grouped : List.of(false, true)) {
      String sql = "SELECT " + (grouped ? "bucketId, " : "")
          + "DISTINCTCOUNTHLLXXH3_128(txt, 8), DISTINCTCOUNTHLLXXH3_128(payload, 8), "
          + "DISTINCTCOUNTHLLXXH3_128(nativeSketch), DISTINCTCOUNTHLL(nativeSketch, 8) FROM " + getTableName()
          + (grouped ? " WHERE bucketId <> 1 GROUP BY bucketId ORDER BY bucketId" : "");
      JsonNode explain = postQueryWithOptions("EXPLAIN PLAN FOR " + sql,
          "enableNullHandling=true;explainAskingServers=true;explainPlanVerbose=true");
      assertTrue(explain.path("exceptions").isEmpty(), explain.toString());
      JsonNode planRows = explain.at("/resultTable/rows");
      String plan = (mse ? planRows.get(0).get(1).asText() : planRows.toString()).toLowerCase(Locale.ROOT)
          .replace("_", "");
      assertTrue(plan.contains("distinctcounthllxxh3128("), plan);
      assertTrue(plan.contains("distinctcounthll("), plan);
      JsonNode result = postQueryWithOptions(sql, "enableNullHandling=true");
      assertTrue(result.path("exceptions").isEmpty(), result.toString());
      assertFalse(result.path("partialResult").asBoolean(), result.toString());
      JsonNode rows = result.at("/resultTable/rows");
      assertEquals(rows.size(), grouped ? 2 : 1, result.toString());
      HyperLogLog strings = new HyperLogLog(LOG2M);
      HyperLogLog bytes = new HyperLogLog(LOG2M);
      for (int id = 0; id < SEGMENT_ROWS + SEGMENT_ROWS / 2; id += grouped ? 2 : 1) {
        strings.offerHashed(ByteBuffer.wrap(HashUtils.hashXXH128(text(id).getBytes(StandardCharsets.UTF_8)))
            .getLong(Long.BYTES));
        bytes.offerHashed(ByteBuffer.wrap(HashUtils.hashXXH128(payload(id))).getLong(Long.BYTES));
      }
      int offset = grouped ? 1 : 0;
      JsonNode row = rows.get(0);
      assertEquals(row.get(offset).asLong(), strings.cardinality());
      assertEquals(row.get(offset + 1).asLong(), bytes.cardinality());
      // The explicit function counts one opaque value, while native HLL merges the serialized sketch.
      assertEquals(row.get(offset + 2).asLong(), 1L);
      assertEquals(row.get(offset + 3).asLong(), nativeSketch().cardinality());
      if (grouped) {
        assertEquals(row.get(0).asInt(), 0);
        assertEquals(rows.get(1).toString(), "[2,0,0,0,0]");
      }
    }
  }
}
