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
package org.apache.pinot.integration.tests;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.helix.model.HelixConfigScope;
import org.apache.helix.model.builder.HelixConfigScopeBuilder;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Runs sequentially on a dedicated two-server cluster because it changes a live cluster-wide broker setting.
/// Both engines must merge fingerprints from raw and dictionary-encoded segments of the same column.
public class Xxh128DistinctCountIntegrationTest extends BaseClusterIntegrationTest {
  private static final String TABLE = "MixedFingerprintEncoding";
  private static final List<String> MIXED = List.of("mixedString", "mixedBytes");
  private static final List<String> RAW_WITH_DICTIONARY = List.of("rawAuxString", "rawAuxBytes");
  private static final String OPTIONS = "enableNullHandling=true";
  private static final String ENABLED = OPTIONS + ";useXXH3_128ForDistinctCount=true";
  private static final String DISABLED = OPTIONS + ";useXXH3_128ForDistinctCount=false";
  private static final int SEGMENTS = 4;
  private static final int ROWS_PER_SEGMENT = 24;

  @Override
  protected String getTableName() {
    return TABLE;
  }

  @Override
  protected long getCountStarResult() {
    return SEGMENTS * ROWS_PER_SEGMENT;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);
    startZk();
    startController();
    startBroker();
    startServers(2);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE).setEnableColumnBasedNullHandling(true)
        .addSingleValueDimension("bucketId", DataType.INT).addSingleValueDimension("includeRow", DataType.INT)
        .addSingleValueDimension("mixedString", DataType.STRING, 1024, null)
        .addSingleValueDimension("mixedBytes", DataType.BYTES)
        .addSingleValueDimension("rawAuxString", DataType.STRING, 1024, null)
        .addSingleValueDimension("rawAuxBytes", DataType.BYTES)
        .addSingleValueDimension("dictString", DataType.STRING).addSingleValueDimension("dictBytes", DataType.BYTES)
        .build();
    schema.getFieldSpecFor("mixedBytes").setMaxLength(1024);
    schema.getFieldSpecFor("rawAuxBytes").setMaxLength(1024);
    schema.getFieldSpecFor("dictString").setNotNull(true);
    schema.getFieldSpecFor("dictBytes").setNotNull(true);
    addSchema(schema);
    addTableConfig(tableConfig(false));
    for (int segment = 0; segment < SEGMENTS; segment++) {
      boolean raw = segment % 2 == 0;
      String name = "mixed_" + segment;
      SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig(raw), schema);
      config.setOutDir(_segmentDir.getAbsolutePath());
      config.setSegmentName(name);
      new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows(segment))).build();
      File dir = new File(_segmentDir, name);
      try (SegmentMetadataImpl metadata = new SegmentMetadataImpl(dir)) {
        for (String column : MIXED) {
          ColumnMetadata cm = metadata.getColumnMetadataFor(column);
          assertEquals(cm.getForwardIndexEncoding(), raw ? EncodingType.RAW : EncodingType.DICTIONARY);
          assertEquals(cm.hasDictionary(), !raw);
        }
        for (String column : RAW_WITH_DICTIONARY) {
          ColumnMetadata cm = metadata.getColumnMetadataFor(column);
          assertEquals(cm.getForwardIndexEncoding(), EncodingType.RAW);
          assertTrue(cm.hasDictionary());
        }
      }
      TarCompressionUtils.createCompressedTarFile(dir, new File(_tarDir, name + ".tar.gz"));
    }
    uploadSegments(TABLE, _tarDir);
    waitForAllDocsLoaded(120_000L);
  }

  private static TableConfig tableConfig(boolean raw) {
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("dictionary", JsonUtils.newObjectNode());
    List<FieldConfig> fields = RAW_WITH_DICTIONARY.stream()
        .map(c -> new FieldConfig(c, EncodingType.RAW, null, null, null, null, indexes, null, null)).toList();
    TableConfig config = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE).setNumReplicas(1)
        .setFieldConfigList(fields).setNoDictionaryColumns(raw ? MIXED : List.of()).build();
    // Keep the different forward encodings when the servers load the segments.
    config.getIndexingConfig().setSkipSegmentPreprocess(true);
    return config;
  }

  private static List<GenericRow> rows(int segment) {
    List<GenericRow> rows = new ArrayList<>(ROWS_PER_SEGMENT);
    for (int i = 0; i < ROWS_PER_SEGMENT; i++) {
      // Each group repeats twice. Group 0 is all NULL. Groups 1 and 2 contain NULL, empty, a shared long value
      // and a long value unique to the segment and group. The grouped query filters out the shared long value.
      int group = (i / 4) % 3;
      int value = i % 4;
      GenericRow row = new GenericRow();
      row.putValue("bucketId", group);
      row.putValue("includeRow", value == 2 ? 0 : 1);
      row.putValue("dictString", "value" + group);
      row.putValue("dictBytes", new byte[]{(byte) group});
      if (group != 0 && value != 0) {
        int id = value == 3 ? 3 + segment + (group - 1) * SEGMENTS : value;
        String text = value == 1 ? "" : "x".repeat(700) + id;
        byte[] bytes = value == 1 ? new byte[0] : new byte[702];
        if (bytes.length != 0) {
          Arrays.fill(bytes, 1, 701, (byte) 0xff);
          bytes[701] = (byte) id;
        }
        row.putValue("mixedString", text);
        row.putValue("mixedBytes", bytes);
        row.putValue("rawAuxString", text);
        row.putValue("rawAuxBytes", bytes);
      }
      rows.add(row);
    }
    return rows;
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testClusterDefaultAndQueryOverride(boolean multiStage)
      throws Exception {
    setUseMultiStageQueryEngine(multiStage);
    String sql = "SELECT COUNT(DISTINCT mixedString) FROM " + TABLE;
    assertFalse(plan(sql, OPTIONS).contains("xxh3128("));
    HelixConfigScope scope = new HelixConfigScopeBuilder(HelixConfigScope.ConfigScopeProperty.CLUSTER)
        .forCluster(getHelixClusterName()).build();
    try {
      _helixManager.getConfigAccessor().set(scope, Map.of(Broker.USE_XXH3_128_FOR_DISTINCT_COUNT, "true"));
      waitForFlag(sql, true);
      assertEquals(query(sql, OPTIONS).toString(), "[[10]]");
      assertFalse(plan(sql, DISABLED).contains("xxh3128("));
      assertEquals(query(sql, DISABLED).toString(), "[[10]]");
    } finally {
      _helixManager.getConfigAccessor().remove(scope, Broker.USE_XXH3_128_FOR_DISTINCT_COUNT);
      waitForFlag(sql, false);
    }
  }

  private void waitForFlag(String sql, boolean enabled) {
    TestUtils.waitForCondition(() -> plan(sql, OPTIONS).contains("xxh3128(") == enabled, 100L, 60_000L,
        "Broker did not pick up the fingerprint setting " + enabled, null);
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testMixedEncodings(boolean multiStage)
      throws Exception {
    setUseMultiStageQueryEngine(multiStage);
    for (String column : List.of("mixedString", "mixedBytes", "rawAuxString", "rawAuxBytes")) {
      for (boolean grouped : List.of(false, true)) {
        String sql = "SELECT " + (grouped ? "bucketId, " : "") + "COUNT(DISTINCT " + column + ") AS dc FROM " + TABLE
            + (grouped ? " WHERE includeRow = 1 GROUP BY bucketId ORDER BY bucketId" : "");
        String expected = grouped ? "[[0,0],[1,5],[2,5]]" : "[[10]]";
        assertEquals(query(sql, OPTIONS).toString(), expected, sql);
        assertEquals(query(sql, ENABLED).toString(), expected, sql);
        String plan = plan(sql, ENABLED);
        assertTrue(plan.contains("distinctcount(xxh3128("), plan);
        assertEquals(plan.contains("distinctcountxxh128dictionary("), MIXED.contains(column), plan);
      }
    }
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testFilteredAndUnfilteredAggregates(boolean multiStage)
      throws Exception {
    setUseMultiStageQueryEngine(multiStage);
    String sql = "SELECT bucketId, COUNT(DISTINCT mixedString) FILTER (WHERE includeRow = 1), COUNT(*), "
        + "COUNT(DISTINCT mixedBytes) FROM " + TABLE + " GROUP BY bucketId ORDER BY bucketId";
    assertEquals(query(sql, ENABLED).toString(), "[[0,0,32,0],[1,5,32,6],[2,5,32,6]]");
  }

  @Test(dataProvider = "useBothQueryEngines")
  public void testDictionaryOnlyNoScan(boolean multiStage)
      throws Exception {
    setUseMultiStageQueryEngine(multiStage);
    String sql = "SELECT COUNT(DISTINCT dictString), COUNT(DISTINCT dictBytes) FROM " + TABLE;
    String plan = plan(sql, ENABLED);
    assertTrue(plan.contains("aggregatenoscan"), plan);
    assertEquals(query(sql, ENABLED).toString(), "[[3,3]]");
  }

  private String plan(String sql, String options)
      throws Exception {
    JsonNode rows = query("EXPLAIN PLAN FOR " + sql, options + ";explainAskingServers=true;explainPlanVerbose=true");
    return (useMultiStageQueryEngine() ? rows.get(0).get(1).asText() : rows.toString())
        .toLowerCase(Locale.ROOT).replace("_", "");
  }

  private JsonNode query(String sql, String options)
      throws Exception {
    JsonNode response = postQueryWithOptions(sql, options);
    assertTrue(response.path("exceptions").isEmpty(), response.toString());
    assertFalse(response.path("partialResult").asBoolean(), response.toString());
    return response.at("/resultTable/rows");
  }

  @AfterClass(alwaysRun = true)
  public void tearDown()
      throws Exception {
    stopServer();
    stopBroker();
    if (_controllerStarter != null) {
      stopController();
    }
    stopZk();
    FileUtils.deleteDirectory(_tempDir);
  }
}
