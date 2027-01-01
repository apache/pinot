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
package org.apache.pinot.segment.local.segment.index;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.google.common.collect.Lists;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.realtime.impl.json.MutableJsonIndexImpl;
import org.apache.pinot.segment.local.recordtransformer.DataTypeTransformer;
import org.apache.pinot.segment.local.segment.creator.impl.inv.json.OffHeapJsonIndexCreator;
import org.apache.pinot.segment.local.segment.creator.impl.inv.json.OnHeapJsonIndexCreator;
import org.apache.pinot.segment.local.segment.index.json.JsonIndexType;
import org.apache.pinot.segment.local.segment.index.readers.json.ImmutableJsonIndexReader;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.creator.JsonIndexCreator;
import org.apache.pinot.segment.spi.index.reader.JsonIndexReader;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.JsonIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;


/// Unit test for [JsonIndexCreator] and [JsonIndexReader].
public class JsonIndexTest implements PinotBuffersAfterMethodCheckRule {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "JsonIndexTest");
  private static final String ON_HEAP_COLUMN_NAME = "onHeap";
  private static final String OFF_HEAP_COLUMN_NAME = "offHeap";
  public static final String TEST_RECORD = "{"
      + "\"name\": \"adam\","
      + "\"age\": 20,"
      + "\"addresses\": ["
      + "  {"
      + "    \"country\": \"us\","
      + "    \"street\": \"main st\","
      + "    \"number\": 1"
      + "  },"
      + "  {"
      + "    \"country\": \"ca\","
      + "    \"street\": \"second st\","
      + "    \"number\": 2"
      + "  }"
      + "],"
      + "\"skills\": ["
      + "  \"english\","
      + "  \"programming\""
      + "]"
      + "}";
  private ServerMetrics _serverMetrics;

  @BeforeMethod
  public void setUp()
      throws IOException {
    FileUtils.forceMkdir(INDEX_DIR);
    _serverMetrics = mock(ServerMetrics.class);
    ServerMetrics.deregister();
    ServerMetrics.register(_serverMetrics);
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  /// The realtime parse-once path must build an identical index: indexing each document via `addParsed(Map, String)`
  /// (the cache path) must yield the same matching docIds as `add(String)` (the re-parse path) for every filter.
  @Test
  public void testMutableJsonIndexParsedMatchesString()
      throws Exception {
    String[] docs = {
        "{\"name\":\"adam\",\"age\":20,\"addresses\":[{\"country\":\"us\"},{\"country\":\"ca\"}]}",
        "{\"name\":\"bob\",\"age\":30,\"tags\":[\"x\",\"y\"],\"active\":true}",
        "{\"name\":\"carol\",\"nested\":{\"a\":1,\"b\":\"z\"}}"
    };
    JsonIndexConfig config = new JsonIndexConfig();
    try (MutableJsonIndexImpl fromString = new MutableJsonIndexImpl(config, "table__0__0", "col");
        MutableJsonIndexImpl fromParsed = new MutableJsonIndexImpl(config, "table__0__0", "col")) {
      for (String doc : docs) {
        fromString.add(doc);
        fromParsed.addParsed(JsonUtils.stringToObject(doc, Map.class), doc);
      }
      for (String filter : new String[]{
          "name='adam'", "name='bob'", "name='carol'", "age='20'", "age='30'", "active='true'", "name='nobody'"}) {
        assertEquals(fromParsed.getMatchingDocIds(filter, docs.length),
            fromString.getMatchingDocIds(filter, docs.length), "filter: " + filter);
      }
    }
  }

  @Test
  public void testMutableJsonIndexCachedMapMatchesForwardValue()
      throws Exception {
    Map<String, Object> collision = new LinkedHashMap<>();
    collision.put("a.b", 2);
    collision.put("a", Map.of("b", 1));
    List<Map<String, Object>> docs = List.of(Map.of("a", new BigDecimal("2.0")),
        Map.of("a", new BigDecimal("123456789012345678900")), collision, Map.of("nested", collision));
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("col", DataType.JSON).build();
    TableConfig withIndex = new TableConfigBuilder(TableType.REALTIME).setTableName("table")
        .setJsonIndexColumns(List.of("col")).build();
    TableConfig noIndex = new TableConfigBuilder(TableType.REALTIME).setTableName("table").build();
    DataTypeTransformer cachedTransformer = new DataTypeTransformer(withIndex, schema);
    DataTypeTransformer referenceTransformer = new DataTypeTransformer(noIndex, schema);
    JsonIndexConfig config = new JsonIndexConfig();
    String[] forwardValues = new String[docs.size()];
    try (MutableJsonIndexImpl fromParsed = new MutableJsonIndexImpl(config, "table__0__0", "col")) {
      for (int i = 0; i < docs.size(); i++) {
        GenericRow reference = new GenericRow();
        reference.putValue("col", docs.get(i));
        referenceTransformer.transform(reference);
        forwardValues[i] = (String) reference.getValue("col");
        GenericRow cached = new GenericRow();
        cached.putValue("col", docs.get(i));
        cachedTransformer.transform(cached);
        assertEquals(cached.getValue("col"), forwardValues[i]);
        assertNotNull(cached.getParsedJsonValue("col"));
        fromParsed.addParsed(cached.getParsedJsonValue("col"), forwardValues[i]);
      }
      createIndex(true, config, forwardValues);
      File indexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
      try (PinotDataBuffer buffer = PinotDataBuffer.mapReadOnlyBigEndianFile(indexFile);
          JsonIndexReader fromString = new ImmutableJsonIndexReader(buffer, docs.size())) {
        Map<String, int[]> expected = Map.of("a='2.0'", ids(0), "a='2'", empty(),
            "a='123456789012345678900'", ids(1), "\"a.b\"='2'", ids(2), "\"a.b\"='1'", empty(),
            "\"nested.a.b\"='2'", ids(3), "\"nested.a.b\"='1'", empty());
        for (Map.Entry<String, int[]> entry : expected.entrySet()) {
          assertDocIds(fromString, entry.getKey(), docs.size(), entry.getValue());
          assertEquals(fromParsed.getMatchingDocIds(entry.getKey(), docs.size()),
              fromString.getMatchingDocIds(entry.getKey(), docs.size()), "filter: " + entry.getKey());
        }
      }
    }
  }

  /// A document whose forward value the string path cannot parse (here a name, an integer, or a decimal longer than
  /// Jackson's limits) must not be indexed from its cached parsed value: with `skipInvalidJson`, the immutable index
  /// built from the forward value after sealing skips the whole document, so the consuming index must skip it as well.
  @Test
  public void testMutableJsonIndexCachedValueRespectsParserConstraints()
      throws Exception {
    StreamReadConstraints constraints = StreamReadConstraints.defaults();
    String longName = "k".repeat(constraints.getMaxNameLength() + 1);
    String longInteger = "9".repeat(constraints.getMaxNumberLength() + 1);
    List<Object> docs = List.of(Map.of("ok", "v", longName, "v"), Map.of("ok", "v", "n", new BigInteger(longInteger)),
        JsonNodeFactory.instance.objectNode().put("ok", "v").put(longName, "v"),
        Map.of("ok", "v", "d", new BigDecimal("1." + longInteger.substring(1))), Map.of("ok", "v"));
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("col", DataType.JSON).build();
    TableConfig withIndex = new TableConfigBuilder(TableType.REALTIME).setTableName("table")
        .setJsonIndexColumns(List.of("col")).build();
    TableConfig noIndex = new TableConfigBuilder(TableType.REALTIME).setTableName("table").build();
    DataTypeTransformer cachedTransformer = new DataTypeTransformer(withIndex, schema);
    DataTypeTransformer referenceTransformer = new DataTypeTransformer(noIndex, schema);
    JsonIndexConfig config = new JsonIndexConfig();
    config.setSkipInvalidJson(true);
    String[] forwardValues = new String[docs.size()];
    try (MutableJsonIndexImpl consuming = new MutableJsonIndexImpl(config, "table__0__0", "col")) {
      for (int i = 0; i < docs.size(); i++) {
        GenericRow reference = new GenericRow();
        reference.putValue("col", docs.get(i));
        referenceTransformer.transform(reference);
        forwardValues[i] = (String) reference.getValue("col");
        GenericRow cached = new GenericRow();
        cached.putValue("col", docs.get(i));
        cachedTransformer.transform(cached);
        assertEquals(cached.getValue("col"), forwardValues[i]);
        // Like MutableSegmentImpl, index the cached value along with the forward value.
        Object parsedValue = cached.getParsedJsonValue("col");
        assertNotNull(parsedValue, "doc: " + i);
        consuming.addParsed(parsedValue, forwardValues[i]);
      }
      createIndex(true, config, forwardValues);
      File indexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
      try (PinotDataBuffer buffer = PinotDataBuffer.mapReadOnlyBigEndianFile(indexFile);
          JsonIndexReader sealed = new ImmutableJsonIndexReader(buffer, docs.size())) {
        assertDocIds(sealed, "ok='v'", docs.size(), ids(4));
        for (String filter : new String[]{"ok='v'", "n='" + longInteger + "'"}) {
          assertEquals(consuming.getMatchingDocIds(filter, docs.size()), sealed.getMatchingDocIds(filter, docs.size()),
              "filter: " + filter);
        }
        Map<String, RoaringBitmap> skipped = getMatchingDocsMap(sealed, "$", docs.size());
        assertEquals(skipped, Map.of(JsonUtils.SKIPPED_VALUE_REPLACEMENT, RoaringBitmap.bitmapOf(0, 1, 2, 3)));
        assertEquals(consuming.getMatchingFlattenedDocsMap("$", null, docs.size()), skipped);
      }
    }
  }

  /// The JSON-text fast path: a column fed as JSON text is parsed once into a JsonNode (with BigDecimal, as
  /// PinotDataType does) and that node is fed to the index via `addParsed`. It must yield the same matching docIds
  /// as re-parsing the serialized string. The docs include a fractional number to exercise the DecimalNode fallback.
  @Test
  public void testMutableJsonIndexParsedNodeMatchesString()
      throws Exception {
    String[] docs = {
        "{\"name\":\"adam\",\"age\":20,\"score\":98.6,\"addresses\":[{\"country\":\"us\"},{\"country\":\"ca\"}]}",
        "{\"name\":\"bob\",\"age\":30,\"tags\":[\"x\",\"y\"],\"active\":true}",
        "{\"name\":\"carol\",\"nested\":{\"a\":1,\"b\":\"z\"}}"
    };
    JsonIndexConfig config = new JsonIndexConfig();
    try (MutableJsonIndexImpl fromString = new MutableJsonIndexImpl(config, "table__0__0", "col");
        MutableJsonIndexImpl fromParsed = new MutableJsonIndexImpl(config, "table__0__0", "col")) {
      for (String doc : docs) {
        // The forward index stores the canonical string (node.toString()); the index re-parses it on the string path.
        String canonical = JsonUtils.stringToJsonNodeWithBigDecimal(doc).toString();
        fromString.add(canonical);
        fromParsed.addParsed(JsonUtils.stringToJsonNodeWithBigDecimal(doc), canonical);
      }
      for (String filter : new String[]{
          "name='adam'", "name='bob'", "name='carol'", "age='20'", "score='98.6'", "active='true'", "name='nobody'"}) {
        assertEquals(fromParsed.getMatchingDocIds(filter, docs.length),
            fromString.getMatchingDocIds(filter, docs.length), "filter: " + filter);
      }
    }
  }

  @Test
  public void testAddRecordWithUnpairedSurrogateDoesNotShiftDocIds()
      throws IOException {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    try (MutableJsonIndexImpl mutableJsonIndex =
        new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      mutableJsonIndex.add("{\"name\":\"first\"}");
      mutableJsonIndex.add("{\"name\":\"" + '\uD800' + "\"}");
      mutableJsonIndex.add("{\"name\":\"third\"}");

      assertDocIds(mutableJsonIndex, "name='first'", 3, ids(0));
      assertDocIds(mutableJsonIndex, "name='" + '\uD800' + "'", 3, ids(1));
      assertDocIds(mutableJsonIndex, "name='third'", 3, ids(2));
    }
  }

  @Test
  public void testMutableJsonIndexLeavesOutDocsPastNumDocs()
      throws IOException {
    try (MutableJsonIndexImpl mutableJsonIndex = new MutableJsonIndexImpl(getIndexConfig(), "table__0__1", "col")) {
      // Each doc with skills has several flattened docs, so the flattened doc ids differ from the doc ids
      mutableJsonIndex.add("{\"name\":\"adam\",\"skills\":[\"english\",\"programming\"]}");
      mutableJsonIndex.add("{\"age\":20}");
      mutableJsonIndex.add("{\"name\":\"adam\",\"skills\":[\"english\",\"programming\"]}");

      assertDocIds(mutableJsonIndex, "name='adam'", 3, ids(0, 2));
      assertDocIds(mutableJsonIndex, "name='adam'", 2, ids(0));
      assertDocIds(mutableJsonIndex, "age IS NULL", 3, ids(0, 2));
      assertDocIds(mutableJsonIndex, "age IS NULL", 2, ids(0));

      Map<String, RoaringBitmap> nameToDocIds = mutableJsonIndex.getMatchingFlattenedDocsMap("$.name", null, 3);
      mutableJsonIndex.convertFlattenedDocIdsToDocIds(nameToDocIds);
      assertEquals(nameToDocIds, Map.of("adam", RoaringBitmap.bitmapOf(0, 2)));
      nameToDocIds = mutableJsonIndex.getMatchingFlattenedDocsMap("$.name", null, 2);
      mutableJsonIndex.convertFlattenedDocIdsToDocIds(nameToDocIds);
      assertEquals(nameToDocIds, Map.of("adam", RoaringBitmap.bitmapOf(0)));
      // A value that only docs past the count hold is left out
      assertEquals(mutableJsonIndex.getMatchingDistinctValues("$.age", null, 2), Set.of("20"));
      assertEquals(mutableJsonIndex.getMatchingDistinctValues("$.age", null, 1), Set.of());
    }
  }

  @Test
  public void testSmallIndex()
      throws Exception {
    // @formatter: off
    // CHECKSTYLE:OFF
    String[] records = new String[]{
        "{"
            + "\"name\":\"adam\","
            + "\"age\":20,"
            + "\"score\":1.25,"
            + "\"addresses\":["
            + "   {\"street\":\"street-00\",\"country\":\"us\"},"
            + "   {\"street\":\"street-01\",\"country\":\"us\"},"
            + "   {\"street\":\"street-02\",\"country\":\"ca\"}],"
            + "\"skills\":[\"english\",\"programming\"]"
            + "}",
        "{"
            + "\"name\":\"bob\","
            + "\"age\":25,"
            + "\"score\":1.94,"
            + "\"addresses\":["
            + "   {\"street\":\"street-10\",\"country\":\"ca\"},"
            + "   {\"street\":\"street-11\",\"country\":\"us\"},"
            + "   {\"street\":\"street-12\",\"country\":\"in\"}],"
            + "\"skills\":[]"
            + "}",
        "{"
            + "\"name\":\"charles\","
            + "\"age\":30,"
            + "\"score\":0.90,"
            + "\"addresses\":["
            + "   {\"street\":\"street-20\",\"country\":\"jp\"},"
            + "   {\"street\":\"street-21\",\"country\":\"kr\"},"
            + "   {\"street\":\"street-22\",\"country\":\"cn\"}],"
            + "\"skills\":[\"japanese\",\"korean\",\"chinese\"]"
            + "}",
        "{"
            + "\"name\":\"david\","
            + "\"age\":35,"
            + "\"score\":0.9999,"
            + "\"addresses\":["
            + "   {\"street\":\"street-30\",\"country\":\"ca\",\"types\":[\"home\",\"office\"]},"
            + "   {\"street\":\"street-31\",\"country\":\"ca\"},"
            + "   {\"street\":\"street-32\",\"country\":\"ca\"}"
            + "],"
            + "\"skills\":null"
            + "}"
    };
    //CHECKSTYLE:ON
    // @formatter: on
    JsonIndexConfig jsonIndexConfig = getIndexConfig();

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableJsonIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableJsonIndex.add(record);
      }
      int numDocs = records.length;
      JsonIndexReader[] indexReaders = new JsonIndexReader[]{onHeapReader, offHeapReader, mutableJsonIndex};
      for (JsonIndexReader reader : indexReaders) {

        assertDocIds(reader, "name='bob'", numDocs, ids(1));

        assertDocIds(reader, "\"addresses[*].street\" = 'street-21'", numDocs, ids(2));

        assertDocIds(reader, "REGEXP_LIKE(\"addresses[*].street\", 'street-2.*')", numDocs, ids(2));

        assertDocIds(reader, "\"age\" > 25", numDocs, ids(2, 3));

        assertDocIds(reader, "\"age\" >= 25", numDocs, ids(1, 2, 3));

        assertDocIds(reader, "\"age\" < 25", numDocs, ids(0));

        assertDocIds(reader, "\"age\" <= 25", numDocs, ids(0, 1));

        assertDocIds(reader, "\"name\" > 'adam'", numDocs, ids(1, 2, 3));

        assertDocIds(reader, "\"name\" > 'a'", numDocs, ids(0, 1, 2, 3));

        assertDocIds(reader, "\"score\" > 1", numDocs, ids(0, 1));

        assertDocIds(reader, "\"score\" > 1.0", numDocs, ids(0, 1));

        assertDocIds(reader, "\"score\" > 0.99", numDocs, ids(0, 1, 3));

        assertDocIds(reader, "REGEXP_LIKE(\"score\", '[0-1]\\.[6-9].*')", numDocs, ids(1, 2, 3));

        assertDocIds(reader, "\"addresses[*].street\" NOT IN ('street-10', 'street-22')", numDocs,
            ids(0, 1, 2, 3));

        assertDocIds(reader, "\"addresses[*].country\" != 'ca'", numDocs, ids(0, 1, 2));

        assertDocIds(reader, "\"skills[*]\" NOT IN ('english', 'japanese')", numDocs, ids(0, 2));

        assertDocIds(reader, "\"addresses[0].country\" IN ('ca', 'us')", numDocs, ids(0, 1, 3));

        assertDocIds(reader, "\"addresses[0].country\" NOT IN ('ca', 'us')", numDocs, ids(2));

        assertDocIds(reader, "\"addresses[*].types[1]\" = 'office'", numDocs, ids(3));

        assertDocIds(reader, "\"addresses[0].types[0]\" = 'home'", numDocs, ids(3));

        assertDocIds(reader, "\"addresses[1].types[*]\" = 'home'", numDocs, empty());

        assertDocIds(reader, "\"addresses[*].types[*]\" IS NULL", numDocs, ids(0, 1, 2));

        assertDocIds(reader, "\"addresses[*].types[*]\" IS NOT NULL", numDocs, ids(3));

        assertDocIds(reader, "\"addresses[1].types[*]\" IS NOT NULL", numDocs, empty());

        assertDocIds(reader, "abc IS NULL", numDocs, ids(0, 1, 2, 3));

        assertDocIds(reader, "\"skills[*]\" IS NOT NULL", numDocs, ids(0, 2));

        assertDocIds(reader, "\"addresses[*].country\" = 'ca' AND \"skills[*]\" IS NOT NULL", numDocs, ids(0));

        assertDocIds(reader, "\"addresses[*].country\" = 'us' OR \"skills[*]\" IS NOT NULL", numDocs,
            ids(0, 1, 2));

        // Nested exclusive predicates

        assertDocIds(reader, "\"addresses[0].street\" = 'street-00' AND \"addresses[0].country\" != 'ca'", numDocs,
            ids(0));

        assertDocIds(reader, "\"age\" = '20' AND \"addresses[*].country\" NOT IN ('us')", numDocs, ids(0));

        assertDocIds(reader, "\"age\" = '20' AND \"addresses[*].country\" NOT IN ('us', 'ca')", numDocs, empty());

        assertDocIds(reader, "\"addresses[*].street\" = 'street-21' AND \"addresses[*].country\" != 'kr'", numDocs,
            empty());

        assertDocIds(reader, "\"addresses[*].street\" = 'street-21' AND \"addresses[*].country\" != 'us'", numDocs,
            ids(2));

        assertDocIds(reader,
            "\"addresses[*].street\" = 'street-30' AND \"addresses[*].country\" NOT IN ('us', 'kr')", numDocs, ids(3));

        assertDocIds(reader,
            "REGEXP_LIKE(\"addresses[*].street\", 'street-0.*') AND \"addresses[*].country\" NOT IN ('us', 'ca')",
            numDocs, empty());

        assertDocIds(reader,
            "REGEXP_LIKE(\"addresses[*].street\", 'street-3.*') AND \"addresses[*].country\" != 'us'", numDocs, ids(3));

        // A single matching flattened doc ID will result in the overall doc being matched
        assertDocIds(reader, "\"addresses[*].street\" = 'street-21' AND \"skills[*]\" != 'japanese'", numDocs,
            ids(2));
      }
    }
  }

  private int[] empty() {
    return new int[0];
  }

  private int[] ids(int... ids) {
    return ids;
  }

  private void assertDocIds(JsonIndexReader indexReader, String filter, int numDocs, int[] expected) {
    ImmutableRoaringBitmap matchingDocIds = getMatchingDocIds(indexReader, filter, numDocs);
    try {
      assertEquals(matchingDocIds.toArray(), expected);
    } catch (AssertionError ae) {
      throw new AssertionError(" index: " + indexReader.getClass().getSimpleName() + " " + ae.getMessage(), ae);
    }
  }

  @Test
  public void testLargeIndex()
      throws Exception {
    int numRecords = 123_456;
    String[] records = new String[numRecords];
    for (int i = 0; i < numRecords; i++) {
      records[i] = String.format(
          "{\"name\":\"adam-%d\",\"addresses\":[{\"street\":\"us-%d\",\"country\":\"us\"},{\"street\":\"ca-%d\","
              + "\"country\":\"ca\"}]}", i, i, i);
    }
    JsonIndexConfig jsonIndexConfig = getIndexConfig();

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableJsonIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableJsonIndex.add(record);
      }

      JsonIndexReader[] indexReaders = new JsonIndexReader[]{onHeapReader, offHeapReader, mutableJsonIndex};

      for (JsonIndexReader reader : indexReaders) {
        assertDocIds(reader, "name = 'adam-123'", numRecords, ids(123));

        assertDocIds(reader, "\"addresses[*].street\" = 'us-456'", numRecords, ids(456));
        assertDocIds(reader, "\"addresses[1].street\" = 'us-456'", numRecords, empty());
        assertDocIds(reader, "\"addresses[*].street\" = 'us-456' AND \"addresses[*].country\" = 'ca'", numRecords,
            empty());

        assertDocIds(reader,
            "name = 'adam-100000' AND \"addresses[*].street\" = 'us-100000' AND \"addresses[*].country\" = 'us'",
            numRecords, ids(100000));

        assertDocIds(reader, "name = 'adam-100000' AND \"addresses[*].street\" = 'us-100001'", numRecords, empty());

        ImmutableRoaringBitmap matchingDocIds = getMatchingDocIds(reader, "name != 'adam-100000'", numRecords);
        try {
          assertEquals(matchingDocIds.getCardinality(), 123_455);
        } catch (AssertionError ae) {
          throw new AssertionError(" index: " + reader.getClass().getSimpleName() + " " + ae.getMessage(), ae);
        }
      }
    }
  }

  @Test
  public void testFilteringLongValues()
      throws Exception {
    String[] records = new String[]{
        "{\"key1\":\"value1\",\"key2\":\"longValue2\",\"nestedKey3\":{\"key4\":\"longValue4\"}}",
        "{\"key5\":\"longValue5\",\"key6\":\"value6\",\"nestedKey7\":{\"key8\":\"value8\"}}"
    };
    JsonIndexConfig indexConfig = getIndexConfig();
    indexConfig.setMaxValueLength(6);

    createIndex(true, indexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, indexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(indexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableIndex.add(record);
      }

      JsonIndexReader[] indexReaders = new JsonIndexReader[]{onHeapReader, offHeapReader, mutableIndex};
      for (JsonIndexReader reader : indexReaders) {
        ImmutableRoaringBitmap docIds = getMatchingDocIds(reader, "key1='value1'", records.length);
        assertEquals(docIds.toArray(), ids(0));

        docIds = getMatchingDocIds(reader, "key2='longValue2'", records.length);
        assertTrue(docIds.isEmpty());
        docIds = getMatchingDocIds(reader, "key2='" + JsonUtils.SKIPPED_VALUE_REPLACEMENT + "'", records.length);
        assertEquals(docIds.toArray(), ids(0));

        docIds = getMatchingDocIds(reader, "nestedKey3.key4='longValue4'", records.length);
        assertTrue(docIds.isEmpty());
        docIds =
            getMatchingDocIds(reader, "nestedKey3.key4='" + JsonUtils.SKIPPED_VALUE_REPLACEMENT + "'", records.length);
        assertEquals(docIds.toArray(), ids(0));

        docIds = getMatchingDocIds(reader, "key5='longValue5'", records.length);
        assertTrue(docIds.isEmpty());
        docIds = getMatchingDocIds(reader, "key5='" + JsonUtils.SKIPPED_VALUE_REPLACEMENT + "'", records.length);
        assertEquals(ids(1), docIds.toArray());

        docIds = getMatchingDocIds(reader, "key6='value6'", records.length);
        assertEquals(ids(1), docIds.toArray());

        docIds = getMatchingDocIds(reader, "nestedKey7.key8='value8'", records.length);
        assertEquals(ids(1), docIds.toArray());
      }
    }
  }

  @Test
  public void testQuotedBracketKeyMatchesDottedKey()
      throws Exception {
    // OpenTelemetry attribute keys contain dots ("host.name"); "$['host.name']" must match like "$.host.name"
    String[] records = new String[]{
        "{\"host.name\":\"web-1\",\"http\":{\"status_code\":200},\"tags\":[\"a\",\"b\"]}",
        "{\"host.name\":\"web-2\",\"http\":{\"status_code\":500},\"tags\":[\"c\"]}"
    };
    JsonIndexConfig indexConfig = getIndexConfig();
    createIndex(true, indexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    createIndex(false, indexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(indexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableIndex.add(record);
      }
      for (JsonIndexReader reader : new JsonIndexReader[]{onHeapReader, offHeapReader, mutableIndex}) {
        assertEquals(getMatchingDocIds(reader, "\"$.host.name\"='web-2'").toArray(), ids(1));
        assertEquals(getMatchingDocIds(reader, "\"$['host.name']\"='web-2'").toArray(), ids(1));
        assertEquals(getMatchingDocIds(reader, "\"$['host.name']\"='web-1'").toArray(), ids(0));
        assertEquals(getMatchingDocIds(reader, "\"$['http'].status_code\"=500").toArray(), ids(1));
        assertEquals(getMatchingDocIds(reader, "\"$.http['status_code']\"=200").toArray(), ids(0));
        // Array indexes keep their meaning next to quoted keys
        assertEquals(getMatchingDocIds(reader, "\"$['tags'][1]\"='b'").toArray(), ids(0));
        assertEquals(getMatchingDocIds(reader, "\"$['tags'][*]\"='c'").toArray(), ids(1));
        assertTrue(getMatchingDocIds(reader, "\"$['host.name']\"='web-3'").isEmpty());
      }
    }
  }

  /// Creates a JSON index with the given config and adds the given records
  /// @param createOnHeap Whether to create an on-heap index
  /// @param jsonIndexConfig the JSON index config
  /// @param records the records to be added to the index
  /// @throws IOException on error
  private void createIndex(boolean createOnHeap, JsonIndexConfig jsonIndexConfig, String[] records)
      throws IOException {
    createIndex(createOnHeap, jsonIndexConfig, records, false);
  }

  /// Creates a JSON index with the given config and adds the given records
  /// @param createOnHeap Whether to create an on-heap index
  /// @param jsonIndexConfig the JSON index config
  /// @param records the records to be added to the index
  /// @param continueOnError whether continueOnError should be enabled or disabled
  /// @throws IOException on error
  private void createIndex(boolean createOnHeap, JsonIndexConfig jsonIndexConfig, String[] records, boolean continueOnError)
      throws IOException {
    try (JsonIndexCreator indexCreator = createOnHeap
        ? new OnHeapJsonIndexCreator(INDEX_DIR, ON_HEAP_COLUMN_NAME, "myTable_OFFLINE", continueOnError,
        jsonIndexConfig)
        : new OffHeapJsonIndexCreator(INDEX_DIR, OFF_HEAP_COLUMN_NAME, "myTable_OFFLINE", continueOnError,
            jsonIndexConfig)) {
      for (String record : records) {
        indexCreator.add(record);
      }
      indexCreator.seal();
    }
  }

  private ImmutableRoaringBitmap getMatchingDocIds(JsonIndexReader indexReader, String filter, int numDocs) {
    return indexReader.getMatchingDocIds(filter, numDocs);
  }

  @Test
  public void testGetValueToFlattenedDocIdsMap()
      throws Exception {
    // @formatter: off
    // CHECKSTYLE:OFF
    String[] records = new String[]{
        "{\"arrField\": "
            + "[{\"intKey01\": 1, \"stringKey01\": \"abc\"},"
            + " {\"intKey01\": 1, \"stringKey01\": \"foo\"}, "
            + " {\"intKey01\": 3, \"stringKey01\": \"bar\"},"
            + " {\"intKey01\": 5, \"stringKey01\": \"fuzz\"}]}",
        "{\"arrField\": "
            + "[{\"intKey01\": 7, \"stringKey01\": \"pqrS\"},"
            + " {\"intKey01\": 6, \"stringKey01\": \"foo\"}, "
            + " {\"intKey01\": 8, \"stringKey01\": \"test\"},"
            + " {\"intKey01\": 9, \"stringKey01\": \"testf2\"}]}",
        "{\"arrField\": "
            + "[{\"intKey01\": 1, \"stringKey01\": \"pqr\"},"
            + " {\"intKey01\": 1, \"stringKey01\": \"foo\"}, "
            + " {\"intKey01\": 6, \"stringKey01\": \"test\"},"
            + " {\"intKey01\": 3, \"stringKey01\": \"testf2\"}]}",
    };
    // CHECKSTYLE:ON
    // @formatter: on

    String[][] testKeys = new String[][]{
        // Without filters
        {"$.arrField[*].intKey01", null},
        {"$.arrField[*].stringKey01", null},
        // With regexp filter
        {"$.arrField[*].intKey01", "REGEXP_LIKE(\"arrField..stringKey01\", '.*f.*')"},
        // With range filter
        {"$.arrField[*].stringKey01", "\"arrField..intKey01\" > 2"},
        // With AND filters
        {"$.arrField[*].intKey01", "\"arrField..intKey01\" > 2 AND REGEXP_LIKE(\"arrField..stringKey01\", "
            + "'[a-b][a-b].*')"},
        // Exclusive filters
        {"$.arrField[*].intKey01", "\"arrField[*].stringKey01\" != 'bar'"},
        {"$.arrField[*].stringKey01", "\"arrField[*].intKey01\" != '3'"},
    };

    String colName = "col";
    try (JsonIndexCreator offHeapCreator = new OffHeapJsonIndexCreator(INDEX_DIR, colName, "myTable_OFFLINE",
        false, getIndexConfig());
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(getIndexConfig(), "table__0__1", "col")) {
      for (String record : records) {
        offHeapCreator.add(record);
        mutableIndex.add(record);
      }
      offHeapCreator.seal();

      File offHeapIndexFile = new File(INDEX_DIR, colName + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
      assertTrue(offHeapIndexFile.exists());

      try (PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
          ImmutableJsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer,
              records.length)) {
        int[] docMask = ids(0, 2, 1);
        int docIdValidLength = 2;
        String[][][] expected = new String[][][]{
            {{"1", "1", "3", "5"}, {"1", "1", "6", "3"}},
            {{"abc", "foo", "bar", "fuzz"}, {"pqr", "foo", "test", "testf2"}},
            {{"1", "5"}, {"1", "3"}},
            {{"bar", "fuzz"}, {"test", "testf2"}},
            {{"3"}, {}},
            {{"1", "1", "5"}, {"1", "1", "6", "3"}},
            {{"abc", "foo", "fuzz"}, {"pqr", "foo", "test"}}
        };
        for (int i = 0; i < testKeys.length; i++) {
          Map<String, RoaringBitmap> context =
              offHeapReader.getMatchingFlattenedDocsMap(testKeys[i][0], testKeys[i][1], records.length);
          String[][] actual = offHeapReader.getValuesMV(docMask, docIdValidLength, context);

          for (int j = 0; j < docIdValidLength; j++) {
            assertArrayEquals(actual[j], expected[i][j]);
          }

          context = mutableIndex.getMatchingFlattenedDocsMap(testKeys[i][0], testKeys[i][1], records.length);
          actual = mutableIndex.getValuesMV(docMask, docIdValidLength, context);
          assertEquals(actual, expected[i]);
        }
      }
    }
  }

  private static void assertArrayEquals(String[] actual, String[] expected) {
    if (Arrays.equals(actual, expected)) {
      return;
    }

    throw new AssertionError("Expected: " + Arrays.toString(expected) + " but was " + Arrays.toString(actual));
  }

  private static JsonIndexConfig getIndexConfig() {
    JsonIndexConfig indexConfig = new JsonIndexConfig();
    return indexConfig;
  }

  @Test
  public void testGetValuesForKeyAndDocs()
      throws Exception {
    // @formatter: off
    // CHECKSTYLE:OFF
    String[] records = new String[]{
        "{\"field1\":\"value1\",\"field2\":\"value2\",\"field3\":\"value3\"}",
        "{\"field1\":\"value2\", \"field2\":[\"value1\",\"value2\"]}",
        "{\"field1\":\"value1\",\"field2\":\"value4\"}",
    };
    // CHECKSTYLE:ON
    // @formatter: on

    String colName = "col";
    try (JsonIndexCreator offHeapCreator = new OffHeapJsonIndexCreator(INDEX_DIR, colName, "myTable_OFFLINE",
        false, getIndexConfig());
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(getIndexConfig(), "table__0__1", "col")) {
      for (String record : records) {
        offHeapCreator.add(record);
        mutableIndex.add(record);
      }
      offHeapCreator.seal();

      File offHeapIndexFile = new File(INDEX_DIR, colName + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
      assertTrue(offHeapIndexFile.exists());

      try (PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
          ImmutableJsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer,
              records.length)) {

        String[] testKeys = new String[]{"$.field1", "$.field2", "$.field3", "$.field4"};
        // No filtering
        int[] docMask = ids(0, 1, 2);
        String[][] expected = new String[][]{
            {"value1", "value2", "value1"},
            {"value2", null, "value4"},
            {"value3", null, null},
            {null, null, null}
        };

        for (int i = 0; i < testKeys.length; i++) {
          Map<String, RoaringBitmap> context =
              offHeapReader.getMatchingFlattenedDocsMap(testKeys[i], null, records.length);
          String[] values = offHeapReader.getValuesSV(docMask, docMask.length, context, true);
          assertEquals(values, expected[i]);

          offHeapReader.convertFlattenedDocIdsToDocIds(context);
          values = offHeapReader.getValuesSV(docMask, docMask.length, context, false);
          assertEquals(values, expected[i]);

          context = mutableIndex.getMatchingFlattenedDocsMap(testKeys[i], null, records.length);
          values = mutableIndex.getValuesSV(docMask, docMask.length, context, true);
          assertEquals(values, expected[i]);

          mutableIndex.convertFlattenedDocIdsToDocIds(context);
          values = mutableIndex.getValuesSV(docMask, docMask.length, context, false);
          assertEquals(values, expected[i]);
        }

        // Some filtering
        docMask = ids(1, 2);
        expected = new String[][]{{"value2", "value1"}, {null, "value4"}, {null, null}, {null, null}};
        for (int i = 0; i < testKeys.length; i++) {
          Map<String, RoaringBitmap> context =
              offHeapReader.getMatchingFlattenedDocsMap(testKeys[i], null, records.length);
          String[] values = offHeapReader.getValuesSV(docMask, docMask.length, context, true);
          assertEquals(values, expected[i]);

          offHeapReader.convertFlattenedDocIdsToDocIds(context);
          values = offHeapReader.getValuesSV(docMask, docMask.length, context, false);
          assertEquals(values, expected[i]);

          context = mutableIndex.getMatchingFlattenedDocsMap(testKeys[i], null, records.length);
          values = mutableIndex.getValuesSV(docMask, docMask.length, context, true);
          assertEquals(values, expected[i]);

          mutableIndex.convertFlattenedDocIdsToDocIds(context);
          values = mutableIndex.getValuesSV(docMask, docMask.length, context, false);
          assertEquals(values, expected[i]);
        }

        // Immutable index, context is reused for the second method call
        Map<String, RoaringBitmap> context =
            offHeapReader.getMatchingFlattenedDocsMap("$.field1", null, records.length);
        docMask = ids(0);
        String[] values = offHeapReader.getValuesSV(docMask, docMask.length, context, true);
        assertEquals(values, new String[]{"value1"});
        docMask = ids(1, 2);
        values = offHeapReader.getValuesSV(docMask, docMask.length, context, true);
        assertEquals(values, new String[]{"value2", "value1"});

        offHeapReader.convertFlattenedDocIdsToDocIds(context);
        docMask = ids(0);
        values = offHeapReader.getValuesSV(docMask, docMask.length, context, false);
        assertEquals(values, new String[]{"value1"});
        docMask = ids(1, 2);
        values = offHeapReader.getValuesSV(docMask, docMask.length, context, false);
        assertEquals(values, new String[]{"value2", "value1"});

        // Mutable index, context is reused for the second method call
        context = mutableIndex.getMatchingFlattenedDocsMap("$.field1", null, records.length);
        docMask = ids(0);
        values = mutableIndex.getValuesSV(docMask, docMask.length, context, true);
        assertEquals(values, new String[]{"value1"});
        docMask = ids(1, 2);
        values = mutableIndex.getValuesSV(docMask, docMask.length, context, true);
        assertEquals(values, new String[]{"value2", "value1"});

        mutableIndex.convertFlattenedDocIdsToDocIds(context);
        docMask = ids(0);
        values = mutableIndex.getValuesSV(docMask, docMask.length, context, false);
        assertEquals(values, new String[]{"value1"});
        docMask = ids(1, 2);
        values = mutableIndex.getValuesSV(docMask, docMask.length, context, false);
        assertEquals(values, new String[]{"value2", "value1"});
      }
    }
  }

  @Test
  public void testWhenDisableCrossArrayUnnestIsOffThenJsonArraysAreSeparated()
      throws IOException {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setDisableCrossArrayUnnest(true);

    List<Map<String, String>> result = JsonUtils.flatten(TEST_RECORD, jsonIndexConfig);

    assertEquals(result.toString(),
        "["
            + "{.addresses.$index=0, .addresses..country=us, .addresses..number=1, .addresses..street=main st, "
            + ".age=20, .name=adam}, "
            + "{.addresses.$index=1, .addresses..country=ca, .addresses..number=2, .addresses..street=second st, "
            + ".age=20, .name=adam}, "
            + "{.age=20, .name=adam, .skills.=english, .skills.$index=0}, "
            + "{.age=20, .name=adam, .skills.=programming, .skills.$index=1}]");
  }

  @Test
  public void testWhenDisableCrossArrayUnnestIsOnThenJsonArraysAreCombined()
      throws IOException {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setDisableCrossArrayUnnest(false);

    List<Map<String, String>> result = JsonUtils.flatten(TEST_RECORD, jsonIndexConfig);

    assertEquals(result.toString(),
        "["
            + "{.addresses.$index=0, .addresses..country=us, .addresses..number=1, .addresses..street=main st, "
            + ".age=20, .name=adam, "
            + ".skills.=english, .skills.$index=0}, "
            + "{.addresses.$index=0, .addresses..country=us, .addresses..number=1, .addresses..street=main st, "
            + ".age=20, .name=adam, "
            + ".skills.=programming, .skills.$index=1}, "
            + "{.addresses.$index=1, .addresses..country=ca, .addresses..number=2, .addresses..street=second st, "
            + ".age=20, .name=adam, "
            + ".skills.=english, .skills.$index=0}, "
            + "{.addresses.$index=1, .addresses..country=ca, .addresses..number=2, .addresses..street=second st, "
            + ".age=20, .name=adam, "
            + ".skills.=programming, .skills.$index=1}]");
  }

  @Test
  public void testWhenDisableCrossArrayUnnestIsOnThenQueriesOnMultipleArraysReturnEmptyResult()
      throws IOException {
    RoaringBitmap expectedBitmap = RoaringBitmap.bitmapOf();
    boolean disableCrossArrayUnnest = true;

    assertWhenCrossArrayUnnestIs(disableCrossArrayUnnest, expectedBitmap);
  }

  @Test
  public void testWhenDisableCrossArrayUnnestIsOffThenQueriesOnMultipleArraysReturnGoodResult()
      throws IOException {
    RoaringBitmap expectedBitmap = RoaringBitmap.bitmapOf(0);
    boolean disableCrossArrayUnnest = false;

    assertWhenCrossArrayUnnestIs(disableCrossArrayUnnest, expectedBitmap);
  }

  private void assertWhenCrossArrayUnnestIs(boolean disableCrossArrayUnnest, RoaringBitmap expectedBitmap)
      throws IOException {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setDisableCrossArrayUnnest(disableCrossArrayUnnest);

    String[] records = {TEST_RECORD};

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapIndex = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapIndex = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableIndex.add(record);
      }

      String filter = "\"$.addresses[*].country\" = 'us' and \"$.skills[*]\" = 'english'";

      assertEquals(onHeapIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
      assertEquals(offHeapIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
      assertEquals(mutableIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
    }
  }

  @Test
  public void testWhenDisableCrossArrayUnnestIsOnThenJsonFlatteningBreaksWhen100kCombinationLimitIsExceeded()
      throws IOException {
    // flattening record with arrays whose combinations reach 100k returns exception
    StringBuilder record = generateRecordWith100kArrayElementCombinations();

    try {
      JsonIndexConfig jsonIndexConfig = getIndexConfig();
      jsonIndexConfig.setDisableCrossArrayUnnest(false);
      createIndex(true, jsonIndexConfig, new String[]{record.toString()});
      fail("expected exception");
    } catch (IllegalArgumentException e) {
      assertEquals(e.getCause().getMessage(), "Got too many combinations");
    }
  }

  private static StringBuilder generateRecordWith100kArrayElementCombinations() {
    StringBuilder record = new StringBuilder();
    record.append('{');

    //address
    record.append("\n \"addresses\": [");
    for (int i = 0; i < 100; i++) {
      if (i > 0) {
        record.append(',');
      }
      record.append("{ ")
          .append(" \"street\": \"").append("st").append(i).append("\"")
          .append(" }");
    }
    record.append("],");

    //skill
    record.append("\n \"skills\": [");
    for (int i = 0; i < 100; i++) {
      if (i > 0) {
        record.append(',');
      }
      record.append("\"skill").append(i).append("\"");
    }
    record.append("],");

    //hobby
    record.append("\n \"hobbies\": [");
    for (int i = 0; i < 10; i++) {
      if (i > 0) {
        record.append(',');
      }
      record.append("\"hobby").append(i).append("\"");
    }
    record.append(']');
    record.append("\n}");
    return record;
  }

  @Test
  public void testSettingMaxValueLengthCausesLongValuesToBeReplacedWithSKIPPED()
      throws IOException {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setMaxValueLength(10);
    // value is longer than max length
    String[] records = {"{\"key1\":\"value_is_longer_than_10_characters\"}"};

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapIndex = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapIndex = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableIndex.add(record);
      }

      Object expectedMap = Map.of(JsonUtils.SKIPPED_VALUE_REPLACEMENT, RoaringBitmap.bitmapOf(0));

      String key = "$.key1";
      assertEquals(getMatchingDocsMap(onHeapIndex, key, records.length), expectedMap);
      assertEquals(getMatchingDocsMap(offHeapIndex, key, records.length), expectedMap);
      assertEquals(getMatchingDocsMap(mutableIndex, key, records.length), expectedMap);

      // skipped values can be found for the key
      String filter = "\"$.key1\"='" + JsonUtils.SKIPPED_VALUE_REPLACEMENT + "'";

      RoaringBitmap expectedBitmap = RoaringBitmap.bitmapOf(0);
      assertEquals(onHeapIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
      assertEquals(offHeapIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
      assertEquals(mutableIndex.getMatchingDocIds(filter, records.length), expectedBitmap);
    }
  }

  private static Map<String, RoaringBitmap> getMatchingDocsMap(JsonIndexReader reader, String key, int numDocs) {
    return reader.getMatchingFlattenedDocsMap(key, null, numDocs);
  }

  @Test
  public void testSkipInvalidJsonEnableContinueOnErrorFalse() throws Exception {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setSkipInvalidJson(true);
    // the braces don't match and cannot be parsed
    String[] records = {"{\"key1\":\"va\""};

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableJsonIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableJsonIndex.add(record);
      }
      Map<String, RoaringBitmap> onHeapRes = getMatchingDocsMap(onHeapReader, "$", records.length);
      Map<String, RoaringBitmap> offHeapRes = getMatchingDocsMap(offHeapReader, "$", records.length);
      Map<String, RoaringBitmap> mutableRes = mutableJsonIndex.getMatchingFlattenedDocsMap("$", null, records.length);
      Object expectedRes = Map.of(JsonUtils.SKIPPED_VALUE_REPLACEMENT, RoaringBitmap.bitmapOf(0));
      assertEquals(onHeapRes, expectedRes);
      assertEquals(offHeapRes, expectedRes);
      assertEquals(mutableRes, expectedRes);
    }
  }

  @Test
  public void testSkipInvalidJsonEnableContinueOnErrorTrue() throws Exception {
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    jsonIndexConfig.setSkipInvalidJson(true);
    // the braces don't match and cannot be parsed
    String[] records = {"{\"key1\":\"va\""};

    createIndex(true, jsonIndexConfig, records, true);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records, true);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableJsonIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableJsonIndex.add(record);
      }
      Map<String, RoaringBitmap> onHeapRes = getMatchingDocsMap(onHeapReader, "$", records.length);
      Map<String, RoaringBitmap> offHeapRes = getMatchingDocsMap(offHeapReader, "$", records.length);
      Map<String, RoaringBitmap> mutableRes = mutableJsonIndex.getMatchingFlattenedDocsMap("$", null, records.length);
      Object expectedRes = Map.of(JsonUtils.SKIPPED_VALUE_REPLACEMENT, RoaringBitmap.bitmapOf(0));
      assertEquals(onHeapRes, expectedRes);
      assertEquals(offHeapRes, expectedRes);
      assertEquals(mutableRes, expectedRes);
    }
  }

  @Test
  public void testSkipInvalidJsonDisabledContinueOnErrorTrue() throws Exception {
    // by default, skipInvalidJson is disabled
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    // the braces don't match and cannot be parsed
    String[] records = {"{\"key1\":\"va\""};

    createIndex(true, jsonIndexConfig, records, true);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records, true);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        JsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        JsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length)) {
      Map<String, RoaringBitmap> onHeapRes = getMatchingDocsMap(onHeapReader, "$", records.length);
      Map<String, RoaringBitmap> offHeapRes = getMatchingDocsMap(offHeapReader, "$", records.length);
      Object expectedRes = Map.of(JsonUtils.SKIPPED_VALUE_REPLACEMENT, RoaringBitmap.bitmapOf(0));
      assertEquals(onHeapRes, expectedRes);
      assertEquals(offHeapRes, expectedRes);
    }
  }

  @Test(expectedExceptions = JsonProcessingException.class)
  public void testSkipInvalidJsonDisabledContinueOnErrorFalse() throws Exception {
    // by default, skipInvalidJson is disabled
    JsonIndexConfig jsonIndexConfig = getIndexConfig();
    // the braces don't match and cannot be parsed
    String[] records = {"{\"key1\":\"va\""};

    createIndex(true, jsonIndexConfig, records);
  }

  /// The off-heap creator opens the posting list stream in the constructor, but seal() is never reached when add()
  /// fails. close() must still release the stream and clean up the temp directory, and must stay idempotent so that
  /// the normal seal()-then-close() path keeps working.
  @Test
  public void testOffHeapCreatorCloseWithoutSeal()
      throws Exception {
    String columnName = "offHeapUnsealed";
    File tempDir = new File(INDEX_DIR, columnName + ".json.idx.tmp");

    OffHeapJsonIndexCreator creator =
        new OffHeapJsonIndexCreator(INDEX_DIR, columnName, "myTable_OFFLINE", false, getIndexConfig());
    try {
      // the braces don't match and cannot be parsed
      assertThrows(JsonProcessingException.class, () -> creator.add("{\"key1\":\"va\""));
      // Sanity check that the probe below can observe an open stream, so that the assertion after close() cannot pass
      // vacuously
      assertTrue(isPostingListStreamOpen(creator));
    } finally {
      creator.close();
    }
    assertFalse(isPostingListStreamOpen(creator));
    assertFalse(tempDir.exists());

    // Closing twice must not fail
    creator.close();

    // The regular path closes the stream in seal() and again in close()
    OffHeapJsonIndexCreator sealedCreator =
        new OffHeapJsonIndexCreator(INDEX_DIR, columnName, "myTable_OFFLINE", false, getIndexConfig());
    try {
      sealedCreator.add(TEST_RECORD);
      sealedCreator.seal();
    } finally {
      sealedCreator.close();
    }
    assertFalse(isPostingListStreamOpen(sealedCreator));
    assertTrue(new File(INDEX_DIR, columnName + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION).exists());
  }

  /// The base constructor creates the temp directory before the off-heap creator opens the posting list stream. When
  /// opening the stream fails, the caller never gets an instance to close, so the constructor has to clean up itself.
  @Test
  public void testOffHeapCreatorConstructorFailureCleansUpTempDir()
      throws Exception {
    String columnName = "offHeapCtorFailure";
    File tempDir = new File(INDEX_DIR, columnName + ".json.idx.tmp");
    assertTrue(tempDir.mkdir());
    try {
      // Make the posting list file impossible to create
      tempDir.setWritable(false, false);
      if (canCreateFileIn(tempDir)) {
        throw new SkipException("Running as a user that bypasses file permissions, cannot fail the stream creation");
      }
      assertThrows(IOException.class,
          () -> new OffHeapJsonIndexCreator(INDEX_DIR, columnName, "myTable_OFFLINE", false, getIndexConfig()));
      assertFalse(tempDir.exists());
    } finally {
      tempDir.setWritable(true, false);
      FileUtils.deleteQuietly(tempDir);
    }
  }

  /// Returns whether a file can be created in the given directory, to detect environments (e.g. running as root) where
  /// making a directory read-only does not actually prevent writes.
  private static boolean canCreateFileIn(File dir) {
    File probe = new File(dir, "probe");
    try {
      if (!probe.createNewFile()) {
        return false;
      }
    } catch (IOException e) {
      return false;
    }
    FileUtils.deleteQuietly(probe);
    return true;
  }

  /// Returns whether the posting list stream of the given creator is still holding its file descriptor, by writing a
  /// byte and checking whether it reaches the underlying file. The stream is private with no accessor, and the
  /// buffering layer accepts writes without touching the file descriptor, so this needs both reflection and a flush.
  private static boolean isPostingListStreamOpen(OffHeapJsonIndexCreator creator)
      throws Exception {
    Field field = OffHeapJsonIndexCreator.class.getDeclaredField("_postingListOutputStream");
    field.setAccessible(true);
    DataOutputStream postingListOutputStream = (DataOutputStream) field.get(creator);
    try {
      postingListOutputStream.writeByte(0);
      postingListOutputStream.flush();
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  @Test
  public void testGetMatchingValDocIdsPairForArrayPath() throws Exception {
    String[] records = Arrays.asList(
            "{'foo':[ {'bar':['x','y'] }, {'bar':['a','b']} ],'foo2':['u']}",
            "{'foo':[ {'bar':['y','z']}], 'foo2':['u']}"
        ).stream()
        .map(r -> r.replace("'", "\""))
        .collect(Collectors.toList())
        .toArray(new String[2]);
    JsonIndexConfig jsonIndexConfig = getIndexConfig();

    createIndex(true, jsonIndexConfig, records);
    File onHeapIndexFile = new File(INDEX_DIR, ON_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(onHeapIndexFile.exists());

    createIndex(false, jsonIndexConfig, records);
    File offHeapIndexFile = new File(INDEX_DIR, OFF_HEAP_COLUMN_NAME + V1Constants.Indexes.JSON_INDEX_FILE_EXTENSION);
    assertTrue(offHeapIndexFile.exists());

    String[] keys = {
        "$.foo[0].bar[1]",
        "$.foo[1].bar[0]",
        "$.foo2[0]",
        "$.foo[100].bar[100]",
        "$.foo[0].bar[*]",
        "$.foo[*].bar[0]",
        "$.foo[*].bar[*]"
    };
    List<Map<String, RoaringBitmap>> expected = List.of(
            Map.of("y", RoaringBitmap.bitmapOf(0), "z", RoaringBitmap.bitmapOf(1)),
            Map.of("a", RoaringBitmap.bitmapOf(0)),
            Map.of("u", RoaringBitmap.bitmapOf(0, 1)),
            Map.of(),
            Map.of("x", RoaringBitmap.bitmapOf(0),
                    "y", RoaringBitmap.bitmapOf(0, 1),
                    "z", RoaringBitmap.bitmapOf(1)),
            Map.of("x", RoaringBitmap.bitmapOf(0),
                    "a", RoaringBitmap.bitmapOf(0),
                    "y", RoaringBitmap.bitmapOf(1)),
            Map.of("x", RoaringBitmap.bitmapOf(0),
                    "y", RoaringBitmap.bitmapOf(0, 1),
                    "z", RoaringBitmap.bitmapOf(1),
                    "a", RoaringBitmap.bitmapOf(0),
                    "b", RoaringBitmap.bitmapOf(0))
    );

    try (PinotDataBuffer onHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(onHeapIndexFile);
        PinotDataBuffer offHeapBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(offHeapIndexFile);
        ImmutableJsonIndexReader onHeapReader = new ImmutableJsonIndexReader(onHeapBuffer, records.length);
        ImmutableJsonIndexReader offHeapReader = new ImmutableJsonIndexReader(offHeapBuffer, records.length);
        MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table__0__1", "col")) {
      for (String record : records) {
        mutableIndex.add(record);
      }

      for (int i = 0; i < keys.length; i++) {
        Map<String, RoaringBitmap> onHeapRes = onHeapReader.getMatchingFlattenedDocsMap(keys[i], null, records.length);
        onHeapReader.convertFlattenedDocIdsToDocIds(onHeapRes);
        Map<String, RoaringBitmap> offHeapRes =
            offHeapReader.getMatchingFlattenedDocsMap(keys[i], null, records.length);
        offHeapReader.convertFlattenedDocIdsToDocIds(offHeapRes);
        Map<String, RoaringBitmap> mutableRes = mutableIndex.getMatchingFlattenedDocsMap(keys[i], null, records.length);
        mutableIndex.convertFlattenedDocIdsToDocIds(mutableRes);

        assertEquals(expected.get(i), (Object) onHeapRes, keys[i]);
        assertEquals(expected.get(i), (Object) offHeapRes, keys[i]);
        assertEquals(expected.get(i), (Object) mutableRes, keys[i]);
      }
    }
  }

  @Test
  public void testMutableJsonIndexSizeLimit() {
    JsonIndexConfig jsonIndexConfig = new JsonIndexConfig();
    try (MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table1__0__1", "col")) {
      assertTrue(mutableIndex.canAddMore());
      mutableIndex.add("{\"key\":\"value\"}");
      mutableIndex.add("{\"key\":\"value2\"}");
      assertTrue(mutableIndex.canAddMore());
    } catch (IOException e) {
      fail();
    }

    verify(_serverMetrics, times(1)).addMeteredTableValue(eq("table1"), eq("col"),
        eq(ServerMeter.MUTABLE_JSON_INDEX_MEMORY_USAGE),
        eq(25L)); // bytes(.key) + bytes(.key\u0000value) +  bytes(.key\u0000value2)

    jsonIndexConfig.setMaxBytesSize(5L);
    try (MutableJsonIndexImpl mutableIndex = new MutableJsonIndexImpl(jsonIndexConfig, "table2__0__1", "col")) {
      assertTrue(mutableIndex.canAddMore());
      mutableIndex.add("{\"anotherKey\":\"anotherValue\"}");
      assertFalse(mutableIndex.canAddMore());
    } catch (IOException e) {
      fail();
    }
    verify(_serverMetrics, times(1)).addMeteredTableValue(eq("table2"), eq("col"),
        eq(ServerMeter.MUTABLE_JSON_INDEX_MEMORY_USAGE),
        eq(35L)); // bytes(.anotherKey) + bytes(.anotherKey\u0000anotherValue)
  }

  public static class ConfTest extends AbstractSerdeIndexContract {

    @Test
    public void oldToNewConfConversion() {
      Map<String, JsonIndexConfig> configs = new HashMap<>();
      JsonIndexConfig config = getIndexConfig();
      config.setMaxLevels(2);
      configs.put("dimStr", config);
      _tableConfig.getIndexingConfig().setJsonIndexConfigs(configs);
      _tableConfig.getIndexingConfig().setJsonIndexColumns(Lists.newArrayList("dimStr2"));
      convertToUpdatedFormat();
      assertNotNull(_tableConfig.getFieldConfigList());
      assertFalse(_tableConfig.getFieldConfigList().isEmpty());
      FieldConfig fieldConfig = _tableConfig.getFieldConfigList().stream()
          .filter(fc -> fc.getName().equals("dimStr"))
          .collect(Collectors.toList()).get(0);
      assertNull(_tableConfig.getIndexingConfig().getJsonIndexColumns());
      assertNull(_tableConfig.getIndexingConfig().getJsonIndexConfigs());
      assertNotNull(fieldConfig.getIndexes().get(JsonIndexType.INDEX_DISPLAY_NAME));
      assertTrue(fieldConfig.getIndexTypes().isEmpty());
      assertNull(fieldConfig.getProperties());
    }
  }
}
