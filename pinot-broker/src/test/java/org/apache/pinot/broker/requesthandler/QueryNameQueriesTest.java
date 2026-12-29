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
package org.apache.pinot.broker.requesthandler;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.queries.BaseQueriesTest;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Runs single-stage queries on a table in column name mode `ALIASES_OVERRIDE` from the broker rewrite through server
/// execution to the broker reduce, and checks each against the same query written with physical column names.
///
/// The table `swapped` has the columns `col1` and `col2`, queried by each other's names, `col3`, queried as `amount`,
/// and `kept`, which has no aliases and is queried by its name.
///
/// The table `literal`, in the default mode, holds the same data under physical columns named after those query names:
/// its `col1` holds the values of `swapped.col2`, and so on. A query on `swapped` must behave as the same query does on
/// `literal` through the default-mode path, [BaseSingleStageBrokerRequestHandler#updateColumnNames], including how
/// select aliases interact with column names.
public class QueryNameQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "QueryNameQueriesTest");
  private static final String RAW_TABLE_NAME = "swapped";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String LITERAL_SEGMENT_NAME = "literalSegment";
  private static final int NUM_RECORDS = 20;

  private static final String SCHEMA = "{\"schemaName\":\"swapped\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
      + "\"dimensionFieldSpecs\":["
      + "{\"name\":\"col1\",\"dataType\":\"INT\",\"aliases\":[\"col2\"]},"
      + "{\"name\":\"col2\",\"dataType\":\"INT\",\"aliases\":[\"col1\"]},"
      + "{\"name\":\"kept\",\"dataType\":\"INT\"}],"
      + "\"metricFieldSpecs\":[{\"name\":\"col3\",\"dataType\":\"DOUBLE\",\"aliases\":[\"amount\"]}]}";
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
  // Default mode, physical columns named after the query names of `swapped`
  private static final String LITERAL_SCHEMA = "{\"schemaName\":\"literal\",\"dimensionFieldSpecs\":["
      + "{\"name\":\"col1\",\"dataType\":\"INT\"},"
      + "{\"name\":\"col2\",\"dataType\":\"INT\"},"
      + "{\"name\":\"kept\",\"dataType\":\"INT\"}],"
      + "\"metricFieldSpecs\":[{\"name\":\"amount\",\"dataType\":\"DOUBLE\"}]}";
  private static final TableConfig LITERAL_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName("literal").build();

  // `nested`: MAP columns `map1` and `map2`, and OPEN_STRUCT columns `struct1` and `struct2`, each pair queried by each
  // other's names, and the JSON column `doc`, with a JSON index, queried as `payload`. `literalNested` holds the same
  // data in the default mode under those query names.
  private static final TableConfig NESTED_TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE)
      .setTableName("nested").setJsonIndexColumns(List.of("doc")).build();
  private static final TableConfig LITERAL_NESTED_TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE)
      .setTableName("literalNested").setJsonIndexColumns(List.of("payload")).build();

  private Schema _schema;
  private Schema _literalSchema;
  private Schema _nestedSchema;
  private Schema _literalNestedSchema;
  private ColumnNameResolver _resolver;
  private IndexSegment _indexSegment;
  private List<IndexSegment> _indexSegments;
  private IndexSegment _literalIndexSegment;
  private List<IndexSegment> _literalIndexSegments;
  private ImmutableSegment _nestedIndexSegment;
  private ImmutableSegment _literalNestedIndexSegment;
  // The segments queries run on
  private IndexSegment _activeIndexSegment;
  private List<IndexSegment> _activeIndexSegments;

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _activeIndexSegment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return _activeIndexSegments;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);
    _schema = Schema.fromString(SCHEMA);
    _literalSchema = Schema.fromString(LITERAL_SCHEMA);
    _resolver = ColumnNameResolver.create(_schema, false);

    // Distinct values per column, so a query that reads the wrong column returns different rows
    List<GenericRow> records = new ArrayList<>(NUM_RECORDS);
    List<GenericRow> literalRecords = new ArrayList<>(NUM_RECORDS);
    for (int i = 0; i < NUM_RECORDS; i++) {
      GenericRow record = new GenericRow();
      record.putValue("col1", i % 4);
      record.putValue("col2", (i * 7) % 10 + 100);
      record.putValue("col3", (double) i);
      record.putValue("kept", -i);
      records.add(record);
      GenericRow literalRecord = new GenericRow();
      literalRecord.putValue("col1", (i * 7) % 10 + 100);
      literalRecord.putValue("col2", i % 4);
      literalRecord.putValue("amount", (double) i);
      literalRecord.putValue("kept", -i);
      literalRecords.add(literalRecord);
    }

    _indexSegment = buildSegment(TABLE_CONFIG, _schema, SEGMENT_NAME, records);
    _indexSegments = Arrays.asList(_indexSegment, _indexSegment);
    _literalIndexSegment = buildSegment(LITERAL_TABLE_CONFIG, _literalSchema, LITERAL_SEGMENT_NAME, literalRecords);
    _literalIndexSegments = Arrays.asList(_literalIndexSegment, _literalIndexSegment);

    _nestedSchema = new Schema.SchemaBuilder().setSchemaName("nested")
        .addComplex("map1", DataType.MAP, mapChildren())
        .addComplex("map2", DataType.MAP, mapChildren())
        .addComplex("struct1", DataType.OPEN_STRUCT, structChildren())
        .addComplex("struct2", DataType.OPEN_STRUCT, structChildren())
        .addSingleValueDimension("doc", DataType.JSON)
        .build();
    _nestedSchema.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    _nestedSchema.getFieldSpecFor("map1").setAliases(List.of("map2"));
    _nestedSchema.getFieldSpecFor("map2").setAliases(List.of("map1"));
    _nestedSchema.getFieldSpecFor("struct1").setAliases(List.of("struct2"));
    _nestedSchema.getFieldSpecFor("struct2").setAliases(List.of("struct1"));
    _nestedSchema.getFieldSpecFor("doc").setAliases(List.of("payload"));
    _literalNestedSchema = new Schema.SchemaBuilder().setSchemaName("literalNested")
        .addComplex("map1", DataType.MAP, mapChildren())
        .addComplex("map2", DataType.MAP, mapChildren())
        .addComplex("struct1", DataType.OPEN_STRUCT, structChildren())
        .addComplex("struct2", DataType.OPEN_STRUCT, structChildren())
        .addSingleValueDimension("payload", DataType.JSON)
        .build();
    List<GenericRow> nestedRecords = new ArrayList<>(NUM_RECORDS);
    List<GenericRow> literalNestedRecords = new ArrayList<>(NUM_RECORDS);
    for (int i = 0; i < NUM_RECORDS; i++) {
      Map<String, Object> map1 = Map.of("k1", i % 5, "k2", i);
      Map<String, Object> map2 = Map.of("k1", 100 + i % 3, "k2", 200 + i);
      Map<String, Object> struct1 = Map.of("views", (long) i, "region", "r" + i % 3);
      Map<String, Object> struct2 = Map.of("views", 1000L + i, "region", "q" + i % 2);
      String doc = "{\"a\":" + i + ",\"b\":\"s" + (i % 3) + "\"}";
      GenericRow record = new GenericRow();
      record.putValue("map1", map1);
      record.putValue("map2", map2);
      record.putValue("struct1", struct1);
      record.putValue("struct2", struct2);
      record.putValue("doc", doc);
      nestedRecords.add(record);
      GenericRow literalRecord = new GenericRow();
      literalRecord.putValue("map1", map2);
      literalRecord.putValue("map2", map1);
      literalRecord.putValue("struct1", struct2);
      literalRecord.putValue("struct2", struct1);
      literalRecord.putValue("payload", doc);
      literalNestedRecords.add(literalRecord);
    }
    _nestedIndexSegment = buildSegment(NESTED_TABLE_CONFIG, _nestedSchema, "nestedSegment", nestedRecords);
    _literalNestedIndexSegment = buildSegment(LITERAL_NESTED_TABLE_CONFIG, _literalNestedSchema,
        "literalNestedSegment", literalNestedRecords);
    useSegments(false);
  }

  private static Map<String, FieldSpec> mapChildren() {
    return Map.of("key", new DimensionFieldSpec("key", DataType.STRING, true), "value",
        new MetricFieldSpec("value", DataType.INT));
  }

  private static Map<String, FieldSpec> structChildren() {
    return Map.of("views", new DimensionFieldSpec("views", DataType.LONG, true), "region",
        new DimensionFieldSpec("region", DataType.STRING, true));
  }

  private void useSegment(IndexSegment indexSegment) {
    _activeIndexSegment = indexSegment;
    _activeIndexSegments = Arrays.asList(indexSegment, indexSegment);
  }

  private static ImmutableSegment buildSegment(TableConfig tableConfig, Schema schema, String segmentName,
      List<GenericRow> records)
      throws Exception {
    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(tableConfig, schema);
    segmentGeneratorConfig.setTableName(tableConfig.getTableName());
    segmentGeneratorConfig.setSegmentName(segmentName);
    segmentGeneratorConfig.setOutDir(INDEX_DIR.getPath());
    SegmentIndexCreationDriver driver =
        new SegmentIndexCreationDriver(segmentGeneratorConfig, new GenericRowRecordReader(records));
    driver.build();
    return ImmutableSegmentLoader.load(new File(INDEX_DIR, segmentName), ReadMode.mmap);
  }

  private void useSegments(boolean literal) {
    _activeIndexSegment = literal ? _literalIndexSegment : _indexSegment;
    _activeIndexSegments = literal ? _literalIndexSegments : _indexSegments;
  }

  @AfterClass
  public void tearDown() {
    _indexSegment.destroy();
    _literalIndexSegment.destroy();
    _nestedIndexSegment.destroy();
    _literalNestedIndexSegment.destroy();
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  /// Each case: the query in query names, the same query in physical column names, and the expected headers.
  ///
  /// A select alias referenced from GROUP BY, HAVING or ORDER BY refers to the select item, even when it is also a
  /// query name, as in the default mode.
  @DataProvider
  public static Object[][] queries() {
    return new Object[][]{
        // Headers keep the query names
        {
            "SELECT col1, SUM(amount) FROM swapped WHERE col2 > 0 GROUP BY col1 ORDER BY col1 LIMIT 100",
            "SELECT col2, SUM(col3) FROM swapped WHERE col1 > 0 GROUP BY col2 ORDER BY col2 LIMIT 100",
            List.of("col1", "sum(amount)")
        },
        {
            "SELECT * FROM swapped ORDER BY col1, col2, amount LIMIT 100",
            "SELECT col3, col2, col1, kept FROM swapped ORDER BY col2, col1, col3 LIMIT 100",
            List.of("amount", "col1", "col2", "kept")
        },
        // A column without aliases keeps its name
        {
            "SELECT kept, col1 FROM swapped WHERE kept < -3 ORDER BY kept LIMIT 100",
            "SELECT kept, col2 FROM swapped WHERE kept < -3 ORDER BY kept LIMIT 100",
            List.of("kept", "col1")
        },
        {
            "SELECT DISTINCT col1 FROM swapped ORDER BY col1 LIMIT 100",
            "SELECT DISTINCT col2 FROM swapped ORDER BY col2 LIMIT 100",
            List.of("col1")
        },
        // Aggregation headers take the format of the reduce, the function's result column name, which can differ from
        // the expression's string form
        {
            "SELECT PERCENTILE(amount, 90), DISTINCTCOUNTHLL(col1, 12) FROM swapped",
            "SELECT PERCENTILE(col3, 90), DISTINCTCOUNTHLL(col2, 12) FROM swapped",
            List.of("percentile(amount, 90.0)", "distinctcounthll(col1)")
        },
        {
            "SELECT col1, PERCENTILE(amount, 50) FROM swapped GROUP BY col1 ORDER BY col1 LIMIT 100",
            "SELECT col2, PERCENTILE(col3, 50) FROM swapped GROUP BY col2 ORDER BY col2 LIMIT 100",
            List.of("col1", "percentile(amount, 50.0)")
        },
        {
            "SELECT SUM(amount) FILTER (WHERE col1 > 104), COUNT(*) FROM swapped",
            "SELECT SUM(col3) FILTER (WHERE col2 > 104), COUNT(*) FROM swapped",
            List.of("sum(amount) FILTER(WHERE col1 > '104')", "count(*)")
        },
        {
            // A post-aggregation is named by its string form
            "SELECT SUM(amount) + 1 FROM swapped",
            "SELECT SUM(col3) + 1 FROM swapped",
            List.of("plus(sum(amount),'1')")
        },
        // Select aliases referenced from other clauses
        {
            "SELECT col1 AS x FROM swapped ORDER BY x LIMIT 100",
            "SELECT col2 AS x FROM swapped ORDER BY col2 LIMIT 100",
            List.of("x")
        },
        {
            // The alias is another column's query name
            "SELECT amount AS col2 FROM swapped ORDER BY col2 LIMIT 100",
            "SELECT col3 AS col2 FROM swapped ORDER BY col3 LIMIT 100",
            List.of("col2")
        },
        {
            // The alias is a physical name that is not a query name
            "SELECT col1 AS col3 FROM swapped ORDER BY col3 LIMIT 100",
            "SELECT col2 AS col3 FROM swapped ORDER BY col2 LIMIT 100",
            List.of("col3")
        },
        {
            // The aliases undo the swap
            "SELECT col1 AS col2, col2 AS col1 FROM swapped ORDER BY col1, col2 LIMIT 100",
            "SELECT col2 AS col2, col1 AS col1 FROM swapped ORDER BY col1, col2 LIMIT 100",
            List.of("col2", "col1")
        },
        {
            "SELECT col1 AS k, SUM(amount) AS s FROM swapped GROUP BY col1 HAVING s > 20 AND s < 1000 "
                + "ORDER BY s, k LIMIT 100",
            "SELECT col2 AS k, SUM(col3) AS s FROM swapped GROUP BY col2 HAVING SUM(col3) > 20 AND SUM(col3) < 1000 "
                + "ORDER BY SUM(col3), col2 LIMIT 100",
            List.of("k", "s")
        },
        {
            // GROUP BY a name that is both a select alias and a query name groups by the select item
            "SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY col1 ORDER BY col1 LIMIT 100",
            "SELECT col1 AS col1, COUNT(*) FROM swapped GROUP BY col1 ORDER BY col1 LIMIT 100",
            List.of("col1", "count(*)")
        }
    };
  }

  @Test(dataProvider = "queries")
  public void testQueryNames(String query, String physicalQuery, List<String> expectedHeaders) {
    useSegments(false);
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    QueryNameRewriter.rewrite(RAW_TABLE_NAME, pinotQuery, _resolver);
    BrokerResponseNative response = getBrokerResponse(pinotQuery, PLAN_MAKER);
    BrokerResponseNative expectedResponse = getBrokerResponse(physicalQuery);
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    assertTrue(expectedResponse.getExceptions().isEmpty(), expectedResponse.getExceptions().toString());

    ResultTable resultTable = response.getResultTable();
    ResultTable expectedResultTable = expectedResponse.getResultTable();
    assertEquals(Arrays.asList(resultTable.getDataSchema().getColumnNames()), expectedHeaders);
    assertEquals(resultTable.getDataSchema().getColumnDataTypes(),
        expectedResultTable.getDataSchema().getColumnDataTypes());
    assertFalse(expectedResultTable.getRows().isEmpty());
    assertEquals(toLists(resultTable.getRows()), toLists(expectedResultTable.getRows()));
  }

  /// Queries where a select alias and a query name meet. Each case: the query, then the expected headers with a
  /// case-sensitive and with a case-insensitive broker, or `null` where the query fails. Whatever the outcome, the
  /// query must behave on `swapped` as it does on `literal` in the default mode.
  @DataProvider
  public static Object[][] aliasCollisionQueries() {
    List<String> fails = null;
    return new Object[][]{
        // WHERE never sees select aliases: `col2` there is the column queried as `col2`; ORDER BY `col2` is the alias
        {"SELECT col1 AS col2 FROM swapped WHERE col2 > 1 ORDER BY col2 LIMIT 100", List.of("col2"), List.of("col2")},
        {"SELECT SUM(amount) AS col1 FROM swapped WHERE col1 > 104", List.of("col1"), List.of("col1")},
        // A select alias is not a column in WHERE
        {"SELECT col1 AS x FROM swapped WHERE x > 1 LIMIT 100", fails, fails},
        // The alias equals the name of a column without aliases
        {"SELECT amount AS kept FROM swapped WHERE kept < -3 ORDER BY kept LIMIT 100", List.of("kept"),
            List.of("kept")},
        {"SELECT kept AS col1, col1 AS kept FROM swapped ORDER BY kept, col1 LIMIT 100", List.of("col1", "kept"),
            List.of("col1", "kept")},
        // The alias equals the query name of the column the select item aggregates
        {"SELECT col1, SUM(amount) AS amount FROM swapped GROUP BY col1 HAVING amount > 20 ORDER BY amount LIMIT 100",
            List.of("col1", "amount"), List.of("col1", "amount")},
        // HAVING sees the alias, not the column queried by that name
        {"SELECT col1 AS col2, COUNT(*) AS c FROM swapped GROUP BY col1 HAVING col2 > 101 ORDER BY c, col2 LIMIT 100",
            List.of("col2", "c"), List.of("col2", "c")},
        // GROUP BY an alias of an expression that shares its name with a column
        {"SELECT col1 + 1 AS col2, COUNT(*) FROM swapped GROUP BY col2 ORDER BY col2 LIMIT 100",
            List.of("col2", "count(*)"), List.of("col2", "count(*)")},
        // An aggregate aliased as a grouped column
        {"SELECT col2, MAX(amount) AS col2 FROM swapped GROUP BY col2 ORDER BY col2 LIMIT 100", fails, fails},
        // Ordinals put the select expression, without its alias, in GROUP BY and ORDER BY
        {"SELECT col1, COUNT(*) FROM swapped GROUP BY 1 ORDER BY 1 LIMIT 100", List.of("col1", "count(*)"),
            List.of("col1", "count(*)")},
        {"SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY 1 ORDER BY 1 DESC LIMIT 100",
            List.of("col1", "count(*)"), List.of("col1", "count(*)")},
        // Two select items with the same header, one by its query name and one by alias
        {"SELECT col1, col2 AS col1 FROM swapped ORDER BY col1 LIMIT 100", List.of("col1", "col1"),
            List.of("col1", "col1")},
        {"SELECT *, col1 AS col2 FROM swapped ORDER BY col2 LIMIT 100",
            List.of("amount", "col1", "col2", "kept", "col2"), List.of("amount", "col1", "col2", "kept", "col2")},
        // An alias inside an ORDER BY expression is replaced too, in the single-stage engine
        {"SELECT amount AS col1 FROM swapped ORDER BY col1 + 1, amount LIMIT 100", List.of("col1"), List.of("col1")},
        // A prefixed name is a column, never a select alias
        {"SELECT swapped.col1 AS col2 FROM swapped ORDER BY swapped.col2, col2 LIMIT 100", List.of("col2"),
            List.of("col2")},
        // The parser does not apply aliases inside DISTINCT, so ORDER BY `col2` is the column queried as `col2`, which
        // is not selected
        {"SELECT DISTINCT col1 AS col2 FROM swapped ORDER BY col2 LIMIT 100", fails, fails},
        {"SELECT DISTINCT col1 AS col2 FROM swapped ORDER BY col1 LIMIT 100", List.of("col2"), List.of("col2")},
        // The aliases undo the swap, with a filter on a swapped name
        {"SELECT col1 AS col2, col2 AS col1 FROM swapped WHERE col1 > 104 ORDER BY col1, col2 LIMIT 100",
            List.of("col2", "col1"), List.of("col2", "col1")},
        // The alias is a physical name that is no query name; the physical name itself stays unknown
        {"SELECT amount AS col3 FROM swapped ORDER BY col3 LIMIT 100", List.of("col3"), List.of("col3")},
        {"SELECT col3 AS amount FROM swapped LIMIT 100", fails, fails},
        // Select aliases match exactly, column names follow the broker's case setting
        {"SELECT amount AS COL1 FROM swapped ORDER BY col1, amount LIMIT 100", List.of("COL1"), List.of("COL1")},
        {"SELECT Col1 AS col2 FROM swapped WHERE COL2 > 1 ORDER BY col2 LIMIT 100", fails, List.of("col2")},
        {"SELECT AMOUNT, Col1 FROM swapped ORDER BY COL1 LIMIT 100", fails, List.of("amount", "col1")}
    };
  }

  @Test(dataProvider = "aliasCollisionQueries")
  public void testAliasCollisionsMatchTheDefaultMode(String query, List<String> expectedCaseSensitiveHeaders,
      List<String> expectedCaseInsensitiveHeaders) {
    for (boolean ignoreCase : new boolean[]{false, true}) {
      List<String> expectedHeaders = ignoreCase ? expectedCaseInsensitiveHeaders : expectedCaseSensitiveHeaders;
      String message = query + " (ignoreCase: " + ignoreCase + ")";
      Outcome outcome = runWithQueryNames(query, ignoreCase);
      Outcome defaultModeOutcome = runInDefaultMode(query, ignoreCase);
      if (expectedHeaders == null) {
        // Fails the same way
        assertNotNull(outcome._error, message);
        assertEquals(outcome._error, defaultModeOutcome._error, message);
        continue;
      }
      assertNull(outcome._error, message);
      assertNull(defaultModeOutcome._error, message);
      ResultTable resultTable = outcome._response.getResultTable();
      ResultTable defaultModeResultTable = defaultModeOutcome._response.getResultTable();
      assertEquals(Arrays.asList(resultTable.getDataSchema().getColumnNames()), expectedHeaders, message);
      assertEquals(resultTable.getDataSchema(), defaultModeResultTable.getDataSchema(), message);
      assertFalse(defaultModeResultTable.getRows().isEmpty(), message);
      assertEquals(toLists(resultTable.getRows()), toLists(defaultModeResultTable.getRows()), message);
    }
  }

  /// MAP and OPEN_STRUCT keys, JSON functions and a filter served by the JSON index, through query names: each query
  /// must return on `nested` what it returns on `literalNested` in the default mode, with the same headers
  @DataProvider
  public static Object[][] nestedQueries() {
    return new Object[][]{
        {"SELECT map1['k1'], map2['k2'] FROM nested ORDER BY map2['k2'] LIMIT 100"},
        {"SELECT map2['k2'] FROM nested WHERE map1['k1'] > 100 ORDER BY map2['k2'] LIMIT 100"},
        {"SELECT map1['k1'], COUNT(*), SUM(map2['k2']) FROM nested GROUP BY map1['k1'] ORDER BY map1['k1'] LIMIT 100"},
        {"SELECT map1['k1'] AS k, MAX(map2['k1']) FROM nested GROUP BY map1['k1'] HAVING MAX(map2['k1']) > 1 "
            + "ORDER BY k LIMIT 100"},
        {"SELECT jsonExtractScalar(payload, '$.a', 'INT') FROM nested "
            + "WHERE jsonExtractScalar(payload, '$.b', 'STRING') = 's1' "
            + "ORDER BY jsonExtractScalar(payload, '$.a', 'INT') LIMIT 100"},
        {"SELECT jsonExtractScalar(payload, '$.b', 'STRING'), COUNT(*) FROM nested "
            + "GROUP BY jsonExtractScalar(payload, '$.b', 'STRING') ORDER BY 1 LIMIT 100"},
        // Needs the JSON index, which only the physical column `doc` has
        {"SELECT payload, map2['k2'] FROM nested WHERE JSON_MATCH(payload, '\"$.a\" > 14') ORDER BY map2['k2'] "
            + "LIMIT 100"},
        {"SELECT COUNT(*) FROM nested WHERE JSON_MATCH(payload, '\"$.b\" = ''s2''') AND map2['k1'] = 102"},
        // OPEN_STRUCT keys are stored as columns of their own, named after the physical column
        {"SELECT struct1['views'], struct2['region'] FROM nested ORDER BY struct1['views'] LIMIT 100"},
        {"SELECT struct2['views'] FROM nested WHERE struct1['region'] = 'q1' ORDER BY struct2['views'] LIMIT 100"},
        {"SELECT struct2['region'], COUNT(*), MAX(struct1['views']) FROM nested GROUP BY struct2['region'] "
            + "ORDER BY struct2['region'] LIMIT 100"},
        {"SELECT struct1['region'] AS r, SUM(struct2['views']) FROM nested GROUP BY struct1['region'] "
            + "HAVING SUM(struct2['views']) > 10 ORDER BY r LIMIT 100"}
    };
  }

  @Test(dataProvider = "nestedQueries")
  public void testNestedColumns(String query) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    QueryNameRewriter.rewrite("nested", pinotQuery, ColumnNameResolver.create(_nestedSchema, false));
    useSegment(_nestedIndexSegment);
    BrokerResponseNative response = getBrokerResponse(pinotQuery, PLAN_MAKER);
    PinotQuery literalQuery = CalciteSqlParser.compileToPinotQuery(query.replace("FROM nested", "FROM literalNested"));
    BaseSingleStageBrokerRequestHandler.updateColumnNames("literalNested", literalQuery, false,
        ColumnNameResolver.create(_literalNestedSchema, false).getColumnNameMap());
    useSegment(_literalNestedIndexSegment);
    BrokerResponseNative expectedResponse = getBrokerResponse(literalQuery, PLAN_MAKER);
    useSegments(false);

    assertTrue(response.getExceptions().isEmpty(), query + ": " + response.getExceptions());
    assertTrue(expectedResponse.getExceptions().isEmpty(), query + ": " + expectedResponse.getExceptions());
    ResultTable resultTable = response.getResultTable();
    ResultTable expectedResultTable = expectedResponse.getResultTable();
    assertEquals(resultTable.getDataSchema(), expectedResultTable.getDataSchema(), query);
    assertFalse(expectedResultTable.getRows().isEmpty(), query);
    assertEquals(toLists(resultTable.getRows()), toLists(expectedResultTable.getRows()), query);
  }

  /// The physical columns of `swapped` under aliases that differ only in case, or that hold names a column cannot
  /// have. Valid on a case-sensitive cluster only.
  private static Schema caseSensitiveSchema()
      throws Exception {
    Schema schema = Schema.fromString(SCHEMA.replace("\"swapped\"", "\"special\""));
    schema.getFieldSpecFor("col1").setAliases(List.of("Amount"));
    schema.getFieldSpecFor("col2").setAliases(List.of("amount"));
    schema.getFieldSpecFor("col3").setAliases(List.of("Order Id"));
    schema.getFieldSpecFor("kept").setAliases(List.of("user.id"));
    schema.validateQueryNames(false);
    expectThrows(IllegalStateException.class, () -> schema.validateQueryNames(true));
    return schema;
  }

  /// On a case-sensitive cluster each spelling is its own query name, and quoted names may hold spaces and dots
  @Test
  public void testCaseSensitiveQueryNames()
      throws Exception {
    useSegments(false);
    ColumnNameResolver resolver = ColumnNameResolver.create(caseSensitiveSchema(), false);
    assertSameAsPhysical("SELECT \"Amount\", amount, \"Order Id\", \"user.id\" FROM special WHERE \"Order Id\" > 3 "
            + "ORDER BY \"Order Id\" LIMIT 100",
        "SELECT col1 AS \"Amount\", col2 AS amount, col3 AS \"Order Id\", kept AS \"user.id\" FROM swapped "
            + "WHERE col3 > 3 ORDER BY col3 LIMIT 100", resolver, List.of("Amount", "amount", "Order Id", "user.id"));
    assertSameAsPhysical("SELECT amount, SUM(\"Order Id\") FROM special WHERE \"Amount\" > 1 GROUP BY amount "
            + "ORDER BY amount LIMIT 100",
        "SELECT col2 AS amount, SUM(col3) AS \"sum(Order Id)\" FROM swapped WHERE col1 > 1 GROUP BY col2 "
            + "ORDER BY col2 LIMIT 100", resolver, List.of("amount", "sum(Order Id)"));
    // Sorted by display name, as String#compareTo orders them
    assertSameAsPhysical("SELECT * FROM special ORDER BY \"Order Id\" LIMIT 100",
        "SELECT col1 AS \"Amount\", col3 AS \"Order Id\", col2 AS amount, kept AS \"user.id\" FROM swapped "
            + "ORDER BY col3 LIMIT 100", resolver, List.of("Amount", "Order Id", "amount", "user.id"));
    // The single-stage parser joins an unquoted dotted name into one identifier
    assertSameAsPhysical("SELECT user.id FROM special ORDER BY user.id LIMIT 100",
        "SELECT kept AS \"user.id\" FROM swapped ORDER BY kept LIMIT 100", resolver, List.of("user.id"));

    PinotQuery skipIndexes = CalciteSqlParser.compileToPinotQuery(
        "SET skipIndexes='Order Id=inverted&amount=range'; SELECT amount FROM special");
    QueryNameRewriter.rewrite("special", skipIndexes, resolver);
    assertEquals(skipIndexes.getQueryOptions().get("skipIndexes"), "col3=inverted&col2=range");

    // Other spellings, and the names the aliases replace, are unknown
    for (String query : List.of("SELECT AMOUNT FROM special", "SELECT \"order id\" FROM special",
        "SELECT col1 FROM special")) {
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      BadQueryRequestException e = expectThrows(BadQueryRequestException.class,
          () -> QueryNameRewriter.rewrite("special", pinotQuery, resolver));
      assertTrue(e.getMessage().contains("Unknown columnName"), query + ": " + e.getMessage());
    }
  }

  /// If a case-sensitive cluster is made case-insensitive, each exact spelling still resolves and other spellings fail
  /// as ambiguous instead of picking a column
  @Test
  public void testCaseSensitiveQueryNamesOnACaseInsensitiveCluster()
      throws Exception {
    useSegments(false);
    ColumnNameResolver resolver = ColumnNameResolver.create(caseSensitiveSchema(), true);
    assertSameAsPhysical("SELECT \"Amount\", amount, \"order id\" FROM special ORDER BY \"ORDER ID\" LIMIT 100",
        "SELECT col1 AS \"Amount\", col2 AS amount, col3 AS \"Order Id\" FROM swapped ORDER BY col3 LIMIT 100",
        resolver, List.of("Amount", "amount", "Order Id"));
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery("SELECT AMOUNT FROM special");
    BadQueryRequestException e = expectThrows(BadQueryRequestException.class,
        () -> QueryNameRewriter.rewrite("special", pinotQuery, resolver));
    assertTrue(e.getMessage().contains("ambiguous") && e.getMessage().contains("[col1, col2]"), e.getMessage());
  }

  private void assertSameAsPhysical(String query, String physicalQuery, ColumnNameResolver resolver,
      List<String> expectedHeaders) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    QueryNameRewriter.rewrite("special", pinotQuery, resolver);
    BrokerResponseNative response = getBrokerResponse(pinotQuery, PLAN_MAKER);
    BrokerResponseNative expectedResponse = getBrokerResponse(physicalQuery);
    assertTrue(response.getExceptions().isEmpty(), query + ": " + response.getExceptions());
    assertTrue(expectedResponse.getExceptions().isEmpty(), physicalQuery + ": " + expectedResponse.getExceptions());
    ResultTable resultTable = response.getResultTable();
    ResultTable expectedResultTable = expectedResponse.getResultTable();
    assertEquals(Arrays.asList(resultTable.getDataSchema().getColumnNames()), expectedHeaders, query);
    assertEquals(resultTable.getDataSchema(), expectedResultTable.getDataSchema(), query);
    assertFalse(expectedResultTable.getRows().isEmpty(), physicalQuery);
    assertEquals(toLists(resultTable.getRows()), toLists(expectedResultTable.getRows()), query);
  }

  /// Runs the query on `swapped` with its query names resolved
  private Outcome runWithQueryNames(String query, boolean ignoreCase) {
    useSegments(false);
    try {
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      QueryNameRewriter.rewrite(RAW_TABLE_NAME, pinotQuery, ColumnNameResolver.create(_schema, ignoreCase));
      return Outcome.of(getBrokerResponse(pinotQuery, PLAN_MAKER));
    } catch (Exception e) {
      return Outcome.failed(e.toString());
    }
  }

  /// Runs the query on `literal` through the default-mode column name fix of the broker
  private Outcome runInDefaultMode(String query, boolean ignoreCase) {
    useSegments(true);
    try {
      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
      ColumnNameResolver resolver = ColumnNameResolver.create(_literalSchema, ignoreCase);
      BaseSingleStageBrokerRequestHandler.updateColumnNames(RAW_TABLE_NAME, pinotQuery, ignoreCase,
          resolver.getColumnNameMap());
      return Outcome.of(getBrokerResponse(pinotQuery, PLAN_MAKER));
    } catch (Exception e) {
      return Outcome.failed(e.toString());
    } finally {
      useSegments(false);
    }
  }

  /// The response of a query, or why it failed
  private static final class Outcome {
    @Nullable
    final BrokerResponseNative _response;
    @Nullable
    final String _error;

    private Outcome(@Nullable BrokerResponseNative response, @Nullable String error) {
      _response = response;
      _error = error;
    }

    static Outcome of(BrokerResponseNative response) {
      if (!response.getExceptions().isEmpty()) {
        return failed(response.getExceptions().toString());
      }
      return response.getResultTable() != null ? new Outcome(response, null) : failed("No result table");
    }

    static Outcome failed(String error) {
      return new Outcome(null, error);
    }
  }

  private static List<List<Object>> toLists(List<Object[]> rows) {
    List<List<Object>> lists = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      lists.add(Arrays.asList(row));
    }
    return lists;
  }
}
