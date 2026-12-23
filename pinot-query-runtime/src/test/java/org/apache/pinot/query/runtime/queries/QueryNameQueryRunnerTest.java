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
package org.apache.pinot.query.runtime.queries;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.QueryServerEnclosure;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Runs multi-stage queries on tables whose schema resolves aliases (see [ColumnNameMode]) against servers with real
/// segments, and compares the results with the same queries written with physical column names on H2.
///
/// Every table has the physical columns of [QueryRunnerTest#SCHEMA_BUILDER]: `col1`, `col2`, `ts` and `col3`.
/// - `swapped` ([ColumnNameMode#ALIASES_OVERRIDE]): `col1` and `col2` are swapped, `col3` is queried as `amount` or
///   `m2`, and `ts` has no alias, so it is queried by its name.
/// - `renamed` ([ColumnNameMode#NAME_AND_ALIASES]): `col1` can also be queried as `name`.
/// - `a` ([ColumnNameMode#NAME]).
/// - `ignored` ([ColumnNameMode#NAME]) has the aliases of `swapped`, which the default mode ignores.
/// - `special` ([ColumnNameMode#ALIASES_OVERRIDE]): `col1` is queried as `Name` and `col2` as `name`, which only a
///   case-sensitive cluster allows; `col3` is queried as `Order Id` and `ts` as `event.ts`, names a column cannot have.
///
/// The table `literal`, in the default mode, holds the data of `swapped` under physical columns named after its query
/// names: `col1` holds the values of `swapped.col2`, `col2` those of `swapped.col1`, and `amount` those of
/// `swapped.col3`. A query on `swapped` must behave as the same query does on `literal`.
public class QueryNameQueryRunnerTest extends QueryRunnerTestBase {
  // Matches column names exactly, as on a cluster with `enable.case.insensitive=false`
  private QueryEnvironment _caseSensitiveQueryEnvironment;

  @BeforeClass
  public void setUp()
      throws Exception {
    Schema swapped = copySchema("swapped");
    swapped.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    swapped.getFieldSpecFor("col1").setAliases(List.of("col2"));
    swapped.getFieldSpecFor("col2").setAliases(List.of("col1"));
    swapped.getFieldSpecFor("col3").setAliases(List.of("amount", "m2"));
    Schema renamed = copySchema("renamed");
    renamed.setColumnNameMode(ColumnNameMode.NAME_AND_ALIASES);
    renamed.getFieldSpecFor("col1").setAliases(List.of("name"));
    Schema plain = copySchema("a");
    Schema ignored = copySchema("ignored");
    ignored.getFieldSpecFor("col1").setAliases(List.of("col2"));
    ignored.getFieldSpecFor("col2").setAliases(List.of("col1"));
    ignored.getFieldSpecFor("col3").setAliases(List.of("amount", "m2"));
    // Valid on a case-sensitive cluster only
    Schema special = copySchema("special");
    special.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    special.getFieldSpecFor("col1").setAliases(List.of("Name"));
    special.getFieldSpecFor("col2").setAliases(List.of("name"));
    special.getFieldSpecFor("col3").setAliases(List.of("Order Id"));
    special.getFieldSpecFor("ts").setAliases(List.of("event.ts"));
    special.validateQueryNames(false);
    // Written by a newer version, with a mode this version does not know
    ObjectNode futureJson = copySchema("future").toJsonObject();
    futureJson.put("columnNameMode", "SOME_FUTURE_MODE");
    Schema future = Schema.fromString(futureJson.toString());
    Map<String, Schema> schemas = Map.of("swapped", swapped, "renamed", renamed, "a", plain, "ignored", ignored,
        "special", special, "future", future);

    MockInstanceDataManagerFactory factory1 = new MockInstanceDataManagerFactory("server1");
    MockInstanceDataManagerFactory factory2 = new MockInstanceDataManagerFactory("server2");
    for (Map.Entry<String, Schema> entry : schemas.entrySet()) {
      String tableNameWithType = entry.getKey() + "_OFFLINE";
      factory1.registerTable(entry.getValue(), tableNameWithType);
      factory2.registerTable(entry.getValue(), tableNameWithType);
      factory1.addSegment(tableNameWithType, QueryRunnerTest.buildRows(tableNameWithType));
      factory2.addSegment(tableNameWithType, QueryRunnerTest.buildRows(tableNameWithType));
    }
    Schema literal = new Schema.SchemaBuilder().setSchemaName("literal")
        .addSingleValueDimension("col1", FieldSpec.DataType.STRING, "")
        .addSingleValueDimension("col2", FieldSpec.DataType.STRING, "")
        .addDateTime("ts", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS")
        .addMetric("amount", FieldSpec.DataType.INT, 0)
        .setEnableColumnBasedNullHandling(true)
        .build();
    factory1.registerTable(literal, "literal_OFFLINE");
    factory2.registerTable(literal, "literal_OFFLINE");
    factory1.addSegment("literal_OFFLINE", buildLiteralRows());
    factory2.addSegment("literal_OFFLINE", buildLiteralRows());
    addNestedTables(factory1, factory2);

    // H2 holds the same data under the physical column names
    setH2Connection();
    for (Map.Entry<String, Schema> entry : schemas.entrySet()) {
      String tableName = entry.getKey();
      addTableToH2(tableName, plain);
      addDataToH2(tableName, plain, factory1.buildTableRowsMap().get(tableName));
      addDataToH2(tableName, plain, factory2.buildTableRowsMap().get(tableName));
    }

    _reducerHostname = "localhost";
    _reducerPort = QueryTestUtils.getAvailablePort();
    Map<String, Object> reducerConfig = new HashMap<>();
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, _reducerHostname);
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, _reducerPort);
    _mailboxService = new MailboxService(_reducerHostname, _reducerPort, InstanceType.BROKER,
        new PinotConfiguration(reducerConfig), null, null, "Broker_localhost");
    _mailboxService.start();

    QueryServerEnclosure server1 = new QueryServerEnclosure(factory1, Map.of());
    server1.start();
    QueryServerEnclosure server2 = new QueryServerEnclosure(factory2, Map.of());
    server2.start();
    int port1 = server1.getPort();
    int port2 = server2.getPort();
    _servers.put(new QueryServerInstance("Server_localhost_" + port1, "localhost", port1, port1), server1);
    _servers.put(new QueryServerInstance("Server_localhost_" + port2, "localhost", port2, port2), server2);

    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(_reducerPort, port1, port2,
        factory1.getRegisteredSchemaMap(), factory1.buildTableSegmentNameMap(), factory2.buildTableSegmentNameMap(),
        null);
    _caseSensitiveQueryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(_reducerPort, port1, port2,
        factory1.getRegisteredSchemaMap(), factory1.buildTableSegmentNameMap(), factory2.buildTableSegmentNameMap(),
        null, true);
  }

  /// [QueryRunnerTest#SCHEMA_BUILDER] returns the same instance every time, so it must not be modified
  private static Schema copySchema(String schemaName)
      throws Exception {
    Schema schema = Schema.fromString(QueryRunnerTest.SCHEMA_BUILDER.build().toSingleLineJsonString());
    schema.setSchemaName(schemaName);
    return schema;
  }

  /// Adds `nested`, whose MAP columns `map1` and `map2` are queried by each other's names and whose JSON column `doc`,
  /// with a JSON index, is queried as `payload`, and `literalNested`, which holds the same data in the default mode
  /// under those query names. Their segments are built here, as the factory builds segments without a JSON index.
  private static void addNestedTables(MockInstanceDataManagerFactory... factories)
      throws Exception {
    Schema nested = nestedSchema("nested", "doc");
    nested.setColumnNameMode(ColumnNameMode.ALIASES_OVERRIDE);
    nested.getFieldSpecFor("map1").setAliases(List.of("map2"));
    nested.getFieldSpecFor("map2").setAliases(List.of("map1"));
    nested.getFieldSpecFor("doc").setAliases(List.of("payload"));
    Schema literalNested = nestedSchema("literalNested", "payload");
    List<GenericRow> nestedRows = new ArrayList<>();
    List<GenericRow> literalNestedRows = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      Map<String, Object> map1 = Map.of("k1", i % 5, "k2", i);
      Map<String, Object> map2 = Map.of("k1", 100 + i % 3, "k2", 200 + i);
      String doc = "{\"a\":" + i + ",\"b\":\"s" + (i % 3) + "\"}";
      GenericRow row = new GenericRow();
      row.putValue("map1", map1);
      row.putValue("map2", map2);
      row.putValue("doc", doc);
      row.putValue("ts", 1_700_000_000_000L + i);
      nestedRows.add(row);
      GenericRow literalRow = new GenericRow();
      literalRow.putValue("map1", map2);
      literalRow.putValue("map2", map1);
      literalRow.putValue("payload", doc);
      literalRow.putValue("ts", 1_700_000_000_000L + i);
      literalNestedRows.add(literalRow);
    }
    for (MockInstanceDataManagerFactory factory : factories) {
      factory.registerTable(nested, "nested_OFFLINE");
      factory.addSegment("nested_OFFLINE", buildSegment(nested, "doc", nestedRows));
      factory.registerTable(literalNested, "literalNested_OFFLINE");
      factory.addSegment("literalNested_OFFLINE", buildSegment(literalNested, "payload", literalNestedRows));
    }
  }

  private static Schema nestedSchema(String schemaName, String jsonColumn) {
    Map<String, FieldSpec> mapChildren = Map.of("key", new DimensionFieldSpec("key", FieldSpec.DataType.STRING, true),
        "value", new MetricFieldSpec("value", FieldSpec.DataType.INT));
    return new Schema.SchemaBuilder().setSchemaName(schemaName)
        .addComplex("map1", FieldSpec.DataType.MAP, mapChildren)
        .addComplex("map2", FieldSpec.DataType.MAP, mapChildren)
        .addSingleValueDimension(jsonColumn, FieldSpec.DataType.JSON)
        .addDateTime("ts", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS")
        .build();
  }

  private static ImmutableSegment buildSegment(Schema schema, String jsonColumn, List<GenericRow> rows)
      throws Exception {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(schema.getSchemaName())
        .setTimeColumnName("ts").setJsonIndexColumns(List.of(jsonColumn)).build();
    File outDir = new File(FileUtils.getTempDirectory(), "QueryNameQueryRunnerTest");
    String segmentName = schema.getSchemaName() + "_" + UUID.randomUUID();
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(outDir.getPath());
    config.setTableName(schema.getSchemaName() + "_OFFLINE");
    config.setSegmentName(segmentName);
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
    driver.build();
    return ImmutableSegmentLoader.load(new File(outDir, segmentName), ReadMode.mmap);
  }

  private static List<List<Object>> toLists(List<Object[]> rows) {
    List<List<Object>> lists = new ArrayList<>(rows.size());
    for (Object[] row : rows) {
      lists.add(Arrays.asList(row));
    }
    return lists;
  }

  /// The rows of `swapped` under the physical column names of `literal`
  private static List<GenericRow> buildLiteralRows() {
    List<GenericRow> literalRows = new ArrayList<>();
    for (GenericRow row : QueryRunnerTest.buildRows("literal_OFFLINE")) {
      GenericRow literalRow = new GenericRow();
      literalRow.putValue("col1", row.getValue("col2"));
      literalRow.putValue("col2", row.getValue("col1"));
      literalRow.putValue("amount", row.getValue("col3"));
      literalRow.putValue("ts", row.getValue("ts"));
      literalRows.add(literalRow);
    }
    return literalRows;
  }

  @AfterClass
  public void tearDown() {
    for (QueryServerEnclosure server : _servers.values()) {
      server.shutDown();
    }
    _mailboxService.shutdown();
  }

  @Test
  public void testAliasesResolveToPhysicalColumns()
      throws Exception {
    assertQuery("SELECT col1, SUM(amount) FROM swapped WHERE col2 <> 'foo' GROUP BY col1 HAVING SUM(m2) > 1 "
            + "ORDER BY col1",
        "SELECT col2, SUM(col3) FROM swapped WHERE col1 <> 'foo' GROUP BY col2 HAVING SUM(col3) > 1 ORDER BY col2",
        List.of("col1", "EXPR$1"));
  }

  @Test
  public void testPhysicalOptimizer()
      throws Exception {
    String options = "SET usePhysicalOptimizer=true; ";
    assertQuery(options + "SELECT col1, SUM(amount) FROM swapped WHERE col2 <> 'foo' GROUP BY col1",
        "SELECT col2, SUM(col3) FROM swapped WHERE col1 <> 'foo' GROUP BY col2", List.of("col1", "EXPR$1"));
    assertQuery(options + "SELECT s.col1, a.col3 FROM swapped s JOIN a ON s.col2 = a.col1",
        "SELECT s.col2, a.col3 FROM swapped s JOIN a ON s.col1 = a.col1", List.of("col1", "col3"));
  }

  @Test
  public void testHeadersKeepTheNamesAsTyped()
      throws Exception {
    // Case-insensitive, like column names in the default mode, and every alias of a column works
    assertQuery("SELECT M2, Col1, swapped.amount FROM swapped", "SELECT col3, col2, col3 FROM swapped",
        List.of("M2", "Col1", "amount"));
  }

  @Test
  public void testStarListsColumnsByDisplayName()
      throws Exception {
    // Sorted by display name
    assertQuery("SELECT * FROM swapped", "SELECT col3, col2, col1, ts FROM swapped",
        List.of("amount", "col1", "col2", "ts"));
    // NAME_AND_ALIASES shows physical names
    assertQuery("SELECT * FROM renamed", "SELECT col1, col2, col3, ts FROM renamed",
        List.of("col1", "col2", "col3", "ts"));
  }

  @Test
  public void testColumnWithoutAliasesKeepsItsName()
      throws Exception {
    assertQuery("SELECT swapped.ts, col1 FROM swapped WHERE ts > 0 ORDER BY TS",
        "SELECT swapped.ts, col2 FROM swapped WHERE ts > 0 ORDER BY ts", List.of("ts", "col1"));
  }

  @Test
  public void testNamesReplacedByAliasesAreUnknown() {
    for (String sql : List.of("SELECT col3 FROM swapped", "SELECT amount FROM a", "SELECT swapped.col3 FROM swapped",
        "SELECT col1 FROM swapped WHERE col3 > 0")) {
      // Calcite reports an unknown column either as not found or, when the select item is the name itself, as an
      // alias defined by itself
      Exception e = expectThrows(Exception.class, () -> planQuery(sql));
      assertTrue(e.getMessage().contains("not found") || e.getMessage().contains("depends on itself"),
          sql + ": " + e.getMessage());
    }
  }

  @Test
  public void testJoinsAndSubqueries()
      throws Exception {
    assertQuery("SELECT s.col1, a.col3 FROM swapped s JOIN a ON s.col2 = a.col1 WHERE s.amount > 1",
        "SELECT s.col2, a.col3 FROM swapped s JOIN a ON s.col1 = a.col1 WHERE s.col3 > 1", List.of("col1", "col3"));
    assertQuery("SELECT x, COUNT(*) FROM (SELECT col1 AS x FROM swapped WHERE amount IN (SELECT col3 FROM a)) "
            + "GROUP BY x",
        "SELECT x, COUNT(*) FROM (SELECT col2 AS x FROM swapped WHERE col3 IN (SELECT col3 FROM a)) GROUP BY x",
        List.of("x", "EXPR$1"));
  }

  /// A select alias referenced from ORDER BY or HAVING refers to the select item, even when it is also a query name.
  /// The same queries are checked on the single-stage engine by `QueryNameQueriesTest` in the broker module.
  @Test
  public void testSelectAliasReferences()
      throws Exception {
    assertQuery("SELECT col1 AS x FROM swapped ORDER BY x", "SELECT col2 AS x FROM swapped ORDER BY col2",
        List.of("x"));
    // The alias is another column's query name
    assertQuery("SELECT amount AS col2 FROM swapped ORDER BY col2", "SELECT col3 AS col2 FROM swapped ORDER BY col3",
        List.of("col2"));
    // The alias is a physical name that is not a query name
    assertQuery("SELECT col1 AS col3 FROM swapped ORDER BY col3", "SELECT col2 AS col3 FROM swapped ORDER BY col2",
        List.of("col3"));
    // The aliases undo the swap
    assertQuery("SELECT col1 AS col2, col2 AS col1 FROM swapped ORDER BY col1, col2",
        "SELECT col2 AS col2, col1 AS col1 FROM swapped ORDER BY col1, col2", List.of("col2", "col1"));
    assertQuery("SELECT col1 AS k, SUM(amount) AS s FROM swapped GROUP BY col1 HAVING s > 1 ORDER BY s, k",
        "SELECT col2 AS k, SUM(col3) AS s FROM swapped GROUP BY col2 HAVING SUM(col3) > 1 ORDER BY SUM(col3), col2",
        List.of("k", "s"));
  }

  /// Unlike the single-stage engine, a GROUP BY name that is both a select alias and a query name refers to the column,
  /// as in the default mode, unless `preferSelectAliasInGroupBy` is set.
  @Test
  public void testGroupByNameThatIsAnAliasAndAQueryName()
      throws Exception {
    String sql = "SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY col1";
    // Groups by the column queried as `col1`, so the select item `col2` is not grouped
    Exception e = expectThrows(Exception.class, () -> planQuery(sql));
    assertTrue(e.getMessage().contains("not being grouped"), e.getMessage());
    assertQuery("SET preferSelectAliasInGroupBy=true; " + sql, "SELECT col1, COUNT(*) FROM swapped GROUP BY col1",
        List.of("col1", "EXPR$1"));
  }

  @Test
  public void testNameAndAliases()
      throws Exception {
    assertQuery("SELECT name, col1, col2 FROM renamed WHERE name = 'foo'",
        "SELECT col1, col1, col2 FROM renamed WHERE col1 = 'foo'", List.of("name", "col1", "col2"));
  }

  @Test
  public void testServersReadPhysicalColumns() {
    List<String> scanColumns = new ArrayList<>();
    for (DispatchablePlanFragment fragment : planQuery("SELECT amount FROM swapped").getQueryPlan()
        .getQueryStages()) {
      collectScanColumns(fragment.getPlanFragment().getFragmentRoot(), scanColumns);
    }
    // Fields in display name order: amount (physical col3), col1 (physical col2), col2 (physical col1), ts
    assertEquals(scanColumns, List.of("col3", "col2", "col1", "ts"));
  }

  private static void collectScanColumns(PlanNode node, List<String> scanColumns) {
    if (node instanceof TableScanNode) {
      scanColumns.addAll(((TableScanNode) node).getColumns());
    }
    for (PlanNode input : node.getInputs()) {
      collectScanColumns(input, scanColumns);
    }
  }

  /// Queries where a select alias and a query name meet. Each case: the query and its expected headers, or `null` where
  /// it fails. Whatever the outcome, the query must behave on `swapped` as it does on `literal` in the default mode.
  @DataProvider
  public static Object[][] aliasCollisionQueries() {
    List<String> fails = null;
    return new Object[][]{
        // WHERE never sees select aliases: `col2` there is the column queried as `col2`; ORDER BY `col2` is the alias
        {"SELECT col1 AS col2 FROM swapped WHERE col2 <> 'foo' ORDER BY col2", List.of("col2")},
        {"SELECT SUM(amount) AS col1 FROM swapped WHERE col1 <> 'foo'", List.of("col1")},
        {"SELECT col1 AS col2 FROM swapped s WHERE s.col2 <> 'foo' ORDER BY col2", List.of("col2")},
        // A select alias is not a column in WHERE
        {"SELECT col1 AS x FROM swapped WHERE x <> 'foo'", fails},
        // The alias equals the name of a column without aliases
        {"SELECT amount AS ts FROM swapped WHERE ts > 0 ORDER BY ts", List.of("ts")},
        // The alias equals the query name of the column the select item aggregates
        {"SELECT col1, SUM(amount) AS amount FROM swapped GROUP BY col1 HAVING amount > 5 ORDER BY amount, col1",
            List.of("col1", "amount")},
        {"SELECT col1 AS amount, SUM(amount) FROM swapped GROUP BY col1 ORDER BY amount, 2",
            List.of("amount", "EXPR$1")},
        // HAVING with a name that is both a select alias and a query name
        {"SELECT col1 AS col2, COUNT(*) AS c FROM swapped GROUP BY col1 HAVING col2 <> 'foo' ORDER BY c, col2",
            List.of("col2", "c")},
        // GROUP BY a name that is both a select alias and a query name refers to the column, unless
        // preferSelectAliasInGroupBy is set
        {"SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY col1", fails},
        {"SET preferSelectAliasInGroupBy=true; SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY col1 ORDER BY 1, 2",
            List.of("col1", "EXPR$1")},
        {"SELECT UPPER(col1) AS col2, COUNT(*) FROM swapped GROUP BY col2 ORDER BY col2", fails},
        // An aggregate aliased as a grouped column
        {"SELECT col2, MAX(amount) AS col2 FROM swapped GROUP BY col2 ORDER BY col2", fails},
        // Ordinals
        {"SELECT col1, COUNT(*) FROM swapped GROUP BY 1 ORDER BY 1, 2", List.of("col1", "EXPR$1")},
        {"SELECT col2 AS col1, COUNT(*) FROM swapped GROUP BY 1 ORDER BY 1 DESC, 2", List.of("col1", "EXPR$1")},
        // Two select items with the same header, one by its query name and one by alias
        {"SELECT col1, col2 AS col1 FROM swapped ORDER BY col1", fails},
        {"SELECT col1, col2 AS col1 FROM swapped ORDER BY 1, 2", List.of("col1", "col1")},
        // An alias inside an ORDER BY expression is not replaced in the multi-stage engine: `col1` is the column
        {"SELECT amount AS col1 FROM swapped ORDER BY UPPER(col1), amount", List.of("col1")},
        // A prefixed name is a column, never a select alias
        {"SELECT swapped.col1 AS col2 FROM swapped ORDER BY swapped.col2, col2", List.of("col2")},
        {"SELECT DISTINCT col1 AS col2 FROM swapped ORDER BY col2", List.of("col2")},
        // The aliases undo the swap, with a filter on a swapped name
        {"SELECT col1 AS col2, col2 AS col1 FROM swapped WHERE col1 <> 'foo' ORDER BY col1, col2",
            List.of("col2", "col1")},
        // The alias is a physical name that is no query name; the physical name itself stays unknown
        {"SELECT amount AS col3 FROM swapped ORDER BY col3", List.of("col3")},
        {"SELECT col3 AS amount FROM swapped", fails},
        // Case-insensitive, for column names and select aliases alike
        {"SELECT amount AS COL1 FROM swapped ORDER BY col1, amount", List.of("COL1")},
        {"SELECT Col1 AS col2 FROM swapped WHERE COL2 <> 'foo' ORDER BY col2", List.of("col2")},
        // A subquery's alias is what the outer query sees
        {"SELECT col2 FROM (SELECT col1 AS col2 FROM swapped) ORDER BY col2", List.of("col2")},
        {"SELECT t.col1 AS col2, s.col2 FROM swapped s JOIN swapped t ON s.col1 = t.col1 ORDER BY 1, 2",
            List.of("col2", "col2")},
        // A window partitions by the column, not the select alias
        {"SELECT col1 AS col2, SUM(amount) OVER (PARTITION BY col2) AS s FROM swapped ORDER BY col2, s",
            List.of("col2", "s")}
    };
  }

  @Test(dataProvider = "aliasCollisionQueries")
  public void testAliasCollisionsMatchTheDefaultMode(String sql, @Nullable List<String> expectedColumns) {
    for (String options : List.of("", "SET usePhysicalOptimizer=true; ")) {
      String query = options + sql;
      List<String> errors = new ArrayList<>();
      ResultTable resultTable = runOrNull(query, errors);
      ResultTable literalResultTable = runOrNull(query.replace("swapped", "literal"), errors);
      if (expectedColumns == null) {
        // Fails the same way
        assertNull(resultTable, query);
        assertNull(literalResultTable, query);
        assertEquals(errors.get(0), errors.get(1), query);
        continue;
      }
      assertTrue(errors.isEmpty(), query + ": " + errors);
      assertEquals(List.of(resultTable.getDataSchema().getColumnNames()), expectedColumns, query);
      assertEquals(resultTable.getDataSchema(), literalResultTable.getDataSchema(), query);
      assertFalse(literalResultTable.getRows().isEmpty(), query);
      compareRowEquals(resultTable, literalResultTable.getRows(), sql.contains("ORDER BY"));
    }
  }

  @Nullable
  private ResultTable runOrNull(String sql, List<String> errors) {
    try {
      QueryDispatcher.QueryResult result = queryRunner(sql, false);
      if (result.getProcessingException() != null) {
        errors.add(String.valueOf(result.getProcessingException()));
        return null;
      }
      return result.getResultTable();
    } catch (Exception e) {
      errors.add(e.getMessage());
      return null;
    }
  }

  /// The default mode ignores aliases in the schema, as before the mode existed
  @Test
  public void testDefaultModeIgnoresAliases()
      throws Exception {
    assertQuery("SELECT col1, col2, col3 FROM ignored WHERE col2 <> 'foo' ORDER BY col1",
        "SELECT col1, col2, col3 FROM ignored WHERE col2 <> 'foo' ORDER BY col1", List.of("col1", "col2", "col3"));
    assertQuery("SELECT col1 AS col2 FROM ignored WHERE col2 <> 'foo' ORDER BY col2",
        "SELECT col1 AS col2 FROM ignored WHERE col2 <> 'foo' ORDER BY col1", List.of("col2"));
    // Same columns, in the same order, as a table without aliases
    QueryDispatcher.QueryResult star = queryRunner("SELECT * FROM ignored", false);
    QueryDispatcher.QueryResult plainStar = queryRunner("SELECT * FROM a", false);
    assertEquals(star.getResultTable().getDataSchema(), plainStar.getResultTable().getDataSchema());
    for (String sql : List.of("SELECT amount FROM ignored", "SELECT m2 FROM ignored WHERE col1 <> 'foo'")) {
      Exception e = expectThrows(Exception.class, () -> planQuery(sql));
      assertTrue(e.getMessage().contains("not found") || e.getMessage().contains("depends on itself"),
          sql + ": " + e.getMessage());
    }
  }

  /// On a case-sensitive cluster each spelling is its own query name, also through subqueries and joins, whose row
  /// types Calcite matches without the resolver; quoted names may hold spaces and dots
  @Test
  public void testCaseSensitiveQueryNames()
      throws Exception {
    QueryEnvironment queryEnvironment = _queryEnvironment;
    _queryEnvironment = _caseSensitiveQueryEnvironment;
    try {
      for (String options : List.of("", "SET usePhysicalOptimizer=true; ")) {
        assertQuery(options + "SELECT \"Name\", name, \"Order Id\", \"event.ts\" FROM special WHERE \"Order Id\" > 1",
            "SELECT col1, col2, col3, ts FROM special WHERE col3 > 1", List.of("Name", "name", "Order Id", "event.ts"));
        assertQuery(options + "SELECT name, SUM(\"Order Id\") FROM special WHERE \"Name\" <> 'foo' GROUP BY name",
            "SELECT col2, SUM(col3) FROM special WHERE col1 <> 'foo' GROUP BY col2", List.of("name", "EXPR$1"));
        assertQuery(options + "SELECT s.name, a.col3 FROM special s JOIN a ON s.\"Name\" = a.col1",
            "SELECT s.col2, a.col3 FROM special s JOIN a ON s.col1 = a.col1", List.of("name", "col3"));
      }
      // Sorted by display name, as String#compareTo orders them, through a derived table too
      assertQuery("SELECT * FROM special", "SELECT col1, col3, ts, col2 FROM special",
          List.of("Name", "Order Id", "event.ts", "name"));
      assertQuery("SELECT * FROM (SELECT * FROM special) WHERE name <> 'foo'",
          "SELECT col1, col3, ts, col2 FROM special WHERE col2 <> 'foo'",
          List.of("Name", "Order Id", "event.ts", "name"));
      assertQuery("SELECT n, \"Name\" FROM (SELECT name AS n, \"Name\" FROM special) WHERE \"Name\" <> 'foo'",
          "SELECT col2, col1 FROM special WHERE col1 <> 'foo'", List.of("n", "Name"));

      // Other spellings, and the names the aliases replace, are unknown
      for (String sql : List.of("SELECT NAME FROM special", "SELECT \"order id\" FROM special",
          "SELECT col1 FROM special", "SELECT name FROM (SELECT \"Name\" FROM special)")) {
        Exception e = expectThrows(Exception.class, () -> planQuery(sql));
        assertTrue(e.getMessage().contains("not found") || e.getMessage().contains("depends on itself"),
            sql + ": " + e.getMessage());
      }
    } finally {
      _queryEnvironment = queryEnvironment;
    }
  }

  /// If a case-sensitive cluster is made case-insensitive, each exact spelling still resolves and other spellings fail
  /// as ambiguous instead of picking a column
  @Test
  public void testCaseSensitiveQueryNamesOnACaseInsensitiveCluster()
      throws Exception {
    assertQuery("SELECT \"Name\", name, \"order id\" FROM special", "SELECT col1, col2, col3 FROM special",
        List.of("Name", "name", "order id"));
    Exception e = expectThrows(Exception.class, () -> planQuery("SELECT NAME FROM special"));
    assertTrue(e.getMessage().contains("ambiguous"), e.getMessage());
  }

  /// Queries reading the columns that `*`, `TABLE` or a set operation copies from a table resolving aliases, by their
  /// query names. Calcite names the copied columns after their display names only, so without the query names the
  /// copy carries, the second query would compare `col2` with the `col1` of the same row of the outer query.
  @DataProvider
  public static Object[][] queryNamesThroughStar() {
    String namesOfCol1 = "SELECT col2 FROM renamed WHERE col2 IN (SELECT col1 FROM renamed)";
    return new Object[][]{
        {"SELECT name FROM (SELECT * FROM renamed)", "SELECT col1 FROM renamed", List.of("name")},
        {"SELECT col2 FROM renamed r WHERE col2 IN (SELECT name FROM (SELECT * FROM renamed))", namesOfCol1,
            List.of("col2")},
        {"SELECT col2 FROM renamed WHERE col2 IN (SELECT name FROM (TABLE renamed))", namesOfCol1, List.of("col2")},
        {"SELECT col2 FROM renamed WHERE col2 IN (SELECT name FROM (SELECT * FROM renamed) TABLESAMPLE BERNOULLI(100))",
            namesOfCol1, List.of("col2")},
        {"WITH t AS (SELECT * FROM renamed) SELECT name FROM t", "SELECT col1 FROM renamed", List.of("name")},
        {"SELECT r.col2 FROM renamed r JOIN (SELECT * FROM renamed) d ON r.name = d.name",
            "SELECT r.col2 FROM renamed r JOIN renamed d ON r.col1 = d.col1", List.of("col2")},
        {"SELECT name FROM (SELECT d.* FROM renamed d)", "SELECT col1 FROM renamed", List.of("name")},
        {"SELECT name FROM (SELECT * FROM (SELECT * FROM renamed))", "SELECT col1 FROM renamed", List.of("name")},
        {"SELECT name FROM (SELECT * FROM renamed UNION ALL SELECT * FROM renamed)",
            "SELECT col1 FROM renamed UNION ALL SELECT col1 FROM renamed", List.of("name")},
        {"SELECT name FROM (SELECT * FROM renamed EXCEPT SELECT * FROM renamed WHERE col3 > 1)",
            "SELECT col1 FROM (SELECT * FROM renamed EXCEPT SELECT * FROM renamed WHERE col3 > 1)", List.of("name")},
        // Names ignore case on this cluster
        {"SELECT NAME FROM (SELECT * FROM renamed)", "SELECT col1 FROM renamed", List.of("NAME")},
        // `m2` is a query name of the column displayed as `amount`
        {"SELECT m2 FROM (SELECT * FROM swapped)", "SELECT col3 FROM swapped", List.of("m2")},
        // When `*` copies two columns with the query name `name`, it refers to the first one, as `col1` does
        {"SELECT name, col1 FROM (SELECT * FROM renamed r JOIN renamed s ON r.col2 = s.col2 AND r.col1 <> s.col1)",
            "SELECT r.col1, r.col1 FROM renamed r JOIN renamed s ON r.col2 = s.col2 AND r.col1 <> s.col1",
            List.of("name", "col1")},
        // Items grouped by ordinal keep the name the query wrote
        {"SELECT name, COUNT(*) FROM (SELECT * FROM renamed) GROUP BY 1",
            "SELECT col1, COUNT(*) FROM renamed GROUP BY col1", List.of("name", "EXPR$1")},
        // Nothing reads the columns by name
        {"SELECT COUNT(*) FROM (SELECT * FROM renamed)", "SELECT COUNT(*) FROM renamed", List.of("EXPR$0")}
    };
  }

  @Test(dataProvider = "queryNamesThroughStar")
  public void testQueryNamesThroughStar(String sql, String physicalSql, List<String> expectedColumns)
      throws Exception {
    assertQuery(sql, physicalSql, expectedColumns);
  }

  /// A field name comes before a query name, and a name that matches several columns only ignoring case is ambiguous,
  /// as it is on a table
  @Test
  public void testQueryNamesThroughStarWithAColumnOfTheSameName()
      throws Exception {
    assertQuery("SELECT name, NAME FROM (SELECT *, col2 AS NAME FROM renamed)", "SELECT col1, col2 FROM renamed",
        List.of("name", "NAME"));
    Exception e =
        expectThrows(Exception.class, () -> planQuery("SELECT Name FROM (SELECT *, col2 AS NAME FROM renamed)"));
    assertTrue(e.getMessage().contains("ambiguous"), e.getMessage());
  }

  /// `PIVOT` and `UNPIVOT` keep the columns they do not use under their display names only, and find the columns they
  /// use by the names the query wrote
  @Test
  public void testPivotRejectedOnQueryNames()
      throws Exception {
    for (String sql : List.of(
        "SELECT col2 FROM renamed WHERE col2 IN (SELECT name FROM renamed PIVOT (COUNT(*) AS c FOR col3 IN (1 AS x)))",
        "SELECT * FROM (SELECT * FROM renamed) PIVOT (COUNT(*) AS c FOR col3 IN (1 AS x, 2 AS y))",
        "SELECT * FROM swapped PIVOT (SUM(m2) AS s FOR col1 IN ('foo' AS x))",
        "SELECT * FROM renamed UNPIVOT (v FOR k IN (col1, col2))")) {
      Exception e = expectThrows(Exception.class, () -> planQuery(sql));
      assertTrue(e.getMessage().contains("is not supported on a table whose schema resolves aliases"),
          sql + ": " + e.getMessage());
    }
    // The columns selected in a subquery first
    assertQuery("SELECT name, x_c FROM (SELECT name, col3 FROM renamed) PIVOT (COUNT(*) AS c FOR col3 IN (1 AS x))",
        "SELECT col1, COUNT(CASE WHEN col3 = 1 THEN 1 END) FROM renamed GROUP BY col1", List.of("name", "x_c"));
    // The default mode
    planQuery("SELECT * FROM a PIVOT (COUNT(*) AS c FOR col3 IN (1 AS x, 2 AS y))");
  }

  /// The physical optimizer maps the distribution of a set op input by position, whatever its row type
  @Test
  public void testSetOpsWithPhysicalOptimizer()
      throws Exception {
    for (String setOp : List.of("UNION", "INTERSECT", "EXCEPT")) {
      assertQuery("SET usePhysicalOptimizer=true; SELECT * FROM renamed " + setOp + " SELECT * FROM renamed",
          "SELECT col1, col2, col3, ts FROM renamed " + setOp + " SELECT col1, col2, col3, ts FROM renamed",
          List.of("col1", "col2", "col3", "ts"));
      assertQuery("SET usePhysicalOptimizer=true; SELECT name FROM renamed " + setOp + " SELECT col1 FROM a",
          "SELECT col1 FROM renamed " + setOp + " SELECT col1 FROM a", List.of("name"));
    }
  }

  @Test
  public void testStarAllowedWhereItKeepsQueryNames()
      throws Exception {
    // Outermost query
    assertQuery("SELECT * FROM renamed UNION ALL SELECT * FROM renamed",
        "SELECT col1, col2, col3, ts FROM renamed UNION ALL SELECT col1, col2, col3, ts FROM renamed",
        List.of("col1", "col2", "col3", "ts"));
    // Columns listed by name keep the names the query wrote
    assertQuery("SELECT name FROM (SELECT name, col2 FROM renamed)", "SELECT col1 FROM renamed", List.of("name"));
    // `*` of a subquery that lists its columns, read by IN
    assertQuery("SELECT col2 FROM renamed WHERE col1 IN (SELECT * FROM (SELECT name FROM renamed WHERE name <> 'foo'))",
        "SELECT col2 FROM renamed WHERE col1 IN (SELECT col1 FROM renamed WHERE col1 <> 'foo')", List.of("col2"));
    // `*` of a table in the default mode, joined with a table resolving aliases
    assertQuery("SELECT d.col1 FROM renamed r JOIN (SELECT a.* FROM a) d ON r.name = d.col1",
        "SELECT d.col1 FROM renamed r JOIN (SELECT a.* FROM a) d ON r.col1 = d.col1", List.of("col1"));
    // Every column of `special` has a single query name, its display name, on this case-insensitive cluster: `Name`
    // and `name` are ambiguous there
    assertQuery("SELECT \"Order Id\" FROM (SELECT * FROM special)", "SELECT col3 FROM special", List.of("Order Id"));
    // The default mode
    assertQuery("SELECT col1 FROM (SELECT * FROM ignored)", "SELECT col1 FROM ignored", List.of("col1"));
  }

  /// Calcite groups by the `SELECT` item itself for an ordinal and qualifies it with its field name, which would name
  /// the item after the display name of the column: `name` would be `col1`, and the subquery would compare `col2` with
  /// the `col1` of the same row of the outer query. H2 does not group by ordinal.
  @Test
  public void testItemsGroupedByOrdinalKeepTheirQueryNames()
      throws Exception {
    assertQuery("SELECT name, COUNT(*) FROM renamed GROUP BY 1", "SELECT col1, COUNT(*) FROM renamed GROUP BY col1",
        List.of("name", "EXPR$1"));
    assertQuery("SELECT m2, COUNT(*) FROM swapped GROUP BY 1", "SELECT col3, COUNT(*) FROM swapped GROUP BY col3",
        List.of("m2", "EXPR$1"));
    assertQuery("SELECT s.m2, col1 FROM swapped s GROUP BY 1, 2",
        "SELECT s.col3, col2 FROM swapped s GROUP BY s.col3, col2", List.of("m2", "col1"));
    assertQuery("SELECT col2 FROM renamed r WHERE col2 IN (SELECT name FROM (SELECT r2.name, COUNT(*) FROM renamed r2 "
            + "GROUP BY 1))", "SELECT col2 FROM renamed WHERE col2 IN (SELECT col1 FROM renamed)", List.of("col2"));
  }

  /// Servers parse the filter arguments of the theta sketch functions against physical column names, so with the swap
  /// `col1 = 'foo'` would filter on the column queried as `col2`
  @Test
  public void testThetaSketchRejectedOnTableResolvingQueryNames() {
    for (String sql : List.of(
        "SELECT DISTINCTCOUNTTHETASKETCH(col2, '', 'col1 = ''foo''', 'SET_UNION($1)') FROM swapped",
        "SELECT col1, DISTINCTCOUNTRAWTHETASKETCH(col2, '', 'col1 = ''foo''', '$1') FROM swapped GROUP BY col1",
        "SELECT DISTINCTCOUNTTHETASKETCH(a.col2) FROM a JOIN swapped ON a.col1 = swapped.col1")) {
      Exception e = expectThrows(Exception.class, () -> planQuery(sql));
      assertTrue(e.getMessage().contains("THETASKETCH is not supported on table: swapped with column name mode: "
          + "ALIASES_OVERRIDE"), sql + ": " + e.getMessage());
    }
    // Still allowed in the default mode
    planQuery("SELECT DISTINCTCOUNTTHETASKETCH(col2, '', 'col1 = ''foo''', 'SET_UNION($1)') FROM a");
  }

  /// A mode this version does not know would resolve as the default mode, which reads the other column when aliases
  /// swap two names
  @Test
  public void testUnrecognizedColumnNameModeRejected() {
    Exception e = expectThrows(Exception.class, () -> planQuery("SELECT col1 FROM future"));
    assertTrue(e.getMessage().contains("Unrecognized column name mode: SOME_FUTURE_MODE of table: future"),
        e.getMessage());
  }

  /// MAP keys, JSON functions and a filter served by the JSON index, through query names: each query must return on
  /// `nested` what it returns on `literalNested` in the default mode, with the same headers
  @DataProvider
  public static Object[][] nestedQueries() {
    return new Object[][]{
        {"SELECT map1['k1'], map2['k2'] FROM nested ORDER BY map2['k2']"},
        {"SELECT map2['k2'] FROM nested WHERE map1['k1'] > 100 ORDER BY map2['k2']"},
        {"SELECT map1['k1'], COUNT(*), SUM(map2['k2']) FROM nested GROUP BY map1['k1'] ORDER BY map1['k1']"},
        {"SELECT jsonExtractScalar(payload, '$.a', 'INT') AS a FROM nested "
            + "WHERE jsonExtractScalar(payload, '$.b', 'STRING') = 's1' ORDER BY a"},
        {"SELECT jsonExtractScalar(payload, '$.b', 'STRING') AS b, COUNT(*) FROM nested GROUP BY 1 ORDER BY 1"},
        // Needs the JSON index, which only the physical column `doc` has
        {"SELECT map2['k2'] FROM nested WHERE JSON_MATCH(payload, '\"$.a\" > 14') ORDER BY map2['k2']"},
        {"SELECT COUNT(*) FROM nested WHERE JSON_MATCH(payload, '\"$.b\" = ''s2''') AND map2['k1'] = 102"}
    };
  }

  @Test(dataProvider = "nestedQueries")
  public void testNestedColumns(String sql) {
    for (String options : List.of("", "SET usePhysicalOptimizer=true; ")) {
      QueryDispatcher.QueryResult result = queryRunner(options + sql, false);
      QueryDispatcher.QueryResult expected =
          queryRunner(options + sql.replace("FROM nested", "FROM literalNested"), false);
      assertNull(result.getProcessingException(), options + sql);
      assertNull(expected.getProcessingException(), options + sql);
      assertEquals(result.getResultTable().getDataSchema(), expected.getResultTable().getDataSchema(), options + sql);
      assertFalse(expected.getResultTable().getRows().isEmpty(), options + sql);
      assertEquals(toLists(result.getResultTable().getRows()), toLists(expected.getResultTable().getRows()),
          options + sql);
    }
  }

  private void assertQuery(String sql, String physicalSql, List<String> expectedColumns)
      throws Exception {
    QueryDispatcher.QueryResult result = queryRunner(sql, false);
    assertNull(result.getProcessingException(), sql);
    assertEquals(List.of(result.getResultTable().getDataSchema().getColumnNames()), expectedColumns, sql);
    compareRowEquals(result.getResultTable(), queryH2(physicalSql));
  }
}
