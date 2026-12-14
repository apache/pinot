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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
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
public class QueryNameQueryRunnerTest extends QueryRunnerTestBase {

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
    Map<String, Schema> schemas = Map.of("swapped", swapped, "renamed", renamed, "a", plain);

    MockInstanceDataManagerFactory factory1 = new MockInstanceDataManagerFactory("server1");
    MockInstanceDataManagerFactory factory2 = new MockInstanceDataManagerFactory("server2");
    for (Map.Entry<String, Schema> entry : schemas.entrySet()) {
      String tableNameWithType = entry.getKey() + "_OFFLINE";
      factory1.registerTable(entry.getValue(), tableNameWithType);
      factory2.registerTable(entry.getValue(), tableNameWithType);
      factory1.addSegment(tableNameWithType, QueryRunnerTest.buildRows(tableNameWithType));
      factory2.addSegment(tableNameWithType, QueryRunnerTest.buildRows(tableNameWithType));
    }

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
  }

  /// [QueryRunnerTest#SCHEMA_BUILDER] returns the same instance every time, so it must not be modified
  private static Schema copySchema(String schemaName)
      throws Exception {
    Schema schema = Schema.fromString(QueryRunnerTest.SCHEMA_BUILDER.build().toSingleLineJsonString());
    schema.setSchemaName(schemaName);
    return schema;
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

  private void assertQuery(String sql, String physicalSql, List<String> expectedColumns)
      throws Exception {
    QueryDispatcher.QueryResult result = queryRunner(sql, false);
    assertNull(result.getProcessingException(), sql);
    assertEquals(List.of(result.getResultTable().getDataSchema().getColumnNames()), expectedColumns, sql);
    compareRowEquals(result.getResultTable(), queryH2(physicalSql));
  }
}
