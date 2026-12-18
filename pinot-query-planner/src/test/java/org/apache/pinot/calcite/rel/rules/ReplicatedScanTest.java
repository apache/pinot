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
package org.apache.pinot.calcite.rel.rules;

import java.util.List;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pinot.common.config.provider.StaticTableCache;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.planner.rules.DefaultRuleSetCustomizer;
import org.apache.pinot.query.planner.rules.PinotRuleSet;
import org.apache.pinot.query.planner.spi.RuleSetCustomizer;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests for the plans that depend on which rows of a replicated table each worker holds, see [ReplicatedScan].
public class ReplicatedScanTest extends QueryEnvironmentTestBase {
  private static final String LOCAL_JOIN =
      "SELECT /*+ joinOptions(left_distribution_type='local', right_distribution_type='local') */ ";

  @Test
  public void testUnnest() {
    compile(_queryEnvironment, LOCAL_JOIN + "a.col2, r.x FROM a JOIN (SELECT e.col1, u.x "
        + "FROM e /*+ tableOptions(is_replicated='true') */ CROSS JOIN UNNEST(e.mcol1) AS u(x)) r ON a.col1 = r.col1");
    // Each worker computes the array to expand on its own
    assertRejected(_queryEnvironment, LOCAL_JOIN + "a.col2, r.y FROM a JOIN (SELECT e.col1, u.y FROM e "
            + "/*+ tableOptions(is_replicated='true') */ CROSS JOIN UNNEST(e.mcol1, ARRAY[RAND()]) AS u(x, y)) r "
            + "ON a.col1 = r.col1",
        "Cannot tell which rows of table: default.e each worker holds");
  }

  @Test
  public void testOperatorWithUnknownEffect() {
    // Without the rule the LIMIT has no exchange below it, so it stays in the stage that scans the table
    RuleSetCustomizer removeRule = (phase, rules) -> rules.remove(PinotSortExchangeNodeInsertRule.INSTANCE);
    QueryEnvironment environment = new QueryEnvironment(QueryEnvironment.configBuilder().from(getConfig())
        .ruleSet(new PinotRuleSet(List.of(new DefaultRuleSetCustomizer(), removeRule)))
        .build());
    assertRejected(environment, LOCAL_JOIN + "a.col2, r.col1 FROM a JOIN (SELECT col1 "
            + "FROM b /*+ tableOptions(is_replicated='true') */ LIMIT 10) r ON a.col1 = r.col1",
        "Cannot tell which rows of table: default.b each worker holds");
  }

  @Test
  public void testServerNameColumn() {
    assertRejected(newDimEnvironment(), LOCAL_JOIN + "h.name, o.server_name FROM hybriddim h JOIN (SELECT id, "
            + "$hostName AS server_name FROM offlinedim /*+ tableOptions(is_replicated='true') */) o ON h.id = o.id",
        "Cannot tell which rows of table: default.offlinedim each worker holds");
  }

  @Test
  public void testDistinctWithCaseInsensitiveTableNames() {
    QueryEnvironment environment = newDimEnvironment();
    // Each worker computes the distinct values alone
    compile(environment, LOCAL_JOIN + "h.name, o.id FROM hybriddim h JOIN (SELECT DISTINCT id "
        + "FROM offlinedim /*+ tableOptions(is_replicated='true') */) o ON h.id = o.id");
    // Each worker queries the two parts of a hybrid table separately, so the distinct values need another stage
    assertRejected(environment, LOCAL_JOIN + "o.name, h.id FROM offlinedim o JOIN (SELECT DISTINCT id "
            + "FROM hybriddim /*+ tableOptions(is_replicated='true') */) h ON o.id = h.id",
        "Cannot send the rows of table: default.hybriddim to PinotLogicalAggregate");
  }

  /// An environment without a worker manager, like a controller's, only compiles the query, so it accepts a plan that
  /// cannot be dispatched.
  @Test
  public void testWithoutWorkerManager() {
    String query = "SELECT col1 FROM b /*+ tableOptions(is_replicated='true') */";
    assertRejected(_queryEnvironment, query, "Cannot send the rows of table: default.b to the broker");
    QueryEnvironment environment = new QueryEnvironment(QueryEnvironment.configBuilder().from(getConfig())
        .workerManager(null)
        .build());
    compile(environment, query);
    compile(environment, "SET usePhysicalOptimizer=true; " + query);
  }

  /// Returns an environment with case-insensitive names over the hybrid table `HybridDim` and the offline table
  /// `OfflineDim`. Their schemas have the built-in virtual columns.
  private QueryEnvironment newDimEnvironment() {
    List<TableConfig> tableConfigs = List.of(
        new TableConfigBuilder(TableType.OFFLINE).setTableName("HybridDim").build(),
        new TableConfigBuilder(TableType.REALTIME).setTableName("HybridDim").build(),
        new TableConfigBuilder(TableType.OFFLINE).setTableName("OfflineDim").build()
    );
    List<Schema> schemas = List.of(createSchema("HybridDim"), createSchema("OfflineDim"));
    return new QueryEnvironment(QueryEnvironment.configBuilder().from(getConfig())
        .tableCache(new StaticTableCache(tableConfigs, schemas, List.of(), true))
        .isCaseSensitive(false)
        .build());
  }

  private static Schema createSchema(String tableName) {
    return new Schema.SchemaBuilder()
        .setSchemaName(tableName)
        .addSingleValueDimension("id", FieldSpec.DataType.INT)
        .addSingleValueDimension("name", FieldSpec.DataType.STRING)
        .build();
  }

  private QueryEnvironment.Config getConfig() {
    try (QueryEnvironment.CompiledQuery compiledQuery = _queryEnvironment.compile("SELECT 1")) {
      return compiledQuery.getPlannerContext().getEnvConfig();
    }
  }

  private static void compile(QueryEnvironment environment, String query) {
    environment.compile(query).close();
  }

  private static void assertRejected(QueryEnvironment environment, String query, String expectedMessage) {
    Throwable rootCause =
        ExceptionUtils.getRootCause(expectThrows(Exception.class, () -> compile(environment, query)));
    assertEquals(rootCause.getClass(), IllegalArgumentException.class);
    assertTrue(rootCause.getMessage().startsWith(expectedMessage), rootCause.getMessage());
  }
}
