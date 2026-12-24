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
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.QueryServerEnclosure;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.routing.QueryServerInstance;
import org.apache.pinot.query.service.dispatch.QueryDispatcher;
import org.apache.pinot.query.testutils.MockInstanceDataManagerFactory;
import org.apache.pinot.query.testutils.QueryTestUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


/// Compares the results of queries with and without the `DeduplicateJoinInputs` planner rule.
///
/// The tables have duplicate rows in the same segment, across segments and across servers, and nulls in every column
/// that the queries use. The tables `p` and `q` are partitioned by `k` across the servers, for the colocated join.
public class DeduplicateJoinInputsRunnerTest extends QueryRunnerTestBase {
  private static final String USE_RULE = "SET usePlannerRules='DeduplicateJoinInputs'; ";
  private static final int NUM_ROWS = 120;

  @BeforeClass
  public void setUp()
      throws Exception {
    MockInstanceDataManagerFactory factory1 = new MockInstanceDataManagerFactory("server1");
    MockInstanceDataManagerFactory factory2 = new MockInstanceDataManagerFactory("server2");
    for (String table : List.of("a", "b", "p", "q")) {
      Schema schema = new Schema.SchemaBuilder().setSchemaName(table)
          .addSingleValueDimension("k", FieldSpec.DataType.INT)
          .addSingleValueDimension("s", FieldSpec.DataType.STRING)
          .addSingleValueDimension("d", FieldSpec.DataType.DOUBLE)
          .addSingleValueDimension("t", FieldSpec.DataType.LONG)
          .addDateTime("ts", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
          .setEnableColumnBasedNullHandling(true)
          .build();
      String tableNameWithType = table + "_OFFLINE";
      boolean partitioned = table.equals("p") || table.equals("q");
      int seed = table.equals("a") || table.equals("p") ? 1 : 2;
      List<List<GenericRow>> segments = List.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
      for (int i = 0; i < NUM_ROWS; i++) {
        // Few distinct values, so that most rows are duplicates
        Integer k = i % 11 == 0 ? null : i * seed % 7;
        GenericRow row = new GenericRow();
        row.putValue("k", k);
        row.putValue("s", i % 13 == 0 ? null : "s" + i % (2 + seed));
        row.putValue("d", i % 17 == 0 ? null : i % 3 / 2.0);
        row.putValue("t", i % 19 == 0 ? null : (long) (i % 5) * seed);
        row.putValue("ts", TimeUnit.DAYS.toMillis(19_000));
        // The first two segments are on the first server
        segments.get(partitioned ? (k == null || k % 2 == 0 ? 0 : 2) : i % 3).add(row);
      }
      factory1.registerTable(schema, tableNameWithType);
      factory2.registerTable(schema, tableNameWithType);
      factory1.addSegment(tableNameWithType, segments.get(0));
      if (!partitioned) {
        factory1.addSegment(tableNameWithType, segments.get(1));
      }
      factory2.addSegment(tableNameWithType, segments.get(2));
    }

    _reducerHostname = "localhost";
    _reducerPort = QueryTestUtils.getAvailablePort();
    Map<String, Object> reducerConfig = new HashMap<>();
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_HOSTNAME, _reducerHostname);
    reducerConfig.put(MultiStageQueryRunner.KEY_OF_QUERY_RUNNER_PORT, _reducerPort);
    _mailboxService = new MailboxService(_reducerHostname, _reducerPort, InstanceType.BROKER,
        new PinotConfiguration(reducerConfig), null, null, "Broker_localhost");
    _mailboxService.start();

    QueryServerEnclosure server1 = new QueryServerEnclosure(factory1);
    server1.start();
    QueryServerEnclosure server2 = new QueryServerEnclosure(factory2);
    server2.start();
    int port1 = server1.getPort();
    int port2 = server2.getPort();
    _servers.put(new QueryServerInstance("Server_localhost_" + port1, "localhost", port1, port1), server1);
    _servers.put(new QueryServerInstance("Server_localhost_" + port2, "localhost", port2, port2), server2);
    _queryEnvironment = QueryEnvironmentTestBase.getQueryEnvironment(_reducerPort, port1, port2,
        factory1.getRegisteredSchemaMap(), factory1.buildTableSegmentNameMap(), factory2.buildTableSegmentNameMap(),
        null);
  }

  @AfterClass
  public void tearDown() {
    for (QueryServerEnclosure server : _servers.values()) {
      server.shutDown();
    }
    _mailboxService.shutdown();
  }

  @DataProvider
  public Object[][] queries() {
    return new Object[][]{
        {"SELECT COUNT(DISTINCT a.s) FROM a JOIN b ON a.k = b.k"},
        {"SELECT a.t, COUNT(DISTINCT a.k), COUNT(DISTINCT b.s) FROM a JOIN b ON a.k = b.k GROUP BY a.t"},
        {"SELECT a.s, MIN(b.d), MAX(a.t) FROM a JOIN b ON a.k = b.k GROUP BY a.s"},
        {"SELECT a.s, SUM(DISTINCT b.d), AVG(DISTINCT b.d) FROM a JOIN b ON a.k = b.k GROUP BY a.s"},
        {"SELECT a.t, MINSTRING(a.s), MAXSTRING(b.s) FROM a JOIN b ON a.k = b.k GROUP BY a.t"},
        {"SELECT a.t, DISTINCTCOUNT(b.s), DISTINCTCOUNTBITMAP(b.k), DISTINCTCOUNTHLL(b.s) FROM a JOIN b ON a.k = b.k "
            + "GROUP BY a.t"},
        {"SELECT a.t, DISTINCTCOUNTSMARTHLL(b.s), DISTINCTCOUNTSMARTHLLPLUS(b.s), DISTINCTCOUNTSMARTULL(b.s) "
            + "FROM a JOIN b ON a.k = b.k GROUP BY a.t"},
        // The threshold makes the smart functions use a sketch
        {"SELECT DISTINCTCOUNTSMARTHLL(b.s, 'threshold=2'), DISTINCTCOUNTSMARTHLLPLUS(b.s, 'threshold=2'), "
            + "DISTINCTCOUNTSMARTULL(b.s, 'threshold=2') FROM a JOIN b ON a.k = b.k"},
        {"SELECT a.t, DISTINCTCOUNTHLLPLUS(b.s), DISTINCTCOUNTULL(b.s), DISTINCTCOUNTCPCSKETCH(b.s), "
            + "DISTINCTCOUNTTHETASKETCH(b.s) FROM a JOIN b ON a.k = b.k GROUP BY a.t"},
        {"SELECT a.t, DISTINCTSUM(b.d), DISTINCTAVG(b.d) FROM a JOIN b ON a.k = b.k GROUP BY a.t"},
        // Above a join, Pinot only supports this function without GROUP BY and for numeric columns
        {"SELECT DISTINCTCOUNTOFFHEAP(b.k) FROM a JOIN b ON a.k = b.k"},
        {"SET autoRewriteAggregationType=true; SELECT MAX(a.s), MIN(b.s), MAX(b.t) FROM a JOIN b ON a.k = b.k"},
        {"SELECT DISTINCT a.k, a.s, b.s FROM a JOIN b ON a.k = b.k"},
        {"SELECT a.s, COUNT(DISTINCT a.k) FROM a JOIN b ON a.k = b.k AND b.t - a.t BETWEEN -1 AND 1 GROUP BY a.s"},
        {"SELECT a.s, COUNT(DISTINCT a.k + b.k) FROM a JOIN b ON a.t > b.t GROUP BY a.s"},
        {"SELECT a.s, COUNT(DISTINCT a.k) FROM a CROSS JOIN b GROUP BY a.s"},
        {"SELECT a.s, COUNT(DISTINCT a.k) FROM a CROSS JOIN b WHERE b.k > 1000 GROUP BY a.s"},
        {"SELECT a.s, COUNT(DISTINCT a.k) FILTER (WHERE b.d > 0.4), MAX(b.t) FROM a JOIN b ON a.k = b.k "
            + "GROUP BY a.s"},
        {"SELECT a.s, b.s, COUNT(DISTINCT a.k) FROM a JOIN b ON a.k = b.k GROUP BY GROUPING SETS ((a.s), (b.s), ())"},
        {"SELECT a.k, COUNT(DISTINCT b.s) FROM a JOIN b ON a.k = b.k WHERE a.k = 3 GROUP BY a.k"},
        {"SELECT a.s, COUNT(DISTINCT p.s), MAX(b.t) FROM a JOIN b ON a.k = b.k JOIN p ON b.t = p.t GROUP BY a.s"},
        // The rows stay in place, so there are duplicates left across servers
        {"SELECT /*+ joinOptions(left_distribution_type='random', right_distribution_type='broadcast') */ a.s, "
            + "COUNT(DISTINCT a.k), MAX(b.d) FROM a JOIN b ON a.k = b.k GROUP BY a.s"},
        {"SELECT /*+ joinOptions(left_distribution_type='hash', right_distribution_type='hash') */ a.s, "
            + "COUNT(DISTINCT b.s) FROM a JOIN b ON a.k = b.k GROUP BY a.s"},
        {"SELECT /*+ joinOptions(is_colocated_by_join_keys='true') */ p.s, COUNT(DISTINCT p.k), COUNT(DISTINCT q.s) "
            + "FROM p JOIN q ON p.k = q.k GROUP BY p.s"}
    };
  }

  @Test(dataProvider = "queries")
  public void testSameResults(String sql) {
    for (boolean nullHandling : List.of(false, true)) {
      String query = "SET enableNullHandling=" + nullHandling + "; " + sql;
      assertFalse(hasDeduplication(query), query);
      assertTrue(hasDeduplication(USE_RULE + query), query);
      assertEquals(rows(USE_RULE + query), rows(query), query);
    }
  }

  /// All the columns of the join are group keys. Calcite takes the grouped inputs as unique, so it would remove the
  /// `DISTINCT` if the rule applied here, and the duplicates that are left across servers would reach the result.
  @Test
  public void testDistinctOverPartialDeduplication() {
    String sql = "SELECT /*+ joinOptions(left_distribution_type='random', right_distribution_type='broadcast') */ "
        + "DISTINCT a.k, a.s, b.k, b.s FROM a JOIN b ON a.k = b.k";
    assertEquals(rows(USE_RULE + sql), rows(sql));
  }

  /// The user aggregate has one group and stays under the limit, so without the error the result would be wrong and
  /// only `numGroupsLimitReached` would show it.
  @Test
  public void testFailsWhenDeduplicationReachesNumGroupsLimit() {
    String sql = "SET numGroupsLimit=3; SELECT COUNT(DISTINCT a.k) FROM a JOIN b ON a.k = b.k AND a.t <= b.t";
    assertNull(queryRunner(sql, false).getProcessingException());
    // The query option does not turn the error off
    for (String option : List.of("", "SET errorOnNumGroupsLimit=false; ")) {
      QueryDispatcher.QueryResult result = queryRunner(USE_RULE + option + sql, false);
      assertNotNull(result.getProcessingException());
      assertTrue(result.getProcessingException().getMessage().contains("NUM_GROUPS_LIMIT has been reached"),
          result.getProcessingException().getMessage());
    }
  }

  private List<String> rows(String sql) {
    QueryDispatcher.QueryResult result = queryRunner(sql, false);
    assertNull(result.getProcessingException(), sql);
    ResultTable resultTable = result.getResultTable();
    List<String> rows = new ArrayList<>();
    for (Object[] row : resultTable.getRows()) {
      rows.add(Arrays.toString(row));
    }
    rows.sort(null);
    return rows;
  }

  private boolean hasDeduplication(String sql) {
    for (DispatchablePlanFragment stage : planQuery(sql).getQueryPlan().getQueryStageMap().values()) {
      if (hasDeduplication(stage.getPlanFragment().getFragmentRoot())) {
        return true;
      }
    }
    return false;
  }

  private static boolean hasDeduplication(@Nullable PlanNode node) {
    if (node instanceof AggregateNode && node.getNodeHint().getHintOptions().toString()
        .contains("error_on_num_groups_limit")) {
      return true;
    }
    return node != null && node.getInputs().stream().anyMatch(DeduplicateJoinInputsRunnerTest::hasDeduplication);
  }
}
