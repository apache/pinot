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
package org.apache.pinot.query.runtime.plan.server;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.query.mailbox.MailboxService;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.routing.StageMetadata;
import org.apache.pinot.query.routing.WorkerMetadata;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


/// Verifies how the leaf stage builds its server requests: the request ID allocation for leaf workers sharing a
/// server, and the requests of a hybrid table.
public class ServerPlanRequestUtilsTest {
  private static final String LEAF_QUERY = "SELECT col FROM testTable WHERE col > 5";

  @Test
  public void testLeafRequestIdsPreserveTableTypeAndSeparateLocalWorkers() {
    var workers = List.of(new WorkerMetadata(11, Map.of()), new WorkerMetadata(37, Map.of()));
    long offline = 4321L << 16;
    for (long base : List.of(offline, offline + 1)) {
      assertEquals(ServerPlanRequestUtils.localLeafRequestId(base, 11, workers), base);
      assertEquals(ServerPlanRequestUtils.localLeafRequestId(base, 37, workers), base + 2);
      assertEquals(ServerPlanRequestUtils.localLeafRequestId(base, 37, List.of(workers.get(1))), base);
    }
  }

  /// A server that has both table types of a hybrid table gets one request per table type, and each request holds
  /// only its side of the time boundary. Requests built again from the same query must be the same: with the
  /// REALTIME side left on the given query, the next OFFLINE request would hold both sides and match no row.
  @Test
  public void testHybridTableRequestsCanBeBuiltAgainFromTheSameQuery() {
    OpChainExecutionContext context = hybridTableContext(TableType.OFFLINE, TableType.REALTIME);
    InstanceDataManager instanceDataManager = mock(InstanceDataManager.class);
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(LEAF_QUERY);
    PinotQuery givenQuery = new PinotQuery(pinotQuery);

    Expression offlineFilter = CalciteSqlParser.compileToExpression("col > 5 AND ts <= '100'");
    Expression realtimeFilter = CalciteSqlParser.compileToExpression("col > 5 AND ts > '100'");
    for (int i = 0; i < 2; i++) {
      List<InstanceRequest> requests =
          ServerPlanRequestUtils.constructServerQueryRequests(context, pinotQuery, instanceDataManager);
      assertEquals(requests.size(), 2);
      PinotQuery offlineQuery = requests.get(0).getQuery().getPinotQuery();
      assertEquals(offlineQuery.getDataSource().getTableName(), "testTable_OFFLINE");
      assertEquals(offlineQuery.getFilterExpression(), offlineFilter);
      PinotQuery realtimeQuery = requests.get(1).getQuery().getPinotQuery();
      assertEquals(realtimeQuery.getDataSource().getTableName(), "testTable_REALTIME");
      assertEquals(realtimeQuery.getFilterExpression(), realtimeFilter);
      assertEquals(pinotQuery, givenQuery);
    }
  }

  /// A server that has only one table type of a hybrid table gets one request, with that side of the time boundary.
  /// The given query must stay as it was here too, so a request built from it again gets the boundary only once.
  @Test(dataProvider = "tableTypes")
  public void testSingleTableTypeRequestCanBeBuiltAgainFromTheSameQuery(TableType tableType, String timeFilter) {
    OpChainExecutionContext context = hybridTableContext(tableType);
    InstanceDataManager instanceDataManager = mock(InstanceDataManager.class);
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(LEAF_QUERY);
    PinotQuery givenQuery = new PinotQuery(pinotQuery);

    Expression filter = CalciteSqlParser.compileToExpression("col > 5 AND " + timeFilter);
    for (int i = 0; i < 2; i++) {
      List<InstanceRequest> requests =
          ServerPlanRequestUtils.constructServerQueryRequests(context, pinotQuery, instanceDataManager);
      assertEquals(requests.size(), 1);
      PinotQuery query = requests.get(0).getQuery().getPinotQuery();
      assertEquals(query.getDataSource().getTableName(), "testTable_" + tableType);
      assertEquals(query.getFilterExpression(), filter);
      assertEquals(pinotQuery, givenQuery);
    }
  }

  @DataProvider(name = "tableTypes")
  public Object[][] tableTypes() {
    return new Object[][]{{TableType.OFFLINE, "ts <= '100'"}, {TableType.REALTIME, "ts > '100'"}};
  }

  /// Returns the context of a leaf worker of the hybrid table `testTable`, with time boundary `ts = 100`, that has
  /// the given table types. The worker has no segment, so the requests are built without the table data manager.
  private static OpChainExecutionContext hybridTableContext(TableType... tableTypes) {
    MailboxService mailboxService = mock(MailboxService.class);
    when(mailboxService.getHostname()).thenReturn("localhost");
    when(mailboxService.getPort()).thenReturn(8000);
    Map<String, SegmentsToQuery> tableSegmentsMap = new HashMap<>();
    for (TableType tableType : tableTypes) {
      tableSegmentsMap.put(tableType.name(), new SegmentsToQuery(List.of()));
    }
    WorkerMetadata workerMetadata = new WorkerMetadata(0, Map.of());
    workerMetadata.setTableSegmentsMap(tableSegmentsMap);
    StageMetadata stageMetadata = new StageMetadata(1, List.of(workerMetadata),
        Map.of(DispatchablePlanFragment.TABLE_NAME_KEY, "testTable",
            DispatchablePlanFragment.TIME_BOUNDARY_COLUMN_KEY, "ts",
            DispatchablePlanFragment.TIME_BOUNDARY_VALUE_KEY, "100"));
    long deadlineMs = System.currentTimeMillis() + 60_000;
    return new OpChainExecutionContext(mailboxService, 123L, "cid", deadlineMs, deadlineMs, "broker", Map.of(),
        stageMetadata, workerMetadata, null, false, false);
  }
}
