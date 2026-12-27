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
package org.apache.pinot.query.planner.physical;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.MatchNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.ReceiverSpec;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class PinotDispatchPlannerTest extends QueryEnvironmentTestBase {

  @Test
  public void testHasNonEmptyReplicatedLeafAllNull() {
    DispatchablePlanMetadata metadata = new DispatchablePlanMetadata();
    assertFalse(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(Map.of(0, metadata)));
  }

  @Test
  public void testHasNonEmptyReplicatedLeafEmptyLists() {
    DispatchablePlanMetadata metadata = new DispatchablePlanMetadata();
    metadata.setReplicatedSegments(Map.of("t", new SegmentsToQuery(List.of())));
    assertFalse(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(Map.of(0, metadata)));
  }

  @Test
  public void testHasNonEmptyReplicatedLeafNonEmpty() {
    DispatchablePlanMetadata metadata = new DispatchablePlanMetadata();
    metadata.setReplicatedSegments(Map.of("t", new SegmentsToQuery(List.of("seg1"))));
    assertTrue(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(Map.of(0, metadata)));
  }

  @Test
  public void testHasNonEmptyReplicatedLeafOptionalSegmentsOnly() {
    DispatchablePlanMetadata metadata = new DispatchablePlanMetadata();
    metadata.setReplicatedSegments(Map.of("t", new SegmentsToQuery(List.of(), List.of("seg1"))));
    assertTrue(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(Map.of(0, metadata)));
  }

  @Test
  public void testHasNonEmptyReplicatedLeafMixed() {
    DispatchablePlanMetadata metadataNullSegments = new DispatchablePlanMetadata();
    DispatchablePlanMetadata metadataNonEmpty = new DispatchablePlanMetadata();
    metadataNonEmpty.setReplicatedSegments(Map.of("t", new SegmentsToQuery(List.of("seg1"))));
    Map<Integer, DispatchablePlanMetadata> metadataMap = Map.of(0, metadataNullSegments, 1, metadataNonEmpty);
    assertTrue(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(metadataMap));
  }

  @Test
  public void testHasNonEmptyReplicatedLeafEmptyMap() {
    assertFalse(PinotDispatchPlanner.hasNonEmptyReplicatedLeaf(Map.of()));
  }

  @Test
  public void testRewriteReduceStageSetAllNodeStageIdsToZero() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SELECT COUNT(*) FROM a WHERE ts < 0");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);
    PlanNode root = fragmentMap.get(0).getPlanFragment().getFragmentRoot();
    assertAllStageIdsAreZero(root);
  }

  @Test
  public void testRewriteReduceStageWithEmptyWorkerMetadataListIsNoOp() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SELECT COUNT(*) FROM a WHERE ts < 0");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    fragmentMap.get(0).getWorkerMetadataList().clear();
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);
    assertTrue(fragmentMap.get(0).getWorkerMetadataList().isEmpty());
  }

  @Test
  public void testRewriteReduceStageStripsMailboxInfos() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SELECT COUNT(*) FROM a WHERE ts < 0 LIMIT 1");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    assertTrue(fragmentMap.get(0).getWorkerMetadataList().get(0).getMailboxInfosMap().containsKey(1));

    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);
    assertTrue(fragmentMap.get(0).getWorkerMetadataList().get(0).getMailboxInfosMap().isEmpty());
  }

  @Test
  public void testRewriteReduceStageWithJoinInlinesAllBranches() {
    DispatchableSubPlan subPlan =
        _queryEnvironment.planQuery("SELECT COUNT(*) FROM a JOIN b ON a.col1 = b.col1 WHERE a.ts < 0");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);
    PlanNode root = fragmentMap.get(0).getPlanFragment().getFragmentRoot();
    assertAllStageIdsAreZero(root);
  }

  /// `WorkerManager` walks the plan twice (leaves first, then intermediate stages), and with a spool the same
  /// `PlanFragment` is a child of every receiver that reads it. Sharing one visited set across both passes would leave
  /// a spooled intermediate fragment with no workers: the leaf pass visits it and skips it as a non-leaf, then the
  /// intermediate pass skips it as visited.
  @Test
  public void testSpooledIntermediateStageGetsWorkers() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SET useSpools=true; "
        + "WITH mySpool AS (SELECT col1, SUM(col3) AS s FROM a GROUP BY col1) "
        + "SELECT 1 FROM mySpool AS a1 JOIN b ON a1.col1 = b.col1 JOIN mySpool AS a2 ON a2.col1 = b.col1");

    // The spool is only useful if some fragment really is read by more than one receiver.
    assertTrue(hasMultiReceiverSend(subPlan), "Query did not produce a spool: " + subPlan.getQueryStageMap().keySet());
    for (Map.Entry<Integer, DispatchablePlanFragment> entry : subPlan.getQueryStageMap().entrySet()) {
      assertFalse(entry.getValue().getWorkerMetadataList().isEmpty(), "No worker for stage: " + entry.getKey());
    }
  }

  /// Both arms join the scans of a and b with the sides swapped. `on` shares both scans between the two joins. Each
  /// join then reads, as its build input, the spool that feeds the probe input of the other one, which is a circular
  /// wait. `auto` can share one of the scans, which is safe, but must refuse the second one.
  @Test
  public void testAutoSpoolsRejectCircularWaitBetweenJoins() {
    String query = "SELECT COUNT(*) FROM a JOIN b ON a.col1 = b.col1 "
        + "UNION ALL SELECT COUNT(*) FROM b JOIN a ON b.col1 = a.col1";
    assertEquals(countMultiReceiverSends(_queryEnvironment.planQuery("SET useSpools='on'; " + query)), 2,
        "Expected 'on' to share both scans, otherwise this test does not exercise the guard");
    assertEquals(countMultiReceiverSends(_queryEnvironment.planQuery("SET useSpools='auto'; " + query)), 1);
  }

  /// Two independent subqueries draw two independent 10% samples with `RAND()`. Calcite produces two equal leaf
  /// stages, and sharing them would give both subqueries the same sample. No mode may share them.
  @Test
  public void testStagesWithVolatileFunctionsAreNotShared() {
    String sample = "(SELECT col1 FROM a WHERE %s ORDER BY col1 LIMIT 1000)";
    String query = "SELECT x.c, y.c FROM (SELECT COUNT(*) AS c FROM " + sample + ") x "
        + "JOIN (SELECT MAX(col1) AS c FROM " + sample + ") y ON TRUE";
    String deterministic = String.format(query, "col3 > 10", "col3 > 10");
    assertEquals(countMultiReceiverSends(_queryEnvironment.planQuery("SET useSpools='on'; " + deterministic)), 1,
        "Expected the deterministic query to share its scan, otherwise this test does not exercise the check");
    String random = String.format(query, "RAND() < 0.1", "RAND() < 0.1");
    for (String mode : List.of("on", "auto")) {
      assertEquals(countMultiReceiverSends(_queryEnvironment.planQuery("SET useSpools='" + mode + "'; " + random)), 0,
          "Mode " + mode + " shared a stage that calls RAND()");
    }
  }

  /// The same check for `MATCH_RECOGNIZE`: a `DEFINE` condition that calls `RAND()` draws its own values in each
  /// subquery, so the two equal Match stages must not be shared. The scans below them hold no volatile call and can be.
  @Test
  public void testMatchRecognizeStagesWithVolatileFunctionsAreNotShared() {
    String matches = "(SELECT mno FROM a MATCH_RECOGNIZE (PARTITION BY col1 ORDER BY ts "
        + "MEASURES MATCH_NUMBER() AS mno PATTERN (A B+) DEFINE B AS %s) ORDER BY mno LIMIT 1000)";
    String query = "SELECT x.c, y.c FROM (SELECT COUNT(*) AS c FROM " + matches + ") x "
        + "JOIN (SELECT MAX(mno) AS c FROM " + matches + ") y ON TRUE";
    String deterministic = String.format(query, "B.col3 > 10", "B.col3 > 10");
    assertEquals(countSharedMatchStages(_queryEnvironment.planQuery("SET useSpools='on'; " + deterministic)), 1,
        "Expected the deterministic query to share its Match stage, otherwise this test does not exercise the check");
    String random = String.format(query, "RAND() < 0.5", "RAND() < 0.5");
    for (String mode : List.of("on", "auto")) {
      assertEquals(countSharedMatchStages(_queryEnvironment.planQuery("SET useSpools='" + mode + "'; " + random)), 0,
          "Mode " + mode + " shared a MATCH_RECOGNIZE stage that calls RAND()");
    }
  }

  private static int countSharedMatchStages(DispatchableSubPlan subPlan) {
    int count = 0;
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && ((MailboxSendNode) root).isMultiSend() && stageContainsMatch(root)) {
        count++;
      }
    }
    return count;
  }

  private static boolean stageContainsMatch(PlanNode node) {
    if (node instanceof MatchNode) {
      return true;
    }
    if (node instanceof MailboxReceiveNode) {
      return false;
    }
    for (PlanNode input : node.getInputs()) {
      if (stageContainsMatch(input)) {
        return true;
      }
    }
    return false;
  }

  /// Two joins read the same scan of c. The first join pairs c with a partitioned table (4 workers) and the second one
  /// with d (2 workers). A replicated leaf takes its workers from the stage that receives its rows, so it cannot feed
  /// both joins: with 2 workers, the joins read duplicate or missing rows. No mode may share a replicated leaf. The
  /// same query without the replicated hint must still share the scan of c.
  @Test
  public void testReplicatedLeafStagesAreNotShared() {
    String query = "SELECT /*+ joinOptions(left_distribution_type='local', right_distribution_type='local') */ "
        + "a.col1, x.col2 FROM a /*+ tableOptions(partition_function='hashcode', partition_key='col2', "
        + "partition_size='4') */ JOIN c %1$s AS x ON a.col2 = x.col2 "
        + "UNION ALL SELECT /*+ joinOptions(left_distribution_type='local', right_distribution_type='local') */ "
        + "d.col1, y.col2 FROM d JOIN c %1$s AS y ON d.col2 = y.col2";
    String notReplicated = String.format(query, "");
    assertEquals(countMultiReceiverSends(_queryEnvironment.planQuery("SET useSpools='on'; " + notReplicated)), 1,
        "Expected the query to share the scan of c, otherwise this test does not exercise the check");
    String replicated = String.format(query, "/*+ tableOptions(is_replicated='true') */");
    for (String mode : List.of("on", "auto")) {
      DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SET useSpools='" + mode + "'; " + replicated);
      assertEquals(countMultiReceiverSends(subPlan), 0, "Mode " + mode + " shared a replicated leaf stage");
      assertEquals(assertReplicatedLeavesMatchTheirReceiver(subPlan, "c"), 2);
    }
  }

  /// The stage that joins a with the replicated table c is read twice, through a common table expression. Sharing that
  /// stage is correct, because the replicated leaf below it keeps a single receiver. Only the replicated leaf itself
  /// must not be shared.
  @Test
  public void testStagesAboveAReplicatedLeafAreShared() {
    String query = "SET useSpools='on'; WITH j AS (SELECT /*+ joinOptions(left_distribution_type='local', "
        + "right_distribution_type='local') */ a.col1, SUM(a.col3) AS s FROM a "
        + "JOIN c /*+ tableOptions(is_replicated='true') */ AS x ON a.col2 = x.col2 GROUP BY a.col1) "
        + "SELECT 1 FROM j AS j1 JOIN b ON j1.col1 = b.col1 JOIN j AS j2 ON j2.col1 = b.col1";
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery(query);
    assertTrue(hasMultiReceiverSend(subPlan), "The stages above the replicated leaf were not shared");
    assertEquals(assertReplicatedLeavesMatchTheirReceiver(subPlan, "c"), 1);
  }

  /// Asserts that every stage that scans `tableName` sends to a single receiver with the same number of workers, and
  /// returns the number of these stages.
  private static int assertReplicatedLeavesMatchTheirReceiver(DispatchableSubPlan subPlan, String tableName) {
    int numLeaves = 0;
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      if (tableName.equals(fragment.getTableName())) {
        MailboxSendNode root = (MailboxSendNode) fragment.getPlanFragment().getFragmentRoot();
        assertFalse(root.isMultiSend(), "A replicated leaf sends to more than one stage");
        DispatchablePlanFragment receiver = subPlan.getQueryStageMap().get(root.getReceiverStageId());
        assertEquals(fragment.getWorkerMetadataList().size(), receiver.getWorkerMetadataList().size(),
            "The replicated leaf and its receiver must have the same number of workers");
        numLeaves++;
      }
    }
    return numLeaves;
  }

  /// The two scans of `a` read different columns (col2 and col3), so they only share a stage through column masks. The
  /// test servers support receiver specs, so the leader scans the union of the columns and each receiver reads its own
  /// columns.
  @Test
  public void testScansWithDifferentColumnsAreSharedWithColumnMasks() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SET useSpools='on'; "
        + "SELECT a1.col2, a2.col3 FROM a AS a1 JOIN b ON a1.col1 = b.col1 JOIN a AS a2 ON a2.col1 = b.col1");
    MailboxSendNode spool = null;
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && ((MailboxSendNode) root).isMultiSend()) {
        assertNull(spool, "Expected a single spool");
        spool = (MailboxSendNode) root;
      }
    }
    assertNotNull(spool, "Query did not produce a spool: " + subPlan.getQueryStageMap().keySet());
    assertFalse(spool.hasUniformReceivers());
    List<String> spoolColumns = List.of(spool.getDataSchema().getColumnNames());
    assertTrue(spoolColumns.containsAll(List.of("col1", "col2", "col3")), "Spool columns: " + spoolColumns);
    for (int receiverStageId : spool.getReceiverStageIds()) {
      List<Integer> columnMask = spool.getReceiverSpec(receiverStageId).columnMask();
      assertNotNull(columnMask, "Receiver " + receiverStageId + " reads every column: " + spoolColumns);
      assertEquals(columnMask.size(), 2, "Receiver " + receiverStageId + " reads " + columnMask);
    }
  }

  /// Two filtered scans of the same table that output different columns. The leader keeps its filter and outputs the
  /// columns of both stages, and each receiver gets the columns that its receive node expects.
  @Test
  public void testFilteredScansWithDifferentColumnsWidenTheLeader() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SET useSpools='on'; "
        + "SELECT a1.u, a2.col3 FROM (SELECT col1, UPPER(col2) AS u FROM a WHERE ts > 0) AS a1 "
        + "JOIN b ON a1.col1 = b.col1 "
        + "JOIN (SELECT col1, col3 FROM a WHERE ts > 0) AS a2 ON a2.col1 = b.col1");
    assertEquals(countMultiReceiverSends(subPlan), 1, "Expected the two scans of a to share a spool");
    MailboxSendNode spool = null;
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && ((MailboxSendNode) root).isMultiSend()) {
        spool = (MailboxSendNode) root;
      }
    }
    assertNotNull(spool);

    // The leader is still a project over a filtered scan, and it scans the columns of both stages.
    PlanNode node = spool.getInputs().get(0);
    assertTrue(node instanceof ProjectNode, "Leader input: " + node);
    boolean filtered = false;
    while (!(node instanceof TableScanNode)) {
      filtered |= node instanceof FilterNode;
      node = node.getInputs().get(0);
    }
    assertTrue(filtered, "The leader lost its filter");
    assertTrue(((TableScanNode) node).getColumns().containsAll(List.of("col1", "col2", "col3", "ts")),
        "Scan columns: " + ((TableScanNode) node).getColumns());

    // Neither stage outputs every column of the leader, so both receivers read through a mask.
    for (int receiverStageId : spool.getReceiverStageIds()) {
      ReceiverSpec spec = spool.getReceiverSpec(receiverStageId);
      assertNotNull(spec.columnMask(), "Receiver " + receiverStageId + " reads every column");
      MailboxReceiveNode receive = findReceive(
          subPlan.getQueryStageMap().get(receiverStageId).getPlanFragment().getFragmentRoot(), spool.getStageId());
      assertNotNull(receive, "Stage " + receiverStageId + " does not read the spool");
      assertEquals(spec.receiverSchema(spool.getDataSchema()), receive.getDataSchema(),
          "Receiver " + receiverStageId + " reads other columns than it expects");
    }
  }

  @Nullable
  private static MailboxReceiveNode findReceive(PlanNode node, int senderStageId) {
    if (node instanceof MailboxReceiveNode && ((MailboxReceiveNode) node).getSenderStageId() == senderStageId) {
      return (MailboxReceiveNode) node;
    }
    for (PlanNode input : node.getInputs()) {
      MailboxReceiveNode receive = findReceive(input, senderStageId);
      if (receive != null) {
        return receive;
      }
    }
    return null;
  }

  /// During a rolling upgrade some servers do not advertise the capability. The planner must then not share the two
  /// scans, because a server that does not know column masks would send every column to every receiver.
  @Test
  public void testScansWithDifferentColumnsAreNotSharedWithoutTheCapability() {
    QueryEnvironment queryEnvironment = getQueryEnvironment(3, 1, 2, TABLE_SCHEMAS, SERVER1_SEGMENTS,
        SERVER2_SEGMENTS, PARTITIONED_SEGMENTS_MAP, routingManager -> {
          RoutingManager spy = spy(routingManager);
          doReturn(0).when(spy).getMinServerCapabilityRevision(any());
          return spy;
        });
    DispatchableSubPlan subPlan = queryEnvironment.planQuery("SET useSpools='on'; "
        + "SELECT a1.col2, a2.col3 FROM a AS a1 JOIN b ON a1.col1 = b.col1 JOIN a AS a2 ON a2.col1 = b.col1");
    assertEquals(countMultiReceiverSends(subPlan), 0);
  }

  /// When every leaf is empty, the broker inlines the leaf stages into the reduce stage. A spool sends more columns
  /// than each receiver reads, so the inlined input must keep only the columns of the receiver.
  @Test
  public void testRewriteReduceStageKeepsTheColumnsOfMaskedReceivers() {
    DispatchableSubPlan subPlan = _queryEnvironment.planQuery("SET useSpools='on'; "
        + "SELECT a1.col2, a2.col3 FROM a AS a1 JOIN b ON a1.col1 = b.col1 JOIN a AS a2 ON a2.col1 = b.col1 "
        + "WHERE a1.ts < 0 AND a2.ts < 0 AND b.ts < 0");
    assertEquals(countMultiReceiverSends(subPlan), 1, "Expected the two scans of a to share a spool");
    Map<Integer, DispatchablePlanFragment> fragmentMap = new HashMap<>(subPlan.getQueryStageMap());
    PinotDispatchPlanner.rewriteReduceStageForEmptyLeaves(fragmentMap);
    PlanNode root = fragmentMap.get(0).getPlanFragment().getFragmentRoot();
    assertInputsMatchTheirConsumers(root);
  }

  /// Checks that every join outputs the columns of its inputs, and that every project reads columns of its input with
  /// the types it declares.
  private static void assertInputsMatchTheirConsumers(PlanNode node) {
    if (node instanceof JoinNode && ((JoinNode) node).getJoinType() == JoinRelType.INNER) {
      int numInputColumns = 0;
      for (PlanNode input : node.getInputs()) {
        numInputColumns += input.getDataSchema().size();
      }
      assertEquals(numInputColumns, node.getDataSchema().size(), "Join columns do not match its inputs: " + node);
    }
    if (node instanceof ProjectNode) {
      DataSchema inputSchema = node.getInputs().get(0).getDataSchema();
      List<RexExpression> projects = ((ProjectNode) node).getProjects();
      for (int i = 0; i < projects.size(); i++) {
        if (projects.get(i) instanceof RexExpression.InputRef) {
          int index = ((RexExpression.InputRef) projects.get(i)).getIndex();
          assertTrue(index < inputSchema.size(), "Project reads column " + index + " of " + inputSchema);
          assertEquals(inputSchema.getColumnDataType(index), node.getDataSchema().getColumnDataType(i),
              "Project column " + i + " reads a column of another type");
        }
      }
    }
    for (PlanNode input : node.getInputs()) {
      assertInputsMatchTheirConsumers(input);
    }
  }

  private static int countMultiReceiverSends(DispatchableSubPlan subPlan) {
    int count = 0;
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && ((MailboxSendNode) root).isMultiSend()) {
        count++;
      }
    }
    return count;
  }

  private static boolean hasMultiReceiverSend(DispatchableSubPlan subPlan) {
    for (DispatchablePlanFragment fragment : subPlan.getQueryStageMap().values()) {
      PlanNode root = fragment.getPlanFragment().getFragmentRoot();
      if (root instanceof MailboxSendNode && ((MailboxSendNode) root).isMultiSend()) {
        return true;
      }
    }
    return false;
  }

  private static void assertAllStageIdsAreZero(PlanNode node) {
    assertEquals(node.getStageId(), 0);
    for (PlanNode input : node.getInputs()) {
      assertAllStageIdsAreZero(input);
    }
  }
}
