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
package org.apache.pinot.query.planner.validation;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.EnrichedJoinNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.MvAggregateNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.SortNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.planner.plannode.UnnestNode;
import org.apache.pinot.query.planner.plannode.ValueNode;
import org.apache.pinot.spi.exception.QueryException;
import org.testng.annotations.Test;

import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class ArrayToMvValidationVisitorTest {
  private static final List<RexExpression.FunctionCall> COUNT =
      List.of(new RexExpression.FunctionCall(ColumnDataType.LONG, "COUNT", List.of()));

  private static PlanNode input(ColumnDataType... types) {
    String[] names = new String[types.length];
    for (int i = 0; i < types.length; i++) {
      names[i] = "c" + i;
    }
    return new ValueNode(1, new DataSchema(names, types), PlanNode.NodeHint.EMPTY, List.of(), List.of());
  }

  private static DataSchema output(ColumnDataType... keyTypes) {
    String[] names = new String[keyTypes.length + 1];
    ColumnDataType[] types = new ColumnDataType[keyTypes.length + 1];
    for (int i = 0; i < keyTypes.length; i++) {
      names[i] = "k" + i;
      types[i] = keyTypes[i];
    }
    names[keyTypes.length] = "cnt";
    types[keyTypes.length] = ColumnDataType.LONG;
    return new DataSchema(names, types);
  }

  private static MvAggregateNode mvAggregate(PlanNode input, DataSchema output, List<Integer> mvKeyIndexes,
      List<RexExpression.FunctionCall> aggCalls) {
    List<Integer> groupKeys = new ArrayList<>();
    for (int i = 0; i < output.size() - 1; i++) {
      groupKeys.add(i);
    }
    return new MvAggregateNode(1, output, PlanNode.NodeHint.EMPTY, List.of(input), aggCalls, List.of(-1), groupKeys,
        AggregateNode.AggType.LEAF, false, null, 0, mvKeyIndexes);
  }

  /// Validates `node` as the root of a fragment of a plan with the MV aggregate. The fragment scans a table when
  /// `isIntermediateStage` is not set.
  private static void validate(PlanNode node, boolean isIntermediateStage) {
    ArrayToMvValidationVisitor.validate(node, !isIntermediateStage, true);
  }

  /// As [#validate], for a plan without the MV aggregate.
  private static void validateWithoutMvAggregate(PlanNode node, boolean isIntermediateStage) {
    ArrayToMvValidationVisitor.validate(node, !isIntermediateStage, false);
  }

  private static AggregateNode aggregate(PlanNode input, DataSchema output, List<Integer> groupKeys) {
    return new AggregateNode(1, output, PlanNode.NodeHint.EMPTY, List.of(input), COUNT, List.of(-1), groupKeys,
        AggregateNode.AggType.DIRECT, false, null, 0);
  }

  @Test
  public void testValidMvAggregate() {
    PlanNode input = input(ColumnDataType.STRING_ARRAY, ColumnDataType.INT);
    MvAggregateNode node =
        mvAggregate(input, output(ColumnDataType.STRING, ColumnDataType.INT), List.of(0), COUNT);
    validate(node, false);
    validate(node, true);
  }

  @Test
  public void testMvKeyThatIsNotAnArrayInTheInputIsAPlannerBug() {
    MvAggregateNode node =
        mvAggregate(input(ColumnDataType.STRING), output(ColumnDataType.STRING), List.of(0), COUNT);
    assertThrows(IllegalStateException.class, () -> validate(node, false));
    assertThrows(IllegalStateException.class, () -> validate(node, true));
  }

  @Test
  public void testMvKeyThatIsAnArrayInTheOutputIsAPlannerBug() {
    MvAggregateNode node =
        mvAggregate(input(ColumnDataType.STRING_ARRAY), output(ColumnDataType.STRING_ARRAY), List.of(0), COUNT);
    assertThrows(IllegalStateException.class, () -> validate(node, true));
  }

  @Test
  public void testArraySvKeyOfAnMvAggregateFails() {
    PlanNode input = input(ColumnDataType.STRING_ARRAY, ColumnDataType.LONG_ARRAY);
    MvAggregateNode node =
        mvAggregate(input, output(ColumnDataType.STRING, ColumnDataType.LONG_ARRAY), List.of(0), COUNT);
    QueryException e = expectThrows(QueryException.class, () -> validate(node, false));
    assertTrue(e.getMessage().contains("Use ARRAY_TO_MV() to group by multi-value column"), e.getMessage());
    assertTrue(e.getMessage().endsWith(ArrayToMvValidationVisitor.SUPPORTED_USES), e.getMessage());
  }

  @Test
  public void testArrayToMvInAggCallOfAnIntermediateMvAggregateFails() {
    RexExpression.FunctionCall sumOfArrayToMv = new RexExpression.FunctionCall(ColumnDataType.LONG, "SUM",
        List.of(new RexExpression.FunctionCall(ColumnDataType.LONG, "ARRAY_TO_MV",
            List.of(new RexExpression.InputRef(1)))));
    PlanNode input = input(ColumnDataType.STRING_ARRAY, ColumnDataType.LONG_ARRAY);
    MvAggregateNode node = mvAggregate(input, output(ColumnDataType.STRING), List.of(0), List.of(sumOfArrayToMv));
    validate(node, false);
    QueryException e = expectThrows(QueryException.class, () -> validate(node, true));
    assertTrue(e.getMessage().endsWith(ArrayToMvValidationVisitor.SUPPORTED_USES), e.getMessage());
  }

  @Test
  public void testArrayGroupKeyFailsOnlyInTheIntermediateStage() {
    // In the leaf stage, as before the MV aggregate, the array key is not checked: the FINAL aggregate fails, except
    // with the hint is_partitioned_by_group_by_keys
    AggregateNode node = new AggregateNode(1, output(ColumnDataType.STRING_ARRAY), PlanNode.NodeHint.EMPTY,
        List.of(input(ColumnDataType.STRING_ARRAY)), COUNT, List.of(-1), List.of(0), AggregateNode.AggType.LEAF,
        false, null, 0);
    validate(node, false);
    validateWithoutMvAggregate(node, false);
    for (boolean planHasMvAggregate : new boolean[]{true, false}) {
      QueryException e = expectThrows(QueryException.class,
          () -> ArrayToMvValidationVisitor.validate(node, false, planHasMvAggregate));
      assertTrue(e.getMessage().contains("in the intermediate stage"), e.getMessage());
      assertTrue(e.getMessage().contains("Use ARRAY_TO_MV() to group by multi-value column"), e.getMessage());
      assertTrue(e.getMessage().endsWith(ArrayToMvValidationVisitor.SUPPORTED_USES), e.getMessage());
    }
  }

  @Test
  public void testPlanWithoutMvAggregateKeepsTheArrayGroupKeyCheckFromBeforeMvAggregate() {
    // GROUP BY c1, an array, above a node with the columns (c0, c1). The check from before the MV aggregate reads the
    // output schema at the input position of the key, 1, which is the COUNT column. So it misses the key, and the
    // query runs today.
    AggregateNode aboveTwoColumns = aggregate(input(ColumnDataType.INT, ColumnDataType.STRING_ARRAY),
        output(ColumnDataType.STRING_ARRAY), List.of(1));
    validateWithoutMvAggregate(aboveTwoColumns, true);
    // The input position of the key is past the end of the output schema.
    AggregateNode aboveThreeColumns =
        aggregate(input(ColumnDataType.INT, ColumnDataType.INT, ColumnDataType.STRING_ARRAY),
            output(ColumnDataType.STRING_ARRAY), List.of(2));
    validateWithoutMvAggregate(aboveThreeColumns, true);
    // GROUP BY c0, c1: the output column at position 1 is the array key, so the check finds it.
    AggregateNode twoKeys = aggregate(input(ColumnDataType.INT, ColumnDataType.STRING_ARRAY),
        output(ColumnDataType.INT, ColumnDataType.STRING_ARRAY), List.of(0, 1));
    expectThrows(QueryException.class, () -> validateWithoutMvAggregate(twoKeys, true));

    // No query that runs today has a plan with the MV aggregate, so that plan has the complete check.
    for (AggregateNode node : List.of(aboveTwoColumns, aboveThreeColumns, twoKeys)) {
      QueryException e = expectThrows(QueryException.class, () -> validate(node, true));
      assertTrue(e.getMessage().contains("Multi-valued column found as a grouping key in AGGREGATE"), e.getMessage());
    }
  }

  @Test
  public void testArrayGroupKeyAboveAnUnnestInALeafFragment() {
    // GROUP BY c0, an array, above an UNNEST in a fragment that scans a table. The aggregate runs above the leaf
    // boundary. The check from before the MV aggregate does not run in a fragment that scans a table.
    DataSchema scanSchema = new DataSchema(new String[]{"c0", "c1"},
        new ColumnDataType[]{ColumnDataType.STRING_ARRAY, ColumnDataType.INT_ARRAY});
    PlanNode scan = new TableScanNode(1, scanSchema, PlanNode.NodeHint.EMPTY, List.of(), "t", List.of("c0", "c1"));
    DataSchema unnestSchema = new DataSchema(new String[]{"c0", "c1", "e"},
        new ColumnDataType[]{ColumnDataType.STRING_ARRAY, ColumnDataType.INT_ARRAY, ColumnDataType.INT});
    PlanNode unnest = new UnnestNode(1, unnestSchema, PlanNode.NodeHint.EMPTY, List.of(scan),
        List.of(new RexExpression.InputRef(1)), List.of("e"), false, null);
    AggregateNode node = aggregate(unnest, output(ColumnDataType.STRING_ARRAY), List.of(0));
    ArrayToMvValidationVisitor.validate(node, true, false);
    QueryException e = expectThrows(QueryException.class, () -> ArrayToMvValidationVisitor.validate(node, true, true));
    assertTrue(e.getMessage().contains("Multi-valued column found as a grouping key in AGGREGATE"), e.getMessage());
  }

  @Test
  public void testLeafAggregateDoesNotVisitItsProject() {
    // GROUP BY LOWER(ARRAY_TO_MV(c0)) in the leaf stage: the single-stage engine evaluates LOWER(mv).
    RexExpression lowerOfArrayToMv = new RexExpression.FunctionCall(ColumnDataType.STRING, "LOWER",
        List.of(new RexExpression.FunctionCall(ColumnDataType.STRING, "ARRAY_TO_MV",
            List.of(new RexExpression.InputRef(0)))));
    ProjectNode project = new ProjectNode(1, new DataSchema(new String[]{"k"}, new ColumnDataType[]{
        ColumnDataType.STRING}), PlanNode.NodeHint.EMPTY, List.of(input(ColumnDataType.STRING_ARRAY)),
        List.of(lowerOfArrayToMv));
    AggregateNode node = new AggregateNode(1, output(ColumnDataType.STRING), PlanNode.NodeHint.EMPTY,
        List.of(project), COUNT, List.of(-1), List.of(0), AggregateNode.AggType.LEAF, false, null, 0);
    validate(node, false);
    QueryException e = expectThrows(QueryException.class, () -> validate(node, true));
    assertTrue(e.getMessage().startsWith("ARRAY_TO_MV found in PROJECT in the intermediate stage"), e.getMessage());
  }

  // ARRAY_TO_MV(expr) IN (subquery): the key Project under a dynamic-filter semi-join.

  private static final String KEY_SHAPE_ERROR = "In ARRAY_TO_MV(expr) IN (subquery), the left side must be exactly "
      + "ARRAY_TO_MV(expr)";
  private static final String SHAPE_ERROR = "In ARRAY_TO_MV(expr) IN (subquery), the IN must be ANDed with the other "
      + "WHERE conditions on one table scan";
  private static final String PROJECT_ERROR = "CROSS JOIN UNNEST";
  private static final String SHARED_KEY_ERROR = "left side of more than one IN subquery";

  /// The scan columns: c0 STRING, c1 STRING_ARRAY, c2 STRING_ARRAY, c3 STRING.
  private static TableScanNode scan() {
    DataSchema schema = new DataSchema(new String[]{"c0", "c1", "c2", "c3"}, new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING_ARRAY, ColumnDataType.STRING_ARRAY, ColumnDataType.STRING});
    return new TableScanNode(1, schema, PlanNode.NodeHint.EMPTY, List.of(), "t", List.of("c0", "c1", "c2", "c3"));
  }

  private static RexExpression ref(int index) {
    return new RexExpression.InputRef(index);
  }

  private static RexExpression call(String functionName, RexExpression... operands) {
    return new RexExpression.FunctionCall(ColumnDataType.STRING, functionName, List.of(operands));
  }

  private static RexExpression arrayToMv(int index) {
    return call("ARRAY_TO_MV", ref(index));
  }

  private static ProjectNode project(PlanNode input, RexExpression... projects) {
    String[] names = new String[projects.length];
    ColumnDataType[] types = new ColumnDataType[projects.length];
    for (int i = 0; i < projects.length; i++) {
      names[i] = "p" + i;
      types[i] = ColumnDataType.STRING;
    }
    return new ProjectNode(1, new DataSchema(names, types), PlanNode.NodeHint.EMPTY, List.of(input),
        List.of(projects));
  }

  private static FilterNode filter(PlanNode input, RexExpression condition) {
    return new FilterNode(1, input.getDataSchema(), PlanNode.NodeHint.EMPTY, List.of(input), condition);
  }

  private static MailboxReceiveNode subquery(RelDistribution.Type distributionType,
      PinotRelExchangeType exchangeType) {
    DataSchema schema = new DataSchema(new String[]{"s0"}, new ColumnDataType[]{ColumnDataType.STRING});
    return new MailboxReceiveNode(1, schema, 2, exchangeType, distributionType, null, null, false, false, null);
  }

  /// The right input of a dynamic-filter semi-join: the broadcast pipeline breaker.
  private static MailboxReceiveNode broadcastSubquery() {
    return subquery(RelDistribution.Type.BROADCAST_DISTRIBUTED, PinotRelExchangeType.PIPELINE_BREAKER);
  }

  private static JoinNode semiJoin(PlanNode left, PlanNode right, List<Integer> leftKeys,
      List<RexExpression> nonEquiConditions, JoinNode.JoinStrategy joinStrategy) {
    List<Integer> rightKeys = new ArrayList<>();
    for (int i = 0; i < leftKeys.size(); i++) {
      rightKeys.add(0);
    }
    return new JoinNode(1, left.getDataSchema(), PlanNode.NodeHint.EMPTY, List.of(left, right), JoinRelType.SEMI,
        leftKeys, rightKeys, nonEquiConditions, joinStrategy);
  }

  /// A dynamic-filter semi-join on the left key `leftKey`.
  private static JoinNode semiJoin(PlanNode left, int leftKey) {
    return semiJoin(left, broadcastSubquery(), List.of(leftKey), List.of(), JoinNode.JoinStrategy.HASH);
  }

  /// `SELECT c0 FROM t WHERE ARRAY_TO_MV(c1) IN (subquery)` with `semiJoin` as the semi-join.
  private static ProjectNode inSubquery(JoinNode semiJoin) {
    return project(semiJoin, ref(0));
  }

  /// The key Project `(c0, ARRAY_TO_MV(c1))` over a table scan.
  private static ProjectNode keyProject() {
    return project(scan(), ref(0), arrayToMv(1));
  }

  private static void validateLeaf(PlanNode node) {
    ArrayToMvValidationVisitor.validate(node, true, false);
  }

  /// Asserts that `node`, the root of a leaf fragment, fails with an error that contains `expected`.
  private static void assertLeafError(PlanNode node, String expected) {
    QueryException e = expectThrows(QueryException.class, () -> validateLeaf(node));
    assertTrue(e.getMessage().startsWith("ARRAY_TO_MV found in PROJECT in the "), e.getMessage());
    assertTrue(e.getMessage().contains(expected), e.getMessage());
    assertTrue(e.getMessage().endsWith(ArrayToMvValidationVisitor.SUPPORTED_USES), e.getMessage());
  }

  @Test
  public void testArrayToMvKeyOfADynamicFilterSemiJoin() {
    validateLeaf(inSubquery(semiJoin(keyProject(), 1)));
    // With an ARRAY_TO_MV filter on the scan, which the leaf stage allows
    RexExpression condition = call("EQUALS", arrayToMv(2), new RexExpression.Literal(ColumnDataType.STRING, "a"));
    validateLeaf(inSubquery(semiJoin(project(filter(scan(), condition), ref(0), arrayToMv(1)), 1)));
    // With other plain columns, which the Project above reads
    validateLeaf(project(semiJoin(project(scan(), ref(0), ref(3), arrayToMv(1)), 2), ref(0), ref(1)));
    // Two IN subqueries on two ARRAY_TO_MV columns
    validateLeaf(inSubquery(semiJoin(semiJoin(project(scan(), ref(0), arrayToMv(1), arrayToMv(2)), 1), 2)));
    // A key Project above another semi-join, on a scalar key and on an ARRAY_TO_MV key
    JoinNode scalarSemiJoin = semiJoin(project(scan(), ref(0), ref(3), ref(1)), 1);
    validateLeaf(inSubquery(semiJoin(project(scalarSemiJoin, ref(0), arrayToMv(2)), 1)));
    JoinNode arrayToMvSemiJoin = semiJoin(project(scan(), ref(0), ref(1), arrayToMv(2)), 2);
    validateLeaf(inSubquery(semiJoin(project(arrayToMvSemiJoin, ref(0), arrayToMv(1)), 1)));
  }

  @Test
  public void testArrayToMvKeyReadAboveTheSemiJoinFails() {
    assertLeafError(project(semiJoin(keyProject(), 1), ref(0), ref(1)), KEY_SHAPE_ERROR);
    assertLeafError(project(semiJoin(keyProject(), 1), call("UPPER", ref(1))), KEY_SHAPE_ERROR);
    // Without a Project above the semi-join, the leaf outputs the key
    assertLeafError(semiJoin(keyProject(), 1), KEY_SHAPE_ERROR);
    MailboxSendNode send = new MailboxSendNode(1, keyProject().getDataSchema(), List.of(semiJoin(keyProject(), 1)), 0,
        PinotRelExchangeType.STREAMING, RelDistribution.Type.SINGLETON, null, false, null, false, "absHashCode");
    assertLeafError(send, KEY_SHAPE_ERROR);
    // A Sort between the Project and the semi-join
    SortNode sort = new SortNode(1, keyProject().getDataSchema(), PlanNode.NodeHint.EMPTY,
        List.of(semiJoin(keyProject(), 1)), List.of(), 10, 0);
    assertLeafError(project(sort, ref(0)), KEY_SHAPE_ERROR);
  }

  @Test
  public void testArrayToMvKeyThatIsNotExactlyAnArrayToMvCallFails() {
    assertLeafError(inSubquery(semiJoin(project(scan(), ref(0), call("LOWER", arrayToMv(1))), 1)), KEY_SHAPE_ERROR);
    assertLeafError(inSubquery(semiJoin(project(scan(), ref(0), call("CAST", arrayToMv(1))), 1)), KEY_SHAPE_ERROR);
  }

  @Test
  public void testArrayToMvColumnThatIsNotAKeyFails() {
    // The key is c3; the ARRAY_TO_MV column is a plain column of the key Project
    assertLeafError(inSubquery(semiJoin(project(scan(), ref(0), ref(3), arrayToMv(1)), 1)), PROJECT_ERROR);
  }

  @Test
  public void testArrayToMvKeySharedByTwoSemiJoinsFails() {
    assertLeafError(inSubquery(semiJoin(semiJoin(keyProject(), 1), 1)), SHARED_KEY_ERROR);
    // The same key Project with one semi-join is allowed
    validateLeaf(inSubquery(semiJoin(keyProject(), 1)));
  }

  // The deprecated EnrichedJoinNode is built on purpose: the check must keep rejecting it.
  @SuppressWarnings("removal")
  @Test
  public void testSemiJoinThatIsNotADynamicFilterFails() {
    RexExpression nonEquiCondition = call("GREATER_THAN", ref(0), ref(2));
    List<JoinNode> semiJoins = List.of(
        // is_colocated_by_join_keys: each worker receives a part of the subquery result
        semiJoin(keyProject(), subquery(RelDistribution.Type.SINGLETON, PinotRelExchangeType.PIPELINE_BREAKER),
            List.of(1), List.of(), JoinNode.JoinStrategy.HASH),
        semiJoin(keyProject(), subquery(RelDistribution.Type.BROADCAST_DISTRIBUTED, PinotRelExchangeType.STREAMING),
            List.of(1), List.of(), JoinNode.JoinStrategy.HASH),
        semiJoin(keyProject(), subquery(RelDistribution.Type.HASH_DISTRIBUTED, PinotRelExchangeType.STREAMING),
            List.of(1), List.of(), JoinNode.JoinStrategy.HASH),
        semiJoin(keyProject(), broadcastSubquery(), List.of(1), List.of(), JoinNode.JoinStrategy.LOOKUP),
        semiJoin(keyProject(), broadcastSubquery(), List.of(1, 0), List.of(), JoinNode.JoinStrategy.HASH),
        semiJoin(keyProject(), broadcastSubquery(), List.of(1), List.of(nonEquiCondition),
            JoinNode.JoinStrategy.HASH),
        new EnrichedJoinNode(1, keyProject().getDataSchema(), keyProject().getDataSchema(), PlanNode.NodeHint.EMPTY,
            List.of(keyProject(), broadcastSubquery()), JoinRelType.SEMI, List.of(1), List.of(0), List.of(),
            JoinNode.JoinStrategy.HASH, null, List.of(), 0, 0));
    for (JoinNode semiJoin : semiJoins) {
      assertLeafError(inSubquery(semiJoin), SHAPE_ERROR);
    }
  }

  @Test
  public void testDynamicFilterSemiJoinOutsideALeafOnlyFragmentFails() {
    ProjectNode node = inSubquery(semiJoin(keyProject(), 1));
    // A fragment that scans no table
    QueryException e =
        expectThrows(QueryException.class, () -> ArrayToMvValidationVisitor.validate(node, false, false));
    assertTrue(e.getMessage().startsWith("ARRAY_TO_MV found in PROJECT in the intermediate stage"), e.getMessage());
    assertTrue(e.getMessage().contains(SHAPE_ERROR), e.getMessage());
    // A fragment with a lookup join: the IN runs above the leaf boundary
    JoinNode lookupJoin = new JoinNode(1, node.getDataSchema(), PlanNode.NodeHint.EMPTY, List.of(node, scan()),
        JoinRelType.INNER, List.of(0), List.of(0), List.of(), JoinNode.JoinStrategy.LOOKUP);
    assertLeafError(lookupJoin, SHAPE_ERROR);
    // A fragment with an UNNEST
    UnnestNode unnest = new UnnestNode(1, node.getDataSchema(), PlanNode.NodeHint.EMPTY, List.of(node),
        List.of(ref(0)), List.of("e"), false, null);
    assertLeafError(unnest, SHAPE_ERROR);
  }

  @Test
  public void testKeyProjectAboveALeafBoundaryFails() {
    // A Filter that is not directly on the scan sets the leaf boundary, so the key Project above it would run as a
    // multi-stage operator.
    RexExpression condition = call("EQUALS", ref(0), new RexExpression.Literal(ColumnDataType.STRING, "a"));
    JoinNode scalarSemiJoin = semiJoin(project(scan(), ref(0), ref(1), ref(3)), 2);
    ProjectNode boundary = project(filter(scalarSemiJoin, condition), ref(0), ref(1));
    assertLeafError(inSubquery(semiJoin(project(boundary, ref(0), arrayToMv(1)), 1)), SHAPE_ERROR);
    // Without the Filter, the input of the key Project sets no leaf boundary
    ProjectNode noBoundary = project(scalarSemiJoin, ref(0), ref(1));
    validateLeaf(inSubquery(semiJoin(project(noBoundary, ref(0), arrayToMv(1)), 1)));
    // A key Project without ARRAY_TO_MV is visited as before, also above a leaf boundary
    validateLeaf(inSubquery(semiJoin(project(boundary, ref(0), ref(1)), 1)));
  }
}
