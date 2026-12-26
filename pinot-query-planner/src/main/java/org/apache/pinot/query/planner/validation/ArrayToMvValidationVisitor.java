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

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.PlanFragment;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.EnrichedJoinNode;
import org.apache.pinot.query.planner.plannode.ExchangeNode;
import org.apache.pinot.query.planner.plannode.ExplainedNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.MvAggregateNode;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.PlanNodeVisitor;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.SetOpNode;
import org.apache.pinot.query.planner.plannode.SortNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.planner.plannode.UnnestNode;
import org.apache.pinot.query.planner.plannode.ValueNode;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;


/// Validates the uses of `ARRAY_TO_MV` that remain in a plan after the planner rules.
///
/// `GROUP BY ARRAY_TO_MV(expr)` above the leaf stage is planned as an MV aggregate, which removes the call from the
/// plan. Any other use is either a supported leaf-stage use, where the leaf translation drops the call and the
/// single-stage engine sees the multi-value column, or an error. The check is structural: any remaining call in a node
/// that runs in an intermediate stage is an error, so that no `f(ARRAY_TO_MV(col))` shape reaches an intermediate-stage
/// operator undetected.
///
/// | Node | Leaf stage | Intermediate stage |
/// |---|---|---|
/// | Project under an aggregate | allowed, not visited | error |
/// | Key Project of `ARRAY_TO_MV(expr) IN (subquery)` | allowed in one shape, see below | error |
/// | Other Project (SELECT list) | error | error |
/// | Filter | allowed | error |
/// | Aggregate call argument | allowed | error |
/// | Array-typed group key (`GROUP BY mvCol`) | not checked (the FINAL aggregate fails) | see below |
/// | Join non-equi condition | error | error |
/// | Window | not checked (a window never runs in the leaf stage) | error |
///
/// Every error message ends with [#SUPPORTED_USES] and carries [QueryErrorCode#QUERY_PLANNING].
///
/// "Leaf stage" means below the leaf boundary, the part of a leaf fragment that the single-stage engine runs. In a
/// fragment with a lookup join, the boundary is the right input of the join: the join and every node above it run
/// as multi-stage operators and are validated as intermediate-stage nodes. In a fragment with an `UNNEST`, the
/// boundary is the input of the `UNNEST` in the same way.
///
/// ## `ARRAY_TO_MV(expr) IN (subquery)`
///
/// The planner makes the IN subquery a semi-join whose left key is a column `ARRAY_TO_MV(expr)` of the Project under
/// it. When this join is a dynamic-filter semi-join in the leaf stage (the subquery result is broadcast to the leaf
/// as a pipeline breaker, see [#isDynamicFilterSemiJoin]), the server turns it into the filter `expr IN (values of
/// the subquery)` of the leaf query. The single-stage engine then matches a row when any element of `expr` is in the
/// subquery result, as for the literal form `ARRAY_TO_MV(expr) IN ('a', 'b')`. The key column must never leave the
/// leaf stage, so [#visitSemiJoinChain] allows the column only when:
///
/// - The semi-join is in a chain of such semi-joins under a Project that does not read the key. That Project
///   replaces the select list of the leaf query, so the leaf never outputs the column.
/// - The column is exactly `ARRAY_TO_MV(expr)` and the left key of exactly one semi-join. Planner rules treat a
///   column as one value per row, so a key column shared by two IN subqueries is not safe (see
///   `PinotJoinPushTransitivePredicatesRule`).
/// - The leaf translation of the input of the Project sets no leaf boundary, see [#isSingleLeafQuery].
///
/// Any other shape fails, for example `NOT IN`, a hash or colocated semi-join, or the physical optimizer, which
/// plans no dynamic-filter semi-join.
///
/// ## Array-typed group keys
///
/// A plan with an MV aggregate fails when a group key of an aggregate above the leaf boundary is an array, except
/// for the MV keys of an MV aggregate. Such a plan fails before the MV aggregate, so the complete check breaks no
/// query that runs today. A plan without an MV aggregate keeps the check from before the MV aggregate, see
/// [#checkArrayGroupKeysAsBeforeMvAggregate]: that check misses some array keys, and the queries that it misses run
/// today.
///
/// The visitor is immutable and thread-safe. It validates one fragment. The context is `true` when the visited node
/// runs in an intermediate stage and `false` when it runs in the leaf stage. Use
/// [#validate(PlanNode, boolean, boolean)] to validate a fragment.
public class ArrayToMvValidationVisitor implements PlanNodeVisitor<Void, Boolean> {
  private final boolean _scansTables;
  private final boolean _planHasMvAggregate;
  // Whether the whole fragment runs in the leaf stage (no lookup join and no UNNEST), which is required for
  // `ARRAY_TO_MV` keys of dynamic-filter semi-joins.
  private final boolean _allowSemiJoinKeys;

  private ArrayToMvValidationVisitor(boolean scansTables, boolean planHasMvAggregate, boolean allowSemiJoinKeys) {
    _scansTables = scansTables;
    _planHasMvAggregate = planHasMvAggregate;
    _allowSemiJoinKeys = allowSemiJoinKeys;
  }

  /// Validates the plan fragment rooted at `fragmentRoot`.
  ///
  /// @param scansTables whether the fragment scans a table (a leaf fragment)
  /// @param planHasMvAggregate whether a fragment of the plan has an MV aggregate, see [#hasMvAggregate]
  public static void validate(PlanNode fragmentRoot, boolean scansTables, boolean planHasMvAggregate) {
    // In a leaf fragment with a lookup join or an UNNEST, the nodes from the root down to that node run above the leaf
    // boundary.
    boolean isIntermediateStage = !scansTables || containsLookupJoin(fragmentRoot) || containsUnnest(fragmentRoot);
    fragmentRoot.visit(new ArrayToMvValidationVisitor(scansTables, planHasMvAggregate, !isIntermediateStage),
        isIntermediateStage);
  }

  /// Returns whether a fragment of the plan rooted at `fragment` has an MV aggregate.
  public static boolean hasMvAggregate(PlanFragment fragment) {
    if (containsMvAggregate(fragment.getFragmentRoot())) {
      return true;
    }
    for (PlanFragment child : fragment.getChildren()) {
      if (hasMvAggregate(child)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsMvAggregate(PlanNode node) {
    if (node instanceof MvAggregateNode) {
      return true;
    }
    // The inputs of a MailboxReceiveNode belong to other fragments.
    if (node instanceof MailboxReceiveNode) {
      return false;
    }
    for (PlanNode input : node.getInputs()) {
      if (containsMvAggregate(input)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsLookupJoin(PlanNode node) {
    if (node instanceof JoinNode && ((JoinNode) node).getJoinStrategy() == JoinNode.JoinStrategy.LOOKUP) {
      return true;
    }
    // The inputs of a MailboxReceiveNode belong to other fragments.
    if (node instanceof MailboxReceiveNode) {
      return false;
    }
    for (PlanNode input : node.getInputs()) {
      if (containsLookupJoin(input)) {
        return true;
      }
    }
    return false;
  }

  private static boolean containsUnnest(PlanNode node) {
    if (node instanceof UnnestNode) {
      return true;
    }
    if (node instanceof MailboxReceiveNode) {
      return false;
    }
    for (PlanNode input : node.getInputs()) {
      if (containsUnnest(input)) {
        return true;
      }
    }
    return false;
  }

  private static boolean scansTable(PlanNode node) {
    if (node instanceof TableScanNode) {
      return true;
    }
    if (node instanceof MailboxReceiveNode) {
      return false;
    }
    for (PlanNode input : node.getInputs()) {
      if (scansTable(input)) {
        return true;
      }
    }
    return false;
  }

  /// The tail of every error message of this visitor.
  public static final String SUPPORTED_USES = "ARRAY_TO_MV is supported only: (1) as a complete GROUP BY key, "
      + "GROUP BY ARRAY_TO_MV(expr), where expr is a multi-value column or an array expression; (2) in WHERE "
      + "predicates that run in the leaf stage (directly on a table scan); (3) as the left side of an IN subquery, "
      + "ARRAY_TO_MV(expr) IN (SELECT col FROM ...), ANDed with the other WHERE conditions on one table scan, where a "
      + "row matches when any element is in the subquery result (not with NOT IN, EXISTS, OR, a join_strategy hint "
      + "other than dynamic_broadcast, is_colocated_by_join_keys, or usePhysicalOptimizer). It is not supported "
      + "nested inside another expression (for example CASE WHEN ARRAY_TO_MV(col) IS NOT NULL ...), in the SELECT "
      + "list, in aggregate arguments, in filters above a join or an aggregate, in JOIN conditions, or in window "
      + "functions.";

  @Override
  public Void visitFilter(FilterNode node, Boolean isIntermediateStage) {
    if (isIntermediateStage && containsArrayToMv(node.getCondition())) {
      throw error("ARRAY_TO_MV found in FILTER in the " + stageName(true) + " stage");
    }
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitJoin(JoinNode node, Boolean isIntermediateStage) {
    if (containsArrayToMv(node.getNonEquiConditions())) {
      throw error("ARRAY_TO_MV found in JOIN condition in the " + stageName(isIntermediateStage) + " stage");
    }
    // An IN subquery on ARRAY_TO_MV(expr) that is not reached through visitSemiJoinChain, for example a semi-join
    // with the colocated hint or without a Project above it. The Project under it fails in visitProject anyway, but
    // with a message that does not apply to IN.
    if (node.getJoinType() == JoinRelType.SEMI && hasArrayToMvLeftKey(node)) {
      // An allowed semi-join here has no Project above it, so the key leaves the leaf stage.
      throw _allowSemiJoinKeys && !isIntermediateStage && isDynamicFilterSemiJoin(node) ? semiJoinKeyShapeError()
          : semiJoinShapeError(isIntermediateStage);
    }
    if (node.getJoinStrategy() == JoinNode.JoinStrategy.LOOKUP) {
      // The right input of a lookup join is the leaf boundary: it runs in the single-stage engine.
      List<PlanNode> inputs = node.getInputs();
      inputs.get(0).visit(this, isIntermediateStage);
      inputs.get(1).visit(this, false);
    } else {
      node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    }
    return null;
  }

  @Deprecated(forRemoval = true, since = "1.6.0")
  @Override
  public Void visitEnrichedJoin(EnrichedJoinNode node, Boolean isIntermediateStage) {
    visitJoin(node, isIntermediateStage);
    return null;
  }

  @Override
  public Void visitMailboxReceive(MailboxReceiveNode node, Boolean isIntermediateStage) {
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitMailboxSend(MailboxSendNode node, Boolean isIntermediateStage) {
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitAggregate(AggregateNode node, Boolean isIntermediateStage) {
    if (!isIntermediateStage) {
      // ARRAY_TO_MV is a no-op in the leaf stage: the leaf translation drops the call and the single-stage engine
      // evaluates the expression on the multi-value column. The Project under the aggregate is not visited. A plain
      // `GROUP BY mvCol` fails in the FINAL aggregate, except with the hint `is_partitioned_by_group_by_keys`, which
      // gives one DIRECT aggregate in the leaf stage, as before the MV aggregate.
      return null;
    }
    if (_planHasMvAggregate) {
      // The group keys are the first columns of the output.
      checkNoArrayGroupKey(node.getDataSchema(), node.getGroupKeys().size(), List.of(), "AGGREGATE", true);
    } else {
      checkArrayGroupKeysAsBeforeMvAggregate(node);
    }
    if (containsArrayToMv(node.getAggCalls())) {
      throw error("ARRAY_TO_MV found in an aggregate call argument in AGGREGATE in the " + stageName(true) + " stage");
    }
    node.getInputs().forEach(e -> e.visit(this, true));
    return null;
  }

  /// The MV aggregate replaced `ARRAY_TO_MV(expr)` keys with `expr`. Its MV keys must be arrays in the input and
  /// scalars in the output; anything else is a planner bug, not a user error.
  @Override
  public Void visitMvAggregate(MvAggregateNode node, Boolean isIntermediateStage) {
    DataSchema inputSchema = node.getInputs().get(0).getDataSchema();
    DataSchema outputSchema = node.getDataSchema();
    List<Integer> groupKeys = node.getGroupKeys();
    List<Integer> mvKeyIndexes = node.getMvKeyIndexes();
    for (int mvKeyIndex : mvKeyIndexes) {
      ColumnDataType inputType = inputSchema.getColumnDataType(groupKeys.get(mvKeyIndex));
      ColumnDataType outputType = outputSchema.getColumnDataType(mvKeyIndex);
      if (!inputType.isArray() || outputType.isArray()) {
        throw new IllegalStateException(
            "MV key at group position " + mvKeyIndex + " must be an array in the input and a scalar in the output, "
                + "got input: " + inputType + ", output: " + outputType);
      }
    }
    checkNoArrayGroupKey(outputSchema, groupKeys.size(), mvKeyIndexes, "MV_AGGREGATE", isIntermediateStage);
    if (!isIntermediateStage) {
      // As for a plain aggregate, the Project under a leaf-stage MV aggregate is not visited.
      return null;
    }
    if (containsArrayToMv(node.getAggCalls())) {
      throw error(
          "ARRAY_TO_MV found in an aggregate call argument in MV_AGGREGATE in the " + stageName(true) + " stage");
    }
    node.getInputs().forEach(e -> e.visit(this, true));
    return null;
  }

  @Override
  public Void visitProject(ProjectNode node, Boolean isIntermediateStage) {
    // A Project with ARRAY_TO_MV is not supported in either stage: the multi-value column would be transferred as an
    // array, not one value per row. The only exception is the key Project under a dynamic-filter semi-join, which
    // visitSemiJoinChain checks.
    if (containsArrayToMv(node.getProjects())) {
      throw projectError(isIntermediateStage);
    }
    PlanNode input = node.getInputs().get(0);
    if (_allowSemiJoinKeys && !isIntermediateStage && isDynamicFilterSemiJoin(input)) {
      visitSemiJoinChain((JoinNode) input, referencedInputs(node.getProjects()));
      return null;
    }
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  /// Visits the leaf-stage chain of dynamic-filter semi-joins that starts at `top`, and the Project under the chain.
  /// A column of that Project may be `ARRAY_TO_MV(expr)` when it is the left key of exactly one semi-join of the chain
  /// and `parentRefs` does not contain it. See the class Javadoc.
  ///
  /// Apart from the `ARRAY_TO_MV` columns of the Project, the nodes are visited as [#visitJoin] and [#visitProject]
  /// visit them. So the result differs from those methods only for a Project with `ARRAY_TO_MV`, which they reject.
  ///
  /// @param parentRefs the input columns that the Project above `top` reads. A semi-join outputs the columns of its
  ///     left input, so these are also columns of the Project under the chain.
  private void visitSemiJoinChain(JoinNode top, Set<Integer> parentRefs) {
    // Left key column -> number of semi-joins of the chain that use it.
    Map<Integer, Integer> keyCounts = new HashMap<>();
    PlanNode node = top;
    while (isDynamicFilterSemiJoin(node)) {
      JoinNode join = (JoinNode) node;
      keyCounts.merge(join.getLeftKeys().get(0), 1, Integer::sum);
      join.getInputs().get(1).visit(this, false);
      node = join.getInputs().get(0);
    }
    if (!(node instanceof ProjectNode)) {
      node.visit(this, false);
      return;
    }
    List<RexExpression> projects = ((ProjectNode) node).getProjects();
    boolean hasKeyColumn = false;
    for (int i = 0; i < projects.size(); i++) {
      RexExpression project = projects.get(i);
      if (!containsArrayToMv(project)) {
        continue;
      }
      int keyCount = keyCounts.getOrDefault(i, 0);
      if (keyCount == 0) {
        // Not an IN key: the same error as for any other Project
        throw projectError(false);
      }
      if (!isArrayToMvCall(project) || parentRefs.contains(i)) {
        throw semiJoinKeyShapeError();
      }
      if (keyCount > 1) {
        throw error("ARRAY_TO_MV found in PROJECT in the " + stageName(false) + " stage. One ARRAY_TO_MV column is "
            + "the left side of more than one IN subquery: write a separate ARRAY_TO_MV(expr) in each IN instead of "
            + "one shared alias or CTE column");
      }
      hasKeyColumn = true;
    }
    PlanNode input = node.getInputs().get(0);
    if (hasKeyColumn && !isSingleLeafQuery(input)) {
      throw semiJoinShapeError(false);
    }
    if (isDynamicFilterSemiJoin(input)) {
      // The Project is the parent of the next chain.
      visitSemiJoinChain((JoinNode) input, referencedInputs(projects));
    } else {
      input.visit(this, false);
    }
  }

  /// Returns whether `node` is a semi-join that the server runs in the leaf query as a filter on its left key (the
  /// dynamic filter of `PinotJoinToDynamicBroadcastRule`). Its right input is the broadcast pipeline breaker that
  /// receives the subquery result. A colocated semi-join receives a SINGLETON pipeline breaker instead and is
  /// excluded: each worker receives only a part of the subquery result.
  private static boolean isDynamicFilterSemiJoin(PlanNode node) {
    // The deprecated EnrichedJoinNode is not supported.
    if (node == null || node.getClass() != JoinNode.class) {
      return false;
    }
    JoinNode join = (JoinNode) node;
    if (join.getJoinType() != JoinRelType.SEMI || join.getJoinStrategy() != JoinNode.JoinStrategy.HASH
        || join.getLeftKeys().size() != 1 || !join.getNonEquiConditions().isEmpty()) {
      return false;
    }
    PlanNode right = join.getInputs().get(1);
    if (!(right instanceof MailboxReceiveNode)) {
      return false;
    }
    MailboxReceiveNode receive = (MailboxReceiveNode) right;
    return receive.getExchangeType() == PinotRelExchangeType.PIPELINE_BREAKER
        && receive.getDistributionType() == RelDistribution.Type.BROADCAST_DISTRIBUTED;
  }

  /// Returns whether the leaf translation of `node` sets no leaf boundary: `node` is a chain of Projects and
  /// dynamic-filter semi-joins (their left inputs) over a table scan, with at most one Filter, directly on the scan.
  /// Any other Filter in the leaf stage would set the leaf boundary, and the key Project above would then run as a
  /// multi-stage operator.
  private static boolean isSingleLeafQuery(PlanNode node) {
    while (true) {
      if (node instanceof TableScanNode) {
        return true;
      }
      if (node instanceof FilterNode) {
        return node.getInputs().get(0) instanceof TableScanNode;
      }
      if (!(node instanceof ProjectNode) && !isDynamicFilterSemiJoin(node)) {
        return false;
      }
      node = node.getInputs().get(0);
    }
  }

  /// Returns whether a left key of `join` is a column of a Project input that contains `ARRAY_TO_MV`.
  private boolean hasArrayToMvLeftKey(JoinNode join) {
    PlanNode left = join.getInputs().get(0);
    if (!(left instanceof ProjectNode)) {
      return false;
    }
    List<RexExpression> projects = ((ProjectNode) left).getProjects();
    for (int key : join.getLeftKeys()) {
      if (key >= 0 && key < projects.size() && containsArrayToMv(projects.get(key))) {
        return true;
      }
    }
    return false;
  }

  @Override
  public Void visitSort(SortNode node, Boolean isIntermediateStage) {
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitTableScan(TableScanNode node, Boolean isIntermediateStage) {
    return null;
  }

  @Override
  public Void visitValue(ValueNode node, Boolean isIntermediateStage) {
    return null;
  }

  @Override
  public Void visitWindow(WindowNode node, Boolean isIntermediateStage) {
    if (isIntermediateStage && containsArrayToMv(node.getAggCalls())) {
      throw error("ARRAY_TO_MV found in WINDOW in the " + stageName(true) + " stage");
    }
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitSetOp(SetOpNode setOpNode, Boolean isIntermediateStage) {
    setOpNode.getInputs().forEach(e -> e.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitExchange(ExchangeNode exchangeNode, Boolean isIntermediateStage) {
    exchangeNode.getInputs().forEach(input -> input.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitExplained(ExplainedNode node, Boolean isIntermediateStage) {
    node.getInputs().forEach(input -> input.visit(this, isIntermediateStage));
    return null;
  }

  @Override
  public Void visitUnnest(UnnestNode node, Boolean isIntermediateStage) {
    // In a leaf fragment, the input of the UNNEST is the leaf boundary: the single-stage engine runs it.
    node.getInputs().forEach(e -> e.visit(this, isIntermediateStage && !scansTable(e)));
    return null;
  }

  /// Fails when one of the first `numGroupKeys` columns of `schema`, except the positions in `mvKeyIndexes`, is an
  /// array: grouping by a whole array is not supported.
  private static void checkNoArrayGroupKey(DataSchema schema, int numGroupKeys, List<Integer> mvKeyIndexes,
      String nodeName, boolean isIntermediateStage) {
    ColumnDataType[] columnDataTypes = schema.getColumnDataTypes();
    for (int i = 0; i < numGroupKeys && i < columnDataTypes.length; i++) {
      if (columnDataTypes[i] != null && columnDataTypes[i].isArray() && !mvKeyIndexes.contains(i)) {
        throw arrayGroupKeyError(nodeName, isIntermediateStage);
      }
    }
  }

  /// The check of the array-typed group keys of a plain aggregate from before the MV aggregate, with no change, for
  /// a plan without an MV aggregate. It misses some array keys:
  ///
  /// - It runs only in a fragment that scans no table. It does not run for an aggregate above a lookup join or an
  ///   `UNNEST` in a leaf fragment.
  /// - It reads the output schema at the input position of each group key, not at the output position.
  ///
  /// The queries that it misses run today. They group by the array reference, and some of them return correct
  /// rows, for example when all the rows of a group share one array object. A complete check makes these queries
  /// fail, so it must be a separate change.
  private void checkArrayGroupKeysAsBeforeMvAggregate(AggregateNode node) {
    if (_scansTables) {
      return;
    }
    ColumnDataType[] columnDataTypes = node.getDataSchema().getColumnDataTypes();
    for (int key : node.getGroupKeys()) {
      if (key >= 0 && key < columnDataTypes.length && columnDataTypes[key] != null && columnDataTypes[key].isArray()) {
        throw arrayGroupKeyError("AGGREGATE", true);
      }
    }
  }

  private static QueryException arrayGroupKeyError(String nodeName, boolean isIntermediateStage) {
    return error("Multi-valued column found as a grouping key in " + nodeName + " in the "
        + stageName(isIntermediateStage) + " stage. Use ARRAY_TO_MV() to group by multi-value column");
  }

  private static String stageName(boolean isIntermediateStage) {
    return isIntermediateStage ? "intermediate" : "leaf";
  }

  private static QueryException error(String context) {
    return new QueryException(QueryErrorCode.QUERY_PLANNING, context + ". " + SUPPORTED_USES);
  }

  private static QueryException projectError(boolean isIntermediateStage) {
    return error("ARRAY_TO_MV found in PROJECT in the " + stageName(isIntermediateStage) + " stage. To get one row "
        + "for each value of a multi-value column, use 'CROSS JOIN UNNEST(mvCol) AS t(val)' instead");
  }

  /// The error for an IN key column that is not exactly `ARRAY_TO_MV(expr)` or that the Project above reads.
  private static QueryException semiJoinKeyShapeError() {
    return error("ARRAY_TO_MV found in PROJECT in the " + stageName(false) + " stage. In ARRAY_TO_MV(expr) IN "
        + "(subquery), the left side must be exactly ARRAY_TO_MV(expr) (to compare with another type, cast the "
        + "subquery column, not ARRAY_TO_MV), and the ARRAY_TO_MV value must not be selected or used outside the IN");
  }

  /// The error for an IN subquery on `ARRAY_TO_MV(expr)` that does not have the shape of the class Javadoc.
  private static QueryException semiJoinShapeError(boolean isIntermediateStage) {
    return error("ARRAY_TO_MV found in PROJECT in the " + stageName(isIntermediateStage) + " stage. In "
        + "ARRAY_TO_MV(expr) IN (subquery), the IN must be ANDed with the other WHERE conditions on one table scan and "
        + "run as a dynamic broadcast semi-join in the leaf stage (for example not with the is_colocated_by_join_keys "
        + "hint), and the ARRAY_TO_MV value must not be selected or used outside the IN");
  }

  /// Returns whether `expression` is exactly a call to `ARRAY_TO_MV`.
  private static boolean isArrayToMvCall(RexExpression expression) {
    if (!(expression instanceof RexExpression.FunctionCall)) {
      return false;
    }
    RexExpression.FunctionCall functionCall = (RexExpression.FunctionCall) expression;
    String functionName = functionCall.getFunctionName();
    return (functionName.equalsIgnoreCase("ARRAY_TO_MV") || functionName.equalsIgnoreCase("ARRAYTOMV"))
        && functionCall.getFunctionOperands().size() == 1;
  }

  /// Returns the indexes of the input columns that `expressions` read.
  private static Set<Integer> referencedInputs(List<RexExpression> expressions) {
    Set<Integer> inputs = new HashSet<>();
    for (RexExpression expression : expressions) {
      addReferencedInputs(expression, inputs);
    }
    return inputs;
  }

  private static void addReferencedInputs(RexExpression expression, Set<Integer> inputs) {
    if (expression instanceof RexExpression.InputRef) {
      inputs.add(((RexExpression.InputRef) expression).getIndex());
    } else if (expression instanceof RexExpression.FunctionCall) {
      for (RexExpression operand : ((RexExpression.FunctionCall) expression).getFunctionOperands()) {
        addReferencedInputs(operand, inputs);
      }
    }
  }

  private boolean containsArrayToMv(RexExpression expression) {
    if (expression instanceof RexExpression.FunctionCall) {
      RexExpression.FunctionCall functionCall = (RexExpression.FunctionCall) expression;
      String functionName = functionCall.getFunctionName();
      if (functionName.equalsIgnoreCase("ARRAY_TO_MV") || functionName.equalsIgnoreCase("ARRAYTOMV")) {
        return true;
      }
      // Process operands
      return containsArrayToMv(functionCall.getFunctionOperands());
    }
    return false;
  }

  private boolean containsArrayToMv(List<? extends RexExpression> expressions) {
    for (RexExpression expression : expressions) {
      if (containsArrayToMv(expression)) {
        return true;
      }
    }
    return false;
  }
}
