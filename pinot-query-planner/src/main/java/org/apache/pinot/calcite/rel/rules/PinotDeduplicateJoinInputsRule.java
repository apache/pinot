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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexPermuteInputsShuttle;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.mapping.Mapping;
import org.apache.calcite.util.mapping.MappingType;
import org.apache.calcite.util.mapping.Mappings;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions.AggregateOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions.JoinHintOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions.TableHintOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintStrategyTable;
import org.apache.pinot.query.context.PlannerContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;


/// Removes duplicate rows from the inputs of an inner join when the aggregate above the join ignores duplicates:
///
/// ```sql
/// SELECT a.dt, COUNT(DISTINCT a.k) FROM a JOIN b ON a.k = b.k AND a.dt < b.dt GROUP BY a.dt
/// -- becomes
/// SELECT a.dt, COUNT(DISTINCT a.k) FROM (SELECT k, dt FROM a GROUP BY k, dt) a
///   JOIN (SELECT k, dt FROM b GROUP BY k, dt) b ON a.k = b.k AND a.dt < b.dt GROUP BY a.dt
/// ```
///
/// Each input is grouped by the columns that the join condition, the project and the aggregate use. The join condition
/// does not change, so it can contain any predicate. The rule is disabled by default because it only pays off when the
/// inputs have many duplicates, and the planner has no statistics to know that.
///
/// **Group limit.** The new aggregates carry the `error_on_num_groups_limit` hint. Without it, an aggregate that
/// reaches `numGroupsLimit` drops rows, and a query that is correct without this rule would silently return a wrong
/// result. The aggregates of the user keep their own behavior. For the same reason the rule does not apply when the
/// query sets an option that stops a `DISTINCT` early, because the leaf stage runs the new aggregate as a `DISTINCT`.
///
/// **Placement of the rows.** By default the new aggregate is a normal one, which shuffles its input. That is wrong
/// below a join whose hints describe where the rows of its inputs are. The new aggregates of such a join carry the
/// `is_partitioned_by_group_by_keys` hint, so each worker removes the duplicates it has and no row moves. The result
/// can still have duplicates across workers, which is correct because the aggregate above the join ignores them.
///
/// The rule applies to the default planner only, not to the physical optimizer. This class is stateless and
/// thread-safe.
public class PinotDeduplicateJoinInputsRule extends RelOptRule {
  /// Query options that make the single-stage engine return an incomplete `DISTINCT`.
  private static final List<String> DISTINCT_EARLY_TERMINATION_OPTIONS =
      List.of(QueryOptionKey.MAX_ROWS_IN_DISTINCT, QueryOptionKey.MAX_ROWS_WITHOUT_CHANGE_IN_DISTINCT,
          QueryOptionKey.MAX_EXECUTION_TIME_MS_IN_DISTINCT);

  /// Pinot functions, in upper case and without underscores, whose result does not depend on repeated values. The
  /// planner also rewrites `MIN` and `MAX` to some of them, for example for `STRING` columns. An approximate function
  /// keeps its error, but its result can change a little, as with any other change of the plan.
  ///
  /// Not here on purpose: `SEGMENTPARTITIONEDDISTINCTCOUNT` adds the counts of its inputs, and the tuple sketches add
  /// the values of each key.
  private static final Set<String> DUPLICATE_INSENSITIVE_FUNCTIONS =
      Set.of("MINSTRING", "MAXSTRING", "MINLONG", "MAXLONG", "DISTINCTSUM", "DISTINCTAVG", "DISTINCTCOUNT",
          "DISTINCTCOUNTOFFHEAP", "DISTINCTCOUNTBITMAP", "DISTINCTCOUNTHLL", "DISTINCTCOUNTRAWHLL",
          "DISTINCTCOUNTSMARTHLL", "DISTINCTCOUNTHLLPLUS", "DISTINCTCOUNTRAWHLLPLUS", "DISTINCTCOUNTSMARTHLLPLUS",
          "DISTINCTCOUNTULL", "DISTINCTCOUNTRAWULL", "DISTINCTCOUNTSMARTULL", "DISTINCTCOUNTCPCSKETCH",
          "DISTINCTCOUNTRAWCPCSKETCH");
  /// Like [#DUPLICATE_INSENSITIVE_FUNCTIONS], but the arguments after the second one can be filters inside a string,
  /// and the rule does not see the columns that they read.
  private static final Set<String> DUPLICATE_INSENSITIVE_THETA_SKETCHES =
      Set.of("DISTINCTCOUNTTHETASKETCH", "DISTINCTCOUNTRAWTHETASKETCH");

  public static PinotDeduplicateJoinInputsRule instanceWithDescription(String description) {
    return new PinotDeduplicateJoinInputsRule(PinotRuleUtils.PINOT_REL_FACTORY, description);
  }

  // Matches with RelOptRule operands, like the other aggregate rewrite rules, instead of a RelRule config.
  @SuppressWarnings("deprecation")
  private PinotDeduplicateJoinInputsRule(RelBuilderFactory factory, String description) {
    super(operand(LogicalAggregate.class, any()), factory, description);
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    Aggregate aggregate = call.rel(0);
    return aggregate.getAggCallList().stream().allMatch(PinotDeduplicateJoinInputsRule::ignoresDuplicates)
        && isSupportedByOptions(call);
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    Aggregate aggregate = call.rel(0);
    RelNode aggregateInput = PinotRuleUtils.unboxRel(aggregate.getInput());
    Project project = aggregateInput instanceof Project ? (Project) aggregateInput : null;
    RelNode joinRel = project != null ? PinotRuleUtils.unboxRel(project.getInput()) : aggregateInput;
    if (!(joinRel instanceof LogicalJoin) || !isSupportedJoin((LogicalJoin) joinRel)) {
      return;
    }
    LogicalJoin join = (LogicalJoin) joinRel;
    // Fewer rows also means fewer evaluations, which changes the result of an expression such as rand()
    if (!PinotRuleUtils.isRelocatable(join.getCondition()) || (project != null && !project.getProjects().stream()
        .allMatch(PinotRuleUtils::isRelocatable))) {
      return;
    }

    ImmutableBitSet usedColumns = getUsedColumns(aggregate, project, join);
    RelNode left = join.getLeft();
    RelNode right = join.getRight();
    int numLeftColumns = left.getRowType().getFieldCount();
    int numColumns = join.getRowType().getFieldCount();
    ImmutableBitSet usedLeftColumns = usedColumns.intersect(ImmutableBitSet.range(numLeftColumns));
    ImmutableBitSet usedRightColumns =
        usedColumns.intersect(ImmutableBitSet.range(numLeftColumns, numColumns)).shift(-numLeftColumns);

    RelMetadataQuery mq = call.getMetadataQuery();
    boolean keepPlacement = hasPlacementHints(join);
    RelNode newLeft = deduplicate(left, usedLeftColumns, keepPlacement, mq);
    RelNode newRight = deduplicate(right, usedRightColumns, keepPlacement, mq);
    if (newLeft == null && newRight == null) {
      return;
    }

    // Column of the old join -> column of the new join
    int numNewLeftColumns = newLeft != null ? usedLeftColumns.cardinality() : numLeftColumns;
    int numNewRightColumns = newRight != null ? usedRightColumns.cardinality() : numColumns - numLeftColumns;
    Mapping mapping =
        Mappings.create(MappingType.PARTIAL_FUNCTION, numColumns, numNewLeftColumns + numNewRightColumns);
    mapInput(mapping, newLeft != null ? usedLeftColumns : ImmutableBitSet.range(numLeftColumns), 0, 0);
    mapInput(mapping, newRight != null ? usedRightColumns : ImmutableBitSet.range(numColumns - numLeftColumns),
        numLeftColumns, numNewLeftColumns);
    if (newLeft == null) {
      newLeft = left;
    }
    if (newRight == null) {
      newRight = right;
    }

    RexNode newCondition =
        join.getCondition().accept(new RexPermuteInputsShuttle(mapping, newLeft, newRight));
    // Join#copy keeps the hints
    RelNode newJoin = join.copy(join.getTraitSet(), newCondition, newLeft, newRight, join.getJoinType(),
        join.isSemiJoinDone());
    Aggregate newAggregate;
    if (project != null) {
      RelNode newProject = project.copy(project.getTraitSet(), newJoin,
          new RexPermuteInputsShuttle(mapping, newJoin).visitList(project.getProjects()), project.getRowType());
      newAggregate = (Aggregate) aggregate.copy(aggregate.getTraitSet(), List.of(newProject));
    } else {
      // The mapping keeps the order of the columns, so the output columns of the aggregate do not move
      List<AggregateCall> newAggCalls = new ArrayList<>(aggregate.getAggCallList().size());
      for (AggregateCall aggCall : aggregate.getAggCallList()) {
        newAggCalls.add(aggCall.transform(mapping));
      }
      newAggregate = aggregate.copy(aggregate.getTraitSet(), newJoin, Mappings.apply(mapping, aggregate.getGroupSet()),
          Mappings.apply2(mapping, aggregate.getGroupSets()), newAggCalls);
    }
    // Calcite takes the output of every aggregate as unique on its group keys. That is false across workers for an
    // aggregate that keeps the placement of the rows. AggregateRemoveRule must not use it to remove this aggregate.
    if ((isPartialDeduplication(newLeft) || isPartialDeduplication(newRight)) && Boolean.TRUE.equals(
        mq.areColumnsUnique(newAggregate.getInput(), newAggregate.getGroupSet()))) {
      return;
    }
    // Do not propagate the hints of the aggregate: Calcite would also attach them to other nodes of the new tree
    call.transformTo(newAggregate, Map.of(), (originalRel, equivalentRel) -> equivalentRel);
  }

  /// Accepts functions that ignore repeated values, and calls that the multi-stage engine evaluates over distinct
  /// values. It does not apply `DISTINCT` to every function.
  private static boolean ignoresDuplicates(AggregateCall aggCall) {
    if (aggCall.distinctKeys != null) {
      return false;
    }
    switch (aggCall.getAggregation().getKind()) {
      case MIN:
      case MAX:
        return true;
      case COUNT:
      case SUM:
      case SUM0:
      case AVG:
        return aggCall.isDistinct();
      default:
        String name = StringUtils.remove(aggCall.getAggregation().getName(), '_').toUpperCase(Locale.ROOT);
        return DUPLICATE_INSENSITIVE_FUNCTIONS.contains(name)
            || (DUPLICATE_INSENSITIVE_THETA_SKETCHES.contains(name) && aggCall.getArgList().size() <= 2);
    }
  }

  private static boolean isSupportedByOptions(RelOptRuleCall call) {
    Context context = call.getPlanner().getContext();
    PlannerContext plannerContext = context != null ? context.unwrap(PlannerContext.class) : null;
    if (plannerContext == null) {
      return true;
    }
    return !plannerContext.isUsePhysicalOptimizer() && DISTINCT_EARLY_TERMINATION_OPTIONS.stream()
        .noneMatch(plannerContext.getOptions()::containsKey);
  }

  private static boolean isSupportedJoin(LogicalJoin join) {
    if (join.getJoinType() != JoinRelType.INNER || !join.getVariablesSet().isEmpty()) {
      return false;
    }
    // A lookup join needs a table scan as its right input
    String joinStrategy = JoinHintOptions.getJoinStrategyHint(join);
    if (joinStrategy != null && !joinStrategy.equalsIgnoreCase(JoinHintOptions.HASH_JOIN_STRATEGY)) {
      return false;
    }
    // PinotJoinExchangeNodeInsertRule recognizes a replicated input only when there is no aggregate over the scan
    return !isReplicated(join.getLeft()) && !isReplicated(join.getRight());
  }

  private static boolean isReplicated(RelNode input) {
    TableScan scan = findTableScan(input);
    return scan != null && PinotHintStrategyTable.isHintOptionTrue(scan.getHints(), PinotHintOptions.TABLE_HINT_OPTIONS,
        TableHintOptions.IS_REPLICATED);
  }

  /// Returns whether the hints of the join say where the rows of its inputs are, or how to move them.
  private static boolean hasPlacementHints(Join join) {
    Map<String, String> joinOptions = JoinHintOptions.getJoinHintOptions(join);
    return joinOptions != null && (Boolean.parseBoolean(joinOptions.get(JoinHintOptions.IS_COLOCATED_BY_JOIN_KEYS))
        || joinOptions.containsKey(JoinHintOptions.LEFT_DISTRIBUTION_TYPE)
        || joinOptions.containsKey(JoinHintOptions.RIGHT_DISTRIBUTION_TYPE));
  }

  /// Returns the columns of the join output that the aggregate, the project or the join condition reads.
  private static ImmutableBitSet getUsedColumns(Aggregate aggregate, @Nullable Project project, Join join) {
    ImmutableBitSet.Builder usedColumns = RelOptUtil.InputFinder.bits(join.getCondition()).rebuild();
    if (project != null) {
      usedColumns.addAll(RelOptUtil.InputFinder.bits(project.getProjects(), null));
    } else {
      usedColumns.addAll(aggregate.getGroupSet());
      for (AggregateCall aggCall : aggregate.getAggCallList()) {
        usedColumns.addAll(aggCall.getArgList());
        if (aggCall.filterArg >= 0) {
          usedColumns.set(aggCall.filterArg);
        }
      }
    }
    return usedColumns.build();
  }

  /// Returns the input grouped by the given columns, or `null` when the input must stay as it is.
  @Nullable
  private static RelNode deduplicate(RelNode input, ImmutableBitSet columns, boolean keepPlacement,
      RelMetadataQuery mq) {
    // Without group keys, the aggregate would return one row for an empty input
    if (columns.isEmpty()) {
      return null;
    }
    List<RelDataTypeField> fields = input.getRowType().getFieldList();
    for (int column : columns) {
      // The leaf stage groups by each element of a multi-value column
      if (!isSupportedGroupKey(fields.get(column).getType().getSqlTypeName())) {
        return null;
      }
    }
    // This also ends the recursion: the output of a previous match is unique on these columns
    if (Boolean.TRUE.equals(mq.areColumnsUnique(input, columns))) {
      return null;
    }
    RelHint.Builder hint = RelHint.builder(PinotHintOptions.AGGREGATE_HINT_OPTIONS)
        .hintOption(AggregateOptions.ERROR_ON_NUM_GROUPS_LIMIT, "true");
    if (keepPlacement || isPartitionedByAnyOf(input, columns)) {
      hint.hintOption(AggregateOptions.IS_PARTITIONED_BY_GROUP_BY_KEYS, "true");
    }
    return LogicalAggregate.create(input, List.of(hint.build()), columns, null, List.of());
  }

  private static boolean isSupportedGroupKey(SqlTypeName typeName) {
    return SqlTypeName.BOOLEAN_TYPES.contains(typeName) || SqlTypeName.NUMERIC_TYPES.contains(typeName)
        || SqlTypeName.STRING_TYPES.contains(typeName) || SqlTypeName.DATETIME_TYPES.contains(typeName);
  }

  private static boolean isPartialDeduplication(RelNode input) {
    RelNode rel = PinotRuleUtils.unboxRel(input);
    return rel instanceof LogicalAggregate && PinotHintStrategyTable.isHintOptionTrue(
        ((LogicalAggregate) rel).getHints(), PinotHintOptions.AGGREGATE_HINT_OPTIONS,
        AggregateOptions.IS_PARTITIONED_BY_GROUP_BY_KEYS);
  }

  /// Returns whether the input reads a table whose `partition_key` hint is one of the given columns. Each worker then
  /// has all the duplicates of its rows.
  private static boolean isPartitionedByAnyOf(RelNode input, ImmutableBitSet columns) {
    TableScan scan = findTableScan(input);
    if (scan == null) {
      return false;
    }
    String partitionKey = PinotHintStrategyTable.getHintOption(scan.getHints(), PinotHintOptions.TABLE_HINT_OPTIONS,
        TableHintOptions.PARTITION_KEY);
    if (partitionKey == null) {
      return false;
    }
    for (int column : columns) {
      if (partitionKey.equals(getScanColumnName(input, column))) {
        return true;
      }
    }
    return false;
  }

  /// Returns the name of the table column that the given column of the input reads without changes, or `null`.
  @Nullable
  private static String getScanColumnName(RelNode input, int column) {
    RelNode rel = PinotRuleUtils.unboxRel(input);
    while (!(rel instanceof TableScan)) {
      if (rel instanceof Project) {
        RexNode expression = ((Project) rel).getProjects().get(column);
        if (!(expression instanceof RexInputRef)) {
          return null;
        }
        column = ((RexInputRef) expression).getIndex();
      }
      rel = PinotRuleUtils.unboxRel(rel.getInput(0));
    }
    return rel.getRowType().getFieldNames().get(column);
  }

  /// Returns the table scan that the input reads through projects and filters only, or `null`.
  @Nullable
  private static TableScan findTableScan(RelNode input) {
    RelNode rel = PinotRuleUtils.unboxRel(input);
    while (rel instanceof Project || rel instanceof Filter) {
      rel = PinotRuleUtils.unboxRel(rel.getInput(0));
    }
    return rel instanceof TableScan ? (TableScan) rel : null;
  }

  private static void mapInput(Mapping mapping, ImmutableBitSet columns, int oldOffset, int newOffset) {
    int newColumn = newOffset;
    for (int column : columns) {
      mapping.set(oldOffset + column, newColumn++);
    }
  }
}
