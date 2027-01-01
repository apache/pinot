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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.segment.spi.AggregationFunctionType;


/// Turns an inner join into a semi-join when the aggregate on top of it only needs to know whether each left row
/// has a match.
///
/// That holds when the aggregate (directly on the join, or on a project of it) reads only left columns, and every
/// aggregate call ignores duplicate input rows: `COUNT`, `SUM`, `AVG`, `LISTAGG` and `ARRAY_AGG` with `DISTINCT`,
/// `MIN`, `MAX`, `ANY_VALUE`, `BOOL_AND`, `BOOL_OR` and the distinct count, sum and average functions. A left row
/// joined to several right rows then counts once either way, so the semi-join returns the same result without
/// building the right side's rows into a hash table or multiplying left rows by their matches. For example
/// `SELECT count(DISTINCT a.k) FROM t a JOIN t b ON a.k = b.k WHERE b.s = 'x'`
/// becomes a semi-join of `a` with `b`, like `... WHERE a.k IN (SELECT k FROM t WHERE s = 'x')`.
///
/// Only equi-joins on at least one null-rejecting key with no other join condition are converted, because the
/// semi-join probe only checks that a key exists. Joins with distribution hints are left alone, since those were
/// chosen for the inner join. The semi-join keeps the join's hash distribution (a `join_strategy='hash'` hint is
/// added unless the query set a strategy), so the right side is not broadcast as a dynamic IN filter. Disabled by
/// default; enable with `usePlannerRules=AggregateJoinToSemiJoin`.
public class PinotAggregateJoinToSemiJoinRule extends RelOptRule {
  /// Pinot aggregation functions whose result does not change when an input row is repeated, in addition to
  /// `MIN`, `MAX` and the `DISTINCT` calls Pinot supports.
  private static final Set<String> DUPLICATE_INSENSITIVE_FUNCTIONS = Stream.of(AggregationFunctionType.ANYVALUE,
          AggregationFunctionType.BOOLAND,
          AggregationFunctionType.BOOLOR, AggregationFunctionType.DISTINCTCOUNT,
          AggregationFunctionType.DISTINCTCOUNTOFFHEAP, AggregationFunctionType.DISTINCTSUM,
          AggregationFunctionType.DISTINCTAVG, AggregationFunctionType.DISTINCTCOUNTBITMAP,
          AggregationFunctionType.DISTINCTCOUNTHLL, AggregationFunctionType.DISTINCTCOUNTRAWHLL,
          AggregationFunctionType.DISTINCTCOUNTSMARTHLL, AggregationFunctionType.DISTINCTCOUNTSMARTHLLPLUS,
          AggregationFunctionType.DISTINCTCOUNTHLLPLUS, AggregationFunctionType.DISTINCTCOUNTRAWHLLPLUS,
          AggregationFunctionType.DISTINCTCOUNTULL, AggregationFunctionType.DISTINCTCOUNTRAWULL,
          AggregationFunctionType.DISTINCTCOUNTSMARTULL, AggregationFunctionType.DISTINCTCOUNTTHETASKETCH,
          AggregationFunctionType.DISTINCTCOUNTRAWTHETASKETCH, AggregationFunctionType.DISTINCTCOUNTCPCSKETCH,
          AggregationFunctionType.DISTINCTCOUNTRAWCPCSKETCH, AggregationFunctionType.DISTINCTCOUNTMV,
          AggregationFunctionType.DISTINCTSUMMV, AggregationFunctionType.DISTINCTAVGMV,
          AggregationFunctionType.DISTINCTCOUNTBITMAPMV, AggregationFunctionType.DISTINCTCOUNTHLLMV,
          AggregationFunctionType.DISTINCTCOUNTRAWHLLMV, AggregationFunctionType.DISTINCTCOUNTHLLPLUSMV,
          AggregationFunctionType.DISTINCTCOUNTRAWHLLPLUSMV)
      .map(AggregationFunctionType::name)
      .collect(Collectors.toUnmodifiableSet());

  public static PinotAggregateJoinToSemiJoinRule instanceWithDescription(String description) {
    return new PinotAggregateJoinToSemiJoinRule(PinotRuleUtils.PINOT_REL_FACTORY, description);
  }

  public PinotAggregateJoinToSemiJoinRule(RelBuilderFactory factory, @Nullable String description) {
    super(operand(LogicalAggregate.class, any()), factory, description);
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    LogicalAggregate aggregate = call.rel(0);
    RelNode input = aggregate.getInput().stripped();
    LogicalProject project = null;
    if (input instanceof LogicalProject) {
      project = (LogicalProject) input;
      input = project.getInput().stripped();
    }
    if (!(input instanceof LogicalJoin join) || !canBecomeSemiJoin(join)) {
      return false;
    }
    int numLeftFields = join.getLeft().getRowType().getFieldCount();
    if (project != null) {
      // The project stays on top of the semi-join, which only has the left columns
      for (RexNode expression : project.getProjects()) {
        if (!readsOnlyLeft(RelOptUtil.InputFinder.bits(expression), numLeftFields)
            || !RexUtil.isDeterministic(expression) || RexOver.containsOver(expression)) {
          return false;
        }
      }
      return ignoresDuplicates(aggregate);
    }
    return readsOnlyLeft(usedColumns(aggregate), numLeftFields) && ignoresDuplicates(aggregate);
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    LogicalAggregate aggregate = call.rel(0);
    RelNode input = aggregate.getInput().stripped();
    // The left columns keep their positions in a semi-join, so the project and aggregate on top stay valid
    RelNode newInput;
    if (input instanceof LogicalProject project) {
      LogicalJoin join = (LogicalJoin) project.getInput().stripped();
      newInput = project.copy(project.getTraitSet(), List.of(toSemiJoin(join)));
    } else {
      newInput = toSemiJoin((LogicalJoin) input);
    }
    call.transformTo(aggregate.copy(aggregate.getTraitSet(), List.of(newInput)));
  }

  /// Whether the join can run as a semi-join: an inner equi-join on at least one key with no other condition (the
  /// semi-join probe only checks that a key exists), and no distribution hints, which were chosen for the inner join.
  private static boolean canBecomeSemiJoin(LogicalJoin join) {
    if (join.getJoinType() != JoinRelType.INNER) {
      return false;
    }
    // IS NOT DISTINCT FROM keys (filterNulls false) match null keys, which the semi-join probe never does
    List<Integer> leftKeys = new ArrayList<>();
    List<Integer> rightKeys = new ArrayList<>();
    List<Boolean> filterNulls = new ArrayList<>();
    RexNode remaining = RelOptUtil.splitJoinCondition(join.getLeft(), join.getRight(), join.getCondition(), leftKeys,
        rightKeys, filterNulls);
    if (leftKeys.isEmpty() || !remaining.isAlwaysTrue() || filterNulls.contains(false)) {
      return false;
    }
    Map<String, String> joinOptions = PinotHintOptions.JoinHintOptions.getJoinHintOptions(join);
    return joinOptions == null || (!joinOptions.containsKey(PinotHintOptions.JoinHintOptions.LEFT_DISTRIBUTION_TYPE)
        && !joinOptions.containsKey(PinotHintOptions.JoinHintOptions.RIGHT_DISTRIBUTION_TYPE));
  }

  private static LogicalJoin toSemiJoin(LogicalJoin join) {
    LogicalJoin semiJoin = join.copy(join.getTraitSet(), join.getCondition(), join.getLeft(), join.getRight(),
        JoinRelType.SEMI, join.isSemiJoinDone());
    // A join without a strategy hint runs as a hash join; keep that. Without the hint the semi-join would become a
    // dynamic broadcast, which pushes every right key into the left scan as an IN filter and is far slower when the
    // right side is large.
    if (PinotHintOptions.JoinHintOptions.getJoinStrategyHint(join) != null) {
      return semiJoin;
    }
    // Hint options are read from the first joinOptions hint, so set the strategy there and keep the others as they are
    List<RelHint> hints = new ArrayList<>();
    boolean strategySet = false;
    for (RelHint hint : join.getHints()) {
      if (!strategySet && hint.hintName.equals(PinotHintOptions.JOIN_HINT_OPTIONS)) {
        Map<String, String> joinOptions = new LinkedHashMap<>(hint.kvOptions);
        joinOptions.put(PinotHintOptions.JoinHintOptions.JOIN_STRATEGY,
            PinotHintOptions.JoinHintOptions.HASH_JOIN_STRATEGY);
        hints.add(RelHint.builder(hint.hintName).inheritPath(hint.inheritPath).hintOptions(joinOptions).build());
        strategySet = true;
      } else {
        hints.add(hint);
      }
    }
    if (!strategySet) {
      hints.add(RelHint.builder(PinotHintOptions.JOIN_HINT_OPTIONS).hintOption(
          PinotHintOptions.JoinHintOptions.JOIN_STRATEGY, PinotHintOptions.JoinHintOptions.HASH_JOIN_STRATEGY).build());
    }
    return (LogicalJoin) semiJoin.withHints(hints);
  }

  /// Returns the input columns the aggregate reads: group keys, call arguments, filters, orderings and distinct keys.
  private static ImmutableBitSet usedColumns(LogicalAggregate aggregate) {
    ImmutableBitSet.Builder used = ImmutableBitSet.builder().addAll(aggregate.getGroupSet());
    for (AggregateCall aggCall : aggregate.getAggCallList()) {
      used.addAll(aggCall.getArgList());
      if (aggCall.filterArg >= 0) {
        used.set(aggCall.filterArg);
      }
      used.addAll(aggCall.getCollation().getKeys());
      if (aggCall.distinctKeys != null) {
        used.addAll(aggCall.distinctKeys);
      }
    }
    return used.build();
  }

  private static boolean readsOnlyLeft(ImmutableBitSet columns, int numLeftFields) {
    return columns.isEmpty() || columns.length() <= numLeftFields;
  }

  /// Whether every aggregate call gives the same result when an input row is repeated.
  private static boolean ignoresDuplicates(LogicalAggregate aggregate) {
    for (AggregateCall aggCall : aggregate.getAggCallList()) {
      SqlKind kind = aggCall.getAggregation().getKind();
      if (kind == SqlKind.MIN || kind == SqlKind.MAX) {
        continue;
      }
      String name = AggregationFunctionType.getNormalizedAggregationFunctionName(aggCall.getAggregation().getName());
      // Pinot applies DISTINCT only to these functions and ignores it on the others (see
      // PinotAggregateExchangeNodeInsertRule), so a DISTINCT on any other function does not make it safe
      if (aggCall.isDistinct() && (kind == SqlKind.COUNT || kind == SqlKind.SUM || kind == SqlKind.SUM0
          || kind == SqlKind.AVG || kind == SqlKind.LISTAGG || name.equals(AggregationFunctionType.ARRAYAGG.name()))) {
        continue;
      }
      if (!DUPLICATE_INSENSITIVE_FUNCTIONS.contains(name)) {
        return false;
      }
    }
    return true;
  }
}
