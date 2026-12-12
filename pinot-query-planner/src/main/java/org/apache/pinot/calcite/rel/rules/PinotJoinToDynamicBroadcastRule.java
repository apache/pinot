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

import com.google.common.base.Preconditions;
import java.util.Map;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.rel.RelDistributions;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.logical.PinotLogicalExchange;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.query.context.PlannerContext;


/// Special rule for Pinot, this rule transposing an INNER JOIN into dynamic broadcast join for the leaf stage.
///
/// Consider the following INNER JOIN plan
///
///                  ...                                     ...
///                   |                                       |
///             \[ Transform \]                           \[ Transform \]
///                   |                                       |
///             \[ Inner Join \]                     \[ Pass-through xChange \]
///             /            \                          /
///        \[xChange\]      \[xChange\]              \[Inner Join\] <----
///           /                \                      /            \
///     \[ Transform \]     \[ Transform \]         \[ Transform \]       \
///          |                  |                    |               \
///     [Proj/Filter]     [Proj/Filter]         [Proj/Filter]  <------\
///          |                  |                    |                 \
///     [Table Scan ]     [Table Scan ]         [Table Scan ]       \[xChange\]
///                                                                      \
///                                                                 \[ Transform \]
///                                                                       |
///                                                                 [Proj/Filter]
///                                                                       |
///                                                                 [Table Scan ]
///
/// This rule is one part of the overall mechanism and this rule only does the following
///
///                 ...                                      ...
///                  |                                        |
///            \[ Transform \]                             \[ Transform \]
///                  |                                       /
///            [ Inner Join ]                     [Pass-through xChange]
///            /            \                            /
///       \[xChange\]      \[xChange\]          |----[Dyn. Broadcast]   <-----
///          /                \             |           |                 \
///    \[ Transform \]     \[ Transform \]      |----> \[ Inner Join \]      \[xChange\]
///         |                  |            |           |                   \
///    \[Proj/Filter\]     \[Proj/Filter\]      |      \[ Transform \]       \[ Transform \]
///         |                  |            |          |                    |
///    \[Table Scan \]     \[Table Scan \]      |----> \[Proj/Filter\]       \[Proj/Filter\]
///                                                     |                    |
///                                                \[Table Scan \]       \[Table Scan \]
///
/// The next part to extend the Dynamic broadcast into the Proj/Filter operator happens in the runtime.
///
/// This rewrite is only useful if we can ensure that:
///
/// - new plan can leverage the indexes and fast filtering of the leaf-stage Pinot server processing logic.
/// - data sending over xChange should be relatively small comparing to data would've been selected out if the dynamic
///   broadcast is not applied.
/// - since leaf-stage operator can only process a typical Pinot V1 engine chain-operator chain. This means the entire
///   right-table will be ship over and persist in memory before the dynamic broadcast can occur. memory foot print
///   will be high so this rule should be use carefully until we have cost-based optimization.
/// - if the dynamic broadcast stage is broadcasting to a left-table that's pre-partitioned with the join key, then
///   the right-table will be ship over and persist in memory using hash distribution. memory foot print will be
///   relatively low comparing to non-partitioned.
/// - if the dynamic broadcast stage operating on a table with the same partition scheme as the left-table, then there
///   is not going to be any network shuffling overhead. both memory and latency overhead will be low.
///
/// The `right_distribution_type` join hint picks the distribution of the xChange that ships the right table, see
/// [#getRightDistributionType]. The left table is not shipped, so a join hinted with a `left_distribution_type` other
/// than `local` is left as a hash join.
///
/// TODO #1: Only support SEMI-JOIN, once JOIN operator is supported by leaf-stage we should allow it to match
///   @see <a href="https://github.com/apache/pinot/pull/10565/>
/// TODO #2: Only convert to dynamic broadcast from right-to-left, allow option to specify dynamic broadcast direction.
/// TODO #3: Only convert to dynamic broadcast if left is leaf stage, allow the option for intermediate stage.
/// TODO #4: currently adding a pass-through after join, support leaf-stage to chain arbitrary operator(s) next.
public class PinotJoinToDynamicBroadcastRule extends RelOptRule {
  public static final PinotJoinToDynamicBroadcastRule INSTANCE =
      new PinotJoinToDynamicBroadcastRule(PinotRuleUtils.PINOT_REL_FACTORY);

  public PinotJoinToDynamicBroadcastRule(RelBuilderFactory factory) {
    super(operand(Join.class, any()), factory, null);
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    Join join = call.rel(0);
    if (!isDynamicBroadcastCandidate(join)) {
      return false;
    }

    // Apply this rule if the left side can be pushed as dynamic exchange
    RelNode left = ((HepRelVertex) join.getLeft()).getCurrentRel();
    RelNode right = ((HepRelVertex) join.getRight()).getCurrentRel();
    return left instanceof Exchange && right instanceof Exchange && PinotRuleUtils.canPushDynamicBroadcastToLeaf(
        left.getInput(0));
  }

  /// Returns whether this rule rewrites `join` into a dynamic broadcast join once the exchanges of `join` are
  /// inserted. The inputs of `join` must not be exchanges yet, and the joins under it must already have theirs.
  static boolean isDynamicBroadcast(RelOptRuleCall call, Join join) {
    Context context = call.getPlanner().getContext();
    PlannerContext plannerContext = context != null ? context.unwrap(PlannerContext.class) : null;
    if (plannerContext != null && !plannerContext.getEnvConfig().defaultEnableDynamicFilteringSemiJoin()) {
      return false;
    }
    return isDynamicBroadcastCandidate(join) && runsInLeafStage(join.getLeft());
  }

  /// Returns whether `join` becomes a dynamic broadcast join when its left input can run in the leaf stage.
  ///
  /// A dynamic broadcast join keeps its left rows in the leaf stage that scans them. A join hinted with a
  /// `left_distribution_type` other than `local` is therefore not a candidate, and runs as a hash join that moves its
  /// left rows as hinted.
  ///
  /// @throws IllegalArgumentException if a join hinted with such a left distribution type is also hinted with the
  ///                                  dynamic broadcast join strategy
  static boolean isDynamicBroadcastCandidate(Join join) {
    // Do not apply this rule if join strategy is explicitly set to something other than dynamic broadcast
    Map<String, String> joinHintOptions = PinotHintOptions.JoinHintOptions.getJoinHintOptions(join);
    String joinStrategy =
        joinHintOptions != null ? joinHintOptions.get(PinotHintOptions.JoinHintOptions.JOIN_STRATEGY) : null;
    if (joinStrategy != null && !joinStrategy.equals(
        PinotHintOptions.JoinHintOptions.DYNAMIC_BROADCAST_JOIN_STRATEGY)) {
      return false;
    }

    // Do not apply this rule if it is not a SEMI join
    JoinInfo joinInfo = join.analyzeCondition();
    if (join.getJoinType() != JoinRelType.SEMI
        || !joinInfo.nonEquiConditions.isEmpty()
        || joinInfo.leftKeys.size() != 1) {
      return false;
    }

    // Do not apply this rule if the left rows are hinted to move
    if (joinHintOptions == null) {
      return true;
    }
    PinotHintOptions.DistributionType leftDistributionType =
        PinotHintOptions.JoinHintOptions.getLeftDistributionType(joinHintOptions);
    if (leftDistributionType == null || leftDistributionType == PinotHintOptions.DistributionType.LOCAL) {
      return true;
    }
    Preconditions.checkArgument(joinStrategy == null,
        "Dynamic broadcast join keeps its left rows in the leaf stage that scans them, so its left distribution type "
            + "can only be LOCAL, got: %s", leftDistributionType);
    return false;
  }

  /// Returns whether `node` runs in the leaf stage once this rule has run: it reads a table scan through `Project` and
  /// `Filter` nodes, and through the left input of the joins this rule rewrites. Does not check whether this rule is
  /// enabled.
  ///
  /// This rule runs after the rules that insert the exchanges, and removes the exchange on the left input of a join it
  /// rewrites. The joins under `node` must therefore already have their exchanges.
  static boolean runsInLeafStage(RelNode node) {
    node = PinotRuleUtils.unboxRel(node);
    while (true) {
      if (node instanceof Project || node instanceof Filter) {
        node = PinotRuleUtils.unboxRel(node.getInput(0));
      } else if (node instanceof Join && isDynamicBroadcastCandidate((Join) node)) {
        RelNode left = PinotRuleUtils.unboxRel(((Join) node).getLeft());
        if (!(left instanceof Exchange)) {
          return false;
        }
        node = PinotRuleUtils.unboxRel(left.getInput(0));
      } else {
        return node instanceof TableScan;
      }
    }
  }

  /// Returns how the right rows of the dynamic broadcast `join` reach the leaf stage that runs it: as hinted with
  /// `right_distribution_type`, or else LOCAL when the join is hinted `is_colocated_by_join_keys`, and BROADCAST
  /// otherwise.
  static PinotHintOptions.DistributionType getRightDistributionType(Join join) {
    Map<String, String> joinHintOptions = PinotHintOptions.JoinHintOptions.getJoinHintOptions(join);
    if (joinHintOptions == null) {
      return PinotHintOptions.DistributionType.BROADCAST;
    }
    PinotHintOptions.DistributionType rightDistributionType =
        PinotHintOptions.JoinHintOptions.getRightDistributionType(joinHintOptions);
    if (rightDistributionType != null) {
      return rightDistributionType;
    }
    // TODO: Automatically figure out table colocation. In order to do that, distribution trait must be propagated
    //       before applying this rule.
    return Boolean.parseBoolean(joinHintOptions.get(PinotHintOptions.JoinHintOptions.IS_COLOCATED_BY_JOIN_KEYS))
        ? PinotHintOptions.DistributionType.LOCAL
        : PinotHintOptions.DistributionType.BROADCAST;
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    Join join = call.rel(0);
    Exchange left = (Exchange) ((HepRelVertex) join.getLeft()).getCurrentRel();
    Exchange right = (Exchange) ((HepRelVertex) join.getRight()).getCurrentRel();

    RelNode rightInput = right.getInput();
    PinotHintOptions.DistributionType rightDistributionType = getRightDistributionType(join);
    PinotLogicalExchange newRight;
    switch (rightDistributionType) {
      case LOCAL:
        // NOTE: We use SINGLETON to represent local distribution. No key is added, so that it is never switched to
        //       HASH distribution: every worker of the leaf stage needs all the rows of its local sender.
        newRight =
            PinotLogicalExchange.create(rightInput, RelDistributions.SINGLETON, PinotRelExchangeType.PIPELINE_BREAKER,
                true);
        break;
      case HASH:
        // Force pre-partitioned exchange when colocated join hint is provided
        newRight = PinotLogicalExchange.create(rightInput, RelDistributions.hash(join.analyzeCondition().rightKeys),
            PinotRelExchangeType.PIPELINE_BREAKER, PinotHintOptions.JoinHintOptions.isColocatedByJoinKeys(join));
        break;
      case BROADCAST:
        newRight = PinotLogicalExchange.create(rightInput, RelDistributions.BROADCAST_DISTRIBUTED,
            PinotRelExchangeType.PIPELINE_BREAKER, false);
        break;
      case RANDOM:
        newRight = PinotLogicalExchange.create(rightInput, RelDistributions.RANDOM_DISTRIBUTED,
            PinotRelExchangeType.PIPELINE_BREAKER, false);
        break;
      default:
        throw new IllegalStateException("Unsupported distribution type: " + rightDistributionType);
    }

    call.transformTo(join.copy(join.getTraitSet(), join.getCondition(), left.getInput(), newRight, join.getJoinType(),
        join.isSemiJoinDone()));
  }
}
