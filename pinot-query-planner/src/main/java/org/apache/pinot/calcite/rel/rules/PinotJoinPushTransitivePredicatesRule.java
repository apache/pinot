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

import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.JoinPushTransitivePredicatesRule;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;


/// [JoinPushTransitivePredicatesRule] with two Pinot changes. Both only skip pushes.
///
/// - No push into the right input of a lookup join, as in [PinotFilterJoinRule].
/// - No push into either input when the join condition reads an `ARRAY_TO_MV` column, see [#readsArrayToMvColumn].
///   Such a column holds all the values of a multi-value column. The leaf stage matches a row when any value matches,
///   but for `<>`, `NOT IN` and `NOT LIKE` only when no value matches. So a predicate on the column is not a predicate
///   on the one value that the join compares, and an inferred predicate is wrong in both directions. With `m` an alias
///   of `ARRAY_TO_MV(tags)` and a row with the values `a` and `b`:
///   - Into the other input: `m IN (SELECT id FROM t WHERE id = 'a') AND m IN (SELECT id FROM t WHERE kind = 'b')`
///     must not add `id = 'a'` to the second subquery, because the row matches both.
///   - Into the input with the column: `m IN (SELECT id FROM t WHERE id <> 'a')` must not add `m <> 'a'` to the
///     scan, because the row matches `b`.
///
///   Only the semi-join form of such a join runs (see `ArrayToMvValidationVisitor`), and its dynamic filter
///   `expr IN (values)` already filters the input with the column.
public class PinotJoinPushTransitivePredicatesRule extends JoinPushTransitivePredicatesRule {

  protected PinotJoinPushTransitivePredicatesRule(Config config) {
    super(config);
  }

  public static final PinotJoinPushTransitivePredicatesRule INSTANCE
      = new PinotJoinPushTransitivePredicatesRule(Config.DEFAULT);

  public static PinotJoinPushTransitivePredicatesRule instanceWithDescription(String description) {
    return new PinotJoinPushTransitivePredicatesRule((Config) Config.DEFAULT.withDescription(description));
  }

  // Following code are copy-pasted from Calcite, and modified to not push down filter into right side of lookup join,
  // or into either side when the join condition reads an ARRAY_TO_MV column.
  //@formatter:off
  @Override
  public void onMatch(RelOptRuleCall call) {
    Join join = call.rel(0);
    final RelMetadataQuery mq = call.getMetadataQuery();
    RelOptPredicateList preds = mq.getPulledUpPredicates(join);

    if (preds.leftInferredPredicates.isEmpty()
        && preds.rightInferredPredicates.isEmpty()) {
      return;
    }

    // PINOT MODIFICATION to not push down filter into either side when the join condition reads an ARRAY_TO_MV column.
    if (readsArrayToMvColumn(join)) {
      return;
    }

    final RelBuilder relBuilder = call.builder();

    RelNode left = join.getLeft();
    if (!preds.leftInferredPredicates.isEmpty()) {
      RelNode curr = left;
      left = relBuilder.push(left)
          .filter(preds.leftInferredPredicates).build();
      call.getPlanner().onCopy(curr, left);
    }

    // PINOT MODIFICATION to not push down filter into right side of lookup join.
    boolean canPushRight = !PinotHintOptions.JoinHintOptions.useLookupJoinStrategy(join);

    RelNode right = join.getRight();
    if (canPushRight && !preds.rightInferredPredicates.isEmpty()) {
      RelNode curr = right;
      right = relBuilder.push(right)
          .filter(preds.rightInferredPredicates).build();
      call.getPlanner().onCopy(curr, right);
    }

    RelNode newRel =
        join.copy(join.getTraitSet(), join.getCondition(), left, right,
            join.getJoinType(), join.isSemiJoinDone());
    call.getPlanner().onCopy(join, newRel);

    call.transformTo(newRel);
  }
  //@formatter:on

  /// Returns whether the condition of `join` contains `ARRAY_TO_MV` or reads a column of an input that can hold an
  /// `ARRAY_TO_MV` value, see [PinotRuleUtils#arrayToMvColumns].
  private static boolean readsArrayToMvColumn(Join join) {
    RexNode condition = join.getCondition();
    if (PinotProjectJoinTransposeRule.containsArrayToMv(condition)) {
      return true;
    }
    ImmutableBitSet columns = PinotRuleUtils.arrayToMvColumns(join.getLeft())
        .union(PinotRuleUtils.arrayToMvColumns(join.getRight()).shift(join.getLeft().getRowType().getFieldCount()));
    return RelOptUtil.InputFinder.bits(condition).intersects(columns);
  }
}
