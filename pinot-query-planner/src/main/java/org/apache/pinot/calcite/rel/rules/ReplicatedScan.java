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
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexNode;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.hint.PinotHintStrategyTable;
import org.apache.pinot.spi.utils.CommonConstants.Segment.BuiltInVirtualColumn;


/// The scan of a table hinted `is_replicated='true'` in a stage, and which of its rows each worker of the stage holds.
///
/// This is the single place that knows what an operator does to the rows of a replicated table. Planner code that
/// depends on it must ask this class instead of walking the plan itself, so that all of it agrees. An operator that is
/// not known here makes the rows [Rows#UNKNOWN], and a plan must not send such rows to another stage. So does an
/// expression like `RAND()`, which each worker evaluates on its own, and the `$hostName` column, which holds the name
/// of the server that runs the worker.
///
/// @param scan the scan of the replicated table
/// @param rows which rows each worker of the stage holds, after the operators above the scan
record ReplicatedScan(TableScan scan, Rows rows) {
  enum Rows {
    /// Every worker holds the same rows.
    SAME,
    /// The workers hold different rows, because an `IN` filter keeps different rows on each of them.
    SPLIT,
    /// The rows go through an operator with an unknown effect on which worker holds them, or through an expression
    /// whose value differs from one worker to the next.
    UNKNOWN
  }

  /// Returns the scan of a replicated table in the stage that runs `node`, or `null` if the stage does not have one.
  /// Only `node` and the operators below it count. The walk ends at the exchanges, so a join without exchanges yet is
  /// not a stage of its own.
  @Nullable
  static ReplicatedScan find(RelNode node) {
    node = PinotRuleUtils.unboxRel(node);
    if (node instanceof Exchange) {
      return null;
    }
    if (node instanceof TableScan scan) {
      return isReplicated(scan) ? new ReplicatedScan(scan, Rows.SAME) : null;
    }
    // A Correlate is an UNNEST, which expands each row of its left input. An Aggregate that needs all the rows on one
    // worker gets an exchange later, which makes it the receiver of the rows.
    if (node instanceof Project || node instanceof Filter || node instanceof Aggregate || node instanceof Correlate) {
      ReplicatedScan input = find(node.getInput(0));
      return input != null && differsBetweenWorkers(node) ? new ReplicatedScan(input.scan, Rows.UNKNOWN) : input;
    }
    if (PinotJoinToDynamicBroadcastRule.isDynamicBroadcastJoin(node)) {
      ReplicatedScan left = find(node.getInput(0));
      if (left != null && differsBetweenWorkers(node)) {
        return new ReplicatedScan(left.scan, Rows.UNKNOWN);
      }
      return left != null && left.rows == Rows.SAME && !sendsSameRowsToAllWorkers(node.getInput(1))
          ? new ReplicatedScan(left.scan, Rows.SPLIT)
          : left;
    }
    // A lookup join reads its right table from memory
    List<RelNode> inputs = node instanceof Join join && PinotHintOptions.JoinHintOptions.useLookupJoinStrategy(join)
        ? List.of(join.getLeft())
        : node.getInputs();
    for (RelNode input : inputs) {
      ReplicatedScan replicatedScan = find(input);
      if (replicatedScan != null) {
        return new ReplicatedScan(replicatedScan.scan, Rows.UNKNOWN);
      }
    }
    return null;
  }

  /// Returns whether every worker that runs `node` holds the same rows, because it reads a replicated table.
  static boolean isSameOnEveryWorker(RelNode node) {
    ReplicatedScan replicatedScan = find(node);
    return replicatedScan != null && replicatedScan.rows == Rows.SAME;
  }

  private static boolean isReplicated(TableScan scan) {
    return Boolean.parseBoolean(
        PinotHintStrategyTable.getHintOption(scan.getHints(), PinotHintOptions.TABLE_HINT_OPTIONS,
            PinotHintOptions.TableHintOptions.IS_REPLICATED));
  }

  /// Returns whether two workers can compute different rows in `node` from the same rows of its first input: it
  /// evaluates an expression whose value can change from one evaluation to the next, or it reads the name of the
  /// server. `node` is a `Project`, a `Filter`, an `Aggregate`, a `Correlate` or a `Join`.
  private static boolean differsBetweenWorkers(RelNode node) {
    List<RelDataTypeField> inputFields = node.getInput(0).getRowType().getFieldList();
    if (node instanceof Aggregate aggregate) {
      return readsServerName(inputFields, RelOptUtil.getAllFields(aggregate));
    }
    if (node instanceof Correlate correlate) {
      return readsServerName(inputFields, correlate.getRequiredColumns())
          || !computesSameArraysOnEveryWorker(correlate.getRight());
    }
    List<RexNode> expressions;
    if (node instanceof Project project) {
      expressions = project.getProjects();
    } else if (node instanceof Filter filter) {
      expressions = List.of(filter.getCondition());
    } else {
      expressions = List.of(((Join) node).getCondition());
    }
    for (RexNode expression : expressions) {
      if (!PinotRuleUtils.isRelocatable(expression)
          || readsServerName(inputFields, RelOptUtil.InputFinder.bits(expression))) {
        return true;
      }
    }
    return false;
  }

  /// Returns whether one of the given columns of an operator's first input is `$hostName`. The columns that are past
  /// the first input, as in the condition of a join, belong to another input.
  private static boolean readsServerName(List<RelDataTypeField> inputFields, Iterable<Integer> columns) {
    for (int column : columns) {
      if (column < inputFields.size() && inputFields.get(column).getName().equals(BuiltInVirtualColumn.HOSTNAME)) {
        return true;
      }
    }
    return false;
  }

  /// Returns whether the right input of an UNNEST, which computes the arrays to expand for each row of the left input,
  /// computes the same arrays on every worker.
  private static boolean computesSameArraysOnEveryWorker(RelNode node) {
    node = PinotRuleUtils.unboxRel(node);
    if (node instanceof Values) {
      return true;
    }
    if (node instanceof Uncollect) {
      return computesSameArraysOnEveryWorker(node.getInput(0));
    }
    return (node instanceof Project || node instanceof Filter)
        && !differsBetweenWorkers(node)
        && computesSameArraysOnEveryWorker(node.getInput(0));
  }

  /// Returns whether the right input of a dynamic broadcast join brings the same rows to every worker.
  private static boolean sendsSameRowsToAllWorkers(RelNode pipelineBreaker) {
    Exchange exchange = (Exchange) PinotRuleUtils.unboxRel(pipelineBreaker);
    RelDistribution.Type distributionType = exchange.getDistribution().getType();
    return distributionType == RelDistribution.Type.BROADCAST_DISTRIBUTED
        || (distributionType == RelDistribution.Type.SINGLETON && isSameOnEveryWorker(exchange.getInput()));
  }
}
