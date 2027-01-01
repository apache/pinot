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
import com.google.common.collect.ImmutableList;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowBounds;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.calcite.util.Util;
import org.apache.pinot.calcite.rel.hint.PinotHintStrategyTable;
import org.apache.pinot.calcite.sql.fun.PinotOperatorTable;
import org.apache.pinot.common.function.sql.PinotSqlFunction;


public class PinotRuleUtils {
  private PinotRuleUtils() {
  }

  public static final RelBuilder.Config PINOT_REL_CONFIG =
      RelBuilder.Config.DEFAULT.withPruneInputOfAggregate(false).withPushJoinCondition(true).withAggregateUnique(true);

  public static final RelBuilderFactory PINOT_REL_FACTORY =
      RelBuilder.proto(Contexts.of(RelFactories.DEFAULT_STRUCT, PINOT_REL_CONFIG));

  public static final SqlToRelConverter.Config PINOT_SQL_TO_REL_CONFIG = SqlToRelConverter.config()
      .withHintStrategyTable(PinotHintStrategyTable.PINOT_HINT_STRATEGY_TABLE)
      .withTrimUnusedFields(true)
      // TODO: expansion is deprecated in Calcite; we need to move to the default value of false here which will be the
      //       only supported option in Calcite going forward. This will probably require some changes in the planner
      //       rules in order to support things like scalar query filters.
      .withExpand(true)
      .withInSubQueryThreshold(Integer.MAX_VALUE)
      .withRelBuilderFactory(PINOT_REL_FACTORY);

  public static RelNode unboxRel(RelNode rel) {
    if (rel instanceof HepRelVertex) {
      return ((HepRelVertex) rel).getCurrentRel();
    } else {
      return rel;
    }
  }

  /// Appends literal arguments to the immediate project, preserving existing column references.
  public static RelNode appendAggregateLiterals(RelNode input, List<RexNode> literals) {
    RelNode rel = unboxRel(input);
    if (rel instanceof Project) {
      Project project = (Project) rel;
      List<RexNode> projects = new ArrayList<>(project.getProjects());
      projects.addAll(literals);
      return LogicalProject.create(project.getInput(), project.getHints(), projects, (List<String>) null, Set.of());
    }
    RexBuilder rexBuilder = input.getCluster().getRexBuilder();
    List<RexNode> projects = new ArrayList<>(input.getRowType().getFieldCount() + literals.size());
    for (int i = 0; i < input.getRowType().getFieldCount(); i++) {
      projects.add(rexBuilder.makeInputRef(input, i));
    }
    projects.addAll(literals);
    return LogicalProject.create(input, List.of(), projects, (List<String>) null, Set.of());
  }

  public static boolean isExchange(RelNode rel) {
    return unboxRel(rel) instanceof Exchange;
  }

  public static boolean isProject(RelNode rel) {
    return unboxRel(rel) instanceof Project;
  }

  public static boolean isJoin(RelNode rel) {
    return unboxRel(rel) instanceof Join;
  }

  public static boolean isAggregate(RelNode rel) {
    return unboxRel(rel) instanceof Aggregate;
  }

  /// utility logic to determine if a JOIN can be pushed down to the leaf-stage execution and leverage the
  /// segment-local info (indexing and others) to speed up the execution.
  ///
  /// The logic here is that the "row-representation" of the relation must not have changed. E.g.
  ///
  /// - `RelNode` that are single-in, single-out are possible (Project/Filter/)
  /// - `Join` can be stacked on top if we only consider SEMI-JOIN
  /// - `Window` should be allowed but we don't have impl for Window on leaf, so not yet included.
  /// - `Sort` should be allowed but we need to reorder Sort and Join first, so not yet included.
  public static boolean canPushDynamicBroadcastToLeaf(RelNode relNode) {
    // TODO 1: optimize this part out as it is not efficient to scan the entire subtree for exchanges;
    //    we should cache the stats in the node (potentially using Trait, e.g. marking LeafTrait & IntermediateTrait)
    // TODO 2: this part is similar to how ServerPlanRequestVisitor determines leaf-stage boundary;
    //    we should refactor and merge both logic
    // TODO 3: for JoinNode, currently this only works towards left-side;
    //    we should support both left and right.
    // TODO 4: for JoinNode, currently this only works for SEMI-JOIN, INNER-JOIN can bring in rows from both sides;
    //    we should check only the non-pipeline-breaker side columns are accessed.
    relNode = PinotRuleUtils.unboxRel(relNode);

    if (relNode instanceof TableScan) {
      // reaching table means it is plan-able.
      return true;
    } else if (relNode instanceof Project || relNode instanceof Filter) {
      // reaching single-in, single-out RelNode means we can continue downward.
      return canPushDynamicBroadcastToLeaf(relNode.getInput(0));
    } else if (relNode instanceof Join) {
      // always check only the left child for dynamic broadcast
      return canPushDynamicBroadcastToLeaf(((Join) relNode).getLeft());
    } else {
      // for all others we don't allow dynamic broadcast
      return false;
    }
  }

  public static String extractFunctionName(RexCall function) {
    SqlKind funcSqlKind = function.getOperator().getKind();
    return funcSqlKind == SqlKind.OTHER_FUNCTION ? function.getOperator().getName() : funcSqlKind.name();
  }

  /// Returns whether `node` evaluates to the same result no matter where in the plan it sits, and can therefore be
  /// relocated -- pushed below a join, duplicated onto another input, and so on.
  ///
  /// An expression must be clear of three axes of variability:
  ///
  /// - [SqlOperator#isDeterministic()] -- `false` for `rand()`, `UUID_V4`, `UUID_V7` and Calcite's own `RAND` /
  ///   `RAND_INTEGER`.
  /// - [SqlOperator#isDynamicFunction()] -- Calcite's own "fold once per query, never re-evaluate" marker, used by
  ///   `CURRENT_TIMESTAMP` and friends.
  /// - [PinotSqlFunction#isVolatile()] -- Pinot's equivalent marker, `true` for `FunctionVolatility.VOLATILE`
  ///   functions such as `now()`, `ago()` and `stageId()`. These deliberately stay `isDeterministic() == true` so that
  ///   [PinotEvaluateLiteralRule] can still fold them once at plan time, which is precisely why
  ///   [SqlOperator#isDeterministic()] alone does not catch them.
  ///
  /// [PinotOperatorTable#ARRAY_TO_MV] is the one exception. It is marked non-deterministic (and so volatile) only to
  /// stop Calcite from simplifying MV predicates such as `ARRAY_TO_MV(col) = 'a' AND ARRAY_TO_MV(col) = 'b'` to
  /// `false`. Its value depends only on its row, so its own flags are ignored here. Its operands are still checked.
  ///
  /// Relocating an expression that fails this check changes how many times, and in what context, it is evaluated --
  /// which changes query results. `FunctionVolatility.STABLE` deliberately passes: it is constant within a single
  /// query, so moving it is safe.
  ///
  /// Note this is a predicate that callers must apply; it is not enforced globally. Only [PinotFilterJoinRule]
  /// consults it today, so other rules that relocate expressions can still move volatile ones.
  public static boolean isRelocatable(RexNode node) {
    try {
      node.accept(new RexVisitorImpl<Void>(true) {
        @Override
        public Void visitCall(RexCall call) {
          SqlOperator operator = call.getOperator();
          boolean isVariable = !operator.isDeterministic() || operator.isDynamicFunction()
              || (operator instanceof PinotSqlFunction && ((PinotSqlFunction) operator).isVolatile());
          if (isVariable && operator != PinotOperatorTable.ARRAY_TO_MV) {
            throw Util.FoundOne.NULL;
          }
          return super.visitCall(call);
        }
      });
      return true;
    } catch (Util.FoundOne e) {
      Util.swallow(e, null);
      return false;
    }
  }

  public static class WindowUtils {
    // Supported window functions
    // OTHER_FUNCTION supported are: BOOL_AND, BOOL_OR
    private static final EnumSet<SqlKind> SUPPORTED_WINDOW_FUNCTION_KIND =
        EnumSet.of(SqlKind.SUM, SqlKind.SUM0, SqlKind.MIN, SqlKind.MAX, SqlKind.COUNT, SqlKind.AVG, SqlKind.ROW_NUMBER,
            SqlKind.RANK, SqlKind.DENSE_RANK, SqlKind.NTILE, SqlKind.LAG, SqlKind.LEAD, SqlKind.FIRST_VALUE,
            SqlKind.LAST_VALUE, SqlKind.OTHER_FUNCTION);

    public static void validateWindows(Window window) {
      int numGroups = window.groups.size();
      // For Phase 1 we only handle single window groups
      Preconditions.checkState(numGroups == 1,
          String.format("Currently only 1 window group is supported, query has %d groups", numGroups));

      // Validate that only supported window aggregation functions are present
      Window.Group windowGroup = window.groups.get(0);
      validateWindowAggCallsSupported(windowGroup);

      // Validate the frame
      validateWindowFrames(window, windowGroup);
    }

    /// Replaces the reference to literal arguments in the window group with the actual literal values.
    /// NOTE: [Window] has a field called "constants" which contains the literal values. If the input reference is
    /// beyond the window input size, it is a reference to the constants.
    public static Window.Group updateLiteralArgumentsInWindowGroup(Window window) {
      Window.Group oldWindowGroup = window.groups.get(0);
      RelNode input = unboxRel(window.getInput());
      int numInputFields = input.getRowType().getFieldCount();
      List<RexNode> projects = input instanceof Project ? ((Project) input).getProjects() : null;

      List<Window.RexWinAggCall> newAggCallWindow = new ArrayList<>(oldWindowGroup.aggCalls.size());
      boolean windowChanged = false;
      for (Window.RexWinAggCall oldAggCall : oldWindowGroup.aggCalls) {
        boolean changed = false;
        List<RexNode> oldOperands = oldAggCall.getOperands();
        List<RexNode> newOperands = new ArrayList<>(oldOperands.size());
        for (RexNode oldOperand : oldOperands) {
          RexLiteral literal = getLiteral(oldOperand, numInputFields, window.constants, projects);
          if (literal != null) {
            newOperands.add(literal);
            changed = true;
            windowChanged = true;
          } else {
            newOperands.add(oldOperand);
          }
        }
        if (changed) {
          newAggCallWindow.add(
              new Window.RexWinAggCall((SqlAggFunction) oldAggCall.getOperator(), oldAggCall.type, newOperands,
                  oldAggCall.ordinal, oldAggCall.distinct, oldAggCall.ignoreNulls));
        } else {
          newAggCallWindow.add(oldAggCall);
        }
      }

      RexWindowBound lowerBound = oldWindowGroup.lowerBound;
      RexNode offset = lowerBound.getOffset();
      if (offset != null) {
        RexLiteral literal = getLiteral(offset, numInputFields, window.constants, projects);
        if (literal == null) {
          throw new IllegalStateException(
              "Could not read window lower bound literal value from window group: " + oldWindowGroup);
        }
        lowerBound = lowerBound.isPreceding() ? RexWindowBounds.preceding(literal) : RexWindowBounds.following(literal);
        windowChanged = true;
      }
      RexWindowBound upperBound = oldWindowGroup.upperBound;
      offset = upperBound.getOffset();
      if (offset != null) {
        RexLiteral literal = getLiteral(offset, numInputFields, window.constants, projects);
        if (literal == null) {
          throw new IllegalStateException(
              "Could not read window upper bound literal value from window group: " + oldWindowGroup);
        }
        upperBound = upperBound.isFollowing() ? RexWindowBounds.following(literal) : RexWindowBounds.preceding(literal);
        windowChanged = true;
      }

      return windowChanged ? new Window.Group(oldWindowGroup.keys, oldWindowGroup.isRows, lowerBound, upperBound,
          oldWindowGroup.exclude, oldWindowGroup.orderKeys, newAggCallWindow) : oldWindowGroup;
    }

    private static void validateWindowAggCallsSupported(Window.Group windowGroup) {
      for (Window.RexWinAggCall aggCall : windowGroup.aggCalls) {
        SqlKind aggKind = aggCall.getKind();
        Preconditions.checkState(SUPPORTED_WINDOW_FUNCTION_KIND.contains(aggKind),
            String.format("Unsupported Window function kind: %s. Only aggregation functions are supported!", aggKind));
      }
    }

    private static void validateWindowFrames(Window window, Window.Group windowGroup) {
      if (windowGroup.isRows) {
        // ROWS frames support any (physical row count) offset bounds.
        return;
      }

      RexWindowBound lowerBound = windowGroup.lowerBound;
      RexWindowBound upperBound = windowGroup.upperBound;
      boolean lowerIsOffset = !lowerBound.isUnbounded() && !lowerBound.isCurrentRow();
      boolean upperIsOffset = !upperBound.isUnbounded() && !upperBound.isCurrentRow();
      if (!lowerIsOffset && !upperIsOffset) {
        // RANGE frame with only UNBOUNDED / CURRENT ROW bounds is always supported.
        return;
      }

      // Value-based RANGE offset frame (e.g. RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING). Calcite already guarantees a
      // single ORDER BY key and an offset type compatible with the key's type family for RANGE offset frames, but we
      // re-assert the single-key requirement and additionally restrict support to numeric ORDER BY keys (temporal /
      // INTERVAL offsets are not yet supported by the runtime).
      List<RelFieldCollation> orderKeys = windowGroup.orderKeys.getFieldCollations();
      Preconditions.checkState(orderKeys.size() == 1,
          "RANGE window frame with offset PRECEDING / FOLLOWING requires exactly one ORDER BY key, got %s order keys",
          orderKeys.size());
      int orderKeyIndex = orderKeys.get(0).getFieldIndex();
      RelDataType orderKeyType = window.getInput().getRowType().getFieldList().get(orderKeyIndex).getType();
      SqlTypeName orderKeyTypeName = orderKeyType.getSqlTypeName();
      Preconditions.checkState(SqlTypeName.NUMERIC_TYPES.contains(orderKeyTypeName),
          "RANGE window frame with offset PRECEDING / FOLLOWING is only supported for numeric ORDER BY keys, got: %s",
          orderKeyTypeName);

      // The offsets are still references to the constants of the window here (see updateLiteralArgumentsInWindowGroup)
      RelNode input = unboxRel(window.getInput());
      int numInputFields = input.getRowType().getFieldCount();
      List<RexNode> projects = input instanceof Project ? ((Project) input).getProjects() : null;
      if (lowerIsOffset) {
        validateRangeOffset(getLiteral(lowerBound.getOffset(), numInputFields, window.constants, projects));
      }
      if (upperIsOffset) {
        validateRangeOffset(getLiteral(upperBound.getOffset(), numInputFields, window.constants, projects));
      }
    }

    /// Rejects an offset of a RANGE frame bound that is negative or not finite. The offset is a distance in the
    /// PRECEDING / FOLLOWING direction, so a negative one is an error in standard SQL, but Calcite accepts it (e.g.
    /// `RANGE BETWEEN -5 PRECEDING AND CURRENT ROW`).
    private static void validateRangeOffset(@Nullable RexLiteral offset) {
      if (offset == null) {
        // The offset is not a literal, which updateLiteralArgumentsInWindowGroup rejects
        return;
      }
      Comparable<?> value = offset.getValue();
      boolean valid;
      if (value instanceof BigDecimal) {
        valid = ((BigDecimal) value).signum() >= 0;
      } else if (value instanceof Number) {
        double doubleValue = ((Number) value).doubleValue();
        // NaN fails both comparisons
        valid = doubleValue >= 0 && doubleValue < Double.POSITIVE_INFINITY;
      } else {
        valid = false;
      }
      Preconditions.checkState(valid,
          "RANGE window frame offset must be a finite number that is not negative, got: %s", offset);
    }

    @Nullable
    private static RexLiteral getLiteral(RexNode rexNode, int numInputFields, List<RexLiteral> constants,
        @Nullable List<RexNode> projects) {
      if (!(rexNode instanceof RexInputRef)) {
        return null;
      }
      int index = ((RexInputRef) rexNode).getIndex();
      if (index >= numInputFields) {
        return constants.get(index - numInputFields);
      }
      if (projects != null) {
        RexNode project = projects.get(index);
        if (project instanceof RexLiteral) {
          return (RexLiteral) project;
        }
      }
      return null;
    }
  }

  /// Returns `rel` with the given traits. `LogicalJoin#copy` and `LogicalAsofJoin#copy` drop the trait set they are
  /// given, so a copy of a join loses for example its distribution. This creates them again with the traits instead.
  public static RelNode withTraits(RelNode rel, RelTraitSet traitSet) {
    if (rel.getTraitSet().equals(traitSet)) {
      return rel;
    }
    if (rel instanceof LogicalJoin) {
      LogicalJoin join = (LogicalJoin) rel;
      return new LogicalJoin(join.getCluster(), traitSet, join.getHints(), join.getLeft(), join.getRight(),
          join.getCondition(), join.getVariablesSet(), join.getJoinType(), join.isSemiJoinDone(),
          ImmutableList.copyOf(join.getSystemFieldList()));
    }
    if (rel instanceof LogicalAsofJoin) {
      LogicalAsofJoin join = (LogicalAsofJoin) rel;
      return new LogicalAsofJoin(join.getCluster(), traitSet, join.getHints(), join.getLeft(), join.getRight(),
          join.getCondition(), join.getMatchCondition(), join.getJoinType(),
          ImmutableList.copyOf(join.getSystemFieldList()));
    }
    return rel.copy(traitSet, rel.getInputs());
  }
}
