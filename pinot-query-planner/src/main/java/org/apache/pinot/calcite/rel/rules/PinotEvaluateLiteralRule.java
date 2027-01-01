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
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.tools.RelBuilderFactory;
import org.apache.pinot.calcite.rex.PinotConstantEvaluator;


/// PinotEvaluateLiteralRule that matches the literal only function calls and evaluates them.
///
/// Evaluation delegates to [PinotConstantEvaluator], passing each literal as the Java value that Pinot's runtime
/// passes so that the folded result matches runtime execution.
public class PinotEvaluateLiteralRule {

  public static class Project extends RelOptRule {
    public static final Project INSTANCE = new Project(PinotRuleUtils.PINOT_REL_FACTORY, null);

    public static Project instanceWithDescription(String description) {
      return new Project(PinotRuleUtils.PINOT_REL_FACTORY, description);
    }

    private Project(RelBuilderFactory factory, @Nullable String description) {
      super(operand(LogicalProject.class, any()), factory, description);
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
      LogicalProject oldProject = call.rel(0);
      RexBuilder rexBuilder = oldProject.getCluster().getRexBuilder();
      LogicalProject newProject = (LogicalProject) oldProject.accept(new EvaluateLiteralShuttle(rexBuilder));
      if (newProject != oldProject) {
        call.transformTo(constructNewProject(oldProject, newProject, rexBuilder));
      }
    }
  }

  /// Constructs a new LogicalProject that matches the type of the old LogicalProject.
  private static LogicalProject constructNewProject(LogicalProject oldProject, LogicalProject newProject,
      RexBuilder rexBuilder) {
    List<RexNode> oldProjects = oldProject.getProjects();
    List<RexNode> newProjects = newProject.getProjects();
    int numProjects = oldProjects.size();
    assert newProjects.size() == numProjects;
    List<RexNode> castedNewProjects = new ArrayList<>(numProjects);
    boolean needCast = false;
    for (int i = 0; i < numProjects; i++) {
      RexNode newNode = newProjects.get(i);
      RelDataType expectedType = oldProject.getRowType().getFieldList().get(i).getType();
      // Need to cast the result to the original type if the literal type is changed, e.g. VARCHAR literal is typed as
      // CHAR(STRING_LENGTH) in Calcite, but we need to cast it back to VARCHAR. Use the project's declared row type
      // instead of the original expression type because a nullable user-defined function can retain a non-null operand
      // type while the validated projection is nullable.
      if (!expectedType.equals(newNode.getType())) {
        needCast = true;
        newNode = rexBuilder.makeCast(expectedType, newNode, true, false);
        if (!expectedType.equals(newNode.getType())) {
          // A non-null literal cannot carry a nullable type; retain a cast only when normalization did not restore it.
          newNode = rexBuilder.makeAbstractCast(expectedType, newNode, false);
        }
      }
      castedNewProjects.add(newNode);
    }
    return needCast ? oldProject.copy(oldProject.getTraitSet(), oldProject.getInput(), castedNewProjects,
        oldProject.getRowType()) : newProject;
  }

  public static class Filter extends RelOptRule {
    public static final Filter INSTANCE = new Filter(PinotRuleUtils.PINOT_REL_FACTORY, null);

    public static Filter instanceWithDescription(String description) {
      return new Filter(PinotRuleUtils.PINOT_REL_FACTORY, description);
    }

    private Filter(RelBuilderFactory factory, @Nullable String description) {
      super(operand(LogicalFilter.class, any()), factory, description);
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
      LogicalFilter oldFilter = call.rel(0);
      RexBuilder rexBuilder = oldFilter.getCluster().getRexBuilder();
      LogicalFilter newFilter = (LogicalFilter) oldFilter.accept(new EvaluateLiteralShuttle(rexBuilder));
      if (newFilter != oldFilter) {
        call.transformTo(newFilter);
      }
    }
  }

  /// A RexShuttle that recursively evaluates all the calls with literal only operands.
  private static class EvaluateLiteralShuttle extends RexShuttle {
    final RexBuilder _rexBuilder;

    EvaluateLiteralShuttle(RexBuilder rexBuilder) {
      _rexBuilder = rexBuilder;
    }

    @Override
    public RexNode visitCall(RexCall call) {
      RexCall visitedCall = (RexCall) super.visitCall(call);
      // Check if all operands are RexLiteral
      if (visitedCall.operands.stream().allMatch(
          operand -> operand instanceof RexLiteral || (operand instanceof RexCall && ((RexCall) operand).getOperands()
              .stream().allMatch(op -> op instanceof RexLiteral)))) {
        return PinotConstantEvaluator.evaluateCall(visitedCall, _rexBuilder);
      } else {
        return visitedCall;
      }
    }
  }
}
