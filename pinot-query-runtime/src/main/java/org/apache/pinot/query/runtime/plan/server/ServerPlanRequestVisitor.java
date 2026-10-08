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
package org.apache.pinot.query.runtime.plan.server;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.query.parser.CalciteRexExpressionParser;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.EnrichedJoinNode;
import org.apache.pinot.query.planner.plannode.ExchangeNode;
import org.apache.pinot.query.planner.plannode.ExplainedNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.KWayMergeExchangeNode;
import org.apache.pinot.query.planner.plannode.MailboxMergeReceiveNode;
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
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.plan.pipeline.PipelineBreakerResult;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;


/// Plan visitor for direct leaf-stage server request.
///
/// This should be merged with logics in [org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2] in the future
/// to directly produce operator chain.
///
/// As of now, the reason why we use the plan visitor for server request is for additional support such as dynamic
/// filtering and other auxiliary functionalities.
public class ServerPlanRequestVisitor implements PlanNodeVisitor<Void, ServerPlanRequestContext> {
  private static final ServerPlanRequestVisitor INSTANCE = new ServerPlanRequestVisitor();

  static void walkPlanNode(PlanNode node, ServerPlanRequestContext context) {
    node.visit(INSTANCE, context);
  }

  @Override
  public Void visitAggregate(AggregateNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      applyAggregate(node, node.getGroupKeys(), node.getGroupingSets(), node.getAggCalls(), node.getFilterArgs(),
          node.getAggType(), node.isLeafReturnFinalResult(), node.getCollations(), node.getLimit(), context);
    }
    return null;
  }

  /// Pushes the MV aggregate to the single-stage engine as a plain `GROUP BY` on its keys. The planner rewrote each
  /// MV key to the array expression under the aggregate (the `ARRAY_TO_MV` call is gone), so the group-by list holds
  /// the multi-value column or the array transform. The single-stage engine groups by each element of an MV key, which
  /// is the MV aggregate semantics, and types the key with its single-value type, which matches the node schema.
  ///
  /// When the input already set the leaf boundary (for example a lookup join), the node is not pushed down. It then
  /// runs above the boundary as an `MvAggregateOperator`.
  @Override
  public Void visitMvAggregate(MvAggregateNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      applyAggregate(node, node.getGroupKeys(), List.of(), node.getAggCalls(), node.getFilterArgs(), node.getAggType(),
          node.isLeafReturnFinalResult(), node.getCollations(), node.getLimit(), context);
    }
    return null;
  }

  /// Translates an aggregate into the group-by, select list, options, order and limit of the leaf [PinotQuery] and
  /// sets the aggregate as the leaf boundary.
  private void applyAggregate(PlanNode node, List<Integer> groupKeys, List<List<Integer>> groupingSets,
      List<RexExpression.FunctionCall> aggCalls, List<Integer> filterArgs, AggregateNode.AggType aggType,
      boolean leafReturnFinalResult, List<RelFieldCollation> collations, int limit,
      ServerPlanRequestContext context) {
    PinotQuery pinotQuery = context.getPinotQuery();
    List<Expression> groupByList = CalciteRexExpressionParser.convertInputRefs(groupKeys, pinotQuery);
    if (!groupByList.isEmpty()) {
      pinotQuery.setGroupByList(groupByList);
      String numGroupsLimit = getNumGroupsLimitHint(node.getNodeHint());
      if (numGroupsLimit != null) {
        pinotQuery.putToQueryOptions(QueryOptionKey.NUM_GROUPS_LIMIT, numGroupsLimit);
      }
    }
    /// GROUP BY GROUPING SETS / ROLLUP / CUBE: push the per-set row expansion down to the single-stage engine. The
    /// per-set column-index lists are over groupByList (== groupKeys), so they transfer directly. The
    /// single-stage leaf expands each row across the sets and appends the synthetic $groupingId ordinal column; the
    /// multi-stage final stage then groups on it (it is one of the group keys), keeping the grouping sets distinct.
    if (!groupingSets.isEmpty()) {
      pinotQuery.setGroupingSets(groupingSets);
    }
    List<Expression> selectList =
        CalciteRexExpressionParser.convertAggregateList(groupByList, aggCalls, filterArgs, pinotQuery.getSelectList());
    for (Expression expression : selectList) {
      applyTimestampIndex(expression, pinotQuery);
    }
    pinotQuery.setSelectList(selectList);
    if (aggType == AggregateNode.AggType.DIRECT) {
      pinotQuery.putToQueryOptions(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true");
    } else if (leafReturnFinalResult) {
      // SERVER_RETURN_FINAL_RESULT_KEY_UNPARTITIONED only applies to group-by queries.
      if (groupByList.isEmpty()) {
        pinotQuery.putToQueryOptions(QueryOptionKey.SERVER_RETURN_FINAL_RESULT, "true");
      } else {
        pinotQuery.putToQueryOptions(QueryOptionKey.SERVER_RETURN_FINAL_RESULT_KEY_UNPARTITIONED, "true");
      }
    }
    if (limit > 0) {
      if (!collations.isEmpty()) {
        pinotQuery.setOrderByList(CalciteRexExpressionParser.convertOrderByList(collations, pinotQuery));
      }
      pinotQuery.setLimit(limit);
    }
    // There cannot be any more modification of PinotQuery post agg, thus this is the last one possible.
    context.setLeafStageBoundaryNode(node);
  }

  @Override
  public Void visitWindow(WindowNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      // window node is not runnable on leaf, setting it to boundary directly
      context.setLeafStageBoundaryNode(node.getInputs().get(0));
    }
    return null;
  }

  @Override
  public Void visitSetOp(SetOpNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      // Set node is not runnable on leaf, setting it to boundary directly
      context.setLeafStageBoundaryNode(node.getInputs().get(0));
    }
    return null;
  }

  @Override
  public Void visitExchange(ExchangeNode exchangeNode, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit ExchangeNode!");
  }

  @Override
  public Void visitFilter(FilterNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      PinotQuery pinotQuery = context.getPinotQuery();
      if (pinotQuery.getFilterExpression() == null) {
        Expression expression =
            CalciteRexExpressionParser.toExpression(node.getCondition(), pinotQuery.getSelectList());
        applyTimestampIndex(expression, pinotQuery);
        pinotQuery.setFilterExpression(expression);
      } else {
        // if filter is already applied then it cannot have another one on leaf.
        context.setLeafStageBoundaryNode(node.getInputs().get(0));
      }
    }
    return null;
  }

  @Override
  public Void visitJoin(JoinNode node, ServerPlanRequestContext context) {
    // We can reach here for dynamic broadcast SEMI join and lookup join.
    List<PlanNode> inputs = node.getInputs();
    PlanNode left = inputs.get(0);
    PlanNode right = inputs.get(1);

    if (right instanceof MailboxReceiveNode
        && ((MailboxReceiveNode) right).getExchangeType() == PinotRelExchangeType.PIPELINE_BREAKER) {
      // For dynamic broadcast SEMI join, right child should be a PIPELINE_BREAKER exchange. Visit the left child and
      // attach the dynamic filter to the query.
      if (visit(left, context)) {
        PipelineBreakerResult pipelineBreakerResult = context.getPipelineBreakerResult();
        int resultMapId = pipelineBreakerResult.getNodeIdMap().get(right);
        List<MseBlock> blocks = pipelineBreakerResult.getResultMap().getOrDefault(resultMapId, List.of());
        List<Object[]> resultDataContainer = new ArrayList<>();
        DataSchema dataSchema = right.getDataSchema();
        for (MseBlock block : blocks) {
          if (block.isData()) {
            resultDataContainer.addAll(((MseBlock.Data) block).asRowHeap().getRows());
          }
        }
        // TODO: we should keep query stats here as well
        ServerPlanRequestUtils.attachDynamicFilter(context.getPinotQuery(), node.getLeftKeys(), node.getRightKeys(),
            resultDataContainer, dataSchema);
      }
    } else {
      // For lookup join, visit the right child and set it as the leaf boundary.
      Preconditions.checkState(node.getJoinStrategy() == JoinNode.JoinStrategy.LOOKUP,
          "Leaf stage should not visit regular JoinNode");
      if (visit(right, context)) {
        context.setLeafStageBoundaryNode(right);
      }
    }

    return null;
  }

  @Deprecated(forRemoval = true, since = "1.6.0")
  @Override
  public Void visitEnrichedJoin(EnrichedJoinNode node, ServerPlanRequestContext context) {
    // We can reach here for dynamic broadcast SEMI join and lookup join.
    List<PlanNode> inputs = node.getInputs();
    PlanNode left = inputs.get(0);
    PlanNode right = inputs.get(1);

    if (right instanceof MailboxReceiveNode
        && ((MailboxReceiveNode) right).getExchangeType() == PinotRelExchangeType.PIPELINE_BREAKER) {
      // For dynamic broadcast SEMI join, right child should be a PIPELINE_BREAKER exchange. Visit the left child and
      // attach the dynamic filter to the query.
      if (visit(left, context)) {
        // semi join to dynamic filter logic
        PipelineBreakerResult pipelineBreakerResult = context.getPipelineBreakerResult();
        int resultMapId = pipelineBreakerResult.getNodeIdMap().get(right);
        List<MseBlock> blocks = pipelineBreakerResult.getResultMap().getOrDefault(resultMapId, List.of());
        List<Object[]> resultDataContainer = new ArrayList<>();
        DataSchema dataSchema = right.getDataSchema();
        for (MseBlock block : blocks) {
          if (block.isData()) {
            resultDataContainer.addAll(((MseBlock.Data) block).asRowHeap().getRows());
          }
        }
        // TODO: we should keep query stats here as well
        ServerPlanRequestUtils.attachDynamicFilter(context.getPinotQuery(), node.getLeftKeys(), node.getRightKeys(),
            resultDataContainer, dataSchema);

        PinotQuery pinotQuery = context.getPinotQuery();
        for (EnrichedJoinNode.FilterProjectRex rex : node.getFilterProjectRexes()) {
          if (rex.getType() == EnrichedJoinNode.FilterProjectRexType.FILTER) {
            // filter logic here
            if (pinotQuery.getFilterExpression() == null) {
              Expression expression =
                  CalciteRexExpressionParser.toExpression(rex.getFilter(), pinotQuery.getSelectList());
              applyTimestampIndex(expression, pinotQuery);
              pinotQuery.setFilterExpression(expression);
            } else {
              // if filter is already applied then it cannot have another one on leaf.
              context.setLeafStageBoundaryNode(node.getInputs().get(0));
            }
          } else {
            // project logic here
            List<Expression> selectList =
                CalciteRexExpressionParser.convertRexNodes(rex.getProjectAndResultSchema().getProject(),
                    pinotQuery.getSelectList());
            for (Expression expression : selectList) {
              applyTimestampIndex(expression, pinotQuery);
            }
            pinotQuery.setSelectList(selectList);
          }
        }
      }
    } else {
      // For lookup join, visit the right child and set it as the leaf boundary.
      Preconditions.checkState(node.getJoinStrategy() == JoinNode.JoinStrategy.LOOKUP,
          "Leaf stage should not visit regular JoinNode");
      if (visit(right, context)) {
        context.setLeafStageBoundaryNode(right);
      }
    }

    return null;
  }

  @Override
  public Void visitMailboxReceive(MailboxReceiveNode node, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit MailboxReceiveNode!");
  }

  @Override
  public Void visitMailboxMergeReceive(MailboxMergeReceiveNode node, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit MailboxMergeReceiveNode!");
  }

  @Override
  public Void visitKWayMergeExchange(KWayMergeExchangeNode node, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit KWayMergeExchangeNode!");
  }

  @Override
  public Void visitMailboxSend(MailboxSendNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      context.setLeafStageBoundaryNode(node.getInputs().get(0));
    }
    return null;
  }

  @Override
  public Void visitProject(ProjectNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      PinotQuery pinotQuery = context.getPinotQuery();
      List<Expression> selectList =
          CalciteRexExpressionParser.convertRexNodes(node.getProjects(), pinotQuery.getSelectList());
      for (Expression expression : selectList) {
        applyTimestampIndex(expression, pinotQuery);
      }
      pinotQuery.setSelectList(selectList);
    }
    return null;
  }

  @Override
  public Void visitSort(SortNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      if (node.requiresSingleRun()) {
        // The merge exchange requires one ordered run per sender, including combined hybrid/logical-table input.
        context.setLeafStageBoundaryNode(node.getInputs().get(0));
        return null;
      }
      PinotQuery pinotQuery = context.getPinotQuery();
      if (pinotQuery.getOrderByList() == null) {
        List<RelFieldCollation> collations = node.getCollations();
        if (!collations.isEmpty()) {
          pinotQuery.setOrderByList(CalciteRexExpressionParser.convertOrderByList(collations, pinotQuery));
        }
        if (node.getFetch() >= 0) {
          pinotQuery.setLimit(node.getFetch());
        }
        if (node.getOffset() >= 0) {
          pinotQuery.setOffset(node.getOffset());
        }
      } else {
        context.setLeafStageBoundaryNode(node.getInputs().get(0));
      }
    }
    return null;
  }

  @Override
  public Void visitTableScan(TableScanNode node, ServerPlanRequestContext context) {
    DataSource dataSource = new DataSource();
    // construct the PinotQuery object with raw table name.
    // later it will be converted into the actual table name with type.
    String rawTableName = TableNameBuilder.extractRawTableName(node.getTableName());
    dataSource.setTableName(rawTableName);
    context.getPinotQuery().setDataSource(dataSource);
    List<String> columns = node.getColumns();
    List<Expression> selectList = new ArrayList<>(columns.size());
    for (String column : columns) {
      selectList.add(RequestUtils.getIdentifierExpression(column));
    }
    context.getPinotQuery().setSelectList(selectList);
    return null;
  }

  @Override
  public Void visitValue(ValueNode node, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit ValueNode!");
  }

  @Override
  public Void visitExplained(ExplainedNode node, ServerPlanRequestContext context) {
    throw new UnsupportedOperationException("Leaf stage should not visit ExplainedNode!");
  }

  @Override
  public Void visitUnnest(UnnestNode node, ServerPlanRequestContext context) {
    if (visit(node.getInputs().get(0), context)) {
      // Unnest is not runnable on leaf, use its input as the boundary.
      context.setLeafStageBoundaryNode(node.getInputs().get(0));
    }
    return null;
  }

  private boolean visit(PlanNode node, ServerPlanRequestContext context) {
    node.visit(this, context);
    return context.getLeafStageBoundaryNode() == null;
  }

  @Nullable
  private static String getNumGroupsLimitHint(@Nullable PlanNode.NodeHint nodeHint) {
    if (nodeHint == null) {
      return null;
    }
    Map<String, String> aggregateOptions = nodeHint.getHintOptions().get(PinotHintOptions.AGGREGATE_HINT_OPTIONS);
    return aggregateOptions != null ? aggregateOptions.get(PinotHintOptions.AggregateOptions.NUM_GROUPS_LIMIT) : null;
  }

  private void applyTimestampIndex(Expression expression, PinotQuery pinotQuery) {
    RequestUtils.applyTimestampIndexOverrideHints(expression, pinotQuery);
    Function functionCall = expression.getFunctionCall();
    if (expression.isSetFunctionCall()) {
      for (Expression operand : functionCall.getOperands()) {
        applyTimestampIndex(operand, pinotQuery);
      }
    }
  }
}
