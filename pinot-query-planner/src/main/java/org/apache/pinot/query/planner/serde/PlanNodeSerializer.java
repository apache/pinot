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
package org.apache.pinot.query.planner.serde;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.common.proto.Expressions;
import org.apache.pinot.common.proto.Plan;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.EnrichedJoinNode;
import org.apache.pinot.query.planner.plannode.ExchangeNode;
import org.apache.pinot.query.planner.plannode.ExplainedNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MailboxReceiveNode;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.MatchNode;
import org.apache.pinot.query.planner.plannode.MvAggregateNode;
import org.apache.pinot.query.planner.plannode.PatternSymbol;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.PlanNode.NodeHint;
import org.apache.pinot.query.planner.plannode.PlanNodeVisitor;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.ReceiverSpec;
import org.apache.pinot.query.planner.plannode.RowPattern;
import org.apache.pinot.query.planner.plannode.SetOpNode;
import org.apache.pinot.query.planner.plannode.SortNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.planner.plannode.UnnestNode;
import org.apache.pinot.query.planner.plannode.ValueNode;
import org.apache.pinot.query.planner.plannode.WindowNode;


public class PlanNodeSerializer {
  private PlanNodeSerializer() {
  }

  public static Plan.PlanNode process(PlanNode planNode) {
    Plan.PlanNode.Builder builder = Plan.PlanNode.newBuilder()
        .setStageId(planNode.getStageId())
        .setDataSchema(convertDataSchema(planNode.getDataSchema()))
        .setNodeHint(convertNodeHint(planNode.getNodeHint()));
    planNode.visit(SerializationVisitor.INSTANCE, builder);
    planNode.getInputs().forEach(input -> builder.addInputs(process(input)));
    return builder.build();
  }

  private static Plan.DataSchema convertDataSchema(DataSchema dataSchema) {
    Plan.DataSchema.Builder dataSchemaBuilder = Plan.DataSchema.newBuilder();
    String[] columnNames = dataSchema.getColumnNames();
    ColumnDataType[] columnDataTypes = dataSchema.getColumnDataTypes();
    int numColumns = columnNames.length;
    for (int i = 0; i < numColumns; i++) {
      dataSchemaBuilder.addColumnNames(columnNames[i]);
      dataSchemaBuilder.addColumnDataTypes(RexExpressionToProtoExpression.convertColumnDataType(columnDataTypes[i]));
    }
    return dataSchemaBuilder.build();
  }

  private static Plan.NodeHint convertNodeHint(NodeHint nodeHint) {
    Plan.NodeHint.Builder nodeHintBuilder = Plan.NodeHint.newBuilder();
    for (Map.Entry<String, Map<String, String>> entry : nodeHint.getHintOptions().entrySet()) {
      Plan.StrStrMap.Builder strStrMapBuilder = Plan.StrStrMap.newBuilder();
      strStrMapBuilder.putAllOptions(entry.getValue());
      nodeHintBuilder.putHintOptions(entry.getKey(), strStrMapBuilder.build());
    }
    return nodeHintBuilder.build();
  }

  private static class SerializationVisitor implements PlanNodeVisitor<Void, Plan.PlanNode.Builder> {
    public static final SerializationVisitor INSTANCE = new SerializationVisitor();

    private SerializationVisitor() {
    }

    @Override
    public Void visitAggregate(AggregateNode node, Plan.PlanNode.Builder builder) {
      Plan.AggregateNode.Builder aggregateNodeBuilder =
          newAggregateNodeBuilder(node.getAggCalls(), node.getFilterArgs(), node.getGroupKeys(), node.getAggType(),
              node.isLeafReturnFinalResult(), node.getCollations(), node.getLimit());
      for (List<Integer> groupingSet : node.getGroupingSets()) {
        aggregateNodeBuilder.addGroupingSets(Plan.GroupingSet.newBuilder().addAllGroupKeyIndexes(groupingSet).build());
      }
      builder.setAggregateNode(aggregateNodeBuilder.build());
      return null;
    }

    @Override
    public Void visitMvAggregate(MvAggregateNode node, Plan.PlanNode.Builder builder) {
      Plan.AggregateNode aggregateNode =
          newAggregateNodeBuilder(node.getAggCalls(), node.getFilterArgs(), node.getGroupKeys(), node.getAggType(),
              node.isLeafReturnFinalResult(), node.getCollations(), node.getLimit()).build();
      builder.setMvAggregateNode(Plan.MvAggregateNode.newBuilder()
          .setAggregate(aggregateNode)
          .addAllMvKeyIndexes(node.getMvKeyIndexes())
          .build());
      return null;
    }

    private static Plan.AggregateNode.Builder newAggregateNodeBuilder(List<RexExpression.FunctionCall> aggCalls,
        List<Integer> filterArgs, List<Integer> groupKeys, AggregateNode.AggType aggType,
        boolean leafReturnFinalResult, List<RelFieldCollation> collations, int limit) {
      return Plan.AggregateNode.newBuilder()
          .addAllAggCalls(convertFunctionCalls(aggCalls))
          .addAllFilterArgs(filterArgs)
          .addAllGroupKeys(groupKeys)
          .setAggType(convertAggType(aggType))
          .setLeafReturnFinalResult(leafReturnFinalResult)
          .addAllCollations(convertCollations(collations))
          .setLimit(limit);
    }

    @Override
    public Void visitFilter(FilterNode node, Plan.PlanNode.Builder builder) {
      Plan.FilterNode filterNode = Plan.FilterNode.newBuilder()
          .setCondition(RexExpressionToProtoExpression.convertExpression(node.getCondition()))
          .build();
      builder.setFilterNode(filterNode);
      return null;
    }

    @Override
    public Void visitJoin(JoinNode node, Plan.PlanNode.Builder builder) {
      Plan.JoinNode.Builder joinNode = Plan.JoinNode.newBuilder()
          .setJoinType(convertJoinType(node.getJoinType()))
          .addAllLeftKeys(node.getLeftKeys())
          .addAllRightKeys(node.getRightKeys())
          .addAllNonEquiConditions(convertExpressions(node.getNonEquiConditions()))
          .setJoinStrategy(convertJoinStrategy(node.getJoinStrategy()));

      if (node.getMatchCondition() != null) {
        joinNode.setMatchCondition(RexExpressionToProtoExpression.convertExpression(node.getMatchCondition()));
      }
      builder.setJoinNode(joinNode.build());
      return null;
    }

    @Deprecated(forRemoval = true, since = "1.6.0")
    @Override
    public Void visitEnrichedJoin(EnrichedJoinNode node, Plan.PlanNode.Builder builder) {
      Plan.EnrichedJoinNode.Builder enrichedJoinNode = Plan.EnrichedJoinNode.newBuilder()
          .setJoinType(convertJoinType(node.getJoinType()))
          .addAllLeftKeys(node.getLeftKeys())
          .addAllRightKeys(node.getRightKeys())
          .addAllNonEquiConditions(convertExpressions(node.getNonEquiConditions()))
          .setJoinStrategy(convertJoinStrategy(node.getJoinStrategy()))
          .setJoinResultDataSchema(convertDataSchema(node.getJoinResultSchema()));

      for (EnrichedJoinNode.FilterProjectRex rex : node.getFilterProjectRexes()) {
        Plan.FilterProjectRex.Builder rexBuilder = Plan.FilterProjectRex.newBuilder();
        if (rex.getType() == EnrichedJoinNode.FilterProjectRexType.FILTER) {
          rexBuilder
              .setFilter(RexExpressionToProtoExpression.convertExpression(rex.getFilter()))
              .setType(Plan.FilterProjectRexType.FILTER);
        } else {
          rexBuilder
              .setProjectAndResultSchema(
                  Plan.ProjectAndResultSchema.newBuilder()
                      .addAllProject(convertExpressions(rex.getProjectAndResultSchema().getProject()))
                      .setSchema(convertDataSchema(rex.getProjectAndResultSchema().getSchema()))
                      .build())
              .setType(Plan.FilterProjectRexType.PROJECT);
        }
        enrichedJoinNode.addFilterProjectRex(rexBuilder.build());
      }

      enrichedJoinNode.setFetch(node.getFetch());
      enrichedJoinNode.setOffset(node.getOffset());

      if (node.getMatchCondition() != null) {
        enrichedJoinNode.setMatchCondition(RexExpressionToProtoExpression.convertExpression(node.getMatchCondition()));
      }
      builder.setEnrichedJoinNode(enrichedJoinNode.build());
      return null;
    }

    @Override
    public Void visitMailboxReceive(MailboxReceiveNode node, Plan.PlanNode.Builder builder) {
      Plan.MailboxReceiveNode mailboxReceiveNode = Plan.MailboxReceiveNode.newBuilder()
          .setSenderStageId(node.getSenderStageId())
          .setExchangeType(convertExchangeType(node.getExchangeType()))
          .setDistributionType(convertDistributionType(node.getDistributionType()))
          .addAllKeys(node.getKeys())
          .addAllCollations(convertCollations(node.getCollations()))
          .setSort(node.isSort())
          .setSortedOnSender(node.isSortedOnSender())
          .build();
      builder.setMailboxReceiveNode(mailboxReceiveNode);
      return null;
    }

    @Override
    public Void visitMailboxSend(MailboxSendNode node, Plan.PlanNode.Builder builder) {
      List<Integer> receiverStageIds = new ArrayList<>();
      for (Integer receiverStageId : node.getReceiverStageIds()) {
        receiverStageIds.add(receiverStageId);
      }
      assert !receiverStageIds.isEmpty() : "Receiver stage IDs should not be empty";

      Plan.MailboxSendNode.Builder mailboxSendNode =
          Plan.MailboxSendNode.newBuilder()
              .setReceiverStageId(receiverStageIds.get(0)) // to keep backward compatibility
              .addAllReceiverStageIds(receiverStageIds)
          .setExchangeType(convertExchangeType(node.getExchangeType()))
          .addAllKeys(node.getKeys())
          .setPrePartitioned(node.isPrePartitioned())
          .setHashFunction(node.getHashFunction())
          .addAllCollations(convertCollations(node.getCollations()))
          .setSort(node.isSort());
      List<Plan.ReceiverSpec> receiverSpecs = convertReceiverSpecs(node);
      if (receiverSpecs.isEmpty()) {
        mailboxSendNode.setDistributionType(convertDistributionType(node.getDistributionType()));
      } else {
        // A server that does not know receiverSpecs would send the same data to every receiver. PER_RECEIVER makes it
        // fail instead, see plan.proto.
        mailboxSendNode.setDistributionType(Plan.DistributionType.PER_RECEIVER)
            .setDefaultDistributionType(convertDistributionType(node.getDistributionType()))
            .addAllReceiverSpecs(receiverSpecs);
      }
      builder.setMailboxSendNode(mailboxSendNode.build());
      return null;
    }

    /// Only the explicit specs that differ from the default are written, so a node with uniform receivers keeps the
    /// wire format of the versions without specs.
    private static List<Plan.ReceiverSpec> convertReceiverSpecs(MailboxSendNode node) {
      if (node.hasUniformReceivers()) {
        return List.of();
      }
      List<Plan.ReceiverSpec> result = new ArrayList<>();
      for (ReceiverSpec spec : node.getReceiverSpecs()) {
        if (spec.equals(node.getDefaultReceiverSpec(spec.receiverStageId()))) {
          continue;
        }
        Plan.ReceiverSpec.Builder specBuilder = Plan.ReceiverSpec.newBuilder()
            .setReceiverStageId(spec.receiverStageId())
            .setDistributionType(convertDistributionType(spec.distributionType()))
            .addAllKeys(spec.keys());
        if (spec.columnMask() != null) {
          specBuilder.setColumnMask(Plan.ColumnMask.newBuilder().addAllColumns(spec.columnMask()));
        }
        result.add(specBuilder.build());
      }
      return result;
    }

    @Override
    public Void visitProject(ProjectNode node, Plan.PlanNode.Builder builder) {
      Plan.ProjectNode projectNode =
          Plan.ProjectNode.newBuilder().addAllProjects(convertExpressions(node.getProjects())).build();
      builder.setProjectNode(projectNode);
      return null;
    }

    @Override
    public Void visitSetOp(SetOpNode node, Plan.PlanNode.Builder builder) {
      Plan.SetOpNode setOpNode =
          Plan.SetOpNode.newBuilder().setSetOpType(convertSetOpType(node.getSetOpType())).setAll(node.isAll()).build();
      builder.setSetOpNode(setOpNode);
      return null;
    }

    @Override
    public Void visitSort(SortNode node, Plan.PlanNode.Builder builder) {
      Plan.SortNode sortNode = Plan.SortNode.newBuilder()
          .addAllCollations(convertCollations(node.getCollations()))
          .setFetch(node.getFetch())
          .setOffset(node.getOffset())
          .build();
      builder.setSortNode(sortNode);
      return null;
    }

    @Override
    public Void visitTableScan(TableScanNode node, Plan.PlanNode.Builder builder) {
      Plan.TableScanNode tableScanNode =
          Plan.TableScanNode.newBuilder().setTableName(node.getTableName()).addAllColumns(node.getColumns()).build();
      builder.setTableScanNode(tableScanNode);
      return null;
    }

    @Override
    public Void visitValue(ValueNode node, Plan.PlanNode.Builder builder) {
      Plan.ValueNode valueNode =
          Plan.ValueNode.newBuilder().addAllLiteralRows(convertLiteralRows(node.getLiteralRows())).build();
      builder.setValueNode(valueNode);
      return null;
    }

    @Override
    public Void visitWindow(WindowNode node, Plan.PlanNode.Builder builder) {
      Plan.WindowNode windowNode = Plan.WindowNode.newBuilder()
          .addAllAggCalls(convertFunctionCalls(node.getAggCalls()))
          .addAllKeys(node.getKeys())
          .addAllCollations(convertCollations(node.getCollations()))
          .setWindowFrameType(convertWindowFrameType(node.getWindowFrameType()))
          .setLowerBound(node.getLowerBound())
          .setUpperBound(node.getUpperBound())
          .setExclude(convertWindowExclusion(node.getExclude()))
          .addAllConstants(convertLiterals(node.getConstants()))
          .build();
      builder.setWindowNode(windowNode);
      return null;
    }

    @Override
    public Void visitExchange(ExchangeNode exchangeNode, Plan.PlanNode.Builder context) {
      throw new IllegalStateException("ExchangeNode should not be visited by SerializationVisitor");
    }

    @Override
    public Void visitExplained(ExplainedNode node, Plan.PlanNode.Builder builder) {
      Plan.ExplainNode explainNode =
          Plan.ExplainNode.newBuilder().setTitle(node.getTitle()).putAllAttributes(node.getAttributes()).build();
      builder.setExplainNode(explainNode);
      return null;
    }

    @Override
    public Void visitUnnest(UnnestNode node, Plan.PlanNode.Builder builder) {
      UnnestNode.TableFunctionContext context = node.getTableFunctionContext();
      Plan.UnnestNode.Builder unnestNodeBuilder = Plan.UnnestNode.newBuilder()
          .addAllArrayExprs(convertExpressions(node.getArrayExprs()))
          .setWithOrdinality(context.isWithOrdinality())
          .addAllElementIndexes(context.getElementIndexes())
          .setOrdinalityIndex(context.getOrdinalityIndex())
          .addAllPassthroughInputIndexes(context.getPassthroughInputIndexes())
          .setPrunedPassthrough(context.isPrunedPassthrough());
      builder.setUnnestNode(unnestNodeBuilder.build());
      return null;
    }

    @Override
    public Void visitMatch(MatchNode node, Plan.PlanNode.Builder builder) {
      Plan.MatchNode.Builder matchNodeBuilder = Plan.MatchNode.newBuilder()
          .setPattern(convertRowPattern(node.getPattern()))
          .addAllPartitionKeys(node.getPartitionKeys())
          .addAllCollations(convertCollations(node.getCollations()))
          .setAfterMatchSkipMode(convertAfterMatchSkipMode(node.getAfterMatchSkipMode()))
          .setRowsPerMatchMode(convertRowsPerMatchMode(node.getRowsPerMatchMode()));
      for (PatternSymbol symbol : node.getPatternSymbols()) {
        Plan.PatternSymbol.Builder symbolBuilder = Plan.PatternSymbol.newBuilder().setName(symbol.getName());
        RexExpression definition = symbol.getDefinition();
        if (definition != null) {
          symbolBuilder.setDefinition(RexExpressionToProtoExpression.convertExpression(definition));
        }
        matchNodeBuilder.addPatternSymbols(symbolBuilder.build());
      }
      for (MatchNode.Measure measure : node.getMeasures()) {
        matchNodeBuilder.addMeasures(Plan.MatchMeasure.newBuilder()
            .setName(measure.getName())
            .setExpression(RexExpressionToProtoExpression.convertExpression(measure.getExpression()))
            .build());
      }
      // Left unset for the skip modes without a target variable, because ordinal 0 is itself a valid variable.
      if (node.getAfterMatchSkipToSymbolOrdinal() != MatchNode.NO_SKIP_TO_SYMBOL) {
        matchNodeBuilder.setAfterMatchSkipToSymbolOrdinal(node.getAfterMatchSkipToSymbolOrdinal());
      }
      builder.setMatchNode(matchNodeBuilder.build());
      return null;
    }

    private static Plan.RowPattern convertRowPattern(RowPattern pattern) {
      Plan.RowPattern.Builder builder = Plan.RowPattern.newBuilder();
      switch (pattern.getKind()) {
        case SYMBOL:
          builder.setKind(Plan.RowPatternKind.PATTERN_SYMBOL)
              .setSymbolOrdinal(((RowPattern.Symbol) pattern).getSymbolOrdinal());
          break;
        case CONCAT:
          builder.setKind(Plan.RowPatternKind.PATTERN_CONCAT);
          addRowPatternChildren(builder, ((RowPattern.Concat) pattern).getChildren());
          break;
        case ALTERNATE:
          builder.setKind(Plan.RowPatternKind.PATTERN_ALTERNATE);
          addRowPatternChildren(builder, ((RowPattern.Alternate) pattern).getChildren());
          break;
        case QUANTIFIER: {
          RowPattern.Quantifier quantifier = (RowPattern.Quantifier) pattern;
          builder.setKind(Plan.RowPatternKind.PATTERN_QUANTIFIER)
              .addChildren(convertRowPattern(quantifier.getChild()))
              .setQuantifier(Plan.RowPatternQuantifier.newBuilder()
                  .setMinRepeat(quantifier.getMinRepeat())
                  .setMaxRepeat(quantifier.getMaxRepeat())
                  .setGreedy(quantifier.isGreedy())
                  .build());
          break;
        }
        case ANCHOR_START:
          builder.setKind(Plan.RowPatternKind.PATTERN_ANCHOR_START);
          break;
        case ANCHOR_END:
          builder.setKind(Plan.RowPatternKind.PATTERN_ANCHOR_END);
          break;
        default:
          throw new IllegalStateException("Unsupported RowPattern kind: " + pattern.getKind());
      }
      return builder.build();
    }

    private static void addRowPatternChildren(Plan.RowPattern.Builder builder, List<RowPattern> children) {
      for (RowPattern child : children) {
        builder.addChildren(convertRowPattern(child));
      }
    }

    private static Plan.AfterMatchSkipMode convertAfterMatchSkipMode(MatchNode.AfterMatchSkipMode skipMode) {
      switch (skipMode) {
        case PAST_LAST_ROW:
          return Plan.AfterMatchSkipMode.SKIP_PAST_LAST_ROW;
        case TO_NEXT_ROW:
          return Plan.AfterMatchSkipMode.SKIP_TO_NEXT_ROW;
        case TO_FIRST:
          return Plan.AfterMatchSkipMode.SKIP_TO_FIRST;
        case TO_LAST:
          return Plan.AfterMatchSkipMode.SKIP_TO_LAST;
        default:
          throw new IllegalStateException("Unsupported AfterMatchSkipMode: " + skipMode);
      }
    }

    private static Plan.RowsPerMatchMode convertRowsPerMatchMode(MatchNode.RowsPerMatchMode rowsPerMatchMode) {
      switch (rowsPerMatchMode) {
        case ONE_ROW_PER_MATCH:
          return Plan.RowsPerMatchMode.ONE_ROW_PER_MATCH;
        case ALL_ROWS_PER_MATCH:
          return Plan.RowsPerMatchMode.ALL_ROWS_PER_MATCH;
        default:
          throw new IllegalStateException("Unsupported RowsPerMatchMode: " + rowsPerMatchMode);
      }
    }

    private static List<Expressions.Expression> convertExpressions(List<RexExpression> expressions) {
      List<Expressions.Expression> protoExpressions = new ArrayList<>(expressions.size());
      for (RexExpression expression : expressions) {
        protoExpressions.add(RexExpressionToProtoExpression.convertExpression(expression));
      }
      return protoExpressions;
    }

    private static List<Expressions.FunctionCall> convertFunctionCalls(List<RexExpression.FunctionCall> functionCalls) {
      List<Expressions.FunctionCall> protoFunctionCalls = new ArrayList<>(functionCalls.size());
      for (RexExpression.FunctionCall functionCall : functionCalls) {
        protoFunctionCalls.add(RexExpressionToProtoExpression.convertFunctionCall(functionCall));
      }
      return protoFunctionCalls;
    }

    private static List<Expressions.Literal> convertLiterals(List<RexExpression.Literal> literals) {
      List<Expressions.Literal> protoLiterals = new ArrayList<>(literals.size());
      for (RexExpression.Literal literal : literals) {
        protoLiterals.add(RexExpressionToProtoExpression.convertLiteral(literal));
      }
      return protoLiterals;
    }

    private static Plan.AggType convertAggType(AggregateNode.AggType aggType) {
      switch (aggType) {
        case DIRECT:
          return Plan.AggType.DIRECT;
        case LEAF:
          return Plan.AggType.LEAF;
        case INTERMEDIATE:
          return Plan.AggType.INTERMEDIATE;
        case FINAL:
          return Plan.AggType.FINAL;
        default:
          throw new IllegalStateException("Unsupported AggType: " + aggType);
      }
    }

    private static Plan.JoinType convertJoinType(JoinRelType joinType) {
      switch (joinType) {
        case INNER:
          return Plan.JoinType.INNER;
        case LEFT:
          return Plan.JoinType.LEFT;
        case RIGHT:
          return Plan.JoinType.RIGHT;
        case FULL:
          return Plan.JoinType.FULL;
        case SEMI:
          return Plan.JoinType.SEMI;
        case ANTI:
          return Plan.JoinType.ANTI;
        case ASOF:
          return Plan.JoinType.ASOF;
        case LEFT_ASOF:
          return Plan.JoinType.LEFT_ASOF;
        default:
          throw new IllegalStateException("Unsupported JoinRelType: " + joinType);
      }
    }

    private static Plan.JoinStrategy convertJoinStrategy(JoinNode.JoinStrategy joinStrategy) {
      switch (joinStrategy) {
        case HASH:
          return Plan.JoinStrategy.HASH;
        case LOOKUP:
          return Plan.JoinStrategy.LOOKUP;
        case ASOF:
          return Plan.JoinStrategy.AS_OF;
        default:
          throw new IllegalStateException("Unsupported JoinStrategy: " + joinStrategy);
      }
    }

    private static Plan.ExchangeType convertExchangeType(PinotRelExchangeType exchangeType) {
      switch (exchangeType) {
        case STREAMING:
          return Plan.ExchangeType.STREAMING;
        case SUB_PLAN:
          return Plan.ExchangeType.SUB_PLAN;
        case PIPELINE_BREAKER:
          return Plan.ExchangeType.PIPELINE_BREAKER;
        default:
          throw new IllegalStateException("Unsupported PinotRelExchangeType: " + exchangeType);
      }
    }

    private static Plan.DistributionType convertDistributionType(RelDistribution.Type distributionType) {
      switch (distributionType) {
        case SINGLETON:
          return Plan.DistributionType.SINGLETON;
        case HASH_DISTRIBUTED:
          return Plan.DistributionType.HASH_DISTRIBUTED;
        case RANGE_DISTRIBUTED:
          return Plan.DistributionType.RANGE_DISTRIBUTED;
        case RANDOM_DISTRIBUTED:
          return Plan.DistributionType.RANDOM_DISTRIBUTED;
        case ROUND_ROBIN_DISTRIBUTED:
          return Plan.DistributionType.ROUND_ROBIN_DISTRIBUTED;
        case BROADCAST_DISTRIBUTED:
          return Plan.DistributionType.BROADCAST_DISTRIBUTED;
        case ANY:
          return Plan.DistributionType.ANY;
        default:
          throw new IllegalStateException("Unsupported RelDistribution.Type: " + distributionType);
      }
    }

    private static Plan.Direction convertDirection(RelFieldCollation.Direction direction) {
      switch (direction) {
        case ASCENDING:
          return Plan.Direction.ASCENDING;
        case DESCENDING:
          return Plan.Direction.DESCENDING;
        // TODO: Currently we only support ASCENDING and DESCENDING.
        default:
          throw new IllegalStateException("Unsupported RelFieldCollation.Direction: " + direction);
      }
    }

    private static Plan.NullDirection convertNullDirection(RelFieldCollation.NullDirection nullDirection) {
      switch (nullDirection) {
        case FIRST:
          return Plan.NullDirection.FIRST;
        case LAST:
          return Plan.NullDirection.LAST;
        case UNSPECIFIED:
          return Plan.NullDirection.UNSPECIFIED;
        default:
          throw new IllegalStateException("Unsupported RelFieldCollation.NullDirection: " + nullDirection);
      }
    }

    private static List<Plan.Collation> convertCollations(List<RelFieldCollation> collations) {
      List<Plan.Collation> protoCollations = new ArrayList<>(collations.size());
      for (RelFieldCollation collation : collations) {
        protoCollations.add(Plan.Collation.newBuilder()
            .setIndex(collation.getFieldIndex())
            .setDirection(convertDirection(collation.direction))
            .setNullDirection(convertNullDirection(collation.nullDirection))
            .build());
      }
      return protoCollations;
    }

    private static Plan.SetOpType convertSetOpType(SetOpNode.SetOpType setOpType) {
      switch (setOpType) {
        case UNION:
          return Plan.SetOpType.UNION;
        case INTERSECT:
          return Plan.SetOpType.INTERSECT;
        case MINUS:
          return Plan.SetOpType.MINUS;
        default:
          throw new IllegalStateException("Unsupported SetOpType: " + setOpType);
      }
    }

    private static Plan.LiteralRow convertLiteralRow(List<RexExpression.Literal> literalRow) {
      List<Expressions.Literal> values = new ArrayList<>(literalRow.size());
      for (RexExpression.Literal literal : literalRow) {
        values.add(RexExpressionToProtoExpression.convertLiteral(literal));
      }
      return Plan.LiteralRow.newBuilder().addAllValues(values).build();
    }

    private static List<Plan.LiteralRow> convertLiteralRows(List<List<RexExpression.Literal>> literalRows) {
      List<Plan.LiteralRow> protoLiteralRows = new ArrayList<>(literalRows.size());
      for (List<RexExpression.Literal> literalRow : literalRows) {
        protoLiteralRows.add(convertLiteralRow(literalRow));
      }
      return protoLiteralRows;
    }

    private static Plan.WindowFrameType convertWindowFrameType(WindowNode.WindowFrameType windowFrameType) {
      switch (windowFrameType) {
        case ROWS:
          return Plan.WindowFrameType.ROWS;
        case RANGE:
          return Plan.WindowFrameType.RANGE;
        default:
          throw new IllegalStateException("Unsupported WindowFrameType: " + windowFrameType);
      }
    }

    private static Plan.WindowExclusion convertWindowExclusion(WindowNode.WindowExclusion exclude) {
      switch (exclude) {
        case NO_OTHERS:
          return Plan.WindowExclusion.EXCLUDE_NO_OTHERS;
        case CURRENT_ROW:
          return Plan.WindowExclusion.EXCLUDE_CURRENT_ROW;
        case GROUP:
          return Plan.WindowExclusion.EXCLUDE_GROUP;
        case TIES:
          return Plan.WindowExclusion.EXCLUDE_TIES;
        default:
          throw new IllegalStateException("Unsupported WindowExclusion: " + exclude);
      }
    }
  }
}
