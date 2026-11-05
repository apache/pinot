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
package org.apache.pinot.query.planner.logical;

import com.google.common.base.Preconditions;
import com.google.common.collect.Sets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Match;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalAsofJoin;
import org.apache.calcite.rel.logical.LogicalCorrelate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlMatchRecognize;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.calcite.rel.logical.PinotLogicalAggregate;
import org.apache.pinot.calcite.rel.logical.PinotLogicalExchange;
import org.apache.pinot.calcite.rel.logical.PinotLogicalMatch;
import org.apache.pinot.calcite.rel.logical.PinotLogicalMvAggregate;
import org.apache.pinot.calcite.rel.logical.PinotLogicalSortExchange;
import org.apache.pinot.calcite.rel.logical.PinotLogicalTableScan;
import org.apache.pinot.calcite.rel.logical.PinotRelExchangeType;
import org.apache.pinot.calcite.rel.rules.GroupingSetsPlanUtils;
import org.apache.pinot.calcite.rel.rules.PinotRuleUtils;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.query.catalog.PinotTable;
import org.apache.pinot.query.planner.plannode.AggregateNode;
import org.apache.pinot.query.planner.plannode.BasePlanNode;
import org.apache.pinot.query.planner.plannode.ExchangeNode;
import org.apache.pinot.query.planner.plannode.FilterNode;
import org.apache.pinot.query.planner.plannode.JoinNode;
import org.apache.pinot.query.planner.plannode.MatchNode;
import org.apache.pinot.query.planner.plannode.MvAggregateNode;
import org.apache.pinot.query.planner.plannode.PatternSymbol;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.PlanNode.NodeHint;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.planner.plannode.RowPattern;
import org.apache.pinot.query.planner.plannode.SetOpNode;
import org.apache.pinot.query.planner.plannode.SortNode;
import org.apache.pinot.query.planner.plannode.TableScanNode;
import org.apache.pinot.query.planner.plannode.UnnestNode;
import org.apache.pinot.query.planner.plannode.ValueNode;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.query.type.OpenStructSqlType;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The [RelToPlanNodeConverter] converts a logical [RelNode] to a [PlanNode].
public final class RelToPlanNodeConverter {
  private static final Logger LOGGER = LoggerFactory.getLogger(RelToPlanNodeConverter.class);
  private static final int DEFAULT_STAGE_ID = -1;
  /// The value Calcite's parser writes for an unspecified MATCH_RECOGNIZE quantifier bound, i.e. the maximum of
  /// `*` / `+` / `{n,}` and the minimum of `{,m}`.
  private static final int UNSPECIFIED_QUANTIFIER_BOUND = -1;
  /// Pattern used to detect Calcite/Pinot auto-generated aliases such as expr$0, item0, ord0, arr0, unnest_col_0, col0.
  /// The matcher is case-insensitive because connectors may emit the aliases in different cases (e.g., EXPR$0 vs
  /// expr$0).

  private final BrokerMetrics _brokerMetrics = BrokerMetrics.get();
  private boolean _joinFound;
  private boolean _windowFunctionFound;
  @Nullable
  private final TransformationTracker.Builder<PlanNode, RelNode> _tracker;
  private final String _hashFunction;
  private final boolean _caseSensitive;
  // When true, UNNEST output is pruned to drop input (passthrough) columns not referenced downstream. Default off.
  private final boolean _pruneUnnestColumns;

  public RelToPlanNodeConverter(@Nullable TransformationTracker.Builder<PlanNode, RelNode> tracker,
      String hashFunction) {
    this(tracker, hashFunction, !CommonConstants.Helix.DEFAULT_ENABLE_CASE_INSENSITIVE);
  }

  public RelToPlanNodeConverter(@Nullable TransformationTracker.Builder<PlanNode, RelNode> tracker,
      String hashFunction, boolean caseSensitive) {
    this(tracker, hashFunction, caseSensitive, false);
  }

  public RelToPlanNodeConverter(@Nullable TransformationTracker.Builder<PlanNode, RelNode> tracker,
      String hashFunction, boolean caseSensitive, boolean pruneUnnestColumns) {
    _tracker = tracker;
    _hashFunction = hashFunction;
    _caseSensitive = caseSensitive;
    _pruneUnnestColumns = pruneUnnestColumns;
  }

  /// Converts a [RelNode] into its serializable counterpart.
  /// NOTE: Stage ID is not determined yet.
  public PlanNode toPlanNode(RelNode node) {
    PlanNode result;
    if (node instanceof PinotLogicalTableScan) {
      result = convertPinotLogicalTableScan((PinotLogicalTableScan) node);
    } else if (node instanceof Uncollect) {
      result = convertLogicalUncollect((Uncollect) node);
    } else if (node instanceof LogicalCorrelate) {
      result = convertLogicalCorrelate((LogicalCorrelate) node);
    } else if (node instanceof LogicalProject) {
      result = convertLogicalProject((LogicalProject) node);
    } else if (node instanceof LogicalFilter) {
      result = convertLogicalFilter((LogicalFilter) node);
    } else if (node instanceof PinotLogicalAggregate) {
      result = convertLogicalAggregate((PinotLogicalAggregate) node);
    } else if (node instanceof PinotLogicalMvAggregate) {
      result = convertLogicalMvAggregate((PinotLogicalMvAggregate) node);
    } else if (node instanceof LogicalSort) {
      result = convertLogicalSort((LogicalSort) node);
    } else if (node instanceof Exchange) {
      result = convertLogicalExchange((Exchange) node);
    } else if (node instanceof LogicalJoin) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.JOIN_COUNT, 1);
      if (!_joinFound) {
        _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERIES_WITH_JOINS, 1);
        _joinFound = true;
      }
      result = convertLogicalJoin((LogicalJoin) node);
    } else if (node instanceof LogicalAsofJoin) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.JOIN_COUNT, 1);
      if (!_joinFound) {
        _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERIES_WITH_JOINS, 1);
        _joinFound = true;
      }
      result = convertLogicalAsofJoin((LogicalAsofJoin) node);
    } else if (node instanceof LogicalWindow) {
      _brokerMetrics.addMeteredGlobalValue(BrokerMeter.WINDOW_COUNT, 1);
      if (!_windowFunctionFound) {
        _brokerMetrics.addMeteredGlobalValue(BrokerMeter.QUERIES_WITH_WINDOW, 1);
        _windowFunctionFound = true;
      }
      result = convertLogicalWindow((LogicalWindow) node);
    } else if (node instanceof Match) {
      result = convertLogicalMatch((Match) node);
    } else if (node instanceof LogicalValues) {
      result = convertLogicalValues((LogicalValues) node);
    } else if (node instanceof SetOp) {
      result = convertLogicalSetOp((SetOp) node);
    } else {
      throw new IllegalStateException("Unsupported RelNode: " + node);
    }
    if (_tracker != null) {
      _tracker.trackCreation(node, result);
    }
    return result;
  }

  private UnnestNode convertLogicalUncollect(Uncollect node) {
    // Extract array expressions (typically from a Project with one or more expressions)
    List<RexExpression> arrayExprs = new ArrayList<>();
    RelNode input = node.getInput();
    boolean withOrdinality = node.withOrdinality;

    if (input instanceof Project) {
      Project p = (Project) input;
      List<RelDataTypeField> outputFields = node.getRowType().getFieldList();
      List<RelDataTypeField> projectFields = p.getRowType().getFieldList();
      int numProjects = p.getProjects().size();
      int numOutputFields = outputFields.size();

      // Check if WITH ORDINALITY is present: output fields = project expressions + ordinality
      if (numOutputFields > numProjects) {
        withOrdinality = true;
      }

      // Extract all array expressions from the Project
      for (int i = 0; i < numProjects; i++) {
        arrayExprs.add(RexExpressionUtils.fromRexNode(p.getProjects().get(i)));
      }
    }

    if (arrayExprs.isEmpty()) {
      // Fallback: refer to first input ref
      arrayExprs.add(new RexExpression.InputRef(0));
      List<RelDataTypeField> fields = node.getRowType().getFieldList();
      // Check for ordinality in fallback case
      if (fields.size() > 1 && !withOrdinality) {
        withOrdinality = true;
      }
    }

    List<Integer> elementIndexes = new ArrayList<>(arrayExprs.size());
    for (int i = 0; i < arrayExprs.size(); i++) {
      elementIndexes.add(i);
    }
    int ordinalityIndex = withOrdinality ? arrayExprs.size() : UnnestNode.UNSPECIFIED_INDEX;
    UnnestNode.TableFunctionContext tableFunctionContext =
        new UnnestNode.TableFunctionContext(withOrdinality, elementIndexes, ordinalityIndex);
    return new UnnestNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.EMPTY,
        convertInputs(node.getInputs()), arrayExprs, tableFunctionContext);
  }

  // NOTE: Besides the main dispatch, this is also invoked from tryPruneUnnestPassthrough. Its result is always used
  // (either directly or rewritten into a pruned node), so it must remain free of non-idempotent side effects beyond
  // converting/tracking its own subtree.
  private BasePlanNode convertLogicalCorrelate(LogicalCorrelate node) {
    // Pattern: Correlate(left, Uncollect(Project(correlatedFields...)))
    RelNode right = node.getRight();
    // A correlate survives decorrelation only when the decorrelator could not rewrite it into a join. The only such
    // shape implemented here is CROSS JOIN UNNEST: an Uncollect, under projections and filters, of arrays projected
    // from the left row over a one-row VALUES. Only that projection is read, against the left row, and nothing below
    // it is converted, so any other correlate, including one whose array holds a sub-query, would lose that subtree
    // and return wrong rows without an error.
    // TODO: The projections above the Uncollect and the join type are not converted either, so a LEFT correlate runs
    //  as an inner one, and a projection that trims, reorders or computes the UNNEST columns is lost.
    Uncollect uncollect = findUncollect(right);
    if (uncollect == null || !isUnnestArrayInput(uncollect.getInput())) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING, unsupportedCorrelateMessage(right, uncollect != null));
    }
    RelDataType leftRowType = node.getLeft().getRowType();
    Project aliasProject = right instanceof Project ? (Project) right : null;
    Project correlatedProject = findProjectUnderUncollect(right);
    List<RexExpression> arrayExprs = new ArrayList<>();
    if (correlatedProject != null) {
      List<RelDataTypeField> outputFields = node.getRowType().getFieldList();
      // Extract all array expressions from the Project
      // The output fields include: left columns + array elements + (ordinality if present)
      // We need to extract only the array element columns (skip left columns, skip ordinality if present)
      int leftColumnCount = leftRowType.getFieldCount();
      int numProjects = correlatedProject.getProjects().size();
      List<RelDataTypeField> projectFields = correlatedProject.getRowType().getFieldList();
      for (int i = 0; i < numProjects; i++) {
        RexNode rex = correlatedProject.getProjects().get(i);
        RexExpression arrayExpr = deriveArrayExpression(rex, correlatedProject, leftRowType);
        if (arrayExpr == null) {
          arrayExpr = RexExpressionUtils.fromRexNode(rex);
        }
        arrayExprs.add(arrayExpr);
      }
    }
    if (arrayExprs.isEmpty()) {
      // Fallback: refer to first input ref
      arrayExprs.add(new RexExpression.InputRef(0));
    }
    LogicalFilter correlateFilter = findCorrelateFilter(right);
    boolean wrapWithFilter = correlateFilter != null;
    RexNode filterCondition = wrapWithFilter ? correlateFilter.getCondition() : null;
    // Use the entire correlate output schema
    PlanNode inputNode = toPlanNode(node.getLeft());
    // Ensure inputs list is mutable because downstream visitors (e.g., withInputs methods) may modify the inputs list
    List<PlanNode> inputs = new ArrayList<>();
    inputs.add(inputNode);
    ElementOrdinalInfo ordinalInfo = deriveElementOrdinalInfo(right, leftRowType, node.getRowType(), arrayExprs.size());
    boolean withOrdinality = ordinalInfo.hasOrdinality();
    List<Integer> elementIndexes = ordinalInfo.getElementIndexes();
    int ordinalityIndex = ordinalInfo.getOrdinalityIndex();
    UnnestNode.TableFunctionContext tableFunctionContext =
        new UnnestNode.TableFunctionContext(withOrdinality, elementIndexes, ordinalityIndex);
    UnnestNode unnest = new UnnestNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.EMPTY,
        inputs, arrayExprs, tableFunctionContext);
    if (wrapWithFilter) {
      // Wrap Unnest with a FilterNode; rewrite filter InputRefs to absolute output indexes
      // For multiple arrays, we need to handle rewriting differently
      RexExpression rewritten = rewriteInputRefsForMultipleArrays(
          RexExpressionUtils.fromRexNode(filterCondition), elementIndexes, ordinalityIndex);
      return new FilterNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.EMPTY,
          new ArrayList<>(List.of(unnest)), rewritten);
    }
    return unnest;
  }

  /// Returns the error for a correlate that is not CROSS JOIN UNNEST: a correlated sub-query the decorrelator could not
  /// rewrite into a join, or, when `subQueryInUnnestArray`, an UNNEST whose array holds a sub-query. Calcite cannot
  /// move a correlation through a MATCH_RECOGNIZE, so a sub-query that references the outer query below one ends up
  /// here, and gets a rewrite hint of its own.
  private static String unsupportedCorrelateMessage(RelNode right, boolean subQueryInUnnestArray) {
    if (containsMatch(right)) {
      return "A correlated sub-query over MATCH_RECOGNIZE is not supported: the planner cannot move a reference to a "
          + "column of the outer query or of an earlier FROM item through MATCH_RECOGNIZE. Remove the outer reference. "
          + "For an equality between an input column and an outer column, select the input column, add it to "
          + "PARTITION BY and join the MATCH_RECOGNIZE output on it.";
    }
    if (subQueryInUnnestArray) {
      return "A sub-query inside the array of CROSS JOIN UNNEST is not supported. Compute it in a separate FROM item, "
          + "joined on the columns it references, and use that item's column in the array.";
    }
    return "A correlated sub-query that cannot be rewritten into a join is not supported: the multi-stage engine only "
        + "supports a reference to a column of the outer query or of an earlier FROM item as an array of CROSS JOIN "
        + "UNNEST in the FROM clause, not inside a sub-query. Rewrite the sub-query as a join, or remove the outer "
        + "reference.";
  }

  /// Whether `node`, the input of the Uncollect, is what Calcite builds for the arrays of CROSS JOIN UNNEST: a
  /// projection of them over a one-row VALUES. Anything else, such as the aggregate of a scalar sub-query inside the
  /// array, is a plan the conversion would drop.
  private static boolean isUnnestArrayInput(RelNode node) {
    RelNode current = node;
    while (current instanceof Project) {
      current = ((Project) current).getInput();
    }
    return current instanceof LogicalValues;
  }

  private static boolean containsMatch(RelNode node) {
    if (node instanceof Match) {
      return true;
    }
    for (RelNode input : node.getInputs()) {
      if (containsMatch(input)) {
        return true;
      }
    }
    return false;
  }

  @Nullable
  private static Project findProjectUnderUncollect(RelNode node) {
    RelNode current = node;
    while (current != null) {
      if (current instanceof Uncollect) {
        RelNode input = ((Uncollect) current).getInput();
        return input instanceof Project ? (Project) input : null;
      }
      if (current instanceof Project) {
        current = ((Project) current).getInput();
      } else if (current instanceof LogicalFilter) {
        current = ((LogicalFilter) current).getInput();
      } else {
        return null;
      }
    }
    return null;
  }

  @Nullable
  private static Uncollect findUncollect(RelNode node) {
    RelNode current = node;
    while (current != null) {
      if (current instanceof Uncollect) {
        return (Uncollect) current;
      }
      if (current instanceof Project) {
        current = ((Project) current).getInput();
      } else if (current instanceof LogicalFilter) {
        current = ((LogicalFilter) current).getInput();
      } else {
        return null;
      }
    }
    return null;
  }

  @Nullable
  private RexExpression deriveArrayExpression(RexNode rex, Project project, RelDataType leftRowType) {
    Integer idx = resolveInputRefFromCorrel(rex, leftRowType);
    if (idx != null) {
      return new RexExpression.InputRef(idx);
    }
    RexExpression candidate = RexExpressionUtils.fromRexNode(rex);
    return candidate instanceof RexExpression.InputRef ? candidate : null;
  }

  @Nullable
  private static LogicalFilter findCorrelateFilter(RelNode node) {
    RelNode current = node;
    while (current instanceof Project || current instanceof LogicalFilter) {
      if (current instanceof LogicalFilter) {
        return (LogicalFilter) current;
      }
      current = ((Project) current).getInput();
    }
    return null;
  }

  private static ElementOrdinalInfo deriveElementOrdinalInfo(RelNode right, RelDataType leftRowType,
      RelDataType correlateOutputRowType, int numArrays) {
    Uncollect uncollect = findUncollect(right);
    boolean hasOrdinality = uncollect != null && uncollect.withOrdinality;
    ElementOrdinalAccumulator accumulator =
        new ElementOrdinalAccumulator(leftRowType.getFieldCount(), numArrays, hasOrdinality);
    if (correlateOutputRowType != null) {
      // Use the Correlate's output row type which includes left columns + unnested elements + ordinality
      accumulator.populateFromCorrelateOutput(correlateOutputRowType, leftRowType.getFieldCount());
    } else {
      // Fallback to old logic for non-Correlate cases
      if (right instanceof Uncollect) {
        accumulator.populateFromRowType(right.getRowType());
      } else if (right instanceof Project) {
        accumulator.populateFromProject((Project) right);
      } else if (right instanceof LogicalFilter) {
        LogicalFilter filter = (LogicalFilter) right;
        RelNode filterInput = filter.getInput();
        if (filterInput instanceof Uncollect) {
          accumulator.populateFromRowType(filter.getRowType());
        } else if (filterInput instanceof Project) {
          accumulator.populateFromProject((Project) filterInput);
        }
      }
    }
    if (uncollect != null) {
      accumulator.ensureOrdinalityFromRowType(uncollect.getRowType(), uncollect.withOrdinality);
    }
    return accumulator.toInfo();
  }

  private static final class ElementOrdinalAccumulator {
    private final int _base;
    private final int _numArrays;
    private final boolean _hasOrdinality;
    private final List<Integer> _elementIndexes = new ArrayList<>();
    private int _ordinalityIndex = -1;

    ElementOrdinalAccumulator(int base, int numArrays, boolean hasOrdinality) {
      _base = base;
      _numArrays = numArrays;
      _hasOrdinality = hasOrdinality;
    }

    void populateFromRowType(RelDataType rowType) {
      List<RelDataTypeField> fields = rowType.getFieldList();
      // Extract element aliases and indexes for all arrays
      for (int i = 0; i < _numArrays && i < fields.size(); i++) {
        _elementIndexes.add(_base + i);
      }
      for (int i = fields.size(); i < _numArrays; i++) {
        _elementIndexes.add(_base + i);
      }
      // Check if ordinality is present: fields.size() should be numArrays + 1
      if (fields.size() > _numArrays && _ordinalityIndex < 0) {
        _ordinalityIndex = _base + _numArrays;
      }
    }

    void populateFromProject(Project project) {
      List<RexNode> projects = project.getProjects();
      List<RelDataTypeField> projFields = project.getRowType().getFieldList();
      // Extract element aliases and indexes from project outputs
      for (int j = 0; j < projects.size() && j < _numArrays; j++) {
        _elementIndexes.add(_base + j);
      }
      for (int j = projects.size(); j < _numArrays; j++) {
        _elementIndexes.add(_base + j);
      }
      // Check if ordinality is present: projFields.size() should be numArrays + 1
      if (projFields.size() > _numArrays && _ordinalityIndex < 0) {
        _ordinalityIndex = _base + _numArrays;
      }
    }

    void populateFromCorrelateOutput(RelDataType correlateOutputRowType, int leftColumnCount) {
      List<RelDataTypeField> fields = correlateOutputRowType.getFieldList();
      int rightFieldCount = Math.min(_numArrays + (_hasOrdinality ? 1 : 0), fields.size());
      int actualLeftColumns = Math.max(0, fields.size() - rightFieldCount);
      int missingLeftColumns = Math.max(0, leftColumnCount - actualLeftColumns);
      int adjustedBase = Math.max(0, leftColumnCount - missingLeftColumns);

      for (int i = 0; i < _numArrays; i++) {
        int fieldIndex = adjustedBase + i;
        if (fieldIndex < fields.size()) {
          _elementIndexes.add(fieldIndex);
        } else {
          _elementIndexes.add(_base + i);
        }
      }
      int ordinalityFieldIndex = adjustedBase + _numArrays;
      if (_hasOrdinality && ordinalityFieldIndex < fields.size() && _ordinalityIndex < 0) {
        _ordinalityIndex = ordinalityFieldIndex;
      }
    }

    void ensureOrdinalityFromRowType(RelDataType rowType, boolean hasOrdinality) {
      if (!hasOrdinality) {
        return;
      }
      List<RelDataTypeField> fields = rowType.getFieldList();
      if (_ordinalityIndex < 0) {
        _ordinalityIndex = _base + _numArrays;
      }
    }

    ElementOrdinalInfo toInfo() {
      // For backward compatibility, provide single element index if only one array
      int singleElementIndex = _elementIndexes.isEmpty() ? -1 : _elementIndexes.get(0);
      return new ElementOrdinalInfo(singleElementIndex, _ordinalityIndex, _elementIndexes);
    }
  }

  private static final class ElementOrdinalInfo {
    private final int _elementIndex;
    private final int _ordinalityIndex;
    private final List<Integer> _elementIndexes;

    ElementOrdinalInfo(int elementIndex, int ordinalityIndex) {
      this(elementIndex, ordinalityIndex, elementIndex >= 0 ? List.of(elementIndex) : List.of());
    }

    ElementOrdinalInfo(int elementIndex, int ordinalityIndex, List<Integer> elementIndexes) {
      _elementIndex = elementIndex;
      _ordinalityIndex = ordinalityIndex;
      _elementIndexes = elementIndexes;
    }

    int getElementIndex() {
      return _elementIndex;
    }

    List<Integer> getElementIndexes() {
      return _elementIndexes;
    }

    int getOrdinalityIndex() {
      return _ordinalityIndex;
    }

    boolean hasOrdinality() {
      return _ordinalityIndex >= 0;
    }
  }

  private static RexExpression rewriteInputRefs(RexExpression expr, int elemOutIdx, int ordOutIdx) {
    if (expr instanceof RexExpression.InputRef) {
      int idx = ((RexExpression.InputRef) expr).getIndex();
      if (idx == 0 && elemOutIdx >= 0) {
        return new RexExpression.InputRef(elemOutIdx);
      } else if (idx == 1 && ordOutIdx >= 0) {
        return new RexExpression.InputRef(ordOutIdx);
      } else {
        return expr;
      }
    } else if (expr instanceof RexExpression.FunctionCall) {
      RexExpression.FunctionCall fc = (RexExpression.FunctionCall) expr;
      List<RexExpression> ops = fc.getFunctionOperands();
      List<RexExpression> rewritten = new ArrayList<>(ops.size());
      for (RexExpression op : ops) {
        rewritten.add(rewriteInputRefs(op, elemOutIdx, ordOutIdx));
      }
      return new RexExpression.FunctionCall(fc.getDataType(), fc.getFunctionName(), rewritten);
    } else {
      return expr;
    }
  }

  private static RexExpression rewriteInputRefsForMultipleArrays(RexExpression expr, List<Integer> elemOutIdxs,
      int ordOutIdx) {
    if (expr instanceof RexExpression.InputRef) {
      int idx = ((RexExpression.InputRef) expr).getIndex();
      // Map element indexes: 0 -> first element index, 1 -> second element index, etc.
      if (idx >= 0 && idx < elemOutIdxs.size() && elemOutIdxs.get(idx) >= 0) {
        return new RexExpression.InputRef(elemOutIdxs.get(idx));
      } else if (idx == elemOutIdxs.size() && ordOutIdx >= 0) {
        // Ordinality index comes after all element indexes
        return new RexExpression.InputRef(ordOutIdx);
      } else {
        return expr;
      }
    } else if (expr instanceof RexExpression.FunctionCall) {
      RexExpression.FunctionCall fc = (RexExpression.FunctionCall) expr;
      List<RexExpression> ops = fc.getFunctionOperands();
      List<RexExpression> rewritten = new ArrayList<>(ops.size());
      for (RexExpression op : ops) {
        rewritten.add(rewriteInputRefsForMultipleArrays(op, elemOutIdxs, ordOutIdx));
      }
      return new RexExpression.FunctionCall(fc.getDataType(), fc.getFunctionName(), rewritten);
    } else {
      return expr;
    }
  }

  private Integer resolveInputRefFromCorrel(RexNode expr, RelDataType leftRowType) {
    if (expr instanceof RexFieldAccess) {
      RexFieldAccess fieldAccess = (RexFieldAccess) expr;
      if (fieldAccess.getReferenceExpr() instanceof RexCorrelVariable) {
        // The field index refers to the correlation variable's row type, which is the left input's row type. Prefer
        // it over the name: the left input's field names need not match the names used in the query, e.g. when the
        // left input is an aggregate whose output fields are named like agg#0.
        Integer idx = resolveCorrelFieldByIndex(fieldAccess, leftRowType);
        if (idx != null) {
          return idx;
        }
        String fieldName = fieldAccess.getField().getName();
        List<RelDataTypeField> fields = leftRowType.getFieldList();
        // SQL field names are case-insensitive by default in Calcite, so we use equalsIgnoreCase for matching.
        // NOTE: This assumes that the schema is configured with Calcite's default case-insensitivity.
        // If the schema is case-sensitive, this approach may produce incorrect results. Update logic if needed.
        for (int i = 0; i < fields.size(); i++) {
          String candidateName = fields.get(i).getName();
          if (candidateName == null) {
            continue;
          }
          if (candidateName.equals(fieldName)) {
            return i;
          }
          if (candidateName.equalsIgnoreCase(fieldName)) {
            if (_caseSensitive) {
              LOGGER.warn("Skipping correlated reference '{}' vs '{}' because schema is case-sensitive. "
                  + "Adjust query or enable case-insensitive matching.", fieldName, candidateName);
            } else {
              LOGGER.warn("Case-insensitive field match for correlated reference '{}' vs '{}'. "
                  + "Ensure schema case-sensitivity is configured as expected.", fieldName, candidateName);
              return i;
            }
          }
        }
      }
    }
    return null;
  }

  /// Resolves a correlated field reference by position, as long as the correlation variable's row type still lines
  /// up with the left input's row type (same field count and the same field type at that position). Returns null
  /// otherwise, so that the caller can fall back to matching by name.
  @Nullable
  private static Integer resolveCorrelFieldByIndex(RexFieldAccess fieldAccess, RelDataType leftRowType) {
    RelDataType correlRowType = fieldAccess.getReferenceExpr().getType();
    if (!correlRowType.isStruct() || correlRowType.getFieldCount() != leftRowType.getFieldCount()) {
      return null;
    }
    int index = fieldAccess.getField().getIndex();
    if (index < 0 || index >= leftRowType.getFieldCount()) {
      return null;
    }
    RelDataType leftFieldType = leftRowType.getFieldList().get(index).getType();
    return SqlTypeUtil.equalSansNullability(leftFieldType, fieldAccess.getField().getType()) ? index : null;
  }

  private ExchangeNode convertLogicalExchange(Exchange node) {
    RelDistribution distribution = node.getDistribution();
    RelDistribution.Type distributionType = distribution.getType();
    PinotRelExchangeType exchangeType;
    List<Integer> keys;
    Boolean prePartitioned;
    List<RelFieldCollation> collations;
    boolean sortOnSender;
    boolean sortOnReceiver;
    if (node instanceof PinotLogicalSortExchange) {
      PinotLogicalSortExchange sortExchange = (PinotLogicalSortExchange) node;
      exchangeType = sortExchange.getExchangeType();
      keys = distribution.getKeys();
      prePartitioned = sortExchange.getPrePartitioned();
      collations = sortExchange.getCollation().getFieldCollations();
      sortOnSender = sortExchange.isSortOnSender();
      sortOnReceiver = sortExchange.isSortOnReceiver();
    } else {
      assert node instanceof PinotLogicalExchange;
      PinotLogicalExchange exchange = (PinotLogicalExchange) node;
      exchangeType = exchange.getExchangeType();
      keys = exchange.getKeys();
      prePartitioned = exchange.getPrePartitioned();
      collations = null;
      sortOnSender = false;
      sortOnReceiver = false;
    }
    if (keys.isEmpty()) {
      keys = null;
    }
    if (prePartitioned == null) {
      if (distributionType == RelDistribution.Type.HASH_DISTRIBUTED) {
        RelDistribution inputDistributionTrait = node.getInputs().get(0).getTraitSet().getDistribution();
        prePartitioned = distribution.equals(inputDistributionTrait);
      } else {
        prePartitioned = false;
      }
    }
    return new ExchangeNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), convertInputs(node.getInputs()),
        exchangeType, distributionType, keys, prePartitioned, collations, sortOnSender, sortOnReceiver, null, null,
        _hashFunction);
  }

  private SetOpNode convertLogicalSetOp(SetOp node) {
    return new SetOpNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), SetOpNode.SetOpType.fromObject(node), node.all);
  }

  private ValueNode convertLogicalValues(LogicalValues node) {
    List<List<RexExpression.Literal>> literalRows = new ArrayList<>(node.tuples.size());
    for (List<RexLiteral> tuple : node.tuples) {
      List<RexExpression.Literal> literalRow = new ArrayList<>(tuple.size());
      for (RexLiteral rexLiteral : tuple) {
        literalRow.add(RexExpressionUtils.fromRexLiteral(rexLiteral));
      }
      literalRows.add(literalRow);
    }
    return new ValueNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), literalRows);
  }

  private WindowNode convertLogicalWindow(LogicalWindow node) {
    // Only a single Window Group should exist per WindowNode.
    Preconditions.checkState(node.groups.size() == 1, "Only a single window group is allowed, got: %s",
        node.groups.size());
    Window.Group windowGroup = node.groups.get(0);

    int numAggregates = windowGroup.aggCalls.size();
    List<RexExpression.FunctionCall> aggCalls = new ArrayList<>(numAggregates);
    for (int i = 0; i < numAggregates; i++) {
      aggCalls.add(RexExpressionUtils.fromWindowAggregateCall(windowGroup.aggCalls.get(i)));
    }
    WindowNode.WindowFrameType windowFrameType =
        windowGroup.isRows ? WindowNode.WindowFrameType.ROWS : WindowNode.WindowFrameType.RANGE;

    int lowerBound;
    if (windowGroup.lowerBound.isUnbounded()) {
      // Lower bound can't be unbounded following
      lowerBound = Integer.MIN_VALUE;
    } else if (windowGroup.lowerBound.isCurrentRow()) {
      lowerBound = 0;
    } else {
      // The literal value is extracted from the constants in the PinotWindowExchangeNodeInsertRule
      RexLiteral offset = (RexLiteral) windowGroup.lowerBound.getOffset();
      lowerBound = offset == null ? Integer.MIN_VALUE
          : (windowGroup.lowerBound.isPreceding() ? -1 * RexExpressionUtils.getValueAsInt(offset)
              : RexExpressionUtils.getValueAsInt(offset));
    }
    int upperBound;
    if (windowGroup.upperBound.isUnbounded()) {
      // Upper bound can't be unbounded preceding
      upperBound = Integer.MAX_VALUE;
    } else if (windowGroup.upperBound.isCurrentRow()) {
      upperBound = 0;
    } else {
      // The literal value is extracted from the constants in the PinotWindowExchangeNodeInsertRule
      RexLiteral offset = (RexLiteral) windowGroup.upperBound.getOffset();
      upperBound = offset == null ? Integer.MAX_VALUE
          : (windowGroup.upperBound.isFollowing() ? RexExpressionUtils.getValueAsInt(offset)
              : -1 * RexExpressionUtils.getValueAsInt(offset));
    }

    // TODO: The constants are already extracted in the PinotWindowExchangeNodeInsertRule, we can remove them from
    // the WindowNode and plan serde.
    List<RexExpression.Literal> constants = new ArrayList<>(node.constants.size());
    for (RexLiteral constant : node.constants) {
      constants.add(RexExpressionUtils.fromRexLiteral(constant));
    }
    return new WindowNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), windowGroup.keys.asList(), windowGroup.orderKeys.getFieldCollations(),
        aggCalls, windowFrameType, lowerBound, upperBound, fromRexWindowExclusion(windowGroup.exclude), constants);
  }

  /// Converts Calcite's [Match] (SQL:2016 MATCH_RECOGNIZE) into a [MatchNode].
  ///
  /// The main job is lowering Calcite's encoding of the `PATTERN` clause - a `RexCall` tree of
  /// PATTERN_CONCAT / PATTERN_ALTER / PATTERN_QUANTIFIER over string literals - into the explicit
  /// [RowPattern] tree, and binding every pattern variable reference to an ordinal in the symbol table so that
  /// the operator never string-matches variable names.
  ///
  /// [org.apache.pinot.query.validate.MatchRecognizeValidator] runs on the `SqlNode` tree before
  /// conversion: it rewrites an omitted `AFTER MATCH` to `SKIP PAST LAST ROW` (the SQL:2016 default, not
  /// Calcite's `SKIP TO NEXT ROW`) and rejects the constructs that are not supported yet. No default is
  /// re-applied here. The rejections repeated below are a safety net: [MatchNode] cannot represent those
  /// constructs, so dropping one silently would return wrong rows.
  private MatchNode convertLogicalMatch(Match node) {
    if (node.isAllRows()) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "ALL ROWS PER MATCH is not supported yet in MATCH_RECOGNIZE. Use ONE ROW PER MATCH (the default) and "
              + "expose the per-match values you need through the MEASURES clause.");
    }
    if (!node.getSubsets().isEmpty()) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "SUBSET is not supported yet in MATCH_RECOGNIZE. Remove the SUBSET clause and reference the individual "
              + "pattern variables directly.");
    }
    if (node.getInterval() != null) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "WITHIN is not supported yet in MATCH_RECOGNIZE. Remove the WITHIN clause and bound the match with a "
              + "predicate in the DEFINE clause instead.");
    }
    if (node.getMeasures().isEmpty()) {
      // Calcite's SqlValidatorImpl.validateMatchRecognize sets the row type of a measures-less MATCH_RECOGNIZE to the
      // whole input row type, which is not the ONE ROW PER MATCH shape at all. MatchRecognizeValidator already
      // rejects this on the SqlNode tree; this is the safety net, because the output schema below would otherwise be
      // silently wrong rather than merely unsupported.
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "MATCH_RECOGNIZE requires a MEASURES clause. ONE ROW PER MATCH emits the PARTITION BY columns plus the "
              + "MEASURES, so add at least one measure, e.g. MEASURES MATCH_NUMBER() AS mno.");
    }

    validateMatchPartitionKeyTypes(node);
    for (Map.Entry<String, RexNode> measure : node.getMeasures().entrySet()) {
      validateMatchAggregateOperandTypes(measure.getValue(), measure.getKey());
    }

    // Order the symbol table by first appearance in PATTERN so the ordinals are deterministic and independent of the
    // iteration order of Calcite's pattern definition map.
    Map<String, Integer> symbolOrdinals = new LinkedHashMap<>();
    collectPatternSymbols(node.getPattern(), symbolOrdinals);
    Map<String, RexNode> patternDefinitions = node.getPatternDefinitions();
    // A DEFINE for a variable that never appears in PATTERN is dead code, but keep it in the table rather than
    // dropping it silently.
    for (String name : patternDefinitions.keySet()) {
      symbolOrdinals.putIfAbsent(name, symbolOrdinals.size());
    }

    List<PatternSymbol> patternSymbols = new ArrayList<>(symbolOrdinals.size());
    for (String name : symbolOrdinals.keySet()) {
      RexNode definition = patternDefinitions.get(name);
      // Per SQL:2016 a pattern variable with no DEFINE entry matches every row; that is modeled as a null definition.
      patternSymbols.add(new PatternSymbol(name,
          definition != null ? toBoundRexExpression(definition, symbolOrdinals) : null));
    }

    List<MatchNode.Measure> measures = new ArrayList<>(node.getMeasures().size());
    for (Map.Entry<String, RexNode> measure : node.getMeasures().entrySet()) {
      measures.add(
          new MatchNode.Measure(measure.getKey(), toBoundRexExpression(measure.getValue(), symbolOrdinals)));
    }

    RowPattern pattern =
        withAnchors(toRowPattern(node.getPattern(), symbolOrdinals), node.isStrictStart(), node.isStrictEnd());

    RexNode after = node.getAfter();
    MatchNode.AfterMatchSkipMode afterMatchSkipMode = toAfterMatchSkipMode(after);
    // Only SKIP TO FIRST / SKIP TO LAST have a target variable; the other modes keep NO_SKIP_TO_SYMBOL, which must
    // stay distinguishable from the legitimate ordinal 0.
    boolean hasSkipTarget = afterMatchSkipMode == MatchNode.AfterMatchSkipMode.TO_FIRST
        || afterMatchSkipMode == MatchNode.AfterMatchSkipMode.TO_LAST;
    int afterMatchSkipToSymbolOrdinal =
        hasSkipTarget ? toAfterMatchSkipToSymbolOrdinal((RexCall) after, symbolOrdinals)
            : MatchNode.NO_SKIP_TO_SYMBOL;

    return new MatchNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.EMPTY,
        convertInputs(node.getInputs()), patternSymbols, pattern, measures, partitionKeysInSourceOrder(node),
        node.getOrderKeys().getFieldCollations(), afterMatchSkipMode, afterMatchSkipToSymbolOrdinal,
        MatchNode.RowsPerMatchMode.ONE_ROW_PER_MATCH);
  }

  private static void validateMatchPartitionKeyTypes(Match node) {
    List<RelDataTypeField> inputFields = node.getInput().getRowType().getFieldList();
    for (int partitionKey : node.getPartitionKeys()) {
      RelDataTypeField field = inputFields.get(partitionKey);
      if (field.getType().getSqlTypeName() == SqlTypeName.ARRAY) {
        throw new QueryException(QueryErrorCode.QUERY_PLANNING,
            "MATCH_RECOGNIZE does not support multi-value or ARRAY PARTITION BY columns: '" + field.getName()
                + "'. Partition by a single-value column instead.");
      }
    }
  }

  private static void validateMatchAggregateOperandTypes(RexNode expression, String measureName) {
    if (!(expression instanceof RexCall)) {
      return;
    }
    RexCall call = (RexCall) expression;
    if (call.getOperator() instanceof SqlAggFunction) {
      for (RexNode operand : call.getOperands()) {
        if (operand.getType().getSqlTypeName() == SqlTypeName.ARRAY) {
          throw new QueryException(QueryErrorCode.QUERY_PLANNING,
              "MATCH_RECOGNIZE measure '" + measureName + "' applies aggregate '" + call.getOperator().getName()
                  + "' to a multi-value or ARRAY operand, which is not supported. Aggregate a single-value column "
                  + "instead.");
        }
      }
    }
    for (RexNode operand : call.getOperands()) {
      validateMatchAggregateOperandTypes(operand, measureName);
    }
  }

  /// The input column indexes of the `PARTITION BY` keys, in `PARTITION BY` **source** order.
  ///
  /// `MatchOperator` emits the partition columns positionally in this order, so it has to agree with the output row
  /// type. [Match#getPartitionKeys()] is an `ImmutableBitSet` and has lost the order; [PinotLogicalMatch] recovered it
  /// right after `SqlToRelConverter`, while the input field names still matched the `PARTITION BY` names.
  private static List<Integer> partitionKeysInSourceOrder(Match node) {
    if (node instanceof PinotLogicalMatch) {
      return ((PinotLogicalMatch) node).getPartitionKeysInSourceOrder();
    }
    // Any other Match only knows its keys as a set, which is the source order only for a single partition column.
    int numPartitionFields = node.getRowType().getFieldCount() - node.getMeasures().size();
    Preconditions.checkState(numPartitionFields <= 1,
        "MATCH_RECOGNIZE with %s PARTITION BY columns must be planned as a PinotLogicalMatch to keep their order, "
            + "got: %s", numPartitionFields, node);
    return node.getPartitionKeys().asList();
  }

  /// Registers every pattern variable of `pattern` in `symbolOrdinals`, in order of first appearance.
  private static void collectPatternSymbols(RexNode pattern, Map<String, Integer> symbolOrdinals) {
    if (pattern instanceof RexLiteral) {
      symbolOrdinals.putIfAbsent(RexLiteral.stringValue(pattern), symbolOrdinals.size());
      return;
    }
    if (pattern instanceof RexCall) {
      for (RexNode operand : patternChildren((RexCall) pattern)) {
        collectPatternSymbols(operand, symbolOrdinals);
      }
    }
  }

  /// The sub-pattern operands of a pattern call. All operands are sub-patterns except for a quantifier, whose last
  /// three operands are the bounds and the reluctant flag rather than pattern variables.
  private static List<RexNode> patternChildren(RexCall call) {
    return call.getKind() == SqlKind.PATTERN_QUANTIFIER ? call.getOperands().subList(0, 1) : call.getOperands();
  }

  private RowPattern toRowPattern(RexNode pattern, Map<String, Integer> symbolOrdinals) {
    if (pattern instanceof RexLiteral) {
      String name = RexLiteral.stringValue(pattern);
      Integer ordinal = symbolOrdinals.get(name);
      Preconditions.checkState(ordinal != null, "Unknown MATCH_RECOGNIZE pattern variable: %s", name);
      return new RowPattern.Symbol(ordinal);
    }
    Preconditions.checkState(pattern instanceof RexCall, "Unsupported MATCH_RECOGNIZE PATTERN node: %s", pattern);
    RexCall call = (RexCall) pattern;
    switch (call.getKind()) {
      case PATTERN_CONCAT:
        return new RowPattern.Concat(flattenRowPatterns(call, symbolOrdinals));
      case PATTERN_ALTER:
        return new RowPattern.Alternate(flattenRowPatterns(call, symbolOrdinals));
      case PATTERN_QUANTIFIER:
        return toQuantifier(call, symbolOrdinals);
      case PATTERN_PERMUTE:
        throw new QueryException(QueryErrorCode.QUERY_PLANNING,
            "PERMUTE is not supported yet in the MATCH_RECOGNIZE PATTERN clause. Expand the permutation into an "
                + "explicit alternation, e.g. PATTERN ((A B) | (B A)).");
      case PATTERN_EXCLUDED:
        throw new QueryException(QueryErrorCode.QUERY_PLANNING,
            "Pattern exclusions '{- -}' are not supported yet in the MATCH_RECOGNIZE PATTERN clause. Remove the "
                + "exclusion; note that exclusions only affect ALL ROWS PER MATCH output, which is also not "
                + "supported yet.");
      default:
        throw new QueryException(QueryErrorCode.QUERY_PLANNING,
            "Unsupported MATCH_RECOGNIZE PATTERN construct: '" + call + "'.");
    }
  }

  /// Flattens the left-deep binary tree Calcite builds for `A B C` and `A | B | C` into the operands of a
  /// single n-ary node. Both operators are associative and the operand order is preserved, so the SQL:2016
  /// leftmost-alternative-wins rule is unaffected.
  private List<RowPattern> flattenRowPatterns(RexCall call, Map<String, Integer> symbolOrdinals) {
    List<RowPattern> children = new ArrayList<>(call.getOperands().size());
    flattenRowPatterns(call, call.getKind(), symbolOrdinals, children);
    return children;
  }

  private void flattenRowPatterns(RexNode pattern, SqlKind kind, Map<String, Integer> symbolOrdinals,
      List<RowPattern> children) {
    if (pattern instanceof RexCall && pattern.getKind() == kind) {
      for (RexNode operand : ((RexCall) pattern).getOperands()) {
        flattenRowPatterns(operand, kind, symbolOrdinals, children);
      }
    } else {
      children.add(toRowPattern(pattern, symbolOrdinals));
    }
  }

  private RowPattern toQuantifier(RexCall call, Map<String, Integer> symbolOrdinals) {
    List<RexNode> operands = call.getOperands();
    Preconditions.checkState(operands.size() == 4,
        "Expecting 4 operands in MATCH_RECOGNIZE pattern quantifier, got: %s", operands.size());
    RowPattern child = toRowPattern(operands.get(0), symbolOrdinals);
    // Calcite writes -1 for an unspecified bound: `*`, `+` and `{n,}` leave the maximum open, `{,m}` leaves the
    // minimum open. SQL:2016 reads an omitted minimum as 0, while an omitted maximum stays unbounded.
    int minRepeat = toQuantifierBound(operands.get(1), call);
    int maxRepeat = toQuantifierBound(operands.get(2), call);
    if (minRepeat == UNSPECIFIED_QUANTIFIER_BOUND) {
      minRepeat = 0;
    }
    if (maxRepeat != RowPattern.Quantifier.UNBOUNDED && maxRepeat < minRepeat) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "MATCH_RECOGNIZE pattern quantifier '" + call + "' has an upper bound (" + maxRepeat
              + ") smaller than its lower bound (" + minRepeat + "), so it can never match.");
    }
    // The reluctant forms (`*?`, `+?`, `??`, `{n,m}?`) prefer the shortest match.
    return new RowPattern.Quantifier(child, minRepeat, maxRepeat, !RexLiteral.booleanValue(operands.get(3)));
  }

  /// Reads one repetition bound. Any non-negative int is accepted: `SqlToRelConverter` has already rejected a bound
  /// outside the int range, and a large bound costs nothing extra at runtime. The runtime compiles a quantifier into a
  /// single loop guarded by a counter rather than one copy of its body per repetition, so the automaton does not grow
  /// with the bound, and the counter never exceeds one more than the partition row count, which
  /// `maxRowsInMatchPartition` caps. The work and memory of a match attempt are bounded by `maxStepsPerMatchAttempt`,
  /// the partition row limit and the cap on retained backtracking state, none of which depends on the bound.
  private int toQuantifierBound(RexNode bound, RexCall call) {
    int value = RexExpressionUtils.getValueAsInt(bound);
    if (value < UNSPECIFIED_QUANTIFIER_BOUND) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "MATCH_RECOGNIZE pattern quantifier '" + call + "' has a negative repetition bound: " + value + ".");
    }
    return value;
  }

  /// Turns Calcite's `strictStart` / `strictEnd` booleans back into the `^` and `$` anchor
  /// nodes that [RowPattern] models explicitly.
  private static RowPattern withAnchors(RowPattern pattern, boolean strictStart, boolean strictEnd) {
    if (!strictStart && !strictEnd) {
      return pattern;
    }
    List<RowPattern> children = new ArrayList<>();
    if (strictStart) {
      children.add(RowPattern.AnchorStart.INSTANCE);
    }
    if (pattern.getKind() == RowPattern.Kind.CONCAT) {
      children.addAll(((RowPattern.Concat) pattern).getChildren());
    } else {
      children.add(pattern);
    }
    if (strictEnd) {
      children.add(RowPattern.AnchorEnd.INSTANCE);
    }
    return new RowPattern.Concat(children);
  }

  private static MatchNode.AfterMatchSkipMode toAfterMatchSkipMode(RexNode after) {
    // SKIP TO FIRST / SKIP TO LAST carry their target variable, so they arrive as a call; the other two modes are
    // symbol literals.
    if (after instanceof RexCall) {
      SqlKind kind = after.getKind();
      if (kind == SqlKind.SKIP_TO_FIRST) {
        return MatchNode.AfterMatchSkipMode.TO_FIRST;
      }
      if (kind == SqlKind.SKIP_TO_LAST) {
        return MatchNode.AfterMatchSkipMode.TO_LAST;
      }
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "Unsupported MATCH_RECOGNIZE AFTER MATCH SKIP clause: '" + after + "'.");
    }
    Preconditions.checkState(after instanceof RexLiteral,
        "Expecting a literal for MATCH_RECOGNIZE AFTER MATCH SKIP, got: %s", after);
    Object option = ((RexLiteral) after).getValue();
    if (option == SqlMatchRecognize.AfterOption.SKIP_PAST_LAST_ROW) {
      return MatchNode.AfterMatchSkipMode.PAST_LAST_ROW;
    }
    if (option == SqlMatchRecognize.AfterOption.SKIP_TO_NEXT_ROW) {
      return MatchNode.AfterMatchSkipMode.TO_NEXT_ROW;
    }
    throw new QueryException(QueryErrorCode.QUERY_PLANNING,
        "Unsupported MATCH_RECOGNIZE AFTER MATCH SKIP clause: '" + after + "'.");
  }

  private static int toAfterMatchSkipToSymbolOrdinal(RexCall after, Map<String, Integer> symbolOrdinals) {
    String name = RexLiteral.stringValue(after.getOperands().get(0));
    Integer ordinal = symbolOrdinals.get(name);
    if (ordinal == null) {
      throw new QueryException(QueryErrorCode.QUERY_PLANNING,
          "MATCH_RECOGNIZE AFTER MATCH SKIP TO references pattern variable '" + name
              + "', which does not appear in the PATTERN clause.");
    }
    return ordinal;
  }

  private RexExpression toBoundRexExpression(RexNode rexNode, Map<String, Integer> symbolOrdinals) {
    return bindPatternFieldRefs(RexExpressionUtils.fromRexNode(rexNode), symbolOrdinals);
  }

  /// Binds every [RexExpression.PatternFieldRef] in `expression` to its pattern symbol ordinal.
  /// [RexExpressionUtils] has no symbol table, so the references it produces are unresolved; the plan
  /// serializer rejects an unresolved reference rather than writing an ambiguous one to the wire.
  ///
  /// An alpha that is not a pattern variable is the SQL:2016 universal row pattern variable: Calcite has no
  /// dedicated representation for an unqualified column reference such as `price` in
  /// `DEFINE UP AS price > PREV(price)` and reuses the row source alias instead. Those bind to
  /// [RexExpression.PatternFieldRef#UNIVERSAL_SYMBOL_ORDINAL].
  private RexExpression bindPatternFieldRefs(RexExpression expression, Map<String, Integer> symbolOrdinals) {
    if (expression instanceof RexExpression.PatternFieldRef) {
      RexExpression.PatternFieldRef ref = (RexExpression.PatternFieldRef) expression;
      return ref.withSymbolOrdinal(symbolOrdinals.getOrDefault(ref.getAlpha(),
          RexExpression.PatternFieldRef.UNIVERSAL_SYMBOL_ORDINAL));
    }
    if (!(expression instanceof RexExpression.FunctionCall)) {
      return expression;
    }
    RexExpression.FunctionCall call = (RexExpression.FunctionCall) expression;
    List<RexExpression> operands = call.getFunctionOperands();
    List<RexExpression> boundOperands = new ArrayList<>(operands.size());
    boolean changed = false;
    for (RexExpression operand : operands) {
      RexExpression bound = bindPatternFieldRefs(operand, symbolOrdinals);
      changed |= bound != operand;
      boundOperands.add(bound);
    }
    return changed ? new RexExpression.FunctionCall(call.getDataType(), call.getFunctionName(), boundOperands,
        call.isDistinct(), call.isIgnoreNulls()) : call;
  }

  public static WindowNode.WindowExclusion fromRexWindowExclusion(RexWindowExclusion exclude) {
    if (exclude == RexWindowExclusion.EXCLUDE_CURRENT_ROW) {
      return WindowNode.WindowExclusion.CURRENT_ROW;
    } else if (exclude == RexWindowExclusion.EXCLUDE_GROUP) {
      return WindowNode.WindowExclusion.GROUP;
    } else if (exclude == RexWindowExclusion.EXCLUDE_TIES) {
      return WindowNode.WindowExclusion.TIES;
    }
    return WindowNode.WindowExclusion.NO_OTHERS;
  }

  private SortNode convertLogicalSort(LogicalSort node) {
    int fetch = RexExpressionUtils.getValueAsInt(node.fetch);
    int offset = RexExpressionUtils.getValueAsInt(node.offset);
    return new SortNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), node.getCollation().getFieldCollations(), fetch, offset);
  }

  private AggregateNode convertLogicalAggregate(PinotLogicalAggregate node) {
    List<AggregateCall> aggregateCalls = node.getAggCallList();
    int numAggregates = aggregateCalls.size();
    List<RexExpression.FunctionCall> functionCalls = new ArrayList<>(numAggregates);
    List<Integer> filterArgs = new ArrayList<>(numAggregates);
    for (AggregateCall aggregateCall : aggregateCalls) {
      functionCalls.add(RexExpressionUtils.fromAggregateCall(aggregateCall));
      filterArgs.add(aggregateCall.filterArg);
    }
    return new AggregateNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), functionCalls, filterArgs, node.getGroupSet().asList(), node.getAggType(),
        node.isLeafReturnFinalResult(), node.getCollations(), node.getLimit(),
        GroupingSetsPlanUtils.computeGroupingSets(node));
  }

  private MvAggregateNode convertLogicalMvAggregate(PinotLogicalMvAggregate node) {
    List<AggregateCall> aggregateCalls = node.getAggCallList();
    int numAggregates = aggregateCalls.size();
    List<RexExpression.FunctionCall> functionCalls = new ArrayList<>(numAggregates);
    List<Integer> filterArgs = new ArrayList<>(numAggregates);
    for (AggregateCall aggregateCall : aggregateCalls) {
      functionCalls.add(RexExpressionUtils.fromAggregateCall(aggregateCall));
      filterArgs.add(aggregateCall.filterArg);
    }
    return new MvAggregateNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()),
        NodeHint.fromRelHints(node.getHints()), convertInputs(node.getInputs()), functionCalls, filterArgs,
        node.getGroupSet().asList(), node.getAggType(), node.isLeafReturnFinalResult(), node.getCollations(),
        node.getLimit(), node.getMvKeyIndexes());
  }

  private ProjectNode convertLogicalProject(LogicalProject node) {
    if (_pruneUnnestColumns) {
      ProjectNode pruned = tryPruneUnnestPassthrough(node);
      if (pruned != null) {
        return pruned;
      }
    }
    return new ProjectNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), RexExpressionUtils.fromRexNodes(node.getProjects()));
  }

  /// When a Project sits directly above a CROSS JOIN UNNEST (a [LogicalCorrelate] over [Uncollect]), prunes
  /// the input (passthrough) columns that the Project does not reference - notably the unnested source array - from the
  /// [UnnestNode] output, so the operator does not copy them into every exploded row. The Project's own
  /// `InputRef`s are remapped from the full correlate-output index space to the pruned space.
  ///
  /// Returns `null` (caller falls back to the default conversion, preserving all passthrough columns) when the
  /// pattern is not recognized, the layout is not the standard one, or pruning would be a no-op.
  @Nullable
  private ProjectNode tryPruneUnnestPassthrough(LogicalProject node) {
    List<RelNode> inputs = node.getInputs();
    if (inputs.size() != 1 || !(inputs.get(0) instanceof LogicalCorrelate)) {
      return null;
    }
    LogicalCorrelate correlate = (LogicalCorrelate) inputs.get(0);
    RelNode right = correlate.getRight();
    // Only handle the UNNEST pattern, and only when no correlate-filter wraps the Uncollect. With a wrapping filter,
    // convertLogicalCorrelate emits a FilterNode, so the Project no longer sits directly on the UnnestNode.
    if (findUncollect(right) == null || findCorrelateFilter(right) != null) {
      // Cheap structural check failed before any conversion: let the caller fall back to the default conversion.
      return null;
    }
    // Convert the correlate exactly once. From here we always return a ProjectNode wrapping this converted input, so
    // the caller never re-runs the (side-effecting, tracker-registering) conversion of the left subtree.
    BasePlanNode converted = convertLogicalCorrelate(correlate);
    if (converted instanceof UnnestNode) {
      ProjectNode pruned = buildPrunedProject(node, (UnnestNode) converted, correlate);
      if (pruned != null) {
        return pruned;
      }
    }
    // Not prunable (unexpected layout, no-op, or non-UnnestNode): wrap the already-converted input in a Project.
    if (_tracker != null) {
      _tracker.trackCreation(correlate, converted);
    }
    return new ProjectNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        new ArrayList<>(List.of(converted)), RexExpressionUtils.fromRexNodes(node.getProjects()));
  }

  /// Builds the pruned Project-over-UnnestNode for the standard CROSS JOIN UNNEST layout, or returns `null` when
  /// the layout is non-standard or pruning would be a no-op (all passthrough columns are referenced downstream). On
  /// success it registers the new UnnestNode with the tracker against `correlate`.
  @Nullable
  private ProjectNode buildPrunedProject(LogicalProject node, UnnestNode full, RelNode correlate) {
    if (full.isPrunedPassthrough()) {
      return null;
    }
    DataSchema fullSchema = full.getDataSchema();
    int outSize = fullSchema.size();
    int numArrays = full.getArrayExprs().size();
    boolean withOrdinality = full.isWithOrdinality();
    int leftCount = outSize - numArrays - (withOrdinality ? 1 : 0);
    if (leftCount <= 0) {
      // No passthrough columns to prune.
      return null;
    }
    // Only handle the clean layout produced by the standard path: passthrough columns occupy [0, leftCount) and the
    // element (then ordinality) columns occupy the trailing region. Fall back otherwise.
    List<Integer> elementIndexes = full.getElementIndexes();
    if (elementIndexes.size() != numArrays) {
      return null;
    }
    for (int k = 0; k < numArrays; k++) {
      if (elementIndexes.get(k) != leftCount + k) {
        return null;
      }
    }
    if (withOrdinality && full.getOrdinalityIndex() != leftCount + numArrays) {
      return null;
    }
    // Collect referenced passthrough (left) columns from the project expressions.
    List<RexExpression> projects = RexExpressionUtils.fromRexNodes(node.getProjects());
    boolean[] referenced = new boolean[leftCount];
    for (RexExpression project : projects) {
      collectReferencedColumns(project, leftCount, referenced);
    }
    List<Integer> retained = new ArrayList<>();
    for (int i = 0; i < leftCount; i++) {
      if (referenced[i]) {
        retained.add(i);
      }
    }
    if (retained.size() == leftCount) {
      // All passthrough columns are used downstream; pruning would be a no-op.
      return null;
    }
    int numRetained = retained.size();
    // Build the old (full correlate output) -> new (pruned output) index map.
    int[] oldToNew = new int[outSize];
    Arrays.fill(oldToNew, -1);
    for (int i = 0; i < numRetained; i++) {
      oldToNew[retained.get(i)] = i;
    }
    for (int k = 0; k < numArrays; k++) {
      oldToNew[leftCount + k] = numRetained + k;
    }
    if (withOrdinality) {
      oldToNew[leftCount + numArrays] = numRetained + numArrays;
    }
    // Build the pruned output schema: retained passthrough columns, then element columns, then ordinality.
    int newSize = numRetained + numArrays + (withOrdinality ? 1 : 0);
    String[] columnNames = new String[newSize];
    ColumnDataType[] columnTypes = new ColumnDataType[newSize];
    for (int i = 0; i < numRetained; i++) {
      int oldIdx = retained.get(i);
      columnNames[i] = fullSchema.getColumnName(oldIdx);
      columnTypes[i] = fullSchema.getColumnDataType(oldIdx);
    }
    for (int k = 0; k < numArrays; k++) {
      columnNames[numRetained + k] = fullSchema.getColumnName(leftCount + k);
      columnTypes[numRetained + k] = fullSchema.getColumnDataType(leftCount + k);
    }
    if (withOrdinality) {
      columnNames[numRetained + numArrays] = fullSchema.getColumnName(leftCount + numArrays);
      columnTypes[numRetained + numArrays] = fullSchema.getColumnDataType(leftCount + numArrays);
    }
    DataSchema prunedSchema = new DataSchema(columnNames, columnTypes);
    // Recompute element/ordinality indexes against the pruned (smaller) output.
    List<Integer> newElementIndexes = new ArrayList<>(numArrays);
    for (int k = 0; k < numArrays; k++) {
      newElementIndexes.add(numRetained + k);
    }
    int newOrdinalityIndex = withOrdinality ? numRetained + numArrays : UnnestNode.UNSPECIFIED_INDEX;
    UnnestNode.TableFunctionContext context = new UnnestNode.TableFunctionContext(withOrdinality, newElementIndexes,
        newOrdinalityIndex, retained, true);
    UnnestNode prunedUnnest = new UnnestNode(DEFAULT_STAGE_ID, prunedSchema, full.getNodeHint(), full.getInputs(),
        full.getArrayExprs(), context);
    if (_tracker != null) {
      _tracker.trackCreation(correlate, prunedUnnest);
    }
    // Remap the project's input refs from the full correlate-output space to the pruned space.
    List<RexExpression> remappedProjects = new ArrayList<>(projects.size());
    for (RexExpression project : projects) {
      remappedProjects.add(remapInputRefs(project, oldToNew));
    }
    return new ProjectNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        new ArrayList<>(List.of(prunedUnnest)), remappedProjects);
  }

  private static void collectReferencedColumns(RexExpression expr, int leftCount, boolean[] referenced) {
    if (expr instanceof RexExpression.InputRef) {
      int idx = ((RexExpression.InputRef) expr).getIndex();
      if (idx >= 0 && idx < leftCount) {
        referenced[idx] = true;
      }
    } else if (expr instanceof RexExpression.FunctionCall) {
      for (RexExpression op : ((RexExpression.FunctionCall) expr).getFunctionOperands()) {
        collectReferencedColumns(op, leftCount, referenced);
      }
    }
  }

  private static RexExpression remapInputRefs(RexExpression expr, int[] oldToNew) {
    if (expr instanceof RexExpression.InputRef) {
      int idx = ((RexExpression.InputRef) expr).getIndex();
      int mapped = (idx >= 0 && idx < oldToNew.length) ? oldToNew[idx] : -1;
      // mapped is always >= 0 here: passthrough columns referenced by the project were retained, and element/
      // ordinality columns are always mapped. Guard defensively to avoid silently corrupting indexes.
      Preconditions.checkState(mapped >= 0, "Unexpected unmapped InputRef index %s while pruning UNNEST passthrough",
          idx);
      return new RexExpression.InputRef(mapped);
    } else if (expr instanceof RexExpression.FunctionCall) {
      RexExpression.FunctionCall fc = (RexExpression.FunctionCall) expr;
      List<RexExpression> ops = fc.getFunctionOperands();
      List<RexExpression> rewritten = new ArrayList<>(ops.size());
      for (RexExpression op : ops) {
        rewritten.add(remapInputRefs(op, oldToNew));
      }
      return new RexExpression.FunctionCall(fc.getDataType(), fc.getFunctionName(), rewritten);
    } else {
      return expr;
    }
  }

  private FilterNode convertLogicalFilter(LogicalFilter node) {
    return new FilterNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), RexExpressionUtils.fromRexNode(node.getCondition()));
  }

  private TableScanNode convertPinotLogicalTableScan(PinotLogicalTableScan node) {
    String tableName = getTableNameFromTableScan(node);
    // Servers read the physical columns, which can differ from the field names; see [PinotTable]
    List<String> columns = PinotTable.getPhysicalColumnNames(node);
    return new TableScanNode(DEFAULT_STAGE_ID, toDataSchema(node.getRowType()), NodeHint.fromRelHints(node.getHints()),
        convertInputs(node.getInputs()), tableName, columns);
  }

  private JoinNode convertLogicalJoin(LogicalJoin join) {
    JoinInfo joinInfo = join.analyzeCondition();
    DataSchema dataSchema = toDataSchema(join.getRowType());
    List<PlanNode> inputs = convertInputs(join.getInputs());
    JoinRelType joinType = join.getJoinType();

    // Run some validations for join
    Preconditions.checkState(inputs.size() == 2, "Join should have exactly 2 inputs, got: %s", inputs.size());
    PlanNode left = inputs.get(0);
    PlanNode right = inputs.get(1);
    int numLeftColumns = left.getDataSchema().size();
    int numResultColumns = dataSchema.size();
    if (joinType.projectsRight()) {
      int numRightColumns = right.getDataSchema().size();
      Preconditions.checkState(numLeftColumns + numRightColumns == numResultColumns,
          "Invalid number of columns for join type: %s, left: %s, right: %s, result: %s", joinType, numLeftColumns,
          numRightColumns, numResultColumns);
    } else {
      Preconditions.checkState(numLeftColumns == numResultColumns,
          "Invalid number of columns for join type: %s, left: %s, result: %s", joinType, numLeftColumns,
          numResultColumns);
    }

    // Check if the join hint specifies the join strategy
    JoinNode.JoinStrategy joinStrategy;
    if (PinotHintOptions.JoinHintOptions.useLookupJoinStrategy(join)) {
      joinStrategy = JoinNode.JoinStrategy.LOOKUP;

      // Run some validations for lookup join
      Preconditions.checkArgument(!joinInfo.leftKeys.isEmpty(), "Lookup join requires join keys");
      // Right table should be a dimension table, and the right input should be an identifier only ProjectNode over
      // TableScanNode.
      RelNode rightInput = PinotRuleUtils.unboxRel(join.getRight());
      Preconditions.checkState(rightInput instanceof Project, "Right input for lookup join must be a Project, got: %s",
          rightInput.getClass().getSimpleName());
      Project project = (Project) rightInput;
      for (RexNode node : project.getProjects()) {
        Preconditions.checkState(node instanceof RexInputRef,
            "Right input for lookup join must be an identifier (RexInputRef) only Project, got: %s in project",
            node.getClass().getSimpleName());
      }
      RelNode projectInput = PinotRuleUtils.unboxRel(project.getInput());
      Preconditions.checkState(projectInput instanceof TableScan,
          "Right input for lookup join must be a Project over TableScan, got Project over: %s",
          projectInput.getClass().getSimpleName());
    } else {
      // TODO: Consider adding DYNAMIC_BROADCAST as a separate join strategy
      joinStrategy = JoinNode.JoinStrategy.HASH;
    }

    return new JoinNode(DEFAULT_STAGE_ID, dataSchema, NodeHint.fromRelHints(join.getHints()), inputs, joinType,
        joinInfo.leftKeys, joinInfo.rightKeys, RexExpressionUtils.fromRexNodes(joinInfo.nonEquiConditions),
        joinStrategy);
  }

  private JoinNode convertLogicalAsofJoin(LogicalAsofJoin join) {
    JoinInfo joinInfo = join.analyzeCondition();
    DataSchema dataSchema = toDataSchema(join.getRowType());
    List<PlanNode> inputs = convertInputs(join.getInputs());
    JoinRelType joinType = join.getJoinType();

    // Basic validations
    Preconditions.checkState(inputs.size() == 2, "Join should have exactly 2 inputs, got: %s", inputs.size());
    Preconditions.checkState(joinInfo.nonEquiConditions.isEmpty(),
        "Non-equi conditions are not supported for ASOF join, got: %s", joinInfo.nonEquiConditions);
    Preconditions.checkState(joinType == JoinRelType.ASOF || joinType == JoinRelType.LEFT_ASOF,
        "Join type should be ASOF or LEFT_ASOF, got: %s", joinType);

    PlanNode left = inputs.get(0);
    PlanNode right = inputs.get(1);
    int numLeftColumns = left.getDataSchema().size();
    int numResultColumns = dataSchema.size();
    int numRightColumns = right.getDataSchema().size();
    Preconditions.checkState(numLeftColumns + numRightColumns == numResultColumns,
        "Invalid number of columns for join type: %s, left: %s, right: %s, result: %s", joinType, numLeftColumns,
        numRightColumns, numResultColumns);

    RexExpression matchCondition = RexExpressionUtils.fromRexNode(join.getMatchCondition());
    Preconditions.checkState(matchCondition != null, "ASOF_JOIN must have a match condition");
    Preconditions.checkState(matchCondition instanceof RexExpression.FunctionCall,
        "ASOF JOIN only supports function call match condition, got: %s", matchCondition);

    List<RexExpression> matchKeys = ((RexExpression.FunctionCall) matchCondition).getFunctionOperands();
    // TODO: Add support for MATCH_CONDITION containing two columns of different types. In that case, there would be
    //       a CAST RexExpression.FunctionCall on top of the RexExpression.InputRef, and the physical ASOF join operator
    //       can't currently handle that.
    Preconditions.checkState(
        matchKeys.size() == 2 && matchKeys.get(0) instanceof RexExpression.InputRef
            && matchKeys.get(1) instanceof RexExpression.InputRef,
        "ASOF_JOIN only supports match conditions with a comparison between two columns of the same type");

    return new JoinNode(DEFAULT_STAGE_ID, dataSchema, NodeHint.fromRelHints(join.getHints()), inputs, joinType,
        joinInfo.leftKeys, joinInfo.rightKeys, RexExpressionUtils.fromRexNodes(joinInfo.nonEquiConditions),
        JoinNode.JoinStrategy.ASOF, RexExpressionUtils.fromRexNode(join.getMatchCondition()));
  }

  private List<PlanNode> convertInputs(List<RelNode> inputs) {
    // NOTE: Inputs can be modified in place. Do not create immutable List here.
    int numInputs = inputs.size();
    List<PlanNode> planNodes = new ArrayList<>(numInputs);
    for (RelNode input : inputs) {
      planNodes.add(toPlanNode(input));
    }
    return planNodes;
  }

  private static DataSchema toDataSchema(RelDataType rowType) {
    if (rowType instanceof RelRecordType) {
      RelRecordType recordType = (RelRecordType) rowType;
      String[] columnNames = recordType.getFieldNames().toArray(new String[]{});
      ColumnDataType[] columnDataTypes = new ColumnDataType[columnNames.length];
      for (int i = 0; i < columnNames.length; i++) {
        columnDataTypes[i] = convertToColumnDataType(recordType.getFieldList().get(i).getType());
      }
      return new DataSchema(columnNames, columnDataTypes);
    } else {
      throw new IllegalArgumentException("Unsupported RelDataType: " + rowType);
    }
  }

  public static ColumnDataType convertToColumnDataType(RelDataType relDataType) {
    if (relDataType instanceof OpenStructSqlType) {
      // The leaf returns an OPEN_STRUCT column as JSON text, as the single-stage engine does
      return ColumnDataType.JSON;
    }
    SqlTypeName sqlTypeName = relDataType.getSqlTypeName();
    if (sqlTypeName == SqlTypeName.NULL) {
      return ColumnDataType.UNKNOWN;
    }
    boolean isArray = (sqlTypeName == SqlTypeName.ARRAY);
    if (isArray) {
      assert relDataType.getComponentType() != null;
      relDataType = relDataType.getComponentType();
      sqlTypeName = relDataType.getSqlTypeName();
    }
    switch (sqlTypeName) {
      case BOOLEAN:
        return isArray ? ColumnDataType.BOOLEAN_ARRAY : ColumnDataType.BOOLEAN;
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      // Calcite 1.41+ (CALCITE-1466) parses unsigned integer types under BABEL conformance. Pinot has no unsigned
      // storage, so map each to the narrowest signed type that holds its full range: UTINYINT (0..2^8-1) and
      // USMALLINT (0..2^16-1) fit in INT; UINTEGER (0..2^32-1) needs LONG (a signed INT would wrap values above 2^31).
      case UTINYINT:
      case USMALLINT:
        return isArray ? ColumnDataType.INT_ARRAY : ColumnDataType.INT;
      case BIGINT:
      case UINTEGER:
        return isArray ? ColumnDataType.LONG_ARRAY : ColumnDataType.LONG;
      // UBIGINT (0..2^64-1) has no signed Pinot type wide enough to hold its full range; mapping it to LONG would
      // silently wrap values above Long.MAX_VALUE (a wrong result), so reject it at planning instead. CALCITE-1466.
      case UBIGINT:
        throw new IllegalArgumentException(
            "Unsigned BIGINT (BIGINT UNSIGNED) is not supported: Pinot has no type that can represent the full "
                + "unsigned 64-bit range. CAST to BIGINT or DECIMAL instead.");
      case DECIMAL:
        return resolveDecimal(relDataType, isArray);
      case FLOAT:
      case REAL:
        return isArray ? ColumnDataType.FLOAT_ARRAY : ColumnDataType.FLOAT;
      case DOUBLE:
        return isArray ? ColumnDataType.DOUBLE_ARRAY : ColumnDataType.DOUBLE;
      case DATE:
      case TIME:
      case TIMESTAMP:
        return isArray ? ColumnDataType.TIMESTAMP_ARRAY : ColumnDataType.TIMESTAMP;
      case CHAR:
      case VARCHAR:
        return isArray ? ColumnDataType.STRING_ARRAY : ColumnDataType.STRING;
      case BINARY:
      case VARBINARY:
        return isArray ? ColumnDataType.BYTES_ARRAY : ColumnDataType.BYTES;
      case UUID:
        return isArray ? ColumnDataType.UUID_ARRAY : ColumnDataType.UUID;
      case MAP:
        return ColumnDataType.MAP;
      case OTHER:
      case ANY:
        return ColumnDataType.OBJECT;
      default:
        if (relDataType.getComponentType() != null) {
          throw new IllegalArgumentException("Unsupported collection type: " + relDataType);
        }
        LOGGER.warn("Unexpected SQL type: {}, use OBJECT instead", sqlTypeName);
        return ColumnDataType.OBJECT;
    }
  }

  /// Calcite uses DEMICAL type to infer data type hoisting and infer arithmetic result types. down casting this back to
  /// the proper primitive type for Pinot.
  /// TODO: Revisit this method:
  ///  - Currently we are converting exact value to approximate value
  ///  - Integer can only cover all values with precision 9; Long can only cover all values with precision 18
  ///
  /// [org.apache.pinot.common.utils.request.RequestUtils#getLiteralExpression(
///     org.apache.calcite.sql.SqlLiteral)]
  ///
  /// `ArithmeticFunctionUtils#normalizeDecimalType` (pinot-common) uses the same precision limit for a fractional
  /// decimal to type the polymorphic arithmetic scalar functions. Keep the two in sync.
  /// @param relDataType the DECIMAL rel data type.
  /// @param isArray
  /// @return proper [ColumnDataType].
  /// @see [org.apache.calcite.rel.type.RelDataTypeFactoryImpl#decimalOf].
  private static ColumnDataType resolveDecimal(RelDataType relDataType, boolean isArray) {
    int precision = relDataType.getPrecision();
    int scale = relDataType.getScale();
    if (scale == 0) {
      if (precision <= 10) {
        return isArray ? ColumnDataType.INT_ARRAY : ColumnDataType.INT;
      } else if (precision <= 38) {
        return isArray ? ColumnDataType.LONG_ARRAY : ColumnDataType.LONG;
      } else {
        // TODO: Modify it to return ColumnDataType.BIG_DECIMAL_ARRAY after `1.6.0` release
        //       BIG_DECIMAL_ARRAY support is added in `1.6.0`
        return isArray ? ColumnDataType.DOUBLE_ARRAY : ColumnDataType.BIG_DECIMAL;
      }
    } else {
      // NOTE: Do not use FLOAT to represent DECIMAL to be consistent with single-stage engine behavior.
      //       See {@link RequestUtils#getLiteralExpression(SqlLiteral)}.
      if (precision <= 30) {
        return isArray ? ColumnDataType.DOUBLE_ARRAY : ColumnDataType.DOUBLE;
      } else {
        // TODO: Modify it to return ColumnDataType.BIG_DECIMAL_ARRAY after `1.6.0` release
        //       BIG_DECIMAL_ARRAY support is added in `1.6.0`
        return isArray ? ColumnDataType.DOUBLE_ARRAY : ColumnDataType.BIG_DECIMAL;
      }
    }
  }

  public static String getTableNameFromTableScan(TableScan tableScan) {
    return getTableNameFromRelTable(tableScan.getTable());
  }

  public static Set<String> getTableNamesFromRelRoot(RelNode relRoot) {
    List<RelOptTable> tables = RelOptUtil.findAllTables(relRoot);
    Set<String> tableNames = Sets.newHashSetWithExpectedSize(tables.size());
    for (RelOptTable table : tables) {
      tableNames.add(getTableNameFromRelTable(table));
    }
    return tableNames;
  }

  public static String getTableNameFromRelTable(RelOptTable table) {
    List<String> qualifiedName = table.getQualifiedName();
    return qualifiedName.size() == 1 ? qualifiedName.get(0)
        : DatabaseUtils.constructFullyQualifiedTableName(qualifiedName.get(0), qualifiedName.get(1));
  }
}
