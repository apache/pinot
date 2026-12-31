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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.plan.Context;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.metadata.RelColumnOrigin;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.pinot.common.catalog.QueryNameRecordType;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.catalog.PinotTable;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;


/// Projects a 128-bit fingerprint for an opted-in distinct count on a string or binary column. Keeping the original
/// aggregate call preserves its result type, name and filter. This stateless rule runs after the smart HLL rewrite.
public class PinotXXH128DistinctCountRule extends RelOptRule {
  public static final PinotXXH128DistinctCountRule INSTANCE = new PinotXXH128DistinctCountRule();

  @SuppressWarnings("deprecation")
  private PinotXXH128DistinctCountRule() {
    super(operand(LogicalAggregate.class, any()), PinotRuleUtils.PINOT_REL_FACTORY, "XXH128DistinctCount");
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    Context context = call.getPlanner().getContext();
    QueryEnvironment.Config config = context != null ? context.unwrap(QueryEnvironment.Config.class) : null;
    return config != null && config.useXXH128ForDistinctCount();
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    Aggregate aggregate = call.rel(0);
    RelNode input = PinotRuleUtils.unboxRel(aggregate.getInput());
    RexBuilder builder = aggregate.getCluster().getRexBuilder();
    List<RexNode> projects = new ArrayList<>();
    if (input instanceof Project project) {
      projects.addAll(project.getProjects());
    } else {
      for (int i = 0; i < input.getRowType().getFieldCount(); i++) {
        projects.add(input instanceof Union union ? unionField(union, i) : builder.makeInputRef(input, i));
      }
    }
    Map<Integer, Integer> indexes = new HashMap<>();
    List<AggregateCall> calls = new ArrayList<>(aggregate.getAggCallList().size());
    for (AggregateCall aggCall : aggregate.getAggCallList()) {
      if (aggCall.getArgList().size() != 1 || !isDistinctCount(aggCall)) {
        calls.add(aggCall);
        continue;
      }
      int arg = aggCall.getArgList().get(0);
      SqlTypeName type = input.getRowType().getFieldList().get(arg).getType().getSqlTypeName();
      if ((!SqlTypeName.CHAR_TYPES.contains(type) && !SqlTypeName.BINARY_TYPES.contains(type))
          || !isEligibleColumn(input, arg, call.getMetadataQuery())) {
        calls.add(aggCall);
        continue;
      }
      int index = indexes.computeIfAbsent(arg, i -> {
        RexNode value = projects.get(i);
        if (SqlTypeName.CHAR_TYPES.contains(type)) {
          value = builder.makeCall(FunctionRegistry.FUNCTION_MAP.get("toutf8").toPinotSqlFunction(), value);
        }
        RexNode fingerprint =
            builder.makeCall(FunctionRegistry.FUNCTION_MAP.get("xxh3128").toPinotSqlFunction(), value);
        // A direct aggregate exchanges this entire project. Keep the original payload only if another use needs it.
        if (needsOriginal(aggregate, i)) {
          projects.add(fingerprint);
          return projects.size() - 1;
        }
        projects.set(i, fingerprint);
        return i;
      });
      calls.add(aggCall.withArgList(List.of(index)));
    }
    if (!indexes.isEmpty()) {
      RelNode projected = input instanceof Project project
          ? LogicalProject.create(project.getInput(), project.getHints(), projects, (List<String>) null, Set.of())
          : LogicalProject.create(aggregate.getInput(), List.of(), projects, (List<String>) null, Set.of());
      call.transformTo(aggregate.copy(aggregate.getTraitSet(), projected, aggregate.getGroupSet(),
          aggregate.getGroupSets(), calls));
    }
  }

  private static boolean needsOriginal(Aggregate aggregate, int index) {
    if (aggregate.getGroupSet().get(index)) {
      return true;
    }
    for (AggregateCall call : aggregate.getAggCallList()) {
      if (call.filterArg == index || call.getCollation().getKeys().contains(index)
          || (call.distinctKeys != null && call.distinctKeys.get(index))
          || (call.getArgList().contains(index) && (call.getArgList().size() != 1 || !isDistinctCount(call)))) {
        return true;
      }
    }
    return false;
  }

  // The split rules stop at the first project. Keep literals such as PERCENTILE's second argument visible there.
  private static RexNode unionField(Union union, int index) {
    RexNode literal = null;
    for (RelNode branch : union.getInputs()) {
      RelNode input = PinotRuleUtils.unboxRel(branch);
      RexNode value = input instanceof Project project ? project.getProjects().get(index)
          : input instanceof Union nested ? unionField(nested, index) : null;
      if (!(value instanceof RexLiteral) || (literal != null && !literal.equals(value))) {
        return union.getCluster().getRexBuilder().makeInputRef(union, index);
      }
      literal = value;
    }
    return literal;
  }

  private static boolean isDistinctCount(AggregateCall call) {
    if (call.isDistinct()) {
      return call.getAggregation().getKind() == SqlKind.COUNT;
    }
    return AggregationFunctionType.getNormalizedAggregationFunctionName(call.getAggregation().getName())
        .equals(AggregationFunctionType.DISTINCTCOUNT.name());
  }

  /// Calcite presents Pinot JSON as VARCHAR. Consult the source field and leave computed expressions (including an
  /// already projected fingerprint) alone. Multiple source fields are possible, for example under UNION ALL.
  private static boolean isEligibleColumn(RelNode input, int index, RelMetadataQuery metadata) {
    Set<RelColumnOrigin> origins = metadata.getColumnOrigins(input, index);
    if (origins == null || origins.isEmpty()) {
      return false;
    }
    for (RelColumnOrigin origin : origins) {
      RelOptTable source = origin.getOriginTable();
      PinotTable table = source.unwrap(PinotTable.class);
      if (origin.isDerived() || table == null) {
        return false;
      }
      RelDataType rowType = source.getRowType();
      String column = rowType.getFieldNames().get(origin.getOriginColumnOrdinal());
      if (rowType instanceof QueryNameRecordType queryNameRowType) {
        column = queryNameRowType.getPhysicalColumnName(column);
      }
      FieldSpec field = table.getFieldSpec(column);
      if (field == null || !field.isSingleValueField()
          || (field.getDataType() != DataType.STRING && field.getDataType() != DataType.BYTES)) {
        return false;
      }
    }
    return true;
  }
}
