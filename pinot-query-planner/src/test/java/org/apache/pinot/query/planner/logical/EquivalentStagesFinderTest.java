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

import java.util.List;
import java.util.Map;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.sql.SqlKind;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.query.planner.plannode.MailboxSendNode;
import org.apache.pinot.query.planner.plannode.WindowNode.WindowExclusion;
import org.testng.annotations.Test;

import static org.testng.Assert.*;


public class EquivalentStagesFinderTest extends StagesTestBase {

  private final DataSchema _dataSchema1 = new DataSchema(
      new String[]{"col1"},
      new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT}
  );
  private final DataSchema _dataSchema2 = new DataSchema(
      new String[]{"col2"},
      new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING}
  );

  @Test
  public void justScan() {
    MailboxSendNode root = when(tableScan("T1"));
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(root);
    assertEquals(result.toString(), "[[0]]");
  }

  @Test
  public void independentJoin() {
    when(
        join(
            exchange(1, tableScan("T1")),
            exchange(2, tableScan("T2"))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void sharedJoin() {
    when(
        join(
            exchange(1, tableScan("T1")),
            exchange(2, tableScan("T1"))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  @Test
  void sameDistributionKeepEquivalence() {
    when(
        join(
            exchange(1, tableScan("T1"))
                .withDistributionType(RelDistribution.Type.RANDOM_DISTRIBUTED),
            exchange(2, tableScan("T1"))
                .withDistributionType(RelDistribution.Type.RANDOM_DISTRIBUTED)
        )
    );
    GroupedStages groupedStages = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(groupedStages.toString(), "[[0], [1, 2]]");
  }

  @Test
  void differentDistributionBreakEquivalence() {
    when(
        join(
            exchange(1, tableScan("T1"))
                .withDistributionType(RelDistribution.Type.RANDOM_DISTRIBUTED),
            exchange(2, tableScan("T1"))
                .withDistributionType(RelDistribution.Type.BROADCAST_DISTRIBUTED)
        )
    );
    GroupedStages groupedStages = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(groupedStages.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void sameHintsDontBreakEquivalence() {
    when(
        join(
            exchange(
                1,
                tableScan("T1")
                    .withHints("hint1", Map.of("key1", "value1"))
            ),
            exchange(
                2,
                tableScan("T1")
                    .withHints("hint1", Map.of("key1", "value1"))
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  @Test
  public void differentHintsBreakEquivalence() {
    when(
        join(
            exchange(
                1,
                tableScan("T1")
                    .withHints("hint1", Map.of("key1", "value1"))
            ),
            exchange(
                2,
                tableScan("T1")
                    .withHints("hint1", Map.of("key1", "value2"))
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void differentHintsOneNullBreakEquivalence() {
    when(
        join(
            exchange(1, tableScan("T1")),
            exchange(
                2,
                tableScan("T1")
                    .withHints("hint1", Map.of("key1", "value2"))
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void sameWindowKeepEquivalence() {
    when(
        join(
            exchange(1, window(tableScan("T1"), lastValueRespectingNulls())),
            exchange(2, window(tableScan("T1"), lastValueRespectingNulls()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// Two windows that both ignore nulls are still equivalent: the check must compare the flag, not reject it.
  @Test
  public void sameIgnoreNullsKeepEquivalence() {
    when(
        join(
            exchange(1, window(tableScan("T1"), lastValueIgnoringNulls())),
            exchange(2, window(tableScan("T1"), lastValueIgnoringNulls()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// Same for a non-default frame exclusion.
  @Test
  public void sameWindowExclusionKeepEquivalence() {
    when(
        join(
            exchange(1, window(tableScan("T1"), lastValueRespectingNulls(), WindowExclusion.CURRENT_ROW)),
            exchange(2, window(tableScan("T1"), lastValueRespectingNulls(), WindowExclusion.CURRENT_ROW))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// A window that ignores nulls computes different values than one that respects them, so the two stages must not be
  /// treated as equivalent.
  @Test
  public void differentIgnoreNullsBreakEquivalence() {
    when(
        join(
            exchange(1, window(tableScan("T1"), lastValueIgnoringNulls())),
            exchange(2, window(tableScan("T1"), lastValueRespectingNulls()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  /// The frame exclusion changes which rows feed the window function, so it must break equivalence too.
  @Test
  public void differentWindowExclusionBreakEquivalence() {
    when(
        join(
            exchange(1, window(tableScan("T1"), lastValueRespectingNulls(), WindowExclusion.CURRENT_ROW)),
            exchange(2, window(tableScan("T1"), lastValueRespectingNulls(), WindowExclusion.NO_OTHERS))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  /// Two windows with the same RANGE offset frame are equivalent: the check must compare the offsets, not reject them.
  @Test
  public void sameWindowRangeOffsetKeepEquivalence() {
    when(
        join(
            exchange(1, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 5, 10)),
            exchange(2, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 5, 10))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// `RANGE BETWEEN 5 PRECEDING AND 10 FOLLOWING` and `RANGE BETWEEN 10 PRECEDING AND 5 FOLLOWING` have the same int
  /// bounds, which only give the direction of the offsets. The offsets themselves must break equivalence.
  @Test
  public void differentWindowRangeOffsetBreakEquivalence() {
    when(
        join(
            exchange(1, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 5, 10)),
            exchange(2, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 10, 5))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  /// Same when only one of the two offsets differs.
  @Test
  public void differentWindowRangeUpperOffsetBreakEquivalence() {
    when(
        join(
            exchange(1, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 5, 10)),
            exchange(2, rangeOffsetWindow(tableScan("T1"), lastValueRespectingNulls(), 5, 11))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  /// The group keys only hold the union of the grouping columns, so `ROLLUP(col1, col2)` and `CUBE(col1, col2)` agree
  /// on every other field (including the data schema) and are only told apart by the grouping sets themselves.
  @Test
  public void differentGroupingSetsBreakEquivalence() {
    when(
        join(
            exchange(1, aggregate(tableScan("T1"), List.of(List.of(0, 1), List.of(0), List.of()))),
            exchange(2, aggregate(tableScan("T1"), List.of(List.of(0, 1), List.of(0), List.of(1), List.of())))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void sameGroupingSetsKeepEquivalence() {
    List<List<Integer>> rollup = List.of(List.of(0, 1), List.of(0), List.of());
    when(
        join(
            exchange(1, aggregate(tableScan("T1"), rollup)),
            exchange(2, aggregate(tableScan("T1"), rollup))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// ASOF joins carry their comparison in the match condition rather than in the non-equi conditions, so two joins
  /// that only differ there must not be spooled together.
  @Test
  public void differentAsofMatchConditionBreakEquivalence() {
    when(
        join(
            exchange(1, asofJoin(tableScan("T1"), tableScan("T2"), greaterThan())),
            exchange(2, asofJoin(tableScan("T1"), tableScan("T2"), greaterThanOrEqual()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void sameAsofMatchConditionKeepEquivalence() {
    when(
        join(
            exchange(1, asofJoin(tableScan("T1"), tableScan("T2"), greaterThan())),
            exchange(2, asofJoin(tableScan("T1"), tableScan("T2"), greaterThan()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  private static RexExpression greaterThan() {
    return comparison(SqlKind.GREATER_THAN);
  }

  private static RexExpression greaterThanOrEqual() {
    return comparison(SqlKind.GREATER_THAN_OR_EQUAL);
  }

  private static RexExpression comparison(SqlKind kind) {
    return new RexExpression.FunctionCall(DataSchema.ColumnDataType.BOOLEAN, kind.name(),
        List.of(new RexExpression.InputRef(0), new RexExpression.InputRef(1)));
  }

  @Test
  public void sameUnnestKeepEquivalence() {
    when(
        join(
            exchange(1, unnest(tableScan("T1"), passthrough(List.of(0, 1), true))),
            exchange(2, unnest(tableScan("T1"), passthrough(List.of(0, 1), true)))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2]]");
  }

  /// The passthrough columns decide which input columns reach the output, so two unnests that only differ there do
  /// not compute the same rows.
  @Test
  public void differentPassthroughInputIndexesBreakEquivalence() {
    when(
        join(
            exchange(1, unnest(tableScan("T1"), passthrough(List.of(0, 1), true))),
            exchange(2, unnest(tableScan("T1"), passthrough(List.of(0), true)))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void differentPrunedPassthroughBreakEquivalence() {
    when(
        join(
            exchange(1, unnest(tableScan("T1"), passthrough(List.of(0, 1), true))),
            exchange(2, unnest(tableScan("T1"), passthrough(List.of(0, 1), false)))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void differentDataSchemaBreakEquivalence() {
    when(
        join(
            exchange(1, tableScan("T1").withDataSchema(_dataSchema1)),
            exchange(
                2,
                tableScan("T1")
                    .withDataSchema(_dataSchema2)
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void differentDataSchemaOneNullBreakEquivalence() {
    when(
        join(
            exchange(1, tableScan("T1")),
            exchange(
                2,
                tableScan("T1")
                    .withDataSchema(_dataSchema2)
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }

  @Test
  public void deepShared() {
    when(
        join(
            exchange(1,
                join(
                    exchange(3, tableScan("T1")),
                    exchange(4, tableScan("T1"))
                )
            ),
            exchange(2,
                join(
                    exchange(5, tableScan("T1")),
                    exchange(6, tableScan("T1"))
                )
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2], [3, 4, 5, 6]]");
  }

  @Test
  public void deepSharedDifferentTables() {
    when(
        join(
            exchange(1,
                join(
                    exchange(3, tableScan("T1")),
                    exchange(4, tableScan("T2"))
                )
            ),
            exchange(2,
                join(
                    exchange(5, tableScan("T1")),
                    exchange(6, tableScan("T2"))
                )
            )
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 2], [3, 5], [4, 6]]");
  }

  @Test
  void notUniqueReceiversInStage() {
    when(// stage 0
        exchange(1,
            join(
                exchange(2, tableScan("T1")),
                exchange(3, tableScan("T1"))
            )
        )
    );
    GroupedStages groupedStages = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(groupedStages.toString(), "[[0], [1], [2, 3]]");
  }

  /// `rand() < 0.1` as a filter condition. `rand()` without arguments is volatile.
  private static RexExpression randomSample() {
    RexExpression.FunctionCall rand =
        new RexExpression.FunctionCall(DataSchema.ColumnDataType.DOUBLE, "rand", List.of());
    return new RexExpression.FunctionCall(DataSchema.ColumnDataType.BOOLEAN, SqlKind.LESS_THAN.name(),
        List.of(rand, new RexExpression.Literal(DataSchema.ColumnDataType.DOUBLE, 0.1)));
  }

  /// Two equal stages that call a volatile function come from two subqueries that must draw their own values, so they
  /// are not equivalent. The stages above them are not equivalent either.
  @Test
  public void stagesThatCallVolatileFunctionsAreNotEquivalent() {
    when(
        join(
            exchange(1, aggregate(exchange(2, filter(tableScan("T1"), randomSample())), List.of())),
            exchange(3, aggregate(exchange(4, filter(tableScan("T1"), randomSample())), List.of()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2], [3], [4]]");
  }

  /// `rand(seed)` is deterministic, so the same equal stages are equivalent.
  @Test
  public void stagesThatCallSeededRandAreEquivalent() {
    RexExpression.FunctionCall seededRand = new RexExpression.FunctionCall(DataSchema.ColumnDataType.DOUBLE, "rand",
        List.of(new RexExpression.Literal(DataSchema.ColumnDataType.LONG, 42L)));
    RexExpression threshold = new RexExpression.Literal(DataSchema.ColumnDataType.DOUBLE, 0.1);
    RexExpression condition = new RexExpression.FunctionCall(DataSchema.ColumnDataType.BOOLEAN,
        SqlKind.LESS_THAN.name(), List.of(seededRand, threshold));
    when(
        join(
            exchange(1, aggregate(exchange(2, filter(tableScan("T1"), condition)), List.of())),
            exchange(3, aggregate(exchange(4, filter(tableScan("T1"), condition)), List.of()))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1, 3], [2, 4]]");
  }

  /// A volatile call nested inside another expression also makes the stage volatile.
  @Test
  public void nestedVolatileCallsAreFound() {
    RexExpression.FunctionCall rand =
        new RexExpression.FunctionCall(DataSchema.ColumnDataType.DOUBLE, "rand", List.of());
    RexExpression nested = new RexExpression.FunctionCall(DataSchema.ColumnDataType.BOOLEAN, SqlKind.AND.name(),
        List.of(new RexExpression.Literal(DataSchema.ColumnDataType.BOOLEAN, 1),
            new RexExpression.FunctionCall(DataSchema.ColumnDataType.BOOLEAN, SqlKind.GREATER_THAN.name(),
                List.of(new RexExpression.FunctionCall(DataSchema.ColumnDataType.DOUBLE, "plus",
                    List.of(rand, new RexExpression.Literal(DataSchema.ColumnDataType.DOUBLE, 1.0))),
                    new RexExpression.Literal(DataSchema.ColumnDataType.DOUBLE, 1.5)))));
    when(
        join(
            exchange(1, filter(tableScan("T1"), nested)),
            exchange(2, filter(tableScan("T1"), nested))
        )
    );
    GroupedStages result = EquivalentStagesFinder.findEquivalentStages(stage(0));
    assertEquals(result.toString(), "[[0], [1], [2]]");
  }
}
