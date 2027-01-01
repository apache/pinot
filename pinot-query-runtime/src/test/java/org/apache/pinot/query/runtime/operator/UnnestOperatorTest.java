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
package org.apache.pinot.query.runtime.operator;

import java.util.List;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.UnnestNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.mockito.Mock;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;


public class UnnestOperatorTest {
  private AutoCloseable _mocks;
  @Mock
  private MultiStageOperator _input;

  @BeforeMethod
  public void setUp() {
    _mocks = openMocks(this);
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void shouldExpandPrimitiveArrayElements() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "arr"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY
    });

    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{1, new int[]{10, 20}},
            new Object[]{2, new int[]{}},
            new Object[]{3, null},
            new Object[]{4, new int[]{30}}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "arr", "elem"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY, ColumnDataType.INT
    });
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    UnnestNode node =
        new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), arrayExpr, "elem", false, null);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows)
        .extracting(row -> row[0], row -> row[1], row -> row[2])
        .containsExactly(
            tuple(1, new int[]{10, 20}, 10),
            tuple(1, new int[]{10, 20}, 20),
            tuple(4, new int[]{30}, 30));
  }

  @Test
  public void shouldExpandListElements() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "tags"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.STRING_ARRAY
    });

    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{10, List.of("a", "b")},
            new Object[]{11, List.of()}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "tags", "tag"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.STRING_ARRAY, ColumnDataType.STRING
    });
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    UnnestNode node =
        new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), arrayExpr, "tag", false, null);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows)
        .extracting(row -> row[0], row -> row[2])
        .containsExactly(tuple(10, "a"), tuple(10, "b"));
  }

  @Test
  public void shouldExpandWithOrdinality() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "arr"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{1, new int[]{5, 6}}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "arr", "elem", "idx"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY, ColumnDataType.INT, ColumnDataType.INT
    });
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    UnnestNode node =
        new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), arrayExpr, "elem", true, "idx");
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows)
        .extracting(row -> row[0], row -> row[2], row -> row[3])
        .containsExactly(tuple(1, 5, 1), tuple(1, 6, 2));
  }

  @Test
  public void shouldRespectExplicitElementAndOrdinalPositions() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "tags"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.STRING_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{5, List.of("x", "y")}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "tags", "ord", "tag"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.STRING_ARRAY, ColumnDataType.INT, ColumnDataType.STRING
    });
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    UnnestNode node =
        new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), arrayExpr, "tag", true, "ord",
            3, 2);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows)
        .extracting(row -> row[2], row -> row[3])
        .containsExactly(tuple(1, "x"), tuple(2, "y"));
  }

  @Test
  public void shouldPrunePassthroughColumnsWhenSourceArrayDropped() {
    // Input keeps the source array, but the pruned output schema drops it: only "id" passes through.
    DataSchema inputSchema = new DataSchema(new String[]{"id", "arr"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{1, new int[]{10, 20}},
            new Object[]{2, new int[]{30}}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "elem"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT
    });
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    // Passthrough only input column 0 ("id") to output 0; element lands at output 1. prunedPassthrough = true.
    UnnestNode.TableFunctionContext context =
        new UnnestNode.TableFunctionContext(false, List.of(1), UnnestNode.UNSPECIFIED_INDEX, List.of(0), true);
    UnnestNode node = new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), List.of(arrayExpr), context);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    // source array is not carried
    assertThat(rows).containsExactly(new Object[]{1, 10}, new Object[]{1, 20}, new Object[]{2, 30});
  }

  @Test
  public void shouldPrunePassthroughToZeroColumns() {
    // SELECT only the unnested element: no passthrough columns retained.
    DataSchema inputSchema = new DataSchema(new String[]{"id", "arr"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema, new Object[]{1, new int[]{10, 20}}));

    DataSchema resultSchema = new DataSchema(new String[]{"elem"}, new ColumnDataType[]{ColumnDataType.INT});
    RexExpression arrayExpr = new RexExpression.InputRef(1);
    UnnestNode.TableFunctionContext context =
        new UnnestNode.TableFunctionContext(false, List.of(0), UnnestNode.UNSPECIFIED_INDEX, List.of(), true);
    UnnestNode node = new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), List.of(arrayExpr), context);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows).hasSize(2);
    assertThat(rows.get(0)).containsExactly(10);
    assertThat(rows.get(1)).startsWith(20);
  }

  @Test
  public void shouldPrunePassthroughWithOrdinality() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "arr"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema, new Object[]{1, new int[]{5, 6}}));

    // Pruned output [id, elem, ord]; source array dropped. element at 1, ordinality at 2.
    DataSchema resultSchema = new DataSchema(new String[]{"id", "elem", "ord"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT, ColumnDataType.INT
    });
    UnnestNode.TableFunctionContext context =
        new UnnestNode.TableFunctionContext(true, List.of(1), 2, List.of(0), true);
    UnnestNode node = new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(),
        List.of(new RexExpression.InputRef(1)), context);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows).hasSize(2);
    assertThat(rows.get(0)).containsExactly(1, 5, 1);
    assertThat(rows.get(1)[1]).isEqualTo(6);
    assertThat(rows.get(1)[2]).isEqualTo(2);
  }

  @Test
  public void shouldPrunePassthroughWithMultipleArrays() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "a1", "a2"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY, ColumnDataType.STRING_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema, new Object[]{10, new int[]{1, 2}, new String[]{"x", "y"}}));

    // Pruned output [id, v1, v2]; both source arrays dropped.
    DataSchema resultSchema = new DataSchema(new String[]{"id", "v1", "v2"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT, ColumnDataType.STRING
    });
    UnnestNode.TableFunctionContext context =
        new UnnestNode.TableFunctionContext(false, List.of(1, 2), UnnestNode.UNSPECIFIED_INDEX, List.of(0), true);
    UnnestNode node = new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(),
        List.of(new RexExpression.InputRef(1), new RexExpression.InputRef(2)), context);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows).hasSize(2);
    assertThat(rows.get(0)).containsExactly(10, 1, "x");
    assertThat(rows.get(1)[1]).isEqualTo(2);
    assertThat(rows.get(1)[2]).isEqualTo("y");
  }

  @Test
  public void shouldZipMultipleArraysIntoColumns() {
    DataSchema inputSchema = new DataSchema(new String[]{"id", "a1", "a2"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY, ColumnDataType.STRING_ARRAY
    });
    when(_input.nextBlock()).thenReturn(
        OperatorTestUtil.block(inputSchema,
            new Object[]{10, new int[]{1, 2}, new String[]{"x", "y"}},
            new Object[]{11, new int[]{3}, new String[]{"z"}}));

    DataSchema resultSchema = new DataSchema(new String[]{"id", "a1", "a2", "v1", "v2"}, new ColumnDataType[]{
        ColumnDataType.INT, ColumnDataType.INT_ARRAY, ColumnDataType.STRING_ARRAY, ColumnDataType.INT,
        ColumnDataType.STRING
    });
    RexExpression array1 = new RexExpression.InputRef(1);
    RexExpression array2 = new RexExpression.InputRef(2);
    UnnestNode node =
        new UnnestNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), List.of(array1, array2),
            List.of("v1", "v2"), false, null);
    UnnestOperator operator = new UnnestOperator(OperatorTestUtil.getTracingContext(), _input, inputSchema, node);

    List<Object[]> rows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(rows)
        .extracting(row -> row[0], row -> row[3], row -> row[4])
        .containsExactly(tuple(10, 1, "x"), tuple(10, 2, "y"), tuple(11, 3, "z"));
  }
}
