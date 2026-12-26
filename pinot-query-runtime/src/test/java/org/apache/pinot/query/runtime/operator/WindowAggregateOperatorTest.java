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

import com.google.common.base.Throwables;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.sql.SqlKind;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.table.Key;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.query.routing.VirtualServerAddress;
import org.apache.pinot.query.runtime.blocks.ErrorMseBlock;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.mockito.Mock;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.common.utils.DataSchema.ColumnDataType.*;
import static org.apache.pinot.query.planner.plannode.WindowNode.WindowFrameType.RANGE;
import static org.apache.pinot.query.planner.plannode.WindowNode.WindowFrameType.ROWS;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class WindowAggregateOperatorTest {
  private AutoCloseable _mocks;
  @Mock
  private VirtualServerAddress _serverAddress;

  @BeforeMethod
  public void setUp() {
    _mocks = openMocks(this);
    when(_serverAddress.toString()).thenReturn(new VirtualServerAddress("mock", 80, 0).toString());
  }

  @AfterMethod
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void testShouldHandleUpstreamErrorBlocks() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .buildWithError(ErrorMseBlock.fromException(new Exception("foo!")));
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isError(), "Input errors should propagate immediately");
  }

  @Test
  public void testShouldHandleEndOfStreamBlockWithNoOtherInputs() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema).buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isSuccess(), "EOS blocks should propagate");
  }

  @Test
  public void testShouldWindowAggregateOverSingleInputBlock() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 1})
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 1, 1.0});
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
    StatMap<WindowAggregateOperator.StatKey> windowStats =
        OperatorTestUtil.getStatMap(WindowAggregateOperator.StatKey.class, operator.calculateStats());
    assertEquals(windowStats.getLong(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW), 1,
        "Max rows in window should equal number of input rows");
  }

  @Test
  public void testShouldWindowAggregateOverSingleInputBlockWithSameOrderByKeys() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 1})
         .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(0, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 1, 1.0});
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testShouldWindowAggregateOverSingleInputBlockWithoutPartitionByKeys() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 1})
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, List.of(), List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 1, 1.0});
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testShouldWindowAggregateOverSingleInputBlockWithLiteralInput() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 3})
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{
        INT, INT, DOUBLE
    });
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.Literal(ColumnDataType.INT, 42)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 3, 42.0});
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testPartitionByWindowAggregateWithHashCollision() {
    // Given:
    MultiStageOperator input = OperatorTestUtil.getOperator(OperatorTestUtil.OP_1);
    DataSchema inputSchema = new DataSchema(new String[]{"arg", "group"}, new ColumnDataType[]{INT, STRING});
    DataSchema resultSchema =
        new DataSchema(new String[]{"arg", "group", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<Integer> keys = List.of(1);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(0)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of("Aa", List.<Object[]>of(new Object[]{1, "Aa", 1.0}), "BB",
        List.<Object[]>of(new Object[]{2, "BB", 5.0}, new Object[]{3, "BB", 5.0})));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(expectedExceptions = RuntimeException.class, expectedExceptionsMessageRegExp = ".*Failed to instantiate "
      + "WindowFunction for function: AVERAGE.*")
  public void testShouldThrowOnUnknownAggFunction() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"unknown"}, new ColumnDataType[]{DOUBLE});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema).buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"unknown"}, new ColumnDataType[]{DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(ColumnDataType.INT, "AVERAGE", List.of()));

    // When:
    getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
        Integer.MIN_VALUE, Integer.MAX_VALUE, input);
  }

  @Test
  public void testShouldThrowOnNtileWithoutOperand() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"unknown"}, new ColumnDataType[]{DOUBLE});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema).buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"unknown"}, new ColumnDataType[]{DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.NTILE.name(), List.of()));

    // When:
    RuntimeException exception = expectThrows(RuntimeException.class,
        () -> getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input));
    Throwable rootCause = Throwables.getRootCause(exception);
    assertEquals(rootCause.getClass(), IllegalArgumentException.class);
    assertEquals(rootCause.getMessage(), "NTILE function must have exactly 1 operand");
  }

  @Test
  public void testRankDenseRankRankingFunctions() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    // Input should be in sorted order on the order by key as SortExchange will handle pre-sorting the data
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(3, "and")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .addRow(1, "foo")
        .finishBlock()
        .addRow(1, "foo")
        .addRow(2, "foo")
        .addRow(1, "numb")
        .addRow(2, "the")
        .addRow(3, "true")
        .buildWithEos();
    DataSchema resultSchema = new DataSchema(new String[]{"group", "arg", "rank", "dense_rank"},
        new ColumnDataType[]{INT, STRING, LONG, LONG});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.RANK.name(), List.of()),
            new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.DENSE_RANK.name(), List.of()));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys,
        Map.of(1, List.<Object[]>of(new Object[]{1, "foo", 1L, 1L}, new Object[]{1, "foo", 1L, 1L}, new Object[]{
          1, "numb", 3L, 2L
            }), 2, List.<Object[]>of(new Object[]{2, "bar", 1L, 1L}, new Object[]{2, "foo", 2L, 2L}, new Object[]{
                2, "foo", 2L, 2L
            }, new Object[]{2, "the", 4L, 3L}), 3,
            List.<Object[]>of(new Object[]{3, "and", 1L, 1L}, new Object[]{3, "true", 2L, 2L})));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testRowNumberRankingFunction() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    // Input should be in sorted order on the order by key as SortExchange will handle pre-sorting the data
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(3, "and")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .finishBlock()
        .addRow(1, "foo")
        .addRow(2, "foo")
        .addRow(2, "the")
        .addRow(3, "true")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "row_number"}, new ColumnDataType[]{INT, STRING, LONG});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls =
        List.of(new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.ROW_NUMBER.name(), List.of()));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, ROWS,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(1, List.<Object[]>of(new Object[]{1, "foo", 1L}), 2,
        List.<Object[]>of(new Object[]{2, "bar", 1L}, new Object[]{2, "foo", 2L}, new Object[]{2, "foo", 3L},
            new Object[]{2, "the", 4L}), 3,
        List.<Object[]>of(new Object[]{3, "and", 1L}, new Object[]{3, "true", 2L})));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testNonEmptyOrderByKeysNotMatchingPartitionByKeys() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    // Input should be in sorted order on the order by key as SortExchange will handle pre-sorting the data
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(3, "and")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .finishBlock()
        .addRow(1, "foo")
        .addRow(2, "foo")
        .addRow(3, "true")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(0)));
    // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (default window frame for ORDER BY)
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(1, List.<Object[]>of(new Object[]{1, "foo", 1.0}), 2,
        List.<Object[]>of(new Object[]{2, "bar", 2.0}, new Object[]{2, "foo", 6.0}, new Object[]{2, "foo", 6.0}), 3,
        List.<Object[]>of(new Object[]{3, "and", 3.0}, new Object[]{3, "true", 6.0})));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testNonEmptyOrderByKeysMatchingPartitionByKeys() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(2, "foo")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<Integer> keys = List.of(1);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(0)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, "foo", 2.0});
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testNonEmptyOrderByKeysMatchingPartitionByKeysWithDifferentDirection() {
    // Given:
    // Set ORDER BY key same as PARTITION BY key with custom direction and null direction. Should still be treated
    // like a PARTITION BY only query (since the final aggregation value won't change).
    // TODO: Test null direction handling once support for it is available
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(2, "foo")
        .finishBlock()
        .addRow(2, "bar")
        .finishBlock()
        .addRow(3, "foo")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<Integer> keys = List.of(1);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.DESCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(0)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of("bar", List.<Object[]>of(new Object[]{2, "bar", 2.0}), "foo",
        List.<Object[]>of(new Object[]{2, "foo", 5.0}, new Object[]{3, "foo", 5.0})));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testShouldReturnErrorBlockOnUnexpectedInputType() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    // TODO: it is necessary to produce two values here, the operator only throws on second
    // (see the comment in WindowAggregate operator)
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(2, "metallica")
        .addRow(2, "pink floyd")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    List<Integer> keys = List.of(0);
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isError(), "expected ERROR block from invalid computation");
    assertTrue(((ErrorMseBlock) block).getErrorMessages()
            .get(QueryErrorCode.UNKNOWN)
            .contains("String cannot be cast to class"),
        "expected it to fail with class cast exception");
  }

  @Test
  public void testShouldPropagateWindowLimitError() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 1})
        .addBlock(new Object[]{3, 4})
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, INT, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.WINDOW_HINT_OPTIONS,
        Map.of(PinotHintOptions.WindowHintOptions.WINDOW_OVERFLOW_MODE, "THROW",
            PinotHintOptions.WindowHintOptions.MAX_ROWS_IN_WINDOW, "1")));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, nodeHint, input);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isError(), "expected ERROR block from window overflow");
    assertTrue(((ErrorMseBlock) block).getErrorMessages().get(QueryErrorCode.SERVER_RESOURCE_LIMIT_EXCEEDED)
        .contains("reach number of rows limit"));
    StatMap<WindowAggregateOperator.StatKey> windowStats =
        OperatorTestUtil.getStatMap(WindowAggregateOperator.StatKey.class, operator.calculateStats());
    assertEquals(windowStats.getLong(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW), 2,
        "Max rows in window should be recorded even on THROW");
  }

  @Test
  public void testShouldHandleWindowWithPartialResultsWhenHitDataRowsLimit() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .spied()
        .addBlock(new Object[]{2, 1})
        .addBlock(new Object[]{3, 4})
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, INT, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.WINDOW_HINT_OPTIONS,
        Map.of(PinotHintOptions.WindowHintOptions.WINDOW_OVERFLOW_MODE, "BREAK",
            PinotHintOptions.WindowHintOptions.MAX_ROWS_IN_WINDOW, "1")));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, nodeHint, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verify(input).earlyTerminate();
    assertEquals(resultRows.size(), 1);
    assertEquals(resultRows.get(0), new Object[]{2, 1, 1.0});
    MseBlock block2 = operator.nextBlock();
    assertTrue(block2.isSuccess());
    StatMap<WindowAggregateOperator.StatKey> windowStats =
        OperatorTestUtil.getStatMap(WindowAggregateOperator.StatKey.class, operator.calculateStats());
    assertTrue(windowStats.getBoolean(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW_REACHED),
        "Max rows in window should be reached");
    assertEquals(windowStats.getLong(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW), 1,
        "Max rows in window value should match the number of cached rows");
  }

  @Test
  public void testLeadLagWindowFunction() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(3, "and")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .addRow(1, "foo")
        .finishBlock()
        .addRow(1, "foo")
        .addRow(2, "foo")
        .addRow(1, "numb")
        .addRow(2, "the")
        .addRow(3, "true")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "lead", "lag"}, new ColumnDataType[]{INT, STRING, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 1))),
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 1))));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, "foo", 1, null},
            new Object[]{1, "foo", 1, 1},
            new Object[]{1, "numb", null, 1}),
        2, List.of(
            new Object[]{2, "bar", 2, null},
            new Object[]{2, "foo", 2, 2},
            new Object[]{2, "foo", 2, 2},
            new Object[]{2, "the", null, 2}),
        3, List.of(
            new Object[]{3, "and", 3, null},
            new Object[]{3, "true", null, 3})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadLagWindowFunction2() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(3, "and")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .addRow(1, "foo")
        .finishBlock()
        .addRow(1, "foo")
        .addRow(2, "foo")
        .addRow(1, "numb")
        .addRow(2, "the")
        .addRow(3, "true")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "lead", "lag"}, new ColumnDataType[]{INT, STRING, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 2),
                new RexExpression.Literal(ColumnDataType.INT, 100))),
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 1),
                new RexExpression.Literal(ColumnDataType.INT, 200))));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, "foo", 1, 200},
            new Object[]{1, "foo", 100, 1},
            new Object[]{1, "numb", 100, 1}),
        2, List.of(
            new Object[]{2, "bar", 2, 200},
            new Object[]{2, "foo", 2, 2},
            new Object[]{2, "foo", 100, 2},
            new Object[]{2, "the", 100, 2}),
        3, List.of(
            new Object[]{3, "and", 100, 200},
            new Object[]{3, "true", 100, 3})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadLagWindowFunctionWithOffsetGreaterThanNumberOfRows() {
    // Given: Test with offset much larger than partition size to verify overflow handling
    // Input should be in sorted order on the order by key as SortExchange will handle pre-sorting the data
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, "alpha")
        .addRow(1, "beta")
        .addRow(1, "gamma")
        .addRow(2, "bar")
        .addRow(2, "foo")
        .addRow(3, "single")
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(
            new String[]{"group", "arg", "lead_no_default", "lag_no_default", "lead_with_default", "lag_with_default"},
            new ColumnDataType[]{INT, STRING, INT, INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        // LEAD with offset 1000, no default value - should return null
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 1000))),
        // LAG with offset 1000, no default value - should return null
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, 1000))),
        // LEAD with offset Integer.MAX_VALUE and default value 9999
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, Integer.MAX_VALUE),
                new RexExpression.Literal(ColumnDataType.INT, 9999))),
        // LAG with offset Integer.MAX_VALUE and default value 8888
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(0), new RexExpression.Literal(ColumnDataType.INT, Integer.MAX_VALUE),
                new RexExpression.Literal(ColumnDataType.INT, 8888))));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then: All rows should return null or default value since offset exceeds partition size
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, "alpha", null, null, 9999, 8888},
            new Object[]{1, "beta", null, null, 9999, 8888},
            new Object[]{1, "gamma", null, null, 9999, 8888}),
        2, List.of(
            new Object[]{2, "bar", null, null, 9999, 8888},
            new Object[]{2, "foo", null, null, 9999, 8888}),
        3, List.<Object[]>of(
            new Object[]{3, "single", null, null, 9999, 8888})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsWithDefaultOffset() {
    // Given: LEAD(value) IGNORE NULLS - should find next non-null value
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, null)
        .addRow(1, null)
        .addRow(1, 10)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(2, 10)
        .addRow(2, null)
        .addRow(2, 20)
        .addRow(3, null)
        .addRow(3, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, null, 10},
            new Object[]{1, null, 10},
            new Object[]{1, 10, 20},
            new Object[]{1, 20, null},
            new Object[]{1, null, null}),
        2, List.of(
            new Object[]{2, 10, 20},
            new Object[]{2, null, 20},
            new Object[]{2, 20, null}),
        3, List.of(
            new Object[]{3, null, null},
            new Object[]{3, null, null})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsWithOffset() {
    // Given: LEAD(value, 2) IGNORE NULLS - should find 2nd non-null value ahead
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(1, 30)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 2)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, 30},
            new Object[]{1, null, 30},
            new Object[]{1, 20, null},
            new Object[]{1, null, null},
            new Object[]{1, 30, null},
            new Object[]{1, null, null})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsWithOffsetAndDefault() {
    // Given: LEAD(value, 2, 99) IGNORE NULLS - 2nd non-null value ahead, or 99 if not enough non-nulls
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(1, 30)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 2),
                new RexExpression.Literal(ColumnDataType.INT, 99)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, 30},
            new Object[]{1, null, 30},
            new Object[]{1, 20, 99},
            new Object[]{1, null, 99},
            new Object[]{1, 30, 99},
            new Object[]{1, null, 99})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLagIgnoreNullsWithDefaultOffset() {
    // Given: LAG(value) IGNORE NULLS - should find previous non-null value
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, null)
        .addRow(1, null)
        .addRow(1, 10)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(2, 10)
        .addRow(2, null)
        .addRow(2, 20)
        .addRow(3, null)
        .addRow(3, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lag"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(1)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, null, null},
            new Object[]{1, null, null},
            new Object[]{1, 10, null},
            new Object[]{1, 20, 10},
            new Object[]{1, null, 20}),
        2, List.of(
            new Object[]{2, 10, null},
            new Object[]{2, null, 10},
            new Object[]{2, 20, 10}),
        3, List.of(
            new Object[]{3, null, null},
            new Object[]{3, null, null})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLagIgnoreNullsWithOffset() {
    // Given: LAG(value, 2) IGNORE NULLS - should find 2nd non-null value behind
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(1, 30)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lag"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 2)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, null},
            new Object[]{1, null, null},
            new Object[]{1, 20, null},
            new Object[]{1, null, 10},
            new Object[]{1, 30, 10},
            new Object[]{1, null, 20})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLagIgnoreNullsWithOffsetAndDefault() {
    // Given: LAG(value, 2, 99) IGNORE NULLS - 2nd non-null value behind, or 99 if not enough non-nulls
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .addRow(1, null)
        .addRow(1, 30)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lag"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 2),
                new RexExpression.Literal(ColumnDataType.INT, 99)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, 99},
            new Object[]{1, null, 99},
            new Object[]{1, 20, 99},
            new Object[]{1, null, 10},
            new Object[]{1, 30, 10},
            new Object[]{1, null, 20})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsAllNulls() {
    // Given: LEAD(value) IGNORE NULLS where all values are null
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, null)
        .addRow(1, null)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, null, null},
            new Object[]{1, null, null},
            new Object[]{1, null, null})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsStringValueWithDefault() {
    // Given: LEAD(value, 2, '99') IGNORE NULLS over a STRING value column. The value argument is column 1 while the
    // partition/group column (column 0) is INT, so this also verifies the default value is coerced to the argument's
    // type (STRING) rather than to the first input column's type (INT).
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, "a")
        .addRow(1, null)
        .addRow(1, "b")
        .addRow(1, null)
        .addRow(1, "c")
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, STRING, STRING});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.STRING, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 2),
                new RexExpression.Literal(ColumnDataType.STRING, "99")), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then: the default is emitted as the STRING "99" (not coerced to an INT), matching the value column type.
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, "a", "c"},
            new Object[]{1, null, "c"},
            new Object[]{1, "b", "99"},
            new Object[]{1, null, "99"},
            new Object[]{1, "c", "99"},
            new Object[]{1, null, "99"})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLagIgnoreNullsDoubleValue() {
    // Given: LAG(value) IGNORE NULLS over a DOUBLE value column - previous non-null value.
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, DOUBLE});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, null)
        .addRow(1, null)
        .addRow(1, 10.5)
        .addRow(1, 20.5)
        .addRow(1, null)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lag"}, new ColumnDataType[]{INT, DOUBLE, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.DOUBLE, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(1)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, null, null},
            new Object[]{1, null, null},
            new Object[]{1, 10.5, null},
            new Object[]{1, 20.5, 10.5},
            new Object[]{1, null, 20.5})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLagIgnoreNullsZeroOffset() {
    // Given: LAG(value, 0) IGNORE NULLS. Offset 0 has no null-skipping semantics (there is no preceding row to skip
    // to), so it must return the current row's value - including nulls - exactly like RESPECT NULLS, rather than
    // treating every row as having "not enough" non-null predecessors and emitting the (absent) default.
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lag"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAG.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 0)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then: each row's LAG is its own value (the current row).
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, 10},
            new Object[]{1, null, null},
            new Object[]{1, 20, 20})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLeadIgnoreNullsZeroOffset() {
    // Given: LEAD(value, 0) IGNORE NULLS. As with LAG, offset 0 has no null-skipping semantics, so it must return the
    // current row's value (including nulls), matching RESPECT NULLS, rather than emitting the (absent) default.
    DataSchema inputSchema = new DataSchema(new String[]{"group", "value"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addRow(1, 10)
        .addRow(1, null)
        .addRow(1, 20)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "value", "lead"}, new ColumnDataType[]{INT, INT, INT});
    List<Integer> keys = List.of(0);
    List<RelFieldCollation> collations =
        List.of(new RelFieldCollation(1, RelFieldCollation.Direction.ASCENDING, RelFieldCollation.NullDirection.LAST));
    List<RexExpression.FunctionCall> aggCalls = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LEAD.name(),
            List.of(new RexExpression.InputRef(1), new RexExpression.Literal(ColumnDataType.INT, 0)), false, true));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, collations, aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, 0, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then: each row's LEAD is its own value (the current row).
    verifyResultRows(resultRows, keys, Map.of(
        1, List.of(
            new Object[]{1, 10, 10},
            new Object[]{1, null, null},
            new Object[]{1, 20, 20})
    ));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testSumWithUnboundedPrecedingLowerAndUnboundedFollowingUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, frameType, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then (result should be the same for both window frame types):
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 59.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 59.0},
            new Object[]{"A", 15, 2008, 59.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testSumWithUnboundedPrecedingLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, frameType, Integer.MIN_VALUE, 0,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14.0},
            new Object[]{"A", 10, 2002, 24.0},
            new Object[]{"A", 20, 2008, frameType == ROWS ? 44.0 : 59.0},
            new Object[]{"A", 15, 2008, 59.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithUnboundedPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, Integer.MIN_VALUE, 2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 44.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 59.0},
            new Object[]{"A", 15, 2008, 59.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithUnboundedPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, Integer.MIN_VALUE, -2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 14.0},
            new Object[]{"A", 15, 2008, 24.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testSumWithCurrentRowLowerAndUnboundedFollowingUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, frameType, 0, Integer.MAX_VALUE,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 59.0},
            new Object[]{"A", 10, 2002, 45.0},
            new Object[]{"A", 20, 2008, 35.0},
            new Object[]{"A", 15, 2008, frameType == ROWS ? 15.0 : 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 20.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testSumWithCurrentRowLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, frameType, 0, 0,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14.0},
            new Object[]{"A", 10, 2002, 10.0},
            new Object[]{"A", 20, 2008, frameType == ROWS ? 20.0 : 35.0},
            new Object[]{"A", 15, 2008, frameType == ROWS ? 15.0 : 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10.0},
            new Object[]{"B", 20, 2005, 20.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithCurrentRowLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, 0, 2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 44.0},
            new Object[]{"A", 10, 2002, 45.0},
            new Object[]{"A", 20, 2008, 35.0},
            new Object[]{"A", 15, 2008, 15.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 20.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetPrecedingLowerAndUnboundedFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, -1, Integer.MAX_VALUE,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 59.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 45.0},
            new Object[]{"A", 15, 2008, 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetFollowingLowerAndUnboundedFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, 1, Integer.MAX_VALUE,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 45.0},
            new Object[]{"A", 10, 2002, 35.0},
            new Object[]{"A", 20, 2008, 15.0},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20.0},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetPrecedingLowerAndCurrentRowUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, -2, 0,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14.0},
            new Object[]{"A", 10, 2002, 24.0},
            new Object[]{"A", 20, 2008, 44.0},
            new Object[]{"A", 15, 2008, 45.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, -1, 2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 44.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 45.0},
            new Object[]{"A", 15, 2008, 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithVeryLargeOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        // Verify if overflows are handled correctly
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, -1, 2147483646,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 59.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 45.0},
            new Object[]{"A", 15, 2008, 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithVeryLargeOffsetFollowingLower() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        // Verify if overflows are handled correctly
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, 2147483646, 2147483647,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, null},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, -3, -2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 14.0},
            new Object[]{"A", 15, 2008, 24.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithOffsetFollowingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, ROWS, 1, 2,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 30.0},
            new Object[]{"A", 10, 2002, 35.0},
            new Object[]{"A", 20, 2008, 15.0},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20.0},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithSamePartitionAndCollationKey() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 0, RANGE, Integer.MIN_VALUE, 0,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 59.0},
            new Object[]{"A", 10, 2002, 59.0},
            new Object[]{"A", 20, 2008, 59.0},
            new Object[]{"A", 15, 2008, 59.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 30.0},
            new Object[]{"B", 20, 2005, 30.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testMinWithRowsWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -1, 1,
        getMin(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 10, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 10, 2008, 10},
            new Object[]{"A", 15, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testMinWithRangeWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, RANGE, 0, Integer.MAX_VALUE,
        getMin(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 12, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 12},
            new Object[]{"A", 12, 2008, 12},
            new Object[]{"A", 15, 2008, 12}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testMaxWithRowsWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 0, 2,
        getMax(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 20, 2000},
            new Object[]{"A", 15, 2002},
            new Object[]{"A", 15, 2008},
            new Object[]{"A", 10, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 20, 2000, 20},
            new Object[]{"A", 15, 2002, 15},
            new Object[]{"A", 15, 2008, 15},
            new Object[]{"A", 10, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testMaxWithRangeWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, RANGE, 0, 0,
        getMax(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", 15, 2008, 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2000, 20},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testBoolAndWithRowsWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, BOOLEAN, INT}, BOOLEAN, List.of(0), 2, ROWS, -2, -1,
        getBoolAnd(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 0, 2000},
            new Object[]{"A", 1, 2002},
            new Object[]{"A", 1, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"A", null, 2010},
            new Object[]{"B", 1, 2000},
            new Object[]{"B", 0, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 0, 2000, null},
            new Object[]{"A", 1, 2002, 0},
            new Object[]{"A", 1, 2008, 0},
            new Object[]{"A", null, 2008, 1},
            new Object[]{"A", null, 2010, null}
        ),
        "B", List.of(
            new Object[]{"B", 1, 2000, null},
            new Object[]{"B", 0, 2005, 1}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testBoolAndWithRangeWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, BOOLEAN, INT}, BOOLEAN, List.of(0), 2, RANGE, Integer.MIN_VALUE, 0,
        getBoolAnd(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 0, 2000},
            new Object[]{"A", 1, 2002},
            new Object[]{"A", 1, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"A", null, 2010},
            new Object[]{"B", 1, 2000},
            new Object[]{"B", 0, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 0, 2000, 0},
            new Object[]{"A", 1, 2002, 0},
            new Object[]{"A", 1, 2008, 0},
            new Object[]{"A", null, 2008, 0},
            new Object[]{"A", null, 2010, 0}
        ),
        "B", List.of(
            new Object[]{"B", 1, 2000, 1},
            new Object[]{"B", 0, 2005, 0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testBoolOrWithRowsWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, BOOLEAN, INT}, BOOLEAN, List.of(0), 2, ROWS, 1, 2,
        getBoolOr(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 0, 2000},
            new Object[]{"A", 1, 2002},
            new Object[]{"A", 1, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"A", null, 2010},
            new Object[]{"B", 1, 2000},
            new Object[]{"B", 0, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 0, 2000, 1},
            new Object[]{"A", 1, 2002, 1},
            new Object[]{"A", 1, 2008, null},
            new Object[]{"A", null, 2008, null},
            new Object[]{"A", null, 2010, null}
        ),
        "B", List.of(
            new Object[]{"B", 1, 2000, 0},
            new Object[]{"B", 0, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testBoolOrWithRangeWindow() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, BOOLEAN, INT}, BOOLEAN, List.of(0), 2, RANGE, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getBoolOr(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 0, 2000},
            new Object[]{"A", 1, 2002},
            new Object[]{"A", 1, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"A", null, 2010},
            new Object[]{"B", 1, 2000},
            new Object[]{"B", 0, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 0, 2000, 1},
            new Object[]{"A", 1, 2002, 1},
            new Object[]{"A", 1, 2008, 1},
            new Object[]{"A", null, 2008, 1},
            new Object[]{"A", null, 2010, 1}
        ),
        "B", List.of(
            new Object[]{"B", 1, 2000, 1},
            new Object[]{"B", 0, 2005, 1}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueWithUnboundedPrecedingLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, 0,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 14}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueWithUnboundedPrecedingLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 14}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithUnboundedPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, -2,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 14}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithUnboundedPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, 2,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 14}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueWithCurrentRowLowerAndUnboundedFollowingUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, Integer.MAX_VALUE,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", null, 2008, null},
            new Object[]{"A", 15, 2008, frameType == ROWS ? 15 : null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueWithCurrentRowLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, 0,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", 15, 2008, frameType == ROWS ? 15 : 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithCurrentRowLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 0, 2,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithOffsetPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -1, 2,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", 15, 2008, 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithOffsetPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -2, -1,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithOffsetFollowingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 2, 3,
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 20},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, null},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueWithUnboundedPrecedingLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, 0,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, frameType == ROWS ? 20 : 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueWithUnboundedPrecedingLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 15},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithUnboundedPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, -2,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 14},
            new Object[]{"A", 15, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithUnboundedPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, 2,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 20},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueWithCurrentRowLowerAndUnboundedFollowingUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, Integer.MAX_VALUE,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 15},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueWithCurrentRowLowerAndCurrentRowUpper(WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, 0,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, frameType == ROWS ? 20 : null},
            new Object[]{"A", null, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithCurrentRowLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 0, 2,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 20},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithOffsetPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -1, 2,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 20},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, 20}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithOffsetPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -2, -1,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", 15, 2008, 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithOffsetFollowingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 1, 3,
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 15},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 20, 2008, 15},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 20},
            new Object[]{"B", 20, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueIgnoreNullsWithUnboundedPrecedingLowerAndCurrentRowUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, 0,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, frameType == ROWS ? null : 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueIgnoreNullsWithUnboundedPrecedingLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, 10},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", 20, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithUnboundedPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, -1,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithUnboundedPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, 1,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueIgnoreNullsWithCurrentRowLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, Integer.MAX_VALUE,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, 10},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", null, 2008, frameType == ROWS ? null : 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testFirstValueIgnoreNullsWithCurrentRowLowerAndCurrentRowUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, 0,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, frameType == ROWS ? null : 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", null, 2008, frameType == ROWS ? null : 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithCurrentRowLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 0, 1,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 20},
            new Object[]{"A", null, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithOffsetPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -1, 1,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 20}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithOffsetPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -2, -1,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, null},
            new Object[]{"A", null, 2002, null},
            new Object[]{"A", 10, 2002, null},
            new Object[]{"A", 20, 2008, 10},
            new Object[]{"A", null, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithOffsetFollowingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 1, 3,
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", null, 2000},
            new Object[]{"A", null, 2002},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", null, 2000, 10},
            new Object[]{"A", null, 2002, 10},
            new Object[]{"A", 10, 2002, 20},
            new Object[]{"A", 20, 2008, null},
            new Object[]{"A", null, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2005, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueIgnoreNullsWithUnboundedPrecedingLowerAndCurrentRowUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, 0,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", null, 2008, frameType == ROWS ? 10 : 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueIgnoreNullsWithUnboundedPrecedingLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, Integer.MIN_VALUE, Integer.MAX_VALUE,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 15, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 15},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 15, 2008, 15},
            new Object[]{"A", null, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithUnboundedPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, -1,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", null, 2008, 10},
            new Object[]{"A", 15, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithUnboundedPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, Integer.MIN_VALUE, 2,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", null, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueIgnoreNullsWithCurrentRowLowerAndUnboundedFollowingUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, Integer.MAX_VALUE,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 15, 2008},
            new Object[]{"A", null, 2008},
            new Object[]{"A", null, 2010},
            new Object[]{"B", null, 2000},
            new Object[]{"B", 10, 2005}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 15},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", 15, 2008, 15},
            new Object[]{"A", null, 2008, frameType == ROWS ? null : 15},
            new Object[]{"A", null, 2010, null}
        ),
        "B", List.of(
            new Object[]{"B", null, 2000, 10},
            new Object[]{"B", 10, 2005, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test(dataProvider = "windowFrameTypes")
  public void testLastValueIgnoreNullsWithCurrentRowLowerAndCurrentRowUpper(
      WindowNode.WindowFrameType frameType) {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, frameType, 0, 0,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2000},
            new Object[]{"B", null, 2008}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 14},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", null, 2008, frameType == ROWS ? null : 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2000, frameType == ROWS ? null : 10},
            new Object[]{"B", null, 2008, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithCurrentRowLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 0, 1,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2008}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", null, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2008, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithOffsetPrecedingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -1, 1,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2008}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 10},
            new Object[]{"A", null, 2008, 15},
            new Object[]{"A", 15, 2008, 15}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10},
            new Object[]{"B", null, 2008, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithOffsetPrecedingLowerAndOffsetPrecedingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, -2, -1,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2008}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, null},
            new Object[]{"A", 10, 2002, 14},
            new Object[]{"A", null, 2008, 10},
            new Object[]{"A", 15, 2008, 10}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2008, 10}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithOffsetFollowingLowerAndOffsetFollowingUpper() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, ROWS, 1, 2,
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", null, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", null, 2008}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 10},
            new Object[]{"A", 10, 2002, 15},
            new Object[]{"A", null, 2008, 15},
            new Object[]{"A", 15, 2008, null}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, null},
            new Object[]{"B", null, 2008, null}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testNtile() {
    // Given:
    WindowAggregateOperator operator = prepareDataForWindowFunction(new String[]{"name", "value"},
        new ColumnDataType[]{STRING, INT}, INT, List.of(0), 1, ROWS, 0, 0,
        new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.NTILE.name(),
            List.of(new RexExpression.Literal(INT, 3)), false, false),
        new Object[][]{
            new Object[]{"A", 1},
            new Object[]{"A", 2},
            new Object[]{"A", 3},
            new Object[]{"A", 4},
            new Object[]{"A", 5},
            new Object[]{"A", 6},
            new Object[]{"A", 7},
            new Object[]{"A", 8},
            new Object[]{"A", 9},
            new Object[]{"A", 10},
            new Object[]{"A", 11},
            new Object[]{"B", 1},
            new Object[]{"B", 2},
            new Object[]{"B", 3},
            new Object[]{"B", 4},
            new Object[]{"B", 5},
            new Object[]{"B", 6},
            new Object[]{"C", 1},
            new Object[]{"C", 2}
        });

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 1, 1},
            new Object[]{"A", 2, 1},
            new Object[]{"A", 3, 1},
            new Object[]{"A", 4, 1},
            new Object[]{"A", 5, 2},
            new Object[]{"A", 6, 2},
            new Object[]{"A", 7, 2},
            new Object[]{"A", 8, 2},
            new Object[]{"A", 9, 3},
            new Object[]{"A", 10, 3},
            new Object[]{"A", 11, 3}
        ),
        "B", List.of(
            new Object[]{"B", 1, 1},
            new Object[]{"B", 2, 1},
            new Object[]{"B", 3, 2},
            new Object[]{"B", 4, 2},
            new Object[]{"B", 5, 3},
            new Object[]{"B", 6, 3}
        ),
        "C", List.of(
            new Object[]{"C", 1, 1},
            new Object[]{"C", 2, 2}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  private WindowAggregateOperator prepareDataForWindowFunction(String[] inputSchemaCols,
      ColumnDataType[] inputSchemaColTypes, ColumnDataType outputType, List<Integer> partitionKeys,
      int collationFieldIndex, WindowNode.WindowFrameType frameType, int windowFrameLowerBound,
      int windowFrameUpperBound, RexExpression.FunctionCall functionCall, Object[][] rows) {
    DataSchema inputSchema = new DataSchema(inputSchemaCols, inputSchemaColTypes);
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(OperatorTestUtil.block(inputSchema, rows))
        .buildWithEos();

    String[] outputSchemaCols = new String[inputSchemaCols.length + 1];
    System.arraycopy(inputSchemaCols, 0, outputSchemaCols, 0, inputSchemaCols.length);
    outputSchemaCols[inputSchemaCols.length] = functionCall.getFunctionName().toLowerCase();

    ColumnDataType[] outputSchemaColTypes = new ColumnDataType[inputSchemaColTypes.length + 1];
    System.arraycopy(inputSchemaColTypes, 0, outputSchemaColTypes, 0, inputSchemaColTypes.length);
    outputSchemaColTypes[inputSchemaCols.length] = outputType;

    DataSchema resultSchema = new DataSchema(outputSchemaCols, outputSchemaColTypes);
    List<RexExpression.FunctionCall> aggCalls = List.of(functionCall);
    List<RelFieldCollation> collations = List.of(new RelFieldCollation(collationFieldIndex));
    return getOperator(inputSchema, resultSchema, partitionKeys, collations, aggCalls, frameType, windowFrameLowerBound,
        windowFrameUpperBound, input);
  }

  /// Prepares an operator for a value-based RANGE offset frame. `lowerBoundSign` / `upperBoundSign` are the
  /// int-bound discriminators (-1 PRECEDING, +1 FOLLOWING, 0 CURRENT ROW, MIN_VALUE / MAX_VALUE for UNBOUNDED), and
  /// `lowerOffset` / `upperOffset` carry the value distances (null when the corresponding bound is not an
  /// offset bound). Input rows must already be sorted per the collation.
  private WindowAggregateOperator prepareRangeOffsetData(String[] inputSchemaCols,
      ColumnDataType[] inputSchemaColTypes, ColumnDataType outputType, List<Integer> partitionKeys,
      int collationFieldIndex, boolean ascending, int lowerBoundSign, int upperBoundSign,
      RexExpression.Literal lowerOffset, RexExpression.Literal upperOffset, RexExpression.FunctionCall functionCall,
      Object[][] rows) {
    return prepareRangeOffsetData(inputSchemaCols, inputSchemaColTypes, new ColumnDataType[]{outputType},
        partitionKeys, collationFieldIndex, ascending, lowerBoundSign, upperBoundSign, lowerOffset, upperOffset,
        List.of(functionCall), rows);
  }

  /// Same as above for several window functions (with the same frame) partitioned on column 0.
  private WindowAggregateOperator prepareRangeOffsetData(String[] inputSchemaCols,
      ColumnDataType[] inputSchemaColTypes, ColumnDataType[] outputTypes, int collationFieldIndex, boolean ascending,
      int lowerBoundSign, int upperBoundSign, RexExpression.Literal lowerOffset, RexExpression.Literal upperOffset,
      List<RexExpression.FunctionCall> functionCalls, Object[][] rows) {
    return prepareRangeOffsetData(inputSchemaCols, inputSchemaColTypes, outputTypes, List.of(0), collationFieldIndex,
        ascending, lowerBoundSign, upperBoundSign, lowerOffset, upperOffset, functionCalls, rows);
  }

  private WindowAggregateOperator prepareRangeOffsetData(String[] inputSchemaCols,
      ColumnDataType[] inputSchemaColTypes, ColumnDataType[] outputTypes, List<Integer> partitionKeys,
      int collationFieldIndex, boolean ascending, int lowerBoundSign, int upperBoundSign,
      RexExpression.Literal lowerOffset, RexExpression.Literal upperOffset,
      List<RexExpression.FunctionCall> functionCalls, Object[][] rows) {
    return prepareRangeOffsetData(inputSchemaCols, inputSchemaColTypes, outputTypes, partitionKeys,
        collationFieldIndex, ascending, lowerBoundSign, upperBoundSign, lowerOffset, upperOffset,
        WindowNode.WindowExclusion.NO_OTHERS, functionCalls, rows);
  }

  private WindowAggregateOperator prepareRangeOffsetData(String[] inputSchemaCols,
      ColumnDataType[] inputSchemaColTypes, ColumnDataType[] outputTypes, List<Integer> partitionKeys,
      int collationFieldIndex, boolean ascending, int lowerBoundSign, int upperBoundSign,
      RexExpression.Literal lowerOffset, RexExpression.Literal upperOffset, WindowNode.WindowExclusion exclude,
      List<RexExpression.FunctionCall> functionCalls, Object[][] rows) {
    return prepareWindowData(inputSchemaCols, inputSchemaColTypes, outputTypes, partitionKeys, collationFieldIndex,
        ascending, RANGE, lowerBoundSign, upperBoundSign, lowerOffset, upperOffset, exclude, functionCalls, rows);
  }

  /// Prepares an operator for several window functions with the same frame. For a ROWS frame, the bounds are row
  /// offsets and there is no RANGE offset. For a RANGE frame, the bounds and the offsets are as for
  /// [#prepareRangeOffsetData]. Input rows must already be sorted per the collation.
  private WindowAggregateOperator prepareWindowData(String[] inputSchemaCols, ColumnDataType[] inputSchemaColTypes,
      ColumnDataType[] outputTypes, List<Integer> partitionKeys, int collationFieldIndex, boolean ascending,
      WindowNode.WindowFrameType frameType, int lowerBound, int upperBound, @Nullable RexExpression.Literal lowerOffset,
      @Nullable RexExpression.Literal upperOffset, WindowNode.WindowExclusion exclude,
      List<RexExpression.FunctionCall> functionCalls, Object[][] rows) {
    DataSchema inputSchema = new DataSchema(inputSchemaCols, inputSchemaColTypes);
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(OperatorTestUtil.block(inputSchema, rows))
        .buildWithEos();

    int numInputCols = inputSchemaCols.length;
    int numFunctions = functionCalls.size();
    String[] outputSchemaCols = new String[numInputCols + numFunctions];
    System.arraycopy(inputSchemaCols, 0, outputSchemaCols, 0, numInputCols);
    ColumnDataType[] outputSchemaColTypes = new ColumnDataType[numInputCols + numFunctions];
    System.arraycopy(inputSchemaColTypes, 0, outputSchemaColTypes, 0, numInputCols);
    for (int i = 0; i < numFunctions; i++) {
      outputSchemaCols[numInputCols + i] = functionCalls.get(i).getFunctionName().toLowerCase();
      outputSchemaColTypes[numInputCols + i] = outputTypes[i];
    }

    DataSchema resultSchema = new DataSchema(outputSchemaCols, outputSchemaColTypes);
    RelFieldCollation.Direction direction =
        ascending ? RelFieldCollation.Direction.ASCENDING : RelFieldCollation.Direction.DESCENDING;
    List<RelFieldCollation> collations = List.of(new RelFieldCollation(collationFieldIndex, direction));
    WindowNode node = new WindowNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), partitionKeys, collations,
        functionCalls, frameType, lowerBound, upperBound, exclude, lowerOffset, upperOffset, List.of());
    return new WindowAggregateOperator(OperatorTestUtil.getTracingContext(), input, inputSchema, node);
  }


  @Test
  public void testShouldThrowOnWindowFrameWithInvalidOffsetBounds() {
    // Given:
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, STRING});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(OperatorTestUtil.block(inputSchema, new Object[]{2, "foo"}))
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, STRING, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));

    // Then:
    IllegalStateException e = Assert.expectThrows(IllegalStateException.class,
        () -> getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, ROWS, 5, 2, input));
    assertEquals(e.getMessage(), "Window frame lower bound can't be greater than upper bound");

    e = Assert.expectThrows(IllegalStateException.class,
        () -> getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, ROWS, -2, -3, input));
    assertEquals(e.getMessage(), "Window frame lower bound can't be greater than upper bound");
  }

  @Test
  public void testSumWithRangeOffsetPrecedingAndFollowing() {
    // SUM(value) OVER (PARTITION BY name ORDER BY year RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING)
    // Note the RANGE (value-based) semantics differ from ROWS: rows within +/- 2 of the current YEAR value are summed.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "year"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 2), new RexExpression.Literal(INT, 2), getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 14, 2000},
            new Object[]{"A", 10, 2002},
            new Object[]{"A", 20, 2008},
            new Object[]{"A", 15, 2008},
            new Object[]{"B", 10, 2000},
            new Object[]{"B", 20, 2005}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 14, 2000, 24.0},   // years within [1998, 2002]: 2000, 2002 -> 14 + 10
            new Object[]{"A", 10, 2002, 24.0},   // years within [2000, 2004]: 2000, 2002 -> 14 + 10
            new Object[]{"A", 20, 2008, 35.0},   // years within [2006, 2010]: 2008, 2008 -> 20 + 15
            new Object[]{"A", 15, 2008, 35.0}
        ),
        "B", List.of(
            new Object[]{"B", 10, 2000, 10.0},   // years within [1998, 2002]: 2000
            new Object[]{"B", 20, 2005, 20.0}    // years within [2003, 2007]: 2005
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithRangeOffsetProducingEmptyFrames() {
    // SUM(value) OVER (ORDER BY key RANGE BETWEEN 3 PRECEDING AND 2 PRECEDING) - an empty frame yields NULL.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, DOUBLE, List.of(0), 2, true, -1, -1,
        new RexExpression.Literal(INT, 3), new RexExpression.Literal(INT, 2), getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 10, 1},
            new Object[]{"A", 20, 2},
            new Object[]{"A", 30, 3},
            new Object[]{"A", 50, 5}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1, null},      // keys within [-2, -1]: none -> NULL
            new Object[]{"A", 20, 2, null},      // keys within [-1, 0]: none -> NULL
            new Object[]{"A", 30, 3, 10.0},      // keys within [0, 1]: key 1 -> 10
            new Object[]{"A", 50, 5, 50.0}       // keys within [2, 3]: keys 2, 3 -> 20 + 30
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testMaxWithRangeOffsetDescending() {
    // MAX(value) OVER (ORDER BY key DESC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING). Exercises the DESC path and the
    // monotonic-deque sliding MAX aggregator. Rows must be provided already sorted per the DESC collation.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, false, -1, 1,
        new RexExpression.Literal(INT, 1), new RexExpression.Literal(INT, 1), getMax(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 5, 7},
            new Object[]{"A", 9, 5},
            new Object[]{"A", 2, 2},
            new Object[]{"A", 8, 2},
            new Object[]{"A", 1, 1}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 5, 7, 5},          // keys within [6, 8]: key 7 -> max(5)
            new Object[]{"A", 9, 5, 9},          // keys within [4, 6]: key 5 -> max(9)
            new Object[]{"A", 2, 2, 8},          // keys within [1, 3]: keys 2, 2, 1 -> max(2, 8, 1)
            new Object[]{"A", 8, 2, 8},          // keys within [1, 3]: keys 2, 2, 1 -> max(2, 8, 1)
            new Object[]{"A", 1, 1, 8}           // keys within [0, 2]: keys 2, 2, 1 -> max(2, 8, 1)
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testBoolAndWithRangeOffset() {
    // BOOL_AND(value) OVER (ORDER BY key RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING). Exercises the incremental
    // add/remove of the BOOL_AND aggregator over a value-based sliding frame.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, BOOLEAN, INT}, BOOLEAN, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 1), new RexExpression.Literal(INT, 1), getBoolAnd(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 1, 1},
            new Object[]{"A", 1, 2},
            new Object[]{"A", 0, 3},
            new Object[]{"A", 1, 5}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 1, 1, 1},          // keys within [0, 2]: keys 1, 2 -> AND(true, true) = true
            new Object[]{"A", 1, 2, 0},          // keys within [1, 3]: keys 1, 2, 3 -> AND(true, true, false) = false
            new Object[]{"A", 0, 3, 0},          // keys within [2, 4]: keys 2, 3 -> AND(true, false) = false
            new Object[]{"A", 1, 5, 1}           // keys within [4, 6]: key 5 -> AND(true) = true
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueWithRangeOffset() {
    // FIRST_VALUE(value) OVER (ORDER BY key RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) - value at the frame start.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 3), new RexExpression.Literal(INT, 3),
        getFirstValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 10, 1},
            new Object[]{"A", null, 3},
            new Object[]{"A", 30, 5},
            new Object[]{"A", null, 7}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1, 10},        // keys within [-2, 4]: keys 1, 3 -> first value at key 1 = 10
            new Object[]{"A", null, 3, 10},      // keys within [0, 6]: keys 1, 3, 5 -> first value at key 1 = 10
            new Object[]{"A", 30, 5, null},      // keys within [2, 8]: keys 3, 5, 7 -> first value at key 3 = null
            new Object[]{"A", null, 7, 30}       // keys within [4, 10]: keys 5, 7 -> first value at key 5 = 30
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueWithRangeOffset() {
    // LAST_VALUE(value) OVER (ORDER BY key RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) - value at the frame end.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 3), new RexExpression.Literal(INT, 3),
        getLastValue(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 10, 1},
            new Object[]{"A", null, 3},
            new Object[]{"A", 30, 5},
            new Object[]{"A", null, 7}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1, null},      // keys within [-2, 4]: keys 1, 3 -> last value at key 3 = null
            new Object[]{"A", null, 3, 30},      // keys within [0, 6]: keys 1, 3, 5 -> last value at key 5 = 30
            new Object[]{"A", 30, 5, null},      // keys within [2, 8]: keys 3, 5, 7 -> last value at key 7 = null
            new Object[]{"A", null, 7, null}     // keys within [4, 10]: keys 5, 7 -> last value at key 7 = null
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFirstValueIgnoreNullsWithRangeOffset() {
    // FIRST_VALUE(value) IGNORE NULLS OVER (ORDER BY key RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING).
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 3), new RexExpression.Literal(INT, 3),
        getFirstValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 10, 1},
            new Object[]{"A", null, 3},
            new Object[]{"A", 30, 5},
            new Object[]{"A", null, 7}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1, 10},        // keys 1, 3 -> first non-null = 10
            new Object[]{"A", null, 3, 10},      // keys 1, 3, 5 -> first non-null = 10
            new Object[]{"A", 30, 5, 30},        // keys 3, 5, 7 -> first non-null (skip key 3 null) = 30
            new Object[]{"A", null, 7, 30}       // keys 5, 7 -> first non-null = 30
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testLastValueIgnoreNullsWithRangeOffset() {
    // LAST_VALUE(value) IGNORE NULLS OVER (ORDER BY key RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING).
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, INT, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(INT, 3), new RexExpression.Literal(INT, 3),
        getLastValue(new RexExpression.InputRef(1), true),
        new Object[][]{
            new Object[]{"A", 10, 1},
            new Object[]{"A", null, 3},
            new Object[]{"A", 30, 5},
            new Object[]{"A", null, 7}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1, 10},        // keys 1, 3 -> last non-null = 10
            new Object[]{"A", null, 3, 30},      // keys 1, 3, 5 -> last non-null = 30
            new Object[]{"A", 30, 5, 30},        // keys 3, 5, 7 -> last non-null (skip key 7 null) = 30
            new Object[]{"A", null, 7, 30}       // keys 5, 7 -> last non-null = 30
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testFunctionsShareRangeOffsetFrameBeforeCurrentRow() {
    // MIN, MAX, SUM, FIRST_VALUE and LAST_VALUE of value
    // OVER (PARTITION BY name ORDER BY key RANGE BETWEEN 10 PRECEDING AND 5 PRECEDING).
    // The frame never has the current row, and all the functions use the frames that the operator computes once.
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, new ColumnDataType[]{INT, INT, DOUBLE, INT, INT}, 2, true, -1, -1,
        new RexExpression.Literal(LONG, 10L), new RexExpression.Literal(LONG, 5L),
        List.of(getMin(value), getMax(value), getSum(value), getFirstValue(value), getLastValue(value)),
        new Object[][]{
            new Object[]{"A", 5, 1},
            new Object[]{"A", 3, 4},
            new Object[]{"A", 8, 6},
            new Object[]{"A", 1, 9},
            new Object[]{"A", 7, 12},
            new Object[]{"A", 2, 20}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 5, 1, null, null, null, null, null},   // keys within [-9, -4]: none
            new Object[]{"A", 3, 4, null, null, null, null, null},   // keys within [-6, -1]: none
            new Object[]{"A", 8, 6, 5, 5, 5.0, 5, 5},                // keys within [-4, 1]: key 1 -> 5
            new Object[]{"A", 1, 9, 3, 5, 8.0, 5, 3},                // keys within [-1, 4]: keys 1, 4 -> 5, 3
            new Object[]{"A", 7, 12, 3, 8, 11.0, 3, 8},              // keys within [2, 7]: keys 4, 6 -> 3, 8
            new Object[]{"A", 2, 20, 7, 7, 7.0, 7, 7}                // keys within [10, 15]: key 12 -> 7
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  /// Rows of one partition, sorted on the key, with peer groups of three rows, two rows and one row.
  private static Object[][] rangeOffsetPeerRows() {
    return new Object[][]{
        new Object[]{"A", 10, 1},
        new Object[]{"A", 20, 1},
        new Object[]{"A", 30, 1},
        new Object[]{"A", 40, 2},
        new Object[]{"A", 50, 2},
        new Object[]{"A", 60, 5}
    };
  }

  /// The expected MIN, MAX and SUM of value for each row of [#rangeOffsetPeerRows], for
  /// `RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING` and each EXCLUDE clause. The base frame of the rows with key 1 or 2
  /// is the rows with key 1 or 2 (values 10 to 50, sum 150). The base frame of the row with key 5 is that row.
  @DataProvider(name = "rangeOffsetExclusions")
  public Object[][] rangeOffsetExclusions() {
    Object[][] excludeCurrentRow = {
        {20, 50, 140.0}, {10, 50, 130.0}, {10, 50, 120.0}, {10, 50, 110.0}, {10, 40, 100.0}, {null, null, null}
    };
    // The rows with key 1 lose the values 10, 20 and 30. The rows with key 2 lose the values 40 and 50.
    Object[][] excludeGroup = {
        {40, 50, 90.0}, {40, 50, 90.0}, {40, 50, 90.0}, {10, 30, 60.0}, {10, 30, 60.0}, {null, null, null}
    };
    // Same as EXCLUDE GROUP, but each row keeps its own value
    Object[][] excludeTies = {
        {10, 50, 100.0}, {20, 50, 110.0}, {30, 50, 120.0}, {10, 40, 100.0}, {10, 50, 110.0}, {60, 60, 60.0}
    };
    return new Object[][]{
        {WindowNode.WindowExclusion.CURRENT_ROW, excludeCurrentRow},
        {WindowNode.WindowExclusion.GROUP, excludeGroup},
        {WindowNode.WindowExclusion.TIES, excludeTies}
    };
  }

  @Test(dataProvider = "rangeOffsetExclusions")
  public void testRangeOffsetFrameWithExcludeAndPeerGroups(WindowNode.WindowExclusion exclude, Object[][] expected) {
    // MIN, MAX and SUM of value
    // OVER (PARTITION BY name ORDER BY key RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE ...).
    // The peer groups have several rows, and MIN / MAX must handle the removal of any value.
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    Object[][] rows = rangeOffsetPeerRows();
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, new ColumnDataType[]{INT, INT, DOUBLE}, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(LONG, 1L), new RexExpression.Literal(LONG, 1L), exclude,
        List.of(getMin(value), getMax(value), getSum(value)), rows);

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of("A", withWindowValues(rows, expected)));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testRangeOffsetFrameBeforeCurrentRowWithExclude() {
    // MIN, MAX and SUM of value
    // OVER (PARTITION BY name ORDER BY key RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING EXCLUDE ...).
    // The frame never has the current row or its peers, so no EXCLUDE clause changes the result. Only the rows with
    // key 2 have a frame that is not empty: the rows with key 1.
    Object[][] expected = {
        {null, null, null}, {null, null, null}, {null, null, null}, {10, 30, 60.0}, {10, 30, 60.0}, {null, null, null}
    };
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    for (WindowNode.WindowExclusion exclude : List.of(WindowNode.WindowExclusion.CURRENT_ROW,
        WindowNode.WindowExclusion.GROUP, WindowNode.WindowExclusion.TIES)) {
      Object[][] rows = rangeOffsetPeerRows();
      WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
          new ColumnDataType[]{STRING, INT, INT}, new ColumnDataType[]{INT, INT, DOUBLE}, List.of(0), 2, true, -1, -1,
          new RexExpression.Literal(LONG, 2L), new RexExpression.Literal(LONG, 1L), exclude,
          List.of(getMin(value), getMax(value), getSum(value)), rows);

      List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

      verifyResultRows(resultRows, List.of(0), Map.of("A", withWindowValues(rows, expected)));
      assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
    }
  }

  /// Appends the window function values of each row to the input row.
  private static List<Object[]> withWindowValues(Object[][] inputRows, Object[][] windowValues) {
    List<Object[]> rows = new ArrayList<>(inputRows.length);
    for (int i = 0; i < inputRows.length; i++) {
      Object[] row = Arrays.copyOf(inputRows[i], inputRows[i].length + windowValues[i].length);
      System.arraycopy(windowValues[i], 0, row, inputRows[i].length, windowValues[i].length);
      rows.add(row);
    }
    return rows;
  }

  /// Rows of one partition with large peer groups and long runs of nulls, sorted on the key (column 2). The keys 1, 2,
  /// 3 and 5 have 300, 1, 399 and 300 rows. The value (column 1) is null for the rows 100 to 399 (from the middle of
  /// the key 1 group, through the key 2 row, into the key 3 group), for every third row of the key 3 group and for all
  /// the rows with key 5.
  private static Object[][] largePeerGroupRows() {
    int numRows = 1000;
    Object[][] rows = new Object[numRows][];
    for (int i = 0; i < numRows; i++) {
      int key = i < 300 ? 1 : i < 301 ? 2 : i < 700 ? 3 : 5;
      boolean isNull = (i >= 100 && i < 400) || (key == 3 && i % 3 == 0) || key == 5;
      rows[i] = new Object[]{"A", isNull ? null : (i * 37) % 101 - 50, key};
    }
    return rows;
  }

  /// The frames of [#testExcludeWithLargePeerGroupsAndNullRuns]: the frame type, then the lower and the upper bound as
  /// a distance from the current row (null for UNBOUNDED, 0 for CURRENT ROW, negative for PRECEDING). The distance is
  /// in rows for a ROWS frame and in key values for a RANGE frame. Each frame is used with each EXCLUDE clause.
  @DataProvider(name = "excludeFramesWithLargePeerGroups")
  public Object[][] excludeFramesWithLargePeerGroups() {
    Object[][] frames = {
        {RANGE, null, null},
        {RANGE, null, 0},
        {RANGE, 0, null},
        {RANGE, 0, 0},
        {RANGE, -1, 1},
        {RANGE, -2, -1},
        {RANGE, 1, 2},
        {ROWS, null, null},
        {ROWS, null, 0},
        {ROWS, 0, null},
        {ROWS, 0, 0},
        {ROWS, -50, 50},
        {ROWS, -50, -10},
        {ROWS, 10, 50},
        {ROWS, -500, 100}
    };
    List<Object[]> testCases = new ArrayList<>();
    for (Object[] frame : frames) {
      for (WindowNode.WindowExclusion exclude : List.of(WindowNode.WindowExclusion.CURRENT_ROW,
          WindowNode.WindowExclusion.GROUP, WindowNode.WindowExclusion.TIES)) {
        testCases.add(new Object[]{frame[0], frame[1], frame[2], exclude});
      }
    }
    return testCases.toArray(new Object[0][]);
  }

  @Test(dataProvider = "excludeFramesWithLargePeerGroups")
  public void testExcludeWithLargePeerGroupsAndNullRuns(WindowNode.WindowFrameType frameType,
      @Nullable Integer lowerDistance, @Nullable Integer upperDistance, WindowNode.WindowExclusion exclude) {
    // MIN, MAX, SUM, COUNT, FIRST_VALUE, FIRST_VALUE IGNORE NULLS, LAST_VALUE and LAST_VALUE IGNORE NULLS of value,
    // and COUNT of key, OVER (PARTITION BY name ORDER BY key <frame> EXCLUDE ...), for peer groups of hundreds of rows
    // and long runs of nulls. COUNT of key counts every row of the frame, so it also sees the rows with a null value.
    // The expected values come from a check of every row of the partition against the frame and the EXCLUDE clause.
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    List<RexExpression.FunctionCall> functionCalls =
        List.of(getMin(value), getMax(value), getSum(value), getCount(value), getFirstValue(value),
            getFirstValue(value, true), getLastValue(value), getLastValue(value, true),
            getCount(new RexExpression.InputRef(2)));
    ColumnDataType[] outputTypes = {INT, INT, DOUBLE, LONG, INT, INT, INT, INT, LONG};
    // The bounds and the offsets of the window node
    int lowerBound;
    int upperBound;
    RexExpression.Literal lowerOffset = null;
    RexExpression.Literal upperOffset = null;
    if (frameType == ROWS) {
      lowerBound = lowerDistance != null ? lowerDistance : Integer.MIN_VALUE;
      upperBound = upperDistance != null ? upperDistance : Integer.MAX_VALUE;
    } else {
      lowerBound = lowerDistance != null ? Integer.signum(lowerDistance) : Integer.MIN_VALUE;
      upperBound = upperDistance != null ? Integer.signum(upperDistance) : Integer.MAX_VALUE;
      if (lowerBound != 0 && lowerDistance != null) {
        lowerOffset = new RexExpression.Literal(LONG, (long) Math.abs(lowerDistance));
      }
      if (upperBound != 0 && upperDistance != null) {
        upperOffset = new RexExpression.Literal(LONG, (long) Math.abs(upperDistance));
      }
    }
    Object[][] rows = largePeerGroupRows();
    WindowAggregateOperator operator =
        prepareWindowData(new String[]{"name", "value", "key"}, new ColumnDataType[]{STRING, INT, INT}, outputTypes,
            List.of(0), 2, true, frameType, lowerBound, upperBound, lowerOffset, upperOffset, exclude, functionCalls,
            rows);

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    Object[][] expected = expectedValuesWithExclude(rows, frameType == ROWS, lowerDistance, upperDistance, exclude);
    verifyResultRows(resultRows, List.of(0), Map.of("A", withWindowValues(rows, expected)));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  /// The expected values of [#testExcludeWithLargePeerGroupsAndNullRuns] for each row. Collects the values of the rows
  /// of the partition that are in the frame of the row and that the EXCLUDE clause keeps.
  private static Object[][] expectedValuesWithExclude(Object[][] rows, boolean rowsFrame,
      @Nullable Integer lowerDistance, @Nullable Integer upperDistance, WindowNode.WindowExclusion exclude) {
    int numRows = rows.length;
    Object[][] expected = new Object[numRows][];
    for (int i = 0; i < numRows; i++) {
      if (rowsFrame && lowerDistance != null && i + lowerDistance >= numRows) {
        // A ROWS frame that starts after the last row gives null for every function, also for COUNT (standard SQL
        // gives 0). The operator does the same without EXCLUDE.
        expected[i] = new Object[9];
        continue;
      }
      int key = (int) rows[i][2];
      // The position of a row: its index for a ROWS frame and its key for a RANGE frame
      int position = rowsFrame ? i : key;
      List<Integer> frameValues = new ArrayList<>();
      for (int j = 0; j < numRows; j++) {
        int otherKey = (int) rows[j][2];
        int otherPosition = rowsFrame ? j : otherKey;
        boolean inFrame = (lowerDistance == null || otherPosition >= position + lowerDistance) && (
            upperDistance == null || otherPosition <= position + upperDistance);
        if (inFrame && !isExcluded(exclude, i, j, key == otherKey)) {
          frameValues.add((Integer) rows[j][1]);
        }
      }
      List<Integer> nonNullValues = frameValues.stream().filter(Objects::nonNull).collect(Collectors.toList());
      int numValues = frameValues.size();
      int numNonNullValues = nonNullValues.size();
      expected[i] = new Object[]{
          nonNullValues.stream().min(Integer::compare).orElse(null),
          nonNullValues.stream().max(Integer::compare).orElse(null),
          numNonNullValues > 0 ? (double) nonNullValues.stream().mapToInt(Integer::intValue).sum() : null,
          (long) numNonNullValues,
          numValues > 0 ? frameValues.get(0) : null,
          numNonNullValues > 0 ? nonNullValues.get(0) : null,
          numValues > 0 ? frameValues.get(numValues - 1) : null,
          numNonNullValues > 0 ? nonNullValues.get(numNonNullValues - 1) : null,
          (long) numValues
      };
    }
    return expected;
  }

  /// Whether the EXCLUDE clause removes row `j` from the frame of row `i`.
  private static boolean isExcluded(WindowNode.WindowExclusion exclude, int i, int j, boolean peers) {
    switch (exclude) {
      case CURRENT_ROW:
        return j == i;
      case GROUP:
        return peers;
      case TIES:
        return peers && j != i;
      default:
        throw new IllegalArgumentException("Unexpected EXCLUDE clause: " + exclude);
    }
  }

  @Test
  public void testMinAndMaxWithRangeOffsetFrameAfterCurrentRowDescending() {
    // MIN and MAX of value OVER (PARTITION BY name ORDER BY key DESC RANGE BETWEEN 5 FOLLOWING AND 10 FOLLOWING).
    // FOLLOWING is towards the smaller keys for a descending sort.
    RexExpression.InputRef value = new RexExpression.InputRef(1);
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, INT}, new ColumnDataType[]{INT, INT}, 2, false, 1, 1,
        new RexExpression.Literal(LONG, 5L), new RexExpression.Literal(LONG, 10L),
        List.of(getMin(value), getMax(value)),
        new Object[][]{
            new Object[]{"A", 2, 20},
            new Object[]{"A", 7, 12},
            new Object[]{"A", 1, 9},
            new Object[]{"A", 8, 6},
            new Object[]{"A", 3, 4},
            new Object[]{"A", 5, 1}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 2, 20, 7, 7},        // keys within [10, 15]: key 12 -> 7
            new Object[]{"A", 7, 12, 3, 8},        // keys within [2, 7]: keys 6, 4 -> 8, 3
            new Object[]{"A", 1, 9, 3, 5},         // keys within [-1, 4]: keys 4, 1 -> 3, 5
            new Object[]{"A", 8, 6, 5, 5},         // keys within [-4, 1]: key 1 -> 5
            new Object[]{"A", 3, 4, null, null},   // keys within [-6, -1]: none
            new Object[]{"A", 5, 1, null, null}    // keys within [-9, -4]: none
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithRangeOffsetAndNaNOrderKey() {
    // SUM(value) OVER (PARTITION BY name ORDER BY key RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING).
    // NaN sorts after every other value. The frame of a NaN row is the NaN rows, and no other frame has them.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, DOUBLE}, DOUBLE, List.of(0), 2, true, -1, 1,
        new RexExpression.Literal(LONG, 1L), new RexExpression.Literal(LONG, 1L),
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 10, 1.0},
            new Object[]{"A", 20, 2.0},
            new Object[]{"A", 30, Double.NaN},
            new Object[]{"A", 40, Double.NaN}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 10, 1.0, 30.0},
            new Object[]{"A", 20, 2.0, 30.0},
            new Object[]{"A", 30, Double.NaN, 70.0},
            new Object[]{"A", 40, Double.NaN, 70.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testSumWithRangeOffsetLargerThanLongRange() {
    // SUM(value) OVER (PARTITION BY name ORDER BY key RANGE BETWEEN 100000000000000000000 PRECEDING AND CURRENT ROW).
    // The offset is out of the long range. It must not wrap around: every earlier row is in the frame.
    WindowAggregateOperator operator = prepareRangeOffsetData(new String[]{"name", "value", "key"},
        new ColumnDataType[]{STRING, INT, LONG}, DOUBLE, List.of(0), 2, true, -1, 0,
        new RexExpression.Literal(BIG_DECIMAL, new BigDecimal("100000000000000000000")), null,
        getSum(new RexExpression.InputRef(1)),
        new Object[][]{
            new Object[]{"A", 1, Long.MIN_VALUE},
            new Object[]{"A", 2, 0L},
            new Object[]{"A", 4, Long.MAX_VALUE}
        });

    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    verifyResultRows(resultRows, List.of(0), Map.of(
        "A", List.of(
            new Object[]{"A", 1, Long.MIN_VALUE, 1.0},
            new Object[]{"A", 2, 0L, 3.0},
            new Object[]{"A", 4, Long.MAX_VALUE, 7.0}
        )));
    assertTrue(operator.nextBlock().isSuccess(), "Second block is EOS (done processing)");
  }

  @Test
  public void testShouldThrowOnNegativeRangeOffset() {
    IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
        () -> prepareRangeOffsetData(new String[]{"name", "value", "key"}, new ColumnDataType[]{STRING, INT, INT},
            DOUBLE, List.of(0), 2, true, -1, 0, new RexExpression.Literal(LONG, -2L), null,
            getSum(new RexExpression.InputRef(1)), new Object[][]{new Object[]{"A", 10, 1}}));
    assertEquals(e.getMessage(), "RANGE window frame offset must be a finite number that is not negative, got: -2");
  }

  @Test
  public void testShouldRecordMaxRowsInWindowWhenInputFitsExactlyAtLimit() {
    // Given: 1 input row, limit = 1 — fits exactly, no overflow
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .addBlock(new Object[]{2, 1})
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, INT, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    PlanNode.NodeHint nodeHint = new PlanNode.NodeHint(Map.of(PinotHintOptions.WINDOW_HINT_OPTIONS,
        Map.of(PinotHintOptions.WindowHintOptions.WINDOW_OVERFLOW_MODE, "BREAK",
            PinotHintOptions.WindowHintOptions.MAX_ROWS_IN_WINDOW, "1")));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, nodeHint, input);

    // When:
    List<Object[]> resultRows = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();

    // Then:
    assertEquals(resultRows.size(), 1);
    assertTrue(operator.nextBlock().isSuccess());
    StatMap<WindowAggregateOperator.StatKey> windowStats =
        OperatorTestUtil.getStatMap(WindowAggregateOperator.StatKey.class, operator.calculateStats());
    assertFalse(windowStats.getBoolean(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW_REACHED),
        "Max rows in window should not be reached when input fits exactly at limit");
    assertEquals(windowStats.getLong(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW), 1,
        "Max rows in window should equal number of input rows");
  }

  @Test
  public void testShouldRecordZeroMaxRowsInWindowWhenInputIsEmpty() {
    // Given: 0 input rows (just EOS)
    DataSchema inputSchema = new DataSchema(new String[]{"group", "arg"}, new ColumnDataType[]{INT, INT});
    MultiStageOperator input = new BlockListMultiStageOperator.Builder(inputSchema)
        .buildWithEos();
    DataSchema resultSchema =
        new DataSchema(new String[]{"group", "arg", "sum"}, new ColumnDataType[]{INT, INT, DOUBLE});
    List<Integer> keys = List.of(0);
    List<RexExpression.FunctionCall> aggCalls = List.of(getSum(new RexExpression.InputRef(1)));
    WindowAggregateOperator operator =
        getOperator(inputSchema, resultSchema, keys, List.of(), aggCalls, WindowNode.WindowFrameType.RANGE,
            Integer.MIN_VALUE, Integer.MAX_VALUE, input);

    // When:
    MseBlock block = operator.nextBlock();

    // Then:
    assertTrue(block.isEos());
    StatMap<WindowAggregateOperator.StatKey> windowStats =
        OperatorTestUtil.getStatMap(WindowAggregateOperator.StatKey.class, operator.calculateStats());
    assertEquals(windowStats.getLong(WindowAggregateOperator.StatKey.MAX_ROWS_IN_WINDOW), 0,
        "Max rows in window should be 0 when input is empty");
  }

  private WindowAggregateOperator getOperator(DataSchema inputSchema, DataSchema resultSchema, List<Integer> keys,
      List<RelFieldCollation> collations, List<RexExpression.FunctionCall> aggCalls,
      WindowNode.WindowFrameType windowFrameType, int lowerBound, int upperBound, PlanNode.NodeHint nodeHint,
      MultiStageOperator input) {
    return new WindowAggregateOperator(OperatorTestUtil.getTracingContext(), input, inputSchema,
        new WindowNode(-1, resultSchema, nodeHint, List.of(), keys, collations, aggCalls, windowFrameType, lowerBound,
            upperBound, WindowNode.WindowExclusion.NO_OTHERS, List.of()));
  }

  private WindowAggregateOperator getOperator(DataSchema inputSchema, DataSchema resultSchema, List<Integer> keys,
      List<RelFieldCollation> collations, List<RexExpression.FunctionCall> aggCalls,
      WindowNode.WindowFrameType windowFrameType, int lowerBound, int upperBound, MultiStageOperator input) {
    return getOperator(inputSchema, resultSchema, keys, collations, aggCalls, windowFrameType, lowerBound, upperBound,
        PlanNode.NodeHint.EMPTY, input);
  }

  private static RexExpression.FunctionCall getSum(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.SUM.name(), List.of(arg));
  }

  private static RexExpression.FunctionCall getMin(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.MIN.name(), List.of(arg));
  }

  private static RexExpression.FunctionCall getMax(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.MAX.name(), List.of(arg));
  }

  private static RexExpression.FunctionCall getCount(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.LONG, SqlKind.COUNT.name(), List.of(arg));
  }

  private static RexExpression.FunctionCall getBoolAnd(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, "BOOLAND", List.of(arg));
  }

  private static RexExpression.FunctionCall getBoolOr(RexExpression arg) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, "BOOLOR", List.of(arg));
  }

  private static RexExpression.FunctionCall getFirstValue(RexExpression arg) {
    return getFirstValue(arg, false);
  }

  private static RexExpression.FunctionCall getFirstValue(RexExpression arg, boolean ignoreNulls) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.FIRST_VALUE.name(), List.of(arg), false,
        ignoreNulls);
  }

  private static RexExpression.FunctionCall getLastValue(RexExpression arg) {
    return getLastValue(arg, false);
  }

  private static RexExpression.FunctionCall getLastValue(RexExpression arg, boolean ignoreNulls) {
    return new RexExpression.FunctionCall(ColumnDataType.INT, SqlKind.LAST_VALUE.name(), List.of(arg), false,
        ignoreNulls);
  }

  private static void verifyResultRows(List<Object[]> resultRows, List<Integer> keys,
      Map<Object, List<Object[]>> expectedKeyedRows) {
    int numKeys = keys.size();
    Map<Object, List<Object[]>> keyedResultRows = new HashMap<>();
    for (Object[] row : resultRows) {
      Object key;
      if (numKeys == 1) {
        key = row[keys.get(0)];
      } else {
        Object[] values = new Object[numKeys];
        for (int i = 0; i < numKeys; i++) {
          values[i] = row[keys.get(i)];
        }
        key = new Key(values);
      }
      keyedResultRows.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
    }
    assertEquals(keyedResultRows.size(), expectedKeyedRows.size());
    for (Map.Entry<Object, List<Object[]>> entry : keyedResultRows.entrySet()) {
      List<Object[]> expectedRows = expectedKeyedRows.get(entry.getKey());
      assertNotNull(expectedRows);
      verifyResultRows(entry.getValue(), expectedRows);
    }
  }

  private static void verifyResultRows(List<Object[]> resultRows, List<Object[]> expectedRows) {
    int numRows = resultRows.size();
    assertEquals(numRows, expectedRows.size());
    for (int i = 0; i < numRows; i++) {
      assertEquals(resultRows.get(i), expectedRows.get(i));
    }
  }

  @DataProvider(name = "windowFrameTypes")
  public Object[][] getWindowFrameTypes() {
    return new Object[][]{
        {ROWS},
        {WindowNode.WindowFrameType.RANGE}
    };
  }
}
