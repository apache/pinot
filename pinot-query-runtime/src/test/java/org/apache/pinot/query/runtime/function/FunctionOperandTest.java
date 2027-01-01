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
package org.apache.pinot.query.runtime.function;

import java.util.List;
import java.util.Map;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.operator.MultiStageOperator;
import org.apache.pinot.query.runtime.operator.OperatorTestUtil;
import org.apache.pinot.query.runtime.operator.TransformOperator;
import org.apache.pinot.query.runtime.operator.operands.FunctionOperand;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.annotations.ScalarFunction;
import org.apache.pinot.spi.exception.QueryException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;



/// Tests lazy, per-operand caching. Fixtures live in a function package for registry discovery; invocation counters
/// are thread-local so parallel test methods do not interfere with each other.
public class FunctionOperandTest {
  private static final DataSchema INPUT_SCHEMA =
      new DataSchema(new String[]{"value"}, new ColumnDataType[]{ColumnDataType.INT});
  private static final ThreadLocal<int[]> INVOCATIONS = ThreadLocal.withInitial(() -> new int[1]);

  @BeforeMethod
  public void setUp() {
    INVOCATIONS.get()[0] = 0;
  }

  @AfterMethod
  public void tearDown() {
    INVOCATIONS.remove();
  }

  @DataProvider
  public Object[][] cacheableFunctions() {
    return new Object[][]{
        {"operandCacheIdentity", List.of(literal(7)), 7},
        {"operandCacheStable", List.of(literal(7)), 7},
        {"operandCacheNonFoldable", List.of(literal(7)), 7},
        {"operandCacheVarargs", List.of(literal(3), literal(4)), 7},
        {"operandCacheZeroArgs", List.of(), 7}
    };
  }

  @Test(dataProvider = "cacheableFunctions")
  public void testLazyCaching(String name, List<RexExpression> arguments, int expected) {
    FunctionOperand operand = operand(name, ColumnDataType.LONG, arguments);
    assertThat(INVOCATIONS.get()[0]).as("Construction must not evaluate the function").isEqualTo(0);
    for (int i = 0; i < 3; i++) {
      assertThat(operand.apply(List.of(i))).as("Cache the converted result").isEqualTo((long) expected);
    }
    assertThat(INVOCATIONS.get()[0]).isEqualTo(1);
  }

  @Test
  public void testImmutableNonFoldableMetadata() {
    FunctionInfo info = FunctionRegistry.lookupFunctionInfo("operandcachenonfoldable", 1);
    assertThat(info.isDeterministic()).isFalse();
    assertThat(info.getVolatility()).isEqualTo(FunctionVolatility.IMMUTABLE);
  }

  @Test
  public void testNullResultIsCached() {
    FunctionOperand operand = operand("operandCacheIdentity", ColumnDataType.INT,
        List.of(new RexExpression.Literal(ColumnDataType.INT, null)));
    assertThat(operand.apply(List.of(1))).isNull();
    assertThat(operand.apply(List.of(2))).isNull();
    assertThat(INVOCATIONS.get()[0]).as("A computed null must not mean uninitialized").isEqualTo(1);
  }

  @Test
  public void testStableCacheIsolation() {
    FunctionOperand first = operand("operandCacheStable", ColumnDataType.INT, List.of(literal(7)));
    FunctionOperand second = operand("operandCacheStable", ColumnDataType.INT, List.of(literal(7)));
    assertThat(INVOCATIONS.get()[0]).isEqualTo(0);
    assertThat(first.apply(List.of(1))).isEqualTo(7);
    assertThat(first.apply(List.of(2))).isEqualTo(7);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(1);
    assertThat(second.apply(List.of(3))).isEqualTo(7);
    assertThat(second.apply(List.of(4))).isEqualTo(7);
    assertThat(INVOCATIONS.get()[0]).as("Each operand must evaluate its own STABLE result").isEqualTo(2);
    assertThat(first.apply(List.of(5))).isEqualTo(7);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(2);
  }

  @Test
  public void testVolatileFunctionIsNotCached() {
    FunctionOperand operand = operand("operandCacheVolatile", ColumnDataType.INT, List.of());
    assertThat(operand.apply(List.of(1))).isEqualTo(1);
    assertThat(operand.apply(List.of(2))).isEqualTo(2);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(2);
  }

  @DataProvider
  public Object[][] rowDependentFunctions() {
    return new Object[][]{{"operandCacheIdentity"}, {"operandCacheStable"}};
  }

  @Test(dataProvider = "rowDependentFunctions")
  public void testColumnArgumentIsNotCached(String name) {
    FunctionOperand operand = operand(name, ColumnDataType.INT, List.of(new RexExpression.InputRef(0)));
    assertThat(operand.apply(List.of(3))).isEqualTo(3);
    assertThat(operand.apply(List.of(4))).isEqualTo(4);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(2);
  }

  @Test
  public void testNestedFunctionIsNotTreatedAsLiteral() {
    RexExpression child = new RexExpression.FunctionCall(ColumnDataType.INT, "operandCacheVolatile", List.of());
    FunctionOperand operand = operand("operandCacheIdentity", ColumnDataType.INT, List.of(child));
    assertThat(operand.apply(List.of())).isEqualTo(1);
    assertThat(operand.apply(List.of())).isEqualTo(3);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(4);
  }

  @Test
  public void testArgumentConversion() {
    FunctionOperand operand = operand("operandCacheIdentity", ColumnDataType.INT,
        List.of(new RexExpression.Literal(ColumnDataType.LONG, 7L)));
    assertThat(operand.apply(List.of())).isEqualTo(7);
    assertThat(operand.apply(List.of())).isEqualTo(7);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(1);
  }

  @Test
  public void testFailureRemainsLazyAndIsNotCached() {
    FunctionOperand operand = operand("operandCacheIdentity", ColumnDataType.INT, List.of(literal(-1)));
    assertThat(INVOCATIONS.get()[0]).isEqualTo(0);
    for (int i = 0; i < 2; i++) {
      assertThatThrownBy(() -> operand.apply(List.of()))
          .isInstanceOf(QueryException.class)
          .cause()
          .hasMessage("negative value: -1");
    }
    assertThat(INVOCATIONS.get()[0]).isEqualTo(2);
  }

  @Test
  public void testArrayResultAndCacheIsolation() {
    FunctionOperand first = operand("operandCacheArray", ColumnDataType.INT_ARRAY, List.of(literal(7)));
    FunctionOperand second = operand("operandCacheArray", ColumnDataType.INT_ARRAY, List.of(literal(8)));
    Object firstResult = first.apply(List.of());
    Object secondResult = second.apply(List.of());
    assertThat((int[]) firstResult).isEqualTo(new int[]{7});
    assertThat((int[]) secondResult).isEqualTo(new int[]{8});
    assertThat(firstResult).isNotSameAs(secondResult);
    assertThat(first.apply(List.of())).isSameAs(firstResult);
    assertThat(second.apply(List.of())).isSameAs(secondResult);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(2);
  }

  @Test
  public void testCachingAcrossBlocks() {
    MultiStageOperator input = mock(MultiStageOperator.class);
    when(input.nextBlock()).thenReturn(OperatorTestUtil.block(INPUT_SCHEMA),
        OperatorTestUtil.block(INPUT_SCHEMA, new Object[]{1}, new Object[]{2}),
        OperatorTestUtil.block(INPUT_SCHEMA, new Object[]{3}));
    DataSchema resultSchema = new DataSchema(new String[]{"array"}, new ColumnDataType[]{ColumnDataType.INT_ARRAY});
    List<RexExpression> projects = List.of(
        new RexExpression.FunctionCall(ColumnDataType.INT_ARRAY, "operandCacheArray", List.of(literal(7))));
    TransformOperator operator = new TransformOperator(OperatorTestUtil.getTracingContext(), input, INPUT_SCHEMA,
        new ProjectNode(-1, resultSchema, PlanNode.NodeHint.EMPTY, List.of(), projects));
    assertThat(INVOCATIONS.get()[0]).isEqualTo(0);
    assertThat(((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows()).isEmpty();
    assertThat(INVOCATIONS.get()[0]).as("Empty input must not evaluate the function").isEqualTo(0);
    List<Object[]> first = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    List<Object[]> second = ((MseBlock.Data) operator.nextBlock()).asRowHeap().getRows();
    assertThat(first).hasSize(2);
    assertThat(second).hasSize(1);
    assertThat((int[]) first.get(0)[0]).isEqualTo(new int[]{7});
    assertThat(first.get(1)[0]).isSameAs(first.get(0)[0]);
    assertThat(second.get(0)[0]).isSameAs(first.get(0)[0]);
    assertThat(INVOCATIONS.get()[0]).isEqualTo(1);
  }

  private static RexExpression literal(int value) {
    return new RexExpression.Literal(ColumnDataType.INT, value);
  }

  private static FunctionOperand operand(String name, ColumnDataType resultType, List<RexExpression> arguments) {
    return new FunctionOperand(new RexExpression.FunctionCall(resultType, name, arguments), INPUT_SCHEMA);
  }

  @ScalarFunction(nullableParameters = true)
  public static Integer operandCacheIdentity(Integer value) {
    INVOCATIONS.get()[0]++;
    if (value != null && value < 0) {
      throw new IllegalArgumentException("negative value: " + value);
    }
    return value;
  }

  @ScalarFunction
  public static int[] operandCacheArray(int value) {
    INVOCATIONS.get()[0]++;
    return new int[]{value};
  }

  @ScalarFunction(isVarArg = true)
  public static int operandCacheVarargs(Object... values) {
    INVOCATIONS.get()[0]++;
    return (Integer) values[0] + (Integer) values[1];
  }

  @ScalarFunction
  public static int operandCacheZeroArgs() {
    INVOCATIONS.get()[0]++;
    return 7;
  }

  @ScalarFunction(volatility = FunctionVolatility.STABLE)
  public static int operandCacheStable(int value) {
    INVOCATIONS.get()[0]++;
    return value;
  }

  @ScalarFunction(volatility = FunctionVolatility.VOLATILE)
  public static int operandCacheVolatile() {
    return ++INVOCATIONS.get()[0];
  }

  /// Registers an immutable function that opts out of planner folding, independently of the legacy annotation hint.
  @ScalarFunction
  public static class NonFoldableFunction extends FunctionRegistry.ArgumentCountBasedScalarFunction {
    public NonFoldableFunction()
        throws NoSuchMethodException {
      super("operandCacheNonFoldable", Map.of(1,
          new FunctionInfo(FunctionOperandTest.class.getMethod("operandCacheIdentity", Integer.class),
              FunctionOperandTest.class, true, false, FunctionVolatility.IMMUTABLE)));
    }
  }
}
