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
package org.apache.pinot.core.operator.transform.function;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import org.apache.pinot.common.function.TransformFunctionType;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.roaringbitmap.RoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.Test;


public class TruncateDecimalTransformFunctionTest extends BaseTransformFunctionTest {

  @Test
  public void testTruncateDecimalTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("truncate(%s,%s)", INT_SV_COLUMN, LONG_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    Assert.assertEquals(transformFunction.getName(), TruncateDecimalTransformFunction.FUNCTION_NAME);
    double[] expectedValues = new double[NUM_ROWS];

    expression = RequestContextUtils.getExpression(String.format("truncate(%s,2)", DOUBLE_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = truncate(_doubleSVValues[i], 2);
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("truncate(%s, -2)", DOUBLE_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = truncate(_doubleSVValues[i], -2);
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("truncate(%s)", DOUBLE_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = truncate(_doubleSVValues[i], 0);
    }
    testTransformFunction(transformFunction, expectedValues);

    // Regression for signed-zero handling: truncate(value) should match truncate(value, 0).
    expression = RequestContextUtils.getExpression("truncate(-0.4)");
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    Arrays.fill(expectedValues, 0.0d);
    testTransformFunction(transformFunction, expectedValues);

    long positiveZeroBits = Double.doubleToRawLongBits(0.0d);
    double[] actualValues = transformFunction.transformToDoubleValuesSV(_projectionBlock);
    for (double actualValue : actualValues) {
      Assert.assertEquals(Double.doubleToRawLongBits(actualValue), positiveZeroBits);
    }
  }

  @Test
  public void testTruncateNaNAndInfinity() {
    testTruncateNonFinite(
        String.format("truncate((%s - %s) / (%s - %s))", INT_SV_COLUMN, INT_SV_COLUMN, INT_SV_COLUMN, INT_SV_COLUMN),
        Double.NaN);
    testTruncateNonFinite(String.format("truncate(1.0 / (%s - %s))", INT_SV_COLUMN, INT_SV_COLUMN),
        Double.POSITIVE_INFINITY);
    testTruncateNonFinite(String.format("truncate(-1.0 / (%s - %s))", INT_SV_COLUMN, INT_SV_COLUMN),
        Double.NEGATIVE_INFINITY);
  }

  @Test
  public void testTruncateNaNAndInfinityWithScale() {
    String nan = String.format("(%s - %s) / (%s - %s)", INT_SV_COLUMN, INT_SV_COLUMN, INT_SV_COLUMN, INT_SV_COLUMN);
    String positiveInfinity = String.format("1.0 / (%s - %s)", INT_SV_COLUMN, INT_SV_COLUMN);
    String negativeInfinity = String.format("-1.0 / (%s - %s)", INT_SV_COLUMN, INT_SV_COLUMN);
    // literal scale
    testTruncateNonFinite(String.format("truncate(%s, 2)", nan), Double.NaN);
    testTruncateNonFinite(String.format("truncate(%s, 2)", positiveInfinity), Double.POSITIVE_INFINITY);
    testTruncateNonFinite(String.format("truncate(%s, 2)", negativeInfinity), Double.NEGATIVE_INFINITY);
    // scale from a column
    testTruncateNonFinite(String.format("truncate(%s, %s)", nan, INT_SV_COLUMN), Double.NaN);
    testTruncateNonFinite(String.format("truncate(%s, %s)", positiveInfinity, INT_SV_COLUMN),
        Double.POSITIVE_INFINITY);
    testTruncateNonFinite(String.format("truncate(%s, %s)", negativeInfinity, INT_SV_COLUMN),
        Double.NEGATIVE_INFINITY);
  }

  public Double truncate(double a, int b) {
    return BigDecimal.valueOf(a).setScale(b, RoundingMode.DOWN).doubleValue();
  }

  private void testTruncateNonFinite(String expressionString, double expectedValue) {
    ExpressionContext expression = RequestContextUtils.getExpression(expressionString);
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    Assert.assertEquals(transformFunction.getName(), TransformFunctionType.TRUNCATE.getName());
    double[] expectedValues = new double[NUM_ROWS];
    Arrays.fill(expectedValues, expectedValue);
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testTruncateNullLiteral() {
    ExpressionContext expression = RequestContextUtils.getExpression("truncate(null, 1)");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    Assert.assertEquals(transformFunction.getName(), TransformFunctionType.TRUNCATE.getName());
    double[] expectedValues = new double[NUM_ROWS];
    RoaringBitmap roaringBitmap = new RoaringBitmap();
    roaringBitmap.add(0L, NUM_ROWS);
    testTransformFunctionWithNull(transformFunction, expectedValues, roaringBitmap);
  }

  @Test
  public void testTruncateNullColumn() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("truncate(%s, 0)", INT_SV_NULL_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    Assert.assertTrue(transformFunction instanceof TruncateDecimalTransformFunction);
    Assert.assertEquals(transformFunction.getName(), TransformFunctionType.TRUNCATE.getName());
    double[] expectedValues = new double[NUM_ROWS];
    RoaringBitmap roaringBitmap = new RoaringBitmap();
    for (int i = 0; i < NUM_ROWS; i++) {
      if (isNullRow(i)) {
        roaringBitmap.add(i);
      } else {
        expectedValues[i] = _intSVValues[i];
      }
    }
    testTransformFunctionWithNull(transformFunction, expectedValues, roaringBitmap);
  }
}
