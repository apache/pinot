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
package org.apache.pinot.query.runtime.operator.utils;

import java.math.BigDecimal;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


/// Verifies identity conversion and numeric coercions at the single-stage to multi-stage boundary.
public class TypeUtilsTest {
  @DataProvider(name = "numericValues")
  public Object[][] numericValues() {
    return new Object[][]{
        {Integer.valueOf(1024)}, {Long.valueOf(9007199254740993L)}, {Float.valueOf(-0.0f)},
        {Double.valueOf(-0.0d)}, {Float.intBitsToFloat(0x7fc00001)},
        {Double.longBitsToDouble(0x7ff8000000000001L)}, {Double.POSITIVE_INFINITY},
        {Double.NEGATIVE_INFINITY}, {Double.MIN_VALUE}, {new BigDecimal("123456789.125")},
        {Byte.valueOf((byte) -1)}, {Short.valueOf((short) 1024)}
    };
  }

  @Test(dataProvider = "numericValues")
  public void testNumericConversions(Number value) {
    Object converted = TypeUtils.convert(value, ColumnDataType.INT);
    assertThat(converted).isEqualTo(value.intValue());
    if (value instanceof Integer) {
      assertThat(converted).isSameAs(value);
    }
    converted = TypeUtils.convert(value, ColumnDataType.LONG);
    assertThat(converted).isEqualTo(value.longValue());
    if (value instanceof Long) {
      assertThat(converted).isSameAs(value);
    }
    converted = TypeUtils.convert(value, ColumnDataType.FLOAT);
    assertThat(Float.floatToRawIntBits((Float) converted)).isEqualTo(Float.floatToRawIntBits(value.floatValue()));
    if (value instanceof Float) {
      assertThat(converted).isSameAs(value);
    }
    converted = TypeUtils.convert(value, ColumnDataType.DOUBLE);
    assertThat(Double.doubleToRawLongBits((Double) converted))
        .isEqualTo(Double.doubleToRawLongBits(value.doubleValue()));
    if (value instanceof Double) {
      assertThat(converted).isSameAs(value);
    }
  }

  @Test
  public void testConvertRowWithNullAndMixedTypes() {
    Object[] row = {Integer.valueOf(1024), Double.valueOf(-0.0d), null, Long.valueOf(9007199254740993L),
        Double.valueOf(9.75d), Integer.valueOf(1024)};
    Object[] original = row.clone();
    TypeUtils.convertRow(row, new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.DOUBLE, ColumnDataType.FLOAT,
        ColumnDataType.LONG, ColumnDataType.INT, ColumnDataType.DOUBLE});
    assertThat(row[0]).isSameAs(original[0]);
    assertThat(row[1]).isSameAs(original[1]);
    assertThat(row[2]).isNull();
    assertThat(row[3]).isSameAs(original[3]);
    assertThat(row[4]).isEqualTo(9);
    assertThat(row[5]).isEqualTo(1024d);
    for (ColumnDataType type : new ColumnDataType[]{ColumnDataType.INT, ColumnDataType.LONG, ColumnDataType.FLOAT,
        ColumnDataType.DOUBLE}) {
      assertThatThrownBy(() -> TypeUtils.convert(null, type))
          .isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  public void testNumericArrayKeepsItsType() {
    int[] intArray = {1, 2};
    assertThat(TypeUtils.convert(intArray, ColumnDataType.INT_ARRAY)).isSameAs(intArray);
    double[] doubleArray = {1.5, 2.5};
    assertThat(TypeUtils.convert(doubleArray, ColumnDataType.DOUBLE_ARRAY)).isSameAs(doubleArray);
  }

  /// The single-stage engine can compute another element type than the one the multi-stage planner inferred, for
  /// example a `double[]` from `generateArray(intCol, intCol + 1)`, whose `plus` returns DOUBLE.
  @Test
  public void testNumericArrayConvertsToTheStoredType() {
    assertThat(TypeUtils.convert(new double[]{1, 2}, ColumnDataType.INT_ARRAY)).isEqualTo(new int[]{1, 2});
    assertThat(TypeUtils.convert(new double[]{1, 2}, ColumnDataType.LONG_ARRAY)).isEqualTo(new long[]{1, 2});
    assertThat(TypeUtils.convert(new int[]{1, 2}, ColumnDataType.LONG_ARRAY)).isEqualTo(new long[]{1, 2});
    assertThat(TypeUtils.convert(new long[]{1, 2}, ColumnDataType.INT_ARRAY)).isEqualTo(new int[]{1, 2});
    assertThat(TypeUtils.convert(new int[]{1, 2}, ColumnDataType.FLOAT_ARRAY)).isEqualTo(new float[]{1, 2});
    assertThat(TypeUtils.convert(new float[]{1.5f}, ColumnDataType.DOUBLE_ARRAY)).isEqualTo(new double[]{1.5});
    assertThat(TypeUtils.convert(new long[]{1L << 40}, ColumnDataType.DOUBLE_ARRAY)).isEqualTo(new double[]{1L << 40});
  }
}
