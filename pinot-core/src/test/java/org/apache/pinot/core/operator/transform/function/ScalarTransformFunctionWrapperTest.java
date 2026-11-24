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

import com.google.common.collect.Maps;
import it.unimi.dsi.fastutil.ints.IntLinkedOpenHashSet;
import it.unimi.dsi.fastutil.objects.ObjectLinkedOpenHashSet;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.text.Normalizer;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.function.IntToLongFunction;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.scalar.ArithmeticFunctions;
import org.apache.pinot.common.function.scalar.IpAddressFunctions;
import org.apache.pinot.common.function.scalar.StringFunctions;
import org.apache.pinot.common.function.scalar.uuid.UuidToStringScalarFunction;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.spi.annotations.ScalarFunction;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.ArrayCopyUtils;
import org.apache.pinot.spi.utils.BigDecimalUtils;
import org.apache.pinot.spi.utils.CommonConstants.NullValuePlaceHolder;
import org.apache.pinot.spi.utils.UuidUtils;
import org.roaringbitmap.RoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class ScalarTransformFunctionWrapperTest extends BaseTransformFunctionTest {

  @Test
  public void testPrimitiveBitwiseFunctions() {
    assertBitwise("bitAnd(33, intSVNull)", DataType.INT, i -> 33 & _intSVValues[i]);
    assertBitwise("bit_or(intSVNull, longSV)", DataType.LONG, i -> _intSVValues[i] | _longSVValues[i]);
    assertBitwise("bitXor(longSV, intSVNull < 0)", DataType.LONG,
        i -> _longSVValues[i] ^ (_intSVValues[i] < 0 ? 1 : 0));
    assertBitwise("bitAnd(TRUE, intSVNull < 0)", DataType.INT, i -> _intSVValues[i] < 0 ? 1 : 0);
    assertBitwise("bitNot(intSVNull < 0)", DataType.INT, i -> _intSVValues[i] < 0 ? -2 : -1);
    assertBitwise("bitShiftLeft(intSVNull, longSV)", DataType.INT, i -> _intSVValues[i] << _longSVValues[i]);
    assertBitwise("bitShiftRight(longSV, intSVNull)", DataType.LONG, i -> _longSVValues[i] >> _intSVValues[i]);
    assertBitwise("bitShiftRightLogical(intSVNull, 33)", DataType.INT, i -> _intSVValues[i] >>> 1);
    assertBitwise("bitMask(bitAnd(intSVNull, 63))", DataType.LONG, i -> 1L << (_intSVValues[i] & 63));
    assertBitwise("extractBit(longSV, bitAnd(intSVNull, 63))", DataType.INT,
        i -> (_longSVValues[i] >>> (_intSVValues[i] & 63)) & 1);
    assertBitwise("bitExtract(intSVNull, 4294967296)", DataType.INT, i -> 0);
    assertBitwise("bitCount(intSVNull)", DataType.INT, i -> Long.bitCount(_intSVValues[i]));
  }

  private void assertBitwise(String sql, DataType type, IntToLongFunction expected) {
    TransformFunction function = TransformFunctionFactory.getNullHandlingEnabled(
        RequestContextUtils.getExpression(sql), _dataSourceMap);
    assertTrue(function instanceof BitwiseTransformFunction, sql);
    assertEquals(function.getResultMetadata().getDataType(), type, sql);
    RoaringBitmap nulls = function.getNullBitmap(_projectionBlock);
    long[] values = function.transformToLongValuesSV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      assertEquals(nulls.contains(i), isNullRow(i), sql);
      if (!isNullRow(i)) {
        assertEquals(values[i], expected.applyAsLong(i), sql);
      }
    }
  }

  @Test
  public void testStringLowerTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("lower(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "lower");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].toLowerCase();
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testGenerateArrayOnColumnsTransformFunction() {
    // GenerateArrayTransformFunction takes only literals, so a call on columns must use the scalar function.
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("generateArray(%s, %s, 1)", INT_SV_COLUMN, INT_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    int[][] expectedIntValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedIntValues[i] = new int[]{_intSVValues[i]};
    }
    testTransformFunctionMV(transformFunction, expectedIntValues);

    expression =
        RequestContextUtils.getExpression(String.format("generateArray(%s, %s)", LONG_SV_COLUMN, LONG_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.LONG);
    long[][] expectedLongValues = new long[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedLongValues[i] = new long[]{_longSVValues[i]};
    }
    testTransformFunctionMV(transformFunction, expectedLongValues);
  }

  @Test
  public void testStringUpperTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("UPPER(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "upper");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].toUpperCase();
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringReverseTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("rEvErSe(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "reverse");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new StringBuilder(_stringAlphaNumericSVValues[i]).reverse().toString();
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringSubStrTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("sub_str(%s, 0, 2)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "substr");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].substring(0, 2);
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("substr(%s, '2', '-1')", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "substr");
    expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].substring(2);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringConcatTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("concat(%s, %s, '-')", STRING_ALPHANUM_SV_COLUMN, STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "concat");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i] + "-" + _stringAlphaNumericSVValues[i];
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringReplaceTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("replace(%s, 'A', 'B')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "replace");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Strings.CS.replace(_stringAlphaNumericSVValues[i], "A", "B");
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringPadTransformFunction() {
    int padLength = 50;
    String padString = "#";
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("lpad(%s, %d, '%s')", STRING_ALPHANUM_SV_COLUMN, padLength, padString));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "lpad");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.leftPad(_stringAlphaNumericSVValues[i], padLength, padString);
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(
        String.format("rpad(%s, %d, '%s')", STRING_ALPHANUM_SV_COLUMN, padLength, padString));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "rpad");
    expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.rightPad(_stringAlphaNumericSVValues[i], padLength, padString);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringTrimTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("ltrim(lpad(%s, 50, ' '))", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ltrim");
    testTransformFunction(transformFunction, _stringAlphaNumericSVValues);

    expression =
        RequestContextUtils.getExpression(String.format("rtrim(rpad(%s, 50, ' '))", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "rtrim");
    testTransformFunction(transformFunction, _stringAlphaNumericSVValues);

    expression = RequestContextUtils.getExpression(
        String.format("trim(rpad(lpad(%s, 50, ' '), 100, ' '))", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "trim");
    testTransformFunction(transformFunction, _stringAlphaNumericSVValues);

    expression = RequestContextUtils.getExpression(
        String.format("trim(leading ' _&|' from lpad(%s, 10, '& |_'))", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "trim");
    testTransformFunction(transformFunction, _stringAlphaNumericSVValues);
  }

  @Test
  public void testShaTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(String.format("sha(%s)", BYTES_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "sha");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = DigestUtils.shaHex(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSha256TransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(String.format("sha256(%s)", BYTES_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "sha256");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = DigestUtils.sha256Hex(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSha512TransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(String.format("sha512(%s)", BYTES_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "sha512");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = DigestUtils.sha512Hex(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testMd5TransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(String.format("md5(%s)", BYTES_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "md5");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = DigestUtils.md5Hex(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIsNullOperator() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("%s IS NULL", BIG_DECIMAL_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof IsNullTransformFunction);
    assertEquals(transformFunction.getName(), "is_null");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = (_bigDecimalSVValues[i] == null) ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringContainsTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("contains(%s, 'a')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "contains");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.BOOLEAN);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].contains("a") ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringSplitTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("split(%s, 'ab')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "split");
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.splitByWholeSeparator(_stringAlphaNumericSVValues[i], "ab");
    }
    testTransformFunctionMV(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(
        String.format("split(%s, 'ab', %s)", STRING_ALPHANUM_SV_COLUMN, INT_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "split");
    expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.splitByWholeSeparator(_stringAlphaNumericSVValues[i], "ab", _intSVValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testStringSplitPartTransformFunction() {
    int index = 1;
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("split_part(%s, 'ab', %d)", STRING_ALPHANUM_SV_COLUMN, index));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "splitPart");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      String[] splitString = StringUtils.splitByWholeSeparator(_stringAlphaNumericSVValues[i], "ab");
      if (splitString.length > index) {
        expectedValues[i] = splitString[index];
      } else {
        expectedValues[i] = "null";
      }
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringRepeatTransformFunction() {
    int timesToRepeat = 21;
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("repeat(%s, %d)", STRING_ALPHANUM_SV_COLUMN, timesToRepeat));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "repeat");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.repeat(_stringAlphaNumericSVValues[i], timesToRepeat);
    }
    testTransformFunction(transformFunction, expectedValues);

    String separator = "::";
    expression = RequestContextUtils.getExpression(
        String.format("repeat(%s, '%s', %d)", STRING_ALPHANUM_SV_COLUMN, separator, timesToRepeat));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "repeat");
    expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.repeat(_stringAlphaNumericSVValues[i], separator, timesToRepeat);
    }
    testTransformFunction(transformFunction, expectedValues);

    timesToRepeat = -1;
    expression = RequestContextUtils.getExpression(
        String.format("repeat(%s, '%s', %d)", STRING_ALPHANUM_SV_COLUMN, separator, timesToRepeat));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "repeat");
    expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = "";
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringHammingDistanceTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("hamming_distance(%s, %s)", STRING_ALPHANUM_SV_COLUMN, STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "hammingDistance");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      int distance = 0;
      for (int j = 0; j < _stringAlphaNumericSVValues[i].length(); j++) {
        if (_stringAlphaNumericSVValues[i].charAt(j) != _stringAlphaNumericSVValues[i].charAt(j)) {
          distance++;
        }
      }
      expectedValues[i] = distance;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringToUTFTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("to_utf8(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "toUtf8");
    byte[][] expectedValues = new byte[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringAlphaNumericSVValues[i].getBytes(StandardCharsets.UTF_8);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringStrPositionTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("str_pos(%s, 'A')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "strpos");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.indexOf(_stringAlphaNumericSVValues[i], 'A');
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("str_r_pos(%s, 'A')", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "strrpos");
    expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.lastIndexOf(_stringAlphaNumericSVValues[i], 'A');
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("str_r_pos(%s, 'A', 1)", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "strrpos");
    expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.lastIndexOf(_stringAlphaNumericSVValues[i], 'A', 1);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringStartsWithTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("starts_with(%s, 'A')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "startsWith");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.startsWith(_stringAlphaNumericSVValues[i], "A") ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringEndsWithTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("ends_with(%s, 'A')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "endsWith");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringUtils.endsWith(_stringAlphaNumericSVValues[i], "A") ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStringNormalizeTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("normalize(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "normalize");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Normalizer.normalize(_stringAlphaNumericSVValues[i], Normalizer.Form.NFC);
    }
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression(String.format("normalize(%s, 'NFC')", STRING_ALPHANUM_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "normalize");
    expectedValues = new String[NUM_ROWS];
    Normalizer.Form targetForm = Normalizer.Form.valueOf("NFC");
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Normalizer.normalize(_stringAlphaNumericSVValues[i], targetForm);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayReverseIntTransformFunction() {
    {
      ExpressionContext expression =
          RequestContextUtils.getExpression(String.format("array_reverse_int(%s)", INT_MV_COLUMN));
      TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
      assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
      assertEquals(transformFunction.getName(), "arrayReverseInt");
      assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
      assertFalse(transformFunction.getResultMetadata().isSingleValue());
      int[][] expectedValues = new int[NUM_ROWS][];
      for (int i = 0; i < NUM_ROWS; i++) {
        expectedValues[i] = _intMVValues[i].clone();
        ArrayUtils.reverse(expectedValues[i]);
      }
      testTransformFunctionMV(transformFunction, expectedValues);
    }
    {
      ExpressionContext expression =
          RequestContextUtils.getExpression(String.format("array_reverse_int(%s)", LONG_MV_COLUMN));
      TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
      assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
      assertEquals(transformFunction.getName(), "arrayReverseInt");
      assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
      assertFalse(transformFunction.getResultMetadata().isSingleValue());
      int[][] expectedValues = new int[NUM_ROWS][];
      for (int i = 0; i < NUM_ROWS; i++) {
        expectedValues[i] = new int[_longMVValues[i].length];
        ArrayCopyUtils.copy(_longMVValues[i], expectedValues[i], _longMVValues[i].length);
        ArrayUtils.reverse(expectedValues[i]);
      }
      testTransformFunctionMV(transformFunction, expectedValues);
    }
  }

  @Test
  public void testArrayReverseStringTransformFunction() {
    {
      ExpressionContext expression =
          RequestContextUtils.getExpression(String.format("array_reverse_string(%s)", STRING_MV_COLUMN));
      TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
      assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
      assertEquals(transformFunction.getName(), "arrayReverseString");
      assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
      assertFalse(transformFunction.getResultMetadata().isSingleValue());
      String[][] expectedValues = new String[NUM_ROWS][];
      for (int i = 0; i < NUM_ROWS; i++) {
        expectedValues[i] = _stringMVValues[i].clone();
        ArrayUtils.reverse(expectedValues[i]);
      }
      testTransformFunctionMV(transformFunction, expectedValues);
    }
    {
      ExpressionContext expression =
          RequestContextUtils.getExpression(String.format("array_reverse_string(%s)", INT_MV_COLUMN));
      TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
      assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
      assertEquals(transformFunction.getName(), "arrayReverseString");
      assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
      assertFalse(transformFunction.getResultMetadata().isSingleValue());
      String[][] expectedValues = new String[NUM_ROWS][];
      for (int i = 0; i < NUM_ROWS; i++) {
        expectedValues[i] = new String[_intMVValues[i].length];
        ArrayCopyUtils.copy(_intMVValues[i], expectedValues[i], _longMVValues[i].length);
        ArrayUtils.reverse(expectedValues[i]);
      }
      testTransformFunctionMV(transformFunction, expectedValues);
    }
  }

  @Test
  public void testArraySortIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_sort_int(%s)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arraySortInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _intMVValues[i].clone();
      Arrays.sort(expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArraySortStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_sort_string(%s)", STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arraySortString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringMVValues[i].clone();
      Arrays.sort(expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_index_of_int(%s, 2)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayIndexOfInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = ArrayUtils.indexOf(_intMVValues[i], 2);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_index_of_string(%s, 'a')", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayIndexOfString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = ArrayUtils.indexOf(_intMVValues[i], 'a');
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayContainsIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_contains_int(%s, 2)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayContainsInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.BOOLEAN);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = ArrayUtils.contains(_intMVValues[i], 2) ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayContainsStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_contains_string(%s, 'a')", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayContainsString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.BOOLEAN);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = ArrayUtils.contains(_intMVValues[i], 'a') ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArraySliceIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_slice_int(%s, 1, 3)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arraySliceInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _intMVValues[i].clone();
      expectedValues[i] = Arrays.copyOfRange(expectedValues[i], 1, 3);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArraySliceStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_slice_string(%s, 1, 2)", STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arraySliceString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringMVValues[i].clone();
      expectedValues[i] = Arrays.copyOfRange(expectedValues[i], 1, 2);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArraySliceLongTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_slice_long(%s, 1, 3)", LONG_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arraySliceLong");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.LONG);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    long[][] expectedValues = new long[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Arrays.copyOfRange(_longMVValues[i], 1, 3);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayDistinctIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_distinct_int(%s)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayDistinctInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new IntLinkedOpenHashSet(_intMVValues[i]).toIntArray();
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayDistinctStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_distinct_string(%s)", STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayDistinctString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new ObjectLinkedOpenHashSet<>(_stringMVValues[i]).toArray(new String[0]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayRemoveIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_remove_int(%s, 2)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayRemoveInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _intMVValues[i].clone();
      expectedValues[i] = ArrayUtils.removeElement(expectedValues[i], 2);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayRemoveStringTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_remove_string(%s, 2)", STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayRemoveString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringMVValues[i].clone();
      expectedValues[i] = ArrayUtils.removeElement(expectedValues[i], 2);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayUnionIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_union_int(%s, %s)", INT_MV_COLUMN, INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayUnionInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new IntLinkedOpenHashSet(_intMVValues[i]).toIntArray();
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testUnionStringTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_union_string(%s, %s)", STRING_MV_COLUMN, STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayUnionString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new ObjectLinkedOpenHashSet<>(_stringMVValues[i]).toArray(new String[0]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayConcatIntTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_concat_int(%s, %s)", INT_MV_COLUMN, INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayConcatInt");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _intMVValues[i].clone();
      expectedValues[i] = ArrayUtils.addAll(expectedValues[i], expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayConcatLongTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_concat_long(%s, %s)", LONG_MV_COLUMN, LONG_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayConcatLong");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.LONG);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    long[][] expectedValues = new long[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _longMVValues[i].clone();
      expectedValues[i] = ArrayUtils.addAll(expectedValues[i], expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayConcatFloatTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_concat_float(%s, %s)", FLOAT_MV_COLUMN, FLOAT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayConcatFloat");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.FLOAT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    float[][] expectedValues = new float[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _floatMVValues[i].clone();
      expectedValues[i] = ArrayUtils.addAll(expectedValues[i], expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayConcatDoubleTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_concat_double(%s, %s)", DOUBLE_MV_COLUMN, DOUBLE_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayConcatDouble");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.DOUBLE);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    double[][] expectedValues = new double[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _doubleMVValues[i].clone();
      expectedValues[i] = ArrayUtils.addAll(expectedValues[i], expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testConcatStringTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_concat_string(%s, %s)", STRING_MV_COLUMN, STRING_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "arrayConcatString");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    String[][] expectedValues = new String[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringMVValues[i].clone();
      expectedValues[i] = ArrayUtils.addAll(expectedValues[i], expectedValues[i]);
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayElementAtInt() {
    Random rand = new Random();
    int index = rand.nextInt(MAX_NUM_MULTI_VALUES);
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_element_at_int(%s, %d)", INT_MV_COLUMN, index + 1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _intMVValues[i].length > index ? _intMVValues[i][index] : NullValuePlaceHolder.INT;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayElementAtLong() {
    Random rand = new Random();
    int index = rand.nextInt(MAX_NUM_MULTI_VALUES);
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_element_at_long(%s, %d)", LONG_MV_COLUMN, index + 1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.LONG);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    long[] expectedValues = new long[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _longMVValues[i].length > index ? _longMVValues[i][index] : NullValuePlaceHolder.LONG;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayElementAtFloat() {
    Random rand = new Random();
    int index = rand.nextInt(MAX_NUM_MULTI_VALUES);
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("array_element_at_float(%s, %d)", FLOAT_MV_COLUMN, index + 1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.FLOAT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    float[] expectedValues = new float[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _floatMVValues[i].length > index ? _floatMVValues[i][index] : NullValuePlaceHolder.FLOAT;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayElementAtDouble() {
    Random rand = new Random();
    int index = rand.nextInt(MAX_NUM_MULTI_VALUES);
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_element_at_double(%s, %d)", DOUBLE_MV_COLUMN, index + 1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.DOUBLE);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _doubleMVValues[i].length > index ? _doubleMVValues[i][index] : NullValuePlaceHolder.DOUBLE;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayElementAtString() {
    Random rand = new Random();
    int index = rand.nextInt(MAX_NUM_MULTI_VALUES);
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_element_at_string(%s, %d)", STRING_MV_COLUMN, index + 1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.STRING);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = _stringMVValues[i].length > index ? _stringMVValues[i][index] : NullValuePlaceHolder.STRING;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfAllInt() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_indexes_of_int(%s, 0)", INT_MONO_INCREASING_MV_1));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int[] expectedValue = {0};
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfAllLong() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_indexes_of_long(%s, 1)", LONG_MV_COLUMN_2));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int len = _longMV2Values[i].length;
      int[] expectedValue = new int[len];
      for (int j = 0; j < len; j++) {
        expectedValue[j] = j;
      }
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfAllFloat() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_indexes_of_float(%s, 1.0)", FLOAT_MV_COLUMN_2));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int len = _floatMV2Values[i].length;
      int[] expectedValue = new int[len];
      for (int j = 0; j < len; j++) {
        expectedValue[j] = j;
      }
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfAllDouble() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_indexes_of_double(%s, 1.0)", DOUBLE_MV_COLUMN_2));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int len = _doubleMV2Values[i].length;
      int[] expectedValue = new int[len];
      for (int j = 0; j < len; j++) {
        expectedValue[j] = j;
      }
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testArrayIndexOfAllString() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("array_indexes_of_string(%s, 'a')", STRING_ALPHANUM_MV_COLUMN_2));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int len = _stringAlphaNumericMV2Values[i].length;
      int[] expectedValue = new int[len];
      for (int j = 0; j < len; j++) {
        expectedValue[j] = j;
      }
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testIntersectIndices() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("intersect_indices(%s, %s)", INT_MONO_INCREASING_MV_1, INT_MONO_INCREASING_MV_2));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    int[][] expectedValues = new int[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      int len = _intMonoIncreasingMV1Values[i].length;
      int[] expectedValue = new int[len - 1];
      for (int j = 0; j < expectedValue.length; j++) {
        expectedValue[j] = j + 1;
      }
      expectedValues[i] = expectedValue;
    }
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  @Test
  public void testBase64TransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(String.format("toBase64(%s)", BYTES_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "toBase64");
    String[] expectedStringValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedStringValues[i] = Base64.getEncoder().encodeToString(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedStringValues);

    expression = RequestContextUtils.getExpression(String.format("fromBase64(toBase64(%s))", BYTES_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "fromBase64");
    testTransformFunction(transformFunction, _bytesSVValues);

    expression = RequestContextUtils.getExpression(String.format("base64Encode(%s)", BYTES_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "base64Encode");
    byte[][] expectedBytesValues = new byte[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedBytesValues[i] = Base64.getEncoder().encode(_bytesSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedBytesValues);

    expression = RequestContextUtils.getExpression(String.format("base64Decode(base64Encode(%s))", BYTES_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "base64Decode");
    testTransformFunction(transformFunction, _bytesSVValues);
  }

  @Test
  public void testBigDecimalSerDeTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("bigDecimalToBytes(%s)", BIG_DECIMAL_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "bigDecimalToBytes");
    byte[][] expectedBytesValues = new byte[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedBytesValues[i] = BigDecimalUtils.serialize(_bigDecimalSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedBytesValues);

    expression = RequestContextUtils.getExpression(
        String.format("bytesToBigDecimal(bigDecimalToBytes(%s))", BIG_DECIMAL_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "bytesToBigDecimal");
    testTransformFunction(transformFunction, _bigDecimalSVValues);
  }

  @Test
  public void testRandTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("rand()");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "rand");
    double[] firstValues = Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    for (double value : firstValues) {
      assertTrue(value >= 0d && value < 1d, "rand() should return values in [0, 1)");
    }
    double[] secondValues = Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    assertFalse(Arrays.equals(firstValues, secondValues),
        "rand() should yield non-deterministic results across evaluations");
  }

  @Test
  public void testRandWithSeedTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("rand(42)");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "rand");
    double[] firstValues = Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    double[] secondValues = Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    assertTrue(Arrays.equals(firstValues, secondValues), "rand(seed) should be deterministic");
    double literalExpected = ArithmeticFunctions.rand(42L);
    for (double value : firstValues) {
      assertTrue(value >= 0d && value < 1d, "rand(seed) should return values in [0, 1)");
      assertEquals(value, literalExpected);
    }

    expression = RequestContextUtils.getExpression(String.format("rand(%s)", INT_SV_COLUMN));
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    double[] columnSeedValues = Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    double[] columnSeedValuesSecond =
        Arrays.copyOf(transformFunction.transformToDoubleValuesSV(_projectionBlock), NUM_ROWS);
    assertTrue(Arrays.equals(columnSeedValues, columnSeedValuesSecond),
        "rand(seedColumn) should be deterministic per seed");
    boolean hasVariance = false;
    for (int i = 1; i < NUM_ROWS; i++) {
      if (Double.compare(columnSeedValues[i], columnSeedValues[0]) != 0) {
        hasVariance = true;
        break;
      }
    }
    assertTrue(hasVariance, "rand(seedColumn) should produce varied outputs when seeds differ");
    for (double value : columnSeedValues) {
      assertTrue(value >= 0d && value < 1d, "rand(seedColumn) should return values in [0, 1)");
    }
  }

  @Test
  public void testUuidToStringTransformFunction()
      throws NoSuchMethodException {
    byte[][] uuidValues = new byte[NUM_ROWS][];
    String[] uuidStrings = new String[NUM_ROWS];
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      UUID uuid = new UUID(i, i + 1L);
      uuidValues[i] = UuidUtils.toBytes(uuid);
      uuidStrings[i] = uuid.toString().toUpperCase();
      expectedValues[i] = uuid.toString();
    }

    ScalarTransformFunctionWrapper uuidTransform =
        new ScalarTransformFunctionWrapper(FunctionInfo.fromMethod(
            UuidToStringScalarFunction.class.getDeclaredMethod("uuidToString", UUID.class)));
    StaticUuidTransformFunction uuidTransformFunction = new StaticUuidTransformFunction(uuidValues);
    uuidTransformFunction.init(List.of(), Map.of());
    uuidTransform.init(List.of(uuidTransformFunction), Map.of());

    ScalarTransformFunctionWrapper bytesTransform =
        new ScalarTransformFunctionWrapper(FunctionInfo.fromMethod(
            UuidToStringScalarFunction.class.getDeclaredMethod("uuidToString", byte[].class)));
    StaticBytesTransformFunction bytesTransformFunction = new StaticBytesTransformFunction(uuidValues);
    bytesTransformFunction.init(List.of(), Map.of());
    bytesTransform.init(List.of(bytesTransformFunction), Map.of());

    ScalarTransformFunctionWrapper stringTransform =
        new ScalarTransformFunctionWrapper(FunctionInfo.fromMethod(
            UuidToStringScalarFunction.class.getDeclaredMethod("uuidToString", String.class)));
    StaticStringTransformFunction stringTransformFunction = new StaticStringTransformFunction(uuidStrings);
    stringTransformFunction.init(List.of(), Map.of());
    stringTransform.init(List.of(stringTransformFunction), Map.of());

    assertEquals(uuidTransform.getName(), "uuidToString");
    testTransformFunction(uuidTransform, expectedValues);
    testTransformFunction(bytesTransform, expectedValues);
    testTransformFunction(stringTransform, expectedValues);
  }

  @Test
  public void testStringLowerTransformFunctionNullLiteral() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("lower(null)");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "lower");
    String[] expectedValues = new String[NUM_ROWS];
    RoaringBitmap bitmap = new RoaringBitmap();
    bitmap.add(0L, NUM_ROWS);
    testTransformFunctionWithNull(transformFunction, expectedValues, bitmap);
  }

  @Test
  public void testStringLowerTransformFunctionNullColumn() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("lower(%s)", STRING_ALPHANUM_NULL_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "lower");
    String[] expectedValues = new String[NUM_ROWS];
    RoaringBitmap bitmap = new RoaringBitmap();
    for (int i = 0; i < NUM_ROWS; i++) {
      if (isNullRow(i)) {
        bitmap.add(i);
      } else {
        expectedValues[i] = _stringAlphaNumericSVValues[i].toLowerCase();
      }
    }
    testTransformFunctionWithNull(transformFunction, expectedValues, bitmap);
  }

  @Test
  public void testNullArgumentsWithNullHandling() {
    String expression = String.format("prefixesWithPrefix(%s, 3, %s)", STRING_SV_COLUMN, STRING_SV_NULL_COLUMN);
    TransformFunction transformFunction = getTransformFunctionWithNullHandling(expression);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertNull(transformFunction.getNullBitmap(_projectionBlock));
    String[][] values = transformFunction.transformToStringValuesMV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      String prefix = isNullRow(i) ? null : _stringSVValues[i];
      assertEquals(values[i], StringFunctions.prefixesWithPrefix(_stringSVValues[i], 3, prefix));
    }

    // Without null handling, a null argument makes the row null
    transformFunction = TransformFunctionFactory.get(RequestContextUtils.getExpression(expression), _dataSourceMap);
    assertEquals(transformFunction.getNullBitmap(_projectionBlock), getNullRows());
  }

  @Test
  public void testNullLiteralArgumentWithNullHandling() {
    TransformFunction transformFunction =
        getTransformFunctionWithNullHandling(String.format("prefixesWithPrefix(%s, 3, null)", STRING_SV_COLUMN));
    assertNull(transformFunction.getNullBitmap(_projectionBlock));
    String[][] values = transformFunction.transformToStringValuesMV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      assertEquals(values[i], StringFunctions.prefixes(_stringSVValues[i], 3));
    }
  }

  @Test
  public void testNullResultsWithNullHandling() {
    TransformFunction transformFunction =
        getTransformFunctionWithNullHandling(String.format("prefixesWithPrefix(%s, 3, '^')", STRING_SV_NULL_COLUMN));
    String[][] values = transformFunction.transformToStringValuesMV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      String[] expectedValues = isNullRow(i) ? NullValuePlaceHolder.STRING_ARRAY
          : StringFunctions.prefixesWithPrefix(_stringSVValues[i], 3, "^");
      assertEquals(values[i], expectedValues);
    }
    assertEquals(transformFunction.getNullBitmap(_projectionBlock), getNullRows());
  }

  private TransformFunction getTransformFunctionWithNullHandling(String expression) {
    Map<String, ColumnContext> columnContextMap = Maps.newHashMapWithExpectedSize(_dataSourceMap.size());
    _dataSourceMap.forEach(
        (column, dataSource) -> columnContextMap.put(column, ColumnContext.fromDataSource(dataSource)));
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SET enableNullHandling=true; SELECT * FROM testTable");
    return TransformFunctionFactory.get(RequestContextUtils.getExpression(expression), columnContextMap, queryContext);
  }

  private RoaringBitmap getNullRows() {
    RoaringBitmap nullRows = new RoaringBitmap();
    for (int i = 0; i < NUM_ROWS; i++) {
      if (isNullRow(i)) {
        nullRows.add(i);
      }
    }
    return nullRows;
  }

  @Test
  public void testCbrtTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("cbrt(%s)", DOUBLE_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "cbrt");
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Math.cbrt(_doubleSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testExp2TransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("exp2(%s)", DOUBLE_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "exp2");
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Math.pow(2, _doubleSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testExp10TransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("exp10(%s)", DOUBLE_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "exp10");
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Math.pow(10, _doubleSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testLog1pTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("log1p(%s)", DOUBLE_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "log1p");
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Math.log1p(_doubleSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSigmoidTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("sigmoid(%s)", DOUBLE_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "sigmoid");
    double[] expectedValues = new double[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = 1.0 / (1.0 + Math.exp(-_doubleSVValues[i]));
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testPiTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("pi()");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "pi");
    double[] expectedValues = new double[NUM_ROWS];
    Arrays.fill(expectedValues, Math.PI);
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testETransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("e()");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "e");
    double[] expectedValues = new double[NUM_ROWS];
    Arrays.fill(expectedValues, Math.E);
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testBitCountTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("bitCount(%s)", LONG_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof BitwiseTransformFunction);
    assertEquals(transformFunction.getName(), "bitCount");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = Long.bitCount(_longSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  // --- IP Address Functions ---

  @Test
  public void testIsIPv4StringTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("isIPv4String('192.168.1.1')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "isIPv4String");
    int[] expectedValues = new int[NUM_ROWS];
    Arrays.fill(expectedValues, 1);
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression("isIPv4String('::1')");
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    int[] expectedFalse = new int[NUM_ROWS];
    Arrays.fill(expectedFalse, 0);
    testTransformFunction(transformFunction, expectedFalse);
  }

  @Test
  public void testIsIPv6StringTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("isIPv6String('::1')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "isIPv6String");
    int[] expectedValues = new int[NUM_ROWS];
    Arrays.fill(expectedValues, 1);
    testTransformFunction(transformFunction, expectedValues);

    expression = RequestContextUtils.getExpression("isIPv6String('192.168.1.1')");
    transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    int[] expectedFalse = new int[NUM_ROWS];
    Arrays.fill(expectedFalse, 0);
    testTransformFunction(transformFunction, expectedFalse);
  }

  @Test
  public void testIpv4ToLongTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("ipv4ToLong('192.168.1.1')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipv4ToLong");
    long[] expectedValues = new long[NUM_ROWS];
    Arrays.fill(expectedValues, IpAddressFunctions.ipv4ToLong("192.168.1.1"));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testLongToIpv4TransformFunction() {
    long ipLong = IpAddressFunctions.ipv4ToLong("10.0.0.1");
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("longToIpv4(%d)", ipLong));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "longToIpv4");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, "10.0.0.1");
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpv4ToIpv6TransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("ipv4ToIpv6('192.168.1.1')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipv4ToIpv6");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, IpAddressFunctions.ipv4ToIpv6("192.168.1.1"));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpPrefixTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("ipPrefix('192.168.1.100', 24)");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipPrefix");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, IpAddressFunctions.ipPrefix("192.168.1.100", 24));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIsSubnetOfTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("isSubnetOf('192.168.1.0/24', '192.168.1.100')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "isSubnetOf");
    int[] expectedValues = new int[NUM_ROWS];
    Arrays.fill(expectedValues, 1);
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpSubnetMinTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("ipSubnetMin('10.1.2.0/24')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipSubnetMin");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, IpAddressFunctions.ipSubnetMin("10.1.2.0/24"));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpSubnetMaxTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("ipSubnetMax('10.1.2.0/24')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipSubnetMax");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, IpAddressFunctions.ipSubnetMax("10.1.2.0/24"));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpv6ToBytesTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("ipv6ToBytes('2001:db8::1')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipv6ToBytes");
    byte[][] expectedValues = new byte[NUM_ROWS][];
    Arrays.fill(expectedValues, IpAddressFunctions.ipv6ToBytes("2001:db8::1"));
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testBytesToIpv6TransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("bytesToIpv6(ipv6ToBytes('2001:db8::1'))");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "bytesToIpv6");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, "2001:db8::1");
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIpv4CIDRToRangeTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression("ipv4CIDRToRange('192.168.1.0/24')");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ipv4CIDRToRange");
    String[][] expectedValues = new String[NUM_ROWS][];
    Arrays.fill(expectedValues, new String[]{"192.168.1.0", "192.168.1.255"});
    testTransformFunctionMV(transformFunction, expectedValues);
  }

  // --- String Functions ---

  @Test
  public void testAsciiTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("ascii(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "ascii");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.ascii(_stringAlphaNumericSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSpaceTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression("space(5)");
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "space");
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, "     ");
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSubstringIndexTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("substringIndex(%s, 'a', 1)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "substringIndex");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.substringIndex(_stringAlphaNumericSVValues[i], "a", 1);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testFirstLineTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("firstLine(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "firstLine");
    String[] expectedValues = new String[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.firstLine(_stringAlphaNumericSVValues[i]);
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testStartsWithCaseInsensitiveTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("startsWithCaseInsensitive(%s, 'A')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "startsWithCaseInsensitive");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.startsWithCaseInsensitive(
          _stringAlphaNumericSVValues[i], "A") ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testEndsWithCaseInsensitiveTransformFunction() {
    ExpressionContext expression = RequestContextUtils.getExpression(
        String.format("endsWithCaseInsensitive(%s, 'Z')", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "endsWithCaseInsensitive");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.endsWithCaseInsensitive(
          _stringAlphaNumericSVValues[i], "Z") ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testIsValidASCIITransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("isValidASCII(%s)", STRING_ALPHANUM_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "isValidASCII");
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = StringFunctions.isValidASCII(_stringAlphaNumericSVValues[i]) ? 1 : 0;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  // Test-only scalar functions registered via FunctionRegistry's reflection scan (the test class is
  // in a `.function.` package, matching the scan regex). They exist solely to exercise the
  // `PRIMITIVE_BOOLEAN_ARRAY` and `TIMESTAMP_ARRAY` dispatch cases in
  // ScalarTransformFunctionWrapper.getNonLiteralValues — no production scalar function in OSS Pinot
  // currently declares a `boolean[]` or `Timestamp[]` parameter.

  @ScalarFunction
  public static int countTrueBooleans(boolean[] booleans) {
    int count = 0;
    for (boolean b : booleans) {
      if (b) {
        count++;
      }
    }
    return count;
  }

  @ScalarFunction
  public static long sumTimestampMillis(Timestamp[] timestamps) {
    long sum = 0;
    for (Timestamp t : timestamps) {
      sum += t.getTime();
    }
    return sum;
  }

  @ScalarFunction
  public static UUID[] duplicateUuid(UUID uuid) {
    return new UUID[]{uuid, uuid};
  }

  @ScalarFunction
  public static int countUuids(UUID[] uuids) {
    return uuids.length;
  }

  @ScalarFunction
  public static BigDecimal[] duplicateBigDecimal(BigDecimal value) {
    return new BigDecimal[]{value, value};
  }

  @Test
  public void testCountTrueBooleansTransformFunction() {
    // Exercises the PRIMITIVE_BOOLEAN_ARRAY dispatch in getNonLiteralValues: the int MV column is
    // read as int[][] via transformToIntValuesMV, then converted per-row to boolean[][] (intValue
    // == 1 → true) before being passed to countTrueBooleans(boolean[]).
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("countTrueBooleans(%s)", INT_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "countTrueBooleans");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      int count = 0;
      for (int v : _intMVValues[i]) {
        if (v == 1) {
          count++;
        }
      }
      expectedValues[i] = count;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testSumTimestampMillisTransformFunction() {
    // Exercises the TIMESTAMP_ARRAY dispatch in getNonLiteralValues: the long MV column is read as
    // long[][] via transformToLongValuesMV, then converted per-row to Timestamp[][] (new
    // Timestamp(long)) before being passed to sumTimestampMillis(Timestamp[]). Each Timestamp's
    // getTime() returns the original long, so the per-row sum equals the sum of input longs.
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("sumTimestampMillis(%s)", LONG_MV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "sumTimestampMillis");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.LONG);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    long[] expectedValues = new long[NUM_ROWS];
    for (int i = 0; i < NUM_ROWS; i++) {
      long sum = 0;
      for (long v : _longMVValues[i]) {
        sum += v;
      }
      expectedValues[i] = sum;
    }
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testDuplicateUuidTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("duplicateUuid(%s)", UUID_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "duplicateUuid");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.UUID);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    byte[][][] expectedValues = new byte[NUM_ROWS][][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new byte[][]{_uuidSVValues[i], _uuidSVValues[i]};
    }
    byte[][][] actualValues = transformFunction.transformToBytesValuesMV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      assertEquals(actualValues[i], expectedValues[i]);
    }
  }

  @Test
  public void testCountUuidsTransformFunction() {
    // Exercises UUID_ARRAY dispatch in getNonLiteralValues: duplicateUuid returns UUID[] (as BYTES MV),
    // and countUuids receives UUID[].
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("countUuids(duplicateUuid(%s))", UUID_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "countUuids");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.INT);
    assertTrue(transformFunction.getResultMetadata().isSingleValue());
    int[] expectedValues = new int[NUM_ROWS];
    Arrays.fill(expectedValues, 2);
    testTransformFunction(transformFunction, expectedValues);
  }

  @Test
  public void testDuplicateBigDecimalTransformFunction() {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("duplicateBigDecimal(%s)", BIG_DECIMAL_SV_COLUMN));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    assertEquals(transformFunction.getName(), "duplicateBigDecimal");
    assertEquals(transformFunction.getResultMetadata().getDataType(), DataType.BIG_DECIMAL);
    assertFalse(transformFunction.getResultMetadata().isSingleValue());
    BigDecimal[][] expectedValues = new BigDecimal[NUM_ROWS][];
    for (int i = 0; i < NUM_ROWS; i++) {
      expectedValues[i] = new BigDecimal[]{_bigDecimalSVValues[i], _bigDecimalSVValues[i]};
    }
    BigDecimal[][] actualValues = transformFunction.transformToBigDecimalValuesMV(_projectionBlock);
    for (int i = 0; i < NUM_ROWS; i++) {
      assertEquals(actualValues[i], expectedValues[i]);
    }
  }

  // Test-only scalar function with an `Object` parameter, registered the same way as the ones above. It returns the
  // Java class of the argument, so the test below can check which class an `Object` parameter receives per type.

  @ScalarFunction
  public static String objectArgumentClass(Object value) {
    return value.getClass().getSimpleName();
  }

  @DataProvider
  public static Object[][] objectArgumentClassDataProvider() {
    // The argument should be the external Java value, the same as ColumnDataType.toExternal() in the multi-stage
    // engine FunctionOperand.
    return new Object[][]{
        {INT_SV_COLUMN, "Integer"},
        {LONG_SV_COLUMN, "Long"},
        {FLOAT_SV_COLUMN, "Float"},
        {DOUBLE_SV_COLUMN, "Double"},
        {BIG_DECIMAL_SV_COLUMN, "BigDecimal"},
        {String.format("CAST(%s AS BOOLEAN)", INT_SV_COLUMN), "Boolean"},
        {TIMESTAMP_COLUMN, "Timestamp"},
        {STRING_SV_COLUMN, "String"},
        {JSON_COLUMN, "String"},
        {BYTES_SV_COLUMN, "byte[]"},
        {UUID_SV_COLUMN, "UUID"},
        {INT_MV_COLUMN, "int[]"},
        {LONG_MV_COLUMN, "long[]"},
        {FLOAT_MV_COLUMN, "float[]"},
        {DOUBLE_MV_COLUMN, "double[]"},
        {String.format("CAST(%s AS BIG_DECIMAL)", INT_MV_COLUMN), "BigDecimal[]"},
        {String.format("CAST(%s AS BOOLEAN)", INT_MV_COLUMN), "boolean[]"},
        {String.format("CAST(%s AS TIMESTAMP)", LONG_MV_COLUMN), "Timestamp[]"},
        {STRING_MV_COLUMN, "String[]"}
    };
  }

  @Test(dataProvider = "objectArgumentClassDataProvider")
  public void testObjectParameter(String argument, String expectedClass) {
    ExpressionContext expression =
        RequestContextUtils.getExpression(String.format("objectArgumentClass(%s)", argument));
    TransformFunction transformFunction = TransformFunctionFactory.get(expression, _dataSourceMap);
    assertTrue(transformFunction instanceof ScalarTransformFunctionWrapper);
    String[] expectedValues = new String[NUM_ROWS];
    Arrays.fill(expectedValues, expectedClass);
    testTransformFunction(transformFunction, expectedValues);
  }
  private static class StaticUuidTransformFunction extends BaseTransformFunction {
    private static final TransformResultMetadata RESULT_METADATA =
        new TransformResultMetadata(DataType.UUID, true, false);
    private final byte[][] _uuidValues;

    private StaticUuidTransformFunction(byte[][] uuidValues) {
      _uuidValues = uuidValues;
    }

    @Override
    public String getName() {
      return "staticUuid";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return RESULT_METADATA;
    }

    @Override
    public byte[][] transformToBytesValuesSV(ValueBlock valueBlock) {
      return _uuidValues;
    }
  }

  private static class StaticBytesTransformFunction extends BaseTransformFunction {
    private static final TransformResultMetadata RESULT_METADATA =
        new TransformResultMetadata(DataType.BYTES, true, false);
    private final byte[][] _values;

    private StaticBytesTransformFunction(byte[][] values) {
      _values = values;
    }

    @Override
    public String getName() {
      return "staticBytes";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return RESULT_METADATA;
    }

    @Override
    public byte[][] transformToBytesValuesSV(ValueBlock valueBlock) {
      return _values;
    }
  }

  private static class StaticStringTransformFunction extends BaseTransformFunction {
    private static final TransformResultMetadata RESULT_METADATA =
        new TransformResultMetadata(DataType.STRING, true, false);
    private final String[] _values;

    private StaticStringTransformFunction(String[] values) {
      _values = values;
    }

    @Override
    public String getName() {
      return "staticString";
    }

    @Override
    public TransformResultMetadata getResultMetadata() {
      return RESULT_METADATA;
    }

    @Override
    public String[] transformToStringValuesSV(ValueBlock valueBlock) {
      return _values;
    }
  }
}
