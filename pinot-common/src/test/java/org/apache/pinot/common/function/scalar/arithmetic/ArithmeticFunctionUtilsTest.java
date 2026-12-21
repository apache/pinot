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
package org.apache.pinot.common.function.scalar.arithmetic;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.testng.Assert;
import org.testng.annotations.Test;


/// Unit tests for [ArithmeticFunctionUtils#normalizeNumericType], pinning that unsigned integer types
/// (CALCITE-1466, reachable under BABEL as of Calcite 1.41+) normalize to the narrowest signed integral type so the
/// polymorphic arithmetic scalar functions stay integral instead of widening to DOUBLE, and that a fractional DECIMAL
/// that Pinot runs as DOUBLE normalizes to DOUBLE.
public class ArithmeticFunctionUtilsTest {
  private static final RelDataTypeFactory TYPE_FACTORY = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
  // Calcite's default type system caps DECIMAL precision at 19. Raise it, as Pinot's TypeSystem does, so wide decimals
  // keep their precision.
  private static final RelDataTypeFactory WIDE_DECIMAL_TYPE_FACTORY =
      new SqlTypeFactoryImpl(new RelDataTypeSystemImpl() {
        @Override
        public int getMaxPrecision(SqlTypeName typeName) {
          return typeName == SqlTypeName.DECIMAL ? 1000 : super.getMaxPrecision(typeName);
        }
      });

  @Test
  public void testNormalizeNumericTypeForUnsignedIntegers() {
    // The supported unsigned integer types (Calcite 1.41+, CALCITE-1466) must normalize to the narrowest signed
    // integral type that preserves their range so arithmetic scalar functions (negate/least/greatest/moduloOrZero)
    // stay integral instead of widening to DOUBLE: UTINYINT/USMALLINT fit in INTEGER; UINTEGER needs BIGINT. (UBIGINT
    // is unsupported -- rejected during plan conversion -- so it is not normalized here.)
    Assert.assertEquals(normalize(SqlTypeName.UTINYINT), SqlTypeName.INTEGER);
    Assert.assertEquals(normalize(SqlTypeName.USMALLINT), SqlTypeName.INTEGER);
    Assert.assertEquals(normalize(SqlTypeName.UINTEGER), SqlTypeName.BIGINT);
  }

  @Test
  public void testNormalizeNumericTypeForSignedTypesUnchanged() {
    // Sanity check that the signed/floating arms are unaffected by the unsigned additions.
    Assert.assertEquals(normalize(SqlTypeName.TINYINT), SqlTypeName.INTEGER);
    Assert.assertEquals(normalize(SqlTypeName.INTEGER), SqlTypeName.INTEGER);
    Assert.assertEquals(normalize(SqlTypeName.BIGINT), SqlTypeName.BIGINT);
    Assert.assertEquals(normalize(SqlTypeName.DOUBLE), SqlTypeName.DOUBLE);
    Assert.assertEquals(normalize(SqlTypeName.DECIMAL), SqlTypeName.DECIMAL);
  }

  @Test
  public void testNormalizeNumericTypeForDecimals() {
    // A fractional DECIMAL that Pinot runs as DOUBLE (the multi-stage plan converter's limits) normalizes to DOUBLE, so
    // that a decimal literal such as 1.0 (DECIMAL(2, 1)) does not turn a DOUBLE function into a BIG_DECIMAL one.
    Assert.assertEquals(normalizeDecimal(2, 1), SqlTypeName.DOUBLE);
    Assert.assertEquals(normalizeDecimal(30, 5), SqlTypeName.DOUBLE);
    Assert.assertEquals(normalizeDecimal(31, 5), SqlTypeName.DECIMAL);
    // A scale-zero DECIMAL stays DECIMAL, so that the enclosing arithmetic keeps decimal semantics.
    Assert.assertEquals(normalizeDecimal(5, 0), SqlTypeName.DECIMAL);
    Assert.assertEquals(normalizeDecimal(20, 0), SqlTypeName.DECIMAL);
    Assert.assertEquals(normalizeDecimal(39, 0), SqlTypeName.DECIMAL);
  }

  private static SqlTypeName normalize(SqlTypeName sqlTypeName) {
    return ArithmeticFunctionUtils.normalizeNumericType(TYPE_FACTORY.createSqlType(sqlTypeName));
  }

  private static SqlTypeName normalizeDecimal(int precision, int scale) {
    RelDataType decimalType = WIDE_DECIMAL_TYPE_FACTORY.createSqlType(SqlTypeName.DECIMAL, precision, scale);
    Assert.assertEquals(decimalType.getPrecision(), precision);
    return ArithmeticFunctionUtils.normalizeNumericType(decimalType);
  }
}
