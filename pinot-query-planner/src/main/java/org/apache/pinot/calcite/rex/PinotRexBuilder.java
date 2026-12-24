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
package org.apache.pinot.calcite.rex;

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;


/// RexBuilder that rejects a TIMESTAMP literal for a time before the year 0 or after the year 9999.
///
/// Calcite writes the year of a TIMESTAMP literal with 4 digits, so the year 10000 would silently become the year 0.
/// When this builder rejects the literal, Calcite's executor keeps the expression as it is, for example
/// `CAST(253402300800000 AS TIMESTAMP)`, and the servers evaluate it.
///
/// This class is immutable and thread-safe.
public class PinotRexBuilder extends RexBuilder {
  // 0000-01-01 00:00:00 and 9999-12-31 23:59:59.999
  private static final long MIN_TIMESTAMP_LITERAL = -62167219200000L;
  private static final long MAX_TIMESTAMP_LITERAL = 253402300799999L;

  public PinotRexBuilder(RelDataTypeFactory typeFactory) {
    super(typeFactory);
  }

  /// Returns whether Calcite has a TIMESTAMP literal for the number of milliseconds since epoch.
  public static boolean hasTimestampLiteral(long millis) {
    return millis >= MIN_TIMESTAMP_LITERAL && millis <= MAX_TIMESTAMP_LITERAL;
  }

  @Override
  public RexNode makeLiteral(@Nullable Object value, RelDataType type, boolean allowCast, boolean trim) {
    Preconditions.checkArgument(type.getSqlTypeName() != SqlTypeName.TIMESTAMP || !(value instanceof Long)
        || hasTimestampLiteral((Long) value), "Calcite has no TIMESTAMP literal for: %s", value);
    return super.makeLiteral(value, type, allowCast, trim);
  }
}
