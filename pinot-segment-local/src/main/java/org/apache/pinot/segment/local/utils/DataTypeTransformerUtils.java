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
package org.apache.pinot.segment.local.utils;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.spi.utils.PinotDataType;


/// Utility class for data type transformation operations shared between
/// DataTypeTransformer (record-level) and DataTypeColumnTransformer (column-level).
@SuppressWarnings("rawtypes")
public class DataTypeTransformerUtils {
  private static final BigDecimal MIN_INT_DECIMAL = BigDecimal.valueOf(Integer.MIN_VALUE);
  private static final BigDecimal MAX_INT_DECIMAL = BigDecimal.valueOf(Integer.MAX_VALUE);
  private static final BigDecimal MIN_LONG_DECIMAL = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal MAX_LONG_DECIMAL = BigDecimal.valueOf(Long.MAX_VALUE);

  private DataTypeTransformerUtils() {
    // Utility class - prevent instantiation
  }

  /// Transforms a value to the destination data type.
  /// This method standardizes the value, determines the source type, converts to the destination type,
  /// and converts to internal representation.
  ///
  /// @param column The column name (used for error messages)
  /// @param value The value to transform
  /// @param destDataType The destination PinotDataType
  /// @return The transformed value, or null if the standardized value is null
  @Nullable
  public static Object transformValue(String column, @Nullable Object value, PinotDataType destDataType) {
    if (value == null) {
      return null;
    }

    // Standardize the value (except for JSON and MAP types)
    if (destDataType != PinotDataType.JSON && destDataType != PinotDataType.MAP) {
      value = standardize(column, value, destDataType.isSingleValue());
    }

    // NOTE: The standardized value could be null for empty Collection/Map/Object[].
    if (value == null) {
      return null;
    }

    // Determine the source data type
    PinotDataType sourceDataType;
    if (value instanceof Object[]) {
      // Multi-value column
      Object[] values = (Object[]) value;
      // JSON is not standardised for empty json array
      if (destDataType == PinotDataType.JSON && values.length == 0) {
        sourceDataType = PinotDataType.JSON;
      } else {
        sourceDataType = PinotDataType.getMultiValueType(values[0]);
      }
    } else {
      // Single-value column
      sourceDataType = PinotDataType.getSingleValueType(value);
    }

    // Convert from source to destination type
    // Skipping conversion when srcType!=destType is speculative, and can be unsafe when
    // the array for MV column contains values of mixing types. Mixing types can lead
    // to ClassCastException during conversion, often aborting data ingestion jobs.
    //
    // So now, calling convert() unconditionally for safety. Perf impact is negligible:
    // 1. for SV column, when srcType=destType, the conversion is simply pass through.
    // 2. for MV column, when srcType=destType, the conversion is simply pass through
    // if the source type is not Object[] (but sth like Integer[], Double[]). For Object[],
    // the conversion loops through values in the array like before, but can catch the
    // ClassCastException if it happens and continue the conversion now.
    value = saturateBigDecimals(value, destDataType);
    value = destDataType.convert(value, sourceDataType);
    value = destDataType.toInternal(value);

    return value;
  }

  /// Clamps every `BigDecimal` in `value` (a single value or each element of a multi-value array) to the range of
  /// an `INT`, `LONG` or `TIMESTAMP` destination, so an out-of-range decimal ingests as the nearest bound, the
  /// same as an out-of-range `Double` (a `double` to `int`/`long` cast saturates). Without it,
  /// [PinotDataType] narrows a `BigDecimal` with `intValue()`/`longValue()` and keeps only the low-order bits.
  ///
  /// This is ingestion-only: query-time `CAST` and the segment readers keep `BigDecimal`'s wrap-around narrowing.
  /// Clamping each element here covers mixed-type arrays whatever their first element's type, because the
  /// conversion that follows infers the source type from the first element only. Elements of other types (e.g.
  /// a `Long` into an `INT` column) keep their existing conversion. The array is copied only when an element
  /// changes.
  private static Object saturateBigDecimals(Object value, PinotDataType destDataType) {
    BigDecimal min;
    BigDecimal max;
    switch (destDataType) {
      case INT:
      case INT_ARRAY:
      case PRIMITIVE_INT_ARRAY:
        min = MIN_INT_DECIMAL;
        max = MAX_INT_DECIMAL;
        break;
      case LONG:
      case LONG_ARRAY:
      case PRIMITIVE_LONG_ARRAY:
      case TIMESTAMP:
      case TIMESTAMP_ARRAY:
        min = MIN_LONG_DECIMAL;
        max = MAX_LONG_DECIMAL;
        break;
      default:
        return value;
    }
    if (value instanceof BigDecimal) {
      return saturate((BigDecimal) value, min, max);
    }
    if (value instanceof Object[]) {
      Object[] values = (Object[]) value;
      Object[] saturatedValues = null;
      for (int i = 0; i < values.length; i++) {
        if (values[i] instanceof BigDecimal) {
          BigDecimal element = (BigDecimal) values[i];
          BigDecimal saturated = saturate(element, min, max);
          if (saturated != element) {
            if (saturatedValues == null) {
              saturatedValues = values.clone();
            }
            saturatedValues[i] = saturated;
          }
        }
      }
      return saturatedValues != null ? saturatedValues : values;
    }
    return value;
  }

  private static BigDecimal saturate(BigDecimal value, BigDecimal min, BigDecimal max) {
    if (value.compareTo(max) > 0) {
      return max;
    }
    if (value.compareTo(min) < 0) {
      return min;
    }
    return value;
  }

  /// Standardize the value into supported types.
  ///
  /// - Empty Collection/Map/Object\[\] will be standardized to null
  /// - Single-entry Collection/Map/Object\[\] will be standardized to single value (map key is ignored)
  /// - Multi-entries Collection/Map/Object\[\] will be standardized to Object\[\] (map key is ignored)
  @VisibleForTesting
  @Nullable
  public static Object standardize(String column, @Nullable Object value, boolean isSingleValue) {
    if (value == null) {
      return null;
    }
    if (value instanceof Collection) {
      return standardizeCollection(column, (Collection) value, isSingleValue);
    }
    if (value instanceof Map) {
      return standardizeCollection(column, ((Map) value).values(), isSingleValue);
    }
    if (value instanceof Object[]) {
      Object[] values = (Object[]) value;
      int numValues = values.length;
      if (numValues == 0) {
        return null;
      }
      if (numValues == 1) {
        return standardize(column, values[0], isSingleValue);
      }
      List<Object> standardizedValues = new ArrayList<>(numValues);
      for (Object singleValue : values) {
        Object standardizedValue = standardize(column, singleValue, true);
        if (standardizedValue != null) {
          standardizedValues.add(standardizedValue);
        }
      }
      int numStandardizedValues = standardizedValues.size();
      if (numStandardizedValues == 0) {
        return null;
      }
      if (numStandardizedValues == 1) {
        return standardizedValues.get(0);
      }
      if (isSingleValue) {
        throw new IllegalArgumentException(
            "Cannot read single-value from Object[]: " + Arrays.toString(values) + " for column: " + column);
      }
      return standardizedValues.toArray();
    }
    return value;
  }

  private static Object standardizeCollection(String column, Collection collection, boolean isSingleValue) {
    int numValues = collection.size();
    if (numValues == 0) {
      return null;
    }
    if (numValues == 1) {
      return standardize(column, collection.iterator().next(), isSingleValue);
    }
    List<Object> standardizedValues = new ArrayList<>(numValues);
    for (Object singleValue : collection) {
      Object standardizedValue = standardize(column, singleValue, true);
      if (standardizedValue != null) {
        standardizedValues.add(standardizedValue);
      }
    }
    int numStandardizedValues = standardizedValues.size();
    if (numStandardizedValues == 0) {
      return null;
    }
    if (numStandardizedValues == 1) {
      return standardizedValues.get(0);
    }
    Preconditions.checkState(!isSingleValue, "Cannot read single-value from Collection: %s for column: %s", collection,
        column);
    return standardizedValues.toArray();
  }
}
