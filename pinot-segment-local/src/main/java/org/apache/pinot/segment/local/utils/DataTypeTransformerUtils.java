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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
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

    return convertStandardizedValue(value, destDataType);
  }

  /// Transforms a value of a UUID primary-key column of a table that enables upsert or dedup to the destination data
  /// type, like [#transformValue], and rejects a string that is not a UUID in canonical lowercase RFC 4122 form, also
  /// as an element of a multi-value. The check runs on the standardized value, so a string wrapped in a single-entry
  /// Collection/Map/Object\[\] is checked the same way as the string itself.
  ///
  /// The destination data type converts strings to bytes (see [#convertsStringToBytes]): `UUID` for the column, or the
  /// configured data type of a source field whose values become the values of the column.
  @Nullable
  public static Object transformUuidPrimaryKeyValue(String column, @Nullable Object value, PinotDataType destDataType) {
    value = standardize(column, value, destDataType.isSingleValue());
    if (value instanceof CharSequence) {
      validateCanonicalUuidPrimaryKey(column, value.toString());
    } else if (value instanceof Object[]) {
      for (Object element : (Object[]) value) {
        if (element instanceof CharSequence) {
          validateCanonicalUuidPrimaryKey(column, element.toString());
        }
      }
    }
    return convertStandardizedValue(value, destDataType);
  }

  /// Returns whether a conversion to the given data type turns strings into bytes: `UUID`, `BYTES` and their arrays.
  /// A source field converted to such a type hides the original string of a UUID primary key from the conversion of
  /// the schema column, so the conversion of the source field checks it (see [#transformUuidPrimaryKeyValue]). Other
  /// conversions keep the string, or fail on it, and leave the check to the schema column.
  public static boolean convertsStringToBytes(PinotDataType dataType) {
    return dataType == PinotDataType.UUID
        || dataType == PinotDataType.BYTES
        || dataType == PinotDataType.UUID_ARRAY
        || dataType == PinotDataType.BYTES_ARRAY;
  }

  /// Converts a standardized value (see [#standardize]) to the destination data type, in its internal representation.
  @Nullable
  private static Object convertStandardizedValue(@Nullable Object value, PinotDataType destDataType) {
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

  /// Returns the UUID primary-key columns of a table that enables upsert or dedup, whose values must be UUIDs in
  /// canonical form (see [#transformUuidPrimaryKeyValue]). Returns an empty set for a table without upsert or
  /// dedup: a present but disabled config (e.g. an `UpsertConfig` with mode `NONE`) does not constrain the values.
  public static Set<String> getUuidPrimaryKeyColumns(TableConfig tableConfig, Schema schema) {
    if (!tableConfig.isUpsertEnabled() && !tableConfig.isDedupEnabled()) {
      return Set.of();
    }
    List<String> primaryKeyColumns = schema.getPrimaryKeyColumns();
    if (CollectionUtils.isEmpty(primaryKeyColumns)) {
      return Set.of();
    }
    Set<String> uuidPrimaryKeyColumns = new HashSet<>();
    for (String column : primaryKeyColumns) {
      FieldSpec fieldSpec = schema.getFieldSpecFor(column);
      if (fieldSpec != null && fieldSpec.getDataType() == DataType.UUID) {
        uuidPrimaryKeyColumns.add(column);
      }
    }
    return Set.copyOf(uuidPrimaryKeyColumns);
  }

  /// Validates that a UUID primary key string value is in canonical lowercase RFC 4122 form.
  ///
  /// UUID primary keys in upsert/dedup realtime tables must be canonical because Kafka partition routing
  /// is determined by the raw string value that the producer sends. If the producer sends the same logical
  /// UUID with different casing (e.g. uppercase vs lowercase), Kafka will hash the strings differently
  /// and the messages may land on different partitions. Pinot then normalises them to the same bytes
  /// inside each consuming segment, so within-segment dedup works, but cross-partition dedup never
  /// fires - producing duplicate or stale rows silently.
  ///
  /// By rejecting any non-canonical UUID here (before bytes conversion loses the original string),
  /// we ensure that a producer-side inconsistency surfaces as an ingestion error rather than a silent
  /// correctness failure. This covers not only casing but also the dash-less 32-hex form and
  /// whitespace-padded values: `UuidUtils.toBytes(String)` (used by the downstream conversion)
  /// accepts those and would normalise them to the same bytes as the canonical string, so they must be
  /// rejected here too. Producers must canonicalise UUID primary keys to lowercase RFC 4122 form before
  /// publishing to Kafka.
  private static void validateCanonicalUuidPrimaryKey(String column, String uuidStr) {
    String canonical = null;
    try {
      canonical = UUID.fromString(uuidStr).toString();
    } catch (IllegalArgumentException e) {
      // Not parseable as a dashed RFC 4122 UUID (e.g. dash-less 32-hex or whitespace-padded). Reject below rather
      // than defer to the conversion, whose UuidUtils.toBytes would accept it as a non-canonical value and defeat
      // the Kafka partition-routing guarantee.
    }
    if (!uuidStr.equals(canonical)) {
      throw new IllegalArgumentException(
          "Non-canonical UUID primary key value '" + uuidStr + "' in upsert/dedup column '" + column + "'. "
              + "Expected canonical lowercase RFC 4122 form"
              + (canonical != null ? ": '" + canonical + "'" : " (8-4-4-4-12 dashed lowercase)") + ". "
              + "UUID primary keys must be in canonical lowercase form to ensure consistent Kafka partition "
              + "routing. Non-canonical values cause silent dedup failures in multi-partition realtime tables.");
    }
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
