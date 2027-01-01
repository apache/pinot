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
package org.apache.pinot.common.utils.request;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicate;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import it.unimi.dsi.fastutil.doubles.DoubleArrayList;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.calcite.sql.SqlDelete;
import org.apache.calcite.sql.SqlIntervalLiteral;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.function.TransformFunctionType;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils.SqlOptionsMode;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.BigDecimalUtils;
import org.apache.pinot.spi.utils.BytesUtils;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request;
import org.apache.pinot.spi.utils.TimestampIndexUtils;
import org.apache.pinot.spi.utils.UuidUtils;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlCompilationException;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class RequestUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(RequestUtils.class);
  private static final JsonNode EMPTY_OBJECT_NODE = new ObjectMapper().createObjectNode();
  // This class will only be loaded when a query request comes in, which should only be after the server startup has
  // completed and the global instance config context is initialized.
  private static boolean _useLegacyLiteralUnescaping = CommonConstants.Helix.DEFAULT_SSE_LEGACY_LITERAL_UNESCAPING;

  private RequestUtils() {
  }

  public static void setUseLegacyLiteralUnescaping(boolean useLegacyLiteralUnescaping) {
    _useLegacyLiteralUnescaping = useLegacyLiteralUnescaping;
  }

  public static SqlNodeAndOptions parseQuery(String query)
      throws SqlCompilationException {
    return parseQuery(query, EMPTY_OBJECT_NODE);
  }

  public static SqlNodeAndOptions parseQuery(String query, JsonNode request)
      throws SqlCompilationException {
    long parserStartTimeNs = System.nanoTime();
    SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions(query);
    setOptions(sqlNodeAndOptions, request);
    validateClientQueryOptions(sqlNodeAndOptions.getOptions());
    sqlNodeAndOptions.setParseTimeNs(System.nanoTime() - parserStartTimeNs);
    return sqlNodeAndOptions;
  }

  /// Rejects row-filter metadata from clients. Only the broker can attach row filters after authorization.
  public static void validateClientQueryOptions(Map<String, String> options) {
    for (String key : options.keySet()) {
      if (Strings.CI.startsWith(key, CommonConstants.RLS_FILTERS)) {
        throw QueryErrorCode.QUERY_VALIDATION.asException("Row-filter options are reserved for the broker");
      }
    }
  }

  /// Extracts and merges SQL and request payload options without parsing the executable SQL statement.
  /// Callers can pass null when they only need the payload options. The broker still validates the statement,
  /// including policies that depend on the statement type.
  public static Map<String, String> extractQueryOptions(@Nullable String query, JsonNode request) {
    Map<String, String> sqlOptions = query != null ? CalciteSqlParser.extractQueryOptions(query) : new HashMap<>();
    mergeOptions(sqlOptions, getRequestOptions(request), false);
    return sqlOptions;
  }

  /// Merges the request payload options (`queryOptions` and `trace`) into the options parsed from the SQL. The SQL
  /// options take precedence, unless the request sets [Request.QueryOptionKey#SQL_OPTIONS_MODE] to `IGNORE` (the SQL
  /// options are dropped, or a DELETE statement fails when it carries any) or `REJECT` (the query fails when it
  /// carries any).
  @VisibleForTesting
  public static void setOptions(SqlNodeAndOptions sqlNodeAndOptions, JsonNode jsonRequest) {
    Map<String, String> requestOptions = getRequestOptions(jsonRequest);
    if (!requestOptions.isEmpty()) {
      setOptions(sqlNodeAndOptions, requestOptions);
    }
  }

  private static Map<String, String> getRequestOptions(JsonNode jsonRequest) {
    Map<String, String> requestOptions = new HashMap<>();
    if (jsonRequest.has(Request.QUERY_OPTIONS)) {
      requestOptions.putAll(getOptionsFromString(jsonRequest.get(Request.QUERY_OPTIONS).asText()));
    }
    if (jsonRequest.has(Request.TRACE) && jsonRequest.get(Request.TRACE).asBoolean()) {
      requestOptions.put(Request.TRACE, "true");
    }
    if (requestOptions.isEmpty()) {
      return requestOptions;
    }
    LOGGER.debug("Query options are set to: {}", requestOptions);
    return QueryOptionsUtils.resolveCaseInsensitiveOptions(requestOptions);
  }

  /// Merges the given options into the options parsed from the SQL, like [#setOptions(SqlNodeAndOptions, JsonNode)]
  /// does with the options of the request payload. The keys of the given options must be resolved, see
  /// [QueryOptionsUtils#resolveCaseInsensitiveOptions(Map)].
  public static void setOptions(SqlNodeAndOptions sqlNodeAndOptions, Map<String, String> requestOptions) {
    mergeOptions(sqlNodeAndOptions.getOptions(), requestOptions, sqlNodeAndOptions.getSqlNode() instanceof SqlDelete);
  }

  private static void mergeOptions(Map<String, String> sqlOptions, Map<String, String> requestOptions,
      boolean isDelete) {
    SqlOptionsMode sqlOptionsMode = QueryOptionsUtils.getSqlOptionsMode(requestOptions);
    if (sqlOptionsMode != SqlOptionsMode.ALLOW && !sqlOptions.isEmpty()) {
      if (sqlOptionsMode == SqlOptionsMode.REJECT) {
        throw QueryErrorCode.QUERY_VALIDATION.asException(
            "Query options are not allowed in the SQL for this request, found: " + sqlOptions.keySet());
      }
      // Dropping a DELETE option (e.g. dryRun) would change its effect
      if (isDelete) {
        throw QueryErrorCode.QUERY_VALIDATION.asException(
            "SQL options cannot be ignored for DELETE, found: " + sqlOptions.keySet());
      }
      sqlOptions.clear();
    }
    // SQL options take precedence over request options
    requestOptions.forEach(sqlOptions::putIfAbsent);
  }

  public static Expression getIdentifierExpression(String identifier) {
    Expression expression = new Expression(ExpressionType.IDENTIFIER);
    expression.setIdentifier(new Identifier(identifier));
    return expression;
  }

  public static Literal getNullLiteral() {
    return Literal.nullValue(true);
  }

  public static Literal getLiteral(boolean value) {
    return Literal.boolValue(value);
  }

  public static Literal getLiteral(int value) {
    return Literal.intValue(value);
  }

  public static Literal getLiteral(long value) {
    return Literal.longValue(value);
  }

  public static Literal getLiteral(float value) {
    return Literal.floatValue(Float.floatToRawIntBits(value));
  }

  public static Literal getLiteral(double value) {
    return Literal.doubleValue(value);
  }

  public static Literal getLiteral(BigDecimal value) {
    return Literal.bigDecimalValue(BigDecimalUtils.serialize(value));
  }

  public static Literal getLiteral(String value) {
    return Literal.stringValue(value);
  }

  public static Literal getLiteral(byte[] value) {
    return Literal.binaryValue(value);
  }

  public static Literal getLiteral(int[] value) {
    return Literal.intArrayValue(IntArrayList.wrap(value));
  }

  public static Literal getLiteral(long[] value) {
    return Literal.longArrayValue(LongArrayList.wrap(value));
  }

  public static Literal getLiteral(float[] value) {
    IntArrayList intBitsList = new IntArrayList(value.length);
    for (float floatValue : value) {
      intBitsList.add(Float.floatToRawIntBits(floatValue));
    }
    return Literal.floatArrayValue(intBitsList);
  }

  public static Literal getLiteral(double[] value) {
    return Literal.doubleArrayValue(DoubleArrayList.wrap(value));
  }

  public static Literal getLiteral(String[] value) {
    return Literal.stringArrayValue(Arrays.asList(value));
  }

  public static Literal getLiteral(byte[][] value) {
    List<ByteBuffer> bytesArray = new ArrayList<>(value.length);
    for (byte[] bytes : value) {
      bytesArray.add(ByteBuffer.wrap(bytes.clone()));
    }
    return Literal.bytesArrayValue(bytesArray);
  }

  public static Literal getLiteral(@Nullable Object object) {
    if (object == null) {
      return getNullLiteral();
    }
    if (object instanceof Boolean) {
      return getLiteral((boolean) object);
    }
    if (object instanceof Integer) {
      return getLiteral((int) object);
    }
    if (object instanceof Long) {
      return getLiteral((long) object);
    }
    if (object instanceof Float) {
      return getLiteral((float) object);
    }
    if (object instanceof Double) {
      return getLiteral((double) object);
    }
    if (object instanceof BigDecimal) {
      return getLiteral((BigDecimal) object);
    }
    if (object instanceof Timestamp) {
      return getLiteral(((Timestamp) object).getTime());
    }
    if (object instanceof String) {
      return getLiteral((String) object);
    }
    if (object instanceof byte[]) {
      return getLiteral((byte[]) object);
    }
    if (object instanceof UUID) {
      return getLiteral(UuidUtils.toBytes((UUID) object));
    }
    if (object instanceof int[]) {
      return getLiteral((int[]) object);
    }
    if (object instanceof long[]) {
      return getLiteral((long[]) object);
    }
    if (object instanceof float[]) {
      return getLiteral((float[]) object);
    }
    if (object instanceof double[]) {
      return getLiteral((double[]) object);
    }
    if (object instanceof String[]) {
      return getLiteral((String[]) object);
    }
    if (object instanceof byte[][]) {
      return getLiteral((byte[][]) object);
    }
    return getLiteral(object.toString());
  }

  public static Literal getLiteral(SqlLiteral node) {
    Literal literal = new Literal();
    if (node instanceof SqlNumericLiteral) {
      BigDecimal bigDecimalValue = node.bigDecimalValue();
      assert bigDecimalValue != null;
      SqlNumericLiteral sqlNumericLiteral = (SqlNumericLiteral) node;
      // TODO: this check doesn't protect from overflow during big decimal -> long conversion!
      // e.g. 92233720368547758071 literal produces -9 of INT type
      if (sqlNumericLiteral.isExact() && sqlNumericLiteral.isInteger()) {
        long longValue = bigDecimalValue.longValue();
        if (longValue <= Integer.MAX_VALUE && longValue >= Integer.MIN_VALUE) {
          literal.setIntValue((int) longValue);
        } else {
          literal.setLongValue(longValue);
        }
      } else {
        // TODO: Support exact decimal value
        literal.setDoubleValue(bigDecimalValue.doubleValue());
      }
    } else if (node instanceof SqlIntervalLiteral) {
      if (isYearMonthInterval(node)) {
        throw new SqlCompilationException("Unsupported use of " + node + ": months, quarters and years have no fixed "
            + "length, so they can only be added to or subtracted from a time value");
      }
      // Always a LONG, because an INT is taken for the position of a select expression in GROUP BY and ORDER BY
      literal.setLongValue(getIntervalValue((SqlIntervalLiteral) node));
    } else {
      switch (node.getTypeName()) {
        case BOOLEAN:
          literal.setBoolValue(node.booleanValue());
          break;
        case BINARY:
          literal.setBinaryValue(node.getValueAs(byte[].class));
          break;
        case NULL:
          literal.setNullValue(true);
          break;
        default:
          literal.setStringValue(
              _useLegacyLiteralUnescaping ? Strings.CS.replace(node.toValue(), "''", "'") : node.toValue());
          break;
      }
    }
    return literal;
  }

  /// Returns whether the node is an interval literal of years, quarters or months, e.g. `INTERVAL '1' MONTH`.
  public static boolean isYearMonthInterval(SqlNode node) {
    return node instanceof SqlIntervalLiteral
        && SqlTypeName.YEAR_INTERVAL_TYPES.contains(((SqlIntervalLiteral) node).getTypeName());
  }

  /// Returns the number of months of a [year-month interval][#isYearMonthInterval], and the number of milliseconds of
  /// any other interval, e.g. 604800000 for `INTERVAL '7' DAY`.
  public static long getIntervalValue(SqlIntervalLiteral node) {
    try {
      long converted = node.getValueAs(Long.class);
      // Keep Calcite's field and precision checks but avoid its int intermediate for days and months.
      SqlIntervalLiteral.IntervalValue value = (SqlIntervalLiteral.IntervalValue) node.getValue();
      switch (value.getIntervalQualifier().getStartUnit()) {
        case WEEK:
          return Math.multiplyExact(Long.parseLong(value.getIntervalLiteral().trim()), value.getSign() * 604_800_000L);
        case QUARTER:
          return Math.multiplyExact(Long.parseLong(value.getIntervalLiteral().trim()), value.getSign() * 3L);
        default:
          return converted;
      }
    } catch (RuntimeException e) {
      // The SQL parser does not check the text of an interval, e.g. in INTERVAL '1 day' DAY
      throw new SqlCompilationException("Invalid interval literal: " + node, e);
    }
  }

  public static Expression getLiteralExpression(Literal literal) {
    Expression expression = new Expression(ExpressionType.LITERAL);
    expression.setLiteral(literal);
    return expression;
  }

  public static Expression getNullLiteralExpression() {
    return getLiteralExpression(getNullLiteral());
  }

  public static Expression getLiteralExpression(boolean value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(int value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(long value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(float value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(double value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(BigDecimal value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(String value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(byte[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(int[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(long[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(float[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(double[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(String[] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(byte[][] value) {
    return getLiteralExpression(getLiteral(value));
  }

  public static Expression getLiteralExpression(SqlLiteral node) {
    return getLiteralExpression(getLiteral(node));
  }

  public static Expression getLiteralExpression(@Nullable Object object) {
    return getLiteralExpression(getLiteral(object));
  }

  /// Returns the value of the given literal.
  @Nullable
  public static Object getLiteralValue(Literal literal) {
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case NULL_VALUE:
        return null;
      case BOOL_VALUE:
        return literal.getBoolValue();
      case INT_VALUE:
        return literal.getIntValue();
      case LONG_VALUE:
        return literal.getLongValue();
      case FLOAT_VALUE:
        return Float.intBitsToFloat(literal.getFloatValue());
      case DOUBLE_VALUE:
        return literal.getDoubleValue();
      case BIG_DECIMAL_VALUE:
        return BigDecimalUtils.deserialize(literal.getBigDecimalValue());
      case STRING_VALUE:
        return literal.getStringValue();
      case BINARY_VALUE:
        return literal.getBinaryValue();
      case INT_ARRAY_VALUE:
        return getIntArrayValue(literal);
      case LONG_ARRAY_VALUE:
        return getLongArrayValue(literal);
      case FLOAT_ARRAY_VALUE:
        return getFloatArrayValue(literal);
      case DOUBLE_ARRAY_VALUE:
        return getDoubleArrayValue(literal);
      case STRING_ARRAY_VALUE:
        return getStringArrayValue(literal);
      case BYTES_ARRAY_VALUE:
        return getBytesArrayValue(literal);
      default:
        throw new IllegalStateException("Unsupported field type: " + type);
    }
  }

  public static int[] getIntArrayValue(Literal literal) {
    List<Integer> list = literal.getIntArrayValue();
    int size = list.size();
    int[] array = new int[size];
    for (int i = 0; i < size; i++) {
      array[i] = list.get(i);
    }
    return array;
  }

  public static long[] getLongArrayValue(Literal literal) {
    List<Long> list = literal.getLongArrayValue();
    int size = list.size();
    long[] array = new long[size];
    for (int i = 0; i < size; i++) {
      array[i] = list.get(i);
    }
    return array;
  }

  public static float[] getFloatArrayValue(Literal literal) {
    List<Integer> list = literal.getFloatArrayValue();
    int size = list.size();
    float[] array = new float[size];
    for (int i = 0; i < size; i++) {
      array[i] = Float.intBitsToFloat(list.get(i));
    }
    return array;
  }

  public static double[] getDoubleArrayValue(Literal literal) {
    List<Double> list = literal.getDoubleArrayValue();
    int size = list.size();
    double[] array = new double[size];
    for (int i = 0; i < size; i++) {
      array[i] = list.get(i);
    }
    return array;
  }

  public static String[] getStringArrayValue(Literal literal) {
    return literal.getStringArrayValue().toArray(new String[0]);
  }

  public static byte[][] getBytesArrayValue(Literal literal) {
    List<ByteBuffer> list = literal.getBytesArrayValue();
    int size = list.size();
    byte[][] array = new byte[size][];
    for (int i = 0; i < size; i++) {
      ByteBuffer buffer = list.get(i).duplicate();
      byte[] bytes = new byte[buffer.remaining()];
      buffer.get(bytes);
      array[i] = bytes;
    }
    return array;
  }

  public static Pair<ColumnDataType, Object> getLiteralTypeAndValue(Literal literal) {
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case NULL_VALUE:
        return Pair.of(ColumnDataType.UNKNOWN, null);
      case BOOL_VALUE:
        return Pair.of(ColumnDataType.BOOLEAN, literal.getBoolValue());
      case INT_VALUE:
        return Pair.of(ColumnDataType.INT, literal.getIntValue());
      case LONG_VALUE:
        return Pair.of(ColumnDataType.LONG, literal.getLongValue());
      case FLOAT_VALUE:
        return Pair.of(ColumnDataType.FLOAT, Float.intBitsToFloat(literal.getFloatValue()));
      case DOUBLE_VALUE:
        return Pair.of(ColumnDataType.DOUBLE, literal.getDoubleValue());
      case BIG_DECIMAL_VALUE:
        return Pair.of(ColumnDataType.BIG_DECIMAL, BigDecimalUtils.deserialize(literal.getBigDecimalValue()));
      case STRING_VALUE:
        return Pair.of(ColumnDataType.STRING, literal.getStringValue());
      case BINARY_VALUE:
        return Pair.of(ColumnDataType.BYTES, literal.getBinaryValue());
      case INT_ARRAY_VALUE:
        return Pair.of(ColumnDataType.INT_ARRAY, getIntArrayValue(literal));
      case LONG_ARRAY_VALUE:
        return Pair.of(ColumnDataType.LONG_ARRAY, getLongArrayValue(literal));
      case FLOAT_ARRAY_VALUE:
        return Pair.of(ColumnDataType.FLOAT_ARRAY, getFloatArrayValue(literal));
      case DOUBLE_ARRAY_VALUE:
        return Pair.of(ColumnDataType.DOUBLE_ARRAY, getDoubleArrayValue(literal));
      case STRING_ARRAY_VALUE:
        return Pair.of(ColumnDataType.STRING_ARRAY, getStringArrayValue(literal));
      case BYTES_ARRAY_VALUE:
        return Pair.of(ColumnDataType.BYTES_ARRAY, getBytesArrayValue(literal));
      default:
        throw new IllegalStateException("Unsupported field type: " + type);
    }
  }

  /// Returns the string representation of the given literal.
  public static String getLiteralString(Literal literal) {
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case BOOL_VALUE:
        return Boolean.toString(literal.getBoolValue());
      case INT_VALUE:
        return Integer.toString(literal.getIntValue());
      case LONG_VALUE:
        return Long.toString(literal.getLongValue());
      case FLOAT_VALUE:
        return Float.toString(Float.intBitsToFloat(literal.getFloatValue()));
      case DOUBLE_VALUE:
        return Double.toString(literal.getDoubleValue());
      case BIG_DECIMAL_VALUE:
        return BigDecimalUtils.deserialize(literal.getBigDecimalValue()).toPlainString();
      case STRING_VALUE:
        return literal.getStringValue();
      case BINARY_VALUE:
        return BytesUtils.toHexString(literal.getBinaryValue());
      default:
        throw new IllegalStateException("Unsupported string representation of field type: " + type);
    }
  }

  public static String getLiteralString(Expression expression) {
    Literal literal = expression.getLiteral();
    Preconditions.checkArgument(literal != null, "Got non-literal expression: %s", expression);
    return getLiteralString(literal);
  }

  /// Creates a `Function` with the given operands. The operand list stored in the returned function
  /// is always a mutable `ArrayList`: if `operands` is not already an `ArrayList` (e.g. an immutable
  /// `List.of(...)`), it is copied into one. Downstream query rewriters and filter optimizers mutate
  /// operands in place (via `getOperands().replaceAll(...)`, `set(...)`, or `add(...)`), so an
  /// immutable list would otherwise throw `UnsupportedOperationException` far from where it was
  /// created.
  public static Function getFunction(String canonicalName, List<Expression> operands) {
    Function function = new Function(canonicalName);
    // Ensure a mutable ArrayList so downstream rewriters can modify operands in place.
    function.setOperands(operands instanceof ArrayList ? operands : new ArrayList<>(operands));
    return function;
  }

  public static Function getFunction(String canonicalName, Expression operand) {
    // NOTE: Create an ArrayList because we might need to modify the list later
    List<Expression> operands = new ArrayList<>(1);
    operands.add(operand);
    return getFunction(canonicalName, operands);
  }

  public static Function getFunction(String canonicalName, Expression... operands) {
    // NOTE: Create an ArrayList because we might need to modify the list later
    return getFunction(canonicalName, new ArrayList<>(Arrays.asList(operands)));
  }

  public static Expression getFunctionExpression(Function function) {
    Expression expression = new Expression(ExpressionType.FUNCTION);
    expression.setFunctionCall(function);
    return expression;
  }

  public static Expression getFunctionExpression(String canonicalName, List<Expression> operands) {
    return getFunctionExpression(getFunction(canonicalName, operands));
  }

  public static Expression getFunctionExpression(String canonicalName, Expression operand) {
    return getFunctionExpression(getFunction(canonicalName, operand));
  }

  public static Expression getFunctionExpression(String canonicalName, Expression... operands) {
    return getFunctionExpression(getFunction(canonicalName, operands));
  }

  /// Converts the function name into its canonical form.
  public static String canonicalizeFunctionName(String functionName) {
    return StringUtils.remove(functionName, '_').toLowerCase();
  }

  /// Returns whether the function name, in any spelling Pinot accepts, is [TransformFunctionType#GROOVY].
  public static boolean isGroovyFunction(String functionName) {
    return canonicalizeFunctionName(functionName).equals(TransformFunctionType.GROOVY.getName());
  }

  private static final Map<String, String> CANONICAL_NAME_TO_SPECIAL_KEY_MAP =
      Map.copyOf(Arrays.stream(FilterKind.values())
          .collect(Collectors.toMap(f -> canonicalizeFunctionName(f.name()), Enum::name)));

  /// Converts the function name into its canonical form, but preserving the special keys.
  /// - Keep FilterKind.name() as is because we need to read the FilterKind via FilterKind.valueOf().
  public static String canonicalizeFunctionNamePreservingSpecialKey(String functionName) {
    String canonicalName = canonicalizeFunctionName(functionName);
    return CANONICAL_NAME_TO_SPECIAL_KEY_MAP.getOrDefault(canonicalName, canonicalName);
  }

  /// Built-in functions whose execution reads a table or runs a query through an expression rather than a data source.
  /// The single-stage broker uses this classification to account for table dependencies and enforce row-level security.
  /// DELETE rejects these functions because its authorization only covers the table being modified.
  public enum CrossTableFunction {
    LOOKUP,
    IN_SUBQUERY,
    IN_PARTITIONED_SUBQUERY
  }

  // Classify each new built-in that reads another table or runs a nested query and define how its dependencies are
  // authorized. The transform function registry describes LOOKUP, and the two subqueries are handled by rewriters.
  private static final Map<String, CrossTableFunction> CROSS_TABLE_FUNCTIONS = Map.of(
      "lookup", CrossTableFunction.LOOKUP, "insubquery", CrossTableFunction.IN_SUBQUERY,
      "inpartitionedsubquery", CrossTableFunction.IN_PARTITIONED_SUBQUERY);

  /// Returns the built-in's classification, or null for other functions. The name must already be canonical, see
  /// [#canonicalizeFunctionName(String)].
  @Nullable
  public static CrossTableFunction getCrossTableFunction(String canonicalName) {
    return CROSS_TABLE_FUNCTIONS.get(canonicalName);
  }

  /// Returns whether a canonical name belongs to a built-in function with table dependencies outside its data source.
  public static boolean isCrossTableFunction(String canonicalName) {
    return getCrossTableFunction(canonicalName) != null;
  }

  /// Classifies a compiled operator, matching the server's case-insensitive partitioned-subquery name check.
  @Nullable
  public static CrossTableFunction classifyCrossTableFunction(String operator) {
    String name = StringUtils.remove(operator, '_');
    if (name.equalsIgnoreCase("inPartitionedSubquery")) {
      return CrossTableFunction.IN_PARTITIONED_SUBQUERY;
    }
    return getCrossTableFunction(name.toLowerCase(Locale.ROOT));
  }

  /// Returns whether any call in this expression reads a table outside its data source.
  public static boolean containsCrossTableFunction(@Nullable Expression expression) {
    Function function = expression == null ? null : expression.getFunctionCall();
    if (function == null) {
      return false;
    }
    if (classifyCrossTableFunction(function.getOperator()) != null) {
      return true;
    }
    for (Expression operand : function.getOperands()) {
      if (containsCrossTableFunction(operand)) {
        return true;
      }
    }
    return false;
  }

  /// Returns whether the query has a cross-table call in a projection, predicate, grouping, or ordering expression.
  public static boolean containsCrossTableFunctions(PinotQuery query) {
    return containsCrossTableFunctions(query.getSelectList())
        || containsCrossTableFunction(query.getFilterExpression())
        || containsCrossTableFunction(query.getHavingExpression())
        || containsCrossTableFunctions(query.getGroupByList())
        || containsCrossTableFunctions(query.getOrderByList());
  }

  private static boolean containsCrossTableFunctions(@Nullable List<Expression> expressions) {
    if (expressions != null) {
      for (Expression expression : expressions) {
        if (containsCrossTableFunction(expression)) {
          return true;
        }
      }
    }
    return false;
  }

  /// Returns true iff `expression` is an `AS`-wrapped function call
  /// (i.e. shaped like `expr AS alias` after Calcite parsing).
  ///
  /// Centralises the shape check that was previously open-coded in several places
  /// (alias appliers, MV analyzer, query-context converters).  Callers that need the
  /// alias name or the underlying expression should use [#unwrapAlias(Expression)]
  /// or [#extractAliasOrIdentifierName(Expression)] rather than re-implementing
  /// this check inline.
  public static boolean isAliased(@Nullable Expression expression) {
    if (expression == null) {
      return false;
    }
    Function function = expression.getFunctionCall();
    return function != null && SqlKind.AS.lowerName.equals(function.getOperator());
  }

  /// Strips the `AS alias` wrapper from a SELECT-list expression and returns the
  /// underlying source expression.  When `expression` is not aliased the original
  /// expression is returned unchanged, so this method is safe to call unconditionally
  /// while iterating SELECT items.
  ///
  /// Mirrors the local helper that previously lived in
  /// `MaterializedViewAnalyzer#extractSourceExpression`; callers that walk a
  /// SELECT list to inspect the aggregate / transform under each alias should use this
  /// method instead of re-implementing the same operand-zero indirection.
  public static Expression unwrapAlias(Expression expression) {
    return isAliased(expression) ? expression.getFunctionCall().getOperands().get(0) : expression;
  }

  /// Extracts the user-facing column name a SELECT-list expression resolves to:
  ///
  ///   - `expr AS alias` ⇒ `alias`
  ///   - bare identifier (`col`) ⇒ `col`
  ///   - any other shape (function/literal without an alias) ⇒
  ///     [IllegalStateException]
  ///
  /// Used by callers that need to map SELECT items to schema columns (e.g. MV schema
  /// coverage checks, MV column inference).  The error message lists the offending
  /// expression in pretty-printed form so the operator can fix their SQL without
  /// reaching for AST internals.
  public static String extractAliasOrIdentifierName(Expression expression) {
    if (isAliased(expression)) {
      Expression aliasExpr = expression.getFunctionCall().getOperands().get(1);
      Preconditions.checkState(aliasExpr.getType() == ExpressionType.IDENTIFIER,
          "AS alias must be an identifier, got: %s", prettyPrint(aliasExpr));
      return aliasExpr.getIdentifier().getName();
    }
    if (expression.getType() == ExpressionType.IDENTIFIER) {
      return expression.getIdentifier().getName();
    }
    throw new IllegalStateException(
        "Expression '" + prettyPrint(expression)
            + "' must be a bare column or use AS <alias> to map to a schema column");
  }

  public static String prettyPrint(@Nullable Expression expression) {
    if (expression == null) {
      return "null";
    }
    if (expression.getIdentifier() != null) {
      return expression.getIdentifier().getName();
    }
    if (expression.getLiteral() != null) {
      return prettyPrint(expression.getLiteral());
    }
    if (expression.getFunctionCall() != null) {
      String res = expression.getFunctionCall().getOperator() + "(";
      boolean isFirstParam = true;
      for (Expression operand : expression.getFunctionCall().getOperands()) {
        if (!isFirstParam) {
          res += ", ";
        } else {
          isFirstParam = false;
        }
        res += prettyPrint(operand);
      }
      res += ")";
      return res;
    }
    throw new IllegalStateException("Unsupported expression type: " + expression.getType());
  }

  public static String prettyPrint(Literal literal) {
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case NULL_VALUE:
        return "null";
      case BOOL_VALUE:
        return Boolean.toString(literal.getBoolValue());
      case INT_VALUE:
        return Integer.toString(literal.getIntValue());
      case LONG_VALUE:
        return Long.toString(literal.getLongValue());
      case FLOAT_VALUE:
        return Float.toString(Float.intBitsToFloat(literal.getFloatValue()));
      case DOUBLE_VALUE:
        return Double.toString(literal.getDoubleValue());
      case BIG_DECIMAL_VALUE:
        return BigDecimalUtils.deserialize(literal.getBigDecimalValue()).toPlainString();
      case STRING_VALUE:
        return "'" + literal.getStringValue() + "'";
      case BINARY_VALUE:
        return "X'" + BytesUtils.toHexString(literal.getBinaryValue()) + "'";
      case INT_ARRAY_VALUE:
        return literal.getIntArrayValue().toString();
      case LONG_ARRAY_VALUE:
        return literal.getLongArrayValue().toString();
      case FLOAT_ARRAY_VALUE:
        return literal.getFloatArrayValue().stream().map(Float::intBitsToFloat).collect(Collectors.toList()).toString();
      case DOUBLE_ARRAY_VALUE:
        return literal.getDoubleArrayValue().toString();
      case STRING_ARRAY_VALUE:
        return literal.getStringArrayValue().stream().map(value -> "'" + value + "'").collect(Collectors.toList())
            .toString();
      case BYTES_ARRAY_VALUE:
        return Arrays.stream(getBytesArrayValue(literal)).map(value -> "X'" + BytesUtils.toHexString(value) + "'")
            .collect(Collectors.toList()).toString();
      default:
        throw new IllegalStateException("Unsupported field type: " + type);
    }
  }

  private static Set<String> getTableNames(DataSource dataSource) {
    if (dataSource == null) {
      return null;
    } else if (dataSource.getSubquery() != null) {
      return getTableNames(dataSource.getSubquery());
    } else if (dataSource.isSetJoin()) {
      return ImmutableSet.<String>builder().addAll(getTableNames(dataSource.getJoin().getLeft()))
          .addAll(getTableNames(dataSource.getJoin().getRight())).build();
    }
    return ImmutableSet.of(dataSource.getTableName());
  }

  public static Set<String> getTableNames(PinotQuery pinotQuery) {
    return getTableNames(pinotQuery.getDataSource());
  }

  public static Map<String, String> getOptionsFromString(String optionStr) {
    return Splitter.on(';').omitEmptyStrings().trimResults().withKeyValueSeparator('=').split(optionStr);
  }

  public static void applyTimestampIndexOverrideHints(Expression expression, PinotQuery query) {
    applyTimestampIndexOverrideHints(expression, query, timeColumnWithGranularity -> true);
  }

  public static void applyTimestampIndexOverrideHints(
      Expression expression, PinotQuery query, Predicate<String> timeColumnWithGranularityPredicate
  ) {
    if (!expression.isSetFunctionCall()) {
      return;
    }
    Function function = expression.getFunctionCall();
    if (!function.getOperator().equalsIgnoreCase(TransformFunctionType.DATE_TRUNC.getName())) {
      return;
    }
    String granularString = function.getOperands().get(0).getLiteral().getStringValue().toUpperCase();
    Expression timeExpression = function.getOperands().get(1);
    if (((function.getOperandsSize() == 2) || (function.getOperandsSize() == 3 && "MILLISECONDS".equalsIgnoreCase(
        function.getOperands().get(2).getLiteral().getStringValue()))) && TimestampIndexUtils.isValidGranularity(
        granularString) && timeExpression.getIdentifier() != null) {
      String timeColumn = timeExpression.getIdentifier().getName();
      String timeColumnWithGranularity = TimestampIndexUtils.getColumnWithGranularity(timeColumn, granularString);

      if (timeColumnWithGranularityPredicate.test(timeColumnWithGranularity)) {
        query.putToExpressionOverrideHints(expression, getIdentifierExpression(timeColumnWithGranularity));
      }
    }
  }
}
