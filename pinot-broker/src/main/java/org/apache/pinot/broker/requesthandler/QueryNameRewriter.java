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
package org.apache.pinot.broker.requesthandler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionFactory;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.RewriterConstants;


/// Rewrites the column names of a single-stage query on a table whose schema resolves aliases (see
/// [org.apache.pinot.spi.data.ColumnNameMode]) from the names the query uses to the physical column names servers
/// read, and keeps the result headers in query names.
///
/// - Every identifier in the select list, filter, group-by, order-by and having clauses, and the fact-side join keys of
///   `lookup()`, is matched as a whole against the query names first, then with the table name prefix removed.
/// - Result headers are what the broker reduce would print if every column reference were its query name as spelled in
///   the schema, without a table name prefix. A select item whose header differs from what the reduce prints for the
///   rewritten item, and that has no alias, gets that header as its alias. So `SELECT "user.id", sum("A.B")` keeps the
///   headers `user.id` and `sum(a.b)`, while a query that references columns only by their physical names, as in
///   [org.apache.pinot.spi.data.ColumnNameMode#NAME_AND_ALIASES], gets the same headers as in the default mode.
/// - `*` expands to every column, sorted and aliased by display name. Columns whose display name starts with `$`,
///   such as virtual columns, are left out.
/// - The column names in the `skipIndexes` query option, which servers parse, are rewritten too.
///
/// Tables in [org.apache.pinot.spi.data.ColumnNameMode#NAME] keep using
/// [BaseSingleStageBrokerRequestHandler#updateColumnNames], so their queries are unchanged.
///
/// Stateless and thread-safe.
final class QueryNameRewriter {
  private static final String AS = "as";
  private static final String DISTINCT = "distinct";
  private static final String FILTER = "filter";
  private static final String LOOKUP = "lookup";
  // lookup('dimTable', 'dimColumn', 'dimJoinKey1', factJoinKey1, 'dimJoinKey2', factJoinKey2, ...)
  private static final int LOOKUP_FIRST_FACT_JOIN_KEY_INDEX = 3;
  private static final String STAR = "*";
  private static final List<AggregationFunctionType> FUNCTIONS_WITH_COLUMN_NAMES_IN_LITERALS =
      List.of(AggregationFunctionType.DISTINCTCOUNTTHETASKETCH, AggregationFunctionType.DISTINCTCOUNTRAWTHETASKETCH);
  // Each by its canonical name, as written and as `ExprMinMaxRewriter` rewrites it into parent and child aggregations
  private static final Map<String, String> EXPR_MIN_MAX_FUNCTIONS = Map.of(
      "exprmin", "EXPR_MIN",
      "exprmax", "EXPR_MAX",
      RewriterConstants.PARENT_AGGREGATION_NAME_PREFIX + "exprmin", "EXPR_MIN",
      RewriterConstants.PARENT_AGGREGATION_NAME_PREFIX + "exprmax", "EXPR_MAX",
      RewriterConstants.CHILD_AGGREGATION_NAME_PREFIX + "exprmin", "EXPR_MIN",
      RewriterConstants.CHILD_AGGREGATION_NAME_PREFIX + "exprmax", "EXPR_MAX");

  private QueryNameRewriter() {
  }

  /// Rewrites the given query in place.
  ///
  /// @throws BadQueryRequestException if the query references a column by a name that is not one of its query names,
  ///                                  such as the `name` of a column renamed by its aliases, or by a name that matches
  ///                                  more than one column
  static void rewrite(String rawTableName, PinotQuery pinotQuery, ColumnNameResolver resolver) {
    UnaryOperator<String> toPhysicalName = name -> resolveColumnName(rawTableName, name, resolver);
    UnaryOperator<String> toQueryName = name -> queryName(rawTableName, name, resolver);

    // Columns are renamed in place, so every expression is copied first: expressions can share objects, as when the
    // parser replaces a reference to a select alias in the group-by, order-by or having clause with the aliased
    // expression itself, and a shared column reference would otherwise be renamed twice
    List<Expression> selectList = pinotQuery.getSelectList();
    List<Expression> newSelectList = new ArrayList<>(selectList.size());
    for (Expression selectItem : selectList) {
      Expression expression = selectItem.deepCopy();
      if (isStar(expression)) {
        newSelectList.addAll(expandStar(resolver));
        continue;
      }
      Function function = expression.getFunctionCall();
      if (function != null && function.getOperator().equals(DISTINCT)) {
        List<Expression> operands = function.getOperands();
        List<Expression> newOperands = new ArrayList<>(operands.size());
        for (Expression operand : operands) {
          newOperands.add(rewriteSelectItem(operand, toPhysicalName, toQueryName));
        }
        function.setOperands(newOperands);
        newSelectList.add(expression);
      } else {
        newSelectList.add(rewriteSelectItem(expression, toPhysicalName, toQueryName));
      }
    }
    pinotQuery.setSelectList(newSelectList);

    pinotQuery.setFilterExpression(renamedCopy(pinotQuery.getFilterExpression(), toPhysicalName));
    pinotQuery.setGroupByList(renamedCopies(pinotQuery.getGroupByList(), toPhysicalName));
    // NOTE: Order-by is always a Function with the ordering of the Expression, whose operator holds no column
    pinotQuery.setOrderByList(renamedCopies(pinotQuery.getOrderByList(), toPhysicalName));
    pinotQuery.setHavingExpression(renamedCopy(pinotQuery.getHavingExpression(), toPhysicalName));
    rewriteSkipIndexes(pinotQuery.getQueryOptions(), toPhysicalName);
  }

  @Nullable
  private static Expression renamedCopy(@Nullable Expression expression, UnaryOperator<String> rename) {
    if (expression == null) {
      return null;
    }
    Expression copy = expression.deepCopy();
    renameColumns(copy, rename);
    return copy;
  }

  @Nullable
  private static List<Expression> renamedCopies(@Nullable List<Expression> expressions, UnaryOperator<String> rename) {
    if (expressions == null) {
      return null;
    }
    List<Expression> copies = new ArrayList<>(expressions.size());
    for (Expression expression : expressions) {
      copies.add(renamedCopy(expression, rename));
    }
    return copies;
  }

  /// Returns the name of the first function in the query that tables whose schema resolves aliases do not support, or
  /// `null` if there is none:
  /// - Functions that read column names out of a string literal. Servers compile those literals against physical
  ///   column names, out of reach of this rewrite, so they would read columns by the names their aliases replace,
  ///   which is the other column when aliases swap two names, and fail on alias names.
  ///   - `IN_PARTITIONED_SUBQUERY`: its subquery is SQL text.
  ///   - `DISTINCTCOUNTTHETASKETCH` and `DISTINCTCOUNTRAWTHETASKETCH`: their filter arguments are SQL predicates.
  /// - `EXPR_MIN` and `EXPR_MAX`. The broker reduce drops the column of their parent aggregation, so it finds fewer
  ///   result columns than select items and applies no alias, which leaves every header of the query in physical
  ///   column names (see `BaseReduceService.updateAlias`).
  // TODO: support them by rewriting those literals, and by keeping the aliases of queries with parent aggregations
  @Nullable
  static String getUnsupportedFunction(PinotQuery pinotQuery) {
    List<Expression> expressions = new ArrayList<>(pinotQuery.getSelectList());
    expressions.add(pinotQuery.getFilterExpression());
    expressions.add(pinotQuery.getHavingExpression());
    if (pinotQuery.getGroupByList() != null) {
      expressions.addAll(pinotQuery.getGroupByList());
    }
    if (pinotQuery.getOrderByList() != null) {
      expressions.addAll(pinotQuery.getOrderByList());
    }
    for (Expression expression : expressions) {
      String functionName = getUnsupportedFunction(expression);
      if (functionName != null) {
        return functionName;
      }
    }
    return null;
  }

  @Nullable
  private static String getUnsupportedFunction(@Nullable Expression expression) {
    Function function = expression != null ? expression.getFunctionCall() : null;
    if (function == null) {
      return null;
    }
    String operator = function.getOperator();
    if (RequestUtils.classifyCrossTableFunction(operator) == RequestUtils.CrossTableFunction.IN_PARTITIONED_SUBQUERY) {
      return RequestUtils.CrossTableFunction.IN_PARTITIONED_SUBQUERY.name();
    }
    String canonicalName = RequestUtils.canonicalizeFunctionName(operator);
    String exprMinMax = EXPR_MIN_MAX_FUNCTIONS.get(canonicalName);
    if (exprMinMax != null) {
      return exprMinMax;
    }
    for (AggregationFunctionType functionType : FUNCTIONS_WITH_COLUMN_NAMES_IN_LITERALS) {
      if (canonicalName.equals(RequestUtils.canonicalizeFunctionName(functionType.getName()))) {
        return functionType.name();
      }
    }
    for (Expression operand : function.getOperands()) {
      String functionName = getUnsupportedFunction(operand);
      if (functionName != null) {
        return functionName;
      }
    }
    return null;
  }

  private static boolean isStar(Expression expression) {
    return expression.getType() == ExpressionType.IDENTIFIER && STAR.equals(expression.getIdentifier().getName());
  }

  /// Rewrites one select item, and aliases it with its query-name header when that differs from what servers would
  /// print for the rewritten item.
  private static Expression rewriteSelectItem(Expression expression, UnaryOperator<String> toPhysicalName,
      UnaryOperator<String> toQueryName) {
    Function function = expression.getFunctionCall();
    if (function != null && function.getOperator().equals(AS)) {
      renameColumns(function.getOperands().get(0), toPhysicalName);
      return expression;
    }
    Expression withQueryNames = expression.deepCopy();
    renameColumns(withQueryNames, toQueryName);
    String header = header(withQueryNames);
    renameColumns(expression, toPhysicalName);
    if (header == null || header.equals(header(expression))) {
      return expression;
    }
    return RequestUtils.getFunctionExpression(AS, expression, RequestUtils.getIdentifierExpression(header));
  }

  /// Returns the column name the broker reduce gives the expression in the results when it has no alias, or `null` if
  /// the expression cannot be converted. The reduce names an aggregation, with or without `FILTER`, by its function's
  /// result column name (see [org.apache.pinot.core.query.reduce.ReducerDataSchemaUtils]), which can differ from the
  /// expression's string form, as in `percentile(col, 90.0)`. It names every other select item by the expression's
  /// string form.
  @Nullable
  private static String header(Expression expression) {
    try {
      ExpressionContext expressionContext = RequestContextUtils.getExpression(expression);
      FunctionContext function = expressionContext.getFunction();
      if (function != null) {
        if (function.getType() == FunctionContext.Type.AGGREGATION) {
          return aggregationHeader(function, null);
        }
        if (function.getType() == FunctionContext.Type.TRANSFORM && function.getFunctionName().equals(FILTER)) {
          List<ExpressionContext> arguments = function.getArguments();
          FunctionContext aggregation = arguments.get(0).getFunction();
          if (aggregation != null && aggregation.getType() == FunctionContext.Type.AGGREGATION) {
            return aggregationHeader(aggregation, RequestContextUtils.getFilter(arguments.get(1)));
          }
        }
      }
      return expressionContext.toString();
    } catch (RuntimeException e) {
      return null;
    }
  }

  // The result column name does not depend on null handling
  private static String aggregationHeader(FunctionContext aggregation, @Nullable FilterContext filter) {
    return AggregationFunctionUtils.getResultColumnName(
        AggregationFunctionFactory.getAggregationFunction(aggregation, false), filter);
  }

  /// Columns are left out by display name, as in the multi-stage engine: a `$` display name, such as a virtual column
  /// or a column renamed to a `$` alias, is left out, while a `$` physical column renamed to another name is listed.
  private static List<Expression> expandStar(ColumnNameResolver resolver) {
    List<String> physicalColumnNames = new ArrayList<>();
    for (String physicalColumnName : resolver.getColumnNameMap().values()) {
      if (resolver.getDisplayName(physicalColumnName).charAt(0) != '$') {
        physicalColumnNames.add(physicalColumnName);
      }
    }
    physicalColumnNames.sort((a, b) -> resolver.getDisplayName(a).compareTo(resolver.getDisplayName(b)));
    List<Expression> expressions = new ArrayList<>(physicalColumnNames.size());
    for (String physicalColumnName : physicalColumnNames) {
      Expression identifier = RequestUtils.getIdentifierExpression(physicalColumnName);
      String displayName = resolver.getDisplayName(physicalColumnName);
      expressions.add(displayName.equals(physicalColumnName) ? identifier
          : RequestUtils.getFunctionExpression(AS, identifier, RequestUtils.getIdentifierExpression(displayName)));
    }
    return expressions;
  }

  /// Renames every column reference in the expression in place.
  private static void renameColumns(@Nullable Expression expression, UnaryOperator<String> rename) {
    if (expression == null) {
      return;
    }
    if (expression.getType() == ExpressionType.IDENTIFIER) {
      expression.getIdentifier().setName(rename.apply(expression.getIdentifier().getName()));
      return;
    }
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    List<Expression> operands = function.getOperands();
    switch (function.getOperator()) {
      case AS:
        renameColumns(operands.get(0), rename);
        break;
      case LOOKUP:
        // The other operands name the dimension table and its columns
        for (int i = LOOKUP_FIRST_FACT_JOIN_KEY_INDEX; i < operands.size(); i += 2) {
          renameColumns(operands.get(i), rename);
        }
        break;
      default:
        for (Expression operand : operands) {
          renameColumns(operand, rename);
        }
        break;
    }
  }

  /// Returns the physical column name for a name used in a query. The whole name is tried first, so a query name that
  /// contains a `.` is not mistaken for a table name prefix.
  static String resolveColumnName(String rawTableName, String columnName, ColumnNameResolver resolver) {
    if (STAR.equals(columnName)) {
      return columnName;
    }
    String physicalColumnName = resolver.resolve(columnName);
    if (physicalColumnName == null) {
      String withoutTableName =
          BaseSingleStageBrokerRequestHandler.trimTableName(rawTableName, columnName, resolver.isIgnoreCase());
      if (!withoutTableName.equals(columnName)) {
        physicalColumnName = resolver.resolve(withoutTableName);
      }
    }
    if (physicalColumnName != null) {
      return physicalColumnName;
    }
    // As in the default mode, other `$` names are left for the server, which knows virtual columns this schema does
    // not list. A schema column is never reached this way: its `name` did not resolve, so its aliases replace it.
    if (!columnName.isEmpty() && columnName.charAt(0) == '$' && !isSchemaColumn(columnName, resolver)) {
      return columnName;
    }
    throw new BadQueryRequestException("Unknown columnName '" + columnName + "' found in the query");
  }

  private static boolean isSchemaColumn(String columnName, ColumnNameResolver resolver) {
    return resolver.getColumnNameMap().containsKey(resolver.isIgnoreCase() ? columnName.toLowerCase() : columnName);
  }

  /// Returns the query name, spelled as in the schema and without a table name prefix, that a column reference
  /// resolves from. Names that do not resolve are returned as they are; [#resolveColumnName] rejects them.
  private static String queryName(String rawTableName, String columnName, ColumnNameResolver resolver) {
    if (STAR.equals(columnName)) {
      return columnName;
    }
    String queryName = resolver.getQueryNameSpelling(columnName);
    if (queryName == null) {
      String withoutTableName =
          BaseSingleStageBrokerRequestHandler.trimTableName(rawTableName, columnName, resolver.isIgnoreCase());
      if (!withoutTableName.equals(columnName)) {
        queryName = resolver.getQueryNameSpelling(withoutTableName);
      }
    }
    return queryName != null ? queryName : columnName;
  }

  /// Rewrites the column names of `skipIndexes='col1=inverted,range&col2=inverted'`.
  private static void rewriteSkipIndexes(@Nullable Map<String, String> queryOptions,
      UnaryOperator<String> toPhysicalName) {
    String skipIndexes = queryOptions != null ? queryOptions.get(QueryOptionKey.SKIP_INDEXES) : null;
    if (skipIndexes == null) {
      return;
    }
    String[] columnConfigs = StringUtils.split(skipIndexes, '&');
    for (int i = 0; i < columnConfigs.length; i++) {
      int separatorIndex = columnConfigs[i].indexOf('=');
      if (separatorIndex < 0) {
        // Left for the server to reject with its usual message
        continue;
      }
      String columnName = columnConfigs[i].substring(0, separatorIndex).trim();
      columnConfigs[i] = toPhysicalName.apply(columnName) + columnConfigs[i].substring(separatorIndex);
    }
    queryOptions.put(QueryOptionKey.SKIP_INDEXES, String.join("&", columnConfigs));
  }
}
