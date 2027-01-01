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
package org.apache.pinot.core.query.request.context.utils;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.OrderByExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.query.request.context.ExplainMode;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;


public class QueryContextConverterUtils {
  private QueryContextConverterUtils() {
  }

  /// Converts the given query into a [QueryContext].
  public static QueryContext getQueryContext(String query) {
    return getQueryContext(CalciteSqlParser.compileToPinotQuery(query));
  }

  /// Converts the given [PinotQuery] into a [QueryContext].
  public static QueryContext getQueryContext(PinotQuery pinotQuery) {
    return getQueryContext(pinotQuery, false);
  }

  /// Compiles a partitioned subquery under the same execution restrictions as its parent.
  public static QueryContext getSubqueryContext(String sql, QueryContext parent) {
    QueryContext subquery =
        getQueryContext(CalciteSqlParser.compileWithoutIntervals(sql), parent.isGroovyDisabled());
    subquery.setEndTimeMs(parent.getEndTimeMs());
    return subquery;
  }

  public static QueryContext getQueryContext(PinotQuery pinotQuery, boolean disableGroovy) {
    // FROM
    String tableName;
    DataSource dataSource = pinotQuery.getDataSource();
    tableName = dataSource.getTableName();
    QueryContext subquery = null;
    if (dataSource.getSubquery() != null) {
      subquery = getQueryContext(dataSource.getSubquery(), disableGroovy);
    }

    // SELECT
    List<ExpressionContext> selectExpressions;
    boolean distinct = false;
    List<Expression> selectList = pinotQuery.getSelectList();
    // Handle DISTINCT
    if (selectList.size() == 1) {
      Function function = selectList.get(0).getFunctionCall();
      if (function != null && function.getOperator().equals("distinct")) {
        distinct = true;
        selectList = function.getOperands();
      }
    }
    List<String> aliasList = new ArrayList<>(selectList.size());
    selectExpressions = new ArrayList<>(selectList.size());
    for (Expression thriftExpression : selectList) {
      // Handle alias
      Function function = thriftExpression.getFunctionCall();
      Expression expressionWithoutAlias;
      if (function != null && function.getOperator().equals("as")) {
        List<Expression> operands = function.getOperands();
        expressionWithoutAlias = operands.get(0);
        aliasList.add(operands.get(1).getIdentifier().getName());
      } else {
        expressionWithoutAlias = thriftExpression;
        // Add null as a placeholder for alias
        aliasList.add(null);
      }
      selectExpressions.add(RequestContextUtils.getExpression(expressionWithoutAlias));
    }

    // WHERE
    FilterContext filter = null;
    Expression filterExpression = pinotQuery.getFilterExpression();
    if (filterExpression != null) {
      filter = RequestContextUtils.getFilter(filterExpression);
      // Remove the filter if it is always true
      if (filter.isConstantTrue()) {
        filter = null;
      }
    }

    // Row-level security filter
    Expression rowFilterExpression = getRowFilterExpression(tableName, pinotQuery.getQueryOptions());
    FilterContext rowFilter = rowFilterExpression != null ? RequestContextUtils.getFilter(rowFilterExpression) : null;

    // GROUP BY
    List<ExpressionContext> groupByExpressions = null;
    List<Expression> groupByList = pinotQuery.getGroupByList();
    if (CollectionUtils.isNotEmpty(groupByList)) {
      groupByExpressions = new ArrayList<>(groupByList.size());
      for (Expression thriftExpression : groupByList) {
        groupByExpressions.add(RequestContextUtils.getExpression(thriftExpression));
      }
    }

    /// GROUP BY GROUPING SETS / ROLLUP / CUBE: the wire carries, per grouping set (in ordinal order), the
    /// list of participating column indexes into groupByExpressions (the union of all grouping columns). An
    /// empty inner list is the grand-total set (). Null when this is a plain GROUP BY query.
    List<int[]> groupingSets = null;
    List<List<Integer>> thriftGroupingSets = pinotQuery.getGroupingSets();
    if (thriftGroupingSets != null) {
      // Guard against malformed requests: an empty set list would silently produce empty results, and an
      // out-of-range column index would cause out-of-bounds access deep in the group key generator.
      if (thriftGroupingSets.isEmpty()) {
        throw new IllegalStateException("Grouping sets must not be empty");
      }
      int numGroupByExpressions = groupByExpressions != null ? groupByExpressions.size() : 0;
      if (numGroupByExpressions == 0) {
        // A grouping-sets clause with no grouping columns can only be the grand-total-only set () — semantically
        // identical to a plain aggregation (a single group over all rows, with GROUPING() resolving to 0). Leave
        // groupingSets null so the no-group-by aggregation path runs; otherwise the reducer would expect a
        // $groupingId key column the server never emits, and index past the result schema. A non-empty set here is
        // malformed (its indexes reference nonexistent group-by expressions), so reject it rather than degrade.
        for (List<Integer> set : thriftGroupingSets) {
          if (!set.isEmpty()) {
            throw new IllegalStateException(
                "Grouping set references column index " + set.get(0) + " but there are no group-by expressions");
          }
        }
      } else {
        groupingSets = new ArrayList<>(thriftGroupingSets.size());
        for (List<Integer> set : thriftGroupingSets) {
          int[] indexes = new int[set.size()];
          int idx = 0;
          for (int columnIndex : set) {
            if (columnIndex < 0 || columnIndex >= numGroupByExpressions) {
              throw new IllegalStateException(
                  "Invalid grouping set column index: " + columnIndex + " for " + numGroupByExpressions
                      + " group-by expressions");
            }
            indexes[idx++] = columnIndex;
          }
          groupingSets.add(indexes);
        }
      }
    }

    // ORDER BY
    List<OrderByExpressionContext> orderByExpressions = null;
    List<Expression> orderByList = pinotQuery.getOrderByList();
    if (CollectionUtils.isNotEmpty(orderByList)) {
      orderByExpressions = new ArrayList<>(orderByList.size());
      Set<Expression> seen = new HashSet<>();
      for (Expression orderBy : orderByList) {
        Boolean isNullsLast = CalciteSqlParser.isNullsLast(orderBy);
        boolean isAsc = CalciteSqlParser.isAsc(orderBy, isNullsLast);
        Expression orderByFunctionsRemoved = CalciteSqlParser.removeOrderByFunctions(orderBy);
        // Deduplicate the order-by expressions
        if (seen.add(orderByFunctionsRemoved)) {
          ExpressionContext expressionContext = RequestContextUtils.getExpression(orderByFunctionsRemoved);
          if (isNullsLast != null) {
            orderByExpressions.add(new OrderByExpressionContext(expressionContext, isAsc, isNullsLast));
          } else {
            orderByExpressions.add(new OrderByExpressionContext(expressionContext, isAsc));
          }
        }
      }
    }

    // HAVING
    FilterContext havingFilter = null;
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression != null) {
      havingFilter = RequestContextUtils.getFilter(havingExpression);
      // Remove the filter if it is always true
      if (havingFilter.isConstantTrue()) {
        havingFilter = null;
      }
    }

    // EXPRESSION OVERRIDE HINTS
    Map<ExpressionContext, ExpressionContext> expressionContextOverrideHints;
    Map<Expression, Expression> expressionOverrideHints = pinotQuery.getExpressionOverrideHints();
    if (expressionOverrideHints == null || expressionOverrideHints.isEmpty()) {
      expressionContextOverrideHints = Map.of();
    } else if (expressionOverrideHints.size() == 1) {
      Map.Entry<Expression, Expression> entry = expressionOverrideHints.entrySet().iterator().next();
      expressionContextOverrideHints = Map.of(RequestContextUtils.getExpression(entry.getKey()),
          RequestContextUtils.getExpression(entry.getValue()));
    } else {
      expressionContextOverrideHints = new HashMap<>();
      for (Map.Entry<Expression, Expression> entry : expressionOverrideHints.entrySet()) {
        expressionContextOverrideHints.put(RequestContextUtils.getExpression(entry.getKey()),
            RequestContextUtils.getExpression(entry.getValue()));
      }
    }

    ExplainMode explainMode;
    if (!pinotQuery.isExplain()) {
      explainMode = ExplainMode.NONE;
    } else if (isMultiStage(pinotQuery)) {
      explainMode = ExplainMode.NODE;
    } else {
      explainMode = ExplainMode.DESCRIPTION;
    }

    return new QueryContext.Builder()
        .setTableName(tableName)
        .setSubquery(subquery)
        .setSelectExpressions(selectExpressions)
        .setDistinct(distinct)
        .setAliasList(aliasList)
        .setFilter(filter)
        .setRowFilter(rowFilterExpression, rowFilter)
        .setGroupByExpressions(groupByExpressions)
        .setGroupingSets(groupingSets)
        .setOrderByExpressions(orderByExpressions)
        .setHavingFilter(havingFilter)
        .setLimit(pinotQuery.getLimit())
        .setOffset(pinotQuery.getOffset())
        .setQueryOptions(pinotQuery.getQueryOptions())
        .setExpressionOverrideHints(expressionContextOverrideHints)
        .setExplain(explainMode)
        .setGroovyDisabled(disableGroovy)
        .build();
  }

  /// Returns the row-level security (RLS) filter for the table, or `null` if the query options hold none.
  ///
  /// The lookup and the parse follow [org.apache.pinot.sql.parsers.rewriter.RlsFiltersRewriter], which ANDs the same
  /// filter into the WHERE clause: the key is `rlsFilters-<rawTableName>` and the value is parsed with
  /// [CalciteSqlParser#compileToExpression(String)]. The server later optimizes this filter with the schema of the
  /// table, as the WHERE clause (see `InstancePlanMakerImplV2`). Then the RLS bitmap and the WHERE clause use the same
  /// predicate.
  ///
  /// Fails the query when the filter is set but cannot be parsed, because the query must not run without it.
  @Nullable
  private static Expression getRowFilterExpression(@Nullable String tableName,
      @Nullable Map<String, String> queryOptions) {
    if (tableName == null || queryOptions == null || queryOptions.isEmpty()) {
      return null;
    }
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    String rowFilterString = RlsUtils.getRlsFilterForTable(queryOptions, rawTableName);
    if (rowFilterString == null || rowFilterString.isEmpty()) {
      return null;
    }
    Expression rowFilterExpression;
    FilterContext rowFilter;
    try {
      rowFilterExpression = CalciteSqlParser.compileToExpression(rowFilterString);
      rowFilter = RequestContextUtils.getFilter(rowFilterExpression);
    } catch (Exception e) {
      // Do not put the filter or the parse error in the message: they can show the RLS policy to the user
      throw new BadQueryRequestException("Cannot apply the row-level security filter for table: " + rawTableName);
    }
    return rowFilter.isConstantTrue() ? null : rowFilterExpression;
  }

  private static boolean isMultiStage(PinotQuery pinotQuery) {
    Map<String, String> queryOptions = pinotQuery.getQueryOptions();
    return queryOptions != null && QueryOptionsUtils.isUseMultistageEngine(queryOptions);
  }
}
