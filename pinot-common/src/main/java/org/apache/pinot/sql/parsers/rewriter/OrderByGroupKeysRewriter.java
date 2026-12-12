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
package org.apache.pinot.sql.parsers.rewriter;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.spi.utils.CommonConstants.Broker.OrderByGroupKeysRewriteMode;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.sql.parsers.CalciteSqlParser;


/// Completes the order of a GROUP BY query on its group-by expressions, so that groups the query ranks alike still have
/// one order: every server and the broker then keep the same groups, and the result is the same on every run. The
/// group-by expressions the query does not order on are appended, ascending and in the GROUP BY order, after its own
/// ORDER BY terms, which keep their place, direction and null ordering; a query without an ORDER BY is ordered on all
/// its group-by expressions.
///
/// Which queries are rewritten depends on the [OrderByGroupKeysRewriteMode]:
/// - `AUTO`, the default: a query the servers then merge in the sorted combine, as
///   `QueryContext.shouldSortAggregateUnderSafeTrim()` decides: without HAVING, with an ORDER BY on group-by
///   expressions alone or none, and with a `LIMIT` below `sortAggregateLimitThreshold`. Ordered on exactly its group-by
///   expressions without HAVING, the query is safe to trim (`QueryContext.isUnsafeTrim()` false): each segment keeps
///   only `LIMIT` groups, and each returned group is complete as long as no segment reaches `numGroupsLimit`. Other
///   queries go as written.
/// - `ON`: every query, including one ordered on an aggregate, with HAVING, or with a `LIMIT` at or above the
///   threshold. Only the ordering is forced: the servers pick the combine, and whether they may keep only `LIMIT`
///   groups, from the rewritten query as from any other.
/// - `OFF`: none.
///
/// Without an ORDER BY, a server stops adding groups once it holds enough of them for the result, so two servers can
/// keep different groups, and a group the broker returns can miss the values of the servers that dropped it. Ordered
/// on the group keys, every segment, server and the broker keep the smallest keys. With HAVING, or a `LIMIT` at or
/// above the threshold, the servers would not take the sorted combine, and in the other combines the ordered query
/// keeps more groups than the query as written and sorts them, which costs more memory and time, so `AUTO` leaves such
/// a query as written.
///
/// A GROUPING SETS, ROLLUP or CUBE query is left as written in every mode: its visible group-by expressions do not
/// tell apart every group it returns, and without an ORDER BY the servers keep all its groups, so none of them misses
/// values.
///
/// This rewriter is not in [QueryRewriterFactory#DEFAULT_QUERY_REWRITERS_CLASS_NAMES]. The single-stage broker applies
/// it to the query it sends to the servers, in the mode of the query option `orderByGroupKeysRewriteMode`, or else of
/// the broker config `pinot.broker.query.order.by.group.keys.rewrite.mode`, so materialized view definitions and the
/// multi-stage engine are unchanged. [#rewrite(PinotQuery)] rewrites in `AUTO`.
///
/// E.g., in `AUTO` and `ON`:
/// SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col1 DESC LIMIT 10
///   --> SELECT col1, col2, SUM(col3) FROM foo GROUP BY col1, col2 ORDER BY col1 DESC, col2 LIMIT 10
/// SELECT col1, SUM(col2) FROM foo GROUP BY col1 LIMIT 10
///   --> SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY col1 LIMIT 10
/// in `ON` only:
/// SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC LIMIT 10
///   --> SELECT col1, SUM(col2) FROM foo GROUP BY col1 ORDER BY SUM(col2) DESC, col1 LIMIT 10
///
/// This rewriter is stateless and thread-safe; each invocation mutates its own query.
public class OrderByGroupKeysRewriter implements QueryRewriter {

  /// Rewrites the query in [OrderByGroupKeysRewriteMode#AUTO].
  @Override
  public PinotQuery rewrite(PinotQuery pinotQuery) {
    return rewrite(pinotQuery, OrderByGroupKeysRewriteMode.AUTO);
  }

  /// Rewrites the query if `mode` lets it, see [OrderByGroupKeysRewriteMode].
  public PinotQuery rewrite(PinotQuery pinotQuery, OrderByGroupKeysRewriteMode mode) {
    if (mode == OrderByGroupKeysRewriteMode.OFF || pinotQuery.getGroupByListSize() == 0
        || pinotQuery.getGroupingSets() != null) {
      return pinotQuery;
    }
    // TODO: Also order, in AUTO, a query without ORDER BY that has HAVING or a LIMIT at or above the threshold. It
    //       needs a separate combine algorithm for a deterministic ordering, since ordered it costs much more in the
    //       existing combines than as written.
    if (mode == OrderByGroupKeysRewriteMode.AUTO && !isSortedCombineOnceOrdered(pinotQuery)) {
      return pinotQuery;
    }
    appendMissingGroupKeys(pinotQuery);
    return pinotQuery;
  }

  /// Whether the servers merge the query in the sorted combine once it is ordered on all its group-by expressions:
  /// without HAVING, with an ORDER BY on group-by expressions alone or none, and with a `LIMIT` below
  /// `sortAggregateLimitThreshold`.
  private static boolean isSortedCombineOnceOrdered(PinotQuery pinotQuery) {
    if (pinotQuery.getHavingExpression() != null || !isLimitBelowSortAggregateLimitThreshold(pinotQuery)) {
      return false;
    }
    if (pinotQuery.getOrderByListSize() > 0) {
      Set<Expression> groupByExpressions = new HashSet<>(pinotQuery.getGroupByList());
      for (Expression orderBy : pinotQuery.getOrderByList()) {
        if (!groupByExpressions.contains(CalciteSqlParser.removeOrderByFunctions(orderBy))) {
          return false;
        }
      }
    }
    return true;
  }

  /// Appends to the query's ORDER BY, ascending and in the GROUP BY order, each group-by expression it does not order
  /// on; a query without an ORDER BY gets one on all of them. Each appended term is on a copy of the group-by
  /// expression, as the parser builds a written ORDER BY, so that a later rewrite of one list does not change the
  /// other.
  private static void appendMissingGroupKeys(PinotQuery pinotQuery) {
    int numOrderBys = pinotQuery.getOrderByListSize();
    List<Expression> orderByList = new ArrayList<>(numOrderBys + pinotQuery.getGroupByListSize());
    Set<Expression> ordered = new HashSet<>();
    if (numOrderBys > 0) {
      for (Expression orderBy : pinotQuery.getOrderByList()) {
        orderByList.add(orderBy);
        ordered.add(CalciteSqlParser.removeOrderByFunctions(orderBy));
      }
    }
    for (Expression groupBy : pinotQuery.getGroupByList()) {
      if (ordered.add(groupBy)) {
        orderByList.add(RequestUtils.getFunctionExpression(CalciteSqlParser.ASC, groupBy.deepCopy()));
      }
    }
    if (orderByList.size() > numOrderBys) {
      pinotQuery.setOrderByList(orderByList);
    }
  }

  /// Reads `sortAggregateLimitThreshold` as the servers read it. An invalid value leaves the query unchanged, for the
  /// servers to reject.
  private static boolean isLimitBelowSortAggregateLimitThreshold(PinotQuery pinotQuery) {
    Map<String, String> queryOptions = pinotQuery.getQueryOptions();
    Integer sortAggregateLimitThreshold;
    try {
      sortAggregateLimitThreshold =
          queryOptions != null ? QueryOptionsUtils.getSortAggregateLimitThreshold(queryOptions) : null;
    } catch (IllegalArgumentException e) {
      return false;
    }
    return pinotQuery.getLimit() < (sortAggregateLimitThreshold != null ? sortAggregateLimitThreshold
        : Server.DEFAULT_SORT_AGGREGATE_LIMIT_THRESHOLD);
  }
}
