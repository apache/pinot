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
package org.apache.pinot.sql.parsers;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDelete;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlIntervalLiteral;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOrderBy;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSetOption;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlBetweenOperator;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlLikeOperator;
import org.apache.calcite.sql.parser.SqlAbstractParserImpl;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pinot.common.function.scalar.arithmetic.NegateScalarFunction;
import org.apache.pinot.common.request.DataSource;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.Join;
import org.apache.pinot.common.request.JoinType;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.request.context.GroupingSets;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils.SqlOptionsMode;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.parser.GrowingCharStream;
import org.apache.pinot.sql.parsers.parser.SqlInsertFromFile;
import org.apache.pinot.sql.parsers.parser.SqlParserImpl;
import org.apache.pinot.sql.parsers.parser.SqlParserImplConstants;
import org.apache.pinot.sql.parsers.parser.SqlPinotCreateMaterializedView;
import org.apache.pinot.sql.parsers.parser.SqlPinotCreateTable;
import org.apache.pinot.sql.parsers.parser.SqlPinotDropMaterializedView;
import org.apache.pinot.sql.parsers.parser.SqlPinotDropTable;
import org.apache.pinot.sql.parsers.parser.SqlPinotShowCreateMaterializedView;
import org.apache.pinot.sql.parsers.parser.SqlPinotShowCreateTable;
import org.apache.pinot.sql.parsers.parser.SqlPinotShowMaterializedViews;
import org.apache.pinot.sql.parsers.parser.SqlPinotShowTables;
import org.apache.pinot.sql.parsers.parser.Token;
import org.apache.pinot.sql.parsers.rewriter.QueryRewriter;
import org.apache.pinot.sql.parsers.rewriter.QueryRewriterFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class CalciteSqlParser {
  private CalciteSqlParser() {
  }

  public static final String ASC = "asc";
  public static final String DESC = "desc";
  public static final String NULLS_LAST = "nullslast";
  public static final String NULLS_FIRST = "nullsfirst";
  public static final ImmutableSet<String> ORDER_BY_FUNCTIONS = ImmutableSet.of(ASC, DESC, NULLS_LAST, NULLS_FIRST);
  public static final List<QueryRewriter> QUERY_REWRITERS = new ArrayList<>(QueryRewriterFactory.getQueryRewriters());
  // TODO: Add the ability to configure the parser's maximum identifier length via configuration if needed in the future
  public static final int CALCITE_SQL_PARSER_IDENTIFIER_MAX_LENGTH = 1024;
  /// Upper bound on the number of grouping sets a single query may expand to (guards against CUBE blow-up);
  /// shared with the multi-stage plan conversion.
  public static final int MAX_GROUPING_SETS = GroupingSets.MAX_GROUPING_SETS;
  private static final Logger LOGGER = LoggerFactory.getLogger(CalciteSqlParser.class);

  // To Keep the backward compatibility with 'OPTION' Functionality in PQL, which is used to
  // provide more hints for query processing.
  //
  // PQL syntax is: `OPTION (<key> = <value>)`
  //
  // Multiple OPTIONs is also supported by:
  // `OPTION (<k1> = <v1>, <k2> = <v2>, <k3> = <v3>)`
  // Start at OPTION itself so the unanchored search does not rescan leading whitespace.
  private static final Pattern OPTIONS_REGEX_PATTEN =
      Pattern.compile("option\\s*+\\(([^)]++)\\)\\s*+;?\\s*+\\Z", Pattern.CASE_INSENSITIVE);

  public static SqlNodeAndOptions compileToSqlNodeAndOptions(String sql)
      throws SqlCompilationException {
    long parseStartTimeNs = System.nanoTime();

    sql = ParserUtils.sanitizeSql(sql);

    // extract and remove OPTIONS string
    SqlOptionsMode legacyOptionSyntaxMode = QueryOptionsUtils.getLegacyOptionSyntaxMode();
    List<String> options = List.of();
    // Where the suffix dropped in IGNORE mode sits in the original statement, kept only to fail a DELETE (its options
    // configure it) without materializing the option text for the statements that discard it
    String originalSql = sql;
    int ignoredOptionsStart = -1;
    int ignoredOptionsEnd = -1;
    if (legacyOptionSyntaxMode == SqlOptionsMode.IGNORE) {
      // IGNORE differs from the other modes: the options are never applied, so a single regex pass both detects and
      // strips the suffix, which is anchored to the end of the statement and so matches at most once, and the common
      // no-suffix path pays for one scan without materializing an option list
      Matcher matcher = OPTIONS_REGEX_PATTEN.matcher(sql);
      if (matcher.find()) {
        ignoredOptionsStart = matcher.start(1);
        ignoredOptionsEnd = matcher.end(1);
        sql = stripLegacyOptionSuffix(sql, matcher.start());
      }
    } else {
      options = extractOptionsFromSql(sql);
      if (!options.isEmpty()) {
        if (legacyOptionSyntaxMode == SqlOptionsMode.REJECT) {
          throw new SqlCompilationException("Legacy OPTION(...) query options are not allowed on this cluster, use "
              + "'SET <key> = <value>;' statements instead: " + options);
        }
        sql = removeOptionsFromSql(sql);
      }
    }

    try {
      SqlParserImpl sqlParser = newSqlParser(sql);
      SqlNodeList sqlNodeList = sqlParser.parseSqlStmtList();
      sqlNodeList = (SqlNodeList) PostgreSqlCastRewriter.rewrite(sqlNodeList);
      // Extract OPTION statements from sql.
      SqlNodeAndOptions sqlNodeAndOptions = extractSqlNodeAndOptions(sqlNodeList);
      // Dropping a DELETE option (e.g. dryRun) would change its effect
      if (ignoredOptionsStart >= 0 && sqlNodeAndOptions.getSqlNode() instanceof SqlDelete) {
        throw new SqlCompilationException("Legacy OPTION(...) options are ignored on this cluster, use "
            + "'SET <key> = <value>;' statements to configure DELETE: OPTION("
            + originalSql.substring(ignoredOptionsStart, ignoredOptionsEnd) + ")");
      }
      // add legacy OPTIONS keyword-based options
      if (!options.isEmpty()) {
        Map<String, String> optionMap = extractOptionsMap(options);
        if (sqlNodeAndOptions.getSqlType() == PinotSqlType.DQL) {
          // No-op unless the broker enables query option validation. DML (e.g.
          // INSERT INTO FILE OPTION(taskName=...)) carries free-form task/FS properties, like DML SET.
          QueryOptionsUtils.validateSqlQueryOptions(optionMap);
        }
        sqlNodeAndOptions.setExtraOptions(optionMap);
      }
      sqlNodeAndOptions.setParseTimeNs(System.nanoTime() - parseStartTimeNs);
      return sqlNodeAndOptions;
    } catch (Throwable e) {
      throw new SqlCompilationException("Caught exception while parsing query: " + sql + ": " + e.getMessage(), e);
    }
  }

  /// Extracts SQL `SET` statements and the legacy `OPTION(...)` suffix without building the executable statement's AST.
  /// Uses the same lexer and option parser as [#compileToSqlNodeAndOptions(String)], including quoted identifiers,
  /// literals, comments, and scoped `ALTER SESSION/SYSTEM SET` statements. `SET` options take precedence over `OPTION`.
  ///
  /// This is not SQL validation: executable statements and broker query-option policies must still be validated by the
  /// broker. In particular, successfully extracting options does not mean the SQL is executable.
  public static Map<String, String> extractQueryOptions(String sql) {
    sql = ParserUtils.sanitizeSql(sql);
    List<String> legacyOptions = List.of();
    Matcher matcher = OPTIONS_REGEX_PATTEN.matcher(sql);
    if (matcher.find()) {
      SqlOptionsMode legacyOptionSyntaxMode = QueryOptionsUtils.getLegacyOptionSyntaxMode();
      if (legacyOptionSyntaxMode != SqlOptionsMode.IGNORE) {
        legacyOptions = List.of(matcher.group(1));
        if (legacyOptionSyntaxMode == SqlOptionsMode.REJECT) {
          throw new SqlCompilationException("Legacy OPTION(...) query options are not allowed on this cluster, use "
              + "'SET <key> = <value>;' statements instead: " + legacyOptions);
        }
      }
      sql = stripLegacyOptionSuffix(sql, matcher.start());
    }
    try {
      Map<String, String> options = new HashMap<>();
      SqlParserImpl sqlParser = newSqlParser(sql);
      SqlParserPos lastSeparator = findLastInternalSeparator(sql);
      Token token = sqlParser.getToken(1);
      while (token.kind != SqlParserImplConstants.EOF) {
        if (token.kind == SqlParserImplConstants.SET || token.kind == SqlParserImplConstants.RESET
            || (token.kind == SqlParserImplConstants.ALTER
                && (sqlParser.getToken(2).kind == SqlParserImplConstants.SESSION
                    || sqlParser.getToken(2).kind == SqlParserImplConstants.SYSTEM)
                && (sqlParser.getToken(3).kind == SqlParserImplConstants.SET
                    || sqlParser.getToken(3).kind == SqlParserImplConstants.RESET))) {
          extractSetOption((SqlSetOption) sqlParser.SqlStmt(), options);
          token = sqlParser.getToken(1);
          if (token.kind != SqlParserImplConstants.EOF && token.kind != SqlParserImplConstants.SEMICOLON) {
            throw new SqlCompilationException("Expected ';' after SET query option");
          }
        } else {
          // Skip the body if no later SET can follow. Otherwise use the lexer to distinguish statement separators
          // from semicolons in literals and comments.
          if (token.beginLine > lastSeparator.getLineNum()
              || (token.beginLine == lastSeparator.getLineNum()
                  && token.beginColumn > lastSeparator.getColumnNum())) {
            break;
          }
          while (token.kind != SqlParserImplConstants.EOF && token.kind != SqlParserImplConstants.SEMICOLON) {
            sqlParser.getNextToken();
            token = sqlParser.getToken(1);
          }
        }
        if (token.kind == SqlParserImplConstants.EOF) {
          break;
        }
        sqlParser.getNextToken();
        token = sqlParser.getToken(1);
      }
      Map<String, String> resolvedOptions = QueryOptionsUtils.resolveCaseInsensitiveOptions(options);
      if (!legacyOptions.isEmpty()) {
        QueryOptionsUtils.resolveCaseInsensitiveOptions(extractOptionsMap(legacyOptions))
            .forEach(resolvedOptions::putIfAbsent);
      }
      return resolvedOptions;
    } catch (Throwable e) {
      throw new SqlCompilationException(
          "Caught exception while extracting query options: " + sql + ": " + e.getMessage(), e);
    }
  }

  private static SqlParserPos findLastInternalSeparator(String sql) {
    // A terminal semicolon cannot introduce another statement.
    int offset = sql.lastIndexOf(';', sql.length() - 2);
    if (offset < 0) {
      return SqlParserPos.ZERO;
    }
    // Match JavaCC's CR, LF and CRLF line endings. newSqlParser sets the tab size to one.
    int line = 1;
    int lineStart = 0;
    for (int i = 0; i < offset; i++) {
      char c = sql.charAt(i);
      if (c == '\n' || (c == '\r' && sql.charAt(i + 1) != '\n')) {
        line++;
        lineStart = i + 1;
      }
    }
    return new SqlParserPos(line, offset - lineStart + 1);
  }

  private static void extractSetOption(SqlSetOption sqlNode, Map<String, String> options) {
    List<SqlNode> operandList = sqlNode.getOperandList();
    SqlIdentifier key = (SqlIdentifier) operandList.get(1);
    SqlLiteral value = (SqlLiteral) operandList.get(2);
    options.put(key.getSimple(), value.toValue());
  }

  private static SqlNodeAndOptions extractSqlNodeAndOptions(SqlNodeList sqlNodeList) {
    PinotSqlType sqlType = null;
    SqlNode statementNode = null;
    Map<String, String> options = new HashMap<>();
    for (SqlNode sqlNode : sqlNodeList) {
      if (sqlNode instanceof SqlExplain && ((SqlExplain) sqlNode).getExplicandum() instanceof SqlDelete) {
        // Otherwise classified as a query, which fails later with a cast error when the DELETE is compiled
        throw new SqlCompilationException("EXPLAIN is not supported for DELETE");
      }
      if (sqlNode instanceof SqlInsertFromFile || sqlNode instanceof SqlDelete) {
        // extract DML statement (execution statement)
        if (sqlType == null) {
          sqlType = PinotSqlType.DML;
          statementNode = sqlNode;
        } else {
          throw new SqlCompilationException("SqlNode with executable statement already exist with type: " + sqlType);
        }
      } else if (sqlNode instanceof SqlPinotShowTables
          || sqlNode instanceof SqlPinotShowMaterializedViews
          || sqlNode instanceof SqlPinotCreateTable
          || sqlNode instanceof SqlPinotShowCreateTable
          || sqlNode instanceof SqlPinotDropTable
          || sqlNode instanceof SqlPinotCreateMaterializedView
          || sqlNode instanceof SqlPinotShowCreateMaterializedView
          || sqlNode instanceof SqlPinotDropMaterializedView) {
        // Pinot-native DDL statements; the controller dispatches these via the DDL endpoint.
        // Ordering: Catalog → Table → Materialized View, lifecycle CREATE → SHOW CREATE → DROP,
        // matching `DdlOperation` and `DdlCompiler#compile`.
        if (sqlType == null) {
          sqlType = PinotSqlType.DDL;
          statementNode = sqlNode;
        } else {
          throw new SqlCompilationException("SqlNode with executable statement already exist with type: " + sqlType);
        }
      } else if (sqlNode instanceof SqlSetOption) {
        // extract options, these are non-execution statements
        extractSetOption((SqlSetOption) sqlNode, options);
      } else {
        // default extract query statement (execution statement)
        if (sqlType == null) {
          sqlType = PinotSqlType.DQL;
          statementNode = sqlNode;
        } else {
          throw new SqlCompilationException("SqlNode with executable statement already exist with type: " + sqlType);
        }
      }
    }
    if (sqlType == null) {
      throw new SqlCompilationException("SqlNode with executable statement not found!");
    }
    if (sqlType == PinotSqlType.DQL) {
      // No-op unless the broker enables query option validation. DML (e.g. INSERT INTO FILE) carries
      // free-form task/FS properties via SET, and REST/JSON queryOptions never reach this path.
      QueryOptionsUtils.validateSqlQueryOptions(options);
    }
    return new SqlNodeAndOptions(statementNode, sqlType, QueryOptionsUtils.resolveCaseInsensitiveOptions(options));
  }

  public static PinotQuery compileToPinotQuery(String sql)
      throws SqlCompilationException {
    return compileToPinotQuery(compileToSqlNodeAndOptions(sql));
  }

  /// Stored MV definitions and partitioned subqueries can also be compiled by an older node that drops the unit.
  public static PinotQuery compileWithoutIntervals(String sql) {
    SqlNodeAndOptions parsed = compileToSqlNodeAndOptions(sql);
    parsed.getSqlNode().accept(new SqlBasicVisitor<Void>() {
      @Override
      public Void visit(SqlCall call) {
        if (call.getKind() == SqlKind.INTERVAL) {
          throw new SqlCompilationException("Use explicit milliseconds or TIMESTAMPADD instead of INTERVAL");
        }
        return super.visit(call);
      }

      @Override
      public Void visit(SqlLiteral literal) {
        if (literal instanceof SqlIntervalLiteral) {
          throw new SqlCompilationException("INTERVAL is unsafe in SQL recompiled across versions. Use explicit "
              + "milliseconds or TIMESTAMPADD instead");
        }
        return null;
      }
    });
    return compileToPinotQuery(parsed);
  }

  /// Should only be used for testing query rewriters.
  public static PinotQuery compileToPinotQueryWithoutRewrites(String sql) {
    return compileWithoutRewrite(compileToSqlNodeAndOptions(sql).getSqlNode());
  }

  public static PinotQuery compileToPinotQuery(SqlNodeAndOptions sqlNodeAndOptions) {
    // Compile SqlNode into PinotQuery
    PinotQuery pinotQuery = compileSqlNodeToPinotQuery(sqlNodeAndOptions.getSqlNode());
    // Set query options into PinotQuery
    pinotQuery.setQueryOptions(sqlNodeAndOptions.getOptions());
    return pinotQuery;
  }

  static void validate(PinotQuery pinotQuery)
      throws SqlCompilationException {
    validateGroupByClause(pinotQuery);
    validateDistinctQuery(pinotQuery);
    if (pinotQuery.isSetFilterExpression()) {
      validateFilter(pinotQuery.getFilterExpression());
    }
  }

  private static void validateGroupByClause(PinotQuery pinotQuery)
      throws SqlCompilationException {
    boolean hasGroupByClause = pinotQuery.getGroupByList() != null;
    Set<Expression> groupByExprs = hasGroupByClause ? new HashSet<>(pinotQuery.getGroupByList()) : null;
    validateHavingClause(pinotQuery, hasGroupByClause, groupByExprs);
    int aggregateExprCount = 0;
    for (Expression selectExpression : pinotQuery.getSelectList()) {
      if (isAggregateExpression(selectExpression)) {
        aggregateExprCount++;
      } else if (hasGroupByClause && expressionOutsideGroupByList(selectExpression, groupByExprs)) {
        throw new SqlCompilationException(
            "'" + RequestUtils.prettyPrint(selectExpression) + "' should be functionally dependent on the columns "
                + "used in GROUP BY clause.");
      }
    }

    // block mixture of aggregate and non-aggregate expression when group by is absent
    int nonAggregateExprCount = pinotQuery.getSelectListSize() - aggregateExprCount;
    if (!hasGroupByClause && aggregateExprCount > 0 && nonAggregateExprCount > 0) {
      throw new SqlCompilationException("Columns and Aggregate functions can't co-exist without GROUP BY clause");
    }
    // Sanity check on group by clause shouldn't contain aggregate expression.
    if (hasGroupByClause) {
      for (Expression groupByExpression : pinotQuery.getGroupByList()) {
        if (isAggregateExpression(groupByExpression)) {
          throw new SqlCompilationException("Aggregate expression '" + RequestUtils.prettyPrint(groupByExpression)
              + "' is not allowed in GROUP BY clause.");
        }
      }
    }

    // A GROUPING SETS / ROLLUP / CUBE query must contain at least one aggregation (in SELECT, HAVING or
    // ORDER-BY): without one the engine would execute it as a selection query and silently ignore the grouping
    // sets. Note that GROUPING() / GROUPING_ID() are not aggregation functions. (Plain non-aggregation GROUP BY
    // queries are rewritten to DISTINCT by NonAggregationGroupByToDistinctQueryRewriter, but that rewrite cannot
    // represent multiple grouping sets.)
    if (pinotQuery.getGroupingSets() != null && aggregateExprCount == 0 && !hasAggregationOutsideSelect(
        pinotQuery)) {
      throw new SqlCompilationException(
          "GROUP BY GROUPING SETS / ROLLUP / CUBE requires at least one aggregation function in the query");
    }
    // GROUPING()/GROUPING_ID() pack one bit per argument into an INT, so a single call accepts at most 31
    // arguments (a per-call limit — the number of grouping columns is unlimited). Reject at compile time so the
    // user gets a clear error instead of a mid-execution failure from the shared value computation.
    if (pinotQuery.getGroupingSets() != null) {
      for (Expression selectExpression : pinotQuery.getSelectList()) {
        validateGroupingFunctionArgs(selectExpression);
      }
      if (pinotQuery.getHavingExpression() != null) {
        validateGroupingFunctionArgs(pinotQuery.getHavingExpression());
      }
      if (pinotQuery.getOrderByList() != null) {
        for (Expression orderBy : pinotQuery.getOrderByList()) {
          validateGroupingFunctionArgs(orderBy);
        }
      }
    }
  }

  /// Rejects a HAVING clause that the single-stage engine would otherwise drop.
  ///
  /// HAVING is evaluated only while reducing a GROUP BY aggregation. Applied to any other shape the predicate used to
  /// be discarded silently, so the query answered as if the clause were absent.
  ///
  /// A HAVING clause imposes grouping semantics: without a GROUP BY the whole table becomes a single group. Every
  /// expression in HAVING, and in the SELECT list of a query with no GROUP BY, must therefore be an aggregation, a
  /// literal, or functionally dependent on the GROUP BY columns -- the rule the multi-stage engine applies through
  /// Calcite ("Expression 'x' is not being grouped").
  ///
  /// A GROUP BY carrying no aggregation anywhere is rejected on top of that rule. The engine has no grouping operator
  /// for such a query: [org.apache.pinot.sql.parsers.rewriter.NonAggregationGroupByToDistinctQueryRewriter] turns it
  /// into a DISTINCT, which has no reduce step that can evaluate a HAVING filter. Moving the predicate into WHERE
  /// would be equivalent for a single-valued grouping column, but not for a multi-valued one -- GROUP BY builds one
  /// group per value while WHERE keeps whole rows -- and the rewriter has no schema to tell them apart. The
  /// multi-stage engine does support this shape.
  private static void validateHavingClause(PinotQuery pinotQuery, boolean hasGroupByClause,
      @Nullable Set<Expression> groupByExprs)
      throws SqlCompilationException {
    Expression havingExpression = pinotQuery.getHavingExpression();
    if (havingExpression == null) {
      return;
    }
    Set<Expression> groupedExprs = hasGroupByClause ? groupByExprs : Set.of();
    Expression ungrouped = findUngroupedReference(havingExpression, groupedExprs);
    if (ungrouped != null) {
      throw new SqlCompilationException("'" + RequestUtils.prettyPrint(ungrouped) + "' in HAVING clause must "
          + (hasGroupByClause ? "be inside an aggregate or functionally dependent on the columns used in GROUP BY "
              + "clause." : "be inside an aggregate: with no GROUP BY clause the whole table is a single group."));
    }
    if (!hasGroupByClause) {
      for (Expression selectExpression : pinotQuery.getSelectList()) {
        Expression ungroupedSelect = findUngroupedReference(selectExpression, groupedExprs);
        if (ungroupedSelect != null) {
          throw new SqlCompilationException("'" + RequestUtils.prettyPrint(ungroupedSelect) + "' must be inside an "
              + "aggregate: with a HAVING clause and no GROUP BY clause the whole table is a single group.");
        }
      }
      return;
    }
    if (!hasAggregation(pinotQuery)) {
      throw new SqlCompilationException("HAVING is not supported on a GROUP BY query without an aggregation in the "
          + "single-stage query engine. Move the predicate to the WHERE clause, or use the multi-stage query engine.");
    }
  }

  /// Returns the first identifier the engine cannot resolve once rows have been grouped: one that is neither a
  /// grouping column nor an argument of an aggregation. Returns `null` when every reference is resolvable.
  ///
  /// This deliberately differs from [#expressionOutsideGroupByList], which accepts an expression as soon as it
  /// *contains* an aggregation anywhere. That is too permissive for HAVING: `HAVING COUNT(*) > amount` contains
  /// COUNT(*), but `amount` still has no single value per group, and the reducer fails on it at run time with a
  /// message naming the GROUP BY clause the user did not write.
  @Nullable
  private static Expression findUngroupedReference(Expression expr, Set<Expression> groupByExprs) {
    if (expr.getType() == ExpressionType.LITERAL || groupByExprs.contains(expr)) {
      return null;
    }
    Function function = expr.getFunctionCall();
    if (function == null) {
      // An identifier that is not a grouping column.
      return expr;
    }
    if (AggregationFunctionType.isAggregationFunction(function.getOperator())) {
      // Arguments are aggregated away, so they do not have to be grouping columns.
      return null;
    }
    if (function.getOperator().equalsIgnoreCase(SqlKind.FILTER.lowerName)) {
      // A filtered aggregation, COUNT(*) FILTER (WHERE ...). The engine resolves it like any other aggregation, and
      // its predicate is evaluated per row while aggregating, so it may reference columns that are not grouped.
      return null;
    }
    List<Expression> operands = function.getOperands();
    if (operands == null) {
      return null;
    }
    // For an alias only the aliased value matters; the alias itself is not a column reference.
    List<Expression> toCheck = function.getOperator().equals("as") ? operands.subList(0, 1) : operands;
    for (Expression operand : toCheck) {
      Expression ungrouped = findUngroupedReference(operand, groupByExprs);
      if (ungrouped != null) {
        return ungrouped;
      }
    }
    return null;
  }

  /// Returns `true` if an aggregation appears anywhere the engine would compute one: the SELECT list, the HAVING
  /// clause or the ORDER-BY list.
  private static boolean hasAggregation(PinotQuery pinotQuery) {
    for (Expression selectExpression : pinotQuery.getSelectList()) {
      if (isAggregateExpression(selectExpression)) {
        return true;
      }
    }
    if (pinotQuery.getHavingExpression() != null && isAggregateExpression(pinotQuery.getHavingExpression())) {
      return true;
    }
    if (pinotQuery.getOrderByList() != null) {
      for (Expression orderByExpression : pinotQuery.getOrderByList()) {
        if (isAggregateExpression(orderByExpression)) {
          return true;
        }
      }
    }
    return false;
  }

  /// Recursively rejects GROUPING() / GROUPING_ID() calls with more than
  /// [GroupingSets#MAX_GROUPING_FUNCTION_ARGS] arguments (the packed INT bit width).
  private static void validateGroupingFunctionArgs(Expression expression) {
    Function function = expression.getFunctionCall();
    if (function == null) {
      return;
    }
    if (GroupingSets.isGroupingFunction(function.getOperator())
        && function.getOperandsSize() > GroupingSets.MAX_GROUPING_FUNCTION_ARGS) {
      throw new SqlCompilationException(
          "GROUPING / GROUPING_ID supports at most " + GroupingSets.MAX_GROUPING_FUNCTION_ARGS + " arguments, got "
              + function.getOperandsSize());
    }
    if (function.getOperands() != null) {
      for (Expression operand : function.getOperands()) {
        validateGroupingFunctionArgs(operand);
      }
    }
  }

  /// Returns true if the HAVING clause or any ORDER-BY expression contains an aggregation.
  private static boolean hasAggregationOutsideSelect(PinotQuery pinotQuery) {
    if (pinotQuery.getHavingExpression() != null && isAggregateExpression(pinotQuery.getHavingExpression())) {
      return true;
    }
    if (pinotQuery.getOrderByList() != null) {
      for (Expression orderBy : pinotQuery.getOrderByList()) {
        if (isAggregateExpression(orderBy)) {
          return true;
        }
      }
    }
    return false;
  }

  /*
   * Validate DISTINCT queries:
   * - No GROUP-BY clause
   * - LIMIT must be positive
   * - ORDER-BY columns (if exist) should be included in the DISTINCT columns
   */
  private static void validateDistinctQuery(PinotQuery pinotQuery)
      throws SqlCompilationException {
    List<Expression> selectList = pinotQuery.getSelectList();
    if (selectList.size() == 1) {
      Function function = selectList.get(0).getFunctionCall();
      if (function != null && function.getOperator().equals("distinct")) {
        if (CollectionUtils.isNotEmpty(pinotQuery.getGroupByList())) {
          // TODO: Explore if DISTINCT should be supported with GROUP BY
          throw new IllegalStateException("DISTINCT with GROUP BY is currently not supported");
        }
        if (pinotQuery.getLimit() <= 0) {
          // TODO: Consider changing it to SELECTION query for LIMIT 0
          throw new IllegalStateException("DISTINCT must have positive LIMIT");
        }
        List<Expression> orderByList = pinotQuery.getOrderByList();
        if (orderByList != null) {
          List<Expression> distinctExpressions = getAliasLeftExpressionsFromDistinctExpression(function);
          for (Expression orderByExpression : orderByList) {
            // NOTE: Order-by is always a Function with the ordering of the Expression
            if (!distinctExpressions.contains(removeOrderByFunctions(orderByExpression))) {
              throw new IllegalStateException("ORDER-BY columns should be included in the DISTINCT columns");
            }
          }
        }
      }
    }
  }

  /*
   * Throws an exception if the filter's rhs has NULL because:
   * - Predicate evaluator and pruning do not have NULL support.
   * - It is not useful to have NULL in the filter's rhs.
   *   - For most of the filters (e.g. EQUALS, GREATER_THAN, LIKE), the rhs being NULL leads to no record matched.
   *   - For IN, adding NULL to the rhs list does not change the matched records.
   *   - For NOT IN, adding NULL to the rhs list leads to no record matched.
   */
  private static void validateFilter(Expression filterExpression) {
    if (!filterExpression.isSetFunctionCall()) {
      return;
    }
    String operator = filterExpression.getFunctionCall().getOperator();
    if (operator.equals(FilterKind.AND.name()) || operator.equals(FilterKind.OR.name()) || operator.equals(
        FilterKind.NOT.name())) {
      for (Expression filter : filterExpression.getFunctionCall().getOperands()) {
        validateFilter(filter);
      }
    } else if (operator.equals(FilterKind.SEMANTIC_MATCH.name())) {
      // SEMANTIC_MATCH(column, 'query text', topK) — validated here, rewritten by QueryRewriter
      List<Expression> smOperands = filterExpression.getFunctionCall().getOperands();
      if (smOperands.size() < 2 || smOperands.size() > 3) {
        throw new IllegalStateException(
            "SEMANTIC_MATCH requires 2 or 3 arguments: SEMANTIC_MATCH(column, 'query text'[, topK])");
      }
      if (!smOperands.get(0).isSetIdentifier()) {
        throw new IllegalStateException(
            "The first argument of SEMANTIC_MATCH must be a column identifier");
      }
      if (!smOperands.get(1).isSetLiteral() || smOperands.get(1).getLiteral().isSetNullValue()) {
        throw new IllegalStateException(
            "The second argument of SEMANTIC_MATCH must be a non-null string literal (query text)");
      }
      if (smOperands.size() == 3 && !smOperands.get(2).isSetLiteral()) {
        throw new IllegalStateException(
            "The third argument of SEMANTIC_MATCH must be an integer literal (topK)");
      }
    } else if (operator.equals(FilterKind.VECTOR_SIMILARITY.name())) {
      Expression vectorIdentifier = filterExpression.getFunctionCall().getOperands().get(0);
      if (!vectorIdentifier.isSetIdentifier()) {
        throw new IllegalStateException("The first argument of VECTOR_SIMILARITY must be an identifier of float array, "
            + "the signature is VECTOR_SIMILARITY(float[], float[], int).");
      }
      Expression vectorLiteral = filterExpression.getFunctionCall().getOperands().get(1);
      /*
       * Array Literal could be either:
       * 1. a function of type 'ARRAYVALUECONSTRUCTOR' with operands of float/double
       * 2. a float/double array literals
       * Also check in
       * {@link org.apache.pinot.sql.parsers.rewriter.PredicateComparisonRewriter#updateFunctionExpression(Expression)}
       */
      if ((vectorLiteral.isSetFunctionCall() && !vectorLiteral.getFunctionCall().getOperator().equalsIgnoreCase(
          "arrayvalueconstructor"))
          || (vectorLiteral.isSetLiteral() && !vectorLiteral.getLiteral().isSetFloatArrayValue()
          && !vectorLiteral.getLiteral().isSetDoubleArrayValue())) {
        throw new IllegalStateException("The second argument of VECTOR_SIMILARITY must be a float/double array "
            + "literal, the signature is VECTOR_SIMILARITY(float[], float[], int)");
      }
      if (filterExpression.getFunctionCall().getOperands().size() == 3) {
        Expression topK = filterExpression.getFunctionCall().getOperands().get(2);
        if (!topK.isSetLiteral()) {
          throw new IllegalStateException("The third argument of VECTOR_SIMILARITY must be an integer literal, "
              + "the signature is VECTOR_SIMILARITY(float[], float[], int)");
        }
      }
    } else if (operator.equals(FilterKind.VECTOR_SIMILARITY_RADIUS.name())) {
      Expression vectorIdentifier = filterExpression.getFunctionCall().getOperands().get(0);
      if (!vectorIdentifier.isSetIdentifier()) {
        throw new IllegalStateException(
            "The first argument of VECTOR_SIMILARITY_RADIUS must be an identifier of float array, "
                + "the signature is VECTOR_SIMILARITY_RADIUS(float[], float[], float).");
      }
      Expression vectorLiteral = filterExpression.getFunctionCall().getOperands().get(1);
      if ((vectorLiteral.isSetFunctionCall() && !vectorLiteral.getFunctionCall().getOperator().equalsIgnoreCase(
          "arrayvalueconstructor"))
          || (vectorLiteral.isSetLiteral() && !vectorLiteral.getLiteral().isSetFloatArrayValue()
          && !vectorLiteral.getLiteral().isSetDoubleArrayValue())) {
        throw new IllegalStateException(
            "The second argument of VECTOR_SIMILARITY_RADIUS must be a float/double array "
                + "literal, the signature is VECTOR_SIMILARITY_RADIUS(float[], float[], float)");
      }
      if (filterExpression.getFunctionCall().getOperands().size() == 3) {
        Expression threshold = filterExpression.getFunctionCall().getOperands().get(2);
        if (!threshold.isSetLiteral()) {
          throw new IllegalStateException(
              "The third argument of VECTOR_SIMILARITY_RADIUS must be a numeric literal, "
                  + "the signature is VECTOR_SIMILARITY_RADIUS(float[], float[], float)");
        }
      }
    } else {
      List<Expression> operands = filterExpression.getFunctionCall().getOperands();
      for (int i = 1; i < operands.size(); i++) {
        if (operands.get(i).getLiteral().isSetNullValue()) {
          throw new IllegalStateException("Using NULL in " + operator + " filter is not supported");
        }
      }
    }
  }

  private static List<Expression> getAliasLeftExpressionsFromDistinctExpression(Function function) {
    List<Expression> operands = function.getOperands();
    List<Expression> expressions = new ArrayList<>(operands.size());
    for (Expression operand : operands) {
      if (isAsFunction(operand)) {
        expressions.add(operand.getFunctionCall().getOperands().get(0));
      } else {
        expressions.add(operand);
      }
    }
    return expressions;
  }

  /// Check recursively if an expression contains any reference not appearing in the GROUP BY clause.
  private static boolean expressionOutsideGroupByList(Expression expr, Set<Expression> groupByExprs) {
    // return early for Literal, Aggregate and if we have an exact match
    if (expr.getType() == ExpressionType.LITERAL || isAggregateExpression(expr) || groupByExprs.contains(expr)) {
      return false;
    }
    Function function = expr.getFunctionCall();
    // function expression
    if (function != null) {
      // for Alias function, check the actual value
      if (function.getOperator().equals("as")) {
        return expressionOutsideGroupByList(function.getOperands().get(0), groupByExprs);
      }
      // Expression is invalid if any of its children is invalid
      return function.getOperands().stream().anyMatch(e -> expressionOutsideGroupByList(e, groupByExprs));
    }
    return true;
  }

  public static boolean isAggregateExpression(Expression expression) {
    Function functionCall = expression.getFunctionCall();
    if (functionCall != null) {
      String operator = functionCall.getOperator();
      if (AggregationFunctionType.isAggregationFunction(operator)) {
        return true;
      }
      if (functionCall.getOperandsSize() > 0) {
        for (Expression operand : functionCall.getOperands()) {
          if (isAggregateExpression(operand)) {
            return true;
          }
        }
      }
    }
    return false;
  }

  public static boolean isAsFunction(Expression expression) {
    Function function = expression.getFunctionCall();
    return function != null && function.getOperator().equals("as");
  }

  /// Extract all the identifiers from given expressions.
  ///
  /// @param expressions
  /// @param excludeAs if true, ignores the right side identifier for AS function.
  /// @return all the identifier names.
  public static Set<String> extractIdentifiers(List<Expression> expressions, boolean excludeAs) {
    Set<String> identifiers = new HashSet<>();
    for (Expression expression : expressions) {
      Identifier identifier = expression.getIdentifier();
      if (identifier != null) {
        identifiers.add(identifier.getName());
        continue;
      }
      Function function = expression.getFunctionCall();
      if (function != null) {
        if (excludeAs && function.getOperator().equals("as")) {
          identifiers.addAll(extractIdentifiers(List.of(function.getOperands().get(0)), true));
        } else {
          identifiers.addAll(extractIdentifiers(function.getOperands(), excludeAs));
        }
      }
    }
    return identifiers;
  }

  /// Compiles a String expression into [Expression].
  ///
  /// @param expression String expression.
  /// @return [Expression] equivalent of the string.
  ///
  /// @throws SqlCompilationException if String is not a valid expression.
  public static Expression compileToExpression(String expression) {
    SqlNode sqlNode;
    try {
      SqlParserImpl sqlParser = newSqlParser(expression);
      sqlNode = sqlParser.parseSqlExpressionEof();
    } catch (Throwable e) {
      throw new SqlCompilationException("Caught exception while parsing expression: " + expression, e);
    }
    // Outside the try: the rewriter already throws SqlCompilationException, and wrapping it would drop its message.
    sqlNode = PostgreSqlCastRewriter.rewrite(sqlNode);
    return toExpression(sqlNode);
  }

  /// Compiles an expression that is already parsed, e.g. the condition of a parsed statement, into [Expression].
  ///
  /// The node is normalized like the String expression of [#compileToExpression(String)] (PostgreSQL `::` casts are
  /// rewritten in place, see `PostgreSqlCastRewriter`), so both overloads compile the same SQL into the same
  /// [Expression]. The rewrite is idempotent, so a node from [#compileToSqlNodeAndOptions] is left unchanged.
  ///
  /// @throws SqlCompilationException if the node is not a supported expression.
  public static Expression compileToExpression(SqlNode sqlNode) {
    return toExpression(PostgreSqlCastRewriter.rewrite(sqlNode));
  }

  @VisibleForTesting
  static SqlParserImpl newSqlParser(String sql) {
    // Reads long tokens, e.g. a multi-MB IdSet literal, in linear time
    SqlParserImpl sqlParser = GrowingCharStream.newParser(sql);
    sqlParser.switchTo(SqlAbstractParserImpl.LexicalState.DQID);
    // TODO: convert to MySQL conformance once we retired most of the un-tested BABEL tokens
    sqlParser.setConformance(SqlConformanceEnum.BABEL);
    sqlParser.setTabSize(1);
    sqlParser.setQuotedCasing(Casing.UNCHANGED);
    sqlParser.setUnquotedCasing(Casing.UNCHANGED);
    sqlParser.setIdentifierMaxLength(CALCITE_SQL_PARSER_IDENTIFIER_MAX_LENGTH);
    return sqlParser;
  }

  public static PinotQuery compileSqlNodeToPinotQuery(SqlNode sqlNode) {
    PinotQuery pinotQuery = compileWithoutRewrite(sqlNode);
    queryRewrite(pinotQuery);
    return pinotQuery;
  }

  private static PinotQuery compileWithoutRewrite(SqlNode sqlNode) {
    PinotQuery pinotQuery = new PinotQuery();
    if (sqlNode instanceof SqlExplain) {
      // Extract sql node for the query
      sqlNode = ((SqlExplain) sqlNode).getExplicandum();
      pinotQuery.setExplain(true);
    }

    SqlSelect selectNode;
    if (sqlNode instanceof SqlOrderBy) {
      // Store order-by info into the select sql node
      SqlOrderBy orderByNode = (SqlOrderBy) sqlNode;
      selectNode = (SqlSelect) orderByNode.query;
      selectNode.setOrderBy(orderByNode.orderList);
      selectNode.setFetch(orderByNode.fetch);
      selectNode.setOffset(orderByNode.offset);
    } else {
      selectNode = (SqlSelect) sqlNode;
    }

    // SELECT
    if (selectNode.getModifierNode(SqlSelectKeyword.DISTINCT) != null) {
      // SELECT DISTINCT
      if (selectNode.getGroup() != null) {
        // TODO: explore support for GROUP BY with DISTINCT
        throw new SqlCompilationException("DISTINCT with GROUP BY is not supported");
      }
      pinotQuery.setSelectList(convertDistinctSelectList(selectNode.getSelectList()));
    } else {
      pinotQuery.setSelectList(convertSelectList(selectNode.getSelectList()));
    }
    // FROM
    SqlNode fromNode = selectNode.getFrom();
    if (fromNode != null) {
      pinotQuery.setDataSource(compileToDataSource(fromNode));
    }
    // WHERE
    SqlNode whereNode = selectNode.getWhere();
    if (whereNode != null) {
      pinotQuery.setFilterExpression(toExpression(whereNode));
    }
    // GROUP-BY
    SqlNodeList groupByNodeList = selectNode.getGroup();
    if (groupByNodeList != null) {
      setGroupByListAndGroupingSets(pinotQuery, groupByNodeList);
    }
    // HAVING
    SqlNode havingNode = selectNode.getHaving();
    if (havingNode != null) {
      pinotQuery.setHavingExpression(toExpression(havingNode));
    }
    // QUALIFY
    // QUALIFY filters rows after the window functions of the SELECT list are evaluated, the way HAVING filters them
    // after aggregation. The single-stage engine has no window functions, and PinotQuery has no field to carry the
    // predicate, so it must be rejected rather than left unread: an unread QUALIFY is a silently wrong answer.
    if (selectNode.getQualify() != null) {
      throw new SqlCompilationException("QUALIFY is not supported by the single-stage query engine. Use the "
          + "multi-stage query engine to filter on the result of a window function. If the predicate does not "
          + "reference a window function, rewrite it as a WHERE clause (to filter on columns) or as a HAVING clause "
          + "(to filter on aggregates of a GROUP BY query).");
    }
    // ORDER-BY
    SqlNodeList orderByNodeList = selectNode.getOrderList();
    if (orderByNodeList != null) {
      pinotQuery.setOrderByList(convertOrderByList(orderByNodeList));
    }
    // LIMIT
    SqlNode limitNode = selectNode.getFetch();
    if (limitNode != null) {
      pinotQuery.setLimit(((SqlNumericLiteral) limitNode).intValue(false));
    }
    // OFFSET
    SqlNode offsetNode = selectNode.getOffset();
    if (offsetNode != null) {
      pinotQuery.setOffset(((SqlNumericLiteral) offsetNode).intValue(false));
    }

    return pinotQuery;
  }

  private static DataSource compileToDataSource(SqlNode sqlNode) {
    DataSource dataSource = new DataSource();
    switch (sqlNode.getKind()) {
      case IDENTIFIER:
        dataSource.setTableName(sqlNode.toString());
        break;
      case AS:
        List<SqlNode> operandList = ((SqlBasicCall) sqlNode).getOperandList();
        dataSource.setSubquery(compileSqlNodeToPinotQuery(operandList.get(0)));
        dataSource.setTableName(operandList.get(1).toString());
        break;
      case SELECT:
      case ORDER_BY:
        dataSource.setSubquery(compileSqlNodeToPinotQuery(sqlNode));
        break;
      case JOIN:
        dataSource.setJoin(compileToJoin((SqlJoin) sqlNode));
        break;
      default:
        throw new IllegalStateException("Unsupported SQL node kind as DataSource: " + sqlNode.getKind());
    }
    return dataSource;
  }

  private static Join compileToJoin(SqlJoin sqlJoin) {
    Join join = new Join();
    switch (sqlJoin.getJoinType()) {
      case COMMA:
      case INNER:
        join.setType(JoinType.INNER);
        break;
      case LEFT:
        join.setType(JoinType.LEFT);
        break;
      case RIGHT:
        join.setType(JoinType.RIGHT);
        break;
      case FULL:
        join.setType(JoinType.FULL);
        break;
      default:
        throw new IllegalStateException("Unsupported join type: " + sqlJoin.getJoinType());
    }
    join.setLeft(compileToDataSource(sqlJoin.getLeft()));
    join.setRight(compileToDataSource(sqlJoin.getRight()));
    switch (sqlJoin.getConditionType()) {
      case ON:
        join.setCondition(toExpression(sqlJoin.getCondition()));
        break;
      case NONE:
        break;
      default:
        throw new IllegalStateException("Unsupported join condition type: " + sqlJoin.getConditionType());
    }
    return join;
  }

  public static void queryRewrite(PinotQuery pinotQuery) {
    for (QueryRewriter queryRewriter : QUERY_REWRITERS) {
      pinotQuery = queryRewriter.rewrite(pinotQuery);
    }
    // Validate
    validate(pinotQuery);
  }

  /// Applies a specific query rewriter to the given PinotQuery and validates the result.
  /// This method searches for a rewriter by class name and applies it to transform the query.
  ///
  /// @param pinotQuery the query to be rewritten
  /// @param rewriterClass the class name of the query rewriter to apply
  /// @throws IllegalArgumentException if no rewriter with the specified class name is found
  public static void queryRewrite(PinotQuery pinotQuery, Class<? extends QueryRewriter> rewriterClass) {
    QueryRewriter queryRewriter = QUERY_REWRITERS.stream()
        .filter(rewriter -> rewriter.getClass().equals(rewriterClass))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("Query rewriter not found: " + rewriterClass.getName()));
    queryRewriter.rewrite(pinotQuery);
    validate(pinotQuery);
  }


  @Deprecated
  private static List<String> extractOptionsFromSql(String sql) {
    List<String> results = new ArrayList<>();
    Matcher matcher = OPTIONS_REGEX_PATTEN.matcher(sql);
    while (matcher.find()) {
      results.add(matcher.group(1));
    }
    return results;
  }

  @Deprecated
  private static String removeOptionsFromSql(String sql) {
    Matcher matcher = OPTIONS_REGEX_PATTEN.matcher(sql);
    return matcher.find() ? stripLegacyOptionSuffix(sql, matcher.start()) : sql;
  }

  private static String stripLegacyOptionSuffix(String sql, int optionStart) {
    // Preserve the same ASCII whitespace removal as the old leading \s* in the suffix matcher.
    while (optionStart > 0) {
      char c = sql.charAt(optionStart - 1);
      if (c != ' ' && (c < '\t' || c > '\r')) {
        break;
      }
      optionStart--;
    }
    return sql.substring(0, optionStart);
  }

  @Deprecated
  private static Map<String, String> extractOptionsMap(List<String> optionsStatements) {
    Map<String, String> options = new HashMap<>();
    for (String optionsStatement : optionsStatements) {
      for (String option : optionsStatement.split(",")) {
        final String[] splits = option.split("=");
        if (splits.length != 2) {
          throw new SqlCompilationException("OPTION statement requires two parts separated by '='");
        }
        options.put(splits[0].trim(), splits[1].trim());
      }
    }
    return options;
  }

  private static List<Expression> convertDistinctSelectList(SqlNodeList selectList) {
    // NOTE: Create an ArrayList because we might need to modify the list later
    List<Expression> selectExpr = new ArrayList<>(1);
    selectExpr.add(convertDistinctAndSelectListToFunctionExpression(selectList));
    return selectExpr;
  }

  private static List<Expression> convertSelectList(SqlNodeList selectList) {
    List<Expression> selectExpr = new ArrayList<>(selectList.size());
    for (SqlNode sqlNode : selectList) {
      selectExpr.add(toExpression(sqlNode));
    }
    return selectExpr;
  }

  /// Converts the GROUP BY clause into [PinotQuery#groupByList] and (when grouping constructs are
  /// present) [PinotQuery#groupingSets].
  ///
  /// For a plain GROUP BY (no ROLLUP / CUBE / GROUPING SETS) this behaves exactly like
  /// [#convertSelectList] and leaves `groupingSets` unset, so non-grouping-set queries are
  /// unchanged. When grouping constructs are present, the grouping elements are cross-multiplied into the
  /// canonical, de-duplicated list of grouping sets (standard SQL semantics, e.g.
  /// `GROUP BY a, ROLLUP(b, c)` produces `{a,b,c}, {a,b}, {a}`); the ordered, de-duplicated
  /// union of all participating columns is stored as `groupByList`, and each grouping set is stored
  /// as the sorted list of its participating union-column indexes, an empty list being the grand-total set
  /// `()`.
  private static void setGroupByListAndGroupingSets(PinotQuery pinotQuery, SqlNodeList groupByNodeList) {
    boolean hasGroupingConstruct = false;
    for (SqlNode node : groupByNodeList) {
      if (isGroupingConstruct(node.getKind())) {
        hasGroupingConstruct = true;
        break;
      }
    }
    if (!hasGroupingConstruct) {
      pinotQuery.setGroupByList(convertSelectList(groupByNodeList));
      return;
    }

    /// Cross-multiply the grouping elements: the overall grouping sets are the union of one chosen set from
    /// each grouping element. Start with a single empty set (the multiplicative identity).
    List<LinkedHashSet<Expression>> combinedSets = new ArrayList<>();
    combinedSets.add(new LinkedHashSet<>());
    for (SqlNode element : groupByNodeList) {
      List<List<Expression>> elementSets = parseGroupingElement(element);
      List<LinkedHashSet<Expression>> next = new ArrayList<>(combinedSets.size() * elementSets.size());
      for (LinkedHashSet<Expression> prefix : combinedSets) {
        for (List<Expression> choice : elementSets) {
          LinkedHashSet<Expression> merged = new LinkedHashSet<>(prefix);
          merged.addAll(choice);
          next.add(merged);
        }
      }
      if (next.size() > MAX_GROUPING_SETS) {
        throw new SqlCompilationException(
            "GROUPING SETS / ROLLUP / CUBE expands to more than " + MAX_GROUPING_SETS + " grouping sets");
      }
      combinedSets = next;
    }

    /// Build the ordered, de-duplicated union of all participating columns (first-appearance order).
    LinkedHashMap<Expression, Integer> unionIndex = new LinkedHashMap<>();
    for (LinkedHashSet<Expression> set : combinedSets) {
      for (Expression expr : set) {
        unionIndex.computeIfAbsent(expr, k -> unionIndex.size());
      }
    }
    pinotQuery.setGroupByList(new ArrayList<>(unionIndex.keySet()));

    /// Encode each grouping set as the sorted list of its participating union-column indexes (mirroring
    /// Calcite's per-set column bitset, so the number of grouping columns is unlimited), de-duplicating
    /// overlapping sets produced by CUBE/ROLLUP. An empty list is the grand-total set (). A set's position in
    /// the list is its ordinal — the value the engine carries in the synthetic $groupingId discriminator.
    Set<List<Integer>> seen = new HashSet<>();
    List<List<Integer>> groupingSets = new ArrayList<>();
    for (LinkedHashSet<Expression> set : combinedSets) {
      List<Integer> columnIndexes = new ArrayList<>(set.size());
      for (Expression expr : set) {
        columnIndexes.add(unionIndex.get(expr));
      }
      Collections.sort(columnIndexes);
      if (seen.add(columnIndexes)) {
        groupingSets.add(columnIndexes);
      }
    }
    pinotQuery.setGroupingSets(groupingSets);
  }

  private static boolean isGroupingConstruct(SqlKind kind) {
    return kind == SqlKind.ROLLUP || kind == SqlKind.CUBE || kind == SqlKind.GROUPING_SETS;
  }

  /// Expands a single grouping element into the list of grouping sets it represents (each set is an ordered
  /// list of column expressions; the empty list is the grand-total set).
  /// - `ROLLUP(l1, ..., ln)` -> the n+1 prefixes `{l1..ln}, {l1..ln-1}, ..., {l1}, {}`
  /// - `CUBE(l1, ..., ln)` -> the power set of the n levels
  /// - `GROUPING SETS(g1, ..., gm)` -> the concatenation of each operand's expansion (operands may be
  ///   nested ROLLUP/CUBE/GROUPING SETS or ordinary sets)
  /// - an ordinary grouping element (a single column or a parenthesized list) -> a single set
  private static List<List<Expression>> parseGroupingElement(SqlNode node) {
    switch (node.getKind()) {
      case ROLLUP: {
        List<List<Expression>> levels = parseLevels((SqlCall) node);
        List<List<Expression>> sets = new ArrayList<>(levels.size() + 1);
        for (int numLevels = levels.size(); numLevels >= 0; numLevels--) {
          List<Expression> set = new ArrayList<>();
          for (int i = 0; i < numLevels; i++) {
            set.addAll(levels.get(i));
          }
          sets.add(set);
        }
        return sets;
      }
      case CUBE: {
        List<List<Expression>> levels = parseLevels((SqlCall) node);
        int numLevels = levels.size();
        /// Guard the shift against overflow (1L << 64 wraps to 1) before comparing against the set-count cap.
        if (numLevels >= Integer.SIZE - 1 || (1L << numLevels) > MAX_GROUPING_SETS) {
          throw new SqlCompilationException(
              "CUBE expands to more than " + MAX_GROUPING_SETS + " grouping sets");
        }
        List<List<Expression>> sets = new ArrayList<>(1 << numLevels);
        for (int mask = (1 << numLevels) - 1; mask >= 0; mask--) {
          List<Expression> set = new ArrayList<>();
          for (int i = 0; i < numLevels; i++) {
            if ((mask & (1 << i)) != 0) {
              set.addAll(levels.get(i));
            }
          }
          sets.add(set);
        }
        return sets;
      }
      case GROUPING_SETS: {
        List<List<Expression>> sets = new ArrayList<>();
        for (SqlNode operand : ((SqlCall) node).getOperandList()) {
          sets.addAll(parseGroupingElement(operand));
        }
        return sets;
      }
      default:
        /// Ordinary grouping element: a single column expression or a parenthesized list of columns.
        return List.of(parseLevel(node));
    }
  }

  /// Parses each operand of a ROLLUP/CUBE call into a "level" (a level may be a single column or a
  /// parenthesized list of columns that roll up together).
  private static List<List<Expression>> parseLevels(SqlCall call) {
    List<List<Expression>> levels = new ArrayList<>(call.getOperandList().size());
    for (SqlNode operand : call.getOperandList()) {
      levels.add(parseLevel(operand));
    }
    return levels;
  }

  /// Parses a single grouping level/set node into its column expressions. Handles a parenthesized list
  /// (modeled by Calcite as either a [SqlNodeList] or a ROW call), and a bare single column. An empty
  /// parenthesized list yields an empty column list (the grand-total set).
  private static List<Expression> parseLevel(SqlNode node) {
    if (node instanceof SqlNodeList) {
      SqlNodeList list = (SqlNodeList) node;
      List<Expression> columns = new ArrayList<>(list.size());
      for (SqlNode column : list) {
        columns.add(toExpression(column));
      }
      return columns;
    }
    if (node.getKind() == SqlKind.ROW) {
      List<SqlNode> operands = ((SqlCall) node).getOperandList();
      List<Expression> columns = new ArrayList<>(operands.size());
      for (SqlNode column : operands) {
        columns.add(toExpression(column));
      }
      return columns;
    }
    return List.of(toExpression(node));
  }

  private static List<Expression> convertOrderByList(SqlNodeList orderList) {
    List<Expression> orderByExpr = new ArrayList<>(orderList.size());
    for (SqlNode sqlNode : orderList) {
      orderByExpr.add(convertOrderBy(sqlNode, true));
    }
    return orderByExpr;
  }

  private static Expression convertOrderBy(SqlNode node, boolean createAscExpression) {
    // If the order is ASC, the SqlNode will not have an ASC operator. In this case we need to create an ASC function in
    // the expression.
    // The SqlNode puts the NULLS FIRST/LAST operator in an outer level of the DESC operator.
    Expression expression;
    if (node.getKind() == SqlKind.NULLS_LAST) {
      SqlBasicCall basicCall = (SqlBasicCall) node;
      expression =
          RequestUtils.getFunctionExpression(NULLS_LAST, convertOrderBy(basicCall.getOperandList().get(0), true));
    } else if (node.getKind() == SqlKind.NULLS_FIRST) {
      SqlBasicCall basicCall = (SqlBasicCall) node;
      expression =
          RequestUtils.getFunctionExpression(NULLS_FIRST, convertOrderBy(basicCall.getOperandList().get(0), true));
    } else if (node.getKind() == SqlKind.DESCENDING) {
      SqlBasicCall basicCall = (SqlBasicCall) node;
      expression = RequestUtils.getFunctionExpression(DESC, convertOrderBy(basicCall.getOperandList().get(0), false));
    } else if (createAscExpression) {
      expression = RequestUtils.getFunctionExpression(ASC, toExpression(node));
    } else {
      return toExpression(node);
    }
    return expression;
  }

  /// DISTINCT is implemented as an aggregation function so need to take the select list items
  /// and convert them into a single function expression for handing over to execution engine
  /// either as a PinotQuery or BrokerRequest via conversion
  /// @param selectList select list items
  /// @return DISTINCT function expression
  private static Expression convertDistinctAndSelectListToFunctionExpression(SqlNodeList selectList) {
    List<Expression> operands = new ArrayList<>(selectList.size());
    for (SqlNode node : selectList) {
      Expression columnExpression = toExpression(node);
      if (columnExpression.getType() == ExpressionType.IDENTIFIER && columnExpression.getIdentifier().getName()
          .equals("*")) {
        throw new SqlCompilationException(
            "Syntax error: Pinot currently does not support DISTINCT with *. Please specify each column name after "
                + "DISTINCT keyword");
      } else if (columnExpression.getType() == ExpressionType.FUNCTION) {
        if (AggregationFunctionType.isAggregationFunction(columnExpression.getFunctionCall().getOperator())) {
          throw new SqlCompilationException(
              "Syntax error: Use of DISTINCT with aggregation functions is not supported");
        }
      }
      operands.add(columnExpression);
    }
    return RequestUtils.getFunctionExpression("distinct", operands);
  }

  private static Expression toExpression(SqlNode node) {
    LOGGER.debug("Current processing SqlNode: {}, node.getKind(): {}", node, node.getKind());
    switch (node.getKind()) {
      case IDENTIFIER:
        if (((SqlIdentifier) node).isStar()) {
          return RequestUtils.getIdentifierExpression("*");
        }
        if (((SqlIdentifier) node).isSimple()) {
          return RequestUtils.getIdentifierExpression(((SqlIdentifier) node).getSimple());
        }
        return RequestUtils.getIdentifierExpression(node.toString());
      case INTERVAL_QUALIFIER:
        return RequestUtils.getLiteralExpression(node.toString());
      case LITERAL:
        return RequestUtils.getLiteralExpression((SqlLiteral) node);
      case AS:
        SqlBasicCall asFuncSqlNode = (SqlBasicCall) node;
        List<SqlNode> operands = asFuncSqlNode.getOperandList();
        Expression leftExpr = toExpression(operands.get(0));
        SqlNode aliasSqlNode = operands.get(1);
        String aliasName;
        switch (aliasSqlNode.getKind()) {
          case IDENTIFIER:
            aliasName = ((SqlIdentifier) aliasSqlNode).getSimple();
            break;
          case LITERAL:
            aliasName = ((SqlLiteral) aliasSqlNode).toValue();
            break;
          default:
            throw new SqlCompilationException("Unsupported Alias sql node - " + aliasSqlNode);
        }
        Expression rightExpr = RequestUtils.getIdentifierExpression(aliasName);
        // Just return left identifier if both sides are the same identifier.
        if (leftExpr.isSetIdentifier() && rightExpr.isSetIdentifier()) {
          if (leftExpr.getIdentifier().getName().equals(rightExpr.getIdentifier().getName())) {
            return leftExpr;
          }
        }
        return RequestUtils.getFunctionExpression("as", leftExpr, rightExpr);
      case CASE:
        // CASE WHEN Statement is model as a function with variable length parameters.
        // Assume N is number of WHEN Statements, total number of parameters is (2 * N + 1).
        // - N: Convert each WHEN Statement into a function Expression;
        // - N: Convert each THEN Statement into an Expression;
        // - 1: Convert ELSE Statement into an Expression.
        SqlCase caseSqlNode = (SqlCase) node;
        SqlNodeList whenOperands = caseSqlNode.getWhenOperands();
        int numWhenOperands = whenOperands.size();
        SqlNodeList thenOperands = caseSqlNode.getThenOperands();
        Preconditions.checkState(numWhenOperands == thenOperands.size());
        SqlNode elseOperand = caseSqlNode.getElseOperand();
        List<Expression> caseOperands = new ArrayList<>(2 * numWhenOperands + 1);
        for (int i = 0; i < numWhenOperands; i++) {
          caseOperands.add(toExpression(whenOperands.get(i)));
          caseOperands.add(toExpression(thenOperands.get(i)));
        }
        Expression elseExpression = toExpression(elseOperand);
        if (isAggregateExpression(elseExpression)) {
          throw new SqlCompilationException(
              "Aggregation functions inside ELSE Clause is not supported - " + elseExpression);
        }
        caseOperands.add(elseExpression);
        return RequestUtils.getFunctionExpression("case", caseOperands);
      case PLUS:
      case MINUS:
        Expression arithmetic = compileIntervalArithmetic((SqlBasicCall) node);
        return arithmetic != null ? arithmetic : compileFunctionExpression((SqlBasicCall) node);
      case TIMES:
      case DIVIDE:
        Long millis = fixedIntervalMillis(node);
        return millis != null ? RequestUtils.getLiteralExpression(millis)
            : compileFunctionExpression((SqlBasicCall) node);
      case CAST:
        // In standard SQL, INTERVAL '7' DAY casts to the number 7 and not to its milliseconds
        if (isInterval(((SqlBasicCall) node).operand(0))) {
          throw new SqlCompilationException("Unsupported cast of an interval: " + node);
        }
        return compileFunctionExpression((SqlBasicCall) node);
      default:
        if (node instanceof SqlDataTypeSpec) {
          // This is to handle expression like: CAST(col AS INT)
          return RequestUtils.getLiteralExpression(((SqlDataTypeSpec) node).getTypeName().getSimple());
        } else if (node instanceof SqlWindow) {
          // Window definitions appear as operands of OVER calls. PinotQuery does not model window frames directly, but
          // compiling them as literals keeps parsing/table-name extraction from failing on multi-stage window queries.
          return RequestUtils.getLiteralExpression(node.toString());
        } else if (node instanceof SqlBasicCall) {
          return compileFunctionExpression((SqlBasicCall) node);
        } else {
          throw new SqlCompilationException("Unsupported sql node - " + node);
        }
    }
  }

  private static Expression compileFunctionExpression(SqlBasicCall functionNode) {
    SqlKind functionKind = functionNode.getKind();
    boolean negated = false;
    String canonicalName;
    switch (functionKind) {
      case AND:
        return compileAndExpression(functionNode);
      case OR:
        return compileOrExpression(functionNode);
      // BETWEEN and LIKE might be negated (NOT BETWEEN, NOT LIKE)
      case BETWEEN:
        negated = ((SqlBetweenOperator) functionNode.getOperator()).isNegated();
        canonicalName = SqlKind.BETWEEN.name();
        break;
      case LIKE:
        negated = ((SqlLikeOperator) functionNode.getOperator()).isNegated();
        canonicalName = SqlKind.LIKE.name();
        break;
      case MINUS_PREFIX:
        // SqlKind.MINUS_PREFIX.name() would canonicalize to "minusprefix", which has no matching entry in
        // FunctionRegistry. Map directly to the registered NegateScalarFunction name instead.
        canonicalName = NegateScalarFunction.FUNCTION_NAME;
        break;
      case PLUS_PREFIX:
        // Unary plus is identity -- unwrap to the operand directly (no function node needed).
        return toExpression(functionNode.getOperandList().get(0));
      case OTHER:
      case OTHER_FUNCTION:
      case DOT:
        String functionName = functionNode.getOperator().getName();
        if (functionName.equals("ITEM") || functionName.equals("DOT")) {
          // Calcite parses path expression such as "data[0][1].a.b[0]" into a chain of ITEM and/or DOT
          // functions. Collapse this chain into an identifier.
          StringBuilder pathBuilder = new StringBuilder();
          compilePathExpression(functionNode, pathBuilder);
          return RequestUtils.getIdentifierExpression(pathBuilder.toString());
        }
        canonicalName = RequestUtils.canonicalizeFunctionNamePreservingSpecialKey(functionName);
        if ((functionNode.getFunctionQuantifier() != null) && ("DISTINCT".equals(
            functionNode.getFunctionQuantifier().toString()))) {
          if (canonicalName.equals("count")) {
            canonicalName = "distinctcount";
          } else if (canonicalName.equals("sum")) {
            canonicalName = "distinctsum";
          } else if (canonicalName.equals("avg")) {
            canonicalName = "distinctavg";
          } else if (AggregationFunctionType.isAggregationFunction(canonicalName)) {
            // Aggregation functions other than COUNT, SUM, AVG on DISTINCT are not supported.
            throw new SqlCompilationException("Function '" + functionName + "' on DISTINCT is not supported.");
          }
        }
        break;
      default:
        canonicalName = RequestUtils.canonicalizeFunctionNamePreservingSpecialKey(functionKind.name());
        break;
    }
    // When there is no argument, set an empty list as the operands
    List<SqlNode> childNodes = functionNode.getOperandList();
    List<Expression> operands = new ArrayList<>(childNodes.size());
    for (SqlNode childNode : childNodes) {
      if (childNode instanceof SqlNodeList) {
        for (SqlNode node : (SqlNodeList) childNode) {
          operands.add(toExpression(node));
        }
      } else {
        operands.add(toExpression(childNode));
      }
    }
    if (functionKind == SqlKind.ARRAY_AGG && functionNode.getFunctionQuantifier() != null
        && "DISTINCT".equals(functionNode.getFunctionQuantifier().toString())) {
      Expression distinct = RequestUtils.getLiteralExpression(true);
      int lastIndex = operands.size() - 1;
      if ((operands.size() == 2 || operands.size() == 3) && operands.get(lastIndex).isSetLiteral()
          && operands.get(lastIndex).getLiteral().isSetBoolValue()) {
        operands.set(lastIndex, distinct);
      } else if (operands.size() == 1 || operands.size() == 2) {
        operands.add(distinct);
      }
    }
    ParserUtils.validateFunction(canonicalName, operands);
    Expression functionExpression = RequestUtils.getFunctionExpression(canonicalName, operands);
    if (negated) {
      return RequestUtils.getFunctionExpression(FilterKind.NOT.name(), functionExpression);
    } else {
      return functionExpression;
    }
  }

  /// Fold constant interval arithmetic before a decimal factor is lowered to DOUBLE.
  @Nullable
  private static Long fixedIntervalMillis(SqlNode node) {
    if (!isInterval(node)) {
      return null;
    }
    try {
      BigDecimal value = constantValue(node);
      return value == null ? null : value.longValueExact();
    } catch (ArithmeticException e) {
      throw new SqlCompilationException("Invalid interval scaling: " + node, e);
    }
  }

  @Nullable
  private static BigDecimal constantValue(SqlNode node) {
    if (node instanceof SqlIntervalLiteral && !RequestUtils.isYearMonthInterval(node)) {
      return BigDecimal.valueOf(RequestUtils.getIntervalValue((SqlIntervalLiteral) node));
    }
    if (node instanceof SqlNumericLiteral) {
      return ((SqlNumericLiteral) node).bigDecimalValue();
    }
    if (!(node instanceof SqlCall)) {
      return null;
    }
    SqlCall call = (SqlCall) node;
    switch (call.getKind()) {
      case PLUS_PREFIX:
        return constantValue(call.operand(0));
      case MINUS_PREFIX:
        BigDecimal operand = constantValue(call.operand(0));
        return operand == null ? null : operand.negate();
      case PLUS:
      case MINUS:
      case TIMES:
      case DIVIDE:
        BigDecimal left = constantValue(call.operand(0));
        BigDecimal right = constantValue(call.operand(1));
        if (left == null || right == null) {
          return null;
        }
        BigDecimal result = switch (call.getKind()) {
          case PLUS -> left.add(right);
          case MINUS -> left.subtract(right);
          case TIMES -> left.multiply(right);
          default -> isInterval(node) ? left.divide(right, 0, RoundingMode.DOWN) : left.divide(right);
        };
        // Calcite drops fractional milliseconds at each interval operation.
        return isInterval(node) ? result.setScale(0, RoundingMode.DOWN) : result;
      default:
        return null;
    }
  }

  /// Use TIMESTAMPADD for calendar units and for fixed durations that would otherwise wrap in LONG arithmetic.
  @Nullable
  private static Expression compileIntervalArithmetic(SqlBasicCall functionNode) {
    if (functionNode.operandCount() != 2) {
      return null;
    }
    boolean subtract = functionNode.getKind() == SqlKind.MINUS;
    SqlNode time = functionNode.operand(0);
    SqlNode interval = functionNode.operand(1);
    if (!subtract && isInterval(time)) {
      time = functionNode.operand(1);
      interval = functionNode.operand(0);
    }
    if (!isInterval(interval) || isInterval(time)) {
      return null;
    }
    boolean calendar = RequestUtils.isYearMonthInterval(interval);
    Expression timeExpression = toExpression(time);
    if (!calendar && !isIntegralTime(timeExpression)) {
      // Preserve numeric arithmetic (e.g. AVG) without compiling a chain of additions twice at each level.
      Expression duration = toExpression(interval);
      return functionNode.operand(0) == interval ? RequestUtils.getFunctionExpression("plus", duration, timeExpression)
          : RequestUtils.getFunctionExpression(subtract ? "minus" : "plus", timeExpression, duration);
    }
    Expression offset;
    if (calendar) {
      long months = RequestUtils.getIntervalValue((SqlIntervalLiteral) interval);
      offset = RequestUtils.getLiteralExpression(
          SqlLiteral.createExactNumeric(Long.toString(subtract ? -months : months), SqlParserPos.ZERO));
    } else {
      offset = toExpression(interval);
      if (subtract) {
        offset = RequestUtils.getFunctionExpression(NegateScalarFunction.FUNCTION_NAME, offset);
      }
    }
    return RequestUtils.getFunctionExpression("timestampadd",
        RequestUtils.getLiteralExpression(calendar ? "MONTH" : "MILLISECOND"), offset, timeExpression);
  }

  /// These expressions use unchecked LONG arithmetic during constant folding or post-aggregation.
  private static boolean isIntegralTime(Expression time) {
    if (time.isSetLiteral()) {
      return time.getLiteral().isSetLongValue() || time.getLiteral().isSetIntValue();
    }
    if (time.isSetFunctionCall()) {
      String name = time.getFunctionCall().getOperator();
      return name.equals("minlong") || name.equals("maxlong") || name.equals("sumlong") || name.equals("timestampadd");
    }
    return false;
  }

  /// Returns whether the node is an interval, e.g. `INTERVAL '1' DAY * 2`, and not a time like `ts - INTERVAL '1' DAY`.
  private static boolean isInterval(SqlNode node) {
    if (node instanceof SqlCase) {
      SqlCase sqlCase = (SqlCase) node;
      return sqlCase.getThenOperands().stream().anyMatch(CalciteSqlParser::isInterval)
          || (sqlCase.getElseOperand() != null && isInterval(sqlCase.getElseOperand()));
    }
    if (node instanceof SqlCall && ((SqlCall) node).getOperator().getName().equalsIgnoreCase("COALESCE")) {
      return ((SqlCall) node).getOperandList().stream().anyMatch(CalciteSqlParser::isInterval);
    }
    switch (node.getKind()) {
      case PLUS:
      case MINUS:
        return ((SqlCall) node).getOperandList().stream().allMatch(CalciteSqlParser::isInterval);
      case TIMES:
      case DIVIDE:
      case MINUS_PREFIX:
      case PLUS_PREFIX:
        return ((SqlCall) node).getOperandList().stream().anyMatch(CalciteSqlParser::isInterval);
      default:
        return node instanceof SqlIntervalLiteral;
    }
  }

  /// Convert Calcite operator tree made up of ITEM and DOT functions to an identifier. For example, the operator tree
  /// shown below will be converted to IDENTIFIER "jsoncolumn.data[0][1].a.b[0]".
  ///
  /// ├── ITEM(jsoncolumn.data[0][1].a.b[0])
  /// ├── LITERAL (0)
  /// └── DOT (jsoncolumn.daa[0][1].a.b)
  /// ├── IDENTIFIER (b)
  /// └── DOT (jsoncolumn.data[0][1].a)
  /// ├── IDENTIFIER (a)
  /// └── ITEM (jsoncolumn.data[0][1])
  /// ├── LITERAL (1)
  /// └── ITEM (jsoncolumn.data[0])
  /// ├── LITERAL (1)
  /// └── IDENTIFIER (jsoncolumn.data)
  ///
  /// @param functionNode Root node of the DOT and/or ITEM operator function chain.
  /// @param pathBuilder StringBuilder representation of path represented by DOT and/or ITEM function chain.
  private static void compilePathExpression(SqlBasicCall functionNode, StringBuilder pathBuilder) {
    List<SqlNode> operands = functionNode.getOperandList();

    // Compile first operand of the function (either an identifier or another DOT and/or ITEM function).
    SqlNode operand0 = operands.get(0);
    SqlKind kind0 = operand0.getKind();
    if (kind0 == SqlKind.IDENTIFIER) {
      pathBuilder.append(operand0);
    } else if (kind0 == SqlKind.DOT || kind0 == SqlKind.OTHER_FUNCTION) {
      SqlBasicCall function0 = (SqlBasicCall) operand0;
      String name0 = function0.getOperator().getName();
      if (name0.equals("ITEM") || name0.equals("DOT")) {
        compilePathExpression(function0, pathBuilder);
      } else {
        throw new SqlCompilationException("SELECT list item has bad path expression.");
      }
    } else {
      throw new SqlCompilationException("SELECT list item has bad path expression.");
    }

    // Compile second operand of the function (either an identifier or literal).
    SqlNode operand1 = operands.get(1);
    SqlKind kind1 = operand1.getKind();
    if (kind1 == SqlKind.IDENTIFIER) {
      pathBuilder.append('.').append(((SqlIdentifier) operand1).getSimple());
    } else if (kind1 == SqlKind.LITERAL) {
      pathBuilder.append('[').append(((SqlLiteral) operand1).toValue()).append(']');
    } else {
      throw new SqlCompilationException("SELECT list item has bad path expression.");
    }
  }

  /// Helper method to flatten the operands for the AND expression.
  private static Expression compileAndExpression(SqlBasicCall andNode) {
    List<Expression> operands = new ArrayList<>();
    for (SqlNode childNode : andNode.getOperandList()) {
      if (childNode.getKind() == SqlKind.AND) {
        Expression childAndExpression = compileAndExpression((SqlBasicCall) childNode);
        operands.addAll(childAndExpression.getFunctionCall().getOperands());
      } else {
        operands.add(toExpression(childNode));
      }
    }
    return RequestUtils.getFunctionExpression(FilterKind.AND.name(), operands);
  }

  /// Helper method to flatten the operands for the OR expression.
  private static Expression compileOrExpression(SqlBasicCall orNode) {
    List<Expression> operands = new ArrayList<>();
    for (SqlNode childNode : orNode.getOperandList()) {
      if (childNode.getKind() == SqlKind.OR) {
        Expression childAndExpression = compileOrExpression((SqlBasicCall) childNode);
        operands.addAll(childAndExpression.getFunctionCall().getOperands());
      } else {
        operands.add(toExpression(childNode));
      }
    }
    return RequestUtils.getFunctionExpression(FilterKind.OR.name(), operands);
  }

  public static boolean isLiteralOnlyExpression(Expression e) {
    if (e.getType() == ExpressionType.LITERAL) {
      return true;
    }
    if (e.getType() == ExpressionType.FUNCTION) {
      Function function = e.getFunctionCall();
      if (function.getOperator().equals("as")) {
        return isLiteralOnlyExpression(function.getOperands().get(0));
      }
      return false;
    }
    return false;
  }

  public static Expression removeOrderByFunctions(Expression expression) {
    while (expression.isSetFunctionCall() && ORDER_BY_FUNCTIONS.contains(expression.getFunctionCall().getOperator())) {
      expression = expression.getFunctionCall().getOperands().get(0);
    }
    return expression;
  }

  @Nullable
  public static Boolean isNullsLast(Expression expression) {
    String operator = expression.getFunctionCall().getOperator();
    if (operator.equals(CalciteSqlParser.NULLS_LAST)) {
      return true;
    } else if (operator.equals(CalciteSqlParser.NULLS_FIRST)) {
      return false;
    } else {
      return null;
    }
  }

  public static boolean isAsc(Expression expression, Boolean isNullsLast) {
    if (isNullsLast != null) {
      expression = expression.getFunctionCall().getOperands().get(0);
    }
    return expression.getFunctionCall().getOperator().equals(CalciteSqlParser.ASC);
  }
}
