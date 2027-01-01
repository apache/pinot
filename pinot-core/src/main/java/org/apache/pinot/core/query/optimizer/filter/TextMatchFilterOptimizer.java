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
package org.apache.pinot.core.query.optimizer.filter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.sql.FilterKind;


/// The `TextMatchFilterOptimizer` merges the `TEXT_MATCH` predicates on the same column within an `AND` or `OR` into
/// one predicate, so that Lucene evaluates them in a single search.
///
/// A query string that analyzes to no term, such as one of only stop words, matches no document as a predicate of its
/// own, but Lucene drops it when it is a clause of a larger query. Dropping a clause selects the same documents only
/// where the clause is joined with `OR` or `AND NOT`, so the predicates are only merged in these ways:
/// - Within an `OR`, the predicates that are not negated are merged into `TEXT_MATCH(col, '(a) OR (b)')`.
/// - Within an `AND`, negated predicates are merged with at most one predicate that is not negated, into
///   `TEXT_MATCH(col, '(a) AND NOT (b)')`, or into `NOT TEXT_MATCH(col, '(a) OR (b)')` when there is none.
///
/// The other predicates are kept as they are: the negated ones within an `OR`, and all the predicates on a column of
/// which two or more within an `AND` are not negated. Merging them would join clauses with `AND`, and `(a) AND (b)`
/// selects the documents matching `a` when `b` analyzes to no term.
///
/// NOTE: This optimizer follows the [FlattenAndOrFilterOptimizer], so all the AND/OR filters are already
///       flattened.
/// NOTE: This optimizer does not optimize TEXT_MATCH expressions that have options (third parameter)
public class TextMatchFilterOptimizer implements FilterOptimizer {
  private static final String SPACE = " ";

  @Override
  public Expression optimize(Expression filterExpression, @Nullable Schema schema) {
    return filterExpression.getType() == ExpressionType.FUNCTION ? optimize(filterExpression) : filterExpression;
  }

  private Expression optimize(Expression filterExpression) {
    Function function = filterExpression.getFunctionCall();
    if (function == null) {
      return filterExpression;
    }

    // no optimization can be performed unless the function is an OR, AND, or NOT
    String operator = function.getOperator();
    if (!operator.equals(FilterKind.OR.name()) && !operator.equals(FilterKind.AND.name()) && !operator.equals(
        FilterKind.NOT.name())) {
      return filterExpression;
    }

    List<Expression> children = function.getOperands();
    children.replaceAll(this::optimize);
    if (operator.equals(FilterKind.NOT.name())) {
      return filterExpression;
    }

    // Collect the TEXT_MATCH filters without options (third parameter) for each identifier, negated or not
    List<Expression> newChildren = new ArrayList<>();
    Map<Expression, List<Expression>> textMatchMap = new HashMap<>();
    for (Expression child : children) {
      Function textMatchFunction = getTextMatchFunction(child);
      if (textMatchFunction != null && textMatchFunction.getOperands().size() == 2) {
        textMatchMap.computeIfAbsent(textMatchFunction.getOperands().get(0), k -> new ArrayList<>()).add(child);
      } else {
        newChildren.add(child);
      }
    }

    boolean merged = false;
    for (Map.Entry<Expression, List<Expression>> entry : textMatchMap.entrySet()) {
      merged |= operator.equals(FilterKind.AND.name())
          ? mergeWithinAnd(entry.getKey(), entry.getValue(), newChildren)
          : mergeWithinOr(entry.getKey(), entry.getValue(), newChildren);
    }
    if (!merged) {
      return filterExpression;
    }
    return newChildren.size() == 1 ? newChildren.get(0) : RequestUtils.getFunctionExpression(operator, newChildren);
  }

  /// Returns the `TEXT_MATCH` function of a `TEXT_MATCH` filter or of its negation, `null` for any other filter.
  @Nullable
  private static Function getTextMatchFunction(Expression filterExpression) {
    Function function = filterExpression.getFunctionCall();
    if (function != null && function.getOperator().equals(FilterKind.NOT.name())) {
      function = function.getOperands().get(0).getFunctionCall();
    }
    return function != null && function.getOperator().equals(FilterKind.TEXT_MATCH.name()) ? function : null;
  }

  /// Adds to `newChildren` the filters replacing the `TEXT_MATCH` filters on one column within an `AND`, and returns
  /// whether the filters are merged.
  private static boolean mergeWithinAnd(Expression identifier, List<Expression> textMatches,
      List<Expression> newChildren) {
    int numTextMatches = textMatches.size();
    int numNegated = 0;
    for (Expression textMatch : textMatches) {
      if (isNegated(textMatch)) {
        numNegated++;
      }
    }
    if (numTextMatches == 1 || numTextMatches - numNegated > 1) {
      newChildren.addAll(textMatches);
      return false;
    }
    List<String> clauses = new ArrayList<>(numTextMatches);
    if (numNegated == numTextMatches) {
      for (Expression textMatch : textMatches) {
        clauses.add(wrapWithParentheses(getSearchQuery(textMatch)));
      }
      newChildren.add(RequestUtils.getFunctionExpression(FilterKind.NOT.name(),
          getTextMatchExpression(identifier, FilterKind.OR, clauses)));
    } else {
      for (Expression textMatch : textMatches) {
        String clause = wrapWithParentheses(getSearchQuery(textMatch));
        clauses.add(isNegated(textMatch) ? FilterKind.NOT.name() + SPACE + clause : clause);
      }
      newChildren.add(getTextMatchExpression(identifier, FilterKind.AND, clauses));
    }
    return true;
  }

  /// Adds to `newChildren` the filters replacing the `TEXT_MATCH` filters on one column within an `OR`, and returns
  /// whether some of the filters are merged.
  private static boolean mergeWithinOr(Expression identifier, List<Expression> textMatches,
      List<Expression> newChildren) {
    List<String> clauses = new ArrayList<>(textMatches.size());
    for (Expression textMatch : textMatches) {
      if (!isNegated(textMatch)) {
        clauses.add(wrapWithParentheses(getSearchQuery(textMatch)));
      }
    }
    if (clauses.size() < 2) {
      newChildren.addAll(textMatches);
      return false;
    }
    for (Expression textMatch : textMatches) {
      if (isNegated(textMatch)) {
        newChildren.add(textMatch);
      }
    }
    newChildren.add(getTextMatchExpression(identifier, FilterKind.OR, clauses));
    return true;
  }

  private static boolean isNegated(Expression textMatch) {
    return textMatch.getFunctionCall().getOperator().equals(FilterKind.NOT.name());
  }

  /// Returns the search query of a `TEXT_MATCH` filter or of its negation.
  private static String getSearchQuery(Expression textMatch) {
    Function function = textMatch.getFunctionCall();
    if (isNegated(textMatch)) {
      function = function.getOperands().get(0).getFunctionCall();
    }
    return function.getOperands().get(1).getLiteral().getStringValue();
  }

  private static Expression getTextMatchExpression(Expression identifier, FilterKind operator, List<String> clauses) {
    return RequestUtils.getFunctionExpression(FilterKind.TEXT_MATCH.name(), identifier,
        RequestUtils.getLiteralExpression(String.join(SPACE + operator.name() + SPACE, clauses)));
  }

  private static String wrapWithParentheses(String expression) {
    return "(" + expression + ")";
  }
}
