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
package org.apache.pinot.common.request.context;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.commons.lang3.EnumUtils;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.ExpressionType;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.common.request.context.predicate.EqPredicate;
import org.apache.pinot.common.request.context.predicate.InPredicate;
import org.apache.pinot.common.request.context.predicate.IsNotNullPredicate;
import org.apache.pinot.common.request.context.predicate.IsNullPredicate;
import org.apache.pinot.common.request.context.predicate.JsonMatchPredicate;
import org.apache.pinot.common.request.context.predicate.NotEqPredicate;
import org.apache.pinot.common.request.context.predicate.NotInPredicate;
import org.apache.pinot.common.request.context.predicate.RangePredicate;
import org.apache.pinot.common.request.context.predicate.RegexpLikePredicate;
import org.apache.pinot.common.request.context.predicate.TextMatchPredicate;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityPredicate;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityRadiusPredicate;
import org.apache.pinot.common.utils.RegexpPatternConverterUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.BooleanUtils;
import org.apache.pinot.sql.FilterKind;
import org.apache.pinot.sql.parsers.CalciteSqlParser;


public class RequestContextUtils {
  private RequestContextUtils() {
  }

  /// Converts the given string expression into an {@link ExpressionContext}.
  public static ExpressionContext getExpression(String expression) {
    if (expression.equals("*")) {
      // For 'SELECT *' and 'SELECT COUNT(*)'
      return ExpressionContext.forIdentifier("*");
    } else {
      return getExpression(CalciteSqlParser.compileToExpression(expression));
    }
  }

  /// Converts the given Thrift {@link Expression} into an {@link ExpressionContext}.
  public static ExpressionContext getExpression(Expression thriftExpression) {
    switch (thriftExpression.getType()) {
      case LITERAL:
        return ExpressionContext.forLiteral(thriftExpression.getLiteral());
      case IDENTIFIER:
        return ExpressionContext.forIdentifier(thriftExpression.getIdentifier().getName());
      case FUNCTION:
        return ExpressionContext.forFunction(getFunction(thriftExpression.getFunctionCall()));
      default:
        throw new IllegalStateException();
    }
  }

  /// Converts the given Thrift {@link Function} into a {@link FunctionContext}.
  public static FunctionContext getFunction(Function thriftFunction) {
    String functionName = thriftFunction.getOperator();
    FunctionContext.Type functionType =
        AggregationFunctionType.isAggregationFunction(functionName) ? FunctionContext.Type.AGGREGATION
            : FunctionContext.Type.TRANSFORM;
    List<Expression> operands = thriftFunction.getOperands();
    if (operands != null) {
      List<ExpressionContext> arguments = new ArrayList<>(operands.size());
      for (Expression operand : operands) {
        arguments.add(getExpression(operand));
      }
      return new FunctionContext(functionType, functionName, arguments);
    } else {
      return new FunctionContext(functionType, functionName, List.of());
    }
  }

  /// Converts the given Thrift [Expression] into a [FilterContext].
  ///
  /// NOTE: Currently the query engine only accepts string literals as the right-hand side of the predicate, so we
  ///          always convert the right-hand side expressions into strings. We also update boolean predicates that are
  ///          missing an EQUALS filter operator.
  ///
  /// A boolean test of `TEXT_MATCH` is converted into the filter of the function or its negation, so that
  /// `TEXT_MATCH(col, 'q') = FALSE` and `TEXT_MATCH(col, 'q') IS FALSE` select the same documents as
  /// `NOT TEXT_MATCH(col, 'q')`.
  public static FilterContext getFilter(Expression thriftExpression) {
    Function function = thriftExpression.getFunctionCall();
    // Trim off outer IS_TRUE function as it is redundant
    if (function != null && function.getOperator().equals("istrue")) {
      return getFilter(function.getOperands().get(0));
    } else {
      return getFilterInner(thriftExpression);
    }
  }

  private static FilterContext getFilterInner(Expression thriftExpression) {
    ExpressionType type = thriftExpression.getType();
    switch (type) {
      case FUNCTION:
        Function thriftFunction = thriftExpression.getFunctionCall();
        return getFilterInner(thriftFunction);
      case IDENTIFIER:
        // Convert "WHERE a" to "WHERE a = true"
        return FilterContext.forPredicate(new EqPredicate(getExpression(thriftExpression), "true"));
      case LITERAL:
        return FilterContext.forConstant(new LiteralContext(thriftExpression.getLiteral()).getBooleanValue());
      default:
        throw new IllegalStateException();
    }
  }

  private static FilterContext getFilterInner(Function thriftFunction) {
    FilterContext textMatchFilter = getTextMatchTest(thriftFunction);
    if (textMatchFilter != null) {
      return textMatchFilter;
    }

    String functionOperator = thriftFunction.getOperator();

    // convert "WHERE startsWith(col, 'str')" to "WHERE startsWith(col, 'str') = true"
    if (!EnumUtils.isValidEnum(FilterKind.class, functionOperator)) {
      return FilterContext.forPredicate(
          new EqPredicate(ExpressionContext.forFunction(getFunction(thriftFunction)), "true"));
    }

    FilterKind filterKind = FilterKind.valueOf(thriftFunction.getOperator().toUpperCase());
    List<Expression> operands = thriftFunction.getOperands();
    int numOperands = operands.size();
    switch (filterKind) {
      case AND: {
        List<FilterContext> children = new ArrayList<>(numOperands);
        for (Expression operand : operands) {
          FilterContext filter = getFilterInner(operand);
          if (!filter.isConstant()) {
            children.add(filter);
          } else {
            if (filter.isConstantFalse()) {
              return FilterContext.CONSTANT_FALSE;
            }
          }
        }
        int numChildren = children.size();
        if (numChildren == 0) {
          return FilterContext.CONSTANT_TRUE;
        } else if (numChildren == 1) {
          return children.get(0);
        } else {
          return FilterContext.forAnd(children);
        }
      }
      case OR: {
        List<FilterContext> children = new ArrayList<>(numOperands);
        for (Expression operand : operands) {
          FilterContext filter = getFilterInner(operand);
          if (!filter.isConstant()) {
            children.add(filter);
          } else {
            if (filter.isConstantTrue()) {
              return FilterContext.CONSTANT_TRUE;
            }
          }
        }
        int numChildren = children.size();
        if (numChildren == 0) {
          return FilterContext.CONSTANT_FALSE;
        } else if (numChildren == 1) {
          return children.get(0);
        } else {
          return FilterContext.forOr(children);
        }
      }
      case NOT: {
        assert numOperands == 1;
        FilterContext filter = getFilterInner(operands.get(0));
        if (!filter.isConstant()) {
          return FilterContext.forNot(filter);
        } else {
          return filter.isConstantTrue() ? FilterContext.CONSTANT_FALSE : FilterContext.CONSTANT_TRUE;
        }
      }
      case EQUALS:
        return FilterContext.forPredicate(
            new EqPredicate(getExpression(operands.get(0)), getStringValue(operands.get(1))));
      case NOT_EQUALS:
        return FilterContext.forPredicate(
            new NotEqPredicate(getExpression(operands.get(0)), getStringValue(operands.get(1))));
      case IN: {
        List<String> values = new ArrayList<>(numOperands - 1);
        for (int i = 1; i < numOperands; i++) {
          values.add(getStringValue(operands.get(i)));
        }
        return FilterContext.forPredicate(new InPredicate(getExpression(operands.get(0)), values));
      }
      case NOT_IN: {
        List<String> values = new ArrayList<>(numOperands - 1);
        for (int i = 1; i < numOperands; i++) {
          values.add(getStringValue(operands.get(i)));
        }
        return FilterContext.forPredicate(new NotInPredicate(getExpression(operands.get(0)), values));
      }
      case GREATER_THAN:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), false, getStringValue(operands.get(1)), false,
                RangePredicate.UNBOUNDED, new LiteralContext(operands.get(1).getLiteral()).getType()));
      case GREATER_THAN_OR_EQUAL:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), true, getStringValue(operands.get(1)), false,
                RangePredicate.UNBOUNDED, new LiteralContext(operands.get(1).getLiteral()).getType()));
      case LESS_THAN:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), false, RangePredicate.UNBOUNDED, false,
                getStringValue(operands.get(1)), new LiteralContext(operands.get(1).getLiteral()).getType()));
      case LESS_THAN_OR_EQUAL:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), false, RangePredicate.UNBOUNDED, true,
                getStringValue(operands.get(1)), new LiteralContext(operands.get(1).getLiteral()).getType()));
      case BETWEEN:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), true, getStringValue(operands.get(1)), true,
                getStringValue(operands.get(2)), new LiteralContext(operands.get(1).getLiteral()).getType()));
      case RANGE:
        return FilterContext.forPredicate(
            new RangePredicate(getExpression(operands.get(0)), getStringValue(operands.get(1))));
      case REGEXP_LIKE:
        if (operands.size() == 2) {
          return FilterContext.forPredicate(
              new RegexpLikePredicate(getExpression(operands.get(0)), getStringValue(operands.get(1))));
        } else if (operands.size() == 3) {
          return FilterContext.forPredicate(
              new RegexpLikePredicate(getExpression(operands.get(0)), getStringValue(operands.get(1)),
                  getStringValue(operands.get(2))));
        } else {
          throw new BadQueryRequestException("REGEXP_LIKE requires 2 or 3 arguments");
        }

      case LIKE:
        return FilterContext.forPredicate(new RegexpLikePredicate(getExpression(operands.get(0)),
            RegexpPatternConverterUtils.likeToRegexpLike(getStringValue(operands.get(1))), "i"));
      case TEXT_MATCH:
        String options = operands.size() > 2 ? getStringValue(operands.get(2)) : null;
        return FilterContext.forPredicate(
            new TextMatchPredicate(getExpression(operands.get(0)), getStringValue(operands.get(1)), options));
      case JSON_MATCH:
        return FilterContext.forPredicate(
            new JsonMatchPredicate(getExpression(operands.get(0)), getStringValue(operands.get(1)),
                    operands.size() == 3 ? getStringValue(operands.get(2)) : null));
      case VECTOR_SIMILARITY:
        ExpressionContext lhs = getExpression(operands.get(0));
        float[] vectorValue = getVectorValue(operands.get(1));
        int topK = VectorSimilarityPredicate.DEFAULT_TOP_K;
        if (operands.size() == 3) {
          topK = operands.get(2).getLiteral().getIntValue();
        }
        return FilterContext.forPredicate(new VectorSimilarityPredicate(lhs, vectorValue, topK));
      case VECTOR_SIMILARITY_RADIUS:
        ExpressionContext radiusLhs = getExpression(operands.get(0));
        float[] radiusVectorValue = getVectorValue(operands.get(1));
        float threshold = VectorSimilarityRadiusPredicate.DEFAULT_THRESHOLD;
        if (operands.size() == 3) {
          threshold = getFloatValue(operands.get(2));
        }
        return FilterContext.forPredicate(
            new VectorSimilarityRadiusPredicate(radiusLhs, radiusVectorValue, threshold));
      case IS_NULL:
        return FilterContext.forPredicate(new IsNullPredicate(getExpression(operands.get(0))));
      case IS_NOT_NULL:
        return FilterContext.forPredicate(new IsNotNullPredicate(getExpression(operands.get(0))));
      default:
        throw new IllegalStateException();
    }
  }

  /// Returns the filter for a boolean test of `TEXT_MATCH`, or `null` when the given function is not such a test, see
  /// [#getTextMatchTest(FunctionContext)].
  @Nullable
  private static FilterContext getTextMatchTest(Function function) {
    // Only a test of TEXT_MATCH is converted, as another predicate can have many literals
    Function textMatch = function;
    do {
      Expression operand = getTestOperand(textMatch);
      textMatch = operand != null ? operand.getFunctionCall() : null;
      if (textMatch == null) {
        return null;
      }
    } while (!textMatch.getOperator().equals(FilterKind.TEXT_MATCH.name()));
    return getTextMatchTest(getFunction(function));
  }

  /// Returns the operand of the given boolean test, or `null` when the function is not a boolean test. The literal of
  /// a comparison can be on either side.
  @Nullable
  private static Expression getTestOperand(Function function) {
    List<Expression> operands = function.getOperands();
    switch (function.getOperator()) {
      case "istrue":
      case "isnotfalse":
      case "NOT":
      case "isfalse":
      case "isnottrue":
        return operands.get(0);
      case "EQUALS":
      case "NOT_EQUALS":
      case "IN":
      case "NOT_IN":
        return operands.size() == 2 && !operands.get(1).isSetLiteral() ? operands.get(1) : operands.get(0);
      default:
        return null;
    }
  }

  public static String getStringValue(Expression thriftExpression) {
    Literal literal = thriftExpression.getLiteral();
    if (literal == null) {
      throw new BadQueryRequestException(
          "Pinot does not support column or function on the right-hand side of the predicate");
    }
    return RequestUtils.getLiteralString(literal);
  }

  /// Converts the given filter [ExpressionContext] into a [FilterContext].
  ///
  /// NOTE: Currently the query engine only accepts string literals as the right-hand side of the predicate, so we
  ///          always convert the right-hand side expressions into strings. We also update boolean predicates that are
  ///          missing an EQUALS filter operator.
  ///
  /// A boolean test of `TEXT_MATCH` is converted into the filter of the function or its negation, so that
  /// `TEXT_MATCH(col, 'q') = FALSE` and `TEXT_MATCH(col, 'q') IS FALSE` select the same documents as
  /// `NOT TEXT_MATCH(col, 'q')`.
  public static FilterContext getFilter(ExpressionContext filterExpression) {
    FunctionContext function = filterExpression.getFunction();
    // Trim off outer IS_TRUE function as it is redundant
    if (function != null && function.getFunctionName().equals("istrue")) {
      return getFilter(function.getArguments().get(0));
    } else {
      return getFilterInner(filterExpression);
    }
  }

  private static FilterContext getFilterInner(ExpressionContext filterExpression) {
    ExpressionContext.Type type = filterExpression.getType();
    switch (type) {
      case FUNCTION:
        FunctionContext filterFunction = filterExpression.getFunction();
        return getFilterInner(filterFunction);
      case IDENTIFIER:
        return FilterContext.forPredicate(
            new EqPredicate(filterExpression, getStringValue(RequestUtils.getLiteralExpression(true))));
      case LITERAL:
        return FilterContext.forConstant(filterExpression.getLiteral().getBooleanValue());
      default:
        throw new IllegalStateException();
    }
  }

  private static FilterContext getFilterInner(FunctionContext filterFunction) {
    FilterContext textMatchFilter = getTextMatchTest(filterFunction);
    if (textMatchFilter != null) {
      return textMatchFilter;
    }

    String functionOperator = filterFunction.getFunctionName().toUpperCase();

    // convert "WHERE startsWith(col, 'str')" to "WHERE startsWith(col, 'str') = true"
    if (!EnumUtils.isValidEnum(FilterKind.class, functionOperator)) {
      return FilterContext.forPredicate(new EqPredicate(ExpressionContext.forFunction(filterFunction), "true"));
    }

    FilterKind filterKind = FilterKind.valueOf(filterFunction.getFunctionName().toUpperCase());
    List<ExpressionContext> operands = filterFunction.getArguments();
    int numOperands = operands.size();
    switch (filterKind) {
      case AND: {
        List<FilterContext> children = new ArrayList<>(numOperands);
        for (ExpressionContext operand : operands) {
          FilterContext filter = getFilterInner(operand);
          if (!filter.isConstant()) {
            children.add(filter);
          } else {
            if (filter.isConstantFalse()) {
              return FilterContext.CONSTANT_FALSE;
            }
          }
        }
        int numChildren = children.size();
        if (numChildren == 0) {
          return FilterContext.CONSTANT_TRUE;
        } else if (numChildren == 1) {
          return children.get(0);
        } else {
          return FilterContext.forAnd(children);
        }
      }
      case OR: {
        List<FilterContext> children = new ArrayList<>(numOperands);
        for (ExpressionContext operand : operands) {
          FilterContext filter = getFilterInner(operand);
          if (!filter.isConstant()) {
            children.add(filter);
          } else {
            if (filter.isConstantTrue()) {
              return FilterContext.CONSTANT_TRUE;
            }
          }
        }
        int numChildren = children.size();
        if (numChildren == 0) {
          return FilterContext.CONSTANT_FALSE;
        } else if (numChildren == 1) {
          return children.get(0);
        } else {
          return FilterContext.forOr(children);
        }
      }
      case NOT: {
        assert numOperands == 1;
        FilterContext filter = getFilterInner(operands.get(0));
        if (!filter.isConstant()) {
          return FilterContext.forNot(filter);
        } else {
          return filter.isConstantTrue() ? FilterContext.CONSTANT_FALSE : FilterContext.CONSTANT_TRUE;
        }
      }
      case EQUALS:
        return FilterContext.forPredicate(new EqPredicate(operands.get(0), getStringValue(operands.get(1))));
      case NOT_EQUALS:
        return FilterContext.forPredicate(new NotEqPredicate(operands.get(0), getStringValue(operands.get(1))));
      case IN: {
        List<String> values = new ArrayList<>(numOperands - 1);
        for (int i = 1; i < numOperands; i++) {
          values.add(getStringValue(operands.get(i)));
        }
        return FilterContext.forPredicate(new InPredicate(operands.get(0), values));
      }
      case NOT_IN: {
        List<String> values = new ArrayList<>(numOperands - 1);
        for (int i = 1; i < numOperands; i++) {
          values.add(getStringValue(operands.get(i)));
        }
        return FilterContext.forPredicate(new NotInPredicate(operands.get(0), values));
      }
      case GREATER_THAN:
        return FilterContext.forPredicate(
            new RangePredicate(operands.get(0), false, getStringValue(operands.get(1)), false, RangePredicate.UNBOUNDED,
                operands.get(1).getLiteral().getType()));
      case GREATER_THAN_OR_EQUAL:
        return FilterContext.forPredicate(
            new RangePredicate(operands.get(0), true, getStringValue(operands.get(1)), false, RangePredicate.UNBOUNDED,
                operands.get(1).getLiteral().getType()));
      case LESS_THAN:
        return FilterContext.forPredicate(
            new RangePredicate(operands.get(0), false, RangePredicate.UNBOUNDED, false, getStringValue(operands.get(1)),
                operands.get(1).getLiteral().getType()));
      case LESS_THAN_OR_EQUAL:
        return FilterContext.forPredicate(
            new RangePredicate(operands.get(0), false, RangePredicate.UNBOUNDED, true, getStringValue(operands.get(1)),
                operands.get(1).getLiteral().getType()));
      case BETWEEN:
        return FilterContext.forPredicate(
            new RangePredicate(operands.get(0), true, getStringValue(operands.get(1)), true,
                getStringValue(operands.get(2)), operands.get(1).getLiteral().getType()));
      case RANGE:
        return FilterContext.forPredicate(new RangePredicate(operands.get(0), getStringValue(operands.get(1))));
      case REGEXP_LIKE:
        if (operands.size() == 2) {
          return FilterContext.forPredicate(
              new RegexpLikePredicate(operands.get(0), getStringValue(operands.get(1))));
        } else if (operands.size() == 3) {
          return FilterContext.forPredicate(
              new RegexpLikePredicate(operands.get(0), getStringValue(operands.get(1)),
                  getStringValue(operands.get(2))));
        } else {
          throw new BadQueryRequestException("REGEXP_LIKE requires 2 or 3 arguments");
        }
      case LIKE:
        return FilterContext.forPredicate(new RegexpLikePredicate(operands.get(0),
            RegexpPatternConverterUtils.likeToRegexpLike(getStringValue(operands.get(1))), "i"));
      case TEXT_MATCH:
        String options = operands.size() > 2 ? getStringValue(operands.get(2)) : null;
        return FilterContext.forPredicate(
            new TextMatchPredicate(operands.get(0), getStringValue(operands.get(1)), options));
      case JSON_MATCH:
          return FilterContext.forPredicate(new JsonMatchPredicate(operands.get(0), getStringValue(operands.get(1)),
                  operands.size() == 3?getStringValue(operands.get(2)): null));
      case VECTOR_SIMILARITY:
        int topK = VectorSimilarityPredicate.DEFAULT_TOP_K;
        if (operands.size() == 3) {
          topK = (int) operands.get(2).getLiteral().getLongValue();
        }
        return FilterContext.forPredicate(
            new VectorSimilarityPredicate(operands.get(0), getVectorValue(operands.get(1)), topK));
      case VECTOR_SIMILARITY_RADIUS:
        float radiusThreshold = VectorSimilarityRadiusPredicate.DEFAULT_THRESHOLD;
        if (operands.size() == 3) {
          radiusThreshold = Float.parseFloat(operands.get(2).getLiteral().getValue().toString());
        }
        return FilterContext.forPredicate(
            new VectorSimilarityRadiusPredicate(operands.get(0), getVectorValue(operands.get(1)), radiusThreshold));
      case IS_NULL:
        return FilterContext.forPredicate(new IsNullPredicate(operands.get(0)));
      case IS_NOT_NULL:
        return FilterContext.forPredicate(new IsNotNullPredicate(operands.get(0)));
      default:
        throw new IllegalStateException();
    }
  }

  /// Returns the filter for a boolean test of `TEXT_MATCH`, or `null` when the given function is not such a test.
  ///
  /// The tests are `IS TRUE`, `IS FALSE`, `IS NOT TRUE`, `IS NOT FALSE`, `NOT` and a comparison (`=`, `<>`, `IN`,
  /// `NOT IN`) with literals other than `NULL`. A test can be applied to another test, so `(f = FALSE) IS NOT TRUE` is
  /// a test of `f`.
  ///
  /// `TEXT_MATCH` is answered by the text index through its own filter operator, which also knows the documents the
  /// index cannot answer for yet: on a consuming segment the index does not search the documents added after its last
  /// refresh, and the operator selects them neither for the function nor for its negation. Evaluated as an expression,
  /// the function is false for such a document. A boolean test has to select the same documents as the filter, so it
  /// becomes a filter on the function instead of a predicate on the expression:
  /// - the function `f`, when the test is true where the function is true (`IS TRUE`, `IS NOT FALSE`, `= TRUE`)
  /// - its negation `NOT f`, when the test is true where the function is false (`IS FALSE`, `IS NOT TRUE`, `= FALSE`)
  /// - `f OR NOT f`, when the test is true for both (`IN (TRUE, FALSE)`), and `f AND NOT f`, when it is true for none
  ///
  /// The `IS` tests follow the same rule although SQL never evaluates them to UNKNOWN: a document the index cannot
  /// answer for is selected by none of the tests.
  ///
  /// A literal is read by its string value with [BooleanUtils#toBoolean(String)], the way a predicate on a boolean
  /// expression reads it, whatever the type of the literal: `= 'false'` and `= 0` are the same test as `= FALSE`.
  /// The comparisons of one function under `OR` can reach this method merged into a single `IN`, with the literals
  /// de-duplicated by their string value and either literal of a duplicate kept. Reading the string value makes the
  /// filter the same whether the comparisons were merged or not.
  @Nullable
  private static FilterContext getTextMatchTest(FunctionContext function) {
    // Find the function under the tests before reading a literal, as another predicate can have many literals
    FunctionContext textMatch = function;
    do {
      ExpressionContext operand = getTestOperand(textMatch);
      textMatch = operand != null ? operand.getFunction() : null;
      if (textMatch == null) {
        return null;
      }
    } while (!textMatch.getFunctionName().equals("text_match"));

    // Whether the documents the function is true / false for are selected
    boolean selectsTrue = true;
    boolean selectsFalse = false;
    FunctionContext test = function;
    while (test != textMatch) {
      String functionName = test.getFunctionName();
      ExpressionContext operand = getTestOperand(test);
      // Whether the test is true for a true / false operand
      boolean trueForTrue;
      boolean trueForFalse;
      switch (functionName) {
        case "istrue":
        case "isnotfalse":
          trueForTrue = true;
          trueForFalse = false;
          break;
        case "not":
        case "isfalse":
        case "isnottrue":
          trueForTrue = false;
          trueForFalse = true;
          break;
        default: {
          // A comparison is true for the values of its literals, and a negated one for the other values
          boolean hasTrue = false;
          boolean hasFalse = false;
          for (ExpressionContext argument : test.getArguments()) {
            if (argument != operand) {
              LiteralContext literal = argument.getLiteral();
              // NULL has no boolean value to read, so a comparison with it is not a test
              if (literal == null || literal.isNull()) {
                return null;
              }
              if (BooleanUtils.toBoolean(literal.getStringValue())) {
                hasTrue = true;
              } else {
                hasFalse = true;
              }
            }
          }
          boolean negated = functionName.startsWith("not_");
          trueForTrue = hasTrue != negated;
          trueForFalse = hasFalse != negated;
          break;
        }
      }
      boolean selectsTrueOperand = trueForTrue ? selectsTrue : selectsFalse;
      selectsFalse = trueForFalse ? selectsTrue : selectsFalse;
      selectsTrue = selectsTrueOperand;
      test = operand.getFunction();
    }

    FilterContext filter = getFilterInner(textMatch);
    if (selectsTrue != selectsFalse) {
      return selectsTrue ? filter : FilterContext.forNot(filter);
    }
    List<FilterContext> children = List.of(filter, FilterContext.forNot(filter));
    return selectsTrue ? FilterContext.forOr(children) : FilterContext.forAnd(children);
  }

  /// Returns the operand of the given boolean test, or `null` when the function is not a boolean test. The literal of
  /// a comparison can be on either side.
  @Nullable
  private static ExpressionContext getTestOperand(FunctionContext function) {
    List<ExpressionContext> operands = function.getArguments();
    switch (function.getFunctionName()) {
      case "istrue":
      case "isnotfalse":
      case "not":
      case "isfalse":
      case "isnottrue":
        return operands.get(0);
      case "equals":
      case "not_equals":
      case "in":
      case "not_in":
        return operands.size() == 2 && operands.get(1).getLiteral() == null ? operands.get(1) : operands.get(0);
      default:
        return null;
    }
  }

  // TODO: Pass the literal context into the Predicate so that we can read the value based on the data type. Currently
  //       literal context doesn't support float, and we cannot differentiate explicit string literal and literal
  //       without explicit type, so we always convert the literal into string.
  private static String getStringValue(ExpressionContext expressionContext) {
    if (expressionContext.getType() != ExpressionContext.Type.LITERAL) {
      throw new BadQueryRequestException(
          "Pinot does not support column or function on the right-hand side of the predicate");
    }
    return expressionContext.getLiteral().getStringValue();
  }

  private static float[] getVectorValue(ExpressionContext expressionContext) {
    if (expressionContext.getType() != ExpressionContext.Type.FUNCTION) {
      throw new BadQueryRequestException(
          "Pinot does not support column or function on the right-hand side of the predicate");
    }
    float[] vector = new float[expressionContext.getFunction().getArguments().size()];
    for (int i = 0; i < expressionContext.getFunction().getArguments().size(); i++) {
      vector[i] =
          Float.parseFloat(expressionContext.getFunction().getArguments().get(i).getLiteral().getValue().toString());
    }
    return vector;
  }

  private static float[] getVectorValue(Expression thriftExpression) {
    Literal literal = thriftExpression.getLiteral();
    if (literal != null) {
      Literal._Fields type = literal.getSetField();
      switch (type) {
        case INT_ARRAY_VALUE: {
          List<Integer> values = literal.getIntArrayValue();
          int numValues = values.size();
          float[] vector = new float[numValues];
          for (int i = 0; i < numValues; i++) {
            vector[i] = values.get(i);
          }
          return vector;
        }
        case LONG_ARRAY_VALUE: {
          List<Long> values = literal.getLongArrayValue();
          int numValues = values.size();
          float[] vector = new float[numValues];
          for (int i = 0; i < numValues; i++) {
            vector[i] = values.get(i);
          }
          return vector;
        }
        case FLOAT_ARRAY_VALUE: {
          List<Integer> values = literal.getFloatArrayValue();
          int numValues = values.size();
          float[] vector = new float[numValues];
          for (int i = 0; i < numValues; i++) {
            vector[i] = Float.intBitsToFloat(values.get(i));
          }
          return vector;
        }
        case DOUBLE_ARRAY_VALUE: {
          List<Double> values = literal.getDoubleArrayValue();
          int numValues = values.size();
          float[] vector = new float[numValues];
          for (int i = 0; i < numValues; i++) {
            vector[i] = values.get(i).floatValue();
          }
          return vector;
        }
        default:
          throw new IllegalStateException("Unsupported literal type: " + type);
      }
    }
    Function function = thriftExpression.getFunctionCall();
    Preconditions.checkState(function != null,
        "Unsupported right-hand side expression for vector similarity predicate: %s", thriftExpression);
    List<Expression> operands = function.getOperands();
    int numOperands = operands.size();
    float[] vector = new float[numOperands];
    for (int i = 0; i < numOperands; i++) {
      vector[i] = getFloatValue(operands.get(i));
    }
    return vector;
  }

  private static float getFloatValue(Expression thriftExpression) {
    Literal literal = thriftExpression.getLiteral();
    Preconditions.checkState(literal != null, "Expecting literal expression, got: %s", thriftExpression);
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case INT_VALUE:
        return literal.getIntValue();
      case LONG_VALUE:
        return (float) literal.getLongValue();
      case FLOAT_VALUE:
        return Float.intBitsToFloat(literal.getFloatValue());
      case DOUBLE_VALUE:
        return (float) literal.getDoubleValue();
      default:
        throw new IllegalStateException("Unsupported literal type: " + type);
    }
  }
}
