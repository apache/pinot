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
package org.apache.pinot.core.operator.filter.predicate;

import java.math.BigDecimal;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.common.function.FunctionInfo;
import org.apache.pinot.common.function.FunctionRegistry;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.DictionaryValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.operator.transform.function.AdditionTransformFunction;
import org.apache.pinot.core.operator.transform.function.CastTransformFunction;
import org.apache.pinot.core.operator.transform.function.DateTimeConversionTransformFunction;
import org.apache.pinot.core.operator.transform.function.DateTimeTransformFunction;
import org.apache.pinot.core.operator.transform.function.DateTruncTransformFunction;
import org.apache.pinot.core.operator.transform.function.DivisionTransformFunction;
import org.apache.pinot.core.operator.transform.function.ExtractTransformFunction;
import org.apache.pinot.core.operator.transform.function.ModuloTransformFunction;
import org.apache.pinot.core.operator.transform.function.MultiplicationTransformFunction;
import org.apache.pinot.core.operator.transform.function.PowerTransformFunction;
import org.apache.pinot.core.operator.transform.function.RoundDecimalTransformFunction;
import org.apache.pinot.core.operator.transform.function.SingleParamMathTransformFunction;
import org.apache.pinot.core.operator.transform.function.SubtractionTransformFunction;
import org.apache.pinot.core.operator.transform.function.TimeConversionTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.operator.transform.function.TruncateDecimalTransformFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.spi.annotations.FunctionVolatility;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.exception.EarlyTerminationException;
import org.apache.pinot.spi.exception.QueryCancelledException;
import org.apache.pinot.spi.exception.TerminationException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Builds a [DictIdSetPredicateEvaluator] for a predicate on a function of one dictionary-encoded column, such as
/// `BITAND(col, 33) = 0`, by running the function once per dictionary value instead of once per row.
///
/// The result is the same as the per-row evaluation of `ExpressionFilterOperator` only under these conditions, which
/// [#newPredicateEvaluator] checks:
///
/// - The left-hand side reads exactly one column. The column is single-value, has a dictionary and a
///   dictionary-encoded forward index, and the dictionary has at most [QueryContext#getExpressionDictSizeThreshold()]
///   values. A dictionary of more than `MAX_ALWAYS_EVALUATED_DICT_LENGTH` values also has at most one value per
///   `MIN_DOCS_PER_DICT_ID` documents of the segment: the per-row path evaluates at most one value per document, so a
///   dictionary of about the size of the segment gives no gain.
/// - Every function in the expression is deterministic, so one evaluation per value gives the result of every row
///   with that value.
/// - Every function returns null when an argument is null, and the expression is never null for a non-null value. A
///   null row stores the default null value of the column, which is a regular dictionary value: under null handling the
///   filter operator removes the null rows, which is right only when the expression is null for them.
/// - The predicate has a value-based evaluator (EQ, NOT_EQ, IN, NOT_IN, RANGE, REGEXP_LIKE).
///
/// When a condition fails, or the function throws on a dictionary value, [#newPredicateEvaluator] returns null and the
/// caller evaluates the expression per row. The per-row path throws only when a candidate row holds the bad value, so
/// the dictionary path must not fail a query that runs today.
///
/// Stateless and thread-safe.
public class DictionaryExpressionPredicateEvaluatorFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(DictionaryExpressionPredicateEvaluatorFactory.class);

  /// Number of dictionary values per transform call, the same as the number of rows of a projection block.
  static final int BLOCK_SIZE = 10_000;

  /// The segment must have at least this many documents per dictionary value, unless the dictionary is small.
  static final int MIN_DOCS_PER_DICT_ID = 2;

  /// A dictionary of at most this many values is evaluated whatever the number of documents: its cost is too small to
  /// matter.
  static final int MAX_ALWAYS_EVALUATED_DICT_LENGTH = 1_000;

  /// Transform functions (not scalar functions) that are deterministic and return null exactly when an argument is
  /// null. Scalar functions are checked with their [FunctionInfo] instead. The set holds classes, not names, so a
  /// plugin that replaces a function under the same name is not trusted.
  private static final Set<Class<? extends TransformFunction>> NULL_INTOLERANT_TRANSFORM_FUNCTIONS = Set.of(
      AdditionTransformFunction.class, SubtractionTransformFunction.class, MultiplicationTransformFunction.class,
      DivisionTransformFunction.class, ModuloTransformFunction.class, PowerTransformFunction.class,
      RoundDecimalTransformFunction.class, TruncateDecimalTransformFunction.class,
      SingleParamMathTransformFunction.AbsTransformFunction.class,
      SingleParamMathTransformFunction.CeilTransformFunction.class,
      SingleParamMathTransformFunction.ExpTransformFunction.class,
      SingleParamMathTransformFunction.FloorTransformFunction.class,
      SingleParamMathTransformFunction.LnTransformFunction.class,
      SingleParamMathTransformFunction.Log2TransformFunction.class,
      SingleParamMathTransformFunction.Log10TransformFunction.class,
      SingleParamMathTransformFunction.SignTransformFunction.class,
      SingleParamMathTransformFunction.SqrtTransformFunction.class,
      CastTransformFunction.class, TimeConversionTransformFunction.class, DateTimeConversionTransformFunction.class,
      DateTruncTransformFunction.class, ExtractTransformFunction.class,
      DateTimeTransformFunction.Year.class, DateTimeTransformFunction.YearOfWeek.class,
      DateTimeTransformFunction.Quarter.class, DateTimeTransformFunction.Month.class,
      DateTimeTransformFunction.WeekOfYear.class, DateTimeTransformFunction.DayOfYear.class,
      DateTimeTransformFunction.DayOfMonth.class, DateTimeTransformFunction.DayOfWeek.class,
      DateTimeTransformFunction.Hour.class, DateTimeTransformFunction.Minute.class,
      DateTimeTransformFunction.Second.class, DateTimeTransformFunction.Millisecond.class);

  private DictionaryExpressionPredicateEvaluatorFactory() {
  }

  /// Returns an evaluator over the dictionary of `column` for `predicate`, or null when the dictionary evaluation does
  /// not apply or fails. See the class documentation for the conditions.
  ///
  /// @param predicate a predicate whose left-hand side is a function that reads only `column`
  /// @param column the only column the left-hand side reads
  /// @param dataSource the data source of `column` in the segment
  /// @param numDocs the number of documents of the segment
  /// @param queryContext the query context
  @Nullable
  public static DictIdSetPredicateEvaluator newPredicateEvaluator(Predicate predicate, String column,
      DataSource dataSource, int numDocs, QueryContext queryContext) {
    if (!isSupportedPredicateType(predicate.getType())) {
      return null;
    }
    DataSourceMetadata dataSourceMetadata = dataSource.getDataSourceMetadata();
    if (!dataSourceMetadata.isSingleValue()) {
      return null;
    }
    Dictionary dictionary = dataSource.getDictionary();
    ForwardIndexReader<?> forwardIndex = dataSource.getForwardIndex();
    if (dictionary == null || forwardIndex == null || !forwardIndex.isDictionaryEncoded()) {
      return null;
    }
    int numDictIds = dictionary.length();
    if (numDictIds > queryContext.getExpressionDictSizeThreshold()
        || (numDictIds > MAX_ALWAYS_EVALUATED_DICT_LENGTH && (long) numDictIds * MIN_DOCS_PER_DICT_ID > numDocs)) {
      return null;
    }
    try {
      Map<String, ColumnContext> columnContextMap = Map.of(column, ColumnContext.fromDataSource(dataSource));
      ExpressionContext lhs = predicate.getLhs();
      if (!isNullIntolerantAndDeterministic(lhs, columnContextMap, queryContext)) {
        return null;
      }
      TransformFunction transformFunction = TransformFunctionFactory.get(lhs, columnContextMap, queryContext);
      TransformResultMetadata resultMetadata = transformFunction.getResultMetadata();
      if (!resultMetadata.isSingleValue() || resultMetadata.hasDictionary()) {
        return null;
      }
      PredicateEvaluator rawValueEvaluator =
          PredicateEvaluatorProvider.getPredicateEvaluator(predicate, null, resultMetadata.getDataType(), queryContext);
      BitSet matchingDictIds = getMatchingDictIds(transformFunction, rawValueEvaluator, column, dictionary,
          dataSourceMetadata.getDataType(), numDictIds, queryContext.isNullHandlingEnabled());
      if (matchingDictIds == null) {
        return null;
      }
      return new DictIdSetPredicateEvaluator(predicate, dictionary, matchingDictIds, numDictIds);
    } catch (TerminationException | EarlyTerminationException | QueryCancelledException e) {
      // The query must stop, not fall back to the per-row path
      throw e;
    } catch (Exception e) {
      LOGGER.debug("Cannot evaluate predicate: {} over the dictionary of column: {}, evaluating it per row", predicate,
          column, e);
      return null;
    }
  }

  private static boolean isSupportedPredicateType(Predicate.Type predicateType) {
    switch (predicateType) {
      case EQ:
      case NOT_EQ:
      case IN:
      case NOT_IN:
      case RANGE:
      case REGEXP_LIKE:
        return true;
      default:
        return false;
    }
  }

  /// Returns whether every function in `expression` is deterministic and returns null when an argument is null.
  private static boolean isNullIntolerantAndDeterministic(ExpressionContext expression,
      Map<String, ColumnContext> columnContextMap, QueryContext queryContext) {
    if (expression.getType() != ExpressionContext.Type.FUNCTION) {
      return true;
    }
    FunctionContext function = expression.getFunction();
    List<ExpressionContext> arguments = function.getArguments();
    for (ExpressionContext argument : arguments) {
      if (!isNullIntolerantAndDeterministic(argument, columnContextMap, queryContext)) {
        return false;
      }
    }
    String functionName = TransformFunctionFactory.canonicalize(function.getFunctionName());
    Class<? extends TransformFunction> transformFunctionClass =
        TransformFunctionFactory.getAllFunctions().get(functionName);
    if (transformFunctionClass != null) {
      return NULL_INTOLERANT_TRANSFORM_FUNCTIONS.contains(transformFunctionClass);
    }
    // Scalar function: resolve the same overload as TransformFunctionFactory, from the argument types
    int numArguments = arguments.size();
    ColumnDataType[] argumentTypes = new ColumnDataType[numArguments];
    for (int i = 0; i < numArguments; i++) {
      TransformResultMetadata argumentMetadata =
          TransformFunctionFactory.get(arguments.get(i), columnContextMap, queryContext).getResultMetadata();
      argumentTypes[i] = ColumnDataType.fromDataType(argumentMetadata.getDataType(), argumentMetadata.isSingleValue());
    }
    FunctionInfo functionInfo =
        FunctionRegistry.lookupFunctionInfo(FunctionRegistry.canonicalize(functionName), argumentTypes);
    return functionInfo != null && functionInfo.getVolatility() != FunctionVolatility.VOLATILE
        && !functionInfo.hasNullableParameters();
  }

  /// Runs the transform function over the whole dictionary and returns the dictionary ids whose value matches, or null
  /// when the expression is null for a dictionary value under null handling.
  @Nullable
  private static BitSet getMatchingDictIds(TransformFunction transformFunction, PredicateEvaluator rawValueEvaluator,
      String column, Dictionary dictionary, DataType columnDataType, int numDictIds, boolean nullHandlingEnabled) {
    BitSet matchingDictIds = new BitSet(numDictIds);
    DataType storedType = transformFunction.getResultMetadata().getDataType().getStoredType();
    for (int startDictId = 0; startDictId < numDictIds; startDictId += BLOCK_SIZE) {
      QueryThreadContext.checkTerminationAndSampleUsage("DictionaryExpressionPredicateEvaluatorFactory");
      int length = Math.min(BLOCK_SIZE, numDictIds - startDictId);
      // A new block per range: transform functions can cache their result per block instance
      DictionaryValueBlock valueBlock =
          new DictionaryValueBlock(column, dictionary, columnDataType, startDictId, length);
      switch (storedType) {
        case INT: {
          int[] values = transformFunction.transformToIntValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case LONG: {
          long[] values = transformFunction.transformToLongValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case FLOAT: {
          float[] values = transformFunction.transformToFloatValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case DOUBLE: {
          double[] values = transformFunction.transformToDoubleValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case BIG_DECIMAL: {
          BigDecimal[] values = transformFunction.transformToBigDecimalValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case STRING: {
          String[] values = transformFunction.transformToStringValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        case BYTES: {
          byte[][] values = transformFunction.transformToBytesValuesSV(valueBlock);
          for (int i = 0; i < length; i++) {
            if (rawValueEvaluator.applySV(values[i])) {
              matchingDictIds.set(startDictId + i);
            }
          }
          break;
        }
        default:
          return null;
      }
      if (nullHandlingEnabled) {
        RoaringBitmap nullBitmap = transformFunction.getNullBitmap(valueBlock);
        if (nullBitmap != null && !nullBitmap.isEmpty()) {
          return null;
        }
      }
    }
    return matchingDictIds;
  }
}
