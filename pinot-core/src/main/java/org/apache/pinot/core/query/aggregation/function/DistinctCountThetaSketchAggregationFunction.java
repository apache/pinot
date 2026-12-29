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
package org.apache.pinot.core.query.aggregation.function;

import com.google.common.base.Preconditions;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.datasketches.theta.ThetaAnotB;
import org.apache.datasketches.theta.ThetaIntersection;
import org.apache.datasketches.theta.ThetaSetOperationBuilder;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;
import org.apache.datasketches.theta.UpdatableThetaSketch;
import org.apache.datasketches.theta.UpdatableThetaSketchBuilder;
import org.apache.datasketches.thetacommon.ThetaUtil;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluatorProvider;
import org.apache.pinot.core.operator.transform.function.GroovyTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.ObjectAggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.ObjectGroupByResultHolder;
import org.apache.pinot.segment.local.customobject.ThetaSketchAccumulator;
import org.apache.pinot.segment.local.utils.ObjectSerDeUtils;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.sql.parsers.CalciteSqlParser;


/// The `DistinctCountThetaSketchAggregationFunction` can be used in 2 modes:
///
/// - Simple union without post-aggregation (1 or 2 arguments): main expression to aggregate on, optional theta-sketch
///   parameters
///
///   E.g. DISTINCT_COUNT_THETA_SKETCH(col)
/// - Union with post-aggregation (at least 4 arguments): main expression to aggregate on, theta-sketch parameters,
///   filter(s), post-aggregation expression
///
///   E.g. DISTINCT_COUNT_THETA_SKETCH(col, '', 'dimName=''gender'' AND dimValue=''male''',
///   'dimName=''course'' AND dimValue=''math''', 'SET_INTERSECT($1,$2)')
///
/// Currently, there are 3 parameters to the function:
///
/// - nominalEntries: The nominal entries used to create the sketch. (Default 4096)
///   samplingProbability: Sets the upfront uniform sampling probability, p. (Default 1.0)
///   accumulatorThreshold: How many sketches should be kept in memory before merging. (Default 2)
///
/// E.g. DISTINCT_COUNT_THETA_SKETCH(col, 'nominalEntries=8192')
@SuppressWarnings({"rawtypes", "unchecked"})
public class DistinctCountThetaSketchAggregationFunction
    extends BaseSingleInputAggregationFunction<List<ThetaSketchAccumulator>, Comparable> {
  private static final int LIST_TYPE = 21;
  private static final int THETA_SKETCH_ACCUMULATOR_TYPE = 47;

  private static final String SET_UNION = "setunion";
  private static final String SET_INTERSECT = "setintersect";
  private static final String SET_DIFF = "setdiff";
  private static final String DEFAULT_SKETCH_IDENTIFIER = "$0";
  private static final int DEFAULT_ACCUMULATOR_THRESHOLD = 2;
  private final List<ExpressionContext> _inputExpressions;
  private final boolean _includeDefaultSketch;
  private final List<FilterEvaluator> _filterEvaluators;
  private final ExpressionContext _postAggregationExpression;
  private final boolean _groovyInTextFilters;
  private final UpdatableThetaSketchBuilder _updateSketchBuilder = new UpdatableThetaSketchBuilder();
  private int _nominalEntries = ThetaUtil.DEFAULT_NOMINAL_ENTRIES;
  protected final ThetaSetOperationBuilder _setOperationBuilder = new ThetaSetOperationBuilder();
  protected int _accumulatorThreshold = DEFAULT_ACCUMULATOR_THRESHOLD;

  public DistinctCountThetaSketchAggregationFunction(List<ExpressionContext> arguments,
      boolean nullHandlingEnabled) {
    super(arguments.get(0), nullHandlingEnabled);

    // Initialize the UpdatableThetaSketchBuilder and ThetaSetOperationBuilder with the parameters
    int numArguments = arguments.size();
    if (numArguments > 1) {
      ExpressionContext paramsExpression = arguments.get(1);
      Preconditions.checkArgument(paramsExpression.getType() == ExpressionContext.Type.LITERAL,
          "Second argument of DISTINCT_COUNT_THETA_SKETCH aggregation function must be literal (parameters)");
      Parameters parameters = new Parameters(paramsExpression.getLiteral().getStringValue());
      // Allows the user to trade-off memory usage for merge CPU; higher values use more memory
      _accumulatorThreshold = parameters.getAccumulatorThreshold();
      // Nominal entries controls sketch accuracy and size
      _nominalEntries = parameters.getNominalEntries();
      _updateSketchBuilder.setNominalEntries(_nominalEntries);
      _setOperationBuilder.setNominalEntries(_nominalEntries);
      // Sampling probability sets the initial value of Theta, defaults to 1.0
      float p = parameters.getSamplingProbability();
      _setOperationBuilder.setP(p);
      _updateSketchBuilder.setP(p);
    }

    if (numArguments < 4) {
      // Simple union without post-aggregation

      _inputExpressions = List.of(_expression);
      _includeDefaultSketch = true;
      _filterEvaluators = List.of();
      _postAggregationExpression = ExpressionContext.forIdentifier(DEFAULT_SKETCH_IDENTIFIER);
      _groovyInTextFilters = false;
    } else {
      // Union with post-aggregation

      // Input expressions should include the main expression and the lhs of the predicates in the filters
      _inputExpressions = new ArrayList<>();
      _inputExpressions.add(_expression);
      Map<ExpressionContext, Integer> expressionIndexMap = new HashMap<>();
      expressionIndexMap.put(_expression, 0);

      // Process the filter expressions
      _filterEvaluators = new ArrayList<>(numArguments - 3);
      boolean groovyInTextFilters = false;
      for (int i = 2; i < numArguments - 1; i++) {
        ExpressionContext filterExpression = arguments.get(i);
        Preconditions.checkArgument(filterExpression.getType() == ExpressionContext.Type.LITERAL,
            "Third to second last argument of DISTINCT_COUNT_THETA_SKETCH aggregation function must be literal "
                + "(filter expression)");
        FilterContext filter = RequestContextUtils.getFilter(
            CalciteSqlParser.compileToExpression(filterExpression.getLiteral().getStringValue()));
        Preconditions.checkArgument(!filter.isConstant(), "Filter must not be constant: %s", filter);
        // NOTE: Collect expressions before constructing the FilterInfo so that expressionIndexMap always include the
        //       expressions in the filter.
        collectExpressions(filter, _inputExpressions, expressionIndexMap);
        _filterEvaluators.add(getFilterEvaluator(filter, expressionIndexMap));
        groovyInTextFilters |= containsGroovy(filter);
      }
      _groovyInTextFilters = groovyInTextFilters;

      // Process the post-aggregation expression
      ExpressionContext postAggregationExpression = arguments.get(numArguments - 1);
      Preconditions.checkArgument(postAggregationExpression.getType() == ExpressionContext.Type.LITERAL,
          "Last argument of DISTINCT_COUNT_THETA_SKETCH aggregation function must be literal (post-aggregation "
              + "expression)");
      Expression expr = CalciteSqlParser.compileToExpression(postAggregationExpression.getLiteral().getStringValue());
      _postAggregationExpression = RequestContextUtils.getExpression(expr);

      // Validate the post-aggregation expression
      _includeDefaultSketch = validatePostAggregationExpression(_postAggregationExpression, _filterEvaluators.size());
    }
  }

  @Override
  public AggregationFunctionType getType() {
    return AggregationFunctionType.DISTINCTCOUNTTHETASKETCH;
  }

  @Override
  public List<ExpressionContext> getInputExpressions() {
    return _inputExpressions;
  }

  /// Returns whether any text filter argument calls Groovy, so that the server can apply the table's
  /// `query.disableGroovy` setting to it.
  public boolean hasGroovyInTextFilters() {
    return _groovyInTextFilters;
  }

  @Override
  public AggregationResultHolder createAggregationResultHolder() {
    return new ObjectAggregationResultHolder();
  }

  @Override
  public GroupByResultHolder createGroupByResultHolder(int initialCapacity, int maxCapacity) {
    return new ObjectGroupByResultHolder(initialCapacity, maxCapacity);
  }

  @Override
  public void aggregate(int length, AggregationResultHolder aggregationResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet mainBlockValSet = blockValSetMap.get(_expression);
    int numExpressions = _inputExpressions.size();
    boolean[] singleValues = new boolean[numExpressions];
    DataType[] valueTypes = new DataType[numExpressions];
    Object[] valueArrays = new Object[numExpressions];
    extractValues(blockValSetMap, singleValues, valueTypes, valueArrays);

    // Main expression is always index 0
    if (valueTypes[0] == DataType.BYTES && singleValues[0]) {
      // Logical BYTES stores serialized ThetaSketch objects in the single-value representation.
      List<ThetaSketchAccumulator> thetaSketchAccumulators = getUnions(aggregationResultHolder);
      ThetaSketch[] sketches = deserializeSketches((byte[][]) valueArrays[0], length, mainBlockValSet);
      if (_includeDefaultSketch) {
        ThetaSketchAccumulator defaultThetaAccumulator = thetaSketchAccumulators.get(0);
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            defaultThetaAccumulator.apply(sketches[i]);
          }
        });
      }
      int numFilters = _filterEvaluators.size();
      for (int i = 0; i < numFilters; i++) {
        FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
        ThetaSketchAccumulator thetaSketchAccumulator = thetaSketchAccumulators.get(i + 1);
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int j = from; j < to; j++) {
            if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
              thetaSketchAccumulator.apply(sketches[j]);
            }
          }
        });
      }
      return;
    }

    if (singleValues[0]) {
      aggregateSV(length, aggregationResultHolder, mainBlockValSet, singleValues, valueTypes, valueArrays);
    } else {
      aggregateMV(length, aggregationResultHolder, mainBlockValSet, singleValues, valueTypes, valueArrays);
    }
  }

  protected void aggregateSV(int length, AggregationResultHolder aggregationResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    List<UpdatableThetaSketch> updateSketches = getUpdateSketches(aggregationResultHolder);
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[] intValues = (int[]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(intValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(intValues[j]);
              }
            }
          });
        }
        break;
      case LONG:
        long[] longValues = (long[]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(longValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(longValues[j]);
              }
            }
          });
        }
        break;
      case FLOAT:
        float[] floatValues = (float[]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(floatValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(floatValues[j]);
              }
            }
          });
        }
        break;
      case DOUBLE:
        double[] doubleValues = (double[]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(doubleValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(doubleValues[j]);
              }
            }
          });
        }
        break;
      case STRING:
        String[] stringValues = (String[]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(stringValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(stringValues[j]);
              }
            }
          });
        }
        break;
      case BYTES:
        byte[][] bytesValues = (byte[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              defaultSketch.update(bytesValues[i]);
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                updateSketch.update(bytesValues[j]);
              }
            }
          });
        }
        break;
      default:
        throw new IllegalStateException(
            "Illegal single-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: "
                + valueTypes[0]);
    }
  }

  protected void aggregateMV(int length, AggregationResultHolder aggregationResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    List<UpdatableThetaSketch> updateSketches = getUpdateSketches(aggregationResultHolder);
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[][] intValues = (int[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int value : intValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int value : intValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      case LONG:
        long[][] longValues = (long[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (long value : longValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (long value : longValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      case FLOAT:
        float[][] floatValues = (float[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (float value : floatValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (float value : floatValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      case DOUBLE:
        double[][] doubleValues = (double[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (double value : doubleValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (double value : doubleValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      case STRING:
        String[][] stringValues = (String[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (String value : stringValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (String value : stringValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      case BYTES:
        byte[][][] bytesValues = (byte[][][]) valueArrays[0];
        if (_includeDefaultSketch) {
          UpdatableThetaSketch defaultSketch = updateSketches.get(0);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (byte[] value : bytesValues[i]) {
                defaultSketch.update(value);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          UpdatableThetaSketch updateSketch = updateSketches.get(i + 1);
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (byte[] value : bytesValues[j]) {
                  updateSketch.update(value);
                }
              }
            }
          });
        }
        break;
      default:
        throw new IllegalStateException(
            "Illegal multi-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: " + valueTypes[0]);
    }
  }

  @Override
  public void aggregateGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet mainBlockValSet = blockValSetMap.get(_expression);
    int numExpressions = _inputExpressions.size();
    boolean[] singleValues = new boolean[numExpressions];
    DataType[] valueTypes = new DataType[numExpressions];
    Object[] valueArrays = new Object[numExpressions];
    extractValues(blockValSetMap, singleValues, valueTypes, valueArrays);

    // Main expression is always index 0
    if (valueTypes[0] == DataType.BYTES && singleValues[0]) {
      // Logical BYTES stores serialized ThetaSketch objects in the single-value representation.
      ThetaSketch[] sketches = deserializeSketches((byte[][]) valueArrays[0], length, mainBlockValSet);
      forEachNotNull(length, mainBlockValSet, (from, to) -> {
        for (int i = from; i < to; i++) {
          List<ThetaSketchAccumulator> thetaSketchAccumulators = getUnions(groupByResultHolder, groupKeyArray[i]);
          ThetaSketch sketch = sketches[i];
          if (_includeDefaultSketch) {
            thetaSketchAccumulators.get(0).apply(sketch);
          }
          int numFilters = _filterEvaluators.size();
          for (int j = 0; j < numFilters; j++) {
            if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
              thetaSketchAccumulators.get(j + 1).apply(sketch);
            }
          }
        }
      });
      return;
    }

    if (singleValues[0]) {
      aggregateSVGroupBySV(length, groupKeyArray, groupByResultHolder, mainBlockValSet, singleValues,
          valueTypes, valueArrays);
    } else {
      aggregateMVGroupBySV(length, groupKeyArray, groupByResultHolder, mainBlockValSet, singleValues,
          valueTypes, valueArrays);
    }
  }

  protected void aggregateSVGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[] intValues = (int[]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            int value = intValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      case LONG:
        long[] longValues = (long[]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            long value = longValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      case FLOAT:
        float[] floatValues = (float[]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            float value = floatValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      case DOUBLE:
        double[] doubleValues = (double[]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            double value = doubleValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      case STRING:
        String[] stringValues = (String[]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            String value = stringValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      case BYTES:
        byte[][] bytesValues = (byte[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches =
                getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            byte[] value = bytesValues[i];
            if (_includeDefaultSketch) {
              updateSketches.get(0).update(value);
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                updateSketches.get(j + 1).update(value);
              }
            }
          }
        });
        break;
      default:
        throw new IllegalStateException(
            "Illegal single-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: "
                + valueTypes[0]);
    }
  }

  protected void aggregateMVGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[][] intValues = (int[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            int[] values = intValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (int value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (int value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      case LONG:
        long[][] longValues = (long[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            long[] values = longValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (long value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (long value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      case FLOAT:
        float[][] floatValues = (float[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            float[] values = floatValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (float value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (float value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      case DOUBLE:
        double[][] doubleValues = (double[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            double[] values = doubleValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (double value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (double value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      case STRING:
        String[][] stringValues = (String[][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches = getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            String[] values = stringValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (String value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (String value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      case BYTES:
        byte[][][] bytesValues = (byte[][][]) valueArrays[0];
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            List<UpdatableThetaSketch> updateSketches =
                getUpdateSketches(groupByResultHolder, groupKeyArray[i]);
            byte[][] values = bytesValues[i];
            if (_includeDefaultSketch) {
              UpdatableThetaSketch defaultSketch = updateSketches.get(0);
              for (byte[] value : values) {
                defaultSketch.update(value);
              }
            }
            for (int j = 0; j < numFilters; j++) {
              if (_filterEvaluators.get(j).evaluate(singleValues, valueTypes, valueArrays, i)) {
                UpdatableThetaSketch updateSketch = updateSketches.get(j + 1);
                for (byte[] value : values) {
                  updateSketch.update(value);
                }
              }
            }
          }
        });
        break;
      default:
        throw new IllegalStateException(
            "Illegal multi-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: " + valueTypes[0]);
    }
  }

  @Override
  public void aggregateGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap) {
    BlockValSet mainBlockValSet = blockValSetMap.get(_expression);
    int numExpressions = _inputExpressions.size();
    boolean[] singleValues = new boolean[numExpressions];
    DataType[] valueTypes = new DataType[numExpressions];
    Object[] valueArrays = new Object[numExpressions];
    extractValues(blockValSetMap, singleValues, valueTypes, valueArrays);

    // Main expression is always index 0
    if (valueTypes[0] == DataType.BYTES && singleValues[0]) {
      // Logical BYTES stores serialized ThetaSketch objects in the single-value representation.
      ThetaSketch[] sketches = deserializeSketches((byte[][]) valueArrays[0], length, mainBlockValSet);
      if (_includeDefaultSketch) {
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int i = from; i < to; i++) {
            for (int groupKey : groupKeysArray[i]) {
              getUnions(groupByResultHolder, groupKey).get(0).apply(sketches[i]);
            }
          }
        });
      }
      int numFilters = _filterEvaluators.size();
      for (int i = 0; i < numFilters; i++) {
        FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
        int filterIndex = i;
        forEachNotNull(length, mainBlockValSet, (from, to) -> {
          for (int j = from; j < to; j++) {
            if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
              for (int groupKey : groupKeysArray[j]) {
                getUnions(groupByResultHolder, groupKey).get(filterIndex + 1).apply(sketches[j]);
              }
            }
          }
        });
      }
      return;
    }

    if (singleValues[0]) {
      aggregateSVGroupByMV(length, groupKeysArray, groupByResultHolder, mainBlockValSet, singleValues,
          valueTypes, valueArrays);
    } else {
      aggregateMVGroupByMV(length, groupKeysArray, groupByResultHolder, mainBlockValSet, singleValues,
          valueTypes, valueArrays);
    }
  }

  protected void aggregateSVGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[] intValues = (int[]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(intValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(intValues[j]);
                }
              }
            }
          });
        }
        break;
      case LONG:
        long[] longValues = (long[]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(longValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(longValues[j]);
                }
              }
            }
          });
        }
        break;
      case FLOAT:
        float[] floatValues = (float[]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(floatValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(floatValues[j]);
                }
              }
            }
          });
        }
        break;
      case DOUBLE:
        double[] doubleValues = (double[]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(doubleValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(doubleValues[j]);
                }
              }
            }
          });
        }
        break;
      case STRING:
        String[] stringValues = (String[]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(stringValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(stringValues[j]);
                }
              }
            }
          });
        }
        break;
      case BYTES:
        byte[][] bytesValues = (byte[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                getUpdateSketches(groupByResultHolder, groupKey).get(0).update(bytesValues[i]);
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1).update(bytesValues[j]);
                }
              }
            }
          });
        }
        break;
      default:
        throw new IllegalStateException(
            "Illegal single-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: "
                + valueTypes[0]);
    }
  }

  protected void aggregateMVGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      BlockValSet mainBlockValSet, boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays) {
    int numFilters = _filterEvaluators.size();
    switch (valueTypes[0].getStoredType()) {
      case INT:
        int[][] intValues = (int[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (int value : intValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (int value : intValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      case LONG:
        long[][] longValues = (long[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (long value : longValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (long value : longValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      case FLOAT:
        float[][] floatValues = (float[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (float value : floatValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (float value : floatValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      case DOUBLE:
        double[][] doubleValues = (double[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (double value : doubleValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (double value : doubleValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      case STRING:
        String[][] stringValues = (String[][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (String value : stringValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (String value : stringValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      case BYTES:
        byte[][][] bytesValues = (byte[][][]) valueArrays[0];
        if (_includeDefaultSketch) {
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int i = from; i < to; i++) {
              for (int groupKey : groupKeysArray[i]) {
                UpdatableThetaSketch defaultSketch = getUpdateSketches(groupByResultHolder, groupKey).get(0);
                for (byte[] value : bytesValues[i]) {
                  defaultSketch.update(value);
                }
              }
            }
          });
        }
        for (int i = 0; i < numFilters; i++) {
          FilterEvaluator filterEvaluator = _filterEvaluators.get(i);
          int filterIndex = i;
          forEachNotNull(length, mainBlockValSet, (from, to) -> {
            for (int j = from; j < to; j++) {
              if (filterEvaluator.evaluate(singleValues, valueTypes, valueArrays, j)) {
                for (int groupKey : groupKeysArray[j]) {
                  UpdatableThetaSketch updateSketch =
                      getUpdateSketches(groupByResultHolder, groupKey).get(filterIndex + 1);
                  for (byte[] value : bytesValues[j]) {
                    updateSketch.update(value);
                  }
                }
              }
            }
          });
        }
        break;
      default:
        throw new IllegalStateException(
            "Illegal multi-value data type for DISTINCT_COUNT_THETA_SKETCH aggregation function: " + valueTypes[0]);
    }
  }

  @Override
  public List<ThetaSketchAccumulator> extractAggregationResult(AggregationResultHolder aggregationResultHolder) {
    List result = aggregationResultHolder.getResult();
    if (result == null) {
      int numSketches = _filterEvaluators.size() + 1;
      List<ThetaSketchAccumulator> sketches = new ArrayList<>(numSketches);
      for (int i = 0; i < numSketches; i++) {
        sketches.add(new ThetaSketchAccumulator(_setOperationBuilder, _accumulatorThreshold));
      }
      return sketches;
    }

    if (result.get(0) instanceof ThetaSketch) {
      ArrayList<ThetaSketchAccumulator> thetaSketchAccumulators = new ArrayList<>(result.size());
      for (Object o : result) {
        ThetaSketchAccumulator thetaSketchAccumulator = convertSketchAccumulator(o);
        thetaSketchAccumulators.add(thetaSketchAccumulator);
      }
      return thetaSketchAccumulators;
    } else {
      return result;
    }
  }

  @Override
  public List<ThetaSketchAccumulator> extractGroupByResult(GroupByResultHolder groupByResultHolder, int groupKey) {
    List result = groupByResultHolder.getResult(groupKey);
    if (result == null) {
      int numSketches = _filterEvaluators.size() + 1;
      List<ThetaSketchAccumulator> thetaSketchAccumulators = new ArrayList<>(numSketches);
      for (int i = 0; i < numSketches; i++) {
        thetaSketchAccumulators.add(new ThetaSketchAccumulator(_setOperationBuilder, _accumulatorThreshold));
      }
      return thetaSketchAccumulators;
    }

    if (result.get(0) instanceof ThetaSketch) {
      ArrayList<ThetaSketchAccumulator> thetaSketchAccumulators = new ArrayList<>(result.size());
      for (Object o : result) {
        ThetaSketchAccumulator thetaSketchAccumulator = convertSketchAccumulator(o);
        thetaSketchAccumulators.add(thetaSketchAccumulator);
      }
      return thetaSketchAccumulators;
    }

    return result;
  }

  @Override
  public List<ThetaSketchAccumulator> merge(List<ThetaSketchAccumulator> acc1, List<ThetaSketchAccumulator> acc2) {
    int numAccumulators = acc1.size();
    List<ThetaSketchAccumulator> mergedAccumulators = new ArrayList<>(numAccumulators);
    for (int i = 0; i < numAccumulators; i++) {
      ThetaSketchAccumulator thetaSketchAccumulator1 = convertSketchAccumulator(acc1.get(i));
      ThetaSketchAccumulator thetaSketchAccumulator2 = convertSketchAccumulator(acc2.get(i));
      if (thetaSketchAccumulator1.isEmpty()) {
        mergedAccumulators.add(thetaSketchAccumulator2);
        continue;
      }
      if (thetaSketchAccumulator2.isEmpty()) {
        mergedAccumulators.add(thetaSketchAccumulator1);
        continue;
      }
      thetaSketchAccumulator1.merge(thetaSketchAccumulator2);
      mergedAccumulators.add(thetaSketchAccumulator1);
    }
    return mergedAccumulators;
  }

  @Override
  public ColumnDataType getIntermediateResultColumnType() {
    return ColumnDataType.OBJECT;
  }

  @Override
  public SerializedResult serializeIntermediateResult(List<ThetaSketchAccumulator> thetaSketchAccumulators) {
    return new SerializedBytes(LIST_TYPE, serialize(thetaSketchAccumulators));
  }

  private static byte[] serialize(List<ThetaSketchAccumulator> thetaSketchAccumulators) {
    int size = thetaSketchAccumulators.size();

    // Directly return the size (0) for empty list
    if (size == 0) {
      return new byte[Integer.BYTES];
    }

    // Besides the value bytes, we store: size, value type, length for each value
    int bufferSize = (2 + size) * Integer.BYTES;
    byte[][] valueBytesArray = new byte[size][];
    int index = 0;
    for (ThetaSketchAccumulator value : thetaSketchAccumulators) {
      byte[] valueBytes = value.getResult().toByteArray();
      bufferSize = Math.addExact(bufferSize, valueBytes.length);
      valueBytesArray[index++] = valueBytes;
    }
    byte[] bytes = new byte[bufferSize];
    ByteBuffer byteBuffer = ByteBuffer.wrap(bytes);
    byteBuffer.putInt(size);
    byteBuffer.putInt(THETA_SKETCH_ACCUMULATOR_TYPE);
    for (byte[] valueBytes : valueBytesArray) {
      byteBuffer.putInt(valueBytes.length);
      byteBuffer.put(valueBytes);
    }
    return bytes;
  }

  @Override
  public List<ThetaSketchAccumulator> deserializeIntermediateResult(CustomObject customObject) {
    ByteBuffer buffer = customObject.getBuffer();
    int size = buffer.getInt();
    if (size == 0) {
      return List.of();
    }
    ArrayList<ThetaSketchAccumulator> thetaSketchAccumulators = new ArrayList<>(size);
    // Skip the value type
    buffer.getInt();
    for (int i = 0; i < size; i++) {
      int numBytes = buffer.getInt();
      ByteBuffer slice = buffer.slice();
      slice.limit(numBytes);
      thetaSketchAccumulators.add(new ThetaSketchAccumulator(_setOperationBuilder, _accumulatorThreshold,
          ObjectSerDeUtils.DATA_SKETCH_THETA_SER_DE.deserialize(slice)));
      buffer.position(buffer.position() + numBytes);
    }
    return thetaSketchAccumulators;
  }

  @Override
  public ColumnDataType getFinalResultColumnType() {
    return ColumnDataType.LONG;
  }

  @Override
  public Comparable extractFinalResult(@Nullable List<ThetaSketchAccumulator> accumulators) {
    if (accumulators == null) {
      return 0L;
    }
    int numAccumulators = accumulators.size();
    List<ThetaSketch> mergedSketches = new ArrayList<>(numAccumulators);

    for (Object accumulatorObject : accumulators) {
      ThetaSketchAccumulator accumulator = convertSketchAccumulator(accumulatorObject);
      mergedSketches.add(accumulator.getResult());
    }

    return Math.round(evaluatePostAggregationExpression(_postAggregationExpression, mergedSketches).getEstimate());
  }

  @Override
  public Comparable mergeFinalResult(Comparable finalResult1, Comparable finalResult2) {
    return (Long) finalResult1 + (Long) finalResult2;
  }

  @Override
  public boolean canUseStarTree(Map<String, Object> functionParameters) {
    Object nominalEntriesParam = functionParameters.get(Constants.THETA_TUPLE_SKETCH_NOMINAL_ENTRIES);
    int starTreeNominalEntries;

    // Check if nominal entries values match
    if (nominalEntriesParam != null) {
      starTreeNominalEntries = Integer.parseInt(String.valueOf(nominalEntriesParam));
    } else {
      // If the functionParameters don't have an explicit nominal entries value set, it means that the star-tree
      // index was built with the default value for nominal entries
      starTreeNominalEntries = CommonConstants.Helix.DEFAULT_THETA_SKETCH_NOMINAL_ENTRIES;
    }
    // Check if the query nominalEntries param is less than or equal to that of the StarTree aggregation.
    // LEQ is used instead of direct equality because it allows the end user to use a single index to serve various
    // query precisions depending on the use case.  Apache Datasketches sketches of higher precision can seamlessly
    // adjust down to lower precision if desired.
    return _nominalEntries <= starTreeNominalEntries;
  }

  // This ensures backward compatibility with servers that still return sketches directly.
  // The AggregationDataTableReducer casts intermediate results to Objects and although the code compiles,
  // types might still be incompatible at runtime due to type erasure.
  // Due to performance overheads of redundant casts, this should be removed at some future point.
  protected ThetaSketchAccumulator convertSketchAccumulator(Object result) {
    if (result instanceof ThetaSketch) {
      ThetaSketch sketch = (ThetaSketch) result;
      ThetaSketchAccumulator accumulator = new ThetaSketchAccumulator(_setOperationBuilder, _accumulatorThreshold);
      accumulator.apply(sketch);
      return accumulator;
    }
    return (ThetaSketchAccumulator) result;
  }

  private static boolean containsGroovy(FilterContext filter) {
    List<FilterContext> children = filter.getChildren();
    return children != null
        ? children.stream().anyMatch(child -> containsGroovy(child))
        : containsGroovy(filter.getPredicate().getLhs());
  }

  private static boolean containsGroovy(ExpressionContext expression) {
    FunctionContext function = expression.getFunction();
    return function != null && (
        TransformFunctionFactory.canonicalize(function.getFunctionName()).equals(GroovyTransformFunction.FUNCTION_NAME)
            || function.getArguments().stream().anyMatch(argument -> containsGroovy(argument)));
  }

  /// Helper method to collect expressions in the filter.
  private static void collectExpressions(FilterContext filter, List<ExpressionContext> expressions,
      Map<ExpressionContext, Integer> expressionIndexMap) {
    List<FilterContext> children = filter.getChildren();
    if (children != null) {
      for (FilterContext child : children) {
        collectExpressions(child, expressions, expressionIndexMap);
      }
    } else {
      ExpressionContext expression = filter.getPredicate().getLhs();
      if (expressionIndexMap.putIfAbsent(expression, expressions.size()) == null) {
        expressions.add(expression);
      }
    }
  }

  /// Creates a FilterEvaluator for the given filter.
  private static FilterEvaluator getFilterEvaluator(FilterContext filter,
      Map<ExpressionContext, Integer> expressionIndexMap) {
    switch (filter.getType()) {
      case AND:
        List<FilterContext> children = filter.getChildren();
        List<FilterEvaluator> childEvaluators = new ArrayList<>(children.size());
        for (FilterContext child : children) {
          childEvaluators.add(getFilterEvaluator(child, expressionIndexMap));
        }
        return new AndFilterEvaluator(childEvaluators);
      case OR:
        children = filter.getChildren();
        childEvaluators = new ArrayList<>(children.size());
        for (FilterContext child : children) {
          childEvaluators.add(getFilterEvaluator(child, expressionIndexMap));
        }
        return new OrFilterEvaluator(childEvaluators);
      case NOT:
        assert filter.getChildren().size() == 1;
        return new NotFilterEvaluator(getFilterEvaluator(filter.getChildren().get(0), expressionIndexMap));
      case PREDICATE:
        Predicate predicate = filter.getPredicate();
        int expressionIndex = expressionIndexMap.get(predicate.getLhs());
        return new PredicateFilterEvaluator(predicate, expressionIndex);
      default:
        throw new IllegalStateException();
    }
  }

  /// Validates the post-aggregation expression:
  ///   - The sketch id ($0, $1, etc.) does not exceed the number of filters
  ///   - Only contains valid set operations (SET_UNION/SET_INTERSECT/SET_DIFF)
  ///   - SET_UNION/SET_INTERSECT contains at least 2 arguments
  ///   - SET_DIFF contains exactly 2 arguments
  /// Returns whether the post-aggregation expression contains the default sketch ($0).
  private static boolean validatePostAggregationExpression(ExpressionContext expression, int numFilters) {
    Preconditions.checkArgument(expression.getType() != ExpressionContext.Type.LITERAL,
        "Post-aggregation expression should not contain literal expression: %s", expression.toString());
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      int sketchId = extractSketchId(expression.getIdentifier());
      Preconditions.checkArgument(sketchId <= numFilters, "Sketch id: %s exceeds number of filters: %s", sketchId,
          numFilters);
      return sketchId == 0;
    }

    FunctionContext function = expression.getFunction();
    String functionName = function.getFunctionName();
    List<ExpressionContext> arguments = function.getArguments();
    int numArguments = arguments.size();
    boolean includeDefaultSketch = false;
    switch (functionName) {
      case SET_UNION:
      case SET_INTERSECT:
        Preconditions.checkArgument(numArguments >= 2,
            "SET_UNION and SET_INTERSECT should have at least 2 arguments, got: %s", numArguments);
        for (ExpressionContext argument : arguments) {
          includeDefaultSketch |= validatePostAggregationExpression(argument, numFilters);
        }
        break;
      case SET_DIFF:
        Preconditions.checkArgument(numArguments == 2, "SET_DIFF should have 2 arguments, got: %s", numArguments);
        for (ExpressionContext argument : arguments) {
          includeDefaultSketch |= validatePostAggregationExpression(argument, numFilters);
        }
        break;
      default:
        throw new IllegalArgumentException("Invalid set operation: " + functionName);
    }
    return includeDefaultSketch;
  }

  /// Extracts the sketch id from the identifier (e.g. $0 -> 0, $1 -> 1).
  private static int extractSketchId(String identifier) {
    Preconditions.checkArgument(identifier.charAt(0) == '$', "Invalid identifier: %s, expecting $0, $1, etc.",
        identifier);
    int sketchId = Integer.parseInt(identifier.substring(1));
    Preconditions.checkArgument(sketchId >= 0, "Invalid identifier: %s, expecting $0, $1, etc.", identifier);
    return sketchId;
  }

  /// Extracts values from the BlockValSet map.
  private void extractValues(Map<ExpressionContext, BlockValSet> blockValSetMap, boolean[] singleValues,
      DataType[] valueTypes, Object[] valueArrays) {
    int numExpressions = _inputExpressions.size();
    for (int i = 0; i < numExpressions; i++) {
      BlockValSet blockValSet = blockValSetMap.get(_inputExpressions.get(i));
      boolean singleValue = blockValSet.isSingleValue();
      DataType dataType = blockValSet.getValueType();
      DataType storedType = dataType.getStoredType();
      singleValues[i] = singleValue;
      valueTypes[i] = dataType;
      if (singleValue) {
        switch (storedType) {
          case INT:
            valueArrays[i] = blockValSet.getIntValuesSV();
            break;
          case LONG:
            valueArrays[i] = blockValSet.getLongValuesSV();
            break;
          case FLOAT:
            valueArrays[i] = blockValSet.getFloatValuesSV();
            break;
          case DOUBLE:
            valueArrays[i] = blockValSet.getDoubleValuesSV();
            break;
          case STRING:
            valueArrays[i] = blockValSet.getStringValuesSV();
            break;
          case BYTES:
            valueArrays[i] = blockValSet.getBytesValuesSV();
            break;
          default:
            throw new IllegalStateException();
        }
      } else {
        switch (storedType) {
          case INT:
            valueArrays[i] = blockValSet.getIntValuesMV();
            break;
          case LONG:
            valueArrays[i] = blockValSet.getLongValuesMV();
            break;
          case FLOAT:
            valueArrays[i] = blockValSet.getFloatValuesMV();
            break;
          case DOUBLE:
            valueArrays[i] = blockValSet.getDoubleValuesMV();
            break;
          case STRING:
            valueArrays[i] = blockValSet.getStringValuesMV();
            break;
          case BYTES:
            valueArrays[i] = blockValSet.getBytesValuesMV();
            break;
          default:
            throw new IllegalStateException();
        }
      }
    }
  }

  /// Returns the UpdatableThetaSketch list from the result holder or creates a new one if it does not exist.
  private List<UpdatableThetaSketch> getUpdateSketches(AggregationResultHolder aggregationResultHolder) {
    List<UpdatableThetaSketch> updateSketches = aggregationResultHolder.getResult();
    if (updateSketches == null) {
      updateSketches = buildUpdateSketches();
      aggregationResultHolder.setValue(updateSketches);
    }
    return updateSketches;
  }

  /// Returns the ThetaSketchAccumulator list from the result holder or creates a new one if it does not exist.
  private List<ThetaSketchAccumulator> getUnions(AggregationResultHolder aggregationResultHolder) {
    List<ThetaSketchAccumulator> unions = aggregationResultHolder.getResult();
    if (unions == null) {
      unions = buildUnions();
      aggregationResultHolder.setValue(unions);
    }
    return unions;
  }

  /// Returns the UpdatableThetaSketch list for the given group key or creates a new one if it does not exist.
  private List<UpdatableThetaSketch> getUpdateSketches(GroupByResultHolder groupByResultHolder, int groupKey) {
    List<UpdatableThetaSketch> updateSketches = groupByResultHolder.getResult(groupKey);
    if (updateSketches == null) {
      updateSketches = buildUpdateSketches();
      groupByResultHolder.setValueForKey(groupKey, updateSketches);
    }
    return updateSketches;
  }

  /// Returns the ThetaSketchAccumulator list for the given group key or creates a new one if it does not exist.
  private List<ThetaSketchAccumulator> getUnions(GroupByResultHolder groupByResultHolder, int groupKey) {
    List<ThetaSketchAccumulator> unions = groupByResultHolder.getResult(groupKey);
    if (unions == null) {
      unions = buildUnions();
      groupByResultHolder.setValueForKey(groupKey, unions);
    }
    return unions;
  }

  /// Builds the UpdatableThetaSketch list.
  private List<UpdatableThetaSketch> buildUpdateSketches() {
    int numSketches = _filterEvaluators.size() + 1;
    List<UpdatableThetaSketch> updateSketches = new ArrayList<>(numSketches);
    for (int i = 0; i < numSketches; i++) {
      updateSketches.add(_updateSketchBuilder.build());
    }
    return updateSketches;
  }

  /// Builds the ThetaSketchAccumulator list.
  private List<ThetaSketchAccumulator> buildUnions() {
    int numUnions = _filterEvaluators.size() + 1;
    List<ThetaSketchAccumulator> unions = new ArrayList<>(numUnions);
    for (int i = 0; i < numUnions; i++) {
      ThetaSketchAccumulator thetaSketchAccumulator =
          new ThetaSketchAccumulator(_setOperationBuilder, _accumulatorThreshold);
      unions.add(thetaSketchAccumulator);
    }
    return unions;
  }

  /// Deserializes the sketch carried by each row, leaving `null` for the rows that carry none.
  ///
  /// A null row is skipped rather than wrapped. That matters here beyond the wasted work: the default for a `BYTES`
  /// column is an empty array, which is not a serialized sketch. Every caller reads this array only within a non-null
  /// range, so the gaps are never read.
  private ThetaSketch[] deserializeSketches(byte[][] serializedSketches, int length, BlockValSet blockValSet) {
    ThetaSketch[] sketches = new ThetaSketch[length];
    forEachNotNull(length, blockValSet, (from, to) -> {
      for (int i = from; i < to; i++) {
        sketches[i] = ThetaSketch.wrap(MemorySegment.ofArray(serializedSketches[i]));
      }
    });
    return sketches;
  }

  /// Evaluates the post-aggregation expression.
  protected ThetaSketch evaluatePostAggregationExpression(List<ThetaSketch> sketches) {
    return evaluatePostAggregationExpression(_postAggregationExpression, sketches);
  }

  /// Evaluates the post-aggregation expression.
  private ThetaSketch evaluatePostAggregationExpression(ExpressionContext expression, List<ThetaSketch> sketches) {
    if (expression.getType() == ExpressionContext.Type.IDENTIFIER) {
      return sketches.get(extractSketchId(expression.getIdentifier()));
    }

    FunctionContext function = expression.getFunction();
    String functionName = function.getFunctionName();
    List<ExpressionContext> arguments = function.getArguments();
    switch (functionName) {
      case SET_UNION:
        ThetaUnion union = _setOperationBuilder.buildUnion();
        for (ExpressionContext argument : arguments) {
          union.union(evaluatePostAggregationExpression(argument, sketches));
        }
        return union.getResult(false, null);
      case SET_INTERSECT:
        ThetaIntersection intersection = _setOperationBuilder.buildIntersection();
        for (ExpressionContext argument : arguments) {
          intersection.intersect(evaluatePostAggregationExpression(argument, sketches));
        }
        return intersection.getResult(false, null);
      case SET_DIFF:
        ThetaAnotB diff = _setOperationBuilder.buildANotB();
        diff.setA(evaluatePostAggregationExpression(arguments.get(0), sketches));
        diff.notB(evaluatePostAggregationExpression(arguments.get(1), sketches));
        return diff.getResult(false, null, false);
      default:
        throw new IllegalStateException();
    }
  }

  /// Helper class to wrap the theta-sketch parameters.  The initial values for the parameters are set to the
  /// same defaults in the Apache Datasketches library.
  private static class Parameters {
    private static final char PARAMETER_DELIMITER = ';';
    private static final char PARAMETER_KEY_VALUE_SEPARATOR = '=';
    private static final String NOMINAL_ENTRIES_KEY = "nominalEntries";
    private static final String SAMPLING_PROBABILITY_KEY = "samplingProbability";
    private static final String ACCUMULATOR_THRESHOLD_KEY = "accumulatorThreshold";

    private int _nominalEntries = ThetaUtil.DEFAULT_NOMINAL_ENTRIES;
    private int _accumulatorThreshold = DEFAULT_ACCUMULATOR_THRESHOLD;
    private float _samplingProbability = 1.0F;

    Parameters(String parametersString) {
      StringUtils.deleteWhitespace(parametersString);
      String[] keyValuePairs = StringUtils.split(parametersString, PARAMETER_DELIMITER);
      for (String keyValuePair : keyValuePairs) {
        String[] keyAndValue = StringUtils.split(keyValuePair, PARAMETER_KEY_VALUE_SEPARATOR);
        Preconditions.checkArgument(keyAndValue.length == 2, "Invalid parameter: %s", keyValuePair);
        String key = keyAndValue[0];
        String value = keyAndValue[1];
        if (key.equalsIgnoreCase(NOMINAL_ENTRIES_KEY)) {
          _nominalEntries = Integer.parseInt(value);
        } else if (key.equalsIgnoreCase(SAMPLING_PROBABILITY_KEY)) {
          _samplingProbability = Float.parseFloat(value);
        } else if (key.equalsIgnoreCase(ACCUMULATOR_THRESHOLD_KEY)) {
          _accumulatorThreshold = Integer.parseInt(value);
        } else {
          throw new IllegalArgumentException("Invalid parameter key: " + key);
        }
      }
    }

    int getNominalEntries() {
      return _nominalEntries;
    }

    float getSamplingProbability() {
      return _samplingProbability;
    }

    int getAccumulatorThreshold() {
      return _accumulatorThreshold;
    }
  }

  /// Helper interface to evaluate the filter on the values.
  private interface FilterEvaluator {

    /// Evaluates the given values with the filter, returns `true` if the values pass the filter, `false`
    /// otherwise.
    boolean evaluate(boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays, int index);
  }

  private static class AndFilterEvaluator implements FilterEvaluator {
    final List<FilterEvaluator> _children;

    private AndFilterEvaluator(List<FilterEvaluator> children) {
      _children = children;
    }

    @Override
    public boolean evaluate(boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays, int index) {
      for (FilterEvaluator child : _children) {
        if (!child.evaluate(singleValues, valueTypes, valueArrays, index)) {
          return false;
        }
      }
      return true;
    }
  }

  private static class OrFilterEvaluator implements FilterEvaluator {
    final List<FilterEvaluator> _children;

    private OrFilterEvaluator(List<FilterEvaluator> children) {
      _children = children;
    }

    @Override
    public boolean evaluate(boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays, int index) {
      for (FilterEvaluator child : _children) {
        if (child.evaluate(singleValues, valueTypes, valueArrays, index)) {
          return true;
        }
      }
      return false;
    }
  }

  private static class NotFilterEvaluator implements FilterEvaluator {
    final FilterEvaluator _child;

    private NotFilterEvaluator(FilterEvaluator child) {
      _child = child;
    }

    @Override
    public boolean evaluate(boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays, int index) {
      return !_child.evaluate(singleValues, valueTypes, valueArrays, index);
    }
  }

  private static class PredicateFilterEvaluator implements FilterEvaluator {
    final Predicate _predicate;
    final int _expressionIndex;
    PredicateEvaluator _predicateEvaluator;

    private PredicateFilterEvaluator(Predicate predicate, int expressionIndex) {
      _predicate = predicate;
      _expressionIndex = expressionIndex;
    }

    @Override
    public boolean evaluate(boolean[] singleValues, DataType[] valueTypes, Object[] valueArrays, int index) {
      boolean singleValue = singleValues[_expressionIndex];
      DataType valueType = valueTypes[_expressionIndex];
      Object valueArray = valueArrays[_expressionIndex];
      if (_predicateEvaluator == null) {
        // Intermediate-result predicate evaluation has no DataSource — pass null to take the raw-value path.
        _predicateEvaluator = PredicateEvaluatorProvider.getPredicateEvaluator(_predicate, null, valueType, null);
      }
      if (singleValue) {
        switch (valueType.getStoredType()) {
          case INT:
            return _predicateEvaluator.applySV(((int[]) valueArray)[index]);
          case LONG:
            return _predicateEvaluator.applySV(((long[]) valueArray)[index]);
          case FLOAT:
            return _predicateEvaluator.applySV(((float[]) valueArray)[index]);
          case DOUBLE:
            return _predicateEvaluator.applySV(((double[]) valueArray)[index]);
          case STRING:
            return _predicateEvaluator.applySV(((String[]) valueArray)[index]);
          case BYTES:
            return _predicateEvaluator.applySV(((byte[][]) valueArray)[index]);
          default:
            throw new IllegalStateException();
        }
      } else {
        switch (valueType.getStoredType()) {
          case INT:
            int[] intValues = ((int[][]) valueArray)[index];
            return _predicateEvaluator.applyMV(intValues, intValues.length);
          case LONG:
            long[] longValues = ((long[][]) valueArray)[index];
            return _predicateEvaluator.applyMV(longValues, longValues.length);
          case FLOAT:
            float[] floatValues = ((float[][]) valueArray)[index];
            return _predicateEvaluator.applyMV(floatValues, floatValues.length);
          case DOUBLE:
            double[] doubleValues = ((double[][]) valueArray)[index];
            return _predicateEvaluator.applyMV(doubleValues, doubleValues.length);
          case STRING:
            String[] stringValues = ((String[][]) valueArray)[index];
            return _predicateEvaluator.applyMV(stringValues, stringValues.length);
          case BYTES:
            byte[][] bytesValues = ((byte[][][]) valueArray)[index];
            return _predicateEvaluator.applyMV(bytesValues, bytesValues.length);
          default:
            throw new IllegalStateException();
        }
      }
    }
  }
}
