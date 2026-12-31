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
package org.apache.pinot.core.operator.filter;

import com.google.common.base.CaseFormat;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.utils.HashUtil;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.ExplainAttributeBuilder;
import org.apache.pinot.core.operator.dociditerators.ExpressionScanDocIdIterator;
import org.apache.pinot.core.operator.docidsets.EmptyDocIdSet;
import org.apache.pinot.core.operator.docidsets.ExpressionDocIdSet;
import org.apache.pinot.core.operator.docidsets.NotDocIdSet;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluatorProvider;
import org.apache.pinot.core.operator.transform.function.TransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.spi.data.Schema;


public class ExpressionFilterOperator extends BaseFilterOperator {
  private static final String EXPLAIN_NAME = "FILTER_EXPRESSION";

  private final QueryContext _queryContext;
  private final Map<String, DataSource> _dataSourceMap;
  private final TransformFunction _transformFunction;
  private final Predicate _predicate;
  private final Predicate.Type _predicateType;
  @Nullable
  private final PredicateEvaluator _predicateEvaluator;

  public ExpressionFilterOperator(IndexSegment segment, QueryContext queryContext, Predicate predicate, int numDocs) {
    this(segment, queryContext, predicate, numDocs, queryContext.getSchema());
  }

  public ExpressionFilterOperator(IndexSegment segment, QueryContext queryContext, Predicate predicate, int numDocs,
      Schema schema) {
    super(numDocs, queryContext.isNullHandlingEnabled());
    _queryContext = queryContext;

    Set<String> columns = new HashSet<>();
    ExpressionContext lhs = predicate.getLhs();
    lhs.getColumns(columns);
    int mapCapacity = HashUtil.getHashMapCapacity(columns.size());
    _dataSourceMap = new HashMap<>(mapCapacity);
    Map<String, ColumnContext> columnContextMap = new HashMap<>(mapCapacity);
    columns.forEach(column -> {
      DataSource dataSource = segment.getDataSource(column, schema);
      _dataSourceMap.put(column, dataSource);
      columnContextMap.put(column, ColumnContext.fromDataSource(dataSource));
    });
    _transformFunction = TransformFunctionFactory.get(lhs, columnContextMap, _queryContext);
    _predicate = predicate;
    _predicateType = predicate.getType();
    if (_predicateType == Predicate.Type.IS_NULL || _predicateType == Predicate.Type.IS_NOT_NULL) {
      _predicateEvaluator = null;
    } else {
      _predicateEvaluator =
          PredicateEvaluatorProvider.getPredicateEvaluator(predicate, _transformFunction.getDictionary(),
              _transformFunction.getResultMetadata().getDataType(), _queryContext);
    }
  }

  @Override
  protected BlockDocIdSet getTrues() {
    if (_predicateType == Predicate.Type.IS_NULL) {
      return getExpressionNulls();
    } else if (_predicateType == Predicate.Type.IS_NOT_NULL) {
      return new NotDocIdSet(getExpressionNulls(), _numDocs);
    } else {
      return new ExpressionDocIdSet(_transformFunction, _predicateEvaluator, _dataSourceMap, _numDocs,
          ExpressionScanDocIdIterator.PredicateEvaluationResult.TRUE, _queryContext);
    }
  }

  /// `IS NULL` and `IS NOT NULL` are two-valued: a null expression makes them true or false, never UNKNOWN. Every other
  /// predicate is UNKNOWN where the expression is null.
  @Override
  protected BlockDocIdSet getNulls() {
    return isNullCheck() ? EmptyDocIdSet.unscanned() : getExpressionNulls();
  }

  @Override
  public boolean mayHaveNulls() {
    return _nullHandlingEnabled && !isNullCheck();
  }

  private boolean isNullCheck() {
    return _predicateType == Predicate.Type.IS_NULL || _predicateType == Predicate.Type.IS_NOT_NULL;
  }

  /// Returns the documents the expression evaluates to null for.
  private BlockDocIdSet getExpressionNulls() {
    return new ExpressionDocIdSet(_transformFunction, null, _dataSourceMap, _numDocs,
        ExpressionScanDocIdIterator.PredicateEvaluationResult.NULL, _queryContext);
  }

  @Override
  protected BlockDocIdSet getFalses() {
    if (_predicateType == Predicate.Type.IS_NULL) {
      return new NotDocIdSet(getExpressionNulls(), _numDocs);
    } else if (_predicateType == Predicate.Type.IS_NOT_NULL) {
      return getExpressionNulls();
    } else {
      return new ExpressionDocIdSet(_transformFunction, _predicateEvaluator, _dataSourceMap, _numDocs,
          ExpressionScanDocIdIterator.PredicateEvaluationResult.FALSE, _queryContext);
    }
  }

  @Override
  public List<Operator<?>> getChildOperators() {
    return List.of();
  }

  @Override
  public String toExplainString() {
    Predicate.Type predicateType =
        _predicateEvaluator != null ? _predicateEvaluator.getPredicateType() : _predicateType;
    Predicate predicate = _predicateEvaluator != null ? _predicateEvaluator.getPredicate() : _predicate;
    StringBuilder stringBuilder = new StringBuilder(EXPLAIN_NAME).append("(operator:").append(predicateType);
    stringBuilder.append(",predicate:").append(predicate.toString());
    return stringBuilder.append(')').toString();
  }

  @Override
  protected String getExplainName() {
    return CaseFormat.UPPER_UNDERSCORE.to(CaseFormat.UPPER_CAMEL, EXPLAIN_NAME);
  }

  @Override
  protected void explainAttributes(ExplainAttributeBuilder attributeBuilder) {
    super.explainAttributes(attributeBuilder);
    Predicate.Type predicateType =
        _predicateEvaluator != null ? _predicateEvaluator.getPredicateType() : _predicateType;
    Predicate predicate = _predicateEvaluator != null ? _predicateEvaluator.getPredicate() : _predicate;
    attributeBuilder.putString("operator", predicateType.name());
    attributeBuilder.putString("predicate", predicate.toString());
  }
}
