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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.config.provider.ColumnNameResolver;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.core.query.aggregation.function.AggregationFunctionUtils;
import org.apache.pinot.core.query.reduce.PostAggregationHandler;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.planner.logical.RelToPlanNodeConverter;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;


/// Similar to [org.apache.pinot.core.operator.blocks.results.ResultsBlockUtils] which handles empty results on the
/// server side, this class handles empty results on the broker side.
// TODO: Consider extracting common code for these 2 classes.
@SuppressWarnings({"rawtypes", "unchecked"})
public class EmptyResponseUtils {
  private EmptyResponseUtils() {
  }

  // TODO: Use schema to fill the correct data types for empty results.
  public static ResultTable buildEmptyResultTable(QueryContext queryContext) {
    if (queryContext.getAggregationFunctions() == null) {
      return buildEmptySelectionResultTable(queryContext);
    }
    if (queryContext.getGroupByExpressions() == null) {
      return buildEmptyAggregationResultTable(queryContext);
    }
    return buildEmptyGroupByResultTable(queryContext);
  }

  private static ResultTable buildEmptySelectionResultTable(QueryContext queryContext) {
    List<ExpressionContext> selectExpressions = queryContext.getSelectExpressions();
    List<String> aliases = queryContext.getAliasList();
    int numSelectExpressions = selectExpressions.size();
    String[] columnNames = new String[numSelectExpressions];
    for (int i = 0; i < numSelectExpressions; i++) {
      if (selectExpressions.size() == aliases.size() && aliases.get(i) != null) {
        columnNames[i] = aliases.get(i);
      } else {
        columnNames[i] = selectExpressions.get(i).toString();
      }
    }
    ColumnDataType[] columnDataTypes = new ColumnDataType[numSelectExpressions];
    // NOTE: Use STRING column data type as default for selection query
    Arrays.fill(columnDataTypes, ColumnDataType.STRING);
    return new ResultTable(new DataSchema(columnNames, columnDataTypes), List.of());
  }

  private static ResultTable buildEmptyAggregationResultTable(QueryContext queryContext) {
    List<Pair<AggregationFunction, FilterContext>> filteredAggregationFunctions =
        queryContext.getFilteredAggregationFunctions();
    assert filteredAggregationFunctions != null;
    int numAggregations = filteredAggregationFunctions.size();

    // Build pre-post-aggregation DataSchema from individual aggregation functions
    String[] preAggColumnNames = new String[numAggregations];
    ColumnDataType[] preAggColumnDataTypes = new ColumnDataType[numAggregations];
    Object[] rawRow = new Object[numAggregations];
    for (int i = 0; i < numAggregations; i++) {
      Pair<AggregationFunction, FilterContext> pair = filteredAggregationFunctions.get(i);
      AggregationFunction aggregationFunction = pair.getLeft();
      preAggColumnNames[i] = AggregationFunctionUtils.getResultColumnName(aggregationFunction, pair.getRight());
      preAggColumnDataTypes[i] = aggregationFunction.getFinalResultColumnType();
      Object finalResult = aggregationFunction.extractFinalResult(
          aggregationFunction.extractAggregationResult(aggregationFunction.createAggregationResultHolder()));
      rawRow[i] = finalResult != null ? preAggColumnDataTypes[i].convert(finalResult) : null;
    }
    DataSchema prePostAggDataSchema = new DataSchema(preAggColumnNames, preAggColumnDataTypes);

    // Use PostAggregationHandler to evaluate post-aggregation expressions and reorder columns
    PostAggregationHandler postAggregationHandler = new PostAggregationHandler(queryContext, prePostAggDataSchema);
    DataSchema resultDataSchema = postAggregationHandler.getResultDataSchema();
    Object[] resultRow = postAggregationHandler.getResult(rawRow);

    applyAliases(queryContext, resultDataSchema);
    return new ResultTable(resultDataSchema, List.<Object[]>of(resultRow));
  }

  private static ResultTable buildEmptyGroupByResultTable(QueryContext queryContext) {
    List<Pair<AggregationFunction, FilterContext>> filteredAggregationFunctions =
        queryContext.getFilteredAggregationFunctions();
    List<ExpressionContext> groupByExpressions = queryContext.getGroupByExpressions();
    assert filteredAggregationFunctions != null && groupByExpressions != null;
    int numGroupByExpressions = groupByExpressions.size();
    int numAggregations = filteredAggregationFunctions.size();
    int numColumns = numGroupByExpressions + numAggregations;

    // Build pre-post-aggregation DataSchema with group-by columns followed by aggregation columns
    String[] preAggColumnNames = new String[numColumns];
    ColumnDataType[] preAggColumnDataTypes = new ColumnDataType[numColumns];
    for (int i = 0; i < numGroupByExpressions; i++) {
      preAggColumnNames[i] = groupByExpressions.get(i).toString();
      // Use STRING column data type as default for group-by expressions
      preAggColumnDataTypes[i] = ColumnDataType.STRING;
    }
    for (int i = 0; i < numAggregations; i++) {
      Pair<AggregationFunction, FilterContext> pair = filteredAggregationFunctions.get(i);
      AggregationFunction aggregationFunction = pair.getLeft();
      preAggColumnNames[numGroupByExpressions + i] =
          AggregationFunctionUtils.getResultColumnName(aggregationFunction, pair.getRight());
      preAggColumnDataTypes[numGroupByExpressions + i] = aggregationFunction.getFinalResultColumnType();
    }
    DataSchema prePostAggDataSchema = new DataSchema(preAggColumnNames, preAggColumnDataTypes);

    // Use PostAggregationHandler to evaluate post-aggregation expressions and reorder columns
    PostAggregationHandler postAggregationHandler = new PostAggregationHandler(queryContext, prePostAggDataSchema);
    DataSchema resultDataSchema = postAggregationHandler.getResultDataSchema();

    applyAliases(queryContext, resultDataSchema);
    return new ResultTable(resultDataSchema, List.of());
  }

  private static void applyAliases(QueryContext queryContext, DataSchema dataSchema) {
    List<String> aliasList = queryContext.getAliasList();
    if (aliasList == null || aliasList.isEmpty()) {
      return;
    }
    String[] columnNames = dataSchema.getColumnNames();
    List<ExpressionContext> selectExpressions = queryContext.getSelectExpressions();
    int numSelectExpressions = selectExpressions.size();
    if (columnNames.length != numSelectExpressions || aliasList.size() != numSelectExpressions) {
      return;
    }
    for (int i = 0; i < numSelectExpressions; i++) {
      String alias = aliasList.get(i);
      if (alias != null) {
        columnNames[i] = alias;
      }
    }
  }

  /// Returns whether to compile the query with the multi-stage planner to fill the schema of an empty response. Never
  /// for a table whose schema resolves aliases (see [org.apache.pinot.spi.data.ColumnNameMode]), even when enabled:
  /// the multi-stage catalog lists physical columns, so `SELECT *` would come back with hidden columns and physical
  /// names in schema order, unlike the single-stage response. The schema-based fill below handles those tables.
  // TODO: once the multi-stage catalog resolves query names, allow it for those tables again, but only if its columns
  //  for `SELECT *` match the single-stage engine: hidden columns left out, sorted and named by display name
  ///
  /// The mode is read from the given schema, the one the query was compiled with, rather than from the table cache,
  /// which could have a newer version of the schema by now.
  @VisibleForTesting
  static boolean useMseToFillSchema(boolean useMSE, Schema schema) {
    return useMSE && !schema.getColumnNameMode().usesAliases();
  }

  /// Same as [#fillEmptyResponseSchema(boolean, BrokerResponse, TableCache, Schema, String, String, List)] without the
  /// select list, so result columns are matched to schema columns by name only.
  public static void fillEmptyResponseSchema(boolean useMSE, BrokerResponse response, TableCache tableCache,
      Schema schema, String database, String query) {
    fillEmptyResponseSchema(useMSE, response, tableCache, schema, database, query, null);
  }

  /// Tries to fill an [DataSchema] when no row has been returned.
  ///
  /// Response data schema can be inaccurate (all columns set to STRING) when all segments are pruned on broker or
  /// server.
  ///
  /// Priority is:
  /// - Types from multi-stage engine validation for the given query (if allowed).
  /// - Types from schema for the given table (only applicable to columns).
  /// - Types from single-stage engine response (no action).
  ///
  /// Multi-stage engine schema will be available only if query compiles.
  ///
  /// @param selectList the select list of the query servers ran, with physical column names, or `null`. When it has
  ///                   one item per result column, a result column takes the type of the column its item selects, and
  ///                   none if the item is not a column, whatever its header: a select alias can equal the name of
  ///                   another column, as in `SELECT a + 1 AS b`, and in a schema that resolves aliases a header is a
  ///                   query name, which can be another column's physical name. Otherwise result columns are matched
  ///                   by header.
  public static void fillEmptyResponseSchema(boolean useMSE, BrokerResponse response, TableCache tableCache,
      Schema schema, String database, String query, @Nullable List<Expression> selectList) {
    Preconditions.checkState(response.getNumRowsResultSet() == 0, "Cannot fill schema for non-empty response");

    DataSchema dataSchema = response.getResultTable() != null ? response.getResultTable().getDataSchema() : null;

    List<RelDataTypeField> dataTypeFields = null;
    // Turn on (with pinot.broker.use.mse.to.fill.empty.response.schema=true or query option
    // useMSEToFillEmptyResponseSchema=true) only for clusters where no queries with huge IN clauses are expected
    // (see https://github.com/apache/pinot/issues/15064)
    if (useMseToFillSchema(useMSE, schema)) {
      QueryEnvironment queryEnvironment = new QueryEnvironment(database, tableCache, null);
      RelRoot root;
      try (QueryEnvironment.CompiledQuery compiledQuery = queryEnvironment.compile(query)) {
        root = compiledQuery.getRelRoot();
      } catch (Exception ignored) {
        root = null;
      }
      if (root != null && root.validatedRowType != null) {
        dataTypeFields = root.validatedRowType.getFieldList();
      }
    }

    if (dataSchema == null && dataTypeFields == null) {
      // No schema available, nothing we can do
      return;
    }

    if (dataSchema == null || (dataTypeFields != null && dataSchema.size() != dataTypeFields.size())) {
      // If data schema is not available or has different number of columns than the validated row type, we use the
      // validated row type to populate the schema.
      int numColumns = dataTypeFields.size();
      String[] columnNames = new String[numColumns];
      ColumnDataType[] columnDataTypes = new ColumnDataType[numColumns];
      for (int i = 0; i < numColumns; i++) {
        RelDataTypeField dataTypeField = dataTypeFields.get(i);
        columnNames[i] = dataTypeField.getName();
        ColumnDataType columnDataType;
        try {
          columnDataType = RelToPlanNodeConverter.convertToColumnDataType(dataTypeField.getType());
        } catch (Exception ignored) {
          columnDataType = ColumnDataType.UNKNOWN;
        }
        columnDataTypes[i] = columnDataType;
      }
      response.setResultTable(new ResultTable(new DataSchema(columnNames, columnDataTypes), List.of()));
      return;
    }

    // When data schema is available, try to fix the data types within it.
    ColumnDataType[] columnDataTypes = dataSchema.getColumnDataTypes();
    int numColumns = columnDataTypes.length;
    if (dataTypeFields != null) {
      // Fill data type with the validated row type when it is available.
      for (int i = 0; i < numColumns; i++) {
        try {
          columnDataTypes[i] = RelToPlanNodeConverter.convertToColumnDataType(dataTypeFields.get(i).getType());
        } catch (Exception ignored) {
          // Ignore exception and keep the type from response
        }
      }
    } else {
      // Fill data type with the schema when validated row type is not available.
      String[] columnNames = dataSchema.getColumnNames();
      List<Expression> selectItems = selectList != null ? getSelectItems(selectList) : null;
      boolean matchByPosition = selectItems != null && selectItems.size() == numColumns;
      // Built from the given schema, not read from the table cache, for the same reason as the mode above
      ColumnNameResolver columnNameResolver = matchByPosition || !schema.getColumnNameMode().usesAliases() ? null
          : ColumnNameResolver.create(schema, tableCache.isIgnoreCase());
      for (int i = 0; i < numColumns; i++) {
        FieldSpec fieldSpec = matchByPosition ? getSelectedFieldSpec(schema, selectItems.get(i))
            : getFieldSpec(schema, columnNames[i], columnNameResolver);
        if (fieldSpec != null) {
          try {
            columnDataTypes[i] = ColumnDataType.fromDataType(fieldSpec.getDataType(), fieldSpec.isSingleValueField());
          } catch (Exception ignored) {
            // Ignore exception and keep the type from response
          }
        }
      }
    }
  }

  /// Returns the select items, with the items of a `DISTINCT` select list in place of the `DISTINCT` call, and `null`
  /// for a select list with `*`, which servers expand.
  @Nullable
  private static List<Expression> getSelectItems(List<Expression> selectList) {
    if (selectList.size() == 1) {
      Function function = selectList.get(0).getFunctionCall();
      if (function != null && function.getOperator().equals("distinct")) {
        return getSelectItems(function.getOperands());
      }
    }
    for (Expression expression : selectList) {
      Identifier identifier = expression.getIdentifier();
      if (identifier != null && identifier.getName().equals("*")) {
        return null;
      }
    }
    return selectList;
  }

  /// Returns the field spec of the column the select item selects, or `null` if it selects anything else
  @Nullable
  private static FieldSpec getSelectedFieldSpec(Schema schema, Expression selectItem) {
    Function function = selectItem.getFunctionCall();
    Expression selected = function != null && function.getOperator().equals("as") ? function.getOperands().get(0)
        : selectItem;
    Identifier identifier = selected.getIdentifier();
    return identifier != null ? schema.getFieldSpecFor(identifier.getName()) : null;
  }

  /// Returns the field spec of a result column by its header. In a schema that resolves aliases a header is a query
  /// name, which can differ from, or even equal another column's, physical name.
  @Nullable
  private static FieldSpec getFieldSpec(Schema schema, String columnName,
      @Nullable ColumnNameResolver columnNameResolver) {
    if (columnNameResolver == null || !columnNameResolver.getColumnNameMode().usesAliases()) {
      return schema.getFieldSpecFor(columnName);
    }
    String physicalColumnName;
    try {
      physicalColumnName = columnNameResolver.resolve(columnName);
    } catch (BadQueryRequestException e) {
      return null;
    }
    return physicalColumnName != null ? schema.getFieldSpecFor(physicalColumnName) : null;
  }
}
