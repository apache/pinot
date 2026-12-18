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
import java.util.Arrays;
import java.util.List;
import org.apache.pinot.common.config.provider.StaticTableCache;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ColumnNameMode;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class EmptyResponseUtilsTest {

  /// An aggregation whose answer over no input is `NULL` has to survive the whole empty-response path.
  ///
  /// This is the path that produced the NPE this contract exists to prevent: the result table is built by calling
  /// `extractFinalResult(extractAggregationResult(createAggregationResultHolder()))` on an untouched holder, and the
  /// value it returns is then passed to [ColumnDataType#convert]. A function that wraps the `null` in a serializer
  /// rather than resolving it fails at one of those two steps, not at extraction.
  @Test
  public void testBuildEmptyResultTableWithNullFinalResults() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT PERCENTILERAWKLL(a, 50), MAXSTRING(b), MINSTRING(b) FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING, ColumnDataType.STRING
    });
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    Object[] row = rows.get(0);
    assertNull(row[0]);
    assertNull(row[1]);
    assertNull(row[2]);
  }

  @Test
  public void testBuildEmptyResultTable() {
    // Selection
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT a, b FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"a", "b"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING
    });
    assertTrue(resultTable.getRows().isEmpty());

    // Distinct
    queryContext = QueryContextConverterUtils.getQueryContext("SELECT DISTINCT a, b FROM testTable WHERE foo = 'bar'");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"a", "b"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING
    });
    assertTrue(resultTable.getRows().isEmpty());

    // Aggregation
    queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT COUNT(*), SUM(a), MAX(b) FROM testTable WHERE foo = 'bar'");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"count(*)", "sum(a)", "max(b)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.LONG, ColumnDataType.DOUBLE, ColumnDataType.DOUBLE
    });
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    Object[] row = rows.get(0);
    assertEquals(row[0], 0L);
    assertEquals(row[1], 0.0);
    assertEquals(row[2], Double.NEGATIVE_INFINITY);

    // Group-by
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT c, d, COUNT(*), SUM(a), MAX(b) FROM testTable WHERE foo = 'bar' GROUP BY c, d");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"c", "d", "count(*)", "sum(a)", "max(b)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING, ColumnDataType.LONG, ColumnDataType.DOUBLE, ColumnDataType.DOUBLE
    });
    assertTrue(resultTable.getRows().isEmpty());
  }

  @Test
  public void testBuildEmptyResultTableWithAliases() {
    // Selection
    QueryContext queryContext =
        QueryContextConverterUtils.getQueryContext("SELECT a AS col_a, b AS col_B, c FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"col_a", "col_B", "c"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING, ColumnDataType.STRING
    });
    assertTrue(resultTable.getRows().isEmpty());

    // Distinct
    queryContext = QueryContextConverterUtils.getQueryContext(
          "SELECT DISTINCT a, b AS col_B FROM testTable WHERE foo = 'bar'");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"a", "col_B"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING
    });
    assertTrue(resultTable.getRows().isEmpty());

    // Aggregation
    queryContext =
        QueryContextConverterUtils.getQueryContext(
            "SELECT COUNT(*) AS num_test, SUM(a) AS Total, MAX(b) AS largest, MIN(b) FROM testTable WHERE foo = 'bar'");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"num_test", "Total", "largest", "min(b)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.LONG, ColumnDataType.DOUBLE, ColumnDataType.DOUBLE, ColumnDataType.DOUBLE
    });
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    Object[] row = rows.get(0);
    assertEquals(row[0], 0L);
    assertEquals(row[1], 0.0);
    assertEquals(row[2], Double.NEGATIVE_INFINITY);

    // Group-by
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT c, d AS col_d, COUNT(*) AS num_test, SUM(a) AS Total, MAX(b) AS largest, MIN(b) "
            + "FROM testTable WHERE foo = 'bar' GROUP BY c, d");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"c", "col_d", "num_test", "Total", "largest", "min(b)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{
        ColumnDataType.STRING, ColumnDataType.STRING, ColumnDataType.LONG,
        ColumnDataType.DOUBLE, ColumnDataType.DOUBLE, ColumnDataType.DOUBLE
    });
    assertTrue(resultTable.getRows().isEmpty());
  }

  @Test
  public void testBuildEmptyResultTableWithPostAggregation() {
    // Aggregation with post-aggregation expression and aliases
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT SUM(a) * 1.0 / COUNT(*) AS rate, SUM(a) AS total FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"rate", "total"});
    assertEquals(dataSchema.getColumnDataTypes(),
        new ColumnDataType[]{ColumnDataType.DOUBLE, ColumnDataType.DOUBLE});
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);

    // Aggregation with post-aggregation expression without alias
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT SUM(a) + MAX(b) FROM testTable WHERE foo = 'bar'");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.size(), 1);
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{ColumnDataType.DOUBLE});
    rows = resultTable.getRows();
    assertEquals(rows.size(), 1);

    // Group-by with post-aggregation expression
    queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT c, SUM(a) * 1.0 / COUNT(*) AS rate FROM testTable WHERE foo = 'bar' GROUP BY c");
    resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    dataSchema = resultTable.getDataSchema();
    assertEquals(dataSchema.getColumnNames(), new String[]{"c", "rate"});
    assertEquals(dataSchema.getColumnDataTypes(),
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.DOUBLE});
    assertTrue(resultTable.getRows().isEmpty());
  }

  @Test
  public void testBuildEmptyResultTableWithDistinctCountRawHLL() {
    // Test DISTINCTCOUNTRAWHLL aggregation with empty results
    // This should not throw a Jackson serialization error
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT DISTINCTCOUNTRAWHLL(a) FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();

    // Verify schema is correct
    assertEquals(dataSchema.getColumnNames(), new String[]{"distinctcountrawhll(a)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{ColumnDataType.STRING});

    // Verify we have one row with a result
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    Object[] row = rows.get(0);
    assertNotNull(row[0], "Result should not be null");

    // The critical test: verify the result is a String (or can be serialized)
    // This will fail before the fix because row[0] is a SerializedHLL object
    assertTrue(row[0] instanceof String,
        "Result should be a String, but got: " + row[0].getClass().getName());

    // Verify it can be serialized to JSON (this is where the original bug manifests)
    BrokerResponseNative response = new BrokerResponseNative();
    response.setResultTable(resultTable);
    try {
      String jsonString = response.toJsonString();
      assertNotNull(jsonString, "Should be able to serialize to JSON");
    } catch (Exception e) {
      throw new AssertionError("Failed to serialize BrokerResponseNative to JSON: " + e.getMessage(), e);
    }
  }

  @Test
  public void testBuildEmptyResultTableWithDistinctCountRawHLLPlus() {
    // Test DISTINCTCOUNTRAWHLLPLUS aggregation with empty results
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT DISTINCTCOUNTRAWHLLPLUS(a) FROM testTable WHERE foo = 'bar'");
    ResultTable resultTable = EmptyResponseUtils.buildEmptyResultTable(queryContext);
    DataSchema dataSchema = resultTable.getDataSchema();

    // Verify schema is correct
    assertEquals(dataSchema.getColumnNames(), new String[]{"distinctcountrawhllplus(a)"});
    assertEquals(dataSchema.getColumnDataTypes(), new ColumnDataType[]{ColumnDataType.STRING});

    // Verify we have one row with a result
    List<Object[]> rows = resultTable.getRows();
    assertEquals(rows.size(), 1);
    Object[] row = rows.get(0);
    assertNotNull(row[0], "Result should not be null");

    // Verify the result is a String
    assertTrue(row[0] instanceof String,
        "Result should be a String, but got: " + row[0].getClass().getName());

    // Verify it can be serialized to JSON
    BrokerResponseNative response = new BrokerResponseNative();
    response.setResultTable(resultTable);
    try {
      String jsonString = response.toJsonString();
      assertNotNull(jsonString, "Should be able to serialize to JSON");
    } catch (Exception e) {
      throw new AssertionError("Failed to serialize BrokerResponseNative to JSON: " + e.getMessage(), e);
    }
  }

  /// For a table whose schema resolves aliases, the multi-stage fill lists the same columns for `SELECT *` as the
  /// single-stage engine, sorted and named by display name. Both leave out `$` display names, so a column renamed to
  /// `$dropped_3` is left out, and a `$` physical column renamed to `z` is listed in `ALIASES_OVERRIDE`.
  @Test
  public void testMseFillMatchesSingleStageStarForAliasModes() {
    for (ColumnNameMode mode : List.of(ColumnNameMode.NAME_AND_ALIASES, ColumnNameMode.ALIASES_OVERRIDE)) {
      Schema schema = new Schema.SchemaBuilder().setSchemaName("t").setColumnNameMode(mode)
          .addSingleValueDimension("a", DataType.INT).addSingleValueDimension("b", DataType.STRING)
          .addSingleValueDimension("c", DataType.LONG).addSingleValueDimension("d", DataType.INT)
          .addSingleValueDimension("$raw", DataType.INT).build();
      schema.getFieldSpecFor("a").setAliases(List.of("y"));
      schema.getFieldSpecFor("b").setAliases(List.of("x"));
      schema.getFieldSpecFor("d").setAliases(List.of("$dropped_3"));
      schema.getFieldSpecFor("$raw").setAliases(List.of("z"));
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
      StaticTableCache tableCache = new StaticTableCache(List.of(tableConfig), List.of(schema), null, true);

      PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery("SELECT * FROM t");
      QueryNameRewriter.rewrite("t", pinotQuery, tableCache.getColumnNameResolver("t"));
      List<String> singleStageColumns = new ArrayList<>();
      for (Expression expression : pinotQuery.getSelectList()) {
        singleStageColumns.add(expression.getFunctionCall() != null
            ? expression.getFunctionCall().getOperands().get(1).getIdentifier().getName()
            : expression.getIdentifier().getName());
      }

      BrokerResponseNative response = new BrokerResponseNative();
      EmptyResponseUtils.fillEmptyResponseSchema(true, response, tableCache, schema,
          CommonConstants.DEFAULT_DATABASE, "SELECT * FROM t");
      assertNotNull(response.getResultTable(), mode.name());
      assertEquals(List.of(response.getResultTable().getDataSchema().getColumnNames()), singleStageColumns,
          mode.name());
      // ALIASES_OVERRIDE shows aliases, and the name of the column without aliases; NAME_AND_ALIASES shows names
      assertEquals(singleStageColumns,
          mode == ColumnNameMode.ALIASES_OVERRIDE ? List.of("c", "x", "y", "z") : List.of("a", "b", "c", "d"));
    }
  }

  /// Without rows, a result column takes the type of the column its select item reads, not of the column its header
  /// names: a select alias can name another column, and with swapped aliases a header is the other column's physical
  /// name
  @Test
  public void testFillEmptyResponseSchemaTakesTypesFromSelectItems()
      throws Exception {
    // `a` is queried as `b` and `b` as `a`, with different types
    Schema swapped = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"b\"]},"
        + "{\"name\":\"b\",\"dataType\":\"STRING\",\"aliases\":[\"a\"]}]}");
    // Both headers are `a`: the first item reads the column queried as `b`, physical `a`, an INT
    assertFilledTypes(swapped, "SELECT b AS a, a FROM t", List.of("a", "a"),
        List.of(ColumnDataType.INT, ColumnDataType.STRING));

    // Same in the default mode: the header `b` of an expression is not the column `b`
    Schema defaultMode = Schema.fromString("{\"schemaName\":\"t\",\"dimensionFieldSpecs\":["
        + "{\"name\":\"a\",\"dataType\":\"INT\"},{\"name\":\"b\",\"dataType\":\"LONG\"}]}");
    assertFilledTypes(defaultMode, "SELECT a + 1 AS b, b FROM t", List.of("b", "b"),
        List.of(ColumnDataType.STRING, ColumnDataType.LONG));
    // `*`, which servers expand, is matched by header
    assertFilledTypes(defaultMode, "SELECT * FROM t", List.of("a", "b"),
        List.of(ColumnDataType.INT, ColumnDataType.LONG));
    // DISTINCT items are matched by position as well
    assertFilledTypes(swapped, "SELECT DISTINCT b AS a, a FROM t", List.of("a", "a"),
        List.of(ColumnDataType.INT, ColumnDataType.STRING));
  }

  /// Rewrites the query as the broker does, and fills an empty response whose columns all have the placeholder type
  /// STRING
  private static void assertFilledTypes(Schema schema, String query, List<String> headers,
      List<ColumnDataType> expectedTypes) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("t").build();
    StaticTableCache tableCache = new StaticTableCache(List.of(tableConfig), List.of(schema), null, false);
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    if (schema.getColumnNameMode().usesAliases()) {
      QueryNameRewriter.rewrite("t", pinotQuery, tableCache.getColumnNameResolver("t"));
    }
    ColumnDataType[] placeholderTypes = new ColumnDataType[headers.size()];
    Arrays.fill(placeholderTypes, ColumnDataType.STRING);
    BrokerResponseNative response = new BrokerResponseNative();
    response.setResultTable(
        new ResultTable(new DataSchema(headers.toArray(new String[0]), placeholderTypes), List.of()));
    EmptyResponseUtils.fillEmptyResponseSchema(false, response, tableCache, schema, CommonConstants.DEFAULT_DATABASE,
        query, pinotQuery.getSelectList());
    assertEquals(List.of(response.getResultTable().getDataSchema().getColumnDataTypes()), expectedTypes, query);
  }
}
