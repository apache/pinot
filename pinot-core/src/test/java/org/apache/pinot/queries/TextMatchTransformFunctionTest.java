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
package org.apache.pinot.queries;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.core.operator.ColumnContext;
import org.apache.pinot.core.operator.blocks.ValueBlock;
import org.apache.pinot.core.operator.transform.TransformResultMetadata;
import org.apache.pinot.core.operator.transform.function.IdentifierTransformFunction;
import org.apache.pinot.core.operator.transform.function.LiteralTransformFunction;
import org.apache.pinot.core.operator.transform.function.TextMatchTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunction;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.MultiColumnTextIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


public class TextMatchTransformFunctionTest {

  protected static final TableConfig SC_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE)
          .setTableName("testTable")
          .addFieldConfig(
              new FieldConfig.Builder("skills")
                  .withEncodingType(FieldConfig.EncodingType.RAW)
                  .withIndexTypes(List.of(FieldConfig.IndexType.TEXT))
                  .build())
          .build();

  protected static final TableConfig MC_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE)
          .setTableName("testTable")
          .addFieldConfig(
              new FieldConfig.Builder("skills")
                  .withEncodingType(FieldConfig.EncodingType.RAW)
                  .build())
          .setMultiColumnTextIndexConfig(new MultiColumnTextIndexConfig(List.of("skills")))
          .build();

  protected File _baseDir;

  @BeforeClass
  void createBaseDir() {
    try {
      _baseDir = Files.createTempDirectory(getClass().getSimpleName()).toFile();
    } catch (IOException ex) {
      throw new UncheckedIOException(ex);
    }
  }

  @AfterClass
  void destroyBaseDir()
      throws IOException {
    if (_baseDir != null) {
      FileUtils.deleteDirectory(_baseDir);
    }
  }

  @Test
  public void testDictionaryMatchesAreCachedUntilInit() {
    for (boolean rawForward : new boolean[]{false, true}) {
      TextIndexReader reader = mock(TextIndexReader.class);
      when(reader.isBuildOnDictionary()).thenReturn(true);
      QueryContext queryContext = mock(QueryContext.class);
      when(reader.getDictIds("alpha", null, queryContext)).thenReturn(MutableRoaringBitmap.bitmapOf(0));
      when(reader.getDictIds("alpha", null, null)).thenReturn(MutableRoaringBitmap.bitmapOf(1),
          MutableRoaringBitmap.bitmapOf(0, 1), new MutableRoaringBitmap());
      Dictionary dictionary = mock(Dictionary.class);
      when(dictionary.length()).thenReturn(2);
      when(dictionary.getStringValue(0)).thenReturn("alpha");
      when(dictionary.getStringValue(1)).thenReturn("beta");
      DataSourceMetadata dataSourceMetadata = mock(DataSourceMetadata.class);
      when(dataSourceMetadata.getNumDocs()).thenReturn(2);
      DataSource dataSource = mock(DataSource.class);
      when(dataSource.getDataSourceMetadata()).thenReturn(dataSourceMetadata);
      when(dataSource.getTextIndex()).thenReturn(reader);
      when(dataSource.getDictionary()).thenReturn(dictionary);
      ColumnContext columnContext = mock(ColumnContext.class);
      when(columnContext.getDataSource()).thenReturn(dataSource);
      IdentifierTransformFunction column = mock(IdentifierTransformFunction.class);
      when(column.getColumnName()).thenReturn("skills");
      when(column.getResultMetadata()).thenReturn(new TransformResultMetadata(DataType.STRING, true, true));
      when(column.getDictionary()).thenReturn(rawForward ? null : dictionary);
      LiteralTransformFunction predicate = mock(LiteralTransformFunction.class);
      when(predicate.getResultMetadata()).thenReturn(
          new TransformResultMetadata(DataType.STRING, true, false));
      when(predicate.getStringLiteral()).thenReturn("alpha");
      ValueBlock block = mock(ValueBlock.class);
      when(block.getNumDocs()).thenReturn(2);
      when(column.transformToDictIdsSV(block)).thenReturn(new int[]{0, 1});
      when(column.transformToStringValuesSV(block)).thenReturn(new String[]{"alpha", "beta"});
      List<TransformFunction> arguments = List.of(column, predicate);
      Map<String, ColumnContext> contexts = Map.of("skills", columnContext);
      TextMatchTransformFunction function = new TextMatchTransformFunction();
      function.init(arguments, contexts, queryContext);
      assertEquals(function.transformToIntValuesSV(block), new int[]{1, 0});
      assertEquals(function.transformToIntValuesSV(block), new int[]{1, 0});
      verify(reader).getDictIds("alpha", null, queryContext);
      function.init(arguments, contexts);
      assertEquals(function.transformToIntValuesSV(block), new int[]{0, 1});
      function.init(arguments, contexts);
      assertEquals(function.transformToIntValuesSV(block), new int[]{1, 1});
      function.init(arguments, contexts);
      assertEquals(function.transformToIntValuesSV(block), new int[]{0, 0});
      verify(reader, times(3)).getDictIds("alpha", null, null);
      // The all/none results do not need either representation of the forward values.
      verify(column, times(rawForward ? 0 : 3)).transformToDictIdsSV(block);
      verify(column, times(rawForward ? 3 : 0)).transformToStringValuesSV(block);
    }
  }

  @Test(dataProvider = "isMultiColumn")
  void testTextMatchValidation(boolean isMultiColumn) {
    try {
      FluentQueryTest.withBaseDir(_baseDir)
          .givenTable(
              new Schema.SchemaBuilder()
                  .setSchemaName("testTable")
                  .addMetricField("id", FieldSpec.DataType.INT)
                  .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                  .addSingleValueDimension("skills_mc", FieldSpec.DataType.STRING)
                  .build(),
              getTableConfig(isMultiColumn))
          .onFirstInstance(
              new Object[]{1, "swimming"}
          )
          .whenQuery("select TEXT_MATCH(id, 'sewing') as match from testTable");
      Assert.fail();
    } catch (BadQueryRequestException e) {
      Assert.assertEquals(e.getCause().getMessage(), "Cannot apply TEXT_MATCH on column: id without text index");
    }

    try {
      FluentQueryTest.withBaseDir(_baseDir)
          .givenTable(
              new Schema.SchemaBuilder()
                  .setSchemaName("testTable")
                  .addMetricField("id", FieldSpec.DataType.INT)
                  .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                  .build(),
              getTableConfig(isMultiColumn))
          .onFirstInstance(
              new Object[]{1, "sewing, cooking"}
          )
          .whenQuery("select TEXT_MATCH('id', 'sewing') as match from testTable");
      Assert.fail();
    } catch (BadQueryRequestException e) {
      Assert.assertEquals(e.getCause().getMessage(),
          "The first argument of TEXT_MATCH transform function must be a single-valued column");
    }

    try {
      FluentQueryTest.withBaseDir(_baseDir)
          .givenTable(
              new Schema.SchemaBuilder()
                  .setSchemaName("testTable")
                  .addMultiValueDimension("id", FieldSpec.DataType.STRING)
                  .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                  .build(),
              getTableConfig(isMultiColumn))
          .onFirstInstance(
              new Object[]{1, "sewing, cooking"}
          )
          .whenQuery("select TEXT_MATCH(id, 'sewing') as match from testTable");
      Assert.fail();
    } catch (BadQueryRequestException e) {
      Assert.assertEquals(e.getCause().getMessage(),
          "The first argument of TEXT_MATCH transform function must be a single-valued column");
    }

    try {
      FluentQueryTest.withBaseDir(_baseDir)
          .givenTable(
              new Schema.SchemaBuilder()
                  .setSchemaName("testTable")
                  .addMultiValueDimension("id", FieldSpec.DataType.STRING)
                  .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                  .build(),
              getTableConfig(isMultiColumn))
          .onFirstInstance(
              new Object[]{1, "sewing, cooking"}
          )
          .whenQuery("select TEXT_MATCH(skills, id) as match from testTable");
      Assert.fail();
    } catch (BadQueryRequestException e) {
      Assert.assertEquals(e.getCause().getMessage(),
          "The second argument of TEXT_MATCH transform function must be a single-valued string literal");
    }
  }

  @Test(dataProvider = "isMultiColumn")
  void testTextMatchAsTransformFunction(boolean isMultiColumn) {
    FluentQueryTest.withBaseDir(_baseDir)
        .givenTable(
            new Schema.SchemaBuilder()
                .setSchemaName("testTable")
                .setEnableColumnBasedNullHandling(true)
                .addMetricField("id", FieldSpec.DataType.INT)
                .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                .build(),
            getTableConfig(isMultiColumn))
        .onFirstInstance(
            new Object[]{1, "sewing, cooking"},
            new Object[]{2, "washing, cleaning"}
        )
        .andOnSecondInstance(
            new Object[]{3, "skiing, running"},
            new Object[]{4, "singing, sewing"}
        )
        .whenQuery("select id, skills, TEXT_MATCH(skills, 'sewing') as match from testTable order by id limit 100000")
        .thenResultTextIs(
            "id[INT] | skills[STRING] | match[BOOLEAN]\n"
                + "1 | sewing, cooking | true\n"
                + "2 | washing, cleaning | false\n"
                + "3 | skiing, running | false\n"
                + "4 | singing, sewing | true"
        ).whenQuery(
            "select id, skills, case when skills = 'AAA' then '?' "
                + "when  TEXT_MATCH(skills, 'sewing') then 'ok' else 'wrong' end as status "
                + "from testTable "
                + "order by id "
                + "limit 100000")
        .thenResultTextIs(
            "id[INT] | skills[STRING] | status[STRING]\n"
                + "1 | sewing, cooking | ok\n"
                + "2 | washing, cleaning | wrong\n"
                + "3 | skiing, running | wrong\n"
                + "4 | singing, sewing | ok"
        ).whenQuery(
            "select id, skills "
                + "from testTable "
                + "order by TEXT_MATCH(skills, 'sewing'), id "
                + "limit 100000")
        .thenResultTextIs(
            "id[INT] | skills[STRING]\n"
                + "2 | washing, cleaning\n"
                + "3 | skiing, running\n"
                + "1 | sewing, cooking\n"
                + "4 | singing, sewing"
        );
  }

  @Test(dataProvider = "isMultiColumn")
  public void testTextMatchInAggregation(boolean isMultiColumn) {
    FluentQueryTest.withBaseDir(_baseDir)
        .givenTable(
            new Schema.SchemaBuilder()
                .setSchemaName("testTable")
                .setEnableColumnBasedNullHandling(true)
                .addMetricField("id", FieldSpec.DataType.INT)
                .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                .build(),
            getTableConfig(isMultiColumn))
        .onFirstInstance(
            new Object[]{1, "sewing, cooking"},
            new Object[]{2, "washing, cleaning"}
        )
        .andOnSecondInstance(
            new Object[]{3, "skiing, running"},
            new Object[]{4, "singing, sewing"}
        )
        .whenQuery("select TEXT_MATCH(skills, 'sewing') as match, count(*) "
            + "from testTable "
            + "group by 1 "
            + "order by 1 ")
        .thenResultTextIs(
            "match[BOOLEAN] | count(*)[LONG]\n"
                + "false | 2\n"
                + "true | 2"
        ).whenQuery("select TEXT_MATCH(skills, 'sewing') as match, count(*) "
            + "from testTable "
            + "group by 1 "
            + "order by 1 ")
        .thenResultTextIs(
            "match[BOOLEAN] | count(*)[LONG]\n"
                + "false | 2\n"
                + "true | 2"
        );
  }

  @DataProvider(name = "isMultiColumn")
  Boolean[] isMultiColumn() {
    return new Boolean[]{false, true};
  }

  @Test(dataProvider = "isMultiColumn")
  public void testExplainTextMatch(boolean isMultiColumn) {
    FluentQueryTest.withBaseDir(_baseDir)
        .givenTable(
            new Schema.SchemaBuilder()
                .setSchemaName("testTable")
                .setEnableColumnBasedNullHandling(true)
                .addMetricField("id", FieldSpec.DataType.INT)
                .addSingleValueDimension("skills", FieldSpec.DataType.STRING)
                .build(),
            getTableConfig(isMultiColumn))
        .onFirstInstance(
            new Object[]{1, "sewing, cooking"}
        )
        .whenQuery("explain plan for select TEXT_MATCH(skills, 'sewing') as match "
            + "from testTable "
            + "where TEXT_MATCH(skills, 'swimming')")
        .thenResultTextIs(
            "Operator[STRING] | Operator_Id[INT] | Parent_Id[INT]\n"
                + "BROKER_REDUCE(limit:10) | 1 | 0\n"
                + "COMBINE_SELECT | 2 | 1\n"
                + "PLAN_START(numSegmentsForThisPlan:2) | -1 | -1\n"
                + "SELECT(selectList:text_match(skills,'sewing')) | 3 | 2\n"
                + "TRANSFORM(text_match(skills,'sewing')) | 4 | 3\n"
                + "PROJECT(skills) | 5 | 4\n"
                + "DOC_ID_SET | 6 | 5\n"
                + "FILTER_TEXT_INDEX(indexLookUp:text_index,operator:TEXT_MATCH,"
                + (isMultiColumn ? "multiColumnIndex:true," : "")
                + "predicate:text_match(skills,"
                + "'swimming')) | 7 | 6"
        );
  }

  @Test
  void testTextMatchComplexQuery() {
    String query =
        "SELECT "
            + " ( "
            + "   case "
            + "     when agent is null then 'N/A' "
            + "     when TEXT_MATCH(part, '_zz_') AND part IS NOT NULL then agent "
            + "     else '' "
            + "   end "
            + " ) as val "
            + "FROM testTable "
            + " WHERE startTime BETWEEN 0 AND 1000000 "
            + "  AND customerId = 'XYZ'  "
            + "ORDER BY startTime ASC "
            + "LIMIT 1000";

    FluentQueryTest.withBaseDir(_baseDir)
        .givenTable(
            new Schema.SchemaBuilder()
                .setSchemaName("testTable")
                .setEnableColumnBasedNullHandling(true)
                .addDimensionField("agent", FieldSpec.DataType.STRING, f -> {
                  f.setNullable(true);
                  f.setSingleValueField(true);
                })
                .addSingleValueDimension("customerId", FieldSpec.DataType.STRING)
                .addSingleValueDimension("part", FieldSpec.DataType.STRING)
                .addDateTime("startTime", FieldSpec.DataType.TIMESTAMP, "TIMESTAMP", "1:MILLISECONDS")
                .build(),
            new TableConfigBuilder(TableType.OFFLINE)
                .setTableName("testTable")
                .addFieldConfig(new FieldConfig("agent", FieldConfig.EncodingType.DICTIONARY,
                    List.of(), null, null))
                .addFieldConfig(
                    new FieldConfig("customerId", FieldConfig.EncodingType.DICTIONARY,
                        List.of(FieldConfig.IndexType.INVERTED), null, null))
                .addFieldConfig(
                    new FieldConfig("part", FieldConfig.EncodingType.RAW,
                        List.of(FieldConfig.IndexType.TEXT), null, null))
                .addFieldConfig(
                    new FieldConfig("startTime", FieldConfig.EncodingType.RAW,
                        List.of(FieldConfig.IndexType.RANGE), null, null))
                .build())
        .onFirstInstance(
            new Object[]{null, "XYZ", "_zz_", 1L},
            new Object[]{"A1", "XYZ", "_zz_", 20L}
        )
        .andOnSecondInstance(
            new Object[]{"A2", "XYZ", "_zz_", 1000L},
            new Object[]{"A3", "DEF", "_zz_", 2000L}
        )
        .whenQuery(
            "set explainAskingServers=true; "
                + "EXPLAIN PLAN FOR " + query
        )
        .thenResultTextIs(
            "Operator[STRING] | Operator_Id[INT] | Parent_Id[INT]\n"
                + "BROKER_REDUCE(sort:[startTime ASC],limit:1000) | 1 | 0\n"
                + "COMBINE_SELECT_ORDERBY_MINMAX | 2 | 1\n"
                + "PLAN_START(numSegmentsForThisPlan:1) | -1 | -1\n"
                + "SELECT_PARTIAL_ORDER_BY_LINEAR("
                + "sortedList: (startTime), unsortedList: (), rest: (case(is_null(agent),"
                + "'N/A',and(text_match(part,'_zz_'),is_not_null(part)),agent,''))) | 3 | 2\n"
                + "PROJECT(startTime) | 4 | 3\n"
                + "DOC_ID_SET | 5 | 4\n"
                + "FILTER_AND | 6 | 5\n"
                + "FILTER_INVERTED_INDEX(indexLookUp:inverted_index,operator:EQ,predicate:customerId = 'XYZ') | 7 | 6\n"
                + "FILTER_RANGE_INDEX(indexLookUp:range_index,operator:RANGE,predicate:startTime BETWEEN '0' AND "
                + "'1000000') | 8 | 6"
        ).whenQuery(query)
        .thenResultTextIs("val[STRING]\n"
            + "N/A\n"
            + "A1\n"
            + "A2");
  }

  private TableConfig getTableConfig(boolean isMultiColumn) {
    return isMultiColumn ? MC_TABLE_CONFIG : SC_TABLE_CONFIG;
  }
}
