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
package org.apache.pinot.segment.local.segment.creator;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TimestampConfig;
import org.apache.pinot.spi.config.table.TimestampIndexGranularity;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig;
import org.apache.pinot.spi.config.table.ingestion.EnrichmentConfig;
import org.apache.pinot.spi.config.table.ingestion.FilterConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.SchemaConformingTransformerConfig;
import org.apache.pinot.spi.config.table.ingestion.SourceFieldConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.PinotDataType;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;


/// Exercises the inputs a column-major build rejects up front: a table config that needs a record-level transformer, as
/// the build applies only the per-value transformers of the row-major build, and a reader whose number of documents
/// differs from that of its factory.
public class ColumnarSegmentCreationDataSourceTest {
  private static final String TABLE_NAME = "testTable";
  private static final String VALUE_COLUMN = "value";
  private static final String DERIVED_COLUMN = "derived";
  private static final String TIME_COLUMN = "ts";
  private static final String TRANSFORM_FUNCTION = "plus(value, 1)";

  @DataProvider
  public Object[][] recordTransformerConfigs() {
    IngestionConfig sourceFieldConfigs = new IngestionConfig();
    sourceFieldConfigs.setSourceFieldConfigs(List.of(new SourceFieldConfig(VALUE_COLUMN, PinotDataType.LONG, false)));
    ObjectNode enricherProperties = JsonUtils.newObjectNode();
    enricherProperties.set("fieldToFunctionMap", JsonUtils.newObjectNode().put(DERIVED_COLUMN, TRANSFORM_FUNCTION));
    IngestionConfig enrichmentConfigs = new IngestionConfig();
    enrichmentConfigs.setEnrichmentConfigs(List.of(new EnrichmentConfig("generateColumn", enricherProperties, false)));
    IngestionConfig complexTypeConfig = new IngestionConfig();
    complexTypeConfig.setComplexTypeConfig(new ComplexTypeConfig(List.of(VALUE_COLUMN), null, null, null));
    IngestionConfig filterConfig = new IngestionConfig();
    filterConfig.setFilterConfig(new FilterConfig("value > 1"));
    IngestionConfig schemaConforming = new IngestionConfig();
    schemaConforming.setSchemaConformingTransformerConfig(new SchemaConformingTransformerConfig()
        .setEnableIndexableExtras(false)
        .setEnableUnindexableExtras(false));
    IngestionConfig transformConfigs = new IngestionConfig();
    transformConfigs.setTransformConfigs(List.of(new TransformConfig(DERIVED_COLUMN, TRANSFORM_FUNCTION)));
    Schema schemaWithTransformFunction = new Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension(VALUE_COLUMN, DataType.INT)
        .addDimensionField(DERIVED_COLUMN, DataType.INT, spec -> spec.setTransformFunction(TRANSFORM_FUNCTION))
        .build();
    FieldConfig timestampIndexConfig = new FieldConfig.Builder(TIME_COLUMN)
        .withTimestampConfig(new TimestampConfig(List.of(TimestampIndexGranularity.DAY)))
        .build();
    return new Object[][]{
        {"DataTypeTransformer", createTableConfig(sourceFieldConfigs, null), createSchema()},
        {"CustomFunctionEnricher", createTableConfig(enrichmentConfigs, null), createSchema()},
        {"ComplexTypeTransformer", createTableConfig(complexTypeConfig, null), createSchema()},
        {"FilterTransformer", createTableConfig(filterConfig, null), createSchema()},
        {"SchemaConformingTransformer", createTableConfig(schemaConforming, null), createSchema()},
        {"ExpressionTransformer", createTableConfig(transformConfigs, null), createSchema()},
        {"ExpressionTransformer", createTableConfig(null, null), schemaWithTransformFunction},
        {"ExpressionTransformer", createTableConfig(null, List.of(timestampIndexConfig)), createSchema()}
    };
  }

  @Test(dataProvider = "recordTransformerConfigs")
  public void testRejectsRecordTransformers(String transformerName, TableConfig tableConfig, Schema schema) {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    UnsupportedOperationException e = expectThrows(UnsupportedOperationException.class,
        () -> new SegmentIndexCreationDriver(config, mock(ColumnReaderFactory.class)));
    assertEquals(e.getMessage(), "Column-major segment build does not support record-level transformers ["
        + transformerName + "] needed by table: " + tableConfig.getTableName());
  }

  @Test
  public void testRejectsReaderWithDifferentTotalDocs() {
    ColumnReader columnReader = mock(ColumnReader.class);
    when(columnReader.getTotalDocs()).thenReturn(2);
    ColumnReaderFactory columnReaderFactory = mock(ColumnReaderFactory.class);
    when(columnReaderFactory.getTotalDocs()).thenReturn(3);
    when(columnReaderFactory.getColumnReader(VALUE_COLUMN)).thenReturn(columnReader);
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> new ColumnarSegmentCreationDataSource(columnReaderFactory, createTableConfig(null, null),
            createSchema()));
    assertEquals(e.getMessage(), "ColumnReader totalDocs mismatch for column: value. Expected: 3, got: 2");
  }

  private static TableConfig createTableConfig(@Nullable IngestionConfig ingestionConfig,
      @Nullable List<FieldConfig> fieldConfigs) {
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME)
        .setIngestionConfig(ingestionConfig)
        .setFieldConfigList(fieldConfigs)
        .build();
  }

  private static Schema createSchema() {
    return new Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension(VALUE_COLUMN, DataType.INT)
        .addSingleValueDimension(DERIVED_COLUMN, DataType.INT)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
  }
}
