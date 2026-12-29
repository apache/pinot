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
package org.apache.pinot.segment.local.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.segment.local.segment.creator.TransformPipeline;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableConfigRedactionUtils;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.AggregationConfig;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig;
import org.apache.pinot.spi.config.table.ingestion.FilterConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeGranularitySpec;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.ingestion.batch.BatchConfig;
import org.apache.pinot.spi.ingestion.batch.BatchConfigProperties;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests fields extraction from Schema dna TableConfig for ingestion
public class IngestionUtilsTest {

  @Test
  public void testOutputFileSystemRejectsRedactedCredentialsOnlyWhenUsed() {
    String secretProperty = BatchConfigProperties.OUTPUT_FS_PROP_PREFIX + ".secretKey";
    Map<String, String> properties = TableConfigRedactionUtils.redactProperties(Map.of(secretProperty, "synthetic"));
    BatchConfig batchConfig = new BatchConfig("testTable_OFFLINE", properties);
    assertNotNull(IngestionUtils.getOutputPinotFS(batchConfig, URI.create("file:///segments")));
    IllegalArgumentException error = expectThrows(IllegalArgumentException.class,
        () -> IngestionUtils.getOutputPinotFS(batchConfig, URI.create("test-storage://staging/segments")));
    assertTrue(error.getMessage().contains("Output filesystem configuration contains a redacted credential"));
  }

  /// Transform functions have moved to table config. This test remains for backward compatible handling testing
  @Test
  public void testExtractFieldsSchema() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    Schema schema;

    // from groovy function
    schema = new Schema();
    DimensionFieldSpec dimensionFieldSpec = new DimensionFieldSpec("d1", FieldSpec.DataType.STRING, true);
    dimensionFieldSpec.setTransformFunction("Groovy({function}, argument1, argument2)");
    schema.addField(dimensionFieldSpec);
    List<String> extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 3);
    Assert.assertTrue(extract.containsAll(Arrays.asList("d1", "argument1", "argument2")));

    // groovy function, no arguments
    schema = new Schema();
    dimensionFieldSpec = new DimensionFieldSpec("d1", FieldSpec.DataType.STRING, true);
    dimensionFieldSpec.setTransformFunction("Groovy({function})");
    schema.addField(dimensionFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 1);
    Assert.assertTrue(extract.contains("d1"));

    // Map implementation for Avro - map__KEYS indicates map is source column
    schema = new Schema();
    dimensionFieldSpec = new DimensionFieldSpec("map__KEYS", FieldSpec.DataType.INT, false);
    schema.addField(dimensionFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Arrays.asList("map", "map__KEYS")));

    // Map implementation for Avro - map__VALUES indicates map is source column
    schema = new Schema();
    dimensionFieldSpec = new DimensionFieldSpec("map__VALUES", FieldSpec.DataType.LONG, false);
    schema.addField(dimensionFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Arrays.asList("map", "map__VALUES")));

    // Time field spec
    // only incoming
    schema = new Schema.SchemaBuilder().addTime(
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "time"), null).build();
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 1);
    Assert.assertTrue(extract.contains("time"));

    // incoming and outgoing different column name
    schema = new Schema.SchemaBuilder().addTime(
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "in"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "out")).build();
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Arrays.asList("in", "out")));

    // inbuilt functions
    schema = new Schema();
    dimensionFieldSpec = new DimensionFieldSpec("hoursSinceEpoch", FieldSpec.DataType.LONG, true);
    dimensionFieldSpec.setTransformFunction("toEpochHours(\"timestamp\")");
    schema.addField(dimensionFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Arrays.asList("timestamp", "hoursSinceEpoch")));

    // inbuilt functions with literal
    schema = new Schema();
    dimensionFieldSpec = new DimensionFieldSpec("tenMinutesSinceEpoch", FieldSpec.DataType.LONG, true);
    dimensionFieldSpec.setTransformFunction("toEpochMinutesBucket(\"timestamp\", 10)");
    schema.addField(dimensionFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Lists.newArrayList("tenMinutesSinceEpoch", "timestamp")));

    // inbuilt functions on DateTimeFieldSpec
    schema = new Schema();
    DateTimeFieldSpec dateTimeFieldSpec =
        new DateTimeFieldSpec("date", FieldSpec.DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd", "1:DAYS");
    dateTimeFieldSpec.setTransformFunction("toDateTime(\"timestamp\", 'yyyy-MM-dd')");
    schema.addField(dateTimeFieldSpec);
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Lists.newArrayList("date", "timestamp")));
  }

  @Test
  public void testExtractFieldsIngestionConfig() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    Schema schema = new Schema();

    // filter config
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setFilterConfig(new FilterConfig("Groovy({x > 100}, x)"));
    tableConfig.setIngestionConfig(ingestionConfig);
    Set<String> fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 1);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("x")));

    schema.addField(new DimensionFieldSpec("y", FieldSpec.DataType.STRING, true));
    fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 2);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("x", "y")));

    // transform configs
    schema = new Schema.SchemaBuilder().addSingleValueDimension("d1", FieldSpec.DataType.STRING).build();
    ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(
        List.of(new TransformConfig("d1", "Groovy({function}, argument1, argument2)")));
    tableConfig.setIngestionConfig(ingestionConfig);
    List<String> extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 3);
    Assert.assertTrue(extract.containsAll(Arrays.asList("d1", "argument1", "argument2")));

    // groovy function, no arguments
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("d1", "Groovy({function})")));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 1);
    Assert.assertTrue(extract.contains("d1"));

    // inbuilt functions
    schema = new Schema.SchemaBuilder().addSingleValueDimension("hoursSinceEpoch", FieldSpec.DataType.LONG).build();
    ingestionConfig.setTransformConfigs(
        List.of(new TransformConfig("hoursSinceEpoch", "toEpochHours(timestampColumn)")));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Arrays.asList("timestampColumn", "hoursSinceEpoch")));

    // inbuilt functions with literal
    schema =
        new Schema.SchemaBuilder().addSingleValueDimension("tenMinutesSinceEpoch", FieldSpec.DataType.LONG).build();
    ingestionConfig.setTransformConfigs(List.of(
        new TransformConfig("tenMinutesSinceEpoch", "toEpochMinutesBucket(timestampColumn, 10)")));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Lists.newArrayList("tenMinutesSinceEpoch", "timestampColumn")));

    // inbuilt functions on DateTimeFieldSpec
    schema = new Schema.SchemaBuilder().addDateTime("dateColumn", FieldSpec.DataType.STRING,
        "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd", "1:DAYS").build();
    ingestionConfig.setTransformConfigs(
        List.of(new TransformConfig("dateColumn", "toDateTime(timestampColumn, 'yyyy-MM-dd')")));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 2);
    Assert.assertTrue(extract.containsAll(Lists.newArrayList("dateColumn", "timestampColumn")));

    // filter + transform configs + schema fields  + schema transform
    schema = new Schema.SchemaBuilder().addSingleValueDimension("d1", FieldSpec.DataType.STRING)
        .addSingleValueDimension("d2", FieldSpec.DataType.STRING).addMetric("m1", FieldSpec.DataType.INT)
        .addDateTime("dateColumn", FieldSpec.DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd", "1:DAYS").build();
    schema.getFieldSpecFor("d2").setTransformFunction("reverse(xy)");
    ingestionConfig.setFilterConfig(new FilterConfig("Groovy({d1 == \"10\"}, d1)"));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 6);
    Assert.assertTrue(extract.containsAll(Lists.newArrayList("d1", "d2", "m1", "dateColumn", "xy", "timestampColumn")));

    // filter + transform configs + schema fields  + schema transform + complex type configs
    schema = new Schema.SchemaBuilder().addSingleValueDimension("d1", FieldSpec.DataType.STRING)
        .addSingleValueDimension("d2", FieldSpec.DataType.STRING).addMetric("m1", FieldSpec.DataType.INT)
        .addDateTime("dateColumn", FieldSpec.DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd", "1:DAYS").build();
    schema.getFieldSpecFor("d2").setTransformFunction("reverse(xy)");
    ingestionConfig.setComplexTypeConfig(new ComplexTypeConfig(Arrays.asList("before.test", "after.test"), ".",
        ComplexTypeConfig.CollectionNotUnnestedToJson.NON_PRIMITIVE, Map.of("before", "after")));
    extract = new ArrayList<>(IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema));
    Assert.assertEquals(extract.size(), 10);
    List<String> expectedColumns = Arrays.asList("d1", "d2", "m1", "dateColumn", "xy", "timestampColumn", "before",
        "before.test", "after", "after.test");
    Assert.assertTrue(extract.containsAll(expectedColumns));
  }

  @Test
  public void testExtractFieldsAggregationConfig() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").setIngestionConfig(ingestionConfig).build();
    Schema schema = new Schema();

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("d1", "SUM(s1)")));
    Set<String> fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 1);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("s1")));

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("d1", "MIN(s1)")));
    fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 1);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("s1")));

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("d1", "MAX(s1)")));
    fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 1);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("s1")));

    // The arguments are read from the transformed records, so they map back to the source fields they can come from
    ingestionConfig.setComplexTypeConfig(
        new ComplexTypeConfig(null, "_", ComplexTypeConfig.CollectionNotUnnestedToJson.NON_PRIMITIVE, null));
    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("d1", "SUM(payment_amount)")));
    fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields, Set.of("payment", "payment_amount"));
  }

  @Test
  public void testComplexTypeConfig() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ComplexTypeConfig complexTypeConfig =
        new ComplexTypeConfig(null, "__", ComplexTypeConfig.CollectionNotUnnestedToJson.NON_PRIMITIVE, null);
    ingestionConfig.setComplexTypeConfig(complexTypeConfig);
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").setIngestionConfig(ingestionConfig).build();
    Schema schema = new Schema();
    schema.addField(new DimensionFieldSpec("a_b__c_d", FieldSpec.DataType.STRING, true));
    schema.addField(new DimensionFieldSpec("f_d", FieldSpec.DataType.STRING, false));
    schema.addField(new DimensionFieldSpec("ab__cd", FieldSpec.DataType.STRING, true));
    Set<String> fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields.size(), 5);
    Assert.assertTrue(fields.containsAll(Sets.newHashSet("a_b", "a_b__c_d", "f_d", "ab", "ab__cd")));
  }

  @Test
  public void testComplexTypeConfigWithDelimiterInSourceFieldNames() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setComplexTypeConfig(new ComplexTypeConfig(List.of("items"), "_",
        ComplexTypeConfig.CollectionNotUnnestedToJson.NON_PRIMITIVE, null));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("testTable")
        .setIngestionConfig(ingestionConfig)
        .build();
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension("order_id", FieldSpec.DataType.INT)
        .addSingleValueDimension("items_name", FieldSpec.DataType.STRING)
        .addSingleValueDimension("ship_to_city", FieldSpec.DataType.STRING)
        .build();
    Set<String> fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields, Set.of("order", "order_id", "items", "items_name", "ship", "ship_to", "ship_to_city"));

    // The source has the flat field `order_id`, the collection `items` and the record `ship_to`.
    Map<String, Object> source = Map.of(
        "order_id", 123,
        "items", List.of(
            Map.of("name", "a"),
            Map.of("name", "b")
        ),
        "ship_to", Map.of("city", "c")
    );
    List<GenericRow> transformedRows = transform(tableConfig, schema, fields, source);
    Assert.assertEquals(transformedRows.size(), 2);
    for (int i = 0; i < 2; i++) {
      GenericRow transformedRow = transformedRows.get(i);
      Assert.assertEquals(transformedRow.getValue("order_id"), 123);
      Assert.assertEquals(transformedRow.getValue("items_name"), i == 0 ? "a" : "b");
      Assert.assertEquals(transformedRow.getValue("ship_to_city"), "c");
    }
  }

  @Test
  public void testComplexTypeConfigWithPrefixesToRename() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setComplexTypeConfig(new ComplexTypeConfig(null, null,
        ComplexTypeConfig.CollectionNotUnnestedToJson.NON_PRIMITIVE, Map.of("input", "order")));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName("testTable")
        .setIngestionConfig(ingestionConfig)
        .build();
    Schema schema = new Schema.SchemaBuilder()
        .addSingleValueDimension("orderId", FieldSpec.DataType.INT)
        .addSingleValueDimension("order.city", FieldSpec.DataType.STRING)
        .build();
    Set<String> fields = IngestionUtils.getFieldsForRecordExtractor(tableConfig, schema);
    Assert.assertEquals(fields, Set.of("orderId", "inputId", "order", "order.city", "input", "input.city"));

    // The source has the flat field `inputId` and the record `input`, which are renamed to `orderId` and `order`.
    Map<String, Object> source = Map.of(
        "inputId", 123,
        "input", Map.of("city", "c")
    );
    List<GenericRow> transformedRows = transform(tableConfig, schema, fields, source);
    Assert.assertEquals(transformedRows.size(), 1);
    GenericRow transformedRow = transformedRows.get(0);
    Assert.assertEquals(transformedRow.getValue("orderId"), 123);
    Assert.assertEquals(transformedRow.getValue("order.city"), "c");

    // A source that only has the names after the rename keeps its values.
    source = Map.of(
        "orderId", 123,
        "order", Map.of("city", "c")
    );
    transformedRows = transform(tableConfig, schema, fields, source);
    Assert.assertEquals(transformedRows.size(), 1);
    transformedRow = transformedRows.get(0);
    Assert.assertEquals(transformedRow.getValue("orderId"), 123);
    Assert.assertEquals(transformedRow.getValue("order.city"), "c");

    // A source with a value under both names is a conflict.
    Map<String, Object> conflictingSource = Map.of(
        "inputId", 123,
        "orderId", 456
    );
    Assert.expectThrows(RuntimeException.class, () -> transform(tableConfig, schema, fields, conflictingSource));
  }

  /// Extracts the fields from the source as the JSON record extractor does, with null for a field the source does not
  /// have, and runs the row through the default transform pipeline.
  private static List<GenericRow> transform(TableConfig tableConfig, Schema schema, Set<String> fields,
      Map<String, Object> source) {
    GenericRow row = new GenericRow();
    for (String field : fields) {
      row.putValue(field, source.get(field));
    }
    return new TransformPipeline(tableConfig, schema).processRow(row).getTransformedRows();
  }
}
