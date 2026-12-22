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
package org.apache.pinot.core.util;

import com.google.common.collect.Lists;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.segment.local.utils.SchemaUtils;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.TimeGranularitySpec;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.testng.Assert.assertThrows;


/// Tests schema validations
public class SchemaUtilsTest {
  private static final String TABLE_NAME = "testTable";
  private static final String TIME_COLUMN = "timeColumn";

  @Test
  public void testCompatibilityWithTableConfig() {
    // empty list
    List<TableConfig> tableConfigs = new ArrayList<>();
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    SchemaUtils.validate(schema, tableConfigs);

    // offline table
    // null timeColumnName
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));

    // schema doesn't have timeColumnName
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as timeColumn is absent");
    } catch (IllegalStateException e) {
      // expected
    }

    // schema doesn't have timeColumnName as time spec
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension(TIME_COLUMN, DataType.STRING)
        .build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as timeColumn is not present as time spec");
    } catch (IllegalStateException e) {
      // expected
    }

    // schema has timeColumnName
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS").build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));

    // schema doesn't have destination columns from transformConfigs
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("colA", "round(colB, 1000)")));
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIngestionConfig(ingestionConfig).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as colA is not present in schema");
    } catch (IllegalStateException e) {
      // expected
    }

    schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("colA", DataType.STRING).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));

    // realtime table
    // schema doesn't have timeColumnName
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as timeColumn is absent");
    } catch (IllegalStateException e) {
      // expected
    }

    // schema doesn't have timeColumnName as time spec
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension(TIME_COLUMN, DataType.STRING)
        .build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as timeColumn is not present as time spec");
    } catch (IllegalStateException e) {
      // expected
    }

    // schema has timeColumnName
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS").build();
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
            .setStreamConfigs(getStreamConfigs())
            .setTimeColumnName(TIME_COLUMN).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));

    // schema doesn't have destination columns from transformConfigs
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS").build();
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setStreamConfigs(getStreamConfigs())
        .setTimeColumnName(TIME_COLUMN)
        .setIngestionConfig(ingestionConfig).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as colA is not present in schema");
    } catch (IllegalStateException e) {
      // expected
    }

    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:HOURS")
        .addSingleValueDimension("colA", DataType.STRING).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));

    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("double", DataType.DOUBLE, "NaN").build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as double has NaN default value");
    } catch (IllegalStateException e) {
      // expected
      Assert.assertTrue(e.getMessage().startsWith("NaN as null default value is not managed yet for"));
    }

    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("float", DataType.FLOAT, "NaN").build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
      Assert.fail("Should fail schema validation, as float has NaN default value");
    } catch (IllegalStateException e) {
      // expected
      Assert.assertTrue(e.getMessage().startsWith("NaN as null default value is not managed yet for"));
    }

    schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("string", DataType.STRING, "NaN")
            .build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    SchemaUtils.validate(schema, Lists.newArrayList(tableConfig));
  }

  @Test
  public void testCompatibilityGrandfathersExistingNonDeterministicTransform() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addMetric("eventTimeMs", DataType.LONG)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("eventTimeMs", "now()")));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setIngestionConfig(ingestionConfig)
        .build();

    // A new table using this transform is still rejected.
    Assert.expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, schema));

    // Schema validation checks an already-associated, unchanged table config, so the legacy transform is
    // grandfathered while the rest of table/schema compatibility validation continues to run.
    SchemaUtils.validate(schema, List.of(tableConfig));
  }

  @Test
  public void testSchemaTransformVolatility()
      throws Exception {
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("eventTimeMs", DataType.LONG).build();
    schema.getFieldSpecFor("eventTimeMs").setTransformFunction("now()");

    // Runtime validation remains permissive so a legacy schema already stored in ZK can still be loaded.
    SchemaUtils.validate(schema);

    IllegalStateException nonDeterministicError = Assert.expectThrows(IllegalStateException.class,
        () -> SchemaUtils.validate(schema, List.of()));
    Assert.assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"),
        nonDeterministicError.getMessage());

    Schema existingSchema = Schema.fromString(schema.toString());
    Schema unchangedTransform = Schema.fromString(schema.toString());
    unchangedTransform.addField(new DimensionFieldSpec("newColumn", DataType.STRING, true));
    SchemaUtils.validate(unchangedTransform, List.of(), false, existingSchema);

    unchangedTransform.getFieldSpecFor("eventTimeMs").setTransformFunction("plus(now(), 1)");
    nonDeterministicError = Assert.expectThrows(IllegalStateException.class,
        () -> SchemaUtils.validate(unchangedTransform, List.of(), false, existingSchema));
    Assert.assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"),
        nonDeterministicError.getMessage());

    unchangedTransform.getFieldSpecFor("eventTimeMs").setTransformFunction("rand(123)");
    SchemaUtils.validate(unchangedTransform, List.of(), false, existingSchema);
  }

  private Map<String, String> getStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "test");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");
    return streamConfigs;
  }

  /// TODO: transform functions have moved to tableConfig#ingestionConfig. However, these tests remain to test
  /// backward compatibility/
  ///  Remove these when we totally stop honoring transform functions in schema
  @Test
  public void testValidateTransformFunctionArguments() {
    Schema pinotSchema;
    // source name used as destination name
    pinotSchema = new Schema();
    DimensionFieldSpec dimensionFieldSpec = new DimensionFieldSpec("dim1", DataType.STRING, true);
    dimensionFieldSpec.setTransformFunction("Groovy({function}, argument1, dim1, argument3)");
    pinotSchema.addField(dimensionFieldSpec);
    try {
      SchemaUtils.validate(pinotSchema);
      Assert.fail("Schema validation should have failed.");
    } catch (IllegalStateException e) {
      // expected
    }

    pinotSchema = new Schema();
    MetricFieldSpec metricFieldSpec = new MetricFieldSpec("m1", DataType.LONG);
    metricFieldSpec.setTransformFunction("Groovy({function}, m1, m1)");
    pinotSchema.addField(metricFieldSpec);
    checkValidationFails(pinotSchema);

    pinotSchema = new Schema();
    DateTimeFieldSpec dateTimeFieldSpec = new DateTimeFieldSpec("dt1", DataType.LONG, "1:HOURS:EPOCH", "1:HOURS");
    dateTimeFieldSpec.setTransformFunction("Groovy({function}, m1, dt1)");
    pinotSchema.addField(dateTimeFieldSpec);
    checkValidationFails(pinotSchema);

    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "time"), null)
            .build();
    pinotSchema.getFieldSpecFor("time").setTransformFunction("Groovy({function}, time)");
    checkValidationFails(pinotSchema);

    // derived transformations
    pinotSchema =
        new Schema.SchemaBuilder().addSingleValueDimension("x", DataType.INT).addSingleValueDimension("z", DataType.INT)
            .build();
    pinotSchema.getFieldSpecFor("x").setTransformFunction("Groovy({y + 10}, y)");
    pinotSchema.getFieldSpecFor("z").setTransformFunction("Groovy({x*w*20}, x, w)");
    checkValidationFails(pinotSchema);
  }

  /// Regression test: when a transformed column is reused as an argument to another transform, the validation error
  /// must list the actual conflicting columns. Historically this message reported a boolean ("true"/"false") because
  /// {@link java.util.Set#retainAll} was passed as the format argument.
  @Test
  public void testChainedTransformErrorMessageListsConflictingColumns() {
    Schema pinotSchema =
        new Schema.SchemaBuilder().addSingleValueDimension("x", DataType.INT).addSingleValueDimension("z", DataType.INT)
            .build();
    pinotSchema.getFieldSpecFor("x").setTransformFunction("Groovy({y + 10}, y)");
    pinotSchema.getFieldSpecFor("z").setTransformFunction("Groovy({x*w*20}, x, w)");

    try {
      SchemaUtils.validate(pinotSchema);
      Assert.fail("Schema validation should have failed for chained transforms.");
    } catch (IllegalStateException e) {
      String message = e.getMessage();
      Assert.assertNotNull(message);
      // The chained column set has a single deterministic element here, so the formatted set form is "[x]".
      Assert.assertEquals(message,
          "Columns: [x] are a result of transformations, and cannot be used as arguments to other transform functions");
    }
  }

  @Test
  public void testValidateTimeFieldSpec() {
    Schema pinotSchema;
    // time field spec using same name for incoming and outgoing
    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "time"),
            new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "time")).build();
    checkValidationFails(pinotSchema);

    // time field spec using SIMPLE_DATE_FORMAT, not allowed when conversion is needed
    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
            new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS,
                TimeGranularitySpec.TimeFormat.SIMPLE_DATE_FORMAT.toString(), "outgoing")).build();
    checkValidationFails(pinotSchema);

    // valid time field spec
    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
            new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "outgoing")).build();
    SchemaUtils.validate(pinotSchema);
  }

  @Test
  public void testValidateDateTimeFieldSpec() {
    Schema pinotSchema;
    // valid date time.
    pinotSchema = new Schema.SchemaBuilder().addDateTime("datetime1", FieldSpec.DataType.STRING,
            "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd", "1:DAYS")
        .addDateTime("datetime2", FieldSpec.DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-ww-dd", "1:DAYS")
        .build();
    SchemaUtils.validate(pinotSchema);

    // date time field spec using SIMPLE_DATE_FORMAT needs to be valid.
    assertThrows(IllegalArgumentException.class,
        () -> new Schema.SchemaBuilder().addDateTime("datetime3", FieldSpec.DataType.STRING,
            "1:DAYS:SIMPLE_DATE_FORMAT:foo_bar", "1:DAYS").build());

    // date time field spec using SIMPLE_DATE_FORMAT needs to be lexicographical order.
    pinotSchema = new Schema.SchemaBuilder().addDateTime("datetime4", FieldSpec.DataType.STRING,
        "1:DAYS:SIMPLE_DATE_FORMAT:M/d/yyyy", "1:DAYS").build();
    checkValidationFails(pinotSchema);
  }

  @Test
  public void testValidateMultiValueFieldSpec() {
    Schema pinotSchema;

    // JSON MV is rejected by SchemaUtils.validate() — the multi-value compatibility check lives there
    // (controller-side ingest validation), not in Schema.validate() (pure schema DTO validation).
    pinotSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", FieldSpec.DataType.STRING)
        .addMultiValueDimension("myJsonCol", FieldSpec.DataType.JSON).build();
    checkValidationFails(pinotSchema);

    pinotSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", FieldSpec.DataType.STRING)
        .addSingleValueDimension("myJsonCol", FieldSpec.DataType.JSON).build();
    SchemaUtils.validate(pinotSchema);

    pinotSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", FieldSpec.DataType.STRING)
        .addSingleValueDimension("myBigDecimalCol", FieldSpec.DataType.BIG_DECIMAL)
        .addMultiValueDimension("myBigDecimalMvCol", FieldSpec.DataType.BIG_DECIMAL).build();
    SchemaUtils.validate(pinotSchema);

    pinotSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", FieldSpec.DataType.STRING)
        .addSingleValueDimension("myUuidCol", FieldSpec.DataType.UUID)
        .addMultiValueDimension("myUuidMvCol", FieldSpec.DataType.UUID).build();
    SchemaUtils.validate(pinotSchema);
  }

  @Test
  public void testValidateCaseInsensitive() {
    Schema pinotSchema = new Schema.SchemaBuilder()
        .addTime(
            new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
            new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "outgoing"))
        .addSingleValueDimension("dim1", DataType.INT)
        .addSingleValueDimension("Dim1", DataType.INT)
        .build();

    checkValidationFails(pinotSchema, true);
  }

  /// Case-only column collisions (e.g. memberId / MemberID) are rejected when case-insensitive mode is on.
  /// Cluster default is enable.case.insensitive=true, so new schemas on default clusters are already protected.
  /// When case-insensitive mode is off, collisions are allowed (always-on rejection needs validation levels #6645).
  @Test
  public void testValidateCaseOnlyColumnCollision() {
    Schema collidingSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("memberId", DataType.STRING)
        .addSingleValueDimension("MemberID", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();

    // Default cluster path: enable.case.insensitive=true rejects case-only collisions
    checkValidationFails(collidingSchema, true);

    // Case-sensitive mode still allows collisions (compat; do not force always-on without #6645)
    SchemaUtils.validate(collidingSchema, false);

    // Distinct after lowercasing is fine even when case-insensitive
    Schema distinctSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("memberId", DataType.STRING)
        .addSingleValueDimension("memberName", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    SchemaUtils.validate(distinctSchema, true);
    SchemaUtils.validate(distinctSchema, false);
  }

  @Test
  public void testValidatePrimaryKeyColumns() {
    Schema pinotSchema;
    // non-existing column used as primary key
    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
                new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "outgoing"))
            .addSingleValueDimension("col", DataType.INT).setPrimaryKeyColumns(Lists.newArrayList("test")).build();
    checkValidationFails(pinotSchema);

    // valid primary key
    pinotSchema =
        new Schema.SchemaBuilder().addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
                new TimeGranularitySpec(DataType.INT, TimeUnit.DAYS, "outgoing"))
            .addSingleValueDimension("col", DataType.INT).setPrimaryKeyColumns(Lists.newArrayList("col")).build();
    SchemaUtils.validate(pinotSchema);
  }

  @Test
  public void testGroovyFunctionSyntax() {
    Schema pinotSchema;
    // incorrect groovy function syntax
    pinotSchema = new Schema();

    DimensionFieldSpec dimensionFieldSpec = new DimensionFieldSpec("dim1", DataType.STRING, true);
    dimensionFieldSpec.setTransformFunction("Groovy(function, argument3)");
    pinotSchema.addField(dimensionFieldSpec);
    checkValidationFails(pinotSchema);

    // valid schema, empty arguments
    pinotSchema = new Schema();

    dimensionFieldSpec = new DimensionFieldSpec("dim1", DataType.STRING, true);
    dimensionFieldSpec.setTransformFunction("Groovy({function})");
    pinotSchema.addField(dimensionFieldSpec);
    SchemaUtils.validate(pinotSchema);

    // valid schema
    pinotSchema =
        new Schema.SchemaBuilder().addSingleValueDimension("dim1", DataType.STRING).addMetric("m1", DataType.LONG)
            .addTime(new TimeGranularitySpec(DataType.LONG, TimeUnit.MILLISECONDS, "time"), null).build();
    pinotSchema.getFieldSpecFor("dim1").setTransformFunction("Groovy({function}, argument1, argument2, argument3)");
    pinotSchema.getFieldSpecFor("m1").setTransformFunction("Groovy({function}, m2, m3)");
    pinotSchema.getFieldSpecFor("time").setTransformFunction("Groovy({function}, millis)");
    SchemaUtils.validate(pinotSchema);
  }

  @Test
  public void testDateTimeFieldSpec()
      throws IOException {
    Schema schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"x:HOURS:EPOCH\","
            + "\"granularity\":\"1:HOURS\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"1:DUMMY:EPOCH\","
            + "\"granularity\":\"1:HOURS\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"1:HOURS:DUMMY\","
            + "\"granularity\":\"1:HOURS\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"1:HOURS:EPOCH\","
            + "\"granularity\":\"x:HOURS\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"1:HOURS:EPOCH\","
            + "\"granularity\":\"1:DUMMY\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT\",\"granularity\":\"1:DAYS\"}]}");
    SchemaUtils.validate(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\","
            + " \"sampleValue\" : \"19700101\"}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\","
            + " \"sampleValue\" : \"19720101\"}]}");
    SchemaUtils.validate(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"LONG\","
            + "\"format\":\"1:SECONDS:EPOCH\",\"granularity\":\"1:SECONDS\", \"sampleValue\" : 1663170923}]}");
    SchemaUtils.validate(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"LONG\","
            + "\"format\":\"1:MILLISECONDS:EPOCH\",\"granularity\":\"1:MILLISECONDS\","
            + " \"sampleValue\" : 1663170923}]}");
    checkValidationFails(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\",\"format\":\"1:HOURS:EPOCH\","
            + "\"granularity\":\"1:HOURS\"}]}");
    SchemaUtils.validate(schema);

    schema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    SchemaUtils.validate(schema);
  }

  /// Testcases for testing column name validation logic.
  /// Currently column name validation only checks no blank space in column names. Should we add more validation on
  /// column
  /// names later on, we can corresponding tests here.
  @Test
  public void testColumnNameValidation()
      throws IOException {
    Schema pinotSchema;
    // A schema all column names does not contains blank space should pass the validation.
    pinotSchema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    SchemaUtils.validate(pinotSchema);
    // Validation will fail if dimensionFieldSpecs column name contain blank space.
    pinotSchema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim 1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    checkValidationFails(pinotSchema);
    // Validation will fail if dateTimeFieldSpecs column name contain blank space.
    pinotSchema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt 1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    checkValidationFails(pinotSchema);
    // Test case for column name has leading blank space.
    pinotSchema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\" dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1\",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    checkValidationFails(pinotSchema);
    // Test case for column name has trailing blank space.
    pinotSchema = Schema.fromString(
        "{\"schemaName\":\"testSchema\"," + "\"dimensionFieldSpecs\":[ {\"name\":\"dim1\",\"dataType\":\"STRING\"}],"
            + "\"dateTimeFieldSpecs\":[{\"name\":\"dt1  \",\"dataType\":\"INT\","
            + "\"format\":\"1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd\",\"granularity\":\"1:DAYS\"}]}");
    checkValidationFails(pinotSchema);
  }

  @Test
  public void testComplexFieldSpec()
      throws Exception {
    Schema pinotSchema;
    // valid schema
    pinotSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("name", DataType.STRING)
        .addComplex("intMap", DataType.MAP, Map.of(
            "key", new DimensionFieldSpec("key", DataType.STRING, true),
            "value", new DimensionFieldSpec("value", DataType.INT, true)
        ))
        .addComplex("stringMap", DataType.MAP, Map.of(
            "key", new DimensionFieldSpec("key", DataType.STRING, true),
            "value", new DimensionFieldSpec("value", DataType.STRING, true)
        ))
        .build();
    SchemaUtils.validate(pinotSchema);
    String schemaStr = pinotSchema.toString();
    Schema deserSchema = Schema.fromString(schemaStr);
    Assert.assertEquals(pinotSchema.getSchemaName(), deserSchema.getSchemaName());
    Assert.assertEquals(pinotSchema.getDimensionNames(), deserSchema.getDimensionNames());
    Assert.assertEquals(pinotSchema.getMetricNames(), deserSchema.getMetricNames());
    Assert.assertEquals(pinotSchema.getTimeFieldSpec(), deserSchema.getTimeFieldSpec());
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().size(), deserSchema.getComplexFieldSpecs().size());
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(0).getChildFieldSpecs().size(),
        deserSchema.getComplexFieldSpecs().get(0).getChildFieldSpecs().size());
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(0).getChildFieldSpec(ComplexFieldSpec.KEY_FIELD),
        deserSchema.getComplexFieldSpecs().get(0).getChildFieldSpec(ComplexFieldSpec.KEY_FIELD));
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(0).getChildFieldSpec(ComplexFieldSpec.VALUE_FIELD),
        deserSchema.getComplexFieldSpecs().get(0).getChildFieldSpec(ComplexFieldSpec.VALUE_FIELD));

    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(1).getChildFieldSpecs().size(),
        deserSchema.getComplexFieldSpecs().get(1).getChildFieldSpecs().size());
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(1).getChildFieldSpec(ComplexFieldSpec.KEY_FIELD),
        deserSchema.getComplexFieldSpecs().get(1).getChildFieldSpec(ComplexFieldSpec.KEY_FIELD));
    Assert.assertEquals(pinotSchema.getComplexFieldSpecs().get(1).getChildFieldSpec(ComplexFieldSpec.VALUE_FIELD),
        deserSchema.getComplexFieldSpecs().get(1).getChildFieldSpec(ComplexFieldSpec.VALUE_FIELD));
  }

  private void checkValidationFails(Schema pinotSchema, boolean isIgnoreCase) {
    try {
      SchemaUtils.validate(pinotSchema, isIgnoreCase);
      Assert.fail("Schema validation should have failed.");
    } catch (IllegalArgumentException | IllegalStateException e) {
      // expected
    }
  }

  private void checkValidationFails(Schema pinotSchema) {
    checkValidationFails(pinotSchema, false);
  }

  @Test
  public void testUnrecognizedColumnNameModeRejectedOnSubmit()
      throws IOException {
    Schema schema = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIAS_ONLY\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\"}]}");
    // Submitted schemas are rejected, so a typo does not silently act as the default mode
    IllegalStateException e = Assert.expectThrows(IllegalStateException.class,
        () -> SchemaUtils.validate(schema, List.of(), false, null));
    Assert.assertTrue(e.getMessage().contains("Unrecognized columnNameMode: 'ALIAS_ONLY'"), e.getMessage());
    // Loading a stored schema, possibly written by a newer version, still works
    SchemaUtils.validate(schema);
    // After a rollback, the stored schema can still be updated, for example with a new column, as long as its mode is
    // kept; a different unknown mode is still rejected
    Schema updated = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIAS_ONLY\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\"},{\"name\":\"b\",\"dataType\":\"INT\"}]}");
    SchemaUtils.validate(updated, List.of(), false, schema);
    Schema otherMode = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"OTHER_MODE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\"}]}");
    e = Assert.expectThrows(IllegalStateException.class, () -> SchemaUtils.validate(otherMode, List.of(), false,
        schema));
    Assert.assertTrue(e.getMessage().contains("Unrecognized columnNameMode: 'OTHER_MODE'"), e.getMessage());

    SchemaUtils.validate(Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"aliases_override\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"x\"]}]}"), List.of(), false,
        null);
  }

  /// A name a column cannot have, such as one with a space, can be a query name through an alias
  @Test
  public void testAliasCanHoldANameAColumnCannotHave()
      throws IOException {
    for (String mode : List.of("NAME_AND_ALIASES", "ALIASES_OVERRIDE")) {
      Schema schema = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"" + mode + "\","
          + "\"dimensionFieldSpecs\":[{\"name\":\"order_id\",\"dataType\":\"INT\",\"aliases\":[\"Order Id\"]}]}");
      for (boolean isIgnoreCase : new boolean[]{false, true}) {
        SchemaUtils.validate(schema, List.of(), isIgnoreCase, null);
      }
    }
    checkValidationFails(Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"Order Id\",\"dataType\":\"INT\",\"aliases\":[\"order_id\"]}]}"));
  }

  /// Query names follow the cluster's case setting, as column names do: names that differ only in case are rejected
  /// on a case-insensitive cluster and allowed on a case-sensitive one
  @Test
  public void testQueryNamesFollowTheCaseSetting()
      throws IOException {
    Schema aliases = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"Amount\"]},"
        + "{\"name\":\"b\",\"dataType\":\"INT\",\"aliases\":[\"amount\"]}]}");
    IllegalStateException e = Assert.expectThrows(IllegalStateException.class,
        () -> SchemaUtils.validate(aliases, List.of(), true, null));
    Assert.assertTrue(e.getMessage().contains("collides"), e.getMessage());
    SchemaUtils.validate(aliases, List.of(), false, null);

    // Names spelled the same collide either way
    Schema sameSpelling = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"amount\"]},"
        + "{\"name\":\"b\",\"dataType\":\"INT\",\"aliases\":[\"amount\"]}]}");
    for (boolean isIgnoreCase : new boolean[]{false, true}) {
      Assert.expectThrows(IllegalStateException.class,
          () -> SchemaUtils.validate(sameSpelling, List.of(), isIgnoreCase, null));
    }

    // Same rule as for column names in the default mode
    Schema columns = Schema.fromString("{\"schemaName\":\"t\",\"dimensionFieldSpecs\":["
        + "{\"name\":\"amount\",\"dataType\":\"INT\"},{\"name\":\"Amount\",\"dataType\":\"INT\"}]}");
    Assert.expectThrows(IllegalStateException.class, () -> SchemaUtils.validate(columns, List.of(), true, null));
    SchemaUtils.validate(columns, List.of(), false, null);
  }

  /// Servers validate the schema whenever they start consuming a segment, through [SchemaUtils#validate(Schema)].
  /// That path does not check query names, so a stored schema never stops ingestion over names only queries use.
  @Test
  public void testServerSideValidationDoesNotCheckQueryNames()
      throws IOException {
    Schema schema = Schema.fromString("{\"schemaName\":\"t\",\"columnNameMode\":\"ALIASES_OVERRIDE\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"a\",\"dataType\":\"INT\",\"aliases\":[\"x\"]},"
        + "{\"name\":\"b\",\"dataType\":\"INT\",\"aliases\":[\"x\"]}]}");
    SchemaUtils.validate(schema);
    Assert.expectThrows(IllegalStateException.class, () -> SchemaUtils.validate(schema, List.of(), false, null));
  }
}
