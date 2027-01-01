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
package org.apache.pinot.spi.data;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.TimeGranularitySpec.TimeFormat;
import org.apache.pinot.spi.utils.BytesUtils;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.UuidUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.annotations.Test;
import org.testng.collections.Lists;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


@SuppressWarnings("deprecation")
public class SchemaTest {
  public static final Logger LOGGER = LoggerFactory.getLogger(SchemaTest.class);
  private static final String UUID_VALUE = "550e8400-e29b-41d4-a716-446655440000";

  @Test
  public void testValidation() {
    Schema schemaToValidate;

    schemaToValidate = new Schema();
    schemaToValidate.addField(new DimensionFieldSpec("d", FieldSpec.DataType.LONG, true));
    schemaToValidate.addField(new MetricFieldSpec("m", FieldSpec.DataType.LONG));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new DimensionFieldSpec("d", FieldSpec.DataType.STRING, true));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new DimensionFieldSpec("uuid", FieldSpec.DataType.UUID, true));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new MetricFieldSpec("m", FieldSpec.DataType.STRING, "null"));
    try {
      schemaToValidate.validate();
      Assert.fail("Should have failed validation for invalid schema.");
    } catch (IllegalStateException e) {
      // expected
    }

    schemaToValidate = new Schema();
    schemaToValidate.addField(new DimensionFieldSpec("d", FieldSpec.DataType.BOOLEAN, true));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new MetricFieldSpec("m", FieldSpec.DataType.BOOLEAN, false));
    try {
      schemaToValidate.validate();
      Assert.fail("Should have failed validation for invalid schema.");
    } catch (IllegalStateException e) {
      // expected
    }

    schemaToValidate = new Schema();
    schemaToValidate.addField(new DimensionFieldSpec("d", FieldSpec.DataType.TIMESTAMP, true));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new MetricFieldSpec("m", FieldSpec.DataType.TIMESTAMP, new Timestamp(0)));
    try {
      schemaToValidate.validate();
      Assert.fail("Should have failed validation for invalid schema.");
    } catch (IllegalStateException e) {
      // expected
    }

    schemaToValidate = new Schema();
    schemaToValidate.addField(new MetricFieldSpec("d", FieldSpec.DataType.BIG_DECIMAL));
    schemaToValidate.validate();

    schemaToValidate = new Schema();
    schemaToValidate.addField(new MetricFieldSpec("m", FieldSpec.DataType.BIG_DECIMAL, BigDecimal.ZERO));
    schemaToValidate.validate();
  }

  @Test
  public void testUUIDValidationAllowsMV() {
    Schema schema = new Schema();
    schema.addField(new DimensionFieldSpec("uuidMv", FieldSpec.DataType.UUID, false));

    schema.validate();
  }

  @Test
  public void testSchemaBuilder() {
    String defaultString = "default";
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 10)
        .addMetric("svBigDecimalMetricWithDefault", FieldSpec.DataType.BIG_DECIMAL, BigDecimal.TEN)
        .addSingleValueDimension("svDimensionWithMaxLength", FieldSpec.DataType.STRING, 20000, null)
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, defaultString)
        .addMultiValueDimension("mvDimensionWithMaxLength", FieldSpec.DataType.STRING, 20000, null)
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS")
        .setPrimaryKeyColumns(Lists.newArrayList("svDimension")).build();

    DimensionFieldSpec dimensionFieldSpec = schema.getDimensionSpec("svDimension");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "svDimension");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.INT);
    Assert.assertTrue(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), Integer.MIN_VALUE);

    dimensionFieldSpec = schema.getDimensionSpec("svDimensionWithDefault");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "svDimensionWithDefault");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.INT);
    Assert.assertTrue(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), 10);

    MetricFieldSpec metricFieldSpec = schema.getMetricSpec("svBigDecimalMetricWithDefault");
    Assert.assertNotNull(metricFieldSpec);
    Assert.assertEquals(metricFieldSpec.getFieldType(), FieldSpec.FieldType.METRIC);
    Assert.assertEquals(metricFieldSpec.getName(), "svBigDecimalMetricWithDefault");
    Assert.assertEquals(metricFieldSpec.getDataType(), FieldSpec.DataType.BIG_DECIMAL);
    Assert.assertTrue(metricFieldSpec.isSingleValueField());
    Assert.assertEquals(metricFieldSpec.getDefaultNullValue(), BigDecimal.TEN);

    dimensionFieldSpec = schema.getDimensionSpec("svDimensionWithMaxLength");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "svDimensionWithMaxLength");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.STRING);
    Assert.assertTrue(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getEffectiveMaxLength(), 20000);
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), "null");

    dimensionFieldSpec = schema.getDimensionSpec("mvDimension");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "mvDimension");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.STRING);
    Assert.assertFalse(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), "null");

    dimensionFieldSpec = schema.getDimensionSpec("mvDimensionWithDefault");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "mvDimensionWithDefault");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.STRING);
    Assert.assertFalse(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), defaultString);

    dimensionFieldSpec = schema.getDimensionSpec("mvDimensionWithMaxLength");
    Assert.assertNotNull(dimensionFieldSpec);
    Assert.assertEquals(dimensionFieldSpec.getFieldType(), FieldSpec.FieldType.DIMENSION);
    Assert.assertEquals(dimensionFieldSpec.getName(), "mvDimensionWithMaxLength");
    Assert.assertEquals(dimensionFieldSpec.getDataType(), FieldSpec.DataType.STRING);
    Assert.assertFalse(dimensionFieldSpec.isSingleValueField());
    Assert.assertEquals(dimensionFieldSpec.getEffectiveMaxLength(), 20000);
    Assert.assertEquals(dimensionFieldSpec.getDefaultNullValue(), "null");

    metricFieldSpec = schema.getMetricSpec("metric");
    Assert.assertNotNull(metricFieldSpec);
    Assert.assertEquals(metricFieldSpec.getFieldType(), FieldSpec.FieldType.METRIC);
    Assert.assertEquals(metricFieldSpec.getName(), "metric");
    Assert.assertEquals(metricFieldSpec.getDataType(), FieldSpec.DataType.INT);
    Assert.assertTrue(metricFieldSpec.isSingleValueField());
    Assert.assertEquals(metricFieldSpec.getDefaultNullValue(), 0);

    metricFieldSpec = schema.getMetricSpec("metricWithDefault");
    Assert.assertNotNull(metricFieldSpec);
    Assert.assertEquals(metricFieldSpec.getFieldType(), FieldSpec.FieldType.METRIC);
    Assert.assertEquals(metricFieldSpec.getName(), "metricWithDefault");
    Assert.assertEquals(metricFieldSpec.getDataType(), FieldSpec.DataType.INT);
    Assert.assertTrue(metricFieldSpec.isSingleValueField());
    Assert.assertEquals(metricFieldSpec.getDefaultNullValue(), 5);

    TimeFieldSpec timeFieldSpec = schema.getTimeFieldSpec();
    Assert.assertNotNull(timeFieldSpec);
    Assert.assertEquals(timeFieldSpec.getFieldType(), FieldSpec.FieldType.TIME);
    Assert.assertEquals(timeFieldSpec.getName(), "time");
    Assert.assertEquals(timeFieldSpec.getDataType(), FieldSpec.DataType.LONG);
    Assert.assertTrue(timeFieldSpec.isSingleValueField());
    Assert.assertEquals(timeFieldSpec.getDefaultNullValue(), Long.MIN_VALUE);

    DateTimeFieldSpec dateTimeFieldSpec = schema.getDateTimeSpec("dateTime");
    Assert.assertNotNull(dateTimeFieldSpec);
    Assert.assertEquals(dateTimeFieldSpec.getFieldType(), FieldSpec.FieldType.DATE_TIME);
    Assert.assertEquals(dateTimeFieldSpec.getName(), "dateTime");
    Assert.assertEquals(dateTimeFieldSpec.getDataType(), FieldSpec.DataType.LONG);
    Assert.assertTrue(dateTimeFieldSpec.isSingleValueField());
    Assert.assertEquals(dateTimeFieldSpec.getDefaultNullValue(), Long.MIN_VALUE);
    Assert.assertEquals(dateTimeFieldSpec.getFormat(), "1:HOURS:EPOCH");
    Assert.assertEquals(dateTimeFieldSpec.getGranularity(), "1:HOURS");

    Assert.assertEquals(schema.getPrimaryKeyColumns(), Lists.newArrayList("svDimension"));
  }

  @Test
  public void testFetchFieldSpecForTime() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addMetric("metric", FieldSpec.DataType.INT)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime0", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS")
        .addDateTime("dateTime1", FieldSpec.DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addDateTime("dateTime2", FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS").build();

    // Test method which fetches the DateTimeFieldSpec given the timeColumnName
    // Test is on TIME
    DateTimeFieldSpec dateTimeFieldSpec = schema.getSpecForTimeColumn("time");
    Assert.assertNotNull(dateTimeFieldSpec);
    Assert.assertEquals(dateTimeFieldSpec.getFieldType(), FieldSpec.FieldType.DATE_TIME);
    Assert.assertEquals(dateTimeFieldSpec.getName(), "time");
    Assert.assertEquals(dateTimeFieldSpec.getDataType(), FieldSpec.DataType.LONG);
    Assert.assertTrue(dateTimeFieldSpec.isSingleValueField());
    Assert.assertEquals(dateTimeFieldSpec.getDefaultNullValue(), Long.MIN_VALUE);
    Assert.assertEquals(dateTimeFieldSpec.getFormat(), "1:DAYS:EPOCH");
    Assert.assertEquals(dateTimeFieldSpec.getGranularity(), "1:DAYS");

    // Test it on DATE_TIME
    dateTimeFieldSpec = schema.getSpecForTimeColumn("dateTime0");
    Assert.assertNotNull(dateTimeFieldSpec);
    Assert.assertEquals(dateTimeFieldSpec.getFieldType(), FieldSpec.FieldType.DATE_TIME);
    Assert.assertEquals(dateTimeFieldSpec.getName(), "dateTime0");
    Assert.assertEquals(dateTimeFieldSpec.getDataType(), FieldSpec.DataType.LONG);
    Assert.assertTrue(dateTimeFieldSpec.isSingleValueField());
    Assert.assertEquals(dateTimeFieldSpec.getDefaultNullValue(), Long.MIN_VALUE);
    Assert.assertEquals(dateTimeFieldSpec.getFormat(), "1:HOURS:EPOCH");
    Assert.assertEquals(dateTimeFieldSpec.getGranularity(), "1:HOURS");

    dateTimeFieldSpec = schema.getSpecForTimeColumn("dateTime1");
    Assert.assertNotNull(dateTimeFieldSpec);
    Assert.assertEquals(dateTimeFieldSpec.getFieldType(), FieldSpec.FieldType.DATE_TIME);
    Assert.assertEquals(dateTimeFieldSpec.getName(), "dateTime1");
    Assert.assertEquals(dateTimeFieldSpec.getDataType(), FieldSpec.DataType.TIMESTAMP);
    Assert.assertTrue(dateTimeFieldSpec.isSingleValueField());
    Assert.assertEquals(dateTimeFieldSpec.getDefaultNullValue(), 0L);
    Assert.assertEquals(dateTimeFieldSpec.getFormat(), "TIMESTAMP");
    Assert.assertEquals(dateTimeFieldSpec.getGranularity(), "1:MILLISECONDS");

    dateTimeFieldSpec = schema.getSpecForTimeColumn("dateTime2");
    Assert.assertNotNull(dateTimeFieldSpec);
    Assert.assertEquals(dateTimeFieldSpec.getFieldType(), FieldSpec.FieldType.DATE_TIME);
    Assert.assertEquals(dateTimeFieldSpec.getName(), "dateTime2");
    Assert.assertEquals(dateTimeFieldSpec.getDataType(), FieldSpec.DataType.INT);
    Assert.assertTrue(dateTimeFieldSpec.isSingleValueField());
    Assert.assertEquals(dateTimeFieldSpec.getDefaultNullValue(), Integer.MIN_VALUE);
    Assert.assertEquals(dateTimeFieldSpec.getFormat(), "1:DAYS:EPOCH");
    Assert.assertEquals(dateTimeFieldSpec.getGranularity(), "1:DAYS");
  }

  @Test
  public void testSchemaBuilderAddTime() {
    String incomingName = "incoming";
    FieldSpec.DataType incomingDataType = FieldSpec.DataType.LONG;
    TimeUnit incomingTimeUnit = TimeUnit.HOURS;
    int incomingTimeUnitSize = 1;
    TimeGranularitySpec incomingTimeGranularitySpec =
        new TimeGranularitySpec(incomingDataType, incomingTimeUnitSize, incomingTimeUnit, incomingName);
    String outgoingName = "outgoing";
    FieldSpec.DataType outgoingDataType = FieldSpec.DataType.INT;
    TimeUnit outgoingTimeUnit = TimeUnit.DAYS;
    int outgoingTimeUnitSize = 1;
    TimeGranularitySpec outgoingTimeGranularitySpec =
        new TimeGranularitySpec(outgoingDataType, outgoingTimeUnitSize, outgoingTimeUnit, outgoingName);

    Schema schema11 =
        new Schema.SchemaBuilder().setSchemaName("testSchema").addTime(incomingTimeGranularitySpec, null).build();
    Schema schema12 = new Schema.SchemaBuilder().setSchemaName("testSchema").build();
    schema12.addField(new TimeFieldSpec(incomingTimeGranularitySpec, outgoingTimeGranularitySpec));
    Assert.assertNotNull(schema11.getTimeFieldSpec());
    Assert.assertNotNull(schema12.getTimeFieldSpec());

    Assert.assertNotEquals(schema12, schema11);

    schema11 = new Schema.SchemaBuilder().setSchemaName("testSchema")
        .addTime(incomingTimeGranularitySpec, outgoingTimeGranularitySpec).build();
    Assert.assertEquals(schema11, schema12);
  }

  @Test
  public void testSerializeDeserializeOptions()
      throws IOException {
    String json =
        "{\n" + "  \"primaryKeyColumns\" : null,\n" + "  \"timeFieldSpec\" : null,\n" + "  \"schemaName\" : null,\n"
            + "  \"enableColumnBasedNullHandling\" : true,\n" + "  \"dimensionFieldSpecs\" : [ ],\n"
            + "  \"metricFieldSpecs\" : [ ],\n" + "  \"dateTimeFieldSpecs\" : [ ]\n" + "}";
    JsonNode expectedNode = JsonUtils.stringToJsonNode(json);

    Schema schema = JsonUtils.jsonNodeToObject(expectedNode, Schema.class);
    Assert.assertTrue(schema.isEnableColumnBasedNullHandling(), "Column null handling should be enabled");

    String serialized = JsonUtils.objectToString(schema);
    Schema deserialized = JsonUtils.stringToObject(serialized, Schema.class);

    Assert.assertEquals(deserialized, schema, "Changes detected while checking serialize/deserialize idempotency");
  }

  @Test
  public void testSimpleDateFormat()
      throws Exception {
    TimeGranularitySpec incomingTimeGranularitySpec =
        new TimeGranularitySpec(FieldSpec.DataType.STRING, 1, TimeUnit.DAYS,
            TimeFormat.SIMPLE_DATE_FORMAT + ":yyyyMMdd", "Date");
    TimeGranularitySpec outgoingTimeGranularitySpec =
        new TimeGranularitySpec(FieldSpec.DataType.STRING, 1, TimeUnit.DAYS,
            TimeFormat.SIMPLE_DATE_FORMAT + ":yyyyMMdd", "Date");
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testSchema")
        .addTime(incomingTimeGranularitySpec, outgoingTimeGranularitySpec).build();
    String jsonSchema = schema.toSingleLineJsonString();
    Schema schemaFromJson = Schema.fromString(jsonSchema);
    Assert.assertEquals(schemaFromJson, schema);
    Assert.assertEquals(schemaFromJson.hashCode(), schema.hashCode());
  }

  @Test
  public void testTimestampFormatOverride() {
    DateTimeFieldSpec fieldSpec =
        new DateTimeFieldSpec("dateTime", FieldSpec.DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:SECONDS");
    Assert.assertEquals(fieldSpec.getFormat(), "TIMESTAMP");
  }

  @Test
  public void testByteType()
      throws Exception {
    Schema expectedSchema = new Schema();
    byte[] expectedEmptyDefault = new byte[0];
    byte[] expectedNonEmptyDefault = BytesUtils.toBytes("abcd1234");

    expectedSchema.setSchemaName("test");
    expectedSchema.addField(new MetricFieldSpec("noDefault", FieldSpec.DataType.BYTES));
    expectedSchema.addField(new MetricFieldSpec("emptyDefault", FieldSpec.DataType.BYTES, expectedEmptyDefault));
    expectedSchema.addField(new MetricFieldSpec("nonEmptyDefault", FieldSpec.DataType.BYTES, expectedNonEmptyDefault));

    // Ensure that schema can be serialized and de-serialized (ie byte[] converted to String and back).
    String jsonSchema = expectedSchema.toSingleLineJsonString();
    Schema actualSchema = Schema.fromString(jsonSchema);

    Assert.assertEquals(actualSchema.getFieldSpecFor("noDefault").getDefaultNullValue(), expectedEmptyDefault);
    Assert.assertEquals(actualSchema.getFieldSpecFor("emptyDefault").getDefaultNullValue(), expectedEmptyDefault);
    Assert.assertEquals(actualSchema.getFieldSpecFor("nonEmptyDefault").getDefaultNullValue(), expectedNonEmptyDefault);

    Assert.assertEquals(actualSchema, expectedSchema);
    Assert.assertEquals(actualSchema.hashCode(), expectedSchema.hashCode());
  }

  @Test
  public void testUUIDType()
      throws Exception {
    Schema expectedSchema = new Schema();
    byte[] expectedDefault = UuidUtils.toBytes(UUID_VALUE);

    expectedSchema.setSchemaName("test");
    expectedSchema.addField(new DimensionFieldSpec("uuidDefault", FieldSpec.DataType.UUID, true, UUID_VALUE));

    String jsonSchema = expectedSchema.toSingleLineJsonString();
    Schema actualSchema = Schema.fromString(jsonSchema);

    assertThat((byte[]) actualSchema.getFieldSpecFor("uuidDefault").getDefaultNullValue()).isEqualTo(expectedDefault);
    Assert.assertEquals(actualSchema, expectedSchema);
    Assert.assertEquals(actualSchema.hashCode(), expectedSchema.hashCode());
  }

  @Test
  public void testConversionFromTimeToDateTimeSpec() {
    TimeFieldSpec timeFieldSpec;
    DateTimeFieldSpec expectedDateTimeFieldSpec;
    DateTimeFieldSpec actualDateTimeFieldSpec;

    /* 1] only incoming */

    // incoming epoch millis
    timeFieldSpec =
        new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "incoming"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("incoming", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // incoming epoch hours
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.HOURS, "incoming"));
    expectedDateTimeFieldSpec = new DateTimeFieldSpec("incoming", FieldSpec.DataType.INT, "1:HOURS:EPOCH", "1:HOURS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // Simple date format
    timeFieldSpec = new TimeFieldSpec(
        new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.DAYS, "SIMPLE_DATE_FORMAT:yyyyMMdd", "incoming"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("incoming", FieldSpec.DataType.INT, "1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd", "1:DAYS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // simple date format STRING
    timeFieldSpec = new TimeFieldSpec(
        new TimeGranularitySpec(FieldSpec.DataType.STRING, TimeUnit.DAYS, "SIMPLE_DATE_FORMAT:yyyy-MM-dd hh-mm-ss",
            "incoming"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("incoming", FieldSpec.DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd hh-mm-ss",
            "1:DAYS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // time unit size
    timeFieldSpec =
        new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, 5, TimeUnit.MINUTES, "incoming"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("incoming", FieldSpec.DataType.LONG, "5:MINUTES:EPOCH", "5:MINUTES");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // transform function
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.HOURS, "incoming"));
    timeFieldSpec.setTransformFunction("toEpochHours(timestamp)");
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("incoming", FieldSpec.DataType.INT, "1:HOURS:EPOCH", "1:HOURS", null,
            "toEpochHours(timestamp)");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    /* 2] incoming + outgoing */

    // same incoming and outgoing
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "time"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "time"));
    expectedDateTimeFieldSpec = new DateTimeFieldSpec("time", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // same incoming and outgoing - simple date format
    timeFieldSpec = new TimeFieldSpec(
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "SIMPLE_DATE_FORMAT:yyyyMMdd", "time"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "SIMPLE_DATE_FORMAT:yyyyMMdd", "time"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("time", FieldSpec.DataType.LONG, "1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd", "1:DAYS");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // millis to hours, with a quoted source identifier
    timeFieldSpec =
        new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "in-\"coming"),
            new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS", null,
            "toEpochHours(\"in-\"\"coming\")");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // millis to bucketed minutes
    timeFieldSpec =
        new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "incoming"),
            new TimeGranularitySpec(FieldSpec.DataType.LONG, 10, TimeUnit.MINUTES, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "10:MINUTES:EPOCH", "10:MINUTES", null,
            "toEpochMinutesBucket(\"incoming\", 10)");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // days to millis
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.DAYS, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS", null,
            "fromEpochDays(\"incoming\")");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // bucketed minutes to millis
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, 5, TimeUnit.MINUTES, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS", null,
            "fromEpochMinutesBucket(\"incoming\", 5)");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // hours to days
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.HOURS, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.DAYS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.INT, "1:DAYS:EPOCH", "1:DAYS", null,
            "toEpochDays(fromEpochHours(\"incoming\"))");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // minutes to hours
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MINUTES, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS", null,
            "toEpochHours(fromEpochMinutes(\"incoming\"))");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // bucketed minutes to days
    timeFieldSpec =
        new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, 10, TimeUnit.MINUTES, "incoming"),
            new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "1:DAYS:EPOCH", "1:DAYS", null,
            "toEpochDays(fromEpochMinutesBucket(\"incoming\", 10))");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // seconds to bucketed minutes
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.SECONDS, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, 5, TimeUnit.MINUTES, "outgoing"));
    expectedDateTimeFieldSpec =
        new DateTimeFieldSpec("outgoing", FieldSpec.DataType.LONG, "5:MINUTES:EPOCH", "5:MINUTES", null,
            "toEpochMinutesBucket(fromEpochSeconds(\"incoming\"), 5)");
    actualDateTimeFieldSpec = Schema.convertToDateTimeFieldSpec(timeFieldSpec);
    Assert.assertEquals(actualDateTimeFieldSpec, expectedDateTimeFieldSpec);

    // simple date format to millis
    timeFieldSpec = new TimeFieldSpec(
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "SIMPLE_DATE_FORMAT:yyyyMMdd", "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.MILLISECONDS, "outgoing"));
    try {
      Schema.convertToDateTimeFieldSpec(timeFieldSpec);
      Assert.fail();
    } catch (Exception e) {
      // expected
    }

    // hours to simple date format
    timeFieldSpec = new TimeFieldSpec(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "incoming"),
        new TimeGranularitySpec(FieldSpec.DataType.INT, TimeUnit.HOURS, "SIMPLE_DATE_FORMAT:yyyyMMddhh", "outgoing"));
    try {
      Schema.convertToDateTimeFieldSpec(timeFieldSpec);
      Assert.fail();
    } catch (Exception e) {
      // expected
    }
  }

  @Test
  public void testSchemaBackwardCompatibility() {
    Schema oldSchema = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 10)
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();

    //noinspection DataFlowIssue
    Assert.assertThrows(NullPointerException.class, () -> oldSchema.isBackwardCompatibleWith(null));

    // remove column
    Schema schema1 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        // Remove column svDimensionWithDefault
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();
    Assert.assertFalse(schema1.isBackwardCompatibleWith(oldSchema));

    // change column type
    Schema schema2 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.LONG, 10)  // INT -> LONG
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();
    Assert.assertFalse(schema2.isBackwardCompatibleWith(oldSchema));

    // change time column
    Schema schema3 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 10)
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.HOURS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();
    Assert.assertTrue(schema3.isBackwardCompatibleWith(oldSchema));

    // change datetime column
    Schema schema4 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 10)
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "2:HOURS:EPOCH", "1:HOURS").build();  // timeUnit 1 -> 2
    Assert.assertTrue(schema4.isBackwardCompatibleWith(oldSchema));

    // change default value
    Schema schema5 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 100) // default value 10 -> 100
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();
    Assert.assertTrue(schema5.isBackwardCompatibleWith(oldSchema));

    // add a new column
    Schema schema6 = new Schema.SchemaBuilder().addSingleValueDimension("svDimension", FieldSpec.DataType.INT)
        .addSingleValueDimension("svDimensionWithDefault", FieldSpec.DataType.INT, 10)
        .addSingleValueDimension("svDimensionWithDefault1", FieldSpec.DataType.INT, 10)
        .addMultiValueDimension("mvDimension", FieldSpec.DataType.STRING)
        .addMultiValueDimension("mvDimensionWithDefault", FieldSpec.DataType.STRING, "default")
        .addMetric("metric", FieldSpec.DataType.INT).addMetric("metricWithDefault", FieldSpec.DataType.INT, 5)
        .addTime(new TimeGranularitySpec(FieldSpec.DataType.LONG, TimeUnit.DAYS, "time"), null)
        .addDateTime("dateTime", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS").build();
    Assert.assertTrue(schema6.isBackwardCompatibleWith(oldSchema));
  }

  @Test
  public void testStringToBooleanSchemaBackwardCompatibility() {
    Schema oldSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.INT)
        .addSingleValueDimension("svString", FieldSpec.DataType.STRING)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.STRING, "false").build();

    // INT to BOOLEAN - incompatible
    Schema newSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.BOOLEAN)
        .addSingleValueDimension("svString", FieldSpec.DataType.STRING)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.STRING, "false").build();
    newSchema.updateBooleanFieldsIfNeeded(oldSchema);
    Assert.assertFalse(newSchema.isBackwardCompatibleWith(oldSchema));

    // STRING to BOOLEAN - compatible
    newSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.INT)
        .addSingleValueDimension("svString", FieldSpec.DataType.BOOLEAN)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.STRING, "false").build();
    newSchema.updateBooleanFieldsIfNeeded(oldSchema);
    Assert.assertTrue(newSchema.isBackwardCompatibleWith(oldSchema));
    Assert.assertEquals(newSchema, oldSchema);

    // STRING with default to BOOLEAN with default - compatible
    newSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.INT)
        .addSingleValueDimension("svString", FieldSpec.DataType.STRING)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.BOOLEAN, "false").build();
    newSchema.updateBooleanFieldsIfNeeded(oldSchema);
    Assert.assertTrue(newSchema.isBackwardCompatibleWith(oldSchema));
    Assert.assertEquals(newSchema, oldSchema);

    // STRING with default to BOOLEAN without default - backward compatible change
    newSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.INT)
        .addSingleValueDimension("svString", FieldSpec.DataType.STRING)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.BOOLEAN).build();
    newSchema.updateBooleanFieldsIfNeeded(oldSchema);
    Assert.assertTrue(newSchema.isBackwardCompatibleWith(oldSchema));

    // New added BOOLEAN - compatible
    newSchema = new Schema.SchemaBuilder().addSingleValueDimension("svInt", FieldSpec.DataType.INT)
        .addSingleValueDimension("svString", FieldSpec.DataType.STRING)
        .addSingleValueDimension("svStringWithDefault", FieldSpec.DataType.STRING, "false")
        .addSingleValueDimension("svBoolean", FieldSpec.DataType.BOOLEAN)
        .addSingleValueDimension("svBooleanWithDefault", FieldSpec.DataType.BOOLEAN, true).build();
    newSchema.updateBooleanFieldsIfNeeded(oldSchema);
    Assert.assertTrue(newSchema.isBackwardCompatibleWith(oldSchema));
    Assert.assertEquals(newSchema.getFieldSpecFor("svBoolean").getDataType(), FieldSpec.DataType.BOOLEAN);
    Assert.assertEquals(newSchema.getFieldSpecFor("svBooleanWithDefault").getDataType(), FieldSpec.DataType.BOOLEAN);
  }

  @Test
  public void testWithoutVirtualColumns() {
    DimensionFieldSpec virtualField = new DimensionFieldSpec(
        CommonConstants.Segment.BuiltInVirtualColumn.DOCID, FieldSpec.DataType.INT, true, Integer.class);

    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("testSchema")
        .setEnableColumnBasedNullHandling(true)
        .addMetricField("metric", FieldSpec.DataType.INT)
        .addField(virtualField)
        .setPrimaryKeyColumns(Lists.newArrayList("metric"))
        .build();

    Schema withoutVirtualColumns = schema.withoutVirtualColumns();
    Assert.assertTrue(withoutVirtualColumns.getAllFieldSpecs().stream()
        .noneMatch(field -> field.getName().equals(CommonConstants.Segment.BuiltInVirtualColumn.DOCID)),
        "Virtual column " + CommonConstants.Segment.BuiltInVirtualColumn.DOCID + " should be removed");

    Assert.assertEquals(withoutVirtualColumns.getPrimaryKeyColumns(), schema.getPrimaryKeyColumns(),
        "Primary key columns should be equal");
    Assert.assertNotSame(withoutVirtualColumns.getPrimaryKeyColumns(), schema.getPrimaryKeyColumns(),
        "Primary key columns should not be the same object");

    withoutVirtualColumns.addField(virtualField);
    Assert.assertEquals(withoutVirtualColumns, schema, "After adding the virtual field both schemas should be equal");
  }

  @Test
  public void testWithoutVirtualColumnsRemoveVirtualPrimaryKeys() {
    DimensionFieldSpec virtualField = new DimensionFieldSpec(
        CommonConstants.Segment.BuiltInVirtualColumn.DOCID, FieldSpec.DataType.INT, true, Integer.class);

    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("testSchema")
        .setEnableColumnBasedNullHandling(true)
        .addMetricField("metric", FieldSpec.DataType.INT)
        .addField(virtualField)
        .setPrimaryKeyColumns(Lists.newArrayList("metric", virtualField.getName()))
        .build();

    Schema withoutVirtualColumns = schema.withoutVirtualColumns();

    Assert.assertEquals(withoutVirtualColumns.getPrimaryKeyColumns(), List.of("metric"),
        "Unexpected primary key columns");
  }

  @Test
  public void testSchemaDescriptionAndTagsSerdeRoundtrip()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("events")
        .setDescription("Tracks all user interaction events.")
        .setTags(Arrays.asList("real-time", "production"))
        .addSingleValueDimension("user_id", FieldSpec.DataType.STRING)
        .addMetric("revenue_cents", FieldSpec.DataType.LONG)
        .build();

    String jsonString = schema.toSingleLineJsonString();
    Schema deserialized = Schema.fromString(jsonString);

    assertThat(deserialized.getDescription()).isEqualTo("Tracks all user interaction events.");
    assertThat(deserialized.getTags()).isEqualTo(Arrays.asList("real-time", "production"));
    assertThat(deserialized).isEqualTo(schema);
    assertThat(deserialized.hashCode()).isEqualTo(schema.hashCode());
  }

  @Test
  public void testSchemaDescriptionOmittedWhenNotSet()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .addSingleValueDimension("col1", FieldSpec.DataType.INT)
        .build();

    String jsonString = schema.toSingleLineJsonString();
    assertThat(jsonString).as("description should be absent").doesNotContain("\"description\"");
    assertThat(jsonString).as("tags should be absent").doesNotContain("\"tags\"");

    // Roundtrip produces identical JSON
    Schema deserialized = Schema.fromString(jsonString);
    assertThat(deserialized.toSingleLineJsonString()).isEqualTo(jsonString);
  }

  @Test
  public void testSchemaEqualsIncludesDescription() {
    Schema schema1 = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .addSingleValueDimension("col1", FieldSpec.DataType.INT)
        .build();

    Schema schema2 = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .setDescription("A description")
        .addSingleValueDimension("col1", FieldSpec.DataType.INT)
        .build();

    // Schemas with different descriptions are NOT equal
    assertThat(schema1).isNotEqualTo(schema2);
    assertThat(schema1.hashCode()).isNotEqualTo(schema2.hashCode());
  }

  @Test
  public void testSchemaBackwardCompatibilityIgnoresDescription() {
    Schema oldSchema = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .addSingleValueDimension("col1", FieldSpec.DataType.INT)
        .build();

    Schema newSchema = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .setDescription("Added description")
        .setTags(Arrays.asList("production"))
        .addSingleValueDimension("col1", FieldSpec.DataType.INT)
        .build();

    // Description changes don't break backward compatibility
    assertThat(newSchema.isBackwardCompatibleWith(oldSchema)).isTrue();
  }

  @Test
  public void testOldJsonWithoutDescriptionDeserializesCleanly()
      throws IOException {
    String oldJson = "{\"schemaName\":\"test\",\"enableColumnBasedNullHandling\":false,"
        + "\"dimensionFieldSpecs\":[{\"name\":\"col1\",\"dataType\":\"INT\"}]}";
    Schema schema = Schema.fromString(oldJson);
    assertThat(schema.getDescription()).isNull();
    assertThat(schema.getTags()).isNull();
  }

  @Test
  public void testWithoutVirtualColumnsCopiesDescription() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("testSchema")
        .setDescription("my description")
        .setTags(List.of("tag1"))
        .addMetricField("metric", FieldSpec.DataType.INT)
        .build();

    Schema withoutVirtual = schema.withoutVirtualColumns();
    assertThat(withoutVirtual.getDescription()).isEqualTo("my description");
    assertThat(withoutVirtual.getTags()).isEqualTo(List.of("tag1"));
  }

  @Test
  public void schemaBuilderAddOpenStruct() {
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("test")
        .addOpenStruct("attrs",
            Map.of("count", new DimensionFieldSpec("count", FieldSpec.DataType.INT, true)))
        .build();

    FieldSpec fs = schema.getFieldSpecFor("attrs");
    Assert.assertNotNull(fs);
    Assert.assertEquals(fs.getDataType(), FieldSpec.DataType.OPEN_STRUCT);
    ComplexFieldSpec cfs = (ComplexFieldSpec) fs;
    Assert.assertEquals(cfs.getChildFieldSpec("count").getDataType(), FieldSpec.DataType.INT);
  }

  @Test
  public void testConfigMigrationVersionMarker()
      throws Exception {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("test")
        .addSingleValueDimension("svDimension", DataType.INT)
        .build();
    // Default marker is 0 and is not emitted, so schemas that predate the framework serialize unchanged. Assert via
    // both toJsonObject() and the full objectToString() path (Schema uses @JsonValue, so both go through toJsonObject).
    assertEquals(schema.getConfigMigrationVersion(), 0);
    assertFalse(schema.toJsonObject().has("configMigrationVersion"));
    assertFalse(JsonUtils.objectToString(schema).contains("configMigrationVersion"));

    schema.setConfigMigrationVersion(2);
    assertTrue(schema.toJsonObject().has("configMigrationVersion"));
    assertTrue(JsonUtils.objectToString(schema).contains("configMigrationVersion"));

    // The marker survives a JSON round-trip.
    Schema deserialized = JsonUtils.stringToObject(JsonUtils.objectToString(schema), Schema.class);
    assertEquals(deserialized.getConfigMigrationVersion(), 2);

    // Backward/forward compatibility: JSON carrying the marker plus an unknown future field still deserializes
    // (older readers ignore both via @JsonIgnoreProperties(ignoreUnknown = true)).
    String json = "{\"schemaName\":\"test\",\"configMigrationVersion\":4,\"someFutureField\":\"x\","
        + "\"dimensionFieldSpecs\":[{\"name\":\"svDimension\",\"dataType\":\"INT\"}]}";
    Schema fromFutureJson = JsonUtils.stringToObject(json, Schema.class);
    assertEquals(fromFutureJson.getConfigMigrationVersion(), 4);

    // The marker is bookkeeping, not identity: two schemas differing only by marker are equal.
    Schema other = new Schema.SchemaBuilder().setSchemaName("test")
        .addSingleValueDimension("svDimension", DataType.INT)
        .build();
    other.setConfigMigrationVersion(5);
    assertEquals(schema, other);
    assertEquals(schema.hashCode(), other.hashCode());
  }
}
